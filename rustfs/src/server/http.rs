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

mod cluster_peer_ips;

use self::cluster_peer_ips::ClusterPeerIps;

// Import HTTP server components and compression configuration
use crate::admin;
use crate::app::object::request_body::{BodyReadControl, ObservedBody};
use crate::auth_keystone;
use crate::config;
use crate::server::gateway_stack::{GatewayAssembly, GatewayStack, keystone_provider_in_configuration};
use crate::server::stack::{DispatchFuture, S3StackService};
use crate::server::{
    Http12ShutdownOutcome, ListenerRole, ReadinessGateLayer, RemoteAddr, ShutdownHandle,
    compress::{HttpCompressionConfig, PathCategoryInjectionLayer, ResponseCompressionLayer},
    hybrid::hybrid,
    layer::{
        ApiPrefixLayer, ConditionalCorsLayer, ExternalRequestContextLayer, PublicHealthEndpointLayer, RedirectLayer,
        RequestContextLayer, RequestLoggingLayer, redact_sensitive_uri_query,
    },
    legacy_compat::{
        BodylessStatusFixLayer, EmptyBodyContentLengthCompatLayer, HeadRequestBodyFixLayer, IcebergRestErrorCompatLayer,
        StsQueryApiCompatLayer,
    },
    post_object_location::PostObjectLocationFixLayer,
    rate_limit::{RateLimitLayer, api_rate_limit_layer_from_env, rate_limit_vh_domain_hosts},
    ssec_transport::SsecTransportLayer,
    strip_valid_port_suffix,
    tls_material::{
        PreparedServerTls, TlsAcceptFailure, TlsAcceptorHolder, TlsHandshakeFailureKind, accept_tls_with_deadline,
        load_tls_material, spawn_reload_loop,
    },
};
#[cfg(feature = "http3")]
use crate::server::{http3, hybrid::HybridBody};
use crate::storage_api::server::http as storage;
use crate::storage_api::server::http::rpc::InternodeRpcService;
#[cfg(test)]
use crate::storage_api::server::http::tonic_service::make_server;
use crate::storage_api::server::http::tonic_service::make_server_for_slot;
use crate::storage_api::server::http::{
    ServerContextSlot, TONIC_RPC_PREFIX, normalize_tonic_rpc_audience, tonic_boot_epoch_challenge,
    verify_tonic_rpc_signature_with_bootstrap_and_peer,
};
use bytes::Bytes;
use futures::stream::FuturesUnordered;
use http::{HeaderMap, HeaderValue, Method, Request as HttpRequest, Response, Uri, Version, header::CONNECTION};
use hyper::body::Incoming;
#[cfg(test)]
use hyper_util::rt::TokioExecutor;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    server::conn::auto::Builder as ConnBuilder,
    server::graceful::{GracefulShutdown, Watcher},
    service::TowerToHyperService,
};
use metrics::{counter, gauge, histogram};
use opentelemetry::global;
use rustfs_common::{
    GlobalReadiness,
    trace_bus::{TelemetryTraceEvent, TelemetryTraceOperation, TelemetryTraceStatus, telemetry_trace_emit},
};
use rustfs_gateway::{LegacyDomainError, LegacyRustfsVirtualHosts};
use rustfs_io_metrics::internode_metrics::{
    INTERNODE_OPERATION_GRPC_COMPARE_AND_UPDATE_FILE, INTERNODE_OPERATION_GRPC_OTHER, INTERNODE_OPERATION_GRPC_READ_ALL,
    INTERNODE_OPERATION_GRPC_READ_MULTIPLE, INTERNODE_OPERATION_GRPC_WRITE_ALL, INTERNODE_TRANSPORT_BACKEND_GRPC,
    global_internode_metrics,
};
use rustfs_keystone::KeystoneAuthLayer;
#[cfg(feature = "swift")]
use rustfs_protocols::SwiftService;
use rustfs_protos::proto_gen::node_service::{
    heal_control_service_server::HealControlServiceServer,
    node_service_server::{NodeService, NodeServiceServer},
    tier_mutation_control_service_server::TierMutationControlServiceServer,
};
use rustfs_trusted_proxies::ClientInfo;
use rustfs_utils::net::parse_and_resolve_address;
use socket2::{SockRef, TcpKeepalive};
use std::collections::HashSet;
use std::io::{Error, Result};
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::task::TaskTracker;
use tonic::service::Routes;
use tonic::service::interceptor::InterceptedService;
use tonic::{Request, Status};
use tower::{Service, ServiceBuilder};
use tower_http::add_extension::AddExtensionLayer;
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::classify::ServerErrorsFailureClass;
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use tower_http::trace::TraceLayer;

#[cfg(feature = "http3")]
type Http3CoreService = tower::util::BoxCloneService<
    HttpRequest<http3::RequestBody>,
    Response<HybridBody<EdgeBody, http_body_util::Empty<Bytes>>>,
    Box<dyn std::error::Error + Send + Sync>,
>;

#[cfg(feature = "http3")]
type Http3ExternalService = tower::util::BoxCloneService<
    HttpRequest<http3::RequestBody>,
    Response<
        super::layer::ForegroundResponseBody<tower_http::body::UnsyncBoxBody<Bytes, Box<dyn std::error::Error + Send + Sync>>>,
    >,
    Box<dyn std::error::Error + Send + Sync>,
>;

#[derive(Debug)]
struct TcpServiceError(EdgeError);

impl std::fmt::Display for TcpServiceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for TcpServiceError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

#[derive(Default)]
struct TcpExternalBody(super::layer::ForegroundResponseBody<tower_http::body::UnsyncBoxBody<Bytes, EdgeError>>);

impl http_body::Body for TcpExternalBody {
    type Data = Bytes;
    type Error = TcpServiceError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<http_body::Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.0)
            .poll_frame(cx)
            .map(|opt| opt.map(|res| res.map_err(TcpServiceError)))
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.0.size_hint()
    }
}

struct TcpInternodeBody(tower_http::body::UnsyncBoxBody<Bytes, EdgeError>);

impl http_body::Body for TcpInternodeBody {
    type Data = Bytes;
    type Error = TcpServiceError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<http_body::Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.0)
            .poll_frame(cx)
            .map(|opt| opt.map(|res| res.map_err(TcpServiceError)))
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.0.size_hint()
    }
}

type TcpCoreService = tower::util::BoxCloneService<
    HttpRequest<Incoming>,
    Response<super::hybrid::HybridBody<EdgeBody, RpcCompletionBody<tonic::body::Body>>>,
    EdgeError,
>;

type TcpExternalService = tower::util::BoxCloneService<HttpRequest<Incoming>, Response<TcpExternalBody>, TcpServiceError>;

type TcpInternodeService = tower::util::BoxCloneService<HttpRequest<Incoming>, Response<TcpInternodeBody>, TcpServiceError>;
use tracing::{Instrument as _, Span, debug, error, info, trace, warn};
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// hyper panics when a connection is created with an HTTP/1 max buffer size
/// below its 8 KiB minimum, which would abort the spawned listener task.
const MIN_HTTP1_MAX_BUF_SIZE: usize = 8 * 1024;
const LABEL_HTTP_METHOD: &str = "method";
const LABEL_HTTP_STATUS_CLASS: &str = "status_class";
const METRIC_HTTP_SERVER_REQUESTS_TOTAL: &str = "rustfs_http_server_requests_total";
const METRIC_HTTP_SERVER_FAILURES_TOTAL: &str = "rustfs_http_server_failures_total";
const METRIC_HTTP_SERVER_ACTIVE_REQUESTS: &str = "rustfs_http_server_active_requests";
const METRIC_HTTP_SERVER_REQUEST_DURATION_SECONDS: &str = "rustfs_http_server_request_duration_seconds";
const METRIC_HTTP_SERVER_REQUEST_BODY_BYTES_TOTAL: &str = "rustfs_http_server_request_body_bytes_total";
const METRIC_HTTP_SERVER_REQUEST_BODY_SIZE_BYTES: &str = "rustfs_http_server_request_body_size_bytes";
const METRIC_HTTP_SERVER_RESPONSE_BODY_BYTES_TOTAL: &str = "rustfs_http_server_response_body_bytes_total";
const METRIC_HTTP_SERVER_RESPONSE_BODY_SIZE_BYTES: &str = "rustfs_http_server_response_body_size_bytes";
const METRIC_HTTP_SERVER_RESPONSE_BODY_CHUNK_SIZE_BYTES: &str = "rustfs_http_server_response_body_chunk_size_bytes";
const METRIC_HTTP_SERVER_RESPONSE_BODY_CHUNK_LATENCY_SECONDS: &str = "rustfs_http_server_response_body_chunk_latency_seconds";
const METRIC_HTTP_SERVER_RESPONSE_BODY_STREAM_DURATION_SECONDS: &str = "rustfs_http_server_response_body_stream_duration_seconds";
const METRIC_HTTP_SERVER_CONNECTION_CAP_SATURATED_TOTAL: &str = "rustfs_http_server_connection_cap_saturated_total";
const METRIC_HTTP_SERVER_EARLY_RESPONSE_BODY_DRAINS_TOTAL: &str = "rustfs_http_server_early_response_body_drains_total";
const LABEL_HTTP_BODY_DRAIN_RESULT: &str = "result";
const HTTP_STREAMING_BODY_FAILURE_STAGE_TRANSPORT: &str = "http_transport";
const HTTP_STREAMING_BODY_FAILURE_REASON_TRANSPORT: &str = "transport_failure";
const HTTP_STREAMING_BODY_FAILURE_CLASS_TRANSPORT: &str = "transport";
const HTTP_STREAMING_BODY_FAILURE_UNKNOWN: &str = "unknown";
const HTTP_METHOD_GET_INDEX: usize = 0;
const HTTP_METHOD_PUT_INDEX: usize = 1;
const HTTP_METHOD_POST_INDEX: usize = 2;
const HTTP_METHOD_DELETE_INDEX: usize = 3;
const HTTP_METHOD_HEAD_INDEX: usize = 4;
const HTTP_METHOD_OPTIONS_INDEX: usize = 5;
const HTTP_METHOD_PATCH_INDEX: usize = 6;
const HTTP_METHOD_CONNECT_INDEX: usize = 7;
const HTTP_METHOD_TRACE_INDEX: usize = 8;
const HTTP_METHOD_OTHER_INDEX: usize = 9;
const HTTP_METHOD_LABELS: [&str; 10] = [
    "GET", "PUT", "POST", "DELETE", "HEAD", "OPTIONS", "PATCH", "CONNECT", "TRACE", "OTHER",
];
const HTTP_STATUS_UNKNOWN_INDEX: usize = 5;
const HTTP_STATUS_CLASS_LABELS: [&str; 6] = ["1xx", "2xx", "3xx", "4xx", "5xx", "unknown"];

/// Cached handle for the per-response-body-chunk byte counter. A streamed GET
/// emits many chunks, so resolving the `counter!` registry entry once — the
/// global recorder is installed at startup before any response streams — avoids
/// a registry lookup on every chunk.
static RESP_BODY_BYTES_COUNTER: std::sync::LazyLock<metrics::Counter> =
    std::sync::LazyLock::new(|| counter!(METRIC_HTTP_SERVER_RESPONSE_BODY_BYTES_TOTAL));
static RESP_BODY_CHUNK_SIZE_HISTOGRAM: std::sync::LazyLock<metrics::Histogram> =
    std::sync::LazyLock::new(|| histogram!(METRIC_HTTP_SERVER_RESPONSE_BODY_CHUNK_SIZE_BYTES));
static RESP_BODY_CHUNK_LATENCY_HISTOGRAM: std::sync::LazyLock<metrics::Histogram> =
    std::sync::LazyLock::new(|| histogram!(METRIC_HTTP_SERVER_RESPONSE_BODY_CHUNK_LATENCY_SECONDS));
static RESP_BODY_STREAM_DURATION_HISTOGRAM: std::sync::LazyLock<metrics::Histogram> =
    std::sync::LazyLock::new(|| histogram!(METRIC_HTTP_SERVER_RESPONSE_BODY_STREAM_DURATION_SECONDS));
static ACTIVE_HTTP_REQUESTS_GAUGE: std::sync::LazyLock<metrics::Gauge> =
    std::sync::LazyLock::new(|| gauge!(METRIC_HTTP_SERVER_ACTIVE_REQUESTS));
static REQUEST_BODY_BYTES_COUNTER: std::sync::LazyLock<metrics::Counter> =
    std::sync::LazyLock::new(|| counter!(METRIC_HTTP_SERVER_REQUEST_BODY_BYTES_TOTAL));
static HTTP_METHOD_METRICS: std::sync::LazyLock<[HttpMethodMetrics; 10]> =
    std::sync::LazyLock::new(|| HTTP_METHOD_LABELS.map(HttpMethodMetrics::new));
static HTTP_STATUS_CLASS_METRICS: std::sync::LazyLock<[HttpStatusClassMetrics; 6]> =
    std::sync::LazyLock::new(|| HTTP_STATUS_CLASS_LABELS.map(HttpStatusClassMetrics::new));
static HTTP_TRANSPORT_FAILURES_COUNTER: std::sync::LazyLock<metrics::Counter> =
    std::sync::LazyLock::new(|| counter!(METRIC_HTTP_SERVER_FAILURES_TOTAL, LABEL_HTTP_STATUS_CLASS => "transport"));

fn validated_domains(variable: &str, domains: &[String]) -> Result<LegacyRustfsVirtualHosts> {
    LegacyRustfsVirtualHosts::new(domains).map_err(|err| {
        let reason = match err {
            LegacyDomainError::NotADomain => "The domain is invalid",
            LegacyDomainError::Overlapping => "Some subdomains overlap with each other",
        };
        Error::other(format!("invalid {variable} {domains:?}: {reason}"))
    })
}

fn s3_host_domains(config: &config::Config, role: ListenerRole) -> Result<Option<Vec<String>>> {
    if config.server_domains.is_empty() || role == ListenerRole::Management {
        return Ok(None);
    }

    let hosts = validated_domains("RUSTFS_SERVER_DOMAINS", &config.server_domains)?;
    Ok(Some(hosts.domains().map(str::to_owned).collect()))
}

fn website_host_domains(config: &config::Config, role: ListenerRole) -> Result<Option<Vec<String>>> {
    if role == ListenerRole::Management {
        return Ok(None);
    }
    let raw = std::env::var("RUSTFS_WEBSITE_DOMAINS").unwrap_or_default();
    let mut domains = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for domain in raw.split(',').map(str::trim).filter(|domain| !domain.is_empty()) {
        if domain.contains(':') || domain.ends_with('.') {
            return Err(Error::other(format!("invalid RUSTFS_WEBSITE_DOMAINS entry: {domain}")));
        }
        let normalized = domain.to_ascii_lowercase();
        if !seen.insert(normalized.clone()) {
            return Err(Error::other(format!("duplicate RUSTFS_WEBSITE_DOMAINS entry: {domain}")));
        }
        if config
            .server_domains
            .iter()
            .map(|s| strip_valid_port_suffix(s).to_ascii_lowercase())
            .any(|s| normalized == s || normalized.ends_with(&format!(".{s}")) || s.ends_with(&format!(".{normalized}")))
        {
            return Err(Error::other(format!("website domain overlaps RUSTFS_SERVER_DOMAINS: {domain}")));
        }
        domains.push(normalized);
    }
    if domains.is_empty() {
        Ok(None)
    } else {
        validated_domains("RUSTFS_WEBSITE_DOMAINS", &domains)?;
        Ok(Some(domains))
    }
}

const LOG_COMPONENT_SERVER: &str = "server";
const LOG_SUBSYSTEM_HTTP: &str = "http";
const LOG_SUBSYSTEM_TRANSPORT: &str = "transport";
const LOG_SUBSYSTEM_TLS: &str = "tls";
const LOG_SUBSYSTEM_STARTUP: &str = "startup";
const EVENT_TLS_HANDSHAKE_FAILED: &str = "tls_handshake_failed";
const EVENT_HTTP_TRANSPORT_CLOSED: &str = "http_transport_closed";
const EVENT_HTTP_TRANSPORT_FAILED: &str = "http_transport_failed";
const EVENT_SOCKET_FALLBACK: &str = "socket_fallback";
const EVENT_SOCKET_OPTION_UNAVAILABLE: &str = "socket_option_unavailable";
const EVENT_HTTP_BIND_FAILED: &str = "http_bind_failed";
const EVENT_HTTP_STARTUP_ENDPOINTS: &str = "http_startup_endpoints";
const EVENT_HTTP_COMPRESSION_STATE: &str = "http_compression_state";
const EVENT_API_RATE_LIMIT_STATE: &str = "api_rate_limit_state";
const EVENT_CONNECTION_CAP_STATE: &str = "connection_cap_state";
const EVENT_HTTP_TRANSPORT_PARAMETERS: &str = "http_transport_parameters";
const EVENT_HTTP_ACCEPT_LOOP_STATE: &str = "http_accept_loop_state";
const EVENT_HTTP_CONNECTION_DRAIN: &str = "http_connection_drain";
const EVENT_HTTP_EARLY_RESPONSE_BODY_DRAIN: &str = "http_early_response_body_drain";
const EVENT_PEER_ADDR_UNAVAILABLE: &str = "peer_addr_unavailable";
const EVENT_RPC_SIGNATURE_VERIFICATION_FAILED: &str = "rpc_signature_verification_failed";
const HEAL_CONTROL_TONIC_RPC_PATH: &str = "/node_service.HealControlService/HealControl";
const SCANNER_SCOPED_DIRTY_USAGE_ACK_TONIC_RPC_PATH: &str = "/node_service.ScannerControlService/ScannerScopedDirtyUsageAck";
const SCANNER_USAGE_WATCH_TONIC_RPC_PATH: &str = "/node_service.ScannerControlService/ScannerUsageWatch";
const TIER_MUTATION_PREPARE_TONIC_RPC_PATH: &str = "/node_service.TierMutationControlService/PrepareTierMutation";
const TIER_MUTATION_COMMIT_TONIC_RPC_PATH: &str = "/node_service.TierMutationControlService/CommitTierMutation";
const TIER_MUTATION_ABORT_TONIC_RPC_PATH: &str = "/node_service.TierMutationControlService/AbortTierMutation";

static ACTIVE_HTTP_REQUESTS: AtomicU64 = AtomicU64::new(0);

struct HttpMethodMetrics {
    requests: metrics::Counter,
    request_body_size: metrics::Histogram,
}

impl HttpMethodMetrics {
    fn new(method: &'static str) -> Self {
        Self {
            requests: counter!(METRIC_HTTP_SERVER_REQUESTS_TOTAL, LABEL_HTTP_METHOD => method),
            request_body_size: histogram!(METRIC_HTTP_SERVER_REQUEST_BODY_SIZE_BYTES, LABEL_HTTP_METHOD => method),
        }
    }
}

struct HttpStatusClassMetrics {
    request_duration: metrics::Histogram,
    failures: metrics::Counter,
    response_body_size: metrics::Histogram,
}

impl ListenerRole {
    fn metric_label(self) -> &'static str {
        match self {
            Self::Data => "s3",
            Self::Management => "management",
        }
    }
}

/// One bounded set of handles per listener and route, never per URL or connection.
pub(super) struct ListenerRoute {
    name: &'static str,
    handles: [std::sync::OnceLock<ListenerRouteMetrics>; 2],
}

struct ListenerRouteMetrics {
    responses: [metrics::Counter; HTTP_STATUS_CLASS_LABELS.len()],
    duration: metrics::Histogram,
}

impl ListenerRoute {
    #[cfg(test)]
    pub(super) fn label(&self) -> &'static str {
        self.name
    }

    pub(super) const fn new(name: &'static str) -> Self {
        Self {
            name,
            handles: [const { std::sync::OnceLock::new() }; 2],
        }
    }

    pub(super) fn observe(&self, role: ListenerRole, status: Option<http::StatusCode>, elapsed: Duration) {
        let handles = self.handles[role as usize].get_or_init(|| {
            let listener = role.metric_label();
            ListenerRouteMetrics {
                responses: HTTP_STATUS_CLASS_LABELS.map(|class| {
                    counter!("rustfs_listener_requests_total", "listener" => listener, "route" => self.name, LABEL_HTTP_STATUS_CLASS => class)
                }),
                duration: histogram!("rustfs_listener_request_duration_seconds", "listener" => listener, "route" => self.name),
            }
        });
        handles.responses[status.map_or(HTTP_STATUS_UNKNOWN_INDEX, status_class_index)].increment(1);
        handles.duration.record(elapsed.as_secs_f64());
    }
}

impl HttpStatusClassMetrics {
    fn new(status_class: &'static str) -> Self {
        Self {
            request_duration: histogram!(METRIC_HTTP_SERVER_REQUEST_DURATION_SECONDS, LABEL_HTTP_STATUS_CLASS => status_class),
            failures: counter!(METRIC_HTTP_SERVER_FAILURES_TOTAL, LABEL_HTTP_STATUS_CLASS => status_class),
            response_body_size: histogram!(METRIC_HTTP_SERVER_RESPONSE_BODY_SIZE_BYTES, LABEL_HTTP_STATUS_CLASS => status_class),
        }
    }
}

#[derive(Clone, Debug)]
struct RpcRequestTarget {
    uri: Uri,
    method: Method,
}

#[derive(Clone, Debug)]
struct RpcRequestAuthority(Option<String>);

/// Set by `check_auth` once the caller's internode request HMAC has been verified.
///
/// Boot-epoch and capability response proofs are HMACs keyed with the internode RPC secret over
/// caller-known values, so `RpcRequestPathService` only emits them when this marker is raised.
#[derive(Clone, Debug, Default)]
struct RpcSignatureVerified {
    verified: Arc<AtomicBool>,
    audience: Arc<std::sync::Mutex<Option<String>>>,
}

impl RpcSignatureVerified {
    fn mark_verified_with_audience(&self, audience: &str) {
        if let Ok(mut guard) = self.audience.lock() {
            *guard = Some(audience.to_string());
        }
        self.verified.store(true, Ordering::Release);
    }

    fn is_verified(&self) -> bool {
        self.verified.load(Ordering::Acquire)
    }

    fn verified_audience(&self) -> Option<String> {
        self.audience.lock().ok().and_then(|guard| guard.clone())
    }
}

/// Send frequent unary calls to the same intercepted, size-limited server
/// without allocating a wildcard path capture and another pair of boxed bodies.
/// Keep the full router for control services and all other methods.
fn node_rpc_routes<B>(
    node: NodeServiceServer<impl NodeService>,
    controls: Routes,
) -> impl Service<HttpRequest<B>, Response = Response<tonic::body::Body>, Error = std::convert::Infallible, Future: Send> + Clone
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<tower::BoxError>,
{
    use futures::{TryFutureExt as _, future::Either};
    use tonic::body::Body;
    use tower::ServiceExt as _;

    let node = InterceptedService::new(node, check_auth);
    let routes = controls.add_service(node.clone()).prepare();
    tower::service_fn(move |req: HttpRequest<B>| {
        if req.method() == Method::POST
            && matches!(
                req.uri().path(),
                "/node_service.NodeService/Lock"
                    | "/node_service.NodeService/UnLock"
                    | "/node_service.NodeService/ReadVersion"
                    | "/node_service.NodeService/RenameData"
                    | "/node_service.NodeService/Delete"
            )
        {
            Either::Left(
                node.clone()
                    .oneshot(req.map(Body::new))
                    .map_ok(|response| response.map(Body::new)),
            )
        } else {
            Either::Right(routes.clone().oneshot(req))
        }
    })
}

#[derive(Clone)]
struct RpcRequestPathService<S> {
    inner: S,
    #[cfg(test)]
    test_topology_fingerprint: Option<String>,
}

#[derive(Clone, Copy)]
struct RpcBackgroundAdmissionReady;

struct RpcCompletionBody<B> {
    inner: B,
    started_at: Instant,
    header_status: Option<TelemetryTraceStatus>,
    complete: bool,
}

impl<B> RpcCompletionBody<B> {
    fn new(inner: B, started_at: Instant, header_status: Option<TelemetryTraceStatus>) -> Self {
        Self {
            inner,
            started_at,
            header_status,
            complete: false,
        }
    }

    fn complete(&mut self, status: TelemetryTraceStatus) {
        if self.complete {
            return;
        }
        self.complete = true;
        telemetry_trace_emit(|| {
            TelemetryTraceEvent::new(TelemetryTraceOperation::InternalRpc, self.started_at.elapsed(), status)
        });
    }
}

impl<B> http_body::Body for RpcCompletionBody<B>
where
    B: http_body::Body<Data = Bytes> + Unpin,
{
    type Data = Bytes;
    type Error = B::Error;

    fn is_end_stream(&self) -> bool {
        self.complete || self.inner.is_end_stream()
    }

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<http_body::Frame<Self::Data>, Self::Error>>> {
        match Pin::new(&mut self.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(trailers) = frame.trailers_ref() {
                    let status = grpc_telemetry_status(trailers).unwrap_or(TelemetryTraceStatus::Error);
                    self.complete(status);
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(error))) => {
                self.complete(TelemetryTraceStatus::Error);
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                let status = self.header_status.unwrap_or(TelemetryTraceStatus::Error);
                self.complete(status);
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

impl<B> Drop for RpcCompletionBody<B> {
    fn drop(&mut self) {
        if !self.complete {
            self.complete(self.header_status.unwrap_or(TelemetryTraceStatus::Error));
        }
    }
}

fn grpc_telemetry_status(headers: &HeaderMap) -> Option<TelemetryTraceStatus> {
    headers.get("grpc-status").map(|status| {
        if status == "0" {
            TelemetryTraceStatus::Ok
        } else {
            TelemetryTraceStatus::Error
        }
    })
}

impl<S> RpcRequestPathService<S> {
    fn new(inner: S) -> Self {
        Self {
            inner,
            #[cfg(test)]
            test_topology_fingerprint: None,
        }
    }

    #[cfg(test)]
    fn with_test_topology_fingerprint(inner: S, topology_fingerprint: impl Into<String>) -> Self {
        Self {
            inner,
            test_topology_fingerprint: Some(topology_fingerprint.into()),
        }
    }
}

impl<S, B, ResBody> Service<HttpRequest<B>> for RpcRequestPathService<S>
where
    S: Service<HttpRequest<B>, Response = Response<ResBody>>,
    S::Error: Send + 'static,
    S::Future: Send + 'static,
    B: Send + 'static,
    ResBody: http_body::Body<Data = Bytes> + Unpin + Send + 'static,
{
    type Response = Response<RpcCompletionBody<ResBody>>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: HttpRequest<B>) -> Self::Future {
        let started_at = Instant::now();
        let background = storage::rpc_background_admission(req.headers()).ok() == Some(true);
        let resource_context = background
            .then(crate::startup_background::background_node_admission)
            .flatten()
            .map(storage::RemoteBackgroundIo::new);
        if resource_context.is_some() {
            req.extensions_mut().insert(RpcBackgroundAdmissionReady);
        }
        let request_authority = req
            .uri()
            .authority()
            .map(|authority| authority.as_str().to_string())
            .or_else(|| {
                req.headers()
                    .get(http::header::HOST)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_string)
            });
        let target = RpcRequestTarget {
            uri: req.uri().clone(),
            method: req.method().clone(),
        };
        req.extensions_mut().insert(target);
        req.extensions_mut().insert(RpcRequestAuthority(request_authority));
        let signature_verified = RpcSignatureVerified::default();
        req.extensions_mut().insert(signature_verified.clone());
        let msgpack_manifest_capability_requested = storage::tonic_msgpack_manifest_capability_requested(req.headers());
        let challenge = tonic_boot_epoch_challenge(req.headers()).ok().flatten();
        #[cfg(test)]
        let test_topology_fingerprint = self.test_topology_fingerprint.clone();
        let future = self.inner.call(req);
        Box::pin(async move {
            let mut response = storage::with_remote_background_io(resource_context, async move {
                let result = future.await;
                let succeeded = result.as_ref().is_ok_and(|response| {
                    response.status().is_success() && response.headers().get("grpc-status").is_none_or(|status| status == "0")
                });
                if !succeeded {
                    storage::RemoteBackgroundIo::discard_current_progress();
                }
                result
            })
            .await?;
            // Answer the challenge only after `check_auth` verified the caller's request HMAC.
            // Unauthenticated, forged, or unrouted requests must never receive secret-keyed proofs.
            let response_headers = challenge.filter(|_| signature_verified.is_verified()).and_then(|challenge| {
                signature_verified
                    .verified_audience()
                    .or_else(|| storage::try_current_local_node_name().and_then(|node| normalize_tonic_rpc_audience(&node).ok()))
                    .and_then(|audience| {
                        #[cfg(test)]
                        if let Some(topology_fingerprint) = test_topology_fingerprint.as_deref() {
                            return storage::tonic_boot_epoch_response_headers_with_capabilities(
                                &audience,
                                challenge,
                                msgpack_manifest_capability_requested,
                                Some(storage::CapabilityBitsetAdvertisement {
                                    bitset_version: storage::RPC_CAPABILITY_BITSET_VERSION_V1,
                                    supported_reader_bits: storage::FleetCapabilityRuntime::local_supported_reader_bits(),
                                    active_writer_bits: storage::fleet_capability_runtime().load(),
                                    topology_fingerprint,
                                }),
                            )
                            .ok();
                        }
                        storage::tonic_boot_epoch_response_headers_with_local_fleet_capabilities(
                            &audience,
                            challenge,
                            msgpack_manifest_capability_requested,
                        )
                        .ok()
                    })
            });
            if let Some(headers) = response_headers {
                response.headers_mut().extend(headers);
            }
            let header_status = grpc_telemetry_status(response.headers());
            let (parts, body) = response.into_parts();
            let tracked = RpcCompletionBody::new(body, started_at, header_status);
            Ok(Response::from_parts(parts, tracked))
        })
    }
}

#[inline]
fn http_method_index(method: &Method) -> usize {
    match method.as_str() {
        "GET" => HTTP_METHOD_GET_INDEX,
        "PUT" => HTTP_METHOD_PUT_INDEX,
        "POST" => HTTP_METHOD_POST_INDEX,
        "DELETE" => HTTP_METHOD_DELETE_INDEX,
        "HEAD" => HTTP_METHOD_HEAD_INDEX,
        "OPTIONS" => HTTP_METHOD_OPTIONS_INDEX,
        "PATCH" => HTTP_METHOD_PATCH_INDEX,
        "CONNECT" => HTTP_METHOD_CONNECT_INDEX,
        "TRACE" => HTTP_METHOD_TRACE_INDEX,
        _ => HTTP_METHOD_OTHER_INDEX,
    }
}

#[inline]
fn http_method_metrics(method: &Method) -> &'static HttpMethodMetrics {
    &HTTP_METHOD_METRICS[http_method_index(method)]
}

#[inline]
fn status_class_index(status: http::StatusCode) -> usize {
    match status.as_u16() / 100 {
        1..=5 => usize::from(status.as_u16() / 100 - 1),
        _ => HTTP_STATUS_UNKNOWN_INDEX,
    }
}

#[inline]
fn http_status_class_metrics(status: http::StatusCode) -> &'static HttpStatusClassMetrics {
    &HTTP_STATUS_CLASS_METRICS[status_class_index(status)]
}

#[inline]
fn usize_to_u64_saturating(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

#[inline]
fn duration_ms(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}

#[inline]
fn record_response_body_chunk_observation(chunk_len: usize, latency: Duration) {
    if !rustfs_io_metrics::metrics_enabled() {
        return;
    }

    RESP_BODY_CHUNK_SIZE_HISTOGRAM.record(chunk_len as f64);
    RESP_BODY_CHUNK_LATENCY_HISTOGRAM.record(latency.as_secs_f64());
}

#[inline]
fn record_response_body_stream_duration(stream_duration: Duration) {
    if !rustfs_io_metrics::metrics_enabled() {
        return;
    }

    RESP_BODY_STREAM_DURATION_HISTOGRAM.record(stream_duration.as_secs_f64());
}

fn record_tls_handshake_failure(role: ListenerRole, peer_addr: &str, kind: TlsHandshakeFailureKind, err: &dyn std::fmt::Display) {
    counter!("rustfs_tls_handshake_failures", "failure_type" => kind.as_str(), "listener" => role.metric_label()).increment(1);
    match kind {
        TlsHandshakeFailureKind::UnexpectedEof => {
            debug!(
                event = EVENT_TLS_HANDSHAKE_FAILED,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_TLS,
                peer_addr = %peer_addr,
                failure_type = kind.as_str(),
                error = %err,
                result = "client_disconnect",
                "TLS handshake failed"
            );
        }
        TlsHandshakeFailureKind::ProtocolVersion | TlsHandshakeFailureKind::Certificate | TlsHandshakeFailureKind::Alert => {
            warn!(
                event = EVENT_TLS_HANDSHAKE_FAILED,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_TLS,
                peer_addr = %peer_addr,
                failure_type = kind.as_str(),
                error = %err,
                result = "client_error",
                "TLS handshake failed"
            );
        }
        TlsHandshakeFailureKind::Timeout => {
            warn!(
                event = EVENT_TLS_HANDSHAKE_FAILED,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_TLS,
                peer_addr = %peer_addr,
                failure_type = kind.as_str(),
                error = %err,
                result = "client_timeout",
                "TLS handshake failed"
            );
        }
        TlsHandshakeFailureKind::Unknown => {
            error!(
                event = EVENT_TLS_HANDSHAKE_FAILED,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_TLS,
                peer_addr = %peer_addr,
                failure_type = kind.as_str(),
                error = %err,
                result = "transport_error",
                "TLS handshake failed"
            );
        }
    }
}

fn log_transport_closed(peer_addr: &str, error_kind: &str, error_message: &str, result: &str) {
    debug!(
        event = EVENT_HTTP_TRANSPORT_CLOSED,
        component = LOG_COMPONENT_SERVER,
        subsystem = LOG_SUBSYSTEM_TRANSPORT,
        peer_addr = %peer_addr,
        error_kind,
        error = %error_message,
        result,
        "HTTP transport closed"
    );
}

fn log_transport_failed(peer_addr: &str, error_kind: &str, error_message: &str) {
    warn!(
        event = EVENT_HTTP_TRANSPORT_FAILED,
        component = LOG_COMPONENT_SERVER,
        subsystem = LOG_SUBSYSTEM_TRANSPORT,
        peer_addr = %peer_addr,
        error_kind,
        error = %error_message,
        result = "transport_error",
        "HTTP transport failed"
    );
}

fn format_peer_addr(real_ip: Option<IpAddr>, remote_addr: Option<SocketAddr>) -> String {
    real_ip
        .map(|addr| addr.to_string())
        .or_else(|| remote_addr.map(|addr| addr.to_string()))
        .unwrap_or_else(|| "unknown".to_string())
}

fn request_peer_addr<B>(request: &HttpRequest<B>) -> String {
    format_peer_addr(
        request.extensions().get::<ClientInfo>().map(|info| info.real_ip),
        request.extensions().get::<RemoteAddr>().map(|addr| addr.0),
    )
}

#[inline]
fn record_active_http_requests(delta: i64) {
    let next = if delta >= 0 {
        ACTIVE_HTTP_REQUESTS.fetch_add(delta as u64, Ordering::Relaxed) + delta as u64
    } else {
        let decrement = (-delta) as u64;
        ACTIVE_HTTP_REQUESTS
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| Some(current.saturating_sub(decrement)))
            .unwrap_or_else(|current| current)
            .saturating_sub(decrement)
    };
    ACTIVE_HTTP_REQUESTS_GAUGE.set(next as f64);
}

#[inline]
fn record_http_transport_streaming_body_failure() {
    rustfs_io_metrics::record_get_object_streaming_body_failure(rustfs_io_metrics::GetObjectStreamingBodyFailure {
        stage: HTTP_STREAMING_BODY_FAILURE_STAGE_TRANSPORT,
        reason: HTTP_STREAMING_BODY_FAILURE_REASON_TRANSPORT,
        error_class: HTTP_STREAMING_BODY_FAILURE_CLASS_TRANSPORT,
        strategy: HTTP_STREAMING_BODY_FAILURE_UNKNOWN,
        buffer_source: HTTP_STREAMING_BODY_FAILURE_UNKNOWN,
        size_bucket: rustfs_io_metrics::GET_OBJECT_SIZE_BUCKET_UNKNOWN,
        emitted_bytes: 0,
        remaining_bytes: 0,
    });
}

#[inline]
fn record_http_transport_failure_if_body_error(error: &ServerErrorsFailureClass) {
    if matches!(error, ServerErrorsFailureClass::Error(_)) {
        record_http_transport_streaming_body_failure();
    }
}

pub(crate) fn active_http_requests() -> u64 {
    ACTIVE_HTTP_REQUESTS.load(Ordering::Relaxed)
}

/// RAII guard that increments the in-flight HTTP request gauge on construction
/// and decrements it exactly once on drop.
///
/// backlog#806-35: the gauge used to be maintained with tower-http `TraceLayer`
/// hooks — `on_request` (+1), `on_response` (-1) and `on_failure` (-1). With
/// the default `ServerErrorsAsFailures` classifier a 5xx response fires BOTH
/// `on_response` AND `on_failure`, so every 5xx decremented the gauge twice
/// (net -1), and a streaming 200 that failed mid-body did the same. The gauge
/// therefore drifted downward / underflowed, corrupting the readiness
/// busy-protection signal (see `alias_busy_threshold_exceeded`). Counting with
/// a guard tied to the response future's lifetime makes the delta exactly-once
/// for 2xx, 5xx, streaming errors, and no-response transport errors alike.
struct InFlightGuard;

impl InFlightGuard {
    fn new() -> Self {
        record_active_http_requests(1);
        Self
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        record_active_http_requests(-1);
    }
}

/// Tower layer that maintains the in-flight HTTP request gauge with an
/// [`InFlightGuard`], replacing the previous (double-counting) `TraceLayer`
/// hook arithmetic. See [`InFlightGuard`] for the backlog#806-35 rationale.
#[derive(Clone, Copy, Default)]
struct InFlightLayer;

impl<S> tower::Layer<S> for InFlightLayer {
    type Service = InFlightService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        InFlightService { inner }
    }
}

#[derive(Clone)]
struct InFlightService<S> {
    inner: S,
}

pin_project_lite::pin_project! {
    struct InFlightFuture<F> {
        #[pin]
        inner: F,
        guard: Option<InFlightGuard>,
    }
}

impl<F: Future> Future for InFlightFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        struct ReleaseUnlessPending<'a>(&'a mut Option<InFlightGuard>, bool);

        impl Drop for ReleaseUnlessPending<'_> {
            fn drop(&mut self) {
                if !self.1 {
                    let _ = self.0.take();
                }
            }
        }

        let this = self.project();
        let mut release = ReleaseUnlessPending(this.guard, false);
        let poll = this.inner.poll(cx);
        if poll.is_pending() {
            release.1 = true;
        }
        poll
    }
}

impl<S, B, ResBody> Service<HttpRequest<B>> for InFlightService<S>
where
    S: Service<HttpRequest<B>, Response = Response<ResBody>>,
{
    type Response = Response<ResBody>;
    type Error = S::Error;
    type Future = InFlightFuture<S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: HttpRequest<B>) -> Self::Future {
        let guard = InFlightGuard::new();
        InFlightFuture {
            inner: self.inner.call(req),
            guard: Some(guard),
        }
    }
}

#[derive(Default)]
struct HttpJoinState {
    handles: FuturesUnordered<tokio::task::JoinHandle<()>>,
    first_error: Option<Arc<tokio::task::JoinError>>,
    failures: u64,
    aborted: Option<HashSet<tokio::task::Id>>,
}

const HTTP_FORCED_RETIREMENT_TIMEOUT: Duration = Duration::from_secs(1);

impl HttpJoinState {
    fn record(&mut self, result: std::result::Result<(), tokio::task::JoinError>) -> Option<tokio::task::JoinError> {
        if let Err(error) = result {
            if error.is_cancelled() && self.aborted.as_ref().is_some_and(|aborted| aborted.contains(&error.id())) {
                return None;
            }
            self.failures = self.failures.saturating_add(1);
            if self.first_error.is_none() {
                self.first_error = Some(Arc::new(error));
            } else {
                return Some(error);
            }
        }
        None
    }
}

struct HttpTasks {
    tracker: TaskTracker,
    joins: parking_lot::Mutex<HttpJoinState>,
    registered: tokio::sync::Notify,
    #[cfg(test)]
    control: parking_lot::Mutex<Option<Arc<HttpLeafTestControl>>>,
}

/// Listener-local executor for original connection, H2 stream and body-drain futures.
#[derive(Clone)]
struct HttpTaskExecutor(Arc<HttpTasks>);

impl HttpTaskExecutor {
    fn new() -> Self {
        Self(Arc::new(HttpTasks {
            tracker: TaskTracker::new(),
            joins: parking_lot::Mutex::new(HttpJoinState::default()),
            registered: tokio::sync::Notify::new(),
            #[cfg(test)]
            control: parking_lot::Mutex::new(None),
        }))
    }

    #[cfg(test)]
    fn test_control(&self) -> Option<Arc<HttpLeafTestControl>> {
        self.0.control.lock().clone()
    }

    fn spawn(&self, future: impl std::future::Future<Output = ()> + Send + 'static) -> Option<tokio::task::Id> {
        self.reap_ready();
        let joins = self.0.joins.lock();
        if joins.aborted.is_some() {
            return None;
        }
        let tracked = self.0.tracker.track_future(future);
        let handle = tokio::spawn(tracked);
        let id = handle.id();
        joins.handles.push(handle);
        drop(joins);
        // FuturesUnordered::push does not poll a newly registered JoinHandle.
        self.0.registered.notify_one();
        Some(id)
    }

    fn abort_remaining(&self) {
        let mut joins = self.0.joins.lock();
        // Seal descendant registration under the same lock used to publish handles.
        // Handles taken by join() have already dropped every tracked future.
        joins.aborted = Some(
            joins
                .handles
                .iter()
                .filter(|handle| !handle.is_finished())
                .map(|handle| {
                    handle.abort();
                    handle.id()
                })
                .collect(),
        );
    }

    fn record_join(&self, result: std::result::Result<(), tokio::task::JoinError>) {
        let discarded = { self.0.joins.lock().record(result) };
        // Drop all but the first panic payload outside the short collection lock.
        drop(discarded);
    }

    fn reap_ready(&self) {
        use futures::{FutureExt as _, StreamExt as _};
        // Bound each synchronous sweep so stop observation cannot be starved by a
        // continuous stream of ready children. Every submission also services this queue.
        for _ in 0..64 {
            let result = { self.0.joins.lock().handles.next().now_or_never().flatten() };
            match result {
                Some(result) => self.record_join(result),
                None => break,
            }
        }
    }

    async fn reap_one(&self) {
        use futures::StreamExt as _;
        loop {
            let registered = self.0.registered.notified();
            tokio::pin!(registered);
            registered.as_mut().enable();
            let ready = std::future::poll_fn(|cx| {
                let result = { self.0.joins.lock().handles.poll_next_unpin(cx) };
                match result {
                    Poll::Ready(Some(result)) => Poll::Ready(result),
                    Poll::Ready(None) | Poll::Pending => Poll::Pending,
                }
            });
            tokio::select! {
                result = ready => { self.record_join(result); return; }
                () = registered.as_mut() => {}
            }
        }
    }

    async fn join(&self) -> (Option<Arc<tokio::task::JoinError>>, u64) {
        use futures::StreamExt as _;
        // The accept root has stopped. Every remaining factory runs within a tracked
        // parent, and registers a descendant before that parent's tracked future ends.
        self.0.tracker.close();
        self.0.tracker.wait().await;
        let mut handles = {
            let mut joins = self.0.joins.lock();
            std::mem::take(&mut joins.handles)
        };
        // Tracker emptiness can precede Tokio's completed JoinHandle by a small window.
        while let Some(result) = handles.next().await {
            self.record_join(result);
        }
        let mut joins = self.0.joins.lock();
        (joins.first_error.take(), joins.failures)
    }
}

impl<F> hyper::rt::Executor<F> for HttpTaskExecutor
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    fn execute(&self, future: F) {
        let _ = self.spawn(future);
    }
}

async fn retire_http12_children(
    graceful: impl std::future::Future<Output = ()>,
    tasks: HttpTaskExecutor,
    deadline: tokio::time::Instant,
    unverified_h3: bool,
    unverified_tls_reloader: bool,
    active_connections: usize,
) -> Http12ShutdownOutcome {
    let started = tokio::time::Instant::now();
    let graceful_complete = AtomicBool::new(false);
    #[cfg(test)]
    if let Some(control) = tasks.test_control() {
        *control.deadline.lock() = Some(deadline);
        control.shutdown_started.cancel();
    }
    let drain = async {
        graceful.await;
        graceful_complete.store(true, Ordering::Relaxed);
        debug!(
            event = EVENT_HTTP_CONNECTION_DRAIN,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_TRANSPORT,
            state = "graceful_retired",
            elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
            tracked_futures = tasks.0.tracker.len(),
            "HTTP graceful shutdown retired"
        );
        #[cfg(test)]
        if let Some(control) = tasks.test_control() {
            control.graceful_finished.cancel();
        }
        tasks.join().await
    };
    tokio::pin!(drain);
    let observed = tokio::time::timeout_at(deadline, drain.as_mut()).await;
    let deadline_missed = observed.is_err() || tokio::time::Instant::now() >= deadline;
    if deadline_missed {
        let budget = deadline.saturating_duration_since(started);
        warn!(
            event = EVENT_HTTP_CONNECTION_DRAIN,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_TRANSPORT,
            state = "timeout",
            phase = if observed.is_ok() {
                "completion_observed"
            } else if graceful_complete.load(Ordering::Relaxed) {
                "child_join"
            } else {
                "graceful"
            },
            elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
            budget_ms = budget.as_secs_f64() * 1000.0,
            tracked_futures = tasks.0.tracker.len(),
            active_connections,
            timeout_secs = budget.as_secs() + u64::from(budget.subsec_nanos() != 0),
            "HTTP connection drain timed out"
        );
    }
    let forced = observed.is_err();
    let retirement = match observed {
        Ok(result) => Some(result),
        Err(_) => {
            tasks.abort_remaining();
            tokio::time::timeout(HTTP_FORCED_RETIREMENT_TIMEOUT, drain.as_mut())
                .await
                .ok()
        }
    };
    let children_joined = retirement.is_some();
    let (first_child_error, child_failures) = retirement.unwrap_or_else(|| {
        let joins = tasks.0.joins.lock();
        (joins.first_error.clone(), joins.failures)
    });
    let state = if children_joined {
        "children_retired"
    } else {
        "children_unconfirmed"
    };
    debug!(
        event = EVENT_HTTP_CONNECTION_DRAIN,
        component = LOG_COMPONENT_SERVER,
        subsystem = LOG_SUBSYSTEM_TRANSPORT,
        state,
        deadline_missed,
        forced,
        child_failures,
        elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
        "HTTP child tasks retired"
    );
    Http12ShutdownOutcome {
        deadline_missed,
        children_joined,
        first_child_error,
        child_failures,
        unverified_h3,
        unverified_tls_reloader,
        tls_reloader: None,
    }
}

#[cfg(feature = "http3")]
async fn retire_http3_after_tls_startup_failure(
    shutdown: &tokio::sync::broadcast::Sender<()>,
    task: Option<tokio::task::JoinHandle<()>>,
    reload: super::tls_material::TlsMaterialError,
) -> super::tls_material::TlsMaterialError {
    let _ = shutdown.send(());
    if let Some(task) = task
        && let Err(error) = task.await
    {
        return super::tls_material::TlsMaterialError::ReloadStartupCleanup {
            reload: Box::new(reload),
            http3_join_error: Arc::new(error),
        };
    }
    reload
}

pub(super) async fn retire_tls_reloader(
    task: &super::tls_material::TlsReloadTask,
    outcome: &mut Http12ShutdownOutcome,
    deadline: tokio::time::Instant,
) {
    let started = tokio::time::Instant::now();
    let stop = task.wait_stopped();
    tokio::pin!(stop);
    let observed = tokio::time::timeout_at(deadline, stop.as_mut()).await;
    let deadline_missed = observed.is_err() || tokio::time::Instant::now() >= deadline;
    outcome.deadline_missed |= deadline_missed;
    if deadline_missed {
        warn!(
            event = EVENT_HTTP_CONNECTION_DRAIN,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_TRANSPORT,
            state = "timeout",
            phase = "tls_reloader",
            elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
            budget_ms = deadline.saturating_duration_since(started).as_secs_f64() * 1000.0,
            "TLS reloader retirement timed out"
        );
    }
    outcome.unverified_tls_reloader = true;
    outcome.tls_reloader = match observed {
        Ok(receipt) => Some(receipt),
        // The reload driver may own a blocking file read. Keep its original
        // receipt unconfirmed if the shared read outlives this budget.
        Err(_) => tokio::time::timeout(HTTP_FORCED_RETIREMENT_TIMEOUT, stop.as_mut()).await.ok(),
    };
    debug!(
        event = EVENT_HTTP_CONNECTION_DRAIN,
        component = LOG_COMPONENT_SERVER,
        subsystem = LOG_SUBSYSTEM_TRANSPORT,
        state = if outcome.tls_reloader.is_some() {
            "tls_reloader_retired"
        } else {
            "tls_reloader_unconfirmed"
        },
        deadline_missed,
        elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
        "TLS reloader retired"
    );
}

#[cfg(test)]
pub(crate) async fn test_retire_http12_scope(
    future: impl std::future::Future<Output = ()> + Send + 'static,
    deadline: tokio::time::Instant,
) -> Http12ShutdownOutcome {
    let tasks = HttpTaskExecutor::new();
    let _ = tasks.spawn(future);
    retire_http12_children(std::future::ready(()), tasks, deadline, false, false, 0).await
}

#[cfg(test)]
pub(crate) async fn test_retire_http12_scope_with_panicked_child() -> Http12ShutdownOutcome {
    let tasks = HttpTaskExecutor::new();
    let _ = tasks.spawn(async { panic!("expected HTTP scoped child panic") });
    tokio::time::timeout(Duration::from_secs(5), tasks.reap_one())
        .await
        .expect("record the real child panic before retiring");
    retire_http12_children(std::future::ready(()), tasks, tokio::time::Instant::now(), false, false, 0).await
}

#[cfg(test)]
#[derive(Default)]
struct HttpLeafTestControl {
    tls_handshake_started: tokio_util::sync::CancellationToken,
    body_entered: tokio_util::sync::CancellationToken,
    body_release: tokio_util::sync::CancellationToken,
    drain_entered: tokio_util::sync::CancellationToken,
    drain_release: tokio_util::sync::CancellationToken,
    hold_drains: std::sync::atomic::AtomicBool,
    shutdown_started: tokio_util::sync::CancellationToken,
    graceful_finished: tokio_util::sync::CancellationToken,
    drain_started: tokio_util::sync::CancellationToken,
    drain_ended: tokio_util::sync::CancellationToken,
    connection_abort: parking_lot::Mutex<Option<tokio::task::AbortHandle>>,
    deadline: parking_lot::Mutex<Option<tokio::time::Instant>>,
    panic_task: parking_lot::Mutex<Option<tokio::task::Id>>,
    connection_task: parking_lot::Mutex<Option<tokio::task::Id>>,
    peer_refresh_task: parking_lot::Mutex<Option<tokio::task::Id>>,
    tasks: parking_lot::Mutex<std::sync::Weak<HttpTasks>>,
}

#[cfg(test)]
struct HttpLeafTestBody<B> {
    inner: Pin<Box<B>>,
    control: Option<Arc<HttpLeafTestControl>>,
    release: Option<Pin<Box<dyn std::future::Future<Output = ()> + Send>>>,
    panic: bool,
}

#[cfg(test)]
impl<B: http_body::Body> http_body::Body for HttpLeafTestBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if this.panic {
            if let Some(control) = &this.control {
                *control.panic_task.lock() = Some(tokio::task::id());
            }
            panic!("expected HTTP leaf body-task panic outside middleware catch");
        }
        if let Some(release) = &mut this.release {
            if let Some(control) = &this.control {
                control.body_entered.cancel();
            }
            if std::future::Future::poll(release.as_mut(), cx).is_pending() {
                return Poll::Pending;
            }
            this.release = None;
        }
        this.inner.as_mut().poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        !self.panic && self.release.is_none() && self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        if self.panic || self.release.is_some() {
            http_body::SizeHint::default()
        } else {
            self.inner.size_hint()
        }
    }
}

#[cfg(test)]
#[derive(Clone)]
struct HttpLeafTestService<S> {
    inner: S,
    control: Option<Arc<HttpLeafTestControl>>,
}

#[cfg(test)]
impl<S, B, R> hyper::service::Service<HttpRequest<B>> for HttpLeafTestService<S>
where
    S: hyper::service::Service<HttpRequest<B>, Response = Response<R>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    R: http_body::Body + Send + 'static,
{
    type Response = Response<HttpLeafTestBody<R>>;
    type Error = S::Error;
    type Future = Pin<Box<dyn std::future::Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn call(&self, request: HttpRequest<B>) -> Self::Future {
        let hold = request.uri().path() == "/__http_leaf_hold";
        let panic = request.uri().path() == "/__http_leaf_panic";
        let control = self.control.clone();
        let future = self.inner.call(request);
        Box::pin(async move {
            let mut response = future.await?;
            if control.is_some() && (hold || panic) {
                response.headers_mut().remove(http::header::CONTENT_LENGTH);
                response.headers_mut().remove(http::header::TRANSFER_ENCODING);
            }
            Ok(response.map(|body| HttpLeafTestBody {
                inner: Box::pin(body),
                release: if hold {
                    control.as_ref().map(|control| {
                        Box::pin(control.body_release.clone().cancelled_owned())
                            as Pin<Box<dyn std::future::Future<Output = ()> + Send>>
                    })
                } else {
                    None
                },
                panic: control.is_some() && panic,
                control,
            }))
        })
    }
}

#[derive(Clone)]
struct EarlyResponseBodyService<S> {
    inner: S,
    idle_timeout: Duration,
    task_owner: Option<HttpTaskExecutor>,
}

impl<S> EarlyResponseBodyService<S> {
    fn new(inner: S, idle_timeout: Duration) -> Self {
        Self {
            inner,
            idle_timeout,
            task_owner: None,
        }
    }

    fn with_task_owner(mut self, owner: HttpTaskExecutor) -> Self {
        self.task_owner = Some(owner);
        self
    }
}

struct EarlyResponseBodyState<B> {
    abandoned: parking_lot::Mutex<Option<B>>,
    body_polled: AtomicBool,
}

impl<B> Default for EarlyResponseBodyState<B> {
    fn default() -> Self {
        Self {
            abandoned: parking_lot::Mutex::new(None),
            body_polled: AtomicBool::new(false),
        }
    }
}

impl<B> EarlyResponseBodyState<B> {
    fn abandon(&self, body: B) {
        let previous = self.abandoned.lock().replace(body);
        debug_assert!(previous.is_none(), "a request can abandon its body only once");
    }

    fn take_abandoned(&self) -> Option<B> {
        self.abandoned.lock().take()
    }

    fn mark_polled(&self) {
        self.body_polled.store(true, Ordering::Release);
    }

    fn was_polled(&self) -> bool {
        self.body_polled.load(Ordering::Acquire)
    }
}

/// Request body passed into the S3 stack while retaining ownership of the raw transport
/// body if an operation returns before consuming it.
///
/// Hyper closes the HTTP/1 read side as soon as an [`Incoming`] receiver is
/// dropped before EOF. A streaming reverse proxy can still be writing at that
/// point and turns the resulting `EPIPE` into a 502, hiding RustFS's actual S3
/// error response. Moving the raw body back to the outer service keeps Hyper's
/// receiver alive without running payload hashing or signature transforms.
struct EarlyResponseBody<B>
where
    B: http_body::Body<Data = Bytes> + Unpin,
{
    inner: Option<B>,
    state: Option<Arc<EarlyResponseBodyState<B>>>,
    complete: bool,
}

impl<B> EarlyResponseBody<B>
where
    B: http_body::Body<Data = Bytes> + Unpin,
{
    fn new(body: B, state: Option<Arc<EarlyResponseBodyState<B>>>) -> Self {
        Self {
            inner: Some(body),
            state,
            complete: false,
        }
    }
}

impl<B> http_body::Body for EarlyResponseBody<B>
where
    B: http_body::Body<Data = Bytes> + Unpin,
{
    type Data = Bytes;
    type Error = B::Error;

    fn is_end_stream(&self) -> bool {
        self.complete || self.inner.as_ref().is_none_or(|body| body.is_end_stream())
    }

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<http_body::Frame<Self::Data>, Self::Error>>> {
        if let Some(state) = self.state.as_ref() {
            state.mark_polled();
        }
        let Some(body) = self.inner.as_mut() else {
            self.complete = true;
            return Poll::Ready(None);
        };

        match Pin::new(body).poll_frame(cx) {
            Poll::Ready(None) => {
                self.complete = true;
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(err))) => {
                self.complete = true;
                Poll::Ready(Some(Err(err)))
            }
            other => other,
        }
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner
            .as_ref()
            .map_or_else(http_body::SizeHint::default, |body| body.size_hint())
    }
}

impl<B> Drop for EarlyResponseBody<B>
where
    B: http_body::Body<Data = Bytes> + Unpin,
{
    fn drop(&mut self) {
        if self.complete {
            return;
        }
        let Some(state) = self.state.as_ref() else {
            return;
        };
        let Some(body) = self.inner.take() else {
            return;
        };
        if body.is_end_stream() {
            return;
        }

        state.abandon(body);
    }
}

#[derive(Clone, Copy)]
enum EarlyResponseBodyDrainResult {
    Completed,
    BodyError,
    IdleTimeout,
}

impl EarlyResponseBodyDrainResult {
    fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::BodyError => "body_error",
            Self::IdleTimeout => "idle_timeout",
        }
    }
}

struct EarlyResponseBodyDrainContext {
    real_ip: Option<IpAddr>,
    remote_addr: Option<SocketAddr>,
    method: Method,
    uri: Uri,
    status_code: u16,
    idle_timeout: Duration,
}

impl EarlyResponseBodyDrainContext {
    fn from_request<B>(request: &HttpRequest<B>, idle_timeout: Duration) -> Self {
        Self {
            real_ip: request.extensions().get::<ClientInfo>().map(|info| info.real_ip),
            remote_addr: request.extensions().get::<RemoteAddr>().map(|addr| addr.0),
            method: request.method().clone(),
            uri: request.uri().clone(),
            status_code: 0,
            idle_timeout,
        }
    }

    fn peer_addr(&self) -> String {
        format_peer_addr(self.real_ip, self.remote_addr)
    }
}

fn log_early_response_body_drain(result: EarlyResponseBodyDrainResult, context: &EarlyResponseBodyDrainContext) {
    match result {
        EarlyResponseBodyDrainResult::Completed => {}
        EarlyResponseBodyDrainResult::BodyError => {
            let peer_addr = context.peer_addr();
            let uri = redact_sensitive_uri_query(&context.uri);
            debug!(
                event = EVENT_HTTP_EARLY_RESPONSE_BODY_DRAIN,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_TRANSPORT,
                result = result.as_str(),
                peer_addr = %peer_addr,
                method = %context.method,
                uri = %uri,
                status_code = context.status_code,
                "HTTP early response body drain closed before EOF"
            );
        }
        EarlyResponseBodyDrainResult::IdleTimeout => {
            let peer_addr = context.peer_addr();
            let uri = redact_sensitive_uri_query(&context.uri);
            warn!(
                event = EVENT_HTTP_EARLY_RESPONSE_BODY_DRAIN,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_TRANSPORT,
                result = result.as_str(),
                peer_addr = %peer_addr,
                method = %context.method,
                uri = %uri,
                status_code = context.status_code,
                timeout_secs = context.idle_timeout.as_secs(),
                "HTTP early response body drain timed out"
            );
        }
    }
}

async fn drain_early_response_body<B>(mut body: B, idle_timeout: Duration) -> EarlyResponseBodyDrainResult
where
    B: http_body::Body<Data = Bytes> + Send + Unpin + 'static,
    B::Error: Send + 'static,
{
    loop {
        let next_frame = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx));
        let next_frame = if idle_timeout.is_zero() {
            next_frame.await
        } else {
            match tokio::time::timeout(idle_timeout, next_frame).await {
                Ok(frame) => frame,
                Err(_) => return EarlyResponseBodyDrainResult::IdleTimeout,
            }
        };

        match next_frame {
            Some(Ok(_)) => {}
            Some(Err(_)) => return EarlyResponseBodyDrainResult::BodyError,
            None => return EarlyResponseBodyDrainResult::Completed,
        }
    }
}

fn spawn_early_response_body_drain<B>(body: B, context: EarlyResponseBodyDrainContext, owner: Option<HttpTaskExecutor>)
where
    B: http_body::Body<Data = Bytes> + Send + Unpin + 'static,
    B::Error: Send + 'static,
{
    counter!(
        METRIC_HTTP_SERVER_EARLY_RESPONSE_BODY_DRAINS_TOTAL,
        LABEL_HTTP_BODY_DRAIN_RESULT => "started"
    )
    .increment(1);
    #[cfg(test)]
    let control = owner.as_ref().and_then(HttpTaskExecutor::test_control);
    let future = async move {
        #[cfg(test)]
        let _drain_lifetime = control.as_ref().map(|control| control.drain_ended.clone().drop_guard());
        #[cfg(test)]
        if let Some(control) = control.as_ref()
            && control.hold_drains.load(Ordering::Acquire)
        {
            control.drain_started.cancel();
        }
        let result = drain_early_response_body(body, context.idle_timeout).await;
        #[cfg(test)]
        if let Some(control) = control
            && control.hold_drains.load(Ordering::Acquire)
        {
            // The original raw body has ended and been dropped. Hold only this
            // actual task's final tail, independently of the connection lifetime.
            control.drain_entered.cancel();
            control.drain_release.cancelled().await;
        }
        counter!(
            METRIC_HTTP_SERVER_EARLY_RESPONSE_BODY_DRAINS_TOTAL,
            LABEL_HTTP_BODY_DRAIN_RESULT => result.as_str()
        )
        .increment(1);
        log_early_response_body_drain(result, &context);
    };
    if let Some(owner) = owner {
        owner.spawn(future);
    } else {
        // H3 and legacy standalone service construction have no HTTP/1-2 receipt.
        tokio::spawn(future);
    }
}

fn has_expect_100_continue(headers: &HeaderMap) -> bool {
    headers.get_all(http::header::EXPECT).iter().any(|value| {
        value
            .as_bytes()
            .split(|&b| b == b',')
            .any(|token| token.trim_ascii().eq_ignore_ascii_case(b"100-continue"))
    })
}

impl<S, B, ResBody, ServiceError> Service<HttpRequest<B>> for EarlyResponseBodyService<S>
where
    S: Service<HttpRequest<ObservedBody<EarlyResponseBody<B>>>, Response = Response<ResBody>, Error = ServiceError>
        + Send
        + 'static,
    <S as Service<HttpRequest<ObservedBody<EarlyResponseBody<B>>>>>::Future: Send + 'static,
    B: http_body::Body<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::error::Error + Send + Sync + 'static,
    ResBody: Send + 'static,
    ServiceError: Send + 'static,
{
    type Response = Response<ResBody>;
    type Error = ServiceError;
    type Future = DispatchFuture<S::Future, Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: HttpRequest<B>) -> Self::Future {
        let version = req.version();
        let is_http1 = matches!(version, Version::HTTP_10 | Version::HTTP_11);
        let body_is_empty = req.body().is_end_stream();
        let preserve_on_drop = is_http1 && !body_is_empty;
        // hyper skips sending `100 Continue` on empty HTTP/1.x requests (`DecodedLength::ZERO`) or
        // when a handler returns without polling the body. Older botocore clients (<= 1.42,
        // boto/botocore#3755) still send `Expect: 100-continue` on 0-byte PUTs and leave pooled
        // keep-alive sockets poisoned if the response stays open, deadlocking the next non-empty
        // PUT until client read_timeout. Close the HTTP/1.x connection cleanly without affecting
        // HTTP/2, HTTP/3, or normal non-empty uploads whose body is polled.
        let expect_continue = is_http1 && has_expect_100_continue(req.headers());
        let control = BodyReadControl::default();
        req.extensions_mut().insert(control.clone());

        let (state, drain_context, task_owner) = if preserve_on_drop {
            (
                Some(Arc::new(EarlyResponseBodyState::default())),
                Some(EarlyResponseBodyDrainContext::from_request(&req, self.idle_timeout)),
                self.task_owner.clone(),
            )
        } else {
            (None, None, None)
        };
        let guarded_req = req.map({
            let state = state.clone();
            move |body| ObservedBody::new(EarlyResponseBody::new(body, state), control)
        });
        let inner_fut = self.inner.call(guarded_req);
        if !preserve_on_drop && !expect_continue {
            return DispatchFuture::Left(inner_fut);
        }

        DispatchFuture::Right(Box::pin(async move {
            let result = inner_fut.await;
            if let Some(state) = state.as_ref()
                && let Some(abandoned) = state.take_abandoned()
            {
                return match result {
                    Ok(mut response) => {
                        response.headers_mut().insert(CONNECTION, HeaderValue::from_static("close"));
                        if let Some(mut drain_context) = drain_context {
                            drain_context.status_code = response.status().as_u16();
                            spawn_early_response_body_drain(abandoned, drain_context, task_owner);
                        }
                        Ok(response)
                    }
                    Err(err) => Err(err),
                };
            }
            if expect_continue && (body_is_empty || state.as_ref().is_some_and(|s| !s.was_polled())) {
                return result.map(|mut response| {
                    response.headers_mut().insert(CONNECTION, HeaderValue::from_static("close"));
                    response
                });
            }
            result
        }))
    }
}

/// The error of the S3 service under the middleware.
pub(crate) type EdgeError = Box<dyn std::error::Error + Send + Sync>;

enum EdgeBodyInner {
    Empty,
    Gateway(rustfs_gateway::Body),
    Boxed(http_body_util::combinators::UnsyncBoxBody<Bytes, EdgeError>),
}

/// The body of the S3 service under the middleware: whatever the gateway, the native console or a
/// refusal written in this file answers, behind one type the middleware is written against.
pub(crate) struct EdgeBody(EdgeBodyInner);

impl EdgeBody {
    pub(super) fn new<B>(body: B) -> Self
    where
        B: http_body::Body<Data = Bytes> + Send + 'static,
        B::Error: Into<EdgeError>,
    {
        use http_body_util::BodyExt;
        Self(EdgeBodyInner::Boxed(body.map_err(Into::into).boxed_unsync()))
    }

    pub(super) fn from_gateway(body: rustfs_gateway::Body) -> Self {
        Self(EdgeBodyInner::Gateway(body))
    }
}

impl Default for EdgeBody {
    fn default() -> Self {
        Self(EdgeBodyInner::Empty)
    }
}

impl From<Bytes> for EdgeBody {
    fn from(bytes: Bytes) -> Self {
        if bytes.is_empty() {
            Self(EdgeBodyInner::Empty)
        } else {
            Self::new(http_body_util::Full::new(bytes))
        }
    }
}

impl From<rustfs_s3_types::Body> for EdgeBody {
    fn from(body: rustfs_s3_types::Body) -> Self {
        Self::new(body)
    }
}

impl http_body::Body for EdgeBody {
    type Data = Bytes;
    type Error = EdgeError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<http_body::Frame<Self::Data>, Self::Error>>> {
        match &mut self.0 {
            EdgeBodyInner::Empty => Poll::Ready(None),
            EdgeBodyInner::Gateway(body) => Pin::new(body)
                .poll_frame(cx)
                .map(|opt| opt.map(|res| res.map_err(Into::into))),
            EdgeBodyInner::Boxed(body) => Pin::new(body).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match &self.0 {
            EdgeBodyInner::Empty => true,
            EdgeBodyInner::Gateway(body) => body.is_end_stream(),
            EdgeBodyInner::Boxed(body) => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> http_body::SizeHint {
        match &self.0 {
            EdgeBodyInner::Empty => http_body::SizeHint::with_exact(0),
            EdgeBodyInner::Gateway(body) => body.size_hint(),
            EdgeBodyInner::Boxed(body) => body.size_hint(),
        }
    }
}

#[cfg(feature = "corpus-record")]
mod corpus;

#[cfg(feature = "corpus-record")]
type S3Gateway =
    tower::util::Either<rustfs_gateway_corpus_recorder::CorpusRecorderService<GatewayEdgeService>, GatewayEdgeService>;
#[cfg(not(feature = "corpus-record"))]
type S3Gateway = GatewayEdgeService;

/// The S3 service mounted under the middleware: the gateway stack with its claimed-route hosts
/// (`server/stack.rs`).
type GatewayS3Service = S3StackService<S3Gateway, NativeConsoleEdgeService, NativeWebsiteEdgeService>;
type S3EdgeService = TopologyCutoverWriteFenceService<
    super::s3express_control::ExpressControlDispatch<
        super::s3tables::TablesDispatch<super::vector::VectorDispatch<GatewayS3Service>>,
    >,
>;

/// The gateway stack under the middleware, answering in the middleware's body and error types.
#[derive(Clone)]
struct GatewayEdgeService(GatewayStack);

#[cfg(not(feature = "corpus-record"))]
impl crate::server::stack::StatelessReadyService for GatewayEdgeService {}

pin_project_lite::pin_project! {
    struct GatewayEdgeFuture<F> {
        #[pin]
        inner: F,
    }
}

impl<F> Future for GatewayEdgeFuture<F>
where
    F: Future<Output = Response<rustfs_gateway::Body>>,
{
    type Output = std::result::Result<Response<EdgeBody>, EdgeError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project()
            .inner
            .poll(cx)
            .map(|response| Ok(response.map(EdgeBody::from_gateway)))
    }
}

type GatewayStackFuture = Pin<Box<dyn Future<Output = Response<rustfs_gateway::Body>> + Send>>;

impl<B> Service<HttpRequest<B>> for GatewayEdgeService
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    type Response = Response<EdgeBody>;
    type Error = EdgeError;
    type Future = GatewayEdgeFuture<GatewayStackFuture>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, mut request: HttpRequest<B>) -> Self::Future {
        if let Some(FrozenPost(request_id)) = request.extensions_mut().remove::<FrozenPost>() {
            let (head, body) = request.into_parts();
            if !self.0.is_select(&head) {
                let response = write_fence_response(FROZEN_MESSAGE, &request_id, head.version < http::Version::HTTP_2);
                return GatewayEdgeFuture {
                    inner: Box::pin(std::future::ready(response.map(rustfs_gateway::Body::from_bytes))),
                };
            }
            request = HttpRequest::from_parts(head, body);
        }
        GatewayEdgeFuture {
            inner: Box::pin(self.0.call(request)),
        }
    }
}

#[derive(Clone)]
struct NativeConsoleEdgeService {
    router: axum::Router,
    server_ctx: Arc<ServerContextSlot>,
}

#[cfg(not(feature = "corpus-record"))]
impl crate::server::stack::StatelessReadyService for NativeConsoleEdgeService {}

impl NativeConsoleEdgeService {
    fn for_config(config: &config::Config, server_ctx: Arc<ServerContextSlot>) -> Result<Option<Self>> {
        if !config.console_enable {
            return Ok(None);
        }
        let mut router = admin::console::make_console_server();
        if let Some(endpoints) = admin::console::ConsoleEndpoints::from_env()? {
            router = router.layer(axum::Extension(endpoints));
        }
        if config.admin_legacy_on_s3.is_some() {
            router = router.layer(axum::Extension(admin::console::ExportedConsoleRoutes));
        }
        Ok(Some(Self { router, server_ctx }))
    }
}

impl<B> Service<HttpRequest<B>> for NativeConsoleEdgeService
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    type Response = Response<EdgeBody>;
    type Error = EdgeError;
    type Future = Pin<Box<dyn Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: HttpRequest<B>) -> Self::Future {
        let mut request = request.map(axum::body::Body::new);
        request.extensions_mut().insert(Arc::clone(&self.server_ctx));
        let answer = self.router.call(request);
        Box::pin(async move {
            let response = match answer.await {
                Ok(response) => response,
                Err(never) => match never {},
            };
            Ok(response.map(EdgeBody::new))
        })
    }
}

/// The website host on the gateway stack: the owned host RustFS serves on its website domains.
#[derive(Clone)]
struct NativeWebsiteEdgeService(Arc<crate::app::website::WebsiteHost>);

#[cfg(not(feature = "corpus-record"))]
impl crate::server::stack::StatelessReadyService for NativeWebsiteEdgeService {}

impl NativeWebsiteEdgeService {
    /// The website service and the requests it claims, when website domains are configured
    /// (`website_host_domains`, which the console turns off).
    fn claiming(website: Option<crate::app::website::WebsiteHost>) -> Option<(crate::server::stack::HostClaim, Self)> {
        let host = Arc::new(website?);
        let claims = Arc::clone(&host);
        let claim: crate::server::stack::HostClaim =
            Arc::new(move |uri: &http::Uri, headers: &http::HeaderMap| claims.claims(uri, headers));
        Some((claim, Self(host)))
    }
}

impl<B> Service<HttpRequest<B>> for NativeWebsiteEdgeService
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    type Response = Response<EdgeBody>;
    type Error = EdgeError;
    type Future = Pin<Box<dyn Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: HttpRequest<B>) -> Self::Future {
        let host = Arc::clone(&self.0);
        // A website read has no body; it is dropped unread.
        let (parts, _body) = request.into_parts();
        Box::pin(async move {
            let answer = host.answer(parts.method, parts.uri, parts.headers, parts.extensions).await;
            Ok(answer.map(EdgeBody::new))
        })
    }
}

/// Assembles the S3 stack of this server, once. A stack that cannot be assembled fails startup.
fn assemble_s3_stack(
    config: &config::Config,
    website: Option<crate::app::website::WebsiteHost>,
    mut assembly: GatewayAssembly,
) -> Result<GatewayS3Service> {
    assembly.console_origin |= config.console_enable;
    let server_ctx = Arc::clone(&assembly.server_ctx);
    let native_admin = GatewayEdgeService(GatewayStack::assemble_admin(assembly.clone()).map_err(Error::other)?);
    let mut router = admin::make_admin_router(config.console_enable, Arc::clone(&server_ctx))?;
    router.disable_v5_methods(&config.admin_v5_disabled_methods)?;
    router.set_management_listener(assembly.console_origin);
    if assembly.console_origin && config.admin_legacy_on_s3.is_some() {
        server_ctx.admin_v5_peer_capabilities.get_or_init(|| {
            let methods = admin::handlers::admin_v5::cluster_methods(router.admin_v5_disabled_methods());
            if methods.contains(&"ReloadKms") {
                admin::handlers::kms_dynamic::reload_v5::install(&server_ctx);
            }
            admin::handlers::admin_v5::management_peer_capabilities(&methods, router.admin_v5_disabled_methods())
        });
    }
    let control_plane =
        GatewayEdgeService(GatewayStack::assemble_control_plane(assembly.clone(), Arc::new(router)).map_err(Error::other)?);
    let reserved_console = (!config.console_enable)
        .then(|| GatewayStack::assemble_reserved_console(assembly.clone()).map(GatewayEdgeService))
        .transpose()
        .map_err(Error::other)?;
    #[cfg(feature = "corpus-record")]
    let recorder = corpus::recorder(config, &assembly.server_domains)?;
    let s3 = GatewayEdgeService(GatewayStack::assemble(assembly).map_err(Error::other)?);
    #[cfg(feature = "corpus-record")]
    let (s3, native_admin, control_plane, reserved_console) = {
        use tower::{Layer, util::Either};
        (
            Either::Left(recorder.layer(s3)),
            Either::Right(native_admin),
            Either::Right(control_plane),
            reserved_console.map(Either::Right),
        )
    };
    Ok(S3StackService::new(s3)
        .with_native_console(NativeConsoleEdgeService::for_config(config, server_ctx)?)
        .with_reserved_console(reserved_console)
        .with_native_website(NativeWebsiteEdgeService::claiming(website))
        .with_native_admin(Some(native_admin))
        .with_production_ready_policy()
        .with_control_plane(Some(control_plane)))
}

const FROZEN_MESSAGE: &str = "S3 writes are suspended on this node";

// Only a frozen POST needs route classification. The gateway must decide
// whether this is Select before accepting a request body.
#[derive(Clone)]
struct FrozenPost(String);

/// Gates S3 data-plane write requests (`PUT`, `POST`, `DELETE`) against the exact per-instance
/// [`ServerContextSlot`] while a distributed pool topology cutover write fence is active.
/// Read requests and control-plane/admin/console/STS routes are never fenced.
#[derive(Clone)]
struct TopologyCutoverWriteFenceService<S> {
    inner: S,
    server_ctx: Arc<ServerContextSlot>,
}

impl<S> TopologyCutoverWriteFenceService<S> {
    fn new(inner: S, server_ctx: Arc<ServerContextSlot>) -> Self {
        Self { inner, server_ctx }
    }
}

impl<S, B> Service<HttpRequest<B>> for TopologyCutoverWriteFenceService<S>
where
    S: Service<HttpRequest<B>, Response = Response<EdgeBody>, Error = EdgeError> + Clone + Send + 'static,
    S::Future: Send + 'static,
    B: Send + 'static,
{
    type Response = Response<EdgeBody>;
    type Error = EdgeError;
    type Future = DispatchFuture<S::Future, Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: HttpRequest<B>) -> Self::Future {
        if !matches!(*request.method(), http::Method::PUT | http::Method::POST | http::Method::DELETE) {
            return DispatchFuture::Left(self.inner.call(request));
        }
        let is_s3_write = !admin::router::claims_route(request.method(), request.uri(), request.headers())
            && !admin::router::claims_native_console_route(request.method(), request.uri());
        // Check per request, including new streams on an existing connection.
        // Native S3 extensions also use the control-plane router. Management,
        // STS and independent protocol dispatchers must remain reachable.
        let frozen = self
            .server_ctx
            .installed_app_context()
            .is_some_and(|app| app.s3_writes_frozen())
            && (is_s3_write || admin::handlers::s3_extension::route_key(request.method(), request.uri()).is_some())
            && !super::vector::claims_scope_service(&request, "s3vectors")
            && !rustfs_s3tables_protocol::s3tables::claims_tables_control_plane(&request);
        if !is_s3_write && !frozen {
            return DispatchFuture::Left(self.inner.call(request));
        }
        let http1 = request.version() < http::Version::HTTP_2;
        let request_id = request
            .extensions()
            .get::<crate::storage_api::server::http::request_context::RequestContext>()
            .and_then(rustfs_gateway_adapter::host_request_id)
            .map(|id| id.request_id().as_str().to_owned());
        if frozen {
            let id = request_id
                .clone()
                .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
            if request.method() != http::Method::POST {
                let response = write_fence_response(FROZEN_MESSAGE, &id, http1).map(EdgeBody::from);
                return DispatchFuture::Right(Box::pin(std::future::ready(Ok(response))));
            }
            request.extensions_mut().insert(FrozenPost(id));
        }
        let server_ctx = Arc::clone(&self.server_ctx);
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        DispatchFuture::Right(Box::pin(async move {
            if let Err(message) = crate::pool_reload::wait_or_fence_s3_write_during_cutover(Some(&server_ctx)).await {
                let request_id = request_id.unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
                return Ok(write_fence_response(&message, &request_id, http1).map(EdgeBody::from));
            }
            inner.call(request).await
        }))
    }
}

fn escape_cutover_xml_text(input: &str) -> String {
    let mut escaped = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

/// A frozen node and a topology cutover both reject new writes without consuming a body.
fn write_fence_response(message: &str, request_id: &str, http1: bool) -> Response<Bytes> {
    let message = escape_cutover_xml_text(message);
    let request_id_xml = escape_cutover_xml_text(request_id);
    let xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>ServiceUnavailable</Code><Message>{message}</Message><RequestId>{request_id_xml}</RequestId></Error>"
    );
    let content_length = xml.len();
    let mut response = Response::new(Bytes::from(xml));
    *response.status_mut() = http::StatusCode::SERVICE_UNAVAILABLE;
    let headers = response.headers_mut();
    headers.insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static("application/xml"));
    headers.insert(http::header::CONTENT_LENGTH, http::HeaderValue::from(content_length));
    headers.insert(http::header::RETRY_AFTER, http::HeaderValue::from_static("1"));
    if let Ok(value) = http::HeaderValue::from_str(request_id) {
        headers.insert(http::header::HeaderName::from_static("x-amz-request-id"), value);
    }
    if http1 {
        headers.insert(http::header::CONNECTION, http::HeaderValue::from_static("close"));
    }
    response
}

fn trace_on_response<ResBody>(response: &Response<ResBody>, latency: Duration, span: &Span) {
    span.record("status_code", tracing::field::display(response.status()));
    let _enter = span.enter();
    let status_metrics = http_status_class_metrics(response.status());
    status_metrics.request_duration.record(latency.as_secs_f64());
    if response.status().is_client_error() || response.status().is_server_error() {
        status_metrics.failures.increment(1);
    }
    if let Some(cl) = response.headers().get("content-length")
        && let Some(len) = cl.to_str().ok().and_then(|s| s.parse::<u64>().ok())
    {
        status_metrics.response_body_size.record(len as f64);
    }
}

fn make_http_trace_span<ReqBody>(request: &HttpRequest<ReqBody>) -> Span {
    let request_context = request
        .extensions()
        .get::<crate::storage_api::server::http::request_context::RequestContext>();
    let request_id = request_context.map(|ctx| ctx.request_id.as_str()).unwrap_or("unknown");
    let trace_id = request_context.and_then(|ctx| ctx.trace_id.as_deref()).unwrap_or("unknown");
    let span_id = request_context.and_then(|ctx| ctx.span_id.as_deref()).unwrap_or("unknown");

    let span = tracing::info_span!("http-request",
        request_id = %request_id,
        trace_id = %trace_id,
        span_id = %span_id,
        status_code = tracing::field::Empty,
        method = %request.method(),
        peer_addr = tracing::field::Empty,
        uri = tracing::field::Empty,
        version = ?request.version(),
        user_agent = tracing::field::Empty,
        content_type = tracing::field::Empty,
        content_length = tracing::field::Empty,
    );
    if span.is_disabled() {
        return span;
    }
    span.record("peer_addr", tracing::field::display(request_peer_addr(request)));
    span.record("uri", tracing::field::display(redact_sensitive_uri_query(request.uri())));
    let headers = request.headers();
    if headers.contains_key(http::header::HeaderName::from_static("traceparent"))
        || headers.contains_key(http::header::HeaderName::from_static("tracestate"))
        || headers.contains_key(http::header::HeaderName::from_static("baggage"))
    {
        let parent_context = global::get_text_map_propagator(|propagator| propagator.extract(&HeaderMapCarrier::new(headers)));
        if let Err(e) = span.set_parent(parent_context) {
            debug!(component = LOG_COMPONENT_SERVER, subsystem = LOG_SUBSYSTEM_HTTP, error = ?e, "Failed to propagate tracing context");
        }
    }
    if let Some(value) = headers.get(http::header::USER_AGENT) {
        span.record("user_agent", value.to_str().unwrap_or("invalid"));
    }
    if let Some(value) = headers.get(http::header::CONTENT_TYPE) {
        span.record("content_type", value.to_str().unwrap_or("invalid"));
    }
    if let Some(value) = headers.get(http::header::CONTENT_LENGTH) {
        span.record("content_length", value.to_str().unwrap_or("invalid"));
    }

    span
}

#[derive(Clone, Copy)]
struct ListenerSettings {
    role: ListenerRole,
    admin_legacy_on_s3: Option<bool>,
    is_console: bool,
}

#[cfg(test)]
impl ListenerSettings {
    const DATA: Self = Self {
        role: ListenerRole::Data,
        admin_legacy_on_s3: None,
        is_console: false,
    };
}

fn console_api_prefix_layer(is_management: bool) -> Option<ApiPrefixLayer> {
    (is_management && crate::server::console_api_prefix().is_some()).then_some(ApiPrefixLayer)
}

// Keep TCP and QUIC on the same external request stack. A macro preserves the
// concrete Tower types for each streaming request body without boxing TCP.
macro_rules! external_service_stack {
    ($service:expr, $remote_addr:expr, $trusted_proxy_layer:expr, $listener:expr,
     $rate_limit_layer:expr, $connection_is_tls:expr, $readiness:expr, $keystone_auth:expr,
     $compression_config:expr, $server_ctx:expr, $vh_domain_hosts:expr, $management_shutdown:expr) => {{
        let remote_addr = $remote_addr;
        let trusted_proxy_layer = $trusted_proxy_layer;
        let ListenerSettings { role, admin_legacy_on_s3, is_console } = $listener;
        let rate_limit_layer = $rate_limit_layer;
        let connection_is_tls = $connection_is_tls;
        let readiness = $readiness;
        let keystone_auth = $keystone_auth;
        let compression_config = $compression_config;
        let server_ctx = $server_ctx;
        let health = match $management_shutdown {
            Some(shutdown) => PublicHealthEndpointLayer::management(server_ctx, shutdown),
            None => PublicHealthEndpointLayer::new(server_ctx, Arc::clone(&readiness)),
        };
        let vh_domain_hosts: std::sync::Arc<[String]> = $vh_domain_hosts;
        ServiceBuilder::new()
            // NOTE: Both extension types are intentionally inserted to maintain compatibility:
            // 1. `Option<RemoteAddr>` - Used by existing admin/storage handlers throughout the codebase
            // 2. `std::net::SocketAddr` - Required by TrustedProxyMiddleware for proxy validation
            // This dual insertion is necessary because the middleware expects the raw SocketAddr type
            // while our application code uses the RemoteAddr wrapper. Consolidating these would
            // require either modifying the third-party middleware or refactoring all existing handlers.
            .layer(AddExtensionLayer::new(remote_addr))
            .option_layer(remote_addr.map(|ra| AddExtensionLayer::new(ra.0)))
            // Add TrustedProxyLayer to handle X-Forwarded-For and other proxy headers
            // This should be placed before TraceLayer so that logs reflect the real client IP
            // Pre-computed in ConnectionContext to avoid per-connection is_enabled() check.
            .option_layer(trusted_proxy_layer)
            .map_request(move |mut request: HttpRequest<_>| {
                if connection_is_tls || request.version() == Version::HTTP_3 {
                    if let Some(info) = request.extensions_mut().get_mut::<ClientInfo>() {
                        if !info.is_from_trusted_proxy {
                            info.forwarded_proto = Some("https".to_owned());
                        }
                    } else if let Some(peer) = remote_addr {
                        let mut info = ClientInfo::direct(peer.0);
                        info.forwarded_proto = Some("https".to_owned());
                        request.extensions_mut().insert(info);
                    }
                }
                request
            })
            // Only present on the management listener with RUSTFS_CONSOLE_API_PREFIX;
            // must precede every layer that reads the path. The S3 listener must
            // never strip a console API prefix from S3 keys or presigned URLs.
            .option_layer(console_api_prefix_layer(role == ListenerRole::Management))
            .layer(ExternalRequestContextLayer::new(is_console))
            .layer(crate::server::layer::ListenerBoundaryLayer::new(role, admin_legacy_on_s3, is_console))
            .layer(StsQueryApiCompatLayer)
            .layer(EmptyBodyContentLengthCompatLayer)
            .layer(CatchPanicLayer::new())
            // Per-client API rate limit (backlog#1191): rejects over-limit
            // requests with 429 before readiness/auth/tracing spend any
            // work on them, but after the trusted-proxy layer has resolved
            // a spoof-proof client IP. Absent (None) unless enabled via
            // RUSTFS_API_RATE_LIMIT_ENABLE with a non-zero RPM.
            .option_layer(rate_limit_layer)
            // backlog#2369 P7.2: an SSE-C request carries the customer key
            // in a header, so a plaintext hop leaks it permanently. Sits
            // beside the rate limiter: after the trusted-proxy layer, which
            // is what makes a forwarded `https` protocol trustworthy, and
            // after the request context so a rejection can echo the request
            // id. Reports by default; refuses only under
            // RUSTFS_SSE_C_REQUIRE_TLS.
            .layer(SsecTransportLayer::new(connection_is_tls))
            // CRITICAL: Insert ReadinessGateLayer before business logic
            // This stops requests from hitting IAMAuth or Storage if they are not ready.
            .layer(ReadinessGateLayer::new(readiness))
            // Add Keystone authentication middleware
            // This validates X-Auth-Token headers and stores credentials in task-local storage
            // Must be placed AFTER ReadinessGateLayer but BEFORE business logic
            // Pre-computed in ConnectionContext to avoid per-connection OnceLock read.
            .layer(KeystoneAuthLayer::new(keystone_auth))
            // Maintain the in-flight request gauge with an RAII guard so it is
            // decremented exactly once per request (backlog#806-35). Placed just
            // outside TraceLayer so the counting window matches the old on_request
            // timing while avoiding the 5xx double-decrement.
            .layer(InFlightLayer)
            .layer(
                TraceLayer::new_for_http()
                    .make_span_with(make_http_trace_span)
                    .on_request(|request: &HttpRequest<_>, span: &Span| {
                        let _enter = span.enter();
                        trace!("HTTP request started");
                        let method_metrics = http_method_metrics(request.method());
                        // In-flight counting is handled by InFlightLayer's RAII guard
                        // (backlog#806-35); do not adjust the active-requests gauge here.
                        method_metrics.requests.increment(1);

                        if let Some(cl) = request.headers().get("content-length")
                            && let Some(len) = cl.to_str().ok().and_then(|s| s.parse::<u64>().ok())
                        {
                            REQUEST_BODY_BYTES_COUNTER.increment(len);
                            method_metrics.request_body_size.record(len as f64);
                        }
                    })
                    .on_response(trace_on_response)
                    .on_body_chunk(|chunk: &Bytes, latency: Duration, span: &Span| {
                        RESP_BODY_BYTES_COUNTER.increment(usize_to_u64_saturating(chunk.len()));
                        record_response_body_chunk_observation(chunk.len(), latency);
                        #[cfg(feature = "tracing-chunk-debug")]
                        {
                            let _enter = span.enter();
                            debug!(chunk_bytes = chunk.len(), duration_ms = duration_ms(latency), "HTTP response body chunk sent");
                        }
                        #[cfg(not(feature = "tracing-chunk-debug"))]
                        {
                            let _ = (latency, span);
                        }
                    })
                    .on_eos(|_trailers: Option<&HeaderMap>, stream_duration: Duration, span: &Span| {
                        record_response_body_stream_duration(stream_duration);
                        #[cfg(feature = "tracing-chunk-debug")]
                        {
                            let _enter = span.enter();
                            debug!(duration_ms = duration_ms(stream_duration), "HTTP response stream closed");
                        }
                        #[cfg(not(feature = "tracing-chunk-debug"))]
                        {
                            let _ = (_trailers, stream_duration, span);
                        }
                    })
                    .on_failure(|error, latency: Duration, span: &Span| {
                        let _enter = span.enter();
                        // In-flight counting is handled by InFlightLayer's RAII guard
                        // (backlog#806-35). This hook previously also fired for 5xx
                        // responses (which ALSO hit on_response), double-decrementing
                        // the gauge; only the failure metric is recorded here now.
                        HTTP_TRANSPORT_FAILURES_COUNTER.increment(1);
                        record_http_transport_failure_if_body_error(&error);
                        trace!(error = ?error, duration_ms = duration_ms(latency), "HTTP request failure captured by trace layer");
                    }),
            )
            .layer(RequestLoggingLayer)
            .layer(ResponseCompressionLayer::new(compression_config.clone()))
            .option_layer(compression_config.enabled.then_some(PathCategoryInjectionLayer))
            .layer(IcebergRestErrorCompatLayer)
            .layer(PostObjectLocationFixLayer::new(vh_domain_hosts.clone(), connection_is_tls))
            .layer(ConditionalCorsLayer::for_listener(role == ListenerRole::Management && admin_legacy_on_s3.is_some()).with_vh_domain_hosts(vh_domain_hosts))
            .option_layer(if is_console { Some(RedirectLayer) } else { None })
            .layer(BodylessStatusFixLayer)
            .layer(HeadRequestBodyFixLayer)
            .layer(health)
            .service($service)
    }};
}

/// Start one listener using the original single-listener library API.
pub async fn start_http_server(
    config: &config::Config,
    readiness: Arc<GlobalReadiness>,
    server_ctx: Arc<ServerContextSlot>,
) -> Result<(ShutdownHandle, SocketAddr)> {
    let role = if config.console_enable {
        ListenerRole::Management
    } else {
        ListenerRole::Data
    };
    BoundHttpListener::bind(config, role)?
        .start(config, readiness, server_ctx)
        .await
}

/// Retain each prebound socket with its role until all required addresses are reserved.
pub(crate) struct BoundHttpListener {
    socket: TcpListener,
    role: ListenerRole,
}

impl BoundHttpListener {
    pub(crate) fn bind(config: &config::Config, role: ListenerRole) -> Result<Self> {
        let mut server_addr = parse_and_resolve_address(&config.address).map_err(Error::other)?;
        let exclusive = role == ListenerRole::Management || config.admin_legacy_on_s3.is_some();

        // Only the legacy data listener may fall back to an IPv4 wildcard.
        // Migrated listeners must bind exactly the configured endpoints.
        let mut socket = match socket2::Socket::new(
            socket2::Domain::for_address(server_addr),
            socket2::Type::STREAM,
            Some(socket2::Protocol::TCP),
        ) {
            Ok(s) => s,
            Err(e) if exclusive => return Err(e),
            Err(e) => {
                warn!(
                    event = EVENT_SOCKET_FALLBACK,
                    component = LOG_COMPONENT_SERVER,
                    subsystem = LOG_SUBSYSTEM_STARTUP,
                    from_addr = %server_addr,
                    fallback = "ipv4",
                    error = %e,
                    "Socket creation fell back to IPv4"
                );
                let ipv4_addr = SocketAddr::new(std::net::Ipv4Addr::UNSPECIFIED.into(), server_addr.port());
                server_addr = ipv4_addr;
                socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, Some(socket2::Protocol::TCP))?
            }
        };

        // Preserve dual-stack wildcard behavior where supported.
        #[cfg(not(target_os = "openbsd"))]
        if server_addr.is_ipv6()
            && let Err(e) = socket.set_only_v6(false)
        {
            if exclusive {
                return Err(e);
            }
            warn!(
                event = EVENT_SOCKET_FALLBACK,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_STARTUP,
                from_addr = %server_addr,
                fallback = "ipv4",
                error = %e,
                "Dual-stack socket setup fell back to IPv4"
            );
            let ipv4_addr = SocketAddr::new(std::net::Ipv4Addr::UNSPECIFIED.into(), server_addr.port());
            server_addr = ipv4_addr;
            socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, Some(socket2::Protocol::TCP))?;
        }

        // Common setup for both IPv4 and successful dual-stack IPv6
        let backlog = get_listen_backlog();
        let recv_buffer_bytes = rustfs_utils::get_env_usize(
            rustfs_config::ENV_HTTP_SOCKET_RECV_BUFFER_BYTES,
            rustfs_config::DEFAULT_HTTP_SOCKET_RECV_BUFFER_BYTES,
        );

        configure_listener_socket(&socket, recv_buffer_bytes, exclusive)?;

        if let Err(bind_err) = socket.bind(&server_addr.into()) {
            warn!(
                event = EVENT_HTTP_BIND_FAILED,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_STARTUP,
                bind_addr = %server_addr,
                error = %bind_err,
                "HTTP listener bind failed"
            );
            if !exclusive && server_addr.is_ipv6() {
                // Try IPv4 fallback
                let ipv4_addr = SocketAddr::new(std::net::Ipv4Addr::UNSPECIFIED.into(), server_addr.port());
                server_addr = ipv4_addr;
                socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, Some(socket2::Protocol::TCP))?;
                configure_listener_socket(&socket, recv_buffer_bytes, exclusive)?;
                socket.bind(&server_addr.into())?;
                socket.listen(backlog)?;
            } else {
                return Err(bind_err);
            }
        } else {
            // Listen on the socket when initial bind succeeded
            socket.listen(backlog)?;
        }
        Ok(Self {
            socket: TcpListener::from_std(socket.into())?,
            role,
        })
    }

    pub(crate) async fn start(
        self,
        config: &config::Config,
        readiness: Arc<GlobalReadiness>,
        server_ctx: Arc<ServerContextSlot>,
    ) -> Result<(ShutdownHandle, SocketAddr)> {
        start_http_server_inner(
            config,
            self,
            readiness,
            server_ctx,
            #[cfg(test)]
            None,
        )
        .await
    }
}

async fn start_http_server_inner(
    config: &config::Config,
    bound: BoundHttpListener,
    readiness: Arc<GlobalReadiness>,
    server_ctx: Arc<ServerContextSlot>,
    #[cfg(test)] test_control: Option<Arc<HttpLeafTestControl>>,
) -> Result<(ShutdownHandle, SocketAddr)> {
    crate::server::init_console_prefix()?;
    let BoundHttpListener { socket: listener, role } = bound;
    let listener_settings = ListenerSettings {
        role,
        admin_legacy_on_s3: config.admin_legacy_on_s3,
        is_console: role == ListenerRole::Management && config.console_enable,
    };

    let tls_path = config.tls_path.as_deref().map(str::trim).unwrap_or_default();
    let tls_path_configured = !tls_path.is_empty();

    #[cfg(feature = "http3")]
    let http3_enabled = role == ListenerRole::Data
        && rustfs_utils::get_env_bool(rustfs_config::ENV_HTTP3_ENABLE, rustfs_config::DEFAULT_HTTP3_ENABLE);

    #[cfg(feature = "http3")]
    if http3_enabled && !tls_path_configured {
        return Err(Error::other("HTTP/3 requires TLS configuration"));
    }

    #[cfg(feature = "http3")]
    let mut http3_server_config = None;

    // Load TLS materials and build server acceptor in a single pass.
    // Outbound material (root CAs, mTLS identity) was already published in main.rs;
    // this load is needed for the server-side TLS acceptor and reload loop.
    let mut tls_initial_snapshot = None;
    let tls_acceptor = if tls_path_configured {
        let snapshot = load_tls_material(tls_path).await.map_err(|e| {
            Error::other(format!(
                "TLS is explicitly configured via RUSTFS_TLS_PATH/tls_path='{}' but TLS acceptor initialization failed: {}",
                tls_path, e
            ))
        })?;

        let prepared = PreparedServerTls::from_snapshot(&snapshot).map_err(|e| Error::other(e.to_string()))?;

        // Fail closed: if TLS was explicitly configured but no server certificates
        // were found, refuse to start rather than silently falling back to plain HTTP.
        match prepared {
            None => {
                return Err(Error::other(format!(
                    "TLS is explicitly configured via RUSTFS_TLS_PATH/tls_path='{}' but no server certificates were found",
                    tls_path
                )));
            }
            Some(prepared) => {
                #[cfg(feature = "http3")]
                if http3_enabled {
                    http3_server_config = Some(
                        prepared
                            .http3_config()
                            .map_err(|e| Error::other(format!("HTTP/3 TLS configuration failed: {e}")))?,
                    );
                }
                let acceptor = prepared.tcp_acceptor().map_err(|e| Error::other(e.to_string()))?;
                tls_initial_snapshot = Some((snapshot, prepared));
                Some(acceptor)
            }
        }
    } else {
        None
    };
    rustfs_protos::ReadStreamMode::configured()?;
    let tls_enabled = tls_acceptor.is_some();
    let protocol = if tls_enabled { "https" } else { "http" };

    // Obtain the listener address
    let local_addr: SocketAddr = listener.local_addr()?;
    #[cfg(feature = "corpus-record")]
    corpus::validate_listener(local_addr.ip())?;
    let local_ip = match rustfs_utils::get_local_ip() {
        Some(ip) => ip,
        None => {
            warn!(
                event = "local_ip_fallback",
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_STARTUP,
                fallback_ip = %local_addr.ip(),
                "Falling back to listener IP for startup endpoint logging"
            );
            local_addr.ip()
        }
    };
    let local_port = local_addr.port();

    let local_ip_str = if local_ip.is_ipv6() {
        format!("[{local_ip}]")
    } else {
        local_ip.to_string()
    };

    // Detailed endpoint information (showing all API endpoints)
    let api_endpoints = format!("{protocol}://{local_ip_str}:{local_port}");
    let localhost_endpoint = format!("{protocol}://127.0.0.1:{local_port}");
    let now_time = jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S").to_string();
    if listener_settings.is_console {
        admin::console::init_console_cfg(local_ip, local_port);
        let console_prefix = crate::server::console_prefix();

        info!(
            target: "rustfs::console::startup",
            event = EVENT_HTTP_STARTUP_ENDPOINTS,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_STARTUP,
            service = "console",
            endpoint = %format!("{protocol}://{local_ip_str}:{local_port}{console_prefix}/index.html"),
            "Startup endpoint available"
        );
        info!(
            target: "rustfs::console::startup",
            event = EVENT_HTTP_STARTUP_ENDPOINTS,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_STARTUP,
            service = "console_localhost",
            endpoint = %format!("{protocol}://127.0.0.1:{local_port}{console_prefix}/index.html"),
            "Startup endpoint available"
        );
    } else if role == ListenerRole::Management {
        info!(
            target: "rustfs::main::startup",
            event = EVENT_HTTP_STARTUP_ENDPOINTS,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_STARTUP,
            state = "listening",
            service = "management",
            endpoint = %format!("{protocol}://{local_addr}"),
            console_enabled = false,
            "Management endpoint available"
        );
    } else {
        info!(
            target: "rustfs::main::startup",
            event = EVENT_HTTP_STARTUP_ENDPOINTS,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_STARTUP,
            service = "s3_api",
            api_endpoint = %api_endpoints,
            localhost_endpoint = %localhost_endpoint,
            started_at = %now_time,
            console_enabled = false,
            docs_url = "https://rustfs.com/docs/",
            "Startup endpoints ready"
        );
    }

    // Canonical virtual-hosted-style base domains for the S3 listener. s3s
    // matching is port-agnostic, so synthesized listener-port variants would
    // overlap with the bare domains they were generated from.
    let host_domain_sets = s3_host_domains(config, role)?;
    let rate_limit_vh_domains: Vec<String> = host_domain_sets.iter().flatten().cloned().collect();
    // Same domain set for resolving the bucket of virtual-hosted-style CORS requests.
    let vh_domain_hosts = rate_limit_vh_domain_hosts(rate_limit_vh_domains.clone());

    let website_domains = website_host_domains(config, role)?.unwrap_or_default();

    // Create shutdown channel
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::broadcast::channel(1);

    // Create compression configuration from environment variables
    let compression_config = HttpCompressionConfig::from_env();
    if compression_config.enabled {
        info!(
            event = EVENT_HTTP_COMPRESSION_STATE,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_HTTP,
            state = "enabled",
            extensions = ?compression_config.extensions,
            mime_patterns = ?compression_config.mime_patterns,
            min_size_bytes = compression_config.min_size,
            "HTTP response compression state changed"
        );
    } else {
        debug!(
            event = EVENT_HTTP_COMPRESSION_STATE,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_HTTP,
            state = "disabled",
            "HTTP response compression state changed"
        );
    }

    // Per-client / per-bucket S3 API rate limiting (backlog#1191). Built once
    // so every connection's stack shares the same limiter state; `None` (the
    // default) leaves the request path unchanged.
    let api_rate_limit_layer = api_rate_limit_layer_from_env(rate_limit_vh_domains);
    match &api_rate_limit_layer {
        Some(layer) => {
            let client_quota = layer.client_quota();
            let bucket_quota = layer.bucket_quota();
            info!(
                event = EVENT_API_RATE_LIMIT_STATE,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_HTTP,
                state = "enabled",
                client_rpm = client_quota.map(|q| q.requests_per_minute).unwrap_or(0),
                client_burst = client_quota.map(|q| q.burst).unwrap_or(0),
                bucket_rpm = bucket_quota.map(|q| q.requests_per_minute).unwrap_or(0),
                bucket_burst = bucket_quota.map(|q| q.burst).unwrap_or(0),
                "API rate limit state changed"
            );
        }
        None => {
            debug!(
                event = EVENT_API_RATE_LIMIT_STATE,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_HTTP,
                state = "disabled",
                "API rate limit state changed"
            );
        }
    }

    // Global connection cap (backlog#1191 follow-up sub-item): bounds the
    // number of concurrently served connections on this listener so a
    // connection flood cannot exhaust file descriptors or memory. `None`
    // (the default, RUSTFS_API_MAX_CONNECTIONS=0) leaves the accept loop
    // unchanged.
    let max_connections =
        rustfs_utils::get_env_usize(rustfs_config::ENV_API_MAX_CONNECTIONS, rustfs_config::DEFAULT_API_MAX_CONNECTIONS);
    let connection_limiter = (max_connections > 0).then(|| Arc::new(Semaphore::new(max_connections.min(Semaphore::MAX_PERMITS))));
    if connection_limiter.is_some() {
        info!(
            event = EVENT_CONNECTION_CAP_STATE,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_TRANSPORT,
            state = "enabled",
            max_connections,
            "Connection cap state changed"
        );
    } else {
        debug!(
            event = EVENT_CONNECTION_CAP_STATE,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_TRANSPORT,
            state = "disabled",
            "Connection cap state changed"
        );
    }

    let http_request_body_read_timeout = Duration::from_secs(rustfs_utils::get_env_u64(
        rustfs_config::ENV_HTTP_REQUEST_BODY_READ_TIMEOUT,
        rustfs_config::DEFAULT_HTTP_REQUEST_BODY_READ_TIMEOUT,
    ));
    let http_graceful_shutdown_timeout = Duration::from_secs(
        rustfs_utils::get_env_u64(
            rustfs_config::ENV_HTTP_GRACEFUL_SHUTDOWN_TIMEOUT,
            rustfs_config::DEFAULT_HTTP_GRACEFUL_SHUTDOWN_TIMEOUT,
        )
        .min(rustfs_config::MAX_HTTP_GRACEFUL_SHUTDOWN_TIMEOUT),
    );
    let keystone_config = rustfs_keystone::KeystoneConfig::from_env().map_err(Error::other)?;
    if keystone_config.enable {
        crate::startup_auth::init_keystone_auth_once(keystone_config)
            .await
            .map_err(|error| Error::other(error.to_string()))?;
    }
    let website = crate::app::website::WebsiteHost::new(website_domains, protocol, Arc::clone(&server_ctx));
    let s3_service = assemble_s3_stack(
        config,
        website,
        GatewayAssembly {
            server_ctx: Arc::clone(&server_ctx),
            root_access_key: config.access_key.clone(),
            root_secret_key: config.secret_key.clone(),
            region: config.region.clone(),
            server_domains: vh_domain_hosts.to_vec(),
            console_origin: role == ListenerRole::Management,
            body_read_timeout: http_request_body_read_timeout,
            keystone_auth: keystone_provider_in_configuration().map_err(Error::other)?,
        },
    )?;
    let vector_service = super::vector::assemble(
        super::vector::VectorAssembly {
            server_ctx: Arc::clone(&server_ctx),
            root_access_key: config.access_key.clone(),
            root_secret_key: config.secret_key.clone(),
            region: config.region.clone(),
            body_read_timeout: http_request_body_read_timeout,
        },
        crate::app::vector_usecase::VECTOR_MANIFEST_LIMITS,
        crate::app::vector_usecase::VECTOR_WRITE_ATTEMPTS,
    );
    let s3_service = super::vector::VectorDispatch::new(s3_service, vector_service);
    let tables_service = super::s3tables::assemble(super::s3tables::TablesAssembly {
        server_ctx: Arc::clone(&server_ctx),
        root_access_key: config.access_key.clone(),
        root_secret_key: config.secret_key.clone(),
        region: config.region.clone(),
        body_read_timeout: http_request_body_read_timeout,
    });
    let s3_service = super::s3tables::TablesDispatch::new(s3_service, tables_service);
    let s3_service = super::s3express_control::ExpressControlDispatch::new(s3_service, Arc::clone(&server_ctx));
    let s3_service = TopologyCutoverWriteFenceService::new(s3_service, Arc::clone(&server_ctx));
    #[cfg(feature = "http3")]
    let http3_server = if let Some(server_config) = http3_server_config {
        let h3_s3_service = s3_service.clone();
        let h3_readiness = Arc::clone(&readiness);
        let h3_server_ctx = Arc::clone(&server_ctx);
        let h3_keystone = auth_keystone::get_keystone_auth();
        let h3_rate_limit = api_rate_limit_layer.clone();
        let h3_compression = compression_config.clone();
        let h3_trusted_proxy = rustfs_trusted_proxies::is_enabled().then(|| rustfs_trusted_proxies::layer().clone());
        let h3_vh_domain_hosts = vh_domain_hosts.clone();

        let make_service = move |peer_addr: SocketAddr| -> Http3ExternalService {
            let remote_addr = RemoteAddr(peer_addr);

            let service = h3_s3_service.clone();
            #[cfg(feature = "swift")]
            let service = SwiftService::new(true, None, service);
            let service = EarlyResponseBodyService::new(service, http_request_body_read_timeout);
            let service = ServiceBuilder::new()
                .layer(tower::util::MapResponseLayer::new(|response: Response<EdgeBody>| {
                    response.map(|rest_body| HybridBody::<EdgeBody, http_body_util::Empty<Bytes>>::Rest { rest_body })
                }))
                .service(service);
            let service = Http3CoreService::new(service);
            Http3ExternalService::new(external_service_stack!(
                service,
                Some(remote_addr),
                h3_trusted_proxy.clone(),
                listener_settings,
                h3_rate_limit.clone(),
                true,
                h3_readiness.clone(),
                h3_keystone.clone(),
                h3_compression.clone(),
                h3_server_ctx.clone(),
                h3_vh_domain_hosts.clone(),
                None
            ))
        };

        let (endpoint, task) = http3::spawn(
            server_config,
            local_addr,
            make_service,
            max_connections,
            http_request_body_read_timeout,
            shutdown_tx.subscribe(),
        )
        .map_err(|e| Error::other(format!("HTTP/3 startup failed: {e}")))?;

        Some((endpoint, task))
    } else {
        None
    };
    let tls_reload_task = if let (Some(holder), Some((initial, prepared))) = (tls_acceptor.as_ref(), tls_initial_snapshot.take())
    {
        let registration = spawn_reload_loop(
            tls_path.to_string(),
            holder.clone(),
            initial,
            prepared,
            #[cfg(feature = "http3")]
            http3_server.as_ref().map(|(endpoint, _)| endpoint.clone()),
        );
        match registration {
            Ok(task) => task,
            Err(error) => {
                #[cfg(feature = "http3")]
                let error = retire_http3_after_tls_startup_failure(&shutdown_tx, http3_server.map(|(_, task)| task), error).await;
                #[cfg(not(feature = "http3"))]
                let _ = shutdown_tx.send(());
                return Err(Error::other(error));
            }
        }
    } else {
        None
    };

    let task_handle = tokio::spawn(async move {
        // Note: CORS layer is removed from global middleware stack
        // - S3 API CORS is handled by bucket-level CORS configuration in apply_cors_headers()
        // - Console CORS is handled by its own cors_layer in setup_console_middleware_stack()
        // This ensures S3 API CORS behavior matches AWS S3 specification

        // ── HTTP Transport Tuning (configurable via env vars) ──
        // Read all transport parameters from environment, falling back to defaults.
        // H2 frame size is clamped to RFC 7540 range: 2^14 (16KB) to 2^24 (16MB).

        let h2_stream_window = rustfs_utils::get_env_u32(
            rustfs_config::ENV_H2_INITIAL_STREAM_WINDOW_SIZE,
            rustfs_config::DEFAULT_H2_INITIAL_STREAM_WINDOW_SIZE,
        );
        let h2_conn_window = rustfs_utils::get_env_u32(
            rustfs_config::ENV_H2_INITIAL_CONN_WINDOW_SIZE,
            rustfs_config::DEFAULT_H2_INITIAL_CONN_WINDOW_SIZE,
        );
        let h2_max_frame_size =
            rustfs_utils::get_env_u32(rustfs_config::ENV_H2_MAX_FRAME_SIZE, rustfs_config::DEFAULT_H2_MAX_FRAME_SIZE)
                .clamp(16_384, 16_777_216); // RFC 7540
        let h2_max_header_list_size =
            rustfs_utils::get_env_u32(rustfs_config::ENV_H2_MAX_HEADER_LIST_SIZE, rustfs_config::DEFAULT_H2_MAX_HEADER_LIST_SIZE);
        let h2_max_concurrent_streams = rustfs_utils::get_env_u32(
            rustfs_config::ENV_H2_MAX_CONCURRENT_STREAMS,
            rustfs_config::DEFAULT_H2_MAX_CONCURRENT_STREAMS,
        )
        .max(1);
        let h2_max_pending_accept_reset_streams = rustfs_utils::get_env_usize(
            rustfs_config::ENV_H2_MAX_PENDING_ACCEPT_RESET_STREAMS,
            rustfs_config::DEFAULT_H2_MAX_PENDING_ACCEPT_RESET_STREAMS,
        )
        .max(1);
        let h2_internode_max_pending_accept_reset_streams = rustfs_utils::get_env_usize(
            rustfs_config::ENV_H2_INTERNODE_MAX_PENDING_ACCEPT_RESET_STREAMS,
            rustfs_config::DEFAULT_H2_INTERNODE_MAX_PENDING_ACCEPT_RESET_STREAMS,
        )
        .max(1);
        let h2_keep_alive_interval =
            rustfs_utils::get_env_u64(rustfs_config::ENV_H2_KEEP_ALIVE_INTERVAL, rustfs_config::DEFAULT_H2_KEEP_ALIVE_INTERVAL);
        let h2_keep_alive_timeout =
            rustfs_utils::get_env_u64(rustfs_config::ENV_H2_KEEP_ALIVE_TIMEOUT, rustfs_config::DEFAULT_H2_KEEP_ALIVE_TIMEOUT);
        let http1_header_read_timeout = rustfs_utils::get_env_u64(
            rustfs_config::ENV_HTTP1_HEADER_READ_TIMEOUT,
            rustfs_config::DEFAULT_HTTP1_HEADER_READ_TIMEOUT,
        );
        let http1_max_buf_size = configured_http1_max_buf_size();

        info!(
            event = EVENT_HTTP_TRANSPORT_PARAMETERS,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_TRANSPORT,
            h2_stream_window,
            h2_conn_window,
            h2_max_frame_size,
            h2_max_header_list_size,
            h2_max_concurrent_streams,
            h2_max_pending_accept_reset_streams,
            h2_internode_max_pending_accept_reset_streams,
            h2_keep_alive_interval_secs = h2_keep_alive_interval,
            h2_keep_alive_timeout_secs = h2_keep_alive_timeout,
            http1_header_read_timeout_secs = http1_header_read_timeout,
            http1_max_buf_size,
            "HTTP transport parameters configured"
        );

        let tasks = HttpTaskExecutor::new();
        #[cfg(test)]
        {
            if let Some(control) = &test_control {
                *control.tasks.lock() = Arc::downgrade(&tasks.0);
            }
            *tasks.0.control.lock() = test_control;
        }
        let h2_params = Http2TransportParams {
            stream_window: h2_stream_window,
            conn_window: h2_conn_window,
            max_frame_size: h2_max_frame_size,
            max_header_list_size: h2_max_header_list_size,
            max_concurrent_streams: h2_max_concurrent_streams,
            keep_alive_interval_secs: h2_keep_alive_interval,
            keep_alive_timeout_secs: h2_keep_alive_timeout,
        };
        let http_server = Arc::new(build_http_conn_builder(
            tasks.clone(),
            http1_header_read_timeout,
            http1_max_buf_size,
            h2_params,
            h2_max_pending_accept_reset_streams,
        ));
        let internode_http_server = Arc::new(build_http_conn_builder(
            tasks.clone(),
            http1_header_read_timeout,
            http1_max_buf_size,
            h2_params,
            h2_internode_max_pending_accept_reset_streams,
        ));
        let cluster_peer_ips = Arc::new(ClusterPeerIps::default());
        let peer_refresh_stop = tokio_util::sync::CancellationToken::new();
        let stopped_during_warmup = if role == ListenerRole::Management {
            false
        } else {
            let (initial_refresh, warmed) = tokio::sync::oneshot::channel();
            let peer_ips = Arc::clone(&cluster_peer_ips);
            let peer_ctx = Arc::clone(&server_ctx);
            let stop = peer_refresh_stop.clone();
            let peer_refresh_task = tasks.spawn(async move {
                tokio::select! {
                    biased;
                    () = stop.cancelled() => {}
                    () = peer_ips.run(
                        initial_refresh,
                        || peer_ctx.transport_endpoint_snapshot(),
                        peer_ctx.subscribe_transport_topology(),
                    ) => {}
                }
            });
            #[cfg(test)]
            if let Some(control) = tasks.test_control() {
                *control.peer_refresh_task.lock() = peer_refresh_task;
            }
            #[cfg(not(test))]
            let _ = peer_refresh_task;
            // The first bounded DNS refresh must publish before the first connection

            // chooses its lifetime HTTP/2 settings.
            tokio::select! {
                biased;
                _ = shutdown_rx.recv() => true,
                _ = warmed => false,
            }
        };
        let graceful = GracefulShutdown::new();
        let external_stopped = Arc::new(AtomicBool::new(false));
        let tls_handshake_stop = tokio_util::sync::CancellationToken::new();
        let internode_rpc_shutdown = tokio_util::sync::CancellationToken::new();
        debug!(
            event = EVENT_HTTP_ACCEPT_LOOP_STATE,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_TRANSPORT,
            state = "started",
            "HTTP accept loop started"
        );

        // Keep the same listener and connection cap for peer redials. New
        // external requests are rejected as soon as the drain starts.
        let stop = async {
            if !stopped_during_warmup {
                let _ = shutdown_rx.recv().await;
            }
            let deadline = tokio::time::Instant::now() + http_graceful_shutdown_timeout;
            if role == ListenerRole::Data {
                external_stopped.store(true, Ordering::Release);
                // Reserve at least half the original budget for the HTTP drain.
                super::vector::drain_peer_workers(&server_ctx, deadline - http_graceful_shutdown_timeout / 2).await;
            }
            deadline
        };
        tokio::pin!(stop);
        let deadline = 'accept_root: loop {
            tasks.reap_ready();
            trace!("Waiting for new connection");
            // Keep the original queued permit future while observing child completion.
            let connection_permit = match &connection_limiter {
                None => None,
                Some(semaphore) => match semaphore.clone().try_acquire_owned() {
                    Ok(permit) => Some(permit),
                    Err(_) => {
                        counter!(METRIC_HTTP_SERVER_CONNECTION_CAP_SATURATED_TOTAL).increment(1);
                        debug!(
                            event = EVENT_CONNECTION_CAP_STATE,
                            component = LOG_COMPONENT_SERVER,
                            subsystem = LOG_SUBSYSTEM_TRANSPORT,
                            state = "saturated",
                            "Connection cap state changed"
                        );
                        let permit = semaphore.clone().acquire_owned();
                        tokio::pin!(permit);
                        loop {
                            tokio::select! {
                                biased;
                                deadline = &mut stop => {
                            info!(
                                event = EVENT_HTTP_ACCEPT_LOOP_STATE,
                                component = LOG_COMPONENT_SERVER,
                                subsystem = LOG_SUBSYSTEM_TRANSPORT,
                                state = "shutdown_signal_received",
                                "HTTP accept loop state changed"
                            );
                                    break 'accept_root deadline;
                                }
                                result = permit.as_mut() => match result {
                                    Ok(permit) => break Some(permit),
                                    Err(_) => break 'accept_root tokio::time::Instant::now() + http_graceful_shutdown_timeout,
                                },
                                () = tasks.reap_one() => {}
                            }
                        }
                    }
                },
            };
            let (socket, _) = {
                #[cfg(unix)]
                {
                    loop {
                        tokio::select! {
                            biased;
                            deadline = &mut stop => {
                            info!(
                                event = EVENT_HTTP_ACCEPT_LOOP_STATE,
                                component = LOG_COMPONENT_SERVER,
                                subsystem = LOG_SUBSYSTEM_TRANSPORT,
                                state = "shutdown_signal_received",
                                "HTTP accept loop state changed"
                            );
                                break 'accept_root deadline;
                            }
                            res = listener.accept() => match res {
                                Ok(conn) => break conn,
                                Err(err) => {
                                    error!(
                                        event = EVENT_HTTP_ACCEPT_LOOP_STATE,
                                        component = LOG_COMPONENT_SERVER,
                                        subsystem = LOG_SUBSYSTEM_TRANSPORT,
                                        state = "accept_failed",
                                        error = %err,
                                        "HTTP accept loop state changed"
                                    );
                                    continue 'accept_root;
                                }
                            },
                            () = tasks.reap_one() => {}
                        }
                    }
                }
                #[cfg(not(unix))]
                {
                    loop {
                        tokio::select! {
                            biased;
                            deadline = &mut stop => {
                            info!(
                                event = EVENT_HTTP_ACCEPT_LOOP_STATE,
                                component = LOG_COMPONENT_SERVER,
                                subsystem = LOG_SUBSYSTEM_TRANSPORT,
                                state = "shutdown_signal_received",
                                "HTTP accept loop state changed"
                            );
                                break 'accept_root deadline;
                            }
                            res = listener.accept() => match res {
                                Ok(conn) => break conn,
                                Err(err) => {
                                    error!(
                                        event = EVENT_HTTP_ACCEPT_LOOP_STATE,
                                        component = LOG_COMPONENT_SERVER,
                                        subsystem = LOG_SUBSYSTEM_TRANSPORT,
                                        state = "accept_failed",
                                        error = %err,
                                        "HTTP accept loop state changed"
                                    );
                                    continue 'accept_root;
                                }
                            },
                            () = tasks.reap_one() => {}
                        }
                    }
                }
            };
            if let Some(deadline) = futures::FutureExt::now_or_never(stop.as_mut()) {
                break deadline;
            }
            configure_accepted_socket(&socket);

            let connection_ctx = ConnectionContext {
                http_server: http_server.clone(),
                internode_http_server: internode_http_server.clone(),
                cluster_peer_ips: Arc::clone(&cluster_peer_ips),
                task_owner: tasks.clone(),
                s3_service: s3_service.clone(),
                compression_config: compression_config.clone(),
                listener_settings,
                vh_domain_hosts: vh_domain_hosts.clone(),
                readiness: readiness.clone(),
                keystone_auth: auth_keystone::get_keystone_auth(),
                trusted_proxy_layer: rustfs_trusted_proxies::is_enabled().then(|| rustfs_trusted_proxies::layer().clone()),
                rate_limit_layer: api_rate_limit_layer.clone(),
                server_ctx: Arc::clone(&server_ctx),
                tls_handshake_timeout: Duration::from_secs(http1_header_read_timeout),
                external_stopped: Arc::clone(&external_stopped),
                tls_handshake_stop: tls_handshake_stop.clone(),
                internode_rpc_shutdown: internode_rpc_shutdown.clone(),
                request_body_idle_timeout: http_request_body_read_timeout,
            };

            let connection_task = tasks.spawn(process_connection(
                socket,
                tls_acceptor.clone(),
                connection_ctx,
                graceful.watcher(),
                connection_permit,
            ));
            #[cfg(test)]
            if let Some(control) = tasks.test_control() {
                *control.connection_task.lock() = connection_task;
                *control.connection_abort.lock() = tasks
                    .0
                    .joins
                    .lock()
                    .handles
                    .iter()
                    .find(|handle| Some(handle.id()) == connection_task)
                    .map(tokio::task::JoinHandle::abort_handle);
            }
            #[cfg(not(test))]
            let _ = connection_task;
        };

        let active_connections = graceful.count();
        if active_connections > 0 {
            info!(
                event = EVENT_HTTP_CONNECTION_DRAIN,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_TRANSPORT,
                state = "draining",
                active_connections,
                "HTTP connection drain started"
            );
        }
        drop(listener);
        // Unestablished TLS peers cannot receive HTTP graceful shutdown yet, but
        // already hold a watcher. Retire only that pre-request phase immediately.
        tls_handshake_stop.cancel();
        peer_refresh_stop.cancel();
        // Cancel long-lived background streaming internode RPCs (ns_scanner and
        // background walk_dir) so they unwind cooperatively inside the HTTP drain
        // window instead of pinning HTTP/2 connections past the grace deadline.
        internode_rpc_shutdown.cancel();
        drop(http_server);
        drop(internode_http_server);
        #[cfg(feature = "http3")]
        let unverified_h3 = http3_server.is_some();
        #[cfg(not(feature = "http3"))]
        let unverified_h3 = false;
        if let Some(task) = &tls_reload_task {
            task.request_stop();
        }
        let mut outcome = retire_http12_children(
            graceful.shutdown(),
            tasks,
            deadline,
            unverified_h3,
            tls_reload_task.is_some(),
            active_connections,
        )
        .await;

        if let Some(task) = tls_reload_task {
            retire_tls_reloader(&task, &mut outcome, deadline).await;
        }

        if !outcome.deadline_missed() {
            debug!(
                event = EVENT_HTTP_CONNECTION_DRAIN,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_TRANSPORT,
                state = "completed",
                "HTTP connection drain completed"
            );
        }

        #[cfg(feature = "http3")]
        if let Some((_, task)) = http3_server
            && let Err(error) = task.await
        {
            error!(
                event = EVENT_HTTP_TRANSPORT_FAILED,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_TRANSPORT,
                protocol = "http3",
                error = ?error,
                "HTTP/3 server task failed during shutdown"
            );
        }
        outcome
    });

    Ok((ShutdownHandle::new_http12(shutdown_tx, task_handle), local_addr))
}

#[derive(Clone, Copy)]
struct Http2TransportParams {
    stream_window: u32,
    conn_window: u32,
    max_frame_size: u32,
    max_header_list_size: u32,
    max_concurrent_streams: u32,
    keep_alive_interval_secs: u64,
    keep_alive_timeout_secs: u64,
}

fn configured_http1_max_buf_size() -> usize {
    rustfs_utils::get_env_usize(rustfs_config::ENV_HTTP1_MAX_BUF_SIZE, rustfs_config::DEFAULT_HTTP1_MAX_BUF_SIZE)
        .max(MIN_HTTP1_MAX_BUF_SIZE)
}

fn build_http_conn_builder<E>(
    executor: E,
    http1_header_read_timeout: u64,
    http1_max_buf_size: usize,
    h2_params: Http2TransportParams,
    h2_max_pending_accept_reset_streams: usize,
) -> ConnBuilder<E> {
    let mut conn_builder = ConnBuilder::new(executor);

    // Optimize for HTTP/1.1 (S3 small files/management plane)
    conn_builder
        .http1()
        .timer(TokioTimer::new())
        .keep_alive(true)
        .header_read_timeout(Duration::from_secs(http1_header_read_timeout))
        .max_buf_size(http1_max_buf_size.max(MIN_HTTP1_MAX_BUF_SIZE))
        .writev(true);

    // Optimize for HTTP/2 (AI/Data Lake high concurrency synchronization)
    conn_builder
        .http2()
        .timer(TokioTimer::new())
        .adaptive_window(true)
        .initial_stream_window_size(h2_params.stream_window)
        .initial_connection_window_size(h2_params.conn_window)
        .max_frame_size(h2_params.max_frame_size)
        .max_concurrent_streams(Some(h2_params.max_concurrent_streams))
        .max_header_list_size(h2_params.max_header_list_size)
        .max_pending_accept_reset_streams(Some(h2_max_pending_accept_reset_streams))
        .keep_alive_interval(Some(Duration::from_secs(h2_params.keep_alive_interval_secs)))
        .keep_alive_timeout(Duration::from_secs(h2_params.keep_alive_timeout_secs));

    conn_builder
}

#[derive(Clone)]
struct ConnectionContext {
    http_server: Arc<ConnBuilder<HttpTaskExecutor>>,
    internode_http_server: Arc<ConnBuilder<HttpTaskExecutor>>,
    cluster_peer_ips: Arc<ClusterPeerIps>,
    task_owner: HttpTaskExecutor,
    s3_service: S3EdgeService,
    compression_config: HttpCompressionConfig,
    listener_settings: ListenerSettings,
    /// Port-stripped virtual-hosted-style domains, for bucket-level CORS resolution.
    vh_domain_hosts: Arc<[String]>,
    readiness: Arc<GlobalReadiness>,
    /// Pre-computed Keystone auth provider (avoids per-connection OnceLock read).
    keystone_auth: Option<Arc<rustfs_keystone::KeystoneAuthProvider>>,
    /// Pre-computed trusted proxy layer (avoids per-connection is_enabled() check).
    trusted_proxy_layer: Option<rustfs_trusted_proxies::TrustedProxyLayer>,
    /// Per-client API rate limit layer; `None` when disabled (the default).
    /// All clones share one limiter, keeping budgets global across connections.
    rate_limit_layer: Option<RateLimitLayer>,
    server_ctx: Arc<ServerContextSlot>,
    /// Deadline for the TLS handshake of this connection. Reuses the HTTP/1 header-read budget,
    /// the existing slow-client bound for the pre-request phase, and is pre-computed with the
    /// other transport parameters to avoid a per-connection env read.
    tls_handshake_timeout: Duration,
    external_stopped: Arc<AtomicBool>,
    tls_handshake_stop: tokio_util::sync::CancellationToken,
    internode_rpc_shutdown: tokio_util::sync::CancellationToken,
    /// Inter-chunk timeout used while discarding a raw HTTP/1 request body
    /// after an S3 operation has already produced its response.
    request_body_idle_timeout: Duration,
}

type PathResponseFuture<S, ReqBody, Body, R> =
    futures::future::MapOk<hyper_util::service::TowerToHyperServiceFuture<S, HttpRequest<ReqBody>>, fn(Response<Body>) -> R>;

// Select the stack before Tower clones the service and waits for readiness.
#[derive(Clone)]
struct PathDispatchService<A, B> {
    external: TowerToHyperService<A>,
    internode: Option<TowerToHyperService<B>>,
    external_stopped: Arc<AtomicBool>,
}

impl<A, B> PathDispatchService<A, B> {
    fn new(external: A, internode: Option<B>, external_stopped: Arc<AtomicBool>) -> Self {
        Self {
            external: TowerToHyperService::new(external),
            internode: internode.map(TowerToHyperService::new),
            external_stopped,
        }
    }

    fn is_internode_path(path: &str) -> bool {
        crate::server::has_path_prefix(path, crate::server::RPC_PREFIX)
    }
}

impl<A, B, ReqBody, ExternalBody, InternodeBody> hyper::service::Service<HttpRequest<ReqBody>> for PathDispatchService<A, B>
where
    ExternalBody: Default,
    A: Service<HttpRequest<ReqBody>, Response = Response<ExternalBody>> + Clone,
    B: Service<HttpRequest<ReqBody>, Response = Response<InternodeBody>, Error = A::Error> + Clone,
{
    type Response = Response<http_body_util::Either<ExternalBody, InternodeBody>>;
    type Error = A::Error;
    type Future = futures::future::Either<
        futures::future::Either<
            PathResponseFuture<A, ReqBody, ExternalBody, Self::Response>,
            std::future::Ready<std::result::Result<Self::Response, Self::Error>>,
        >,
        PathResponseFuture<B, ReqBody, InternodeBody, Self::Response>,
    >;

    fn call(&self, req: HttpRequest<ReqBody>) -> Self::Future {
        use futures::{TryFutureExt as _, future::Either};
        if let Some(internode) = &self.internode
            && Self::is_internode_path(req.uri().path())
        {
            Either::Right(
                internode
                    .call(req)
                    .map_ok(|response| response.map(http_body_util::Either::Right)),
            )
        } else {
            // Tonic uses a different path from HTTP RPC. Preserve its normal
            // routing and authentication on established HTTP/2 connections.
            if self.internode.is_some()
                && self.external_stopped.load(Ordering::Acquire)
                && !(super::hybrid::is_grpc_request(&req)
                    && (crate::server::has_path_prefix(req.uri().path(), TONIC_RPC_PREFIX)
                        || matches!(req.uri().path(), rustfs_protos::READ_STREAM_PATH | rustfs_protos::RENAME_STREAM_PATH)))
            {
                let mut response = Response::new(http_body_util::Either::Left(ExternalBody::default()));
                *response.status_mut() = http::StatusCode::SERVICE_UNAVAILABLE;
                return Either::Left(Either::Right(std::future::ready(Ok(response))));
            }
            Either::Left(Either::Left(
                self.external
                    .call(req)
                    .map_ok(|response| response.map(http_body_util::Either::Left)),
            ))
        }
    }
}

/// Adapter that implements the OpenTelemetry [`Extractor`] trait for Hyper's
/// [`HeaderMap`], enabling trace context propagation by extracting
/// OpenTelemetry headers from incoming HTTP requests.
pub struct HeaderMapCarrier<'a> {
    headers: &'a HeaderMap,
}

impl<'a> HeaderMapCarrier<'a> {
    pub fn new(headers: &'a HeaderMap) -> Self {
        Self { headers }
    }
}

impl<'a> opentelemetry::propagation::Extractor for HeaderMapCarrier<'a> {
    fn get(&self, key: &str) -> Option<&str> {
        self.headers.get(key).and_then(|v| v.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.headers.keys().map(|k| k.as_str()).collect()
    }

    fn get_all(&self, key: &str) -> Option<Vec<&str>> {
        let headers = self
            .headers
            .get_all(key)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .collect::<Vec<_>>();

        if headers.is_empty() { None } else { Some(headers) }
    }
}

#[allow(clippy::too_many_arguments)]
fn build_tcp_external_stack(
    service: TcpCoreService,
    remote_addr: Option<RemoteAddr>,
    trusted_proxy_layer: Option<rustfs_trusted_proxies::TrustedProxyLayer>,
    listener_settings: ListenerSettings,
    rate_limit_layer: Option<RateLimitLayer>,
    connection_is_tls: bool,
    readiness: Arc<GlobalReadiness>,
    keystone_auth: Option<Arc<rustfs_keystone::KeystoneAuthProvider>>,
    compression_config: HttpCompressionConfig,
    server_ctx: Arc<ServerContextSlot>,
    vh_domain_hosts: Arc<[String]>,
    management_shutdown: Option<tokio_util::sync::CancellationToken>,
) -> TcpExternalService {
    TcpExternalService::new(
        ServiceBuilder::new()
            .map_response(|response: Response<_>| response.map(TcpExternalBody))
            .map_err(TcpServiceError)
            .service(external_service_stack!(
                service,
                remote_addr,
                trusted_proxy_layer,
                listener_settings,
                rate_limit_layer,
                connection_is_tls,
                readiness,
                keystone_auth,
                compression_config,
                server_ctx,
                vh_domain_hosts,
                management_shutdown
            )),
    )
}

fn build_tcp_internode_stack(
    service: TcpCoreService,
    remote_addr: Option<RemoteAddr>,
    trusted_proxy_layer: Option<rustfs_trusted_proxies::TrustedProxyLayer>,
    readiness: Arc<GlobalReadiness>,
    keystone_auth: Option<Arc<rustfs_keystone::KeystoneAuthProvider>>,
    compression_config: HttpCompressionConfig,
) -> TcpInternodeService {
    let compression_enabled = compression_config.enabled;
    TcpInternodeService::new(
        ServiceBuilder::new()
            .map_response(|response: Response<_>| response.map(TcpInternodeBody))
            .map_err(TcpServiceError)
            .layer(AddExtensionLayer::new(remote_addr))
            .option_layer(remote_addr.map(|ra| AddExtensionLayer::new(ra.0)))
            .option_layer(trusted_proxy_layer)
            .layer(SetRequestIdLayer::x_request_id(MakeRequestUuid))
            .layer(RequestContextLayer)
            .layer(EmptyBodyContentLengthCompatLayer)
            .layer(CatchPanicLayer::new())
            .layer(ReadinessGateLayer::new(readiness))
            .layer(KeystoneAuthLayer::new(keystone_auth))
            // Maintain the in-flight request gauge with an RAII guard so it is
            // decremented exactly once per request (backlog#806-35). Placed just
            // outside TraceLayer so the counting window matches the old on_request
            // timing while avoiding the 5xx double-decrement.
            .layer(InFlightLayer)
            .layer(
                TraceLayer::new_for_http()
                    .make_span_with(make_http_trace_span)
                    .on_request(|request: &HttpRequest<_>, span: &Span| {
                        let _enter = span.enter();
                        trace!("HTTP request started");
                        let method_metrics = http_method_metrics(request.method());
                        // In-flight counting is handled by InFlightLayer's RAII guard
                        // (backlog#806-35); do not adjust the active-requests gauge here.
                        method_metrics.requests.increment(1);

                        if let Some(cl) = request.headers().get("content-length")
                            && let Some(len) = cl.to_str().ok().and_then(|s| s.parse::<u64>().ok())
                        {
                            REQUEST_BODY_BYTES_COUNTER.increment(len);
                            method_metrics.request_body_size.record(len as f64);
                        }
                    })
                    .on_response(trace_on_response)
                    .on_body_chunk(|chunk: &Bytes, latency: Duration, span: &Span| {
                        RESP_BODY_BYTES_COUNTER.increment(usize_to_u64_saturating(chunk.len()));
                        record_response_body_chunk_observation(chunk.len(), latency);
                        #[cfg(feature = "tracing-chunk-debug")]
                        {
                            let _enter = span.enter();
                            debug!(
                                chunk_bytes = chunk.len(),
                                duration_ms = duration_ms(latency),
                                "HTTP response body chunk sent"
                            );
                        }
                        #[cfg(not(feature = "tracing-chunk-debug"))]
                        {
                            let _ = (latency, span);
                        }
                    })
                    .on_eos(|_trailers: Option<&HeaderMap>, stream_duration: Duration, span: &Span| {
                        record_response_body_stream_duration(stream_duration);
                        #[cfg(feature = "tracing-chunk-debug")]
                        {
                            let _enter = span.enter();
                            debug!(duration_ms = duration_ms(stream_duration), "HTTP response stream closed");
                        }
                        #[cfg(not(feature = "tracing-chunk-debug"))]
                        {
                            let _ = (_trailers, stream_duration, span);
                        }
                    })
                    .on_failure(|error, latency: Duration, span: &Span| {
                        let _enter = span.enter();
                        // In-flight counting is handled by InFlightLayer's RAII guard
                        // (backlog#806-35). This hook previously also fired for 5xx
                        // responses (which ALSO hit on_response), double-decrementing
                        // the gauge; only the failure metric is recorded here now.
                        HTTP_TRANSPORT_FAILURES_COUNTER.increment(1);
                        record_http_transport_failure_if_body_error(&error);
                        trace!(error = ?error, duration_ms = duration_ms(latency), "HTTP request failure captured by trace layer");
                    }),
            )
            .layer(PropagateRequestIdLayer::x_request_id())
            .layer(ResponseCompressionLayer::new(compression_config))
            .option_layer(compression_enabled.then_some(PathCategoryInjectionLayer))
            // The internode lane only serves `/rustfs/rpc/...` gRPC requests.
            // Keep safety/observability layers above, but leave S3/REST
            // compatibility rewrites on the external lane.
            .service(service),
    )
}

// Keep the server watcher alive through the drain. On HTTP/2 a graceful
// shutdown sends GOAWAY so cached Tonic channels redial on the next RPC,
// while accepted unary calls can finish on the original connection.
async fn serve_rotating_h2<C: hyper_util::server::graceful::GracefulConnection>(
    conn: C,
    watcher: Watcher,
    rotation: &tokio_util::sync::CancellationToken,
    shutdown: &tokio_util::sync::CancellationToken,
) -> C::Output {
    tokio::pin!(conn);
    tokio::select! {
        biased;
        () = rotation.cancelled() => {},
        () = shutdown.cancelled() => {},
        result = &mut conn => return result,
    }
    conn.as_mut().graceful_shutdown();
    let result = conn.await;
    drop(watcher);
    result
}

/// Process a single incoming TCP connection.
///
/// This function is executed in a new Tokio task, and it will:
/// 1. If TLS is configured, perform TLS handshake.
/// 2. Build a complete service stack for this connection, including S3, RPC services, and all middleware.
/// 3. Use Hyper to handle HTTP requests on this connection.
/// 4. Incorporate connections into the management of elegant closures.
fn process_connection(
    socket: TcpStream,
    tls_acceptor: Option<Arc<TlsAcceptorHolder>>,
    context: ConnectionContext,
    graceful: Watcher,
    connection_permit: Option<OwnedSemaphorePermit>,
) -> futures::future::BoxFuture<'static, ()> {
    let span = tracing::info_span!(
        "process_connection",
        peer_addr = %socket.peer_addr().map(|a| a.to_string()).unwrap_or_else(|_| "unknown".to_string())
    );
    Box::pin(
        async move {
            // Hold the connection-cap permit for the lifetime of this task; RAII
            // release covers TLS handshake failures and normal close alike.
            let _connection_permit = connection_permit;
            let ConnectionContext {
                http_server,
                internode_http_server,
                cluster_peer_ips,
                task_owner,
                s3_service,
                compression_config,
                listener_settings,
                vh_domain_hosts,
                readiness,
                keystone_auth,
                trusted_proxy_layer,
                rate_limit_layer,
                server_ctx,
                tls_handshake_timeout,
                external_stopped,
                tls_handshake_stop,
                internode_rpc_shutdown,
                request_body_idle_timeout,
            } = context;

            // Whether this listener terminated TLS for this connection; the SSE-C
            // transport policy needs the connection's own answer, not a
            // deployment-wide setting.
            let tls_handshake = tls_acceptor.as_ref().map(|holder| holder.handshake_snapshot());
            let connection_is_tls = tls_handshake.is_some();
            let rename_stream_enabled = listener_settings.role == ListenerRole::Data
                && rustfs_protos::rename_stream_enabled()
                && rustfs_utils::get_env_bool("RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH", true);
            let stream_enabled = listener_settings.role == ListenerRole::Data
                && matches!(
                    rustfs_protos::ReadStreamMode::configured(),
                    Ok(rustfs_protos::ReadStreamMode::Auto | rustfs_protos::ReadStreamMode::On)
                );

            let core_service = if listener_settings.role == ListenerRole::Management {
                // Do not install any direct RPC or Swift dispatch on the management listener.
                let service =
                    EarlyResponseBodyService::new(s3_service, request_body_idle_timeout).with_task_owner(task_owner.clone());
                TcpCoreService::new(
                    ServiceBuilder::new()
                        .map_response(|response: Response<EdgeBody>| {
                            response.map(|rest_body| super::hybrid::HybridBody::Rest { rest_body })
                        })
                        .service(service),
                )
            } else {
                // Build the hybrid service per-connection.
                // Note: NodeService is not Clone (holds LocalPeerS3Client), and the SwiftService
                // type is feature-gated, so we cannot pre-build the full hybrid service.
                // The construction cost is negligible (struct wrapping only, no I/O).
                // Align the server codec limit with the client (both default to
                // `DEFAULT_GRPC_SERVER_MESSAGE_LEN`, 100 MiB) so `bytes`-carrying unary RPCs are not
                // capped by tonic's 4 MiB default. Env-overridable via RUSTFS_INTERNODE_RPC_MAX_MESSAGE_SIZE.
                // Codec size limits live on the generated service servers, so set them before wrapping
                // each service in the auth interceptor.
                let rpc_max_message_size = rustfs_protos::internode_rpc_max_message_size();
                let node_service = NodeServiceServer::new(make_server_for_slot(Arc::clone(&server_ctx)))
                    .max_decoding_message_size(rpc_max_message_size)
                    .max_encoding_message_size(rpc_max_message_size);
                let heal_control_max_message_size = rustfs_protos::HEAL_CONTROL_RPC_MAX_MESSAGE_SIZE;
                let heal_control_service = InterceptedService::new(
                    HealControlServiceServer::new(storage::tonic_service::make_heal_control_server_with_cache(
                        server_ctx.heal_topology_fingerprint(),
                    ))
                    .max_decoding_message_size(heal_control_max_message_size)
                    .max_encoding_message_size(heal_control_max_message_size),
                    check_auth,
                );
                let tier_mutation_control_max_message_size = rustfs_protos::TIER_MUTATION_RPC_MAX_MESSAGE_SIZE;
                let tier_mutation_control_service = InterceptedService::new(
                    TierMutationControlServiceServer::new(storage::tonic_service::make_tier_mutation_control_server_for_slot(
                        Arc::clone(&server_ctx),
                    ))
                    .max_decoding_message_size(tier_mutation_control_max_message_size)
                    .max_encoding_message_size(tier_mutation_control_max_message_size),
                    check_auth,
                );
                let mut controls = Routes::new(InterceptedService::new(
                    storage::tonic_service::make_scanner_control_server_for_slot(Arc::clone(&server_ctx)),
                    check_auth,
                ))
                .add_service(heal_control_service)
                .add_service(tier_mutation_control_service);
                if let Some((_, rotation)) = &tls_handshake
                    && stream_enabled
                {
                    controls = controls.add_service(InterceptedService::new(
                        make_server_for_slot(Arc::clone(&server_ctx))
                            .into_read_version_service(internode_rpc_shutdown.clone(), rotation.clone()),
                        check_auth,
                    ));
                }
                if let Some((_, rotation)) = &tls_handshake
                    && rename_stream_enabled
                {
                    controls = controls.add_service(InterceptedService::new(
                        make_server_for_slot(Arc::clone(&server_ctx))
                            .into_rename_stream_service(internode_rpc_shutdown.clone(), rotation.clone()),
                        check_auth,
                    ));
                }
                let rpc_service = RpcRequestPathService::new(node_rpc_routes(node_service, controls));

                #[cfg(feature = "swift")]
                let s3_service = SwiftService::new(true, None, s3_service);
                let http_service =
                    EarlyResponseBodyService::new(s3_service, request_body_idle_timeout).with_task_owner(task_owner.clone());
                #[cfg(not(feature = "internode-transport"))]
                let http_service = InternodeRpcService::new(http_service).with_shutdown(internode_rpc_shutdown);
                #[cfg(feature = "internode-transport")]
                let http_service = InternodeRpcService::with_external_control(http_service, server_ctx.peer_control())
                    .with_shutdown(internode_rpc_shutdown);

                TcpCoreService::new(hybrid(http_service, rpc_service))
            };

            let remote_addr = match socket.peer_addr() {
                Ok(addr) => Some(RemoteAddr(addr)),
                Err(e) => {
                    warn!(
                        event = EVENT_PEER_ADDR_UNAVAILABLE,
                        component = LOG_COMPONENT_SERVER,
                        subsystem = LOG_SUBSYSTEM_HTTP,
                        error = %e,
                        "Failed to obtain peer address; policy evaluation may fall back to a default source IP"
                    );
                    None
                }
            };
            // ── Canonical External Middleware Stack Order (outermost → innermost) ──
            // This order MUST be preserved across refactorings.
            // Only AddExtensionLayer (layers 1-2) are per-connection; layers 3-26 are stateless or conditional.
            //
            //  1. AddExtensionLayer<RemoteAddr>           — per-connection peer address
            //  2. AddExtensionLayer<SocketAddr>           — per-connection raw socket addr (TrustedProxy)
            //  3. TrustedProxyLayer                       — conditional, parses X-Forwarded-For
            //  4. MapRequest                              — HTTP/3 forwarded-proto normalization
            //  5. ApiPrefixLayer                          — Console listener only when configured, strips RUSTFS_CONSOLE_API_PREFIX before routing and signature verification
            //  6. ExternalRequestContextLayer             — S3 canonical ID / control-plane propagated ID
            //  7. ListenerBoundaryLayer                   — immutable data or management listener role
            //  8. StsQueryApiCompatLayer                  — route-scoped STS envelopes, including outer short-circuit errors
            //  9. EmptyBodyContentLengthCompatLayer       — adds Content-Length: 0 for admin, console and internode routes (S3 half retired)
            // 10. CatchPanicLayer                         — panic → 500
            // 11. RateLimitLayer                          — conditional (external stack only), per-client 429 throttling
            // 12. SsecTransportLayer                      — SSE-C plaintext transport check / RUSTFS_SSE_C_REQUIRE_TLS
            // 13. ReadinessGateLayer                      — blocks until ready
            // 14. KeystoneAuthLayer                       — X-Auth-Token validation
            // 15. InFlightLayer                           — RAII in-flight request gauge guard
            // 16. TraceLayer                              — request span creation + metrics
            // 17. RequestLoggingLayer                     — single completion event per request
            // 18. ResponseCompressionLayer                — response compression predicate (whitelist, path-aware)
            // 19. PathCategoryInjectionLayer              — conditional, injects path category when compression is enabled
            // 20. IcebergRestErrorCompatLayer             — Iceberg REST JSON error compatibility
            // 21. PostObjectLocationFixLayer              — absolute, encoded POST Object Location
            // 22. ConditionalCorsLayer                    — S3 API CORS
            // 23. RedirectLayer                           — console redirect (conditional)
            // 24. BodylessStatusFixLayer                  — clears body for 1xx/204/205/304 responses across gateway/website/console
            // 25. HeadRequestBodyFixLayer                 — strips actual body bytes from HEAD responses across gateway/website/console
            // 26. PublicHealthEndpointLayer               — handles public health before the stack
            // `tests::stack_census` and `tests::middleware_matrix_census` pin this 26-layer order
            // against the real `external_service_stack!` expansion. Per T2.12 (rustfs/backlog#2771),
            // the five S3-only s3s patch layers were deleted (SigV4HeaderGuard, S3ErrorMessageCompat,
            // DoubleSlashListBucketsCompat, VirtualHostStyleHint, ObjectAttributesEtagFix), while
            // layers 6, 7, 18, 22 and 23 in `server::legacy_compat` remain retained on the outer stack
            // for their active non-S3 / shared outer-edge responsibilities.
            // The internode lane below intentionally keeps only the shared
            // transport/auth/observability subset needed by `/rustfs/rpc/...`.
            // ─────────────────────────────────────────────────────────────
            let external_stack_service = build_tcp_external_stack(
                core_service.clone(),
                remote_addr,
                trusted_proxy_layer.clone(),
                listener_settings,
                rate_limit_layer,
                connection_is_tls,
                readiness.clone(),
                keystone_auth.clone(),
                compression_config.clone(),
                server_ctx,
                vh_domain_hosts,
                (listener_settings.role == ListenerRole::Management).then(|| tls_handshake_stop.clone()),
            );
            let internode_stack_service = (listener_settings.role == ListenerRole::Data).then(|| {
                build_tcp_internode_stack(
                    core_service,
                    remote_addr,
                    trusted_proxy_layer,
                    readiness,
                    keystone_auth,
                    compression_config,
                )
            });
            let hybrid_service = PathDispatchService::new(external_stack_service, internode_stack_service, external_stopped);

            #[cfg(test)]
            let hybrid_service = HttpLeafTestService {
                inner: hybrid_service,
                control: task_owner.test_control(),
            };

            let conn_server = || {
                if listener_settings.role == ListenerRole::Data
                    && let Some(remote) = remote_addr
                    && cluster_peer_ips.contains(remote.0.ip())
                {
                    &internode_http_server
                } else {
                    &http_server
                }
            };

            // Decide whether to handle HTTPS or HTTP connections based on the existence of TLS Acceptor
            if let Some((acceptor, rotation)) = tls_handshake {
                trace!("TLS handshake start");
                let peer_addr = socket
                    .peer_addr()
                    .ok()
                    .map_or_else(|| "unknown".to_string(), |addr| addr.to_string());
                #[cfg(test)]
                if let Some(control) = task_owner.test_control() {
                    control.tls_handshake_started.cancel();
                }
                let accepted = tokio::select! {
                    biased;
                    () = tls_handshake_stop.cancelled() => return,
                    accepted = accept_tls_with_deadline(&acceptor, socket, tls_handshake_timeout) => accepted,
                };
                match accepted {
                    Ok(tls_socket) => {
                        trace!("TLS handshake successful");
                        let rotate_h2 =
                            (stream_enabled || rename_stream_enabled) && tls_socket.get_ref().1.alpn_protocol() == Some(b"h2");
                        let stream = TokioIo::new(tls_socket);
                        let conn = conn_server().serve_connection(stream, hybrid_service);
                        let result = if rotate_h2 {
                            serve_rotating_h2(conn, graceful, &rotation, &tls_handshake_stop).await
                        } else {
                            graceful.watch(conn).await
                        };
                        if let Err(err) = result {
                            handle_connection_error(Some(peer_addr.as_str()), &*err);
                        }
                    }
                    Err(TlsAcceptFailure::Timeout) => {
                        let kind = TlsHandshakeFailureKind::Timeout;
                        let err = format!("TLS handshake did not complete within {}s", tls_handshake_timeout.as_secs());
                        record_tls_handshake_failure(listener_settings.role, &peer_addr, kind, &err);

                        return;
                    }
                    Err(TlsAcceptFailure::Handshake(err)) => {
                        let err_str = err.to_string();
                        let kind = TlsHandshakeFailureKind::classify(&err_str);
                        record_tls_handshake_failure(listener_settings.role, &peer_addr, kind, &err);
                        trace!(
                            peer_addr = %peer_addr,
                            error_type = %std::any::type_name_of_val(&err),
                            error_details = %err,
                            "TLS handshake failure details"
                        );

                        return;
                    }
                }
                trace!("TLS handshake success");
            } else {
                trace!("HTTP connection handling start");
                let peer_addr = socket.peer_addr().ok().map(|addr| addr.to_string());
                let stream = TokioIo::new(socket);
                let conn = conn_server().serve_connection(stream, hybrid_service);
                if let Err(err) = graceful.watch(conn).await {
                    handle_connection_error(peer_addr.as_deref(), &*err);
                }
                trace!("HTTP connection handling finished");
            };
        }
        .instrument(span),
    )
}

/// Handles connection errors by logging them with appropriate severity
fn handle_connection_error(peer_addr: Option<&str>, err: &(dyn std::error::Error + 'static)) {
    let peer_addr = peer_addr.unwrap_or("unknown");
    if let Some(hyper_err) = err.downcast_ref::<hyper::Error>() {
        if hyper_err.is_parse() {
            log_transport_failed(peer_addr, "parse_failure", &hyper_err.to_string());
        } else if hyper_err.is_user() {
            // is_user() = "error from user's Body stream": the application
            // returned a streaming body that failed mid-flight. Log the full
            // error source chain so the underlying cause (disk read failure,
            // upstream RPC error, deleted object, etc.) is visible.
            let cause = std::error::Error::source(hyper_err)
                .map(|e| e.to_string())
                .unwrap_or_default();
            error!(
                event = EVENT_HTTP_TRANSPORT_FAILED,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_TRANSPORT,
                peer_addr = %peer_addr,
                error_kind = "service_error",
                error = %hyper_err,
                cause = %cause,
                result = "transport_error",
                "HTTP transport failed"
            );
        } else if let Some(kind) =
            peer_transport_close_kind(err).or_else(|| hyper_body_write_close_kind(&format!("{hyper_err:?}")))
        {
            log_transport_closed(peer_addr, kind, &hyper_err.to_string(), "client_disconnect");
        } else if hyper_err.is_incomplete_message() {
            log_transport_closed(peer_addr, "incomplete_message", &hyper_err.to_string(), "client_disconnect");
        } else if hyper_err.is_closed() {
            log_transport_closed(peer_addr, "connection_closed", &hyper_err.to_string(), "client_disconnect");
        } else if hyper_err.is_canceled() {
            log_transport_closed(peer_addr, "canceled", &hyper_err.to_string(), "client_disconnect");
        } else if format!("{:?}", hyper_err).contains("HeaderTimeout") {
            log_transport_closed(peer_addr, "header_timeout", &hyper_err.to_string(), "client_timeout");
        } else {
            error!(
                event = EVENT_HTTP_TRANSPORT_FAILED,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_TRANSPORT,
                peer_addr = %peer_addr,
                error_kind = "hyper_error",
                error = ?hyper_err,
                result = "transport_error",
                "HTTP transport failed"
            );
        }
    } else if let Some(io_err) = err.downcast_ref::<Error>() {
        if let Some(kind) = peer_transport_close_kind(err) {
            log_transport_closed(peer_addr, kind, &io_err.to_string(), "client_disconnect");
            return;
        }
        error!(
            event = EVENT_HTTP_TRANSPORT_FAILED,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_TRANSPORT,
            peer_addr = %peer_addr,
            error_kind = "io_error",
            error = %io_err,
            result = "transport_error",
            "HTTP transport failed"
        );
    } else {
        error!(
            event = EVENT_HTTP_TRANSPORT_FAILED,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_TRANSPORT,
            peer_addr = %peer_addr,
            error_kind = "unknown_error",
            error = ?err,
            result = "transport_error",
            "HTTP transport failed"
        );
    }
}

fn peer_transport_close_kind(err: &(dyn std::error::Error + 'static)) -> Option<&'static str> {
    let mut source = Some(err);
    while let Some(error) = source {
        if let Some(io_error) = error.downcast_ref::<Error>() {
            let kind = match io_error.kind() {
                std::io::ErrorKind::BrokenPipe => Some("broken_pipe"),
                std::io::ErrorKind::ConnectionReset => Some("connection_reset"),
                std::io::ErrorKind::ConnectionAborted => Some("connection_aborted"),
                _ => None,
            };
            if kind.is_some() {
                return kind;
            }
        }
        source = error.source();
    }
    None
}

fn hyper_body_write_close_kind(debug: &str) -> Option<&'static str> {
    let debug = debug.to_ascii_lowercase();
    let fields = debug.strip_prefix("hyper::error(bodywrite, os {")?.split("message:").next()?;
    let kind = fields.split(',').find_map(|field| field.trim().strip_prefix("kind: "))?;
    match kind.trim_end_matches([' ', '}']) {
        "brokenpipe" => Some("broken_pipe"),
        "connectionreset" => Some("connection_reset"),
        "connectionaborted" => Some("connection_aborted"),
        _ => None,
    }
}

fn mark_rpc_signature_verified(req: &Request<()>, audience: &str) {
    if let Some(verified) = req.extensions().get::<RpcSignatureVerified>() {
        verified.mark_verified_with_audience(audience);
    }
}

fn parse_wildcard_bind_port(local_node_name: &str) -> Option<u16> {
    if let Some(port_str) = local_node_name.strip_prefix(":::") {
        return port_str.parse::<u16>().ok();
    }
    if let Ok(sock) = local_node_name.parse::<std::net::SocketAddr>() {
        return sock.ip().is_unspecified().then_some(sock.port());
    }
    None
}

#[allow(clippy::result_large_err)]
fn resolve_incoming_rpc_audience(
    local_node_name: &str,
    req: &Request<()>,
    target: &RpcRequestTarget,
) -> std::result::Result<String, Status> {
    if let Some(local_port) = parse_wildcard_bind_port(local_node_name) {
        let incoming = req
            .extensions()
            .get::<RpcRequestAuthority>()
            .and_then(|auth| auth.0.as_deref())
            .or_else(|| target.uri.authority().map(|auth| auth.as_str()));
        if let Some(raw_authority) = incoming {
            let normalized = normalize_tonic_rpc_audience(raw_authority)
                .map_err(|_| Status::unauthenticated("Invalid RPC request authority"))?;
            let parsed = normalized
                .parse::<http::uri::Authority>()
                .map_err(|_| Status::unauthenticated("Invalid RPC request authority"))?;
            let authority_port = match parsed.port_u16() {
                Some(port) => port,
                None => match target.uri.scheme_str() {
                    Some(scheme) if scheme.eq_ignore_ascii_case("http") => 80,
                    Some(scheme) if scheme.eq_ignore_ascii_case("https") => 443,
                    _ => return Err(Status::unauthenticated("Missing RPC request authority port")),
                },
            };
            if authority_port != local_port {
                return Err(Status::unauthenticated("Mismatched RPC request authority port"));
            }
            if !crate::pool_reload::is_verified_local_rpc_authority(parsed.host(), authority_port, local_port) {
                return Err(Status::unauthenticated("Untrusted RPC request authority"));
            }
            return Ok(normalized);
        }
        return normalize_tonic_rpc_audience(&format!("[::]:{local_port}"))
            .map_err(|_| Status::unavailable("Invalid local RPC identity"));
    }
    normalize_tonic_rpc_audience(local_node_name).map_err(|_| Status::unavailable("Invalid local RPC identity"))
}

/// Whether an error from `verify_tonic_rpc_signature_with_bootstrap` was raised only after the
/// caller's request HMAC verified.
///
/// Only post-HMAC rejections may receive secret-keyed boot-epoch and capability proofs so cluster
/// restart recovery, strict replay-scope bootstrap, and replay-cache overload retries keep working
/// without emitting secret-keyed proofs to unauthenticated callers.
fn rpc_auth_failure_verified_signature(error: &std::io::Error, failure_reason: &str) -> bool {
    storage::rpc_auth_is_resource_exhausted(error)
        || matches!(
            failure_reason,
            "stale_boot_epoch"
                | "replay_scope_required"
                | "replay_detected"
                | "replay_cache_capacity"
                | "replay_cache_memory"
                | "replay_cache_allocation"
                | "replay_cache_unavailable"
                | "replay_expiry_overflow"
                | "timestamp_expired_after_clock_regression"
        )
}

fn rpc_auth_failure_status(error: &std::io::Error) -> Status {
    if storage::rpc_auth_is_resource_exhausted(error) {
        crate::error::rpc_replay_admission_exhausted_status()
    } else if storage::tonic_rpc_auth_failure_reason(error) == "stale_boot_epoch" {
        Status::unavailable("RPC boot epoch changed")
    } else {
        Status::unauthenticated("No valid auth token")
    }
}

#[allow(clippy::result_large_err)]
fn check_auth(mut req: Request<()>) -> std::result::Result<Request<()>, Status> {
    let local_node_name =
        storage::try_current_local_node_name().ok_or_else(|| Status::unavailable("RPC identity unavailable"))?;
    let target = req
        .extensions()
        .get::<RpcRequestTarget>()
        .ok_or_else(|| Status::unauthenticated("Missing RPC request target"))?;
    let audience = resolve_incoming_rpc_audience(&local_node_name, &req, target)?;
    if target.method != Method::POST {
        return Err(Status::unauthenticated("Invalid RPC request method"));
    }
    let rpc_method = target
        .uri
        .path()
        .strip_prefix(TONIC_RPC_PREFIX)
        .and_then(|suffix| suffix.strip_prefix('/'))
        .or_else(|| (target.uri.path() == rustfs_protos::READ_STREAM_PATH).then_some("ReadVersionStream"))
        .or_else(|| (target.uri.path() == rustfs_protos::RENAME_STREAM_PATH).then_some("RenameDataStream"))
        .or_else(|| (target.uri.path() == HEAL_CONTROL_TONIC_RPC_PATH).then_some("HealControl"))
        .or_else(|| (target.uri.path() == SCANNER_SCOPED_DIRTY_USAGE_ACK_TONIC_RPC_PATH).then_some("ScannerScopedDirtyUsageAck"))
        .or_else(|| (target.uri.path() == SCANNER_USAGE_WATCH_TONIC_RPC_PATH).then_some("ScannerUsageWatch"))
        .or_else(|| (target.uri.path() == TIER_MUTATION_PREPARE_TONIC_RPC_PATH).then_some("PrepareTierMutation"))
        .or_else(|| (target.uri.path() == TIER_MUTATION_COMMIT_TONIC_RPC_PATH).then_some("CommitTierMutation"))
        .or_else(|| (target.uri.path() == TIER_MUTATION_ABORT_TONIC_RPC_PATH).then_some("AbortTierMutation"))
        .filter(|method| !method.is_empty() && !method.contains('/'))
        .ok_or_else(|| Status::unauthenticated("Invalid RPC request path"))?;
    debug_assert!(!rpc_method.is_empty());
    let peer_remote_addr = req
        .extensions()
        .get::<Option<RemoteAddr>>()
        .copied()
        .flatten()
        .or_else(|| req.extensions().get::<RemoteAddr>().copied());
    let peer_ip = peer_remote_addr.map(|addr| addr.0.ip());
    let allow_replay_scope_bootstrap = target.uri.path() == "/node_service.NodeService/Ping"
        && tonic_boot_epoch_challenge(req.metadata().as_ref()).is_ok_and(|challenge| challenge.is_some());
    verify_tonic_rpc_signature_with_bootstrap_and_peer(
        &audience,
        target.uri.path(),
        req.metadata().as_ref(),
        allow_replay_scope_bootstrap,
        peer_ip,
    )
    .map_err(|e| {
        let rpc_path = target.uri.path();
        let rpc_service = rpc_path
            .strip_prefix('/')
            .and_then(|path| path.split_once('/'))
            .map(|(service, _)| service)
            .unwrap_or("unknown");
        let peer_addr = peer_remote_addr
            .map(|addr| addr.0.to_string())
            .unwrap_or_else(|| "unknown".to_string());
        let failure_reason = storage::tonic_rpc_auth_failure_reason(&e);
        if rpc_auth_failure_verified_signature(&e, failure_reason) {
            mark_rpc_signature_verified(&req, &audience);
        }
        let operation = match rpc_method {
            "ReadAll" => INTERNODE_OPERATION_GRPC_READ_ALL,
            "ReadMultiple" => INTERNODE_OPERATION_GRPC_READ_MULTIPLE,
            "WriteAll" => INTERNODE_OPERATION_GRPC_WRITE_ALL,
            "CompareAndUpdateFile" => INTERNODE_OPERATION_GRPC_COMPARE_AND_UPDATE_FILE,
            _ => INTERNODE_OPERATION_GRPC_OTHER,
        };
        global_internode_metrics().record_rpc_auth_failure_for_operation_and_backend(
            operation,
            INTERNODE_TRANSPORT_BACKEND_GRPC,
            failure_reason,
        );
        let rejection = rpc_auth_failure_status(&e);
        if rejection.code() == tonic::Code::ResourceExhausted {
            // Rate-limit overload logs (max 1 per 10s process-wide) so operators can
            // diagnose replay-cache admission pressure without flooding peer journals.
            static LAST_REPLAY_EXHAUSTED_LOG_SECS: AtomicU64 = AtomicU64::new(0);
            let now_secs = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs());
            let prev = LAST_REPLAY_EXHAUSTED_LOG_SECS.load(Ordering::Relaxed);
            if now_secs.saturating_sub(prev) >= 10
                && LAST_REPLAY_EXHAUSTED_LOG_SECS
                    .compare_exchange(prev, now_secs, Ordering::Relaxed, Ordering::Relaxed)
                    .is_ok()
            {
                warn!(
                    event = EVENT_RPC_SIGNATURE_VERIFICATION_FAILED,
                    component = LOG_COMPONENT_SERVER,
                    subsystem = LOG_SUBSYSTEM_HTTP,
                    result = "replay_admission_exhausted",
                    failure_reason,
                    rpc_path,
                    rpc_service,
                    rpc_method,
                    "Internode RPC rejected by replay-cache admission control"
                );
            }
            return rejection;
        }
        if failure_reason == "stale_boot_epoch" {
            // The signature is valid, but the peer restarted before this request. Reject it
            // before execution and let the client retry after its authenticated epoch refresh.
            warn!(
                event = EVENT_RPC_SIGNATURE_VERIFICATION_FAILED,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_HTTP,
                result = "retryable_rejection",
                failure_reason,
                rpc_path,
                rpc_service,
                rpc_method,
                expected_audience = %audience,
                peer_addr = %peer_addr,
                replay_scope_bootstrap_allowed = allow_replay_scope_bootstrap,
                error = %e,
                "RPC boot epoch changed; request rejected for retry"
            );
            rejection
        } else {
            error!(
                event = EVENT_RPC_SIGNATURE_VERIFICATION_FAILED,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_HTTP,
                result = "rejected",
                failure_reason,
                rpc_path,
                rpc_service,
                rpc_method,
                expected_audience = %audience,
                peer_addr = %peer_addr,
                replay_scope_bootstrap_allowed = allow_replay_scope_bootstrap,
                error = %e,
                "RPC signature verification failed"
            );
            rejection
        }
    })?;
    mark_rpc_signature_verified(&req, &audience);
    if target.uri.path() == rustfs_protos::RENAME_STREAM_PATH {
        if storage::rpc_background_admission(req.metadata().as_ref()).unwrap_or(true)
            || !req.metadata().contains_key("x-rustfs-rpc-signature-v3")
        {
            return Err(Status::permission_denied("foreground replay-scoped rename stream required"));
        }
        req.extensions_mut()
            .insert(storage::tonic_service::RenameStreamPeer { audience, peer_ip });
        return Ok(req);
    }

    if rpc_method == "ReadVersionStream" && storage::rpc_background_admission(req.metadata().as_ref()).unwrap_or(true) {
        return Err(Status::permission_denied("foreground read stream required"));
    }
    if storage::rpc_background_admission(req.metadata().as_ref())
        .map_err(|_| Status::unauthenticated("Invalid background admission request"))?
        && req.extensions().get::<RpcBackgroundAdmissionReady>().is_none()
    {
        return Err(Status::resource_exhausted("background resource admission is not enabled"));
    }

    Ok(req)
}

/// Determines the listen backlog size.
///
/// It tries to read the system's maximum connection queue length (`somaxconn`).
/// If reading fails, it falls back to a default value (e.g., 1024).
/// This makes the backlog size adaptive to the system configuration.
#[cfg(target_os = "linux")]
fn get_listen_backlog() -> i32 {
    const DEFAULT_BACKLOG: i32 = 1024;

    // For Linux, read from /proc/sys/net/core/somaxconn
    match std::fs::read_to_string("/proc/sys/net/core/somaxconn") {
        Ok(s) => s.trim().parse().unwrap_or(DEFAULT_BACKLOG),
        Err(_) => DEFAULT_BACKLOG,
    }
}

// For macOS and BSD variants use the syscall way of getting the connection queue length.
// NetBSD has no somaxconn-like kernel state.
#[cfg(any(target_os = "macos", target_os = "freebsd", target_os = "openbsd"))]
// SAFETY: The only unsafe operation in this function is `libc::sysctl`, called
// with kernel MIB arrays selected by target OS, a valid output buffer, and no
// input buffer.
#[allow(unsafe_code)]
fn get_listen_backlog() -> i32 {
    const DEFAULT_BACKLOG: i32 = 1024;

    #[cfg(target_os = "openbsd")]
    let mut name = [libc::CTL_KERN, libc::KERN_SOMAXCONN];
    #[cfg(any(target_os = "macos", target_os = "freebsd"))]
    let mut name = [libc::CTL_KERN, libc::KERN_IPC, libc::KIPC_SOMAXCONN];
    let mut buf = [0; 1];
    let mut buf_len = size_of_val(&buf);

    // SAFETY: `name` points to the target OS MIB, `buf` is a valid writable
    // output buffer, `buf_len` points to its size, and no input buffer is used.
    if unsafe {
        libc::sysctl(
            name.as_mut_ptr(),
            name.len() as u32,
            buf.as_mut_ptr() as *mut libc::c_void,
            &mut buf_len,
            std::ptr::null_mut(),
            0,
        )
    } != 0
    {
        return DEFAULT_BACKLOG;
    }

    buf[0]
}

// Fallback for Windows, NetBSD and other operating systems.
#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "freebsd", target_os = "openbsd")))]
fn get_listen_backlog() -> i32 {
    const DEFAULT_BACKLOG: i32 = 1024;
    DEFAULT_BACKLOG
}

fn configure_listener_socket(socket: &socket2::Socket, recv_buffer_bytes: usize, exclusive: bool) -> Result<()> {
    // On Windows SO_REUSEADDR can allow a second listener on a live endpoint.
    if (!cfg!(windows) || !exclusive)
        && let Err(e) = socket.set_reuse_address(true)
    {
        debug!(
            event = EVENT_SOCKET_OPTION_UNAVAILABLE,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_STARTUP,
            option = "SO_REUSEADDR",
            error = %e,
            "Socket option is unavailable"
        );
    }

    // Set the socket to non-blocking before passing it to Tokio.
    socket.set_nonblocking(true)?;

    // 1. Disable Nagle algorithm: Critical for 4KB Payload, achieving ultra-low latency
    if let Err(e) = socket.set_tcp_nodelay(true) {
        debug!(
            event = EVENT_SOCKET_OPTION_UNAVAILABLE,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_STARTUP,
            option = "TCP_NODELAY",
            error = %e,
            "Socket option is unavailable"
        );
    }

    // 2. A shared port could distribute requests across roles or unrelated processes.
    #[cfg(all(unix, not(target_os = "solaris"), not(target_os = "illumos")))]
    if !exclusive && let Err(e) = socket.set_reuse_port(true) {
        debug!(
            event = EVENT_SOCKET_OPTION_UNAVAILABLE,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_STARTUP,
            option = "SO_REUSEPORT",
            error = %e,
            "Socket option is unavailable"
        );
    }

    // 3. Set system-level TCP KeepAlive to protect long connections.
    // On Apple/XNU platforms, setting TCP_KEEPALIVE on a listening socket triggers a kernel
    // bug in macOS < 14 (XNU < xnu-10002) where TCPT_KEEP is armed unconditionally without
    // checking TCPS_HAVEESTABLISHED and drops the listening socket to CLOSED after 60s.
    // XNU also does not inherit t_keepidle (TCP_KEEPALIVE) onto accepted sockets, so Apple
    // targets apply keepalive in configure_accepted_socket after accept().
    #[cfg(not(target_vendor = "apple"))]
    {
        let keepalive = get_default_tcp_keepalive();
        if let Err(e) = socket.set_tcp_keepalive(&keepalive) {
            debug!(
                event = EVENT_SOCKET_OPTION_UNAVAILABLE,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_STARTUP,
                option = "TCP_KEEPALIVE",
                error = %e,
                "Socket option is unavailable"
            );
        }
    }

    // 4. Socket buffers. The receive buffer is left to kernel autotuning
    // unless RUSTFS_HTTP_SOCKET_RECV_BUFFER_BYTES is set: a fixed SO_RCVBUF
    // is inherited by every accepted socket and disables autotuning.
    // A reused autotuned connection can retain a buffer enlarged by a
    // previous request, so queued multipart bodies still consume kernel
    // memory. Neither policy makes socket capacity an allocation or
    // guarantees a fixed per-waiter memory footprint. Keep the existing
    // send-buffer tuning independent of receive autotuning.
    // Some constrained local environments reject these socket options with
    // EPERM/ENOPROTOOPT-style failures; log and continue in that case.
    if recv_buffer_bytes > 0
        && let Err(e) = socket.set_recv_buffer_size(recv_buffer_bytes)
    {
        debug!(
            event = EVENT_SOCKET_OPTION_UNAVAILABLE,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_STARTUP,
            option = "SO_RCVBUF",
            error = %e,
            "Socket option is unavailable"
        );
    }
    let send_buffer_bytes = rustfs_utils::get_env_usize("RUSTFS_HTTP_SOCKET_SEND_BUFFER_BYTES", 4 * rustfs_config::MI_B);
    if send_buffer_bytes > 0
        && let Err(e) = socket.set_send_buffer_size(send_buffer_bytes)
    {
        debug!(
            event = EVENT_SOCKET_OPTION_UNAVAILABLE,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_STARTUP,
            option = "SO_SNDBUF",
            error = %e,
            "Socket option is unavailable"
        );
    }

    Ok(())
}

fn configure_accepted_socket(socket: &TcpStream) {
    #[allow(unused)]
    let socket_ref = SockRef::from(socket);

    // ── POST-ACCEPT SOCKET SYSCALLS ──
    // The listening socket already sets TCP_NODELAY and SO_SNDBUF (SO_RCVBUF
    // stays kernel-autotuned unless RUSTFS_HTTP_SOCKET_RECV_BUFFER_BYTES is
    // set, see configure_listener_socket), and sets TCP_KEEPALIVE on non-Apple
    // platforms where accepted sockets inherit it.
    //
    // Apple/XNU targets apply TCP_KEEPALIVE here instead: pre-macOS-14 XNU
    // drops listening sockets to CLOSED when TCP_KEEPALIVE is set before
    // ESTABLISHED, and XNU never inherits t_keepidle onto accepted sockets.
    //
    // Linux also sets TCP_QUICKACK per connection because it is not inherited.
    #[cfg(target_vendor = "apple")]
    {
        let keepalive = get_default_tcp_keepalive();
        if let Err(err) = socket_ref.set_tcp_keepalive(&keepalive) {
            debug!(
                event = EVENT_SOCKET_OPTION_UNAVAILABLE,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_TRANSPORT,
                option = "TCP_KEEPALIVE",
                error = %err,
                "Socket option is unavailable"
            );
        }
    }

    // Enable TCP QuickAck to reduce latency for small requests (Linux only)
    #[cfg(target_os = "linux")]
    if let Err(err) = socket_ref.set_tcp_quickack(true) {
        debug!(?err, "Failed to set TCP_QUICKACK");
    }

    // Debug-only: verify listening socket options were inherited
    #[cfg(debug_assertions)]
    {
        debug!(
            nodelay = socket_ref.tcp_nodelay().unwrap_or(false),
            "TCP_NODELAY inherited from listening socket"
        );
    }
}

fn get_default_tcp_keepalive() -> TcpKeepalive {
    #[cfg(target_os = "openbsd")]
    {
        TcpKeepalive::new().with_time(Duration::from_secs(60))
    }

    #[cfg(not(target_os = "openbsd"))]
    {
        TcpKeepalive::new()
            .with_time(Duration::from_secs(60))
            .with_interval(Duration::from_secs(5))
            .with_retries(3)
    }
}

/// Test double for the legacy s3s auth trait. Production request auth does not use it.
/// It lives in this file because that file already references s3s; `auth` does not.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct IAMAuth {
    access_key: String,
    secret_key: s3s::auth::SecretKey,
    server_ctx: Option<Arc<crate::runtime_sources::ServerContextSlot>>,
}

#[cfg(test)]
impl IAMAuth {
    pub(crate) fn new(ak: impl Into<String>, sk: impl Into<String>) -> Self {
        Self {
            access_key: ak.into(),
            secret_key: s3s::auth::SecretKey::from(sk.into()),
            server_ctx: None,
        }
    }

    pub(crate) fn with_server_context(
        ak: impl Into<String>,
        sk: impl Into<String>,
        server_ctx: Arc<crate::runtime_sources::ServerContextSlot>,
    ) -> Self {
        let mut auth = Self::new(ak, sk);
        auth.server_ctx = Some(server_ctx);
        auth
    }

    /// Inherent lookup so `auth` tests can call it without naming the legacy trait.
    pub(crate) async fn get_secret_key(&self, access_key: &str) -> s3s::S3Result<s3s::auth::SecretKey> {
        use rustfs_keystone::KEYSTONE_CREDENTIALS;

        if let Ok(Some(creds)) = KEYSTONE_CREDENTIALS.try_with(|c| c.clone()) {
            debug!(
                event = crate::auth::EVENT_KEYSTONE_CREDENTIALS_DETECTED,
                component = crate::auth::LOG_COMPONENT_AUTH,
                subsystem = crate::auth::LOG_SUBSYSTEM_KEYSTONE,
                principal = %rustfs_utils::MaskedAccessKey(&creds.parent_user),
                result = "token_auth",
                "Keystone task-local credentials detected"
            );
            return Ok(s3s::auth::SecretKey::from(String::new()));
        }

        if access_key.is_empty() {
            return Err(s3s::s3_error!(UnauthorizedAccess, "Your account is not signed up"));
        }

        if access_key.starts_with("keystone:") {
            return Err(s3s::s3_error!(InvalidAccessKeyId, "Keystone authentication requires X-Auth-Token header"));
        }

        if access_key == self.access_key {
            return Ok(self.secret_key.clone());
        }

        let iam_store = match &self.server_ctx {
            Some(server_ctx) => server_ctx
                .installed_app_context()
                .filter(|context| context.iam().is_ready())
                .map(|context| context.iam().handle())
                .ok_or(()),
            None => crate::runtime_sources::current_ready_iam_handle().map_err(|_| ()),
        };
        if let Ok(iam_store) = iam_store {
            match iam_store.check_key(access_key).await {
                Ok((Some(id), _valid)) => {
                    return Ok(s3s::auth::SecretKey::from(id.credentials.secret_key));
                }
                Ok((None, _)) => {
                    warn!(
                        event = crate::auth::EVENT_SECRET_KEY_LOOKUP_FAILED,
                        component = crate::auth::LOG_COMPONENT_AUTH,
                        subsystem = crate::auth::LOG_SUBSYSTEM_CREDENTIALS,
                        reason = "no_such_user",
                        "Secret key lookup rejected"
                    );
                }
                Err(e) => {
                    warn!(
                        event = crate::auth::EVENT_SECRET_KEY_LOOKUP_FAILED,
                        component = crate::auth::LOG_COMPONENT_AUTH,
                        subsystem = crate::auth::LOG_SUBSYSTEM_CREDENTIALS,
                        error = ?e,
                        reason = "check_key_error",
                        "Secret key lookup errored"
                    );
                    return Err(iam_lookup_error_to_s3_error(&e));
                }
            }
        } else {
            warn!(
                event = crate::auth::EVENT_SECRET_KEY_LOOKUP_FAILED,
                component = crate::auth::LOG_COMPONENT_AUTH,
                subsystem = crate::auth::LOG_SUBSYSTEM_CREDENTIALS,
                reason = "iam_not_initialized",
                "Secret key lookup skipped"
            );
        }

        Err(s3s::s3_error!(
            InvalidAccessKeyId,
            "The Access Key Id you provided does not exist in our records."
        ))
    }
}

#[cfg(test)]
#[async_trait::async_trait]
impl s3s::auth::S3Auth for IAMAuth {
    async fn get_secret_key(&self, access_key: &str) -> s3s::S3Result<s3s::auth::SecretKey> {
        IAMAuth::get_secret_key(self, access_key).await
    }
}

#[cfg(test)]
pub(crate) fn iam_lookup_error_to_s3_error(_err: &rustfs_iam::error::Error) -> s3s::S3Error {
    s3s::s3_error!(InternalError, "IAM user lookup failed")
}

#[cfg(test)]
pub(crate) fn legacy_s3_code_name(error: &s3s::S3Error) -> &'static str {
    match error.code() {
        s3s::S3ErrorCode::InvalidAccessKeyId => "InvalidAccessKeyId",
        s3s::S3ErrorCode::UnauthorizedAccess => "UnauthorizedAccess",
        s3s::S3ErrorCode::InternalError => "InternalError",
        _ => "other",
    }
}

#[cfg(test)]
mod tests {
    #[path = "production_batch_lock_rpc_tests.rs"]
    mod production_batch_lock_rpc_tests;

    use super::*;
    use crate::server::compress::RequestPathCategory;
    use s3s::service::S3ServiceBuilder;

    use crate::storage_api::server::http::ScannerScopedDirtyUsageAckEntry;
    use bytes::Bytes;
    use http::Request as HttpRequest;
    use http::header::CONTENT_LENGTH;
    use http::{HeaderMap, StatusCode};
    use http_body::Frame;
    use http_body_util::{BodyExt, Empty, Full};
    use metrics::with_local_recorder;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use opentelemetry::{propagation::Extractor, trace::TraceContextExt};
    use std::collections::HashMap;
    use std::convert::Infallible;
    use std::future::{Future, Ready};
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};
    use storage::tonic_service::{heal_topology_fingerprint, make_heal_control_server_for_source};
    use storage::{Endpoint, EndpointServerPools, Endpoints, PoolEndpoints};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::{Notify, mpsc};
    use tower::{Layer, Service, ServiceBuilder};
    use tracing::Level;

    #[tokio::test]
    async fn native_console_edge_service_injects_bound_server_context_slot() {
        use tower::ServiceExt;
        let slot = ServerContextSlot::new();
        let mut cfg = config::Config::new("127.0.0.1:9001", Vec::new());
        cfg.console_enable = true;
        let mut service = NativeConsoleEdgeService::for_config(&cfg, slot.clone())
            .expect("console endpoints")
            .expect("console service enabled");
        service.router = axum::Router::new().route(
            "/",
            axum::routing::get(move |axum::Extension(bound): axum::Extension<Arc<ServerContextSlot>>| async move {
                assert!(Arc::ptr_eq(&slot, &bound));
                StatusCode::OK
            }),
        );
        let response = service
            .oneshot(HttpRequest::new(Empty::<Bytes>::new()))
            .await
            .expect("console response");
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[test]
    #[serial_test::serial]
    fn production_management_probes_follow_listener_context() {
        use crate::app::gating_test_env::{app_context_from_current_environment, shared_gating_ambient};
        use crate::app::object_traffic_health::ObjectTrafficHealth;
        use crate::server::{HEALTH_COMPAT_LIVE_PATH, HEALTH_PREFIX, HEALTH_READY_PATH, console_prefix};
        use serde_json::json;
        crate::app::gating_test_env::run_large_stack_test("management-probes", || async {
            temp_env::async_with_vars(
                [
                    (rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("true")),
                    (rustfs_config::ENV_HEALTH_MINIMAL_RESPONSE_ENABLE, Some("false")),
                ],
                async {
                    let ambient = shared_gating_ambient().await;
                    let slot = ServerContextSlot::new();
                    let data_reservation = TcpListener::bind("127.0.0.1:0").await.expect("reserve data port");
                    let management_reservation = TcpListener::bind("127.0.0.1:0").await.expect("reserve management port");
                    let data = data_reservation.local_addr().expect("data address");
                    let address = management_reservation.local_addr().expect("management address");
                    let mut cfg = config::Config::new(data.to_string(), Vec::new());
                    cfg.console_enable = false;
                    cfg.admin_legacy_on_s3 = Some(false);
                    cfg.console_address = address.to_string();
                    drop((data_reservation, management_reservation));
                    let servers = crate::startup_server::init_startup_http_servers(
                        &cfg,
                        Arc::new(GlobalReadiness::new()),
                        Arc::clone(&slot),
                    )
                    .await
                    .expect("start both listeners with the UI disabled");
                    let mut shutdown = servers.console_shutdown_tx.expect("management listener");
                    let data_shutdown = servers.s3_shutdown_tx.expect("data listener");
                    let client = reqwest::Client::builder()
                        .no_proxy()
                        .redirect(reqwest::redirect::Policy::none())
                        .timeout(Duration::from_secs(5))
                        .build()
                        .expect("probe client");
                    let probe = async |path: &str, status| {
                        let url = format!("http://{address}{path}");
                        let response = client.get(&url).send().await.expect("GET probe");
                        assert_eq!(response.status(), status, "GET {path}");
                        assert_eq!(response.headers()[http::header::CONTENT_TYPE], "application/json");
                        assert_eq!(response.headers()[http::header::CACHE_CONTROL], "no-store");
                        let head = client.head(&url).send().await.expect("HEAD probe");
                        assert_eq!(head.status(), status, "HEAD {path}");
                        assert!(head.bytes().await.expect("HEAD bytes").is_empty());
                        serde_json::from_slice::<serde_json::Value>(&response.bytes().await.expect("probe body"))
                            .expect("probe JSON")
                    };

                    for path in ["/", "/bucket/key", "/rustfs/rpc/put_file_stream", "/v1/AUTH_demo/container"] {
                        let rejected = client
                            .get(format!("http://{address}{path}"))
                            .send()
                            .await
                            .expect("wrong listener");
                        assert_eq!(rejected.status(), StatusCode::NOT_FOUND, "{path}");
                    }
                    assert_eq!(probe(HEALTH_PREFIX, StatusCode::OK).await, json!({"status":"ok"}));
                    assert_eq!(probe(HEALTH_READY_PATH, StatusCode::SERVICE_UNAVAILABLE).await, json!({"ready":false}));
                    assert!(
                        slot.install(Arc::new(app_context_from_current_environment(&ambient).with_empty_action_credentials()))
                    );
                    assert_eq!(probe(HEALTH_READY_PATH, StatusCode::SERVICE_UNAVAILABLE).await, json!({"ready":false}));

                    let traffic = Arc::new(ObjectTrafficHealth::enabled_for_test(Duration::ZERO));
                    let _stalled = traffic.track_write_storage().expect("track write");
                    let context =
                        app_context_from_current_environment(&ambient).with_test_object_traffic_health(Arc::clone(&traffic));
                    assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                        access_key: "management-test-root".to_owned(),
                        secret_key: "management-test-secret".to_owned(),
                        ..Default::default()
                    }));
                    slot.swap_app_context(Arc::new(context))
                        .expect("install authenticated context");
                    assert_eq!(probe(HEALTH_READY_PATH, StatusCode::OK).await, json!({"ready":true}));
                    let storage = client
                        .get(format!("http://{data}{HEALTH_READY_PATH}"))
                        .send()
                        .await
                        .expect("data readiness");
                    assert_eq!(storage.status(), StatusCode::SERVICE_UNAVAILABLE);
                    let storage: serde_json::Value =
                        serde_json::from_slice(&storage.bytes().await.expect("data probe body")).expect("data readiness JSON");
                    assert_eq!(storage["ready"], false);
                    assert!(
                        storage["degradedReasons"]
                            .as_array()
                            .expect("data degradation reasons")
                            .contains(&json!("object_write_stalled"))
                    );
                    let prefix = console_prefix();
                    for path in [HEALTH_PREFIX, HEALTH_COMPAT_LIVE_PATH] {
                        let live = probe(&format!("{prefix}{path}"), StatusCode::OK).await;
                        assert_eq!(live["status"], "ok");
                        assert!(live.get("ready").is_none());
                        assert!(live.get("degradedReasons").is_none());
                    }
                    let legacy_ready = format!("{prefix}{HEALTH_READY_PATH}");
                    let stalled = probe(&legacy_ready, StatusCode::SERVICE_UNAVAILABLE).await;
                    assert_eq!(stalled["ready"], false);
                    assert_eq!(stalled["degradedReasons"], json!(["object_write_stalled"]));
                    slot.swap_app_context(Arc::new(app_context_from_current_environment(&ambient)))
                        .expect("swap listener context");
                    let healthy = probe(&legacy_ready, StatusCode::OK).await;
                    assert_eq!(healthy["ready"], true);
                    assert_eq!(healthy["degradedReasons"], json!([]));
                    shutdown.signal();
                    tokio::time::timeout(Duration::from_secs(5), shutdown.wait_checked())
                        .await
                        .expect("management listener shutdown deadline")
                        .expect("management listener shutdown");
                    data_shutdown.shutdown().await;
                },
            )
            .await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn production_http_server_serves_ordinary_s3_and_vector_routes() {
        crate::app::gating_test_env::run_large_stack_test("production-http-s3-and-vector-routes", || async {
            use aws_sdk_s3::error::ProvideErrorMetadata as _;
            use aws_sdk_s3::primitives::ByteStream;
            use aws_sdk_s3vectors::operation::RequestId as _;
            use aws_sdk_s3vectors::types::{DataType, DistanceMetric, PutInputVector, VectorData};
            use aws_smithy_types::Document;
            use std::collections::HashMap;

            const ROOT_AK: &str = "prodhttpvectorroot";
            const ROOT_SK: &str = "prod-http-vector-root-secret";

            let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
            let store = crate::app::gating_test_env::shared_gating_ecstore().await;
            let context = Arc::new(crate::runtime_sources::AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
            let region = context
                .region()
                .get()
                .map(|r| r.to_string())
                .unwrap_or_else(|| rustfs_config::RUSTFS_REGION.to_owned());
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: ROOT_AK.to_owned(),
                secret_key: ROOT_SK.to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            let slot = ServerContextSlot::new();
            assert!(slot.install(Arc::clone(&context)));

            let mut cfg = config::Config::new("127.0.0.1:0", Vec::new());
            cfg.console_enable = false;
            cfg.access_key = ROOT_AK.to_owned();
            cfg.secret_key = ROOT_SK.to_owned();
            cfg.region = Some(region.clone());

            let readiness = Arc::new(GlobalReadiness::new());
            readiness.mark_stage(rustfs_common::SystemStage::FullReady);
            let (mut shutdown, address) = start_http_server(&cfg, readiness, slot)
                .await
                .expect("start reconciled production HTTP listener");
            let endpoint = format!("http://{address}");

            let no_proxy_client = || {
                aws_smithy_http_client::Builder::new().build_with_connector_fn(|settings, components| {
                    let mut builder = aws_smithy_http_client::Connector::builder()
                        .proxy_config(aws_smithy_http_client::proxy::ProxyConfig::disabled());
                    builder.set_connector_settings(settings.cloned());
                    builder.set_sleep_impl(components.and_then(|runtime| runtime.sleep_impl()));
                    builder.build_http()
                })
            };

            let s3_cfg = aws_sdk_s3::Config::builder()
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                .region(aws_sdk_s3::config::Region::new(region.clone()))
                .endpoint_url(&endpoint)
                .force_path_style(true)
                .credentials_provider(aws_sdk_s3::config::Credentials::new(ROOT_AK, ROOT_SK, None, None, "prod-http-s3"))
                .http_client(no_proxy_client())
                .retry_config(aws_smithy_types::retry::RetryConfig::disabled())
                .build();
            let s3 = aws_sdk_s3::Client::from_conf(s3_cfg);

            let vector_cfg = aws_sdk_s3vectors::Config::builder()
                .behavior_version(aws_sdk_s3vectors::config::BehaviorVersion::latest())
                .region(aws_sdk_s3vectors::config::Region::new(region.clone()))
                .endpoint_url(&endpoint)
                .credentials_provider(aws_sdk_s3vectors::config::Credentials::new(
                    ROOT_AK,
                    ROOT_SK,
                    None,
                    None,
                    "prod-http-s3vectors",
                ))
                .http_client(no_proxy_client())
                .retry_config(aws_smithy_types::retry::RetryConfig::disabled())
                .build();
            let vectors = aws_sdk_s3vectors::Client::from_conf(vector_cfg);

            let bucket = format!("prod-http-s3-{}", uuid::Uuid::new_v4());
            let vector_bucket = format!("prod-http-vec-{}", uuid::Uuid::new_v4().simple());
            let empty_vector_bucket = format!("prod-http-empty-{}", uuid::Uuid::new_v4().simple());

            // (a) Ordinary S3 routes succeed on the reconciled GatewayStack + outer HTTP stack,
            // including keys shaped like Vector action names and `/tags/...` paths.
            s3.create_bucket()
                .bucket(&bucket)
                .send()
                .await
                .expect("CreateBucket over production HTTP stack");
            let keys = [
                ("ordinary.txt", b"integrated-s3-payload".as_slice()),
                ("CreateVectorBucket", b"s3-action-named-key".as_slice()),
                ("tags/arn:aws:s3vectors:us-east-1::bucket/probe", b"s3-tags-key".as_slice()),
            ];
            for (key, payload) in keys {
                let put = s3
                    .put_object()
                    .bucket(&bucket)
                    .key(key)
                    .body(ByteStream::from(payload.to_vec()))
                    .send()
                    .await
                    .expect("PutObject over production HTTP stack");
                assert!(put.e_tag().is_some(), "PutObject must return ETag for {key}");
                let got = s3
                    .get_object()
                    .bucket(&bucket)
                    .key(key)
                    .send()
                    .await
                    .expect("GetObject over production HTTP stack");
                let body = got.body.collect().await.expect("collect GetObject body").into_bytes();
                assert_eq!(body.as_ref(), payload, "GetObject payload mismatch for {key}");
            }

            // (b) External `s3vectors` routes succeed end-to-end over the production HTTP stack.
            let expected_bucket_arn = format!("arn:aws:s3vectors:{region}::bucket/{vector_bucket}");
            let created_vec = vectors
                .create_vector_bucket()
                .vector_bucket_name(&vector_bucket)
                .send()
                .await
                .expect("CreateVectorBucket over production HTTP stack");
            assert_eq!(created_vec.vector_bucket_arn(), Some(expected_bucket_arn.as_str()));
            assert!(
                created_vec.request_id().is_some_and(|id| !id.is_empty()),
                "ExternalRequestContextLayer must stamp x-amz-request-id on Vector responses"
            );

            let listed_vec = vectors
                .list_vector_buckets()
                .prefix(&vector_bucket)
                .send()
                .await
                .expect("ListVectorBuckets over production HTTP stack");
            assert_eq!(listed_vec.vector_buckets().len(), 1);
            assert_eq!(listed_vec.vector_buckets()[0].vector_bucket_name(), vector_bucket);

            let full_vec_list = vectors
                .list_vector_buckets()
                .send()
                .await
                .expect("unfiltered ListVectorBuckets over production HTTP stack");
            assert!(
                !full_vec_list
                    .vector_buckets()
                    .iter()
                    .any(|item| item.vector_bucket_name() == bucket),
                "ordinary S3 bucket must not appear in ListVectorBuckets"
            );

            vectors
                .tag_resource()
                .resource_arn(&expected_bucket_arn)
                .tags("env", "prod-http")
                .tags("team", "storage")
                .send()
                .await
                .expect("TagResource on /tags/{resourceArn}");
            let tags_before = vectors
                .list_tags_for_resource()
                .resource_arn(&expected_bucket_arn)
                .send()
                .await
                .expect("ListTagsForResource before UntagResource");
            assert_eq!(
                tags_before.tags(),
                &HashMap::from([
                    ("env".to_owned(), "prod-http".to_owned()),
                    ("team".to_owned(), "storage".to_owned()),
                ])
            );
            vectors
                .untag_resource()
                .resource_arn(&expected_bucket_arn)
                .tag_keys("team")
                .send()
                .await
                .expect("UntagResource on /tags/{resourceArn}");
            let tags_after = vectors
                .list_tags_for_resource()
                .resource_arn(&expected_bucket_arn)
                .send()
                .await
                .expect("ListTagsForResource after UntagResource");
            assert_eq!(tags_after.tags(), &HashMap::from([("env".to_owned(), "prod-http".to_owned())]));

            let created_index = vectors
                .create_index()
                .vector_bucket_name(&vector_bucket)
                .index_name("embeddings")
                .data_type(DataType::Float32)
                .dimension(3)
                .distance_metric(DistanceMetric::Cosine)
                .send()
                .await
                .expect("CreateIndex over production HTTP stack");
            let index_arn = created_index
                .index_arn()
                .expect("CreateIndex must return indexArn")
                .to_owned();
            assert_eq!(index_arn, format!("{expected_bucket_arn}/index/embeddings"));

            let topic_meta =
                |value: &str| Document::Object(HashMap::from([("topic".to_owned(), Document::String(value.to_owned()))]));
            vectors
                .put_vectors()
                .index_arn(&index_arn)
                .vectors(
                    PutInputVector::builder()
                        .key("vec-alpha")
                        .data(VectorData::Float32(vec![1.0, 0.0, 0.0]))
                        .metadata(topic_meta("alpha"))
                        .build()
                        .expect("build vec-alpha"),
                )
                .vectors(
                    PutInputVector::builder()
                        .key("vec-beta")
                        .data(VectorData::Float32(vec![0.0, 1.0, 0.0]))
                        .metadata(topic_meta("beta"))
                        .build()
                        .expect("build vec-beta"),
                )
                .send()
                .await
                .expect("PutVectors over production HTTP stack");

            let fetched = vectors
                .get_vectors()
                .index_arn(&index_arn)
                .keys("vec-alpha")
                .return_data(true)
                .return_metadata(true)
                .send()
                .await
                .expect("GetVectors over production HTTP stack");
            assert_eq!(fetched.vectors().len(), 1);
            assert_eq!(fetched.vectors()[0].key(), "vec-alpha");
            assert_eq!(
                fetched.vectors()[0]
                    .data()
                    .and_then(|d| d.as_float32().ok())
                    .map(Vec::as_slice),
                Some([1.0_f32, 0.0, 0.0].as_slice())
            );
            assert_eq!(fetched.vectors()[0].metadata(), Some(&topic_meta("alpha")));

            let queried = vectors
                .query_vectors()
                .index_arn(&index_arn)
                .top_k(2)
                .query_vector(VectorData::Float32(vec![1.0, 0.0, 0.0]))
                .return_distance(true)
                .return_metadata(true)
                .send()
                .await
                .expect("QueryVectors over production HTTP stack");
            assert_eq!(queried.vectors().len(), 2);
            assert_eq!(queried.vectors()[0].key(), "vec-alpha");
            assert!(queried.vectors()[0].distance().expect("distance") < 1.0e-5);
            assert_eq!(queried.vectors()[0].metadata(), Some(&topic_meta("alpha")));
            assert_eq!(queried.vectors()[1].key(), "vec-beta");

            // Empty Vector bucket lifecycle works immediately without background maintenance.
            vectors
                .create_vector_bucket()
                .vector_bucket_name(&empty_vector_bucket)
                .send()
                .await
                .expect("CreateVectorBucket for empty lifecycle");
            vectors
                .delete_vector_bucket()
                .vector_bucket_name(&empty_vector_bucket)
                .send()
                .await
                .expect("DeleteVectorBucket on empty Vector bucket");
            let deleted_lookup = vectors
                .get_vector_bucket()
                .vector_bucket_name(&empty_vector_bucket)
                .send()
                .await
                .expect_err("deleted empty Vector bucket must return 404 NotFoundException");
            assert_eq!(deleted_lookup.raw_response().map(|r| r.status().as_u16()), Some(404));
            assert_eq!(deleted_lookup.code(), Some("NotFoundException"));

            // (c) Bidirectional S3 <-> Vector isolation and presigned `s3vectors` routing.
            let vector_handle = crate::app::bucket_usecase::DefaultBucketUsecase::with_context(Some(Arc::clone(&context)))
                .resolve_bucket_handle(
                    crate::app::storage_api::managed::BucketKind::Vector,
                    &crate::app::storage_api::managed::AccountNamespaceId::try_new(String::new()).expect("account namespace"),
                    &region,
                    &crate::app::storage_api::managed::BucketPublicName::try_new(vector_bucket.clone()).expect("public name"),
                )
                .await
                .expect("resolve persisted Vector bucket handle");
            let internal_storage_bucket = vector_handle.storage_bucket_id().as_str();

            let s3_buckets = s3.list_buckets().send().await.expect("S3 ListBuckets");
            assert!(s3_buckets.buckets().iter().any(|b| b.name() == Some(bucket.as_str())));
            assert!(
                !s3_buckets
                    .buckets()
                    .iter()
                    .any(|b| b.name() == Some(vector_bucket.as_str()) || b.name() == Some(internal_storage_bucket)),
                "Vector public and internal storage buckets must be hidden from ordinary S3 ListBuckets"
            );

            let vec_public_head = s3
                .head_bucket()
                .bucket(&vector_bucket)
                .send()
                .await
                .expect_err("ordinary S3 HeadBucket on Vector public name must fail");
            assert_eq!(vec_public_head.raw_response().map(|r| r.status().as_u16()), Some(404));

            let vec_internal_list = s3
                .list_objects_v2()
                .bucket(internal_storage_bucket)
                .send()
                .await
                .expect_err("ordinary S3 ListObjectsV2 on Vector storage bucket must fail");
            assert_eq!(vec_internal_list.raw_response().map(|r| r.status().as_u16()), Some(403));
            assert_eq!(vec_internal_list.code(), Some("AccessDenied"));

            let vec_internal_put = s3
                .put_object()
                .bucket(internal_storage_bucket)
                .key("probe.bin")
                .body(ByteStream::from_static(b"forbidden"))
                .send()
                .await
                .expect_err("ordinary S3 PutObject on Vector storage bucket must fail");
            assert_eq!(vec_internal_put.raw_response().map(|r| r.status().as_u16()), Some(403));
            assert_eq!(vec_internal_put.code(), Some("AccessDenied"));

            let raw_http = reqwest::Client::builder().no_proxy().build().expect("no-proxy client");
            let presigned_vector = raw_http
                .get(format!(
                    "{endpoint}/tags/object?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={ROOT_AK}%2F20261128%2F{region}%2Fs3vectors%2Faws4_request&X-Amz-Date=20261128T000000Z&X-Amz-Expires=60&X-Amz-SignedHeaders=host&X-Amz-Signature=00"
                ))
                .send()
                .await
                .expect("send presigned s3vectors probe");
            assert_eq!(presigned_vector.status(), StatusCode::FORBIDDEN);
            assert_eq!(
                presigned_vector
                    .headers()
                    .get(http::header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok()),
                Some("application/json")
            );
            assert_eq!(
                presigned_vector
                    .headers()
                    .get("x-amzn-errortype")
                    .and_then(|v| v.to_str().ok()),
                Some("AccessDeniedException")
            );
            assert!(
                presigned_vector
                    .headers()
                    .get("x-amz-request-id")
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|id| !id.is_empty())
            );

            // (d) Cleanup Vector index/vectors, verify post-Vector ordinary S3 health, cleanup S3, and shut down cleanly.
            vectors
                .delete_vectors()
                .index_arn(&index_arn)
                .keys("vec-alpha")
                .keys("vec-beta")
                .send()
                .await
                .expect("DeleteVectors over production HTTP stack");
            vectors
                .delete_index()
                .index_arn(&index_arn)
                .send()
                .await
                .expect("DeleteIndex over production HTTP stack");

            for (key, payload) in [
                ("ordinary.txt", b"integrated-s3-payload".as_slice()),
                ("tags/arn:aws:s3vectors:us-east-1::bucket/probe", b"s3-tags-key".as_slice()),
            ] {
                let after = s3
                    .get_object()
                    .bucket(&bucket)
                    .key(key)
                    .send()
                    .await
                    .expect("GetObject after active Vector operations");
                let after_bytes = after
                    .body
                    .collect()
                    .await
                    .expect("collect post-vector GetObject")
                    .into_bytes();
                assert_eq!(after_bytes.as_ref(), payload);
            }

            for (key, _) in keys {
                s3.delete_object()
                    .bucket(&bucket)
                    .key(key)
                    .send()
                    .await
                    .expect("cleanup test object");
            }
            s3.delete_bucket().bucket(&bucket).send().await.expect("cleanup test bucket");

            shutdown.signal();
            tokio::time::timeout(Duration::from_secs(5), shutdown.wait_checked())
                .await
                .expect("production HTTP listener shutdown deadline")
                .expect("production HTTP listener clean join");
        });
    }

    #[test]
    #[serial_test::serial]
    fn production_http_server_serves_s3tables_control_plane() {
        crate::app::gating_test_env::run_large_stack_test("production-http-s3tables-control-plane", || async {
            use aws_sdk_s3::error::ProvideErrorMetadata as _;

            const ROOT_AK: &str = "prodhttptablesroot";
            const ROOT_SK: &str = "prod-http-tables-root-secret";

            let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
            let store = crate::app::gating_test_env::shared_gating_ecstore().await;
            let context = Arc::new(crate::runtime_sources::AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
            let region = context
                .region()
                .get()
                .map(|r| r.to_string())
                .unwrap_or_else(|| rustfs_config::RUSTFS_REGION.to_owned());
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: ROOT_AK.to_owned(),
                secret_key: ROOT_SK.to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            let slot = ServerContextSlot::new();
            assert!(slot.install(Arc::clone(&context)));

            let mut cfg = config::Config::new("127.0.0.1:0", Vec::new());
            cfg.console_enable = false;
            cfg.access_key = ROOT_AK.to_owned();
            cfg.secret_key = ROOT_SK.to_owned();
            cfg.region = Some(region.clone());

            let readiness = Arc::new(GlobalReadiness::new());
            readiness.mark_stage(rustfs_common::SystemStage::FullReady);
            let (mut shutdown, address) = start_http_server(&cfg, readiness, slot)
                .await
                .expect("start reconciled production HTTP listener");
            let endpoint = format!("http://{address}");

            let no_proxy_client = || {
                aws_smithy_http_client::Builder::new().build_with_connector_fn(|settings, components| {
                    let mut builder = aws_smithy_http_client::Connector::builder()
                        .proxy_config(aws_smithy_http_client::proxy::ProxyConfig::disabled());
                    builder.set_connector_settings(settings.cloned());
                    builder.set_sleep_impl(components.and_then(|runtime| runtime.sleep_impl()));
                    builder.build_http()
                })
            };

            let s3_cfg = aws_sdk_s3::Config::builder()
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                .region(aws_sdk_s3::config::Region::new(region.clone()))
                .endpoint_url(&endpoint)
                .force_path_style(true)
                .credentials_provider(aws_sdk_s3::config::Credentials::new(
                    ROOT_AK,
                    ROOT_SK,
                    None,
                    None,
                    "prod-http-s3tables-s3",
                ))
                .http_client(no_proxy_client())
                .retry_config(aws_smithy_types::retry::RetryConfig::disabled())
                .build();
            let s3 = aws_sdk_s3::Client::from_conf(s3_cfg);

            let tables_cfg = aws_sdk_s3tables::Config::builder()
                .behavior_version(aws_sdk_s3tables::config::BehaviorVersion::latest())
                .region(aws_sdk_s3tables::config::Region::new(region.clone()))
                .endpoint_url(&endpoint)
                .credentials_provider(aws_sdk_s3tables::config::Credentials::new(
                    ROOT_AK,
                    ROOT_SK,
                    None,
                    None,
                    "prod-http-s3tables",
                ))
                .http_client(no_proxy_client())
                .retry_config(aws_smithy_types::retry::RetryConfig::disabled())
                .build();
            let tables = aws_sdk_s3tables::Client::from_conf(tables_cfg);

            let name = format!("prod-http-tables-{}", uuid::Uuid::new_v4().simple());
            let expected_arn = format!("arn:aws:s3tables:{region}:123456789012:bucket/{name}");
            let created = tables
                .create_table_bucket()
                .name(&name)
                .send()
                .await
                .expect("CreateTableBucket over production HTTP stack");
            assert_eq!(created.arn(), expected_arn.as_str());

            let got = tables
                .get_table_bucket()
                .table_bucket_arn(&expected_arn)
                .send()
                .await
                .expect("GetTableBucket reads the ARN CreateTableBucket returned");
            assert_eq!(got.arn(), expected_arn.as_str());
            assert_eq!(got.name(), name.as_str());
            assert!(got.created_at().secs() > 0, "GetTableBucket must report a creation time");

            let listed = tables
                .list_table_buckets()
                .prefix(&name)
                .send()
                .await
                .expect("ListTableBuckets over production HTTP stack");
            assert_eq!(listed.table_buckets().len(), 1);
            assert_eq!(listed.table_buckets()[0].name(), name.as_str());

            // Pagination: maxBuckets returns one page plus a continuation token.
            let second = format!("{name}-b");
            tables
                .create_table_bucket()
                .name(&second)
                .send()
                .await
                .expect("create the pagination table bucket");
            let first_page = tables
                .list_table_buckets()
                .prefix(&name)
                .max_buckets(1)
                .send()
                .await
                .expect("first ListTableBuckets page");
            assert_eq!(first_page.table_buckets().len(), 1);
            let token = first_page
                .continuation_token()
                .expect("a truncated listing must return a continuation token")
                .to_owned();
            let second_page = tables
                .list_table_buckets()
                .prefix(&name)
                .max_buckets(1)
                .continuation_token(&token)
                .send()
                .await
                .expect("second ListTableBuckets page");
            assert_eq!(second_page.table_buckets().len(), 1);
            assert_ne!(
                first_page.table_buckets()[0].name(),
                second_page.table_buckets()[0].name(),
                "the continuation token must advance to the next bucket"
            );
            tables
                .delete_table_bucket()
                .table_bucket_arn(format!("arn:aws:s3tables:{region}:123456789012:bucket/{second}"))
                .send()
                .await
                .expect("cleanup the pagination table bucket");

            // Dispatch follows the credential scope, not the path: a plain S3 bucket named
            // `buckets` keeps serving S3 and is never reported as a table bucket.
            s3.create_bucket()
                .bucket("buckets")
                .send()
                .await
                .expect("CreateBucket named buckets over the S3 stack");
            let ordinary = tables
                .list_table_buckets()
                .prefix("buckets")
                .send()
                .await
                .expect("ListTableBuckets must not claim an ordinary S3 bucket");
            assert!(ordinary.table_buckets().is_empty());
            s3.delete_bucket()
                .bucket("buckets")
                .send()
                .await
                .expect("delete ordinary buckets");

            // Invalid and reserved names are client errors, not internal failures.
            for invalid in ["-leading", "trailing-", "rustfs", "rustfs-v-1", "Upper"] {
                let error = tables
                    .create_table_bucket()
                    .name(invalid)
                    .send()
                    .await
                    .expect_err("an invalid table bucket name must be refused");
                assert_eq!(error.code(), Some("BadRequestException"), "{invalid}");
            }
            let duplicate = tables
                .create_table_bucket()
                .name(&name)
                .send()
                .await
                .expect_err("a duplicate create must conflict");
            assert_eq!(duplicate.code(), Some("ConflictException"));

            // Foreign accounts/partitions and traversal names must not resolve to a local bucket.
            for arn in [
                format!("arn:aws:s3tables:{region}:999999999999:bucket/{name}"),
                format!("arn:aws-cn:s3tables:{region}:123456789012:bucket/{name}"),
                format!("arn:aws:s3tables:{region}:123456789012:bucket/../escape"),
                format!("arn:aws:s3tables:{region}:123456789012:bucket/rustfs-v-1"),
            ] {
                let error = tables
                    .get_table_bucket()
                    .table_bucket_arn(&arn)
                    .send()
                    .await
                    .expect_err("an invalid table bucket ARN must be refused");
                assert_eq!(error.code(), Some("BadRequestException"), "{arn}");
            }
            let foreign_delete = tables
                .delete_table_bucket()
                .table_bucket_arn(format!("arn:aws:s3tables:{region}:999999999999:bucket/{name}"))
                .send()
                .await
                .expect_err("a foreign-account delete must be refused");
            assert_eq!(foreign_delete.code(), Some("BadRequestException"));

            // A non-empty delete must conflict and leave the table bucket usable: the retired
            // marker and catalog entry are restored after the physical delete is refused.
            let nonempty = format!("prod-http-tables-full-{}", uuid::Uuid::new_v4().simple());
            let nonempty_arn = format!("arn:aws:s3tables:{region}:123456789012:bucket/{nonempty}");
            tables
                .create_table_bucket()
                .name(&nonempty)
                .send()
                .await
                .expect("create non-empty table bucket");
            s3.put_object()
                .bucket(&nonempty)
                .key("object")
                .body(aws_sdk_s3::primitives::ByteStream::from_static(b"residue"))
                .send()
                .await
                .expect("put an object into the table bucket");
            let full = tables
                .delete_table_bucket()
                .table_bucket_arn(&nonempty_arn)
                .send()
                .await
                .expect_err("a non-empty delete must conflict");
            assert_eq!(full.code(), Some("ConflictException"), "{}", full.message().unwrap_or_default());
            let restored = tables
                .get_table_bucket()
                .table_bucket_arn(&nonempty_arn)
                .send()
                .await
                .expect("a failed delete must restore the table bucket");
            assert_eq!(restored.name(), nonempty.as_str());

            // A delete marker is invisible to the object precheck but still blocks the physical
            // delete; the rollback must keep the table bucket usable.
            let versioned = format!("prod-http-tables-versioned-{}", uuid::Uuid::new_v4().simple());
            let versioned_arn = format!("arn:aws:s3tables:{region}:123456789012:bucket/{versioned}");
            tables
                .create_table_bucket()
                .name(&versioned)
                .send()
                .await
                .expect("create versioned table bucket");
            s3.put_bucket_versioning()
                .bucket(&versioned)
                .versioning_configuration(
                    aws_sdk_s3::types::VersioningConfiguration::builder()
                        .status(aws_sdk_s3::types::BucketVersioningStatus::Enabled)
                        .build(),
                )
                .send()
                .await
                .expect("enable versioning on the table bucket");
            let put_version = s3
                .put_object()
                .bucket(&versioned)
                .key("object")
                .body(aws_sdk_s3::primitives::ByteStream::from_static(b"versioned"))
                .send()
                .await
                .expect("put a versioned object")
                .version_id()
                .map(str::to_owned);
            let marker_version = s3
                .delete_object()
                .bucket(&versioned)
                .key("object")
                .send()
                .await
                .expect("leave a delete marker")
                .version_id()
                .map(str::to_owned);
            let marked = tables
                .delete_table_bucket()
                .table_bucket_arn(&versioned_arn)
                .send()
                .await
                .expect_err("a versioned delete must conflict");
            assert_eq!(marked.code(), Some("ConflictException"), "{}", marked.message().unwrap_or_default());
            tables
                .get_table_bucket()
                .table_bucket_arn(&versioned_arn)
                .send()
                .await
                .expect("a failed versioned delete must restore the table bucket");

            // A principal with no policy is denied at the HTTP boundary.
            use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
            let limited_key = format!("ptlimited-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
            let limited_secret = "prod-http-tables-limited-secret";
            context
                .iam()
                .handle()
                .create_user(
                    &limited_key,
                    &AddOrUpdateUserReq {
                        secret_key: limited_secret.to_owned(),
                        policy: None,
                        status: AccountStatus::Enabled,
                    },
                )
                .await
                .expect("create limited IAM user");
            let limited_cfg = aws_sdk_s3tables::Config::builder()
                .behavior_version(aws_sdk_s3tables::config::BehaviorVersion::latest())
                .region(aws_sdk_s3tables::config::Region::new(region.clone()))
                .endpoint_url(&endpoint)
                .credentials_provider(aws_sdk_s3tables::config::Credentials::new(
                    limited_key.clone(),
                    limited_secret,
                    None,
                    None,
                    "prod-http-s3tables-limited",
                ))
                .http_client(no_proxy_client())
                .retry_config(aws_smithy_types::retry::RetryConfig::disabled())
                .build();
            let limited_tables = aws_sdk_s3tables::Client::from_conf(limited_cfg);
            let denied = limited_tables
                .create_table_bucket()
                .name("denied-table")
                .send()
                .await
                .expect_err("a non-owner must be denied");
            assert_eq!(denied.code(), Some("AccessDeniedException"));
            let denied_get = limited_tables
                .get_table_bucket()
                .table_bucket_arn(&expected_arn)
                .send()
                .await
                .expect_err("a non-owner GetTableBucket must be denied");
            assert_eq!(denied_get.code(), Some("AccessDeniedException"));
            let denied_list = limited_tables
                .list_table_buckets()
                .send()
                .await
                .expect_err("a non-owner ListTableBuckets must be denied");
            assert_eq!(denied_list.code(), Some("AccessDeniedException"));
            let denied_aws = limited_tables
                .list_table_buckets()
                .r#type(aws_sdk_s3tables::types::TableBucketType::Aws)
                .send()
                .await
                .expect_err("the type=aws shortcut must still authorize");
            assert_eq!(denied_aws.code(), Some("AccessDeniedException"));
            let denied_delete = limited_tables
                .delete_table_bucket()
                .table_bucket_arn(&expected_arn)
                .send()
                .await
                .expect_err("a non-owner DeleteTableBucket must be denied");
            assert_eq!(denied_delete.code(), Some("AccessDeniedException"));
            context
                .iam()
                .handle()
                .delete_user(&limited_key, false)
                .await
                .expect("delete limited IAM user");

            // A bucket-specific Deny removes only that bucket from ListTableBuckets.
            use rustfs_policy::policy::Policy;
            let denied_name = format!("prod-http-tables-denied-{}", uuid::Uuid::new_v4().simple());
            let denied_arn = format!("arn:aws:s3tables:{region}:123456789012:bucket/{denied_name}");
            tables
                .create_table_bucket()
                .name(&denied_name)
                .send()
                .await
                .expect("create the denied-list table bucket");
            let paged_key = format!("ptlist-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
            let paged_secret = "prod-http-tables-list-secret";
            context
                .iam()
                .handle()
                .create_user(
                    &paged_key,
                    &AddOrUpdateUserReq {
                        secret_key: paged_secret.to_owned(),
                        policy: None,
                        status: AccountStatus::Enabled,
                    },
                )
                .await
                .expect("create list IAM user");
            let policy = serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [
                    {"Effect": "Allow", "Action": "admin:GetTableBucket"},
                    {"Effect": "Allow", "Action": "admin:GetTableBucket", "Resource": "arn:aws:s3:::*"},
                    {"Effect": "Deny", "Action": "admin:GetTableBucket", "Resource": format!("arn:aws:s3:::{denied_name}")}
                ]
            });
            context
                .iam()
                .handle()
                .set_policy(
                    &paged_key,
                    Policy::parse_config(&serde_json::to_vec(&policy).expect("serialize list policy"))
                        .expect("parse list policy"),
                )
                .await
                .expect("set list policy");
            use rustfs_iam::store::UserType;
            context
                .iam()
                .handle()
                .policy_db_set(&paged_key, UserType::Reg, false, &paged_key)
                .await
                .expect("attach list policy");
            let paged_cfg = aws_sdk_s3tables::Config::builder()
                .behavior_version(aws_sdk_s3tables::config::BehaviorVersion::latest())
                .region(aws_sdk_s3tables::config::Region::new(region.clone()))
                .endpoint_url(&endpoint)
                .credentials_provider(aws_sdk_s3tables::config::Credentials::new(
                    paged_key.clone(),
                    paged_secret,
                    None,
                    None,
                    "prod-http-s3tables-list",
                ))
                .http_client(no_proxy_client())
                .retry_config(aws_smithy_types::retry::RetryConfig::disabled())
                .build();
            let paged_tables = aws_sdk_s3tables::Client::from_conf(paged_cfg);
            let visible = paged_tables
                .list_table_buckets()
                .prefix("prod-http-tables-")
                .send()
                .await
                .expect("list as a bucket-scoped user");
            assert!(
                visible
                    .table_buckets()
                    .iter()
                    .all(|bucket| bucket.name() != denied_name.as_str()),
                "the Deny-scoped bucket must not be listed"
            );
            assert!(!visible.table_buckets().is_empty(), "the allowed buckets must remain listed");
            tables
                .delete_table_bucket()
                .table_bucket_arn(&denied_arn)
                .send()
                .await
                .expect("cleanup the denied-list table bucket");
            context
                .iam()
                .handle()
                .delete_user(&paged_key, false)
                .await
                .expect("delete list IAM user");

            s3.delete_object()
                .bucket(&nonempty)
                .key("object")
                .send()
                .await
                .expect("cleanup the non-empty object");
            tables
                .delete_table_bucket()
                .table_bucket_arn(&nonempty_arn)
                .send()
                .await
                .expect("cleanup the non-empty table bucket");
            for (key, version) in [("object", put_version), ("object", marker_version)] {
                if let Some(version) = version {
                    s3.delete_object()
                        .bucket(&versioned)
                        .key(key)
                        .version_id(version)
                        .send()
                        .await
                        .expect("purge a versioned object");
                }
            }
            tables
                .delete_table_bucket()
                .table_bucket_arn(&versioned_arn)
                .send()
                .await
                .expect("cleanup the versioned table bucket");

            tables
                .delete_table_bucket()
                .table_bucket_arn(&expected_arn)
                .send()
                .await
                .expect("DeleteTableBucket over production HTTP stack");
            let missing = tables
                .get_table_bucket()
                .table_bucket_arn(&expected_arn)
                .send()
                .await
                .expect_err("a deleted table bucket must be missing");
            assert_eq!(missing.code(), Some("NotFoundException"));

            shutdown.signal();
            tokio::time::timeout(Duration::from_secs(5), shutdown.wait_checked())
                .await
                .expect("production HTTP listener shutdown deadline")
                .expect("production HTTP listener clean join");
        });
    }

    mod native_admin_tests {
        use super::*;
        use crate::app::storage_api::test::ECStore;
        use crate::runtime_sources::{AppContext, ServerContextSlot, publish_test_app_context};
        use crate::server::gateway_handlers::test_support::{REQUEST_ID, Signed, signed_request_with_headers};
        use rustfs_iam::store::UserType;
        use rustfs_iam::store::{
            Store as _,
            object::{IAM_CONFIG_PREFIX, ObjectStore},
        };
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        use rustfs_policy::policy::Policy;
        use tower::ServiceExt as _;

        const ROOT: &str = "rustfsgatewayroot";
        const ROOT_SECRET: &str = "rustfs-gateway-root-secret";
        const USER_SECRET: &str = "native-admin-user-secret";

        #[path = "../admin_objects.rs"]
        mod admin_objects;
        #[path = "../admin_v5.rs"]
        mod admin_v5;
        #[path = "../admin_v5_access_keys.rs"]
        mod admin_v5_access_keys;
        #[path = "../admin_v5_account_usage.rs"]
        mod admin_v5_account_usage;
        #[path = "../admin_v5_bucket_engines.rs"]
        mod admin_v5_bucket_engines;
        #[path = "../admin_v5_cluster.rs"]
        mod admin_v5_cluster;
        #[path = "../admin_v5_delegations.rs"]
        mod admin_v5_delegations;
        #[path = "../admin_v5_entries.rs"]
        mod admin_v5_entries;
        #[path = "../admin_v5_freeze.rs"]
        mod admin_v5_freeze;
        #[path = "../admin_v5_groups.rs"]
        mod admin_v5_groups;
        #[path = "../admin_v5_identity.rs"]
        mod admin_v5_identity;
        #[path = "../admin_v5_inspection.rs"]
        mod admin_v5_inspection;
        #[cfg(feature = "bucket-engines")]
        #[path = "../admin_v5_kv.rs"]
        mod admin_v5_kv;
        #[path = "../admin_v5_kv_verify.rs"]
        mod admin_v5_kv_verify;
        #[path = "../admin_v5_notifications.rs"]
        mod admin_v5_notifications;
        #[path = "../admin_v5_permissions.rs"]
        mod admin_v5_permissions;
        #[path = "../admin_v5_policies.rs"]
        mod admin_v5_policies;
        #[path = "../admin_v5_pools.rs"]
        mod admin_v5_pools;
        #[path = "../admin_v5_providers.rs"]
        mod admin_v5_providers;
        #[path = "../admin_v5_quota_stats.rs"]
        mod admin_v5_quota_stats;
        #[path = "../admin_v5_runtime.rs"]
        mod admin_v5_runtime;
        #[path = "../admin_v5_self_service.rs"]
        mod admin_v5_self_service;
        #[path = "../admin_v5_service_accounts.rs"]
        mod admin_v5_service_accounts;
        #[path = "../admin_v5_settings.rs"]
        mod admin_v5_settings;
        #[path = "../admin_v5_summaries.rs"]
        mod admin_v5_summaries;
        #[path = "../admin_v5_switches.rs"]
        mod admin_v5_switches;
        #[path = "../admin_v5_targets.rs"]
        mod admin_v5_targets;
        #[path = "../admin_v5_temporary_accounts.rs"]
        mod admin_v5_temporary_accounts;
        #[path = "../admin_v5_usage.rs"]
        mod admin_v5_usage;
        #[path = "../admin_v5_user_detail.rs"]
        mod admin_v5_user_detail;
        #[path = "../admin_v5_users.rs"]
        mod admin_v5_users;
        #[path = "../admin_v5_vector_keys.rs"]
        mod admin_v5_vector_keys;
        #[path = "../admin_v5_vector_query.rs"]
        mod admin_v5_vector_query;
        #[path = "../admin_v5_versions.rs"]
        mod admin_v5_versions;
        #[path = "control_plane_tests.rs"]
        mod control_plane_tests;
        #[path = "metadata_route_parity_tests.rs"]
        mod metadata_route_parity_tests;

        struct UnusedS3;
        #[async_trait::async_trait]
        impl s3s::S3 for UnusedS3 {}

        fn assembly(slot: Arc<ServerContextSlot>) -> GatewayAssembly {
            GatewayAssembly {
                server_ctx: slot,
                root_access_key: ROOT.to_owned(),
                root_secret_key: ROOT_SECRET.to_owned(),
                region: Some("us-east-1".to_owned()),
                server_domains: vec!["s3.example.test".to_owned()],
                console_origin: false,
                body_read_timeout: Duration::from_secs(300),
                keystone_auth: None,
            }
        }

        fn signed(path: &str, query: &str, host: &str, key: &str, secret: &str, form: Signed) -> HttpRequest<Empty<Bytes>> {
            let mut headers = HeaderMap::new();
            headers.insert(http::header::HOST, host.parse().unwrap());
            headers.insert("x-request-id", REQUEST_ID.parse().unwrap());
            signed_request_with_headers(form, Method::GET, path, query, key, secret, headers)
        }

        async fn answer<S, B, R>(service: S, request: HttpRequest<B>) -> (StatusCode, HeaderMap, Bytes)
        where
            S: Service<HttpRequest<B>, Response = Response<R>>,
            S::Error: std::fmt::Debug,
            R: http_body::Body<Data = Bytes>,
            R::Error: std::fmt::Debug,
        {
            let service = tower::Layer::layer(&crate::server::layer::ExternalRequestContextLayer::new(false), service);
            let response = service.oneshot(request).await.unwrap();
            let (parts, body) = response.into_parts();
            (parts.status, parts.headers, body.collect().await.unwrap().to_bytes())
        }

        fn refusal(body: &[u8]) -> (String, String) {
            let text = std::str::from_utf8(body).unwrap();
            let field = |name| {
                let start = format!("<{name}>");
                let end = format!("</{name}>");
                text.split_once(&start)
                    .and_then(|(_, value)| value.split_once(&end))
                    .map(|(value, _)| value.to_owned())
                    .unwrap_or_default()
            };
            (field("Code"), field("Message"))
        }

        #[test]
        fn native_admin_signing_fixture_refuses_duplicate_query() {
            let refused = match std::panic::catch_unwind(|| {
                signed(
                    "/rustfs/admin/v3/info",
                    "lambdaArn=one&lambdaArn=two",
                    "localhost",
                    ROOT,
                    ROOT_SECRET,
                    Signed::Header,
                )
            }) {
                Err(payload) => payload,
                Ok(_) => panic!("the strict signer must refuse duplicate query keys"),
            };
            let message = refused
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| refused.downcast_ref::<&str>().copied());
            assert!(
                message.is_some_and(|message| message.contains("Canonical(AuthorizationHeaderMalformed)")),
                "the fixture must fail on canonicalization"
            );
            let valid = signed("/rustfs/admin/v3/info", "lambdaArn=", "localhost", ROOT, ROOT_SECRET, Signed::Header);
            assert_eq!(valid.uri().query(), Some("lambdaArn="));
        }

        async fn admin_fixture() -> (rustfs_test_utils::TestECStoreEnv, Arc<ServerContextSlot>, s3s::service::S3Service) {
            let env = rustfs_test_utils::TestECStoreEnv::builder()
                .prefix("native_admin_info")
                .disk_count(1)
                .init_bucket_metadata(false)
                .build()
                .await;
            crate::admin::storage_api::runtime::bootstrap_ctx().set_endpoints(env.endpoint_pools.clone());
            let context = admin_context(env.ecstore.clone()).await;
            publish_test_app_context(context.clone());
            let slot = ServerContextSlot::new();
            assert!(slot.install(context));
            let mut legacy = s3s::service::S3ServiceBuilder::new(UnusedS3);
            legacy.set_auth(super::super::IAMAuth::with_server_context(ROOT, ROOT_SECRET, slot.clone()));
            legacy.set_route(crate::admin::make_admin_router(false, slot.clone()).unwrap());
            legacy.set_host(s3s::host::MultiDomain::new(["s3.example.test"]).unwrap());
            (env, slot, legacy.build())
        }

        async fn isolated_admin_peer() -> (tempfile::TempDir, Arc<ECStore>, Arc<ServerContextSlot>) {
            let (directory, _, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let slot = ServerContextSlot::new();
            assert!(slot.install(admin_context(store.clone()).await));
            (directory, store, slot)
        }

        async fn admin_context(store: Arc<ECStore>) -> Arc<AppContext> {
            ObjectStore::new(store.clone())
                .save_iam_config(serde_json::json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
                .await
                .unwrap();
            let iam = rustfs_iam::build_iam_sys(store.clone()).await.unwrap();
            for (key, action, denied, enabled, source_ip) in [
                ("info-allowed", Some("admin:ServerInfo"), false, true, false),
                ("info-no-policy", None, false, true, false),
                ("quota-allowed", Some("s3:GetBucketQuota"), false, true, false),
                ("quota-denied", Some("s3:GetBucketQuota"), true, true, false),
                ("quota-writer", Some("admin:SetBucketQuota"), false, true, false),
                ("info-unrelated", Some("admin:StorageInfo"), false, true, false),
                ("info-denied", Some("admin:ServerInfo"), true, true, false),
                ("info-disabled", Some("admin:ServerInfo"), false, false, false),
                ("info-proxy", Some("admin:ServerInfo"), false, true, true),
                ("storage-allowed", Some("admin:StorageInfo"), false, true, false),
                ("storage-denied", Some("admin:StorageInfo"), true, true, false),
                ("storage-proxy", Some("admin:StorageInfo"), false, true, true),
                ("usage-allowed", Some("admin:DataUsageInfo"), false, true, false),
                ("usage-denied", Some("admin:DataUsageInfo"), true, true, false),
                ("list-allowed", Some("s3:ListBucket"), false, true, false),
                ("list-denied", Some("s3:ListBucket"), true, true, false),
            ] {
                iam.create_user(
                    key,
                    &AddOrUpdateUserReq {
                        secret_key: USER_SECRET.to_owned(),
                        policy: None,
                        status: if enabled {
                            AccountStatus::Enabled
                        } else {
                            AccountStatus::Disabled
                        },
                    },
                )
                .await
                .unwrap();
                if let Some(action) = action {
                    let mut statement = serde_json::json!({"Effect":"Allow","Action":action});
                    if action.starts_with("s3:") || action == "admin:SetBucketQuota" {
                        statement["Resource"] = serde_json::json!("*");
                    }
                    if source_ip {
                        statement["Condition"] = serde_json::json!({"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}});
                    }
                    let mut statements = vec![statement];
                    if denied {
                        statements.push(if action.starts_with("s3:") {
                            serde_json::json!({"Effect":"Deny","Action":action,"Resource":"*"})
                        } else {
                            serde_json::json!({"Effect":"Deny","Action":action})
                        });
                    }
                    let document = serde_json::json!({"Version":"2012-10-17","Statement":statements});
                    iam.set_policy(key, Policy::parse_config(&serde_json::to_vec(&document).unwrap()).unwrap())
                        .await
                        .unwrap();
                    iam.policy_db_set(key, UserType::Reg, false, key).await.unwrap();
                }
            }
            let context = Arc::new(AppContext::with_default_interfaces(
                store,
                iam,
                Arc::new(rustfs_kms::KmsServiceManager::new()),
            ));
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: ROOT.to_owned(),
                secret_key: ROOT_SECRET.to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            context
        }

        fn admin_wire_failures(response: &(StatusCode, HeaderMap, Bytes), label: &str) -> Vec<String> {
            eprintln!(
                "admin-wire {label}: status={} headers={:?} body={}",
                response.0,
                response.1,
                String::from_utf8_lossy(&response.2)
            );
            let mut failures = Vec::new();
            let content_type = if response.0.is_success() {
                "application/json"
            } else {
                "application/xml"
            };
            if !response.1.get(http::header::CONTENT_TYPE).is_some_and(|v| v == content_type) {
                failures.push(format!("{label}: content type"));
            }
            if !response.1.get("x-request-id").is_some_and(|v| v == REQUEST_ID) {
                failures.push(format!("{label}: request id"));
            }
            if let Some(length) = response.1.get(http::header::CONTENT_LENGTH)
                && length.to_str().ok().and_then(|v| v.parse::<usize>().ok()) != Some(response.2.len())
            {
                failures.push(format!("{label}: content length"));
            }
            failures
        }

        fn snapshot_error_xml(body: &[u8]) -> String {
            let xml = std::str::from_utf8(body).unwrap();
            let declaration = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>";
            match xml.strip_prefix(&format!("{declaration}\n")) {
                Some(tail) => format!("{declaration}{tail}"),
                None => xml.to_owned(),
            }
        }

        async fn iceberg_answer<S, R>(
            service: S,
            request: HttpRequest<Empty<Bytes>>,
        ) -> (StatusCode, HeaderMap, serde_json::Value)
        where
            S: Service<HttpRequest<Empty<Bytes>>, Response = Response<R>> + Clone + Send + 'static,
            S::Error: std::fmt::Debug,
            S::Future: Send + 'static,
            R: http_body::Body<Data = Bytes> + Send + 'static,
            R::Data: Send,
            R::Error: std::fmt::Debug,
        {
            use crate::server::hybrid::HybridBody;
            use tower::Layer as _;
            let service = tower::service_fn(move |request| {
                let service = service.clone();
                async move {
                    let response = service.oneshot(request).await.unwrap();
                    let (parts, body) = response.into_parts();
                    let bytes = body.collect().await.unwrap().to_bytes();
                    Ok::<_, std::convert::Infallible>(Response::from_parts(
                        parts,
                        HybridBody::<Full<Bytes>, Empty<Bytes>>::Rest {
                            rest_body: Full::from(bytes),
                        },
                    ))
                }
            });
            let service = IcebergRestErrorCompatLayer.layer(service);
            let service = crate::server::layer::ExternalRequestContextLayer::new(false).layer(service);
            let response = service.oneshot(request).await.unwrap();
            let (parts, body) = response.into_parts();
            let bytes = body.collect().await.unwrap().to_bytes();
            let json = serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| serde_json::Value::String(String::from_utf8_lossy(&bytes).into_owned()));
            (parts.status, parts.headers, json)
        }

        // The strict gateway signer rejects duplicate query keys; sign this boundary probe independently.
        fn iceberg_duplicate_query(path: &str, host: &str, key: &str, secret: &str) -> HttpRequest<Empty<Bytes>> {
            use hmac::{Hmac, KeyInit as _, Mac as _};
            use sha2::{Digest as _, Sha256};
            fn mac(key: &[u8], value: &str) -> Vec<u8> {
                let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
                mac.update(value.as_bytes());
                mac.finalize().into_bytes().to_vec()
            }
            let mut request = signed(path, "warehouse=a", host, key, secret, Signed::Header);
            let authorization = request.headers()[http::header::AUTHORIZATION].to_str().unwrap().to_owned();
            let names = authorization
                .split("SignedHeaders=")
                .nth(1)
                .unwrap()
                .split(',')
                .next()
                .unwrap();
            let headers = names
                .split(';')
                .map(|name| format!("{name}:{}\n", request.headers()[name].to_str().unwrap()))
                .collect::<String>();
            let date = request.headers()["x-amz-date"].to_str().unwrap();
            let scope = format!("{}/us-east-1/s3/aws4_request", &date[..8]);
            let canonical = format!("GET\n{path}\nwarehouse=a&warehouse=b\n{headers}\n{names}\nUNSIGNED-PAYLOAD");
            let digest = Sha256::digest(canonical.as_bytes())
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            let to_sign = format!("AWS4-HMAC-SHA256\n{date}\n{scope}\n{digest}");
            let day = mac(format!("AWS4{secret}").as_bytes(), &date[..8]);
            let region = mac(&day, "us-east-1");
            let service = mac(&region, "s3");
            let signing_key = mac(&service, "aws4_request");
            let signature = mac(&signing_key, &to_sign)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            request.headers_mut().insert(
                http::header::AUTHORIZATION,
                format!("AWS4-HMAC-SHA256 Credential={key}/{scope}, SignedHeaders={names}, Signature={signature}")
                    .parse()
                    .unwrap(),
            );
            *request.uri_mut() = format!("{path}?warehouse=a&warehouse=b").parse().unwrap();
            request
        }

        async fn iceberg_config_contract(native: bool) {
            let mut failures = Vec::new();
            macro_rules! check_eq {
                ($left:expr, $right:expr $(,)?) => { check_eq!($left, $right, "line {}", line!()) };
                ($left:expr, $right:expr, $($reason:tt)+) => {{
                    let (left, right) = (&$left, &$right);
                    if left != right { failures.push(format!("{}: left={left:?}, right={right:?}", format_args!($($reason)+))); }
                }};
            }
            macro_rules! check {
                ($condition:expr $(,)?) => { check!($condition, "line {}", line!()) };
                ($condition:expr, $($reason:tt)+) => {{
                    if !$condition { failures.push(format!($($reason)+)); }
                }};
            }
            let calls = || crate::server::gateway_stack::CONFIG_HANDLER_CALLS.load(std::sync::atomic::Ordering::SeqCst);
            let (_env, slot, legacy) = admin_fixture().await;
            let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
            config.console_enable = false;
            let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
            let native_service = GatewayEdgeService(GatewayStack::assemble_admin(assembly(slot.clone())).unwrap());
            let context = slot.installed_app_context().unwrap();
            let expiration = chrono::Utc::now().timestamp() + 900;
            let mut sessions = Vec::new();
            for marker in [None, Some("rustfs:table-id")] {
                let mut claims = std::collections::HashMap::from([
                    ("exp".to_owned(), serde_json::json!(expiration)),
                    ("parent".to_owned(), serde_json::json!(ROOT)),
                ]);
                if let Some(marker) = marker {
                    claims.insert(marker.to_owned(), serde_json::json!("table-a"));
                }
                let mut credential = rustfs_policy::auth::get_new_credentials_with_metadata(&claims, ROOT_SECRET).unwrap();
                credential.parent_user = ROOT.to_owned();
                context
                    .iam()
                    .handle()
                    .set_temp_user(&credential.access_key, &credential, None)
                    .await
                    .unwrap();
                sessions.push(credential);
            }
            for path in ["/iceberg/v1/config", "/_iceberg/v1/config"] {
                for host in ["localhost", "bucket.s3.example.test"] {
                    for query in ["", "warehouse=warehouse-a"] {
                        let request = || signed(path, query, host, ROOT, ROOT_SECRET, Signed::Header);
                        let old = iceberg_answer(legacy.clone(), request()).await;
                        let before = calls();
                        let new = if native {
                            iceberg_answer(edge.clone(), request()).await
                        } else {
                            iceberg_answer(legacy.clone(), request()).await
                        };
                        check_eq!(
                            old.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                            Some("application/json"),
                            "legacy content type {path} {host}"
                        );
                        check_eq!(
                            new.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                            Some("application/json"),
                            "selected content type {path} {host}"
                        );
                        if native {
                            check_eq!(calls() - before, 1, "successful config reaches the native handler");
                        }
                        check_eq!(old.0, StatusCode::OK, "{path}?{query} {host}: {old:?}");
                        check_eq!(new.0, old.0);
                        check_eq!(new.2, old.2, "complete config JSON");
                        if native {
                            let direct = iceberg_answer(native_service.clone(), request()).await;
                            check_eq!(
                                direct.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                                Some("application/json"),
                                "direct native content type"
                            );
                            check_eq!(direct.0, old.0, "direct native handler status");
                            check_eq!(direct.2, old.2, "direct native handler body");
                        }
                        check!(new.2["defaults"].is_object());
                        check!(new.2["overrides"].is_object());
                        check!(new.2["endpoints"].as_array().is_some_and(|rows| !rows.is_empty()));
                        check!(new.2["admin_discovery"].is_object());
                        if query.is_empty() {
                            check!(new.2["defaults"].get("prefix").is_none());
                        } else {
                            check_eq!(new.2["defaults"]["prefix"], "warehouse-a");
                        }
                        eprintln!("iceberg config {path}?{query} {host}: {} {}", new.0, new.2);
                    }
                    for (key, secret, query, expected, handler_calls) in [
                        (ROOT, ROOT_SECRET, "warehouse=", StatusCode::BAD_REQUEST, 1),
                        (ROOT, "wrong-secret", "", StatusCode::FORBIDDEN, 0),
                        ("info-no-policy", USER_SECRET, "", StatusCode::FORBIDDEN, 1),
                        ("info-allowed", USER_SECRET, "", StatusCode::FORBIDDEN, 1),
                        ("info-no-policy", USER_SECRET, "warehouse=", StatusCode::FORBIDDEN, 1),
                    ] {
                        let request = || signed(path, query, host, key, secret, Signed::Header);
                        let old = iceberg_answer(legacy.clone(), request()).await;
                        let before = calls();
                        let new = if native {
                            iceberg_answer(edge.clone(), request()).await
                        } else {
                            iceberg_answer(legacy.clone(), request()).await
                        };
                        check_eq!(
                            old.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                            Some("application/json"),
                            "legacy content type {path} {host}"
                        );
                        check_eq!(
                            new.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                            Some("application/json"),
                            "selected content type {path} {host}"
                        );
                        if native {
                            check_eq!(calls() - before, handler_calls, "refusal handler observation {key} {query}");
                        }
                        check_eq!(old.0, expected, "legacy {path}?{query}: {old:?}");
                        check_eq!(new.0, old.0, "{path}?{query}: {new:?}");
                        check_eq!(new.2, old.2, "complete error JSON {key} {query}");
                        eprintln!("iceberg refusal {path}?{query} {host} {key}: {} {}", new.0, new.2);
                    }
                    for (key, secret, expected) in [
                        (ROOT, ROOT_SECRET, StatusCode::BAD_REQUEST),
                        ("info-no-policy", USER_SECRET, StatusCode::FORBIDDEN),
                    ] {
                        let request = || iceberg_duplicate_query(path, host, key, secret);
                        let old = iceberg_answer(legacy.clone(), request()).await;
                        let before = calls();
                        let new = if native {
                            iceberg_answer(edge.clone(), request()).await
                        } else {
                            iceberg_answer(legacy.clone(), request()).await
                        };
                        check_eq!(
                            old.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                            Some("application/json"),
                            "legacy content type {path} {host}"
                        );
                        check_eq!(
                            new.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                            Some("application/json"),
                            "selected content type {path} {host}"
                        );
                        check_eq!(old.0, expected, "legacy signed duplicate {key}: {old:?}");
                        check_eq!(
                            old.2,
                            serde_json::json!({"error": {
                                "code": expected.as_u16(), "type": if key == ROOT { "BadRequestException" } else { "ForbiddenException" },
                                "message": if key == ROOT { "warehouse query parameter must not be repeated" } else { "Access Denied" }
                            }}),
                            "legacy duplicate complete JSON {key}"
                        );
                        if native {
                            // K-8: strict signature canonicalization rejects this exact duplicate before owned authorization.
                            check_eq!(new.0, StatusCode::BAD_REQUEST, "native duplicate {key}");
                            check_eq!(
                                new.2,
                                serde_json::json!({"error": {
                                    "code": 400, "type": "BadRequestException",
                                    "message": "The signing scope does not match the request."
                                }}),
                                "native duplicate complete JSON {key}"
                            );
                            check_eq!(calls() - before, 0, "duplicate query cannot reach the native handler");
                        } else {
                            check_eq!(new.2, old.2, "legacy duplicate repeat");
                        }
                        eprintln!(
                            "iceberg signed duplicate {path} {host} {key}: legacy={} selected={} handler_delta={}",
                            old.2,
                            new.2,
                            calls() - before
                        );
                    }
                    for (index, credential) in sessions.iter().enumerate() {
                        for query in ["", "warehouse="] {
                            let request = || {
                                let mut headers = HeaderMap::new();
                                headers.insert(http::header::HOST, host.parse().unwrap());
                                headers.insert("x-amz-security-token", credential.session_token.parse().unwrap());
                                signed_request_with_headers(
                                    Signed::Header,
                                    Method::GET,
                                    path,
                                    query,
                                    &credential.access_key,
                                    &credential.secret_key,
                                    headers,
                                )
                            };
                            let old = iceberg_answer(legacy.clone(), request()).await;
                            let before = calls();
                            let new = if native {
                                iceberg_answer(native_service.clone(), request()).await
                            } else {
                                iceberg_answer(legacy.clone(), request()).await
                            };
                            check_eq!(
                                old.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                                Some("application/json"),
                                "legacy content type {path} {host}"
                            );
                            check_eq!(
                                new.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                                Some("application/json"),
                                "selected content type {path} {host}"
                            );
                            if native {
                                check_eq!(calls() - before, 1, "session reaches owned authorization");
                            }
                            let expected = if index == 1 {
                                StatusCode::FORBIDDEN
                            } else if query.is_empty() {
                                StatusCode::OK
                            } else {
                                StatusCode::BAD_REQUEST
                            };
                            check_eq!(old.0, expected, "legacy session {index} {query}: {old:?}");
                            check_eq!(new.0, old.0, "native session {index} {query}: {new:?}");
                            check_eq!(new.2, old.2, "session {index} complete JSON");
                            eprintln!("iceberg session {index} {path}?{query} {host}: {} {}", new.0, new.2);
                        }
                    }
                    for query in ["", "warehouse=", "warehouse=a&warehouse=b"] {
                        let request = || {
                            HttpRequest::builder()
                                .uri(format!("{path}?{query}"))
                                .header(http::header::HOST, host)
                                .body(Empty::new())
                                .unwrap()
                        };
                        let old = iceberg_answer(legacy.clone(), request()).await;
                        let before = calls();
                        let new = if native {
                            iceberg_answer(edge.clone(), request()).await
                        } else {
                            iceberg_answer(legacy.clone(), request()).await
                        };
                        check_eq!(
                            old.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                            Some("application/json"),
                            "legacy content type {path} {host}"
                        );
                        check_eq!(
                            new.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                            Some("application/json"),
                            "selected content type {path} {host}"
                        );
                        if native {
                            check_eq!(calls() - before, 0, "anonymous request never reaches handler");
                        }
                        check_eq!(old.0, StatusCode::FORBIDDEN);
                        check_eq!(new.0, old.0);
                        check_eq!(
                            old.2,
                            serde_json::json!({"error": {
                                "code": 403, "type": "ForbiddenException", "message": "Signature is required"
                            }}),
                            "legacy anonymous complete JSON"
                        );
                        check_eq!(
                            new.2,
                            serde_json::json!({"error": {
                                "code": 403, "type": "ForbiddenException",
                                "message": if native { "the request is not allowed" } else { "Signature is required" }
                            }}),
                            "selected anonymous complete JSON"
                        );
                        eprintln!("iceberg unsigned {path}?{query} {host}: legacy={} selected={}", old.2, new.2);
                    }
                }
            }
            assert!(failures.is_empty(), "{}", failures.join("\n"));
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn iceberg_config_owned_legacy_baseline() {
            iceberg_config_contract(false).await;
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn iceberg_config_owned_native_contract() {
            iceberg_config_contract(true).await;
        }

        const CATALOG_READS: [&str; 3] = ["/v3/datausageinfo", "/v4/plugins/catalog", "/v3/module-switches"];

        // Each caller uses a fresh process because ECStore publishes once-only endpoint state.
        async fn admin_reads_contract(use_native: bool, suffixes: &[&str]) {
            let (_env, slot, legacy) = admin_fixture().await;
            let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
            config.console_enable = false;
            let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
            let mut failures = Vec::new();
            let mut check = |condition: bool, label: String| {
                if !condition {
                    failures.push(label);
                }
            };
            for &suffix in suffixes {
                for prefix in ["/rustfs/admin", "/minio/admin"] {
                    let path = format!("{prefix}{suffix}");
                    for host in ["localhost", "bucket.s3.example.test"] {
                        let root =
                            answer(legacy.clone(), signed(&path, "detail=a%2Fb", host, ROOT, ROOT_SECRET, Signed::Header)).await;
                        check(root.0 == StatusCode::OK, format!("root {path} {host}: {} {:?}", root.0, refusal(&root.2)));
                        let expected: serde_json::Value = serde_json::from_slice(&root.2).unwrap();
                        eprintln!("catalog-baseline {path} {host}: status={} headers={:?} json={expected}", root.0, root.1);
                        if suffix == "/v4/cluster/snapshot" {
                            // This fixture has no scanner publications or deferred work; its event times are unset.
                            let usage = &expected["snapshot"]["components"]["usage"];
                            for field in [
                                "last_dirty_mark_unix_secs",
                                "last_dirty_clear_unix_secs",
                                "last_usage_save_unix_secs",
                                "last_durable_success_unix_secs",
                                "last_publication_unix_secs",
                                "last_deferred_unix_secs",
                            ] {
                                check(usage[field] == serde_json::json!(0), format!("{path}: unset event time {field}"));
                            }
                            check(
                                usage.get("last_success_unix_secs") == Some(&serde_json::Value::Null),
                                format!("{path}: no successful publication time"),
                            );
                            check(
                                usage.get("deferred_age_secs") == Some(&serde_json::Value::Null),
                                format!("{path}: no deferred age"),
                            );
                            // A writable metadata gate has no transition timestamp.
                            let gate = &expected["snapshot"]["pool_meta_write_gate"];
                            check(gate["state"] == "writable", format!("{path}: writable metadata gate"));
                            check(gate.get("sinceUnixSecs").is_none(), format!("{path}: no metadata gate transition time"));
                        }
                        for key in [
                            ROOT,
                            "info-allowed",
                            "usage-allowed",
                            "list-allowed",
                            "info-no-policy",
                            "info-denied",
                            "usage-denied",
                            "list-denied",
                            "storage-allowed",
                        ] {
                            let allowed = key == ROOT
                                || if suffix == "/v3/datausageinfo" {
                                    key == "usage-allowed" || key == "list-allowed"
                                } else {
                                    key == "info-allowed"
                                };
                            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
                            let request = || signed(&path, "detail=a%2Fb", host, key, secret, Signed::Header);
                            let old = answer(legacy.clone(), request()).await;
                            let new = if use_native {
                                answer(edge.clone(), request()).await
                            } else {
                                answer(legacy.clone(), request()).await
                            };
                            let label = format!("{key} {path} {host}");
                            if matches!(suffix, "/v4/cluster/snapshot" | "/v4/extensions/catalog") {
                                for failure in admin_wire_failures(&old, &format!("legacy {label}")) {
                                    check(false, failure);
                                }
                                for failure in admin_wire_failures(&new, &format!("selected {label}")) {
                                    check(false, failure);
                                }
                                if !allowed {
                                    check(
                                        snapshot_error_xml(&new.2) == snapshot_error_xml(&old.2),
                                        format!("{label}: complete refusal XML"),
                                    );
                                }
                            }
                            let status = if allowed { StatusCode::OK } else { StatusCode::FORBIDDEN };
                            check(
                                old.0 == status && new.0 == status,
                                format!("{label}: status legacy={} selected={}", old.0, new.0),
                            );
                            if allowed && old.0 == status && new.0 == status {
                                check(
                                    old.1.get(http::header::CONTENT_TYPE) == new.1.get(http::header::CONTENT_TYPE)
                                        && new.1[http::header::CONTENT_TYPE] == "application/json",
                                    format!("{label}: content type"),
                                );
                                check(new.1.get("x-request-id").is_some_and(|v| v == REQUEST_ID), format!("{label}: request id"));
                                let old: serde_json::Value = serde_json::from_slice(&old.2).unwrap();
                                let new: serde_json::Value = serde_json::from_slice(&new.2).unwrap();
                                check(
                                    old == expected && new == expected,
                                    format!("{label}: complete JSON old={old} new={new} root={expected}"),
                                );
                            } else if !allowed {
                                check(
                                    refusal(&old.2).0 == "AccessDenied" && refusal(&new.2) == refusal(&old.2),
                                    format!("{label}: refusal"),
                                );
                            }
                        }
                        for (label, key, secret, anonymous, form, code) in [
                            ("disabled", "info-disabled", USER_SECRET, false, Signed::Header, "InvalidAccessKeyId"),
                            (
                                "unknown",
                                "missing-catalog-user",
                                USER_SECRET,
                                false,
                                Signed::Header,
                                "InvalidAccessKeyId",
                            ),
                            (
                                "bad-signature",
                                ROOT,
                                "wrong-catalog-secret",
                                false,
                                Signed::Header,
                                "SignatureDoesNotMatch",
                            ),
                            ("anonymous", ROOT, ROOT_SECRET, true, Signed::Header, "AccessDenied"),
                            ("presigned", ROOT, ROOT_SECRET, false, Signed::Query, "AccessDenied"),
                        ] {
                            let request = || {
                                if anonymous {
                                    HttpRequest::builder()
                                        .method(Method::GET)
                                        .uri(&path)
                                        .header("host", host)
                                        .header("x-request-id", REQUEST_ID)
                                        .body(Empty::new())
                                        .unwrap()
                                } else {
                                    signed(&path, "", host, key, secret, form)
                                }
                            };
                            let old = answer(legacy.clone(), request()).await;
                            let new = if use_native {
                                answer(edge.clone(), request()).await
                            } else {
                                answer(legacy.clone(), request()).await
                            };
                            eprintln!(
                                "catalog-compare {label} {path} {host}: legacy={} {:?}, selected={} {:?}",
                                old.0,
                                refusal(&old.2),
                                new.0,
                                refusal(&new.2)
                            );
                            if matches!(suffix, "/v4/cluster/snapshot" | "/v4/extensions/catalog") {
                                for failure in admin_wire_failures(&old, &format!("legacy {label} {path} {host}")) {
                                    check(false, failure);
                                }
                                for failure in admin_wire_failures(&new, &format!("selected {label} {path} {host}")) {
                                    check(false, failure);
                                }
                                if use_native {
                                    let expected_xml = if label == "presigned" {
                                        check(
                                            serde_json::from_slice::<serde_json::Value>(&old.2).unwrap() == expected,
                                            format!("{path}: complete legacy presigned JSON"),
                                        );
                                        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>AccessDenied</Code><Message>the request is not allowed</Message></Error>".to_owned()
                                    } else {
                                        let old_xml = snapshot_error_xml(&old.2);
                                        match label {
                                            "anonymous" => old_xml.replacen("<Message>Signature is required</Message>", "<Message>the request is not allowed</Message>", 1),
                                            "disabled" => old_xml.replacen("<Message>check key failed</Message>", "<Message>The Access Key Id you provided does not exist in our records.</Message>", 1),
                                            _ => old_xml,
                                        }
                                    };
                                    check(
                                        snapshot_error_xml(&new.2) == expected_xml,
                                        format!("{label} {path}: complete refusal XML"),
                                    );
                                } else if label != "presigned" {
                                    check(
                                        snapshot_error_xml(&new.2) == snapshot_error_xml(&old.2),
                                        format!("{label} {path}: complete baseline XML"),
                                    );
                                }
                            }
                            let legacy_status = if label == "presigned" {
                                StatusCode::OK
                            } else {
                                StatusCode::FORBIDDEN
                            };
                            check(old.0 == legacy_status, format!("{label} {path}: legacy status {}", old.0));
                            if use_native {
                                check(
                                    new.0 == StatusCode::FORBIDDEN && refusal(&new.2).0 == code,
                                    format!("{label} {path}: native status/code {} {:?}", new.0, refusal(&new.2)),
                                );
                                match label {
                                    "disabled" | "anonymous" => {
                                        let (old_message, new_message) = if label == "disabled" {
                                            ("check key failed", "The Access Key Id you provided does not exist in our records.")
                                        } else {
                                            ("Signature is required", "the request is not allowed")
                                        };
                                        check(
                                            refusal(&old.2) == (code.to_owned(), old_message.to_owned())
                                                && refusal(&new.2) == (code.to_owned(), new_message.to_owned()),
                                            format!("{label} {path} {host}: exact refusal messages"),
                                        );
                                    }
                                    "presigned" => check(
                                        refusal(&old.2) == (String::new(), String::new())
                                            && refusal(&new.2)
                                                == ("AccessDenied".to_owned(), "the request is not allowed".to_owned()),
                                        format!("{label} {path} {host}: admin signature floor"),
                                    ),
                                    _ => check(refusal(&old.2) == refusal(&new.2), format!("{label} {path}: exact refusal")),
                                }
                            } else {
                                check(
                                    old.0 == new.0 && refusal(&old.2) == refusal(&new.2),
                                    format!("{label} {path}: baseline repeat"),
                                );
                            }
                        }
                        for query in ["lambdaArn=arn", "lambdaArn=", "lambdaArn"] {
                            let request = || signed(&path, query, host, ROOT, ROOT_SECRET, Signed::Header);
                            let old = answer(legacy.clone(), request()).await;
                            let new = if use_native {
                                answer(edge.clone(), request()).await
                            } else {
                                answer(legacy.clone(), request()).await
                            };
                            check(
                                old.0 != StatusCode::OK && old.0 == new.0 && refusal(&old.2) == refusal(&new.2),
                                format!("{path}?{query} {host}: lambda precedence"),
                            );
                        }
                        for (method, tail) in [
                            (Method::PUT, ""),
                            (Method::POST, ""),
                            (Method::HEAD, ""),
                            (Method::GET, "/"),
                            (Method::GET, "-neighbor"),
                        ] {
                            let target = format!("{path}{tail}");
                            let request = || {
                                let mut headers = HeaderMap::new();
                                headers.insert(http::header::HOST, host.parse().unwrap());
                                signed_request_with_headers(
                                    Signed::Header,
                                    method.clone(),
                                    &target,
                                    "",
                                    ROOT,
                                    ROOT_SECRET,
                                    headers,
                                )
                            };
                            let old = answer(legacy.clone(), request()).await;
                            let new = if use_native {
                                answer(edge.clone(), request()).await
                            } else {
                                answer(legacy.clone(), request()).await
                            };
                            eprintln!(
                                "catalog-neighbor {method} {target} {host}: legacy={} {:?}, selected={} {:?}",
                                old.0,
                                refusal(&old.2),
                                new.0,
                                refusal(&new.2)
                            );
                            // Adjacent routes now reach the control-plane host, whose error document
                            // differs from legacy's only by the line break after the declaration.
                            check(
                                old.0 == new.0 && snapshot_error_xml(&old.2) == snapshot_error_xml(&new.2),
                                format!("{method} {target} {host}: adjacent route"),
                            );
                        }
                    }
                }
            }
            assert!(failures.is_empty(), "{}", failures.join("\n"));
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn native_admin_catalog_reads_legacy_baseline() {
            admin_reads_contract(false, &CATALOG_READS).await;
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn native_admin_catalog_reads_real_signature_iam_and_wire() {
            admin_reads_contract(true, &CATALOG_READS).await;
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn native_admin_extensions_catalog_legacy_baseline() {
            admin_reads_contract(false, &["/v4/extensions/catalog"]).await;
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn native_admin_extensions_catalog_real_signature_iam_and_wire() {
            admin_reads_contract(true, &["/v4/extensions/catalog"]).await;
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn native_admin_cluster_snapshot_legacy_baseline() {
            admin_reads_contract(false, &["/v4/cluster/snapshot"]).await;
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn native_admin_cluster_snapshot_real_signature_iam_and_wire() {
            admin_reads_contract(true, &["/v4/cluster/snapshot"]).await;
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn native_admin_cluster_snapshot_unsigned_before_body() {
            admin_unsigned_before_body("/v4/cluster/snapshot").await;
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn native_admin_extensions_catalog_unsigned_before_body() {
            admin_unsigned_before_body("/v4/extensions/catalog").await;
        }

        async fn admin_unsigned_before_body(suffix: &str) {
            let (_env, slot, legacy) = admin_fixture().await;
            let native = GatewayEdgeService(GatewayStack::assemble_admin(assembly(slot)).unwrap());
            let payload = Bytes::from_static(b"admin body must remain unread");
            let (sender, body, read, _dropped) = tracked_request_body();
            sender.send(payload.clone()).unwrap();
            drop(sender);
            assert_eq!(body.collect().await.unwrap().to_bytes(), payload);
            assert_eq!(read.load(Ordering::SeqCst), payload.len(), "body observer positive control");
            for prefix in ["/rustfs/admin", "/minio/admin"] {
                let path = format!("{prefix}{suffix}");
                for host in ["localhost", "bucket.s3.example.test"] {
                    let signed = answer(native.clone(), signed(&path, "", host, ROOT, ROOT_SECRET, Signed::Header)).await;
                    assert_eq!(signed.0, StatusCode::OK, "signed handler control");
                    let (sender, body, read, _dropped) = tracked_request_body();
                    sender.send(payload.clone()).unwrap();
                    drop(sender);
                    let request = HttpRequest::builder()
                        .uri(&path)
                        .header("host", host)
                        .header("x-request-id", REQUEST_ID)
                        .body(body)
                        .unwrap();
                    let response = answer(native.clone(), request).await;
                    let old = answer(
                        legacy.clone(),
                        HttpRequest::builder()
                            .uri(&path)
                            .header("host", host)
                            .header("x-request-id", REQUEST_ID)
                            .body(Empty::new())
                            .unwrap(),
                    )
                    .await;
                    assert!(admin_wire_failures(&old, "legacy unsigned body observer").is_empty());
                    assert!(admin_wire_failures(&response, "native unsigned body observer").is_empty());
                    assert_eq!(
                        snapshot_error_xml(&response.2),
                        snapshot_error_xml(&old.2).replacen(
                            "<Message>Signature is required</Message>",
                            "<Message>the request is not allowed</Message>",
                            1
                        )
                    );
                    eprintln!(
                        "snapshot-unsigned {path} {host}: status={} headers={:?} body={}",
                        response.0,
                        response.1,
                        String::from_utf8_lossy(&response.2)
                    );
                    assert_eq!(response.0, StatusCode::FORBIDDEN);
                    assert_eq!(refusal(&response.2), ("AccessDenied".to_owned(), "the request is not allowed".to_owned()));
                    assert_eq!(read.load(Ordering::SeqCst), 0, "unsigned body must remain unread");
                }
            }
        }

        const SYSTEM_READS: [(&str, &str); 3] = [
            ("/v3/storageinfo", "storage"),
            ("/v4/runtime/capabilities", "info"),
            ("/v3/object-data-cache/stats", "info"),
        ];

        async fn owned_system_read(
            path: &str,
            key: &str,
            secret: &str,
        ) -> rustfs_s3_types::S3Result<(StatusCode, HeaderMap, Bytes)> {
            use crate::admin::handlers::object_data_cache::ObjectDataCacheStatsHandler;
            use crate::admin::handlers::system::{RuntimeCapabilitiesHandler, StorageInfoHandler};
            use crate::admin::operation::{Operation as _, test_support::TestRequest};
            let request = TestRequest::new(Method::GET, format!("{path}?detail=a%2Fb"))
                .credentials(key, secret, None)
                .build();
            let response = if path.ends_with("/storageinfo") {
                StorageInfoHandler {}.call(request, matchit::Params::new()).await?
            } else if path.ends_with("/capabilities") {
                RuntimeCapabilitiesHandler {}.call(request, matchit::Params::new()).await?
            } else {
                ObjectDataCacheStatsHandler {}.call(request, matchit::Params::new()).await?
            };
            let (status, headers, body) = response.into_parts();
            Ok((status, headers, body.collect().await.unwrap().to_bytes()))
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn native_admin_system_reads_owned_and_legacy_baseline() {
            let (_env, _slot, legacy) = admin_fixture().await;
            for (suffix, family) in SYSTEM_READS {
                for prefix in ["/rustfs/admin", "/minio/admin"] {
                    let path = format!("{prefix}{suffix}");
                    for key in [
                        ROOT,
                        "info-allowed",
                        "storage-allowed",
                        "info-no-policy",
                        "info-denied",
                        "storage-denied",
                    ] {
                        let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
                        let allowed = key == ROOT || key == format!("{family}-allowed");
                        let old =
                            answer(legacy.clone(), signed(&path, "detail=a%2Fb", "localhost", key, secret, Signed::Header)).await;
                        let owned = owned_system_read(&path, key, secret).await;
                        if allowed {
                            assert_eq!(old.0, StatusCode::OK, "{key} {path}: {:?}", refusal(&old.2));
                            let owned = owned.unwrap();
                            assert_eq!(owned.0, old.0, "{key} {path}");
                            assert_eq!(owned.1[http::header::CONTENT_TYPE], old.1[http::header::CONTENT_TYPE]);
                            let old: serde_json::Value = serde_json::from_slice(&old.2).unwrap();
                            let owned: serde_json::Value = serde_json::from_slice(&owned.2).unwrap();
                            assert_eq!(owned, old, "{key} {path}");
                            if family == "storage" {
                                assert_eq!(owned.get("info").is_some(), prefix == "/rustfs/admin");
                                assert_eq!(owned.get("admin_discovery").is_some(), prefix == "/rustfs/admin");
                            }
                        } else {
                            assert_eq!(old.0, StatusCode::FORBIDDEN, "{key} {path}");
                            assert_eq!(refusal(&old.2).0, "AccessDenied", "{key} {path}");
                            let error = owned.unwrap_err();
                            assert_eq!(error.code().as_str(), "AccessDenied", "{key} {path}");
                        }
                    }
                }
            }
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn native_admin_system_reads_real_signature_iam_and_wire() {
            let (_env, slot, legacy) = admin_fixture().await;
            let native = GatewayEdgeService(GatewayStack::assemble_admin(assembly(slot.clone())).unwrap());
            let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
            config.console_enable = false;
            let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
            let mut failures = Vec::new();
            let mut check = |condition: bool, label: String| {
                if !condition {
                    failures.push(label);
                }
            };
            for (suffix, family) in SYSTEM_READS {
                for prefix in ["/rustfs/admin", "/minio/admin"] {
                    let path = format!("{prefix}{suffix}");
                    for host in ["localhost", "bucket.s3.example.test"] {
                        for key in [
                            ROOT,
                            "info-allowed",
                            "storage-allowed",
                            "info-no-policy",
                            "info-denied",
                            "storage-denied",
                        ] {
                            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
                            let allowed = key == ROOT || key == format!("{family}-allowed");
                            let old =
                                answer(legacy.clone(), signed(&path, "detail=a%2Fb", host, key, secret, Signed::Header)).await;
                            let new =
                                answer(edge.clone(), signed(&path, "detail=a%2Fb", host, key, secret, Signed::Header)).await;
                            let label = format!("{key} {host} {path}");
                            let expected = if allowed { StatusCode::OK } else { StatusCode::FORBIDDEN };
                            check(
                                old.0 == expected && new.0 == expected,
                                format!("{label}: status legacy={} native={}", old.0, new.0),
                            );
                            if allowed && old.0 == expected && new.0 == expected {
                                check(
                                    old.1.get(http::header::CONTENT_TYPE) == new.1.get(http::header::CONTENT_TYPE)
                                        && new.1[http::header::CONTENT_TYPE] == "application/json",
                                    format!("{label}: content type"),
                                );
                                check(
                                    new.1.get("x-request-id").is_some_and(|value| value == REQUEST_ID),
                                    format!("{label}: request id"),
                                );
                                let old: serde_json::Value = serde_json::from_slice(&old.2).unwrap();
                                let new: serde_json::Value = serde_json::from_slice(&new.2).unwrap();
                                check(new == old, format!("{label}: complete JSON legacy={old} native={new}"));
                                if family == "storage" {
                                    check(
                                        new.get("info").is_some() == (prefix == "/rustfs/admin")
                                            && new.get("admin_discovery").is_some() == (prefix == "/rustfs/admin"),
                                        format!("{label}: raw alias"),
                                    );
                                }
                            } else if !allowed {
                                check(
                                    refusal(&old.2).0 == "AccessDenied" && refusal(&new.2) == refusal(&old.2),
                                    format!("{label}: refusal"),
                                );
                            }
                        }
                        for (label, key, secret, anonymous, malformed, form, code) in [
                            (
                                "unknown",
                                "missing-system-user",
                                USER_SECRET,
                                false,
                                false,
                                Signed::Header,
                                "InvalidAccessKeyId",
                            ),
                            (
                                "disabled",
                                "info-disabled",
                                USER_SECRET,
                                false,
                                false,
                                Signed::Header,
                                "InvalidAccessKeyId",
                            ),
                            (
                                "bad-signature",
                                ROOT,
                                "wrong-system-secret",
                                false,
                                false,
                                Signed::Header,
                                "SignatureDoesNotMatch",
                            ),
                            ("anonymous", ROOT, ROOT_SECRET, true, false, Signed::Header, "AccessDenied"),
                            ("malformed", ROOT, ROOT_SECRET, false, true, Signed::Header, "InvalidRequest"),
                            ("presigned", ROOT, ROOT_SECRET, false, false, Signed::Query, "AccessDenied"),
                        ] {
                            let request = || {
                                if anonymous || malformed {
                                    let mut builder = HttpRequest::builder().method(Method::GET).uri(&path).header("host", host);
                                    if malformed {
                                        builder = builder.header("authorization", "invalid");
                                    }
                                    builder.body(Empty::new()).unwrap()
                                } else {
                                    signed(&path, "", host, key, secret, form)
                                }
                            };
                            let old = answer(legacy.clone(), request()).await;
                            let new = answer(native.clone(), request()).await;
                            eprintln!(
                                "system-compare {label} {path} {host}: legacy={} {:?}, native={} {:?}",
                                old.0,
                                refusal(&old.2),
                                new.0,
                                refusal(&new.2)
                            );
                            check(
                                new.0
                                    == if malformed {
                                        StatusCode::BAD_REQUEST
                                    } else {
                                        StatusCode::FORBIDDEN
                                    },
                                format!("{label} {path}: native status {}", new.0),
                            );
                            check(refusal(&new.2).0 == code, format!("{label} {path}: native code {:?}", refusal(&new.2)));
                            let messages = match label {
                                "disabled" => {
                                    Some(("check key failed", "The Access Key Id you provided does not exist in our records."))
                                }
                                "anonymous" => Some(("Signature is required", "the request is not allowed")),
                                _ => None,
                            };
                            if let Some((old_message, new_message)) = messages {
                                check(
                                    old.0 == StatusCode::FORBIDDEN
                                        && new.0 == old.0
                                        && refusal(&old.2) == (code.to_owned(), old_message.to_owned())
                                        && refusal(&new.2) == (code.to_owned(), new_message.to_owned()),
                                    format!("{label} {path} {host}: exact refusal messages"),
                                );
                            } else if label == "presigned" {
                                check(
                                    old.0 == StatusCode::OK
                                        && refusal(&old.2) == (String::new(), String::new())
                                        && refusal(&new.2)
                                            == ("AccessDenied".to_owned(), "the request is not allowed".to_owned()),
                                    format!("{label} {path} {host}: admin signature floor"),
                                );
                            } else {
                                check(
                                    new.0 == old.0 && refusal(&new.2) == refusal(&old.2),
                                    format!("{label} {path}: legacy refusal"),
                                );
                            }
                        }
                    }
                    for (client, peer, allowed) in [
                        ("10.8.7.6:7890", "203.0.113.9:4567", true),
                        ("203.0.113.9:7890", "10.8.7.6:4567", false),
                    ] {
                        let key = format!("{family}-proxy");
                        let request = || {
                            let mut request = signed(&path, "", "localhost", &key, USER_SECRET, Signed::Header);
                            request.extensions_mut().insert(Some(RemoteAddr(peer.parse().unwrap())));
                            request
                                .extensions_mut()
                                .insert(rustfs_trusted_proxies::ClientInfo::direct(client.parse().unwrap()));
                            request
                        };
                        let old = answer(legacy.clone(), request()).await;
                        let new = answer(native.clone(), request()).await;
                        let expected = if allowed { StatusCode::OK } else { StatusCode::FORBIDDEN };
                        check(
                            old.0 == expected && new.0 == expected,
                            format!("{path}: source IP {client} peer {peer}: legacy={} native={}", old.0, new.0),
                        );
                        if !allowed {
                            check(refusal(&old.2) == refusal(&new.2), format!("{path}: source refusal"));
                        }
                    }
                    for query in ["lambdaArn=arn", "lambdaArn=", "lambdaArn"] {
                        let old = answer(
                            legacy.clone(),
                            signed(&path, query, "bucket.s3.example.test", ROOT, ROOT_SECRET, Signed::Header),
                        )
                        .await;
                        let new = answer(
                            edge.clone(),
                            signed(&path, query, "bucket.s3.example.test", ROOT, ROOT_SECRET, Signed::Header),
                        )
                        .await;
                        check(
                            old.0 != StatusCode::OK && new.0 == old.0 && refusal(&new.2) == refusal(&old.2),
                            format!("{path}?{query}: object lambda priority"),
                        );
                    }
                }
            }
            assert!(failures.is_empty(), "{}", failures.join("\n"));
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn native_admin_real_iam_and_legacy_contract() {
            let (_env, slot, legacy) = admin_fixture().await;
            let native = GatewayEdgeService(GatewayStack::assemble_admin(assembly(slot.clone())).unwrap());
            let mut failures = Vec::new();
            let mut check = |condition: bool, label: String| {
                if !condition {
                    failures.push(label);
                }
            };

            // Obtain the legacy refusals through its actual authenticator and router.
            for (label, key, secret, anonymous, malformed, expected_code) in [
                ("no-policy", "info-no-policy", USER_SECRET, false, false, "AccessDenied"),
                ("unrelated", "info-unrelated", USER_SECRET, false, false, "AccessDenied"),
                ("explicit-deny", "info-denied", USER_SECRET, false, false, "AccessDenied"),
                ("disabled", "info-disabled", USER_SECRET, false, false, "InvalidAccessKeyId"),
                ("unknown", "info-unknown", USER_SECRET, false, false, "InvalidAccessKeyId"),
                ("bad-signature", ROOT, "wrong-admin-secret", false, false, "SignatureDoesNotMatch"),
                ("anonymous", ROOT, ROOT_SECRET, true, false, "AccessDenied"),
                ("malformed", ROOT, ROOT_SECRET, false, true, "InvalidRequest"),
            ] {
                for path in ["/rustfs/admin/v3/info", "/minio/admin/v3/info"] {
                    for host in ["localhost", "bucket.s3.example.test"] {
                        let request = || {
                            if anonymous || malformed {
                                let mut builder = HttpRequest::builder()
                                    .method(Method::GET)
                                    .uri(path)
                                    .header("host", host)
                                    .header("x-request-id", REQUEST_ID);
                                if malformed {
                                    builder = builder.header("authorization", "invalid");
                                }
                                builder.body(Empty::new()).unwrap()
                            } else {
                                signed(path, "", host, key, secret, Signed::Header)
                            }
                        };
                        let old = answer(legacy.clone(), request()).await;
                        let new = answer(native.clone(), request()).await;
                        let old_error = refusal(&old.2);
                        let new_error = refusal(&new.2);
                        eprintln!(
                            "admin-compare {label} {host} {path}: legacy={} {:?}, native={} {:?}",
                            old.0, old_error, new.0, new_error
                        );
                        check(old_error.0 == expected_code, format!("legacy {label}: {:?}", old_error));
                        let native_message = match label {
                            "disabled" => "The Access Key Id you provided does not exist in our records.",
                            "anonymous" => "the request is not allowed",
                            _ => old_error.1.as_str(),
                        };
                        if label == "disabled" {
                            check(old_error.1 == "check key failed", "legacy disabled message".to_owned());
                        }
                        if label == "anonymous" {
                            check(old_error.1 == "Signature is required", "legacy anonymous message".to_owned());
                        }
                        check(
                            new.0 == old.0 && new_error.0 == old_error.0 && new_error.1 == native_message,
                            format!(
                                "refusal {label} {host} {path}: legacy={} {:?}, native={} {:?}",
                                old.0, old_error, new.0, new_error
                            ),
                        );
                    }
                }
            }

            for key in [ROOT, "info-allowed"] {
                let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
                for path in ["/rustfs/admin/v3/info", "/minio/admin/v3/info"] {
                    for host in ["localhost", "bucket.s3.example.test"] {
                        for query in ["", "detail=1"] {
                            let old = answer(legacy.clone(), signed(path, query, host, key, secret, Signed::Header)).await;
                            let new = answer(native.clone(), signed(path, query, host, key, secret, Signed::Header)).await;
                            let label = format!("success {key} {host} {path}?{query}");
                            check(old.0 == StatusCode::OK, format!("{label}: legacy status {}", old.0));
                            check(new.0 == StatusCode::OK, format!("{label}: native status {}", new.0));
                            if old.0 != StatusCode::OK || new.0 != StatusCode::OK {
                                continue;
                            }
                            check(
                                new.1.get(http::header::CONTENT_TYPE) == old.1.get(http::header::CONTENT_TYPE)
                                    && new.1[http::header::CONTENT_TYPE] == "application/json",
                                format!("{label}: content type"),
                            );
                            check(
                                old.1.get("x-request-id").is_some_and(|value| value == REQUEST_ID)
                                    && new.1.get("x-request-id").is_some_and(|value| value == REQUEST_ID),
                                format!("{label}: request id"),
                            );
                            let old: serde_json::Value = serde_json::from_slice(&old.2).unwrap();
                            let new: serde_json::Value = serde_json::from_slice(&new.2).unwrap();
                            let minio = path.starts_with("/minio/");
                            check(
                                new.get("info").is_some() != minio && new.get("admin_discovery").is_some() != minio,
                                format!("{label}: raw alias response shape"),
                            );
                            let old = if minio { &old } else { &old["info"] };
                            let new = if minio { &new } else { &new["info"] };
                            check(
                                new["pools"].as_object().is_some_and(|pools| pools.contains_key("0")),
                                format!("{label}: pool topology"),
                            );
                            check(
                                old["pools"].as_object().map(|pools| pools.keys().collect::<Vec<_>>())
                                    == new["pools"].as_object().map(|pools| pools.keys().collect::<Vec<_>>()),
                                format!("{label}: legacy pool identities"),
                            );
                            // Pool identities are stable; uptime, usage and timestamps are not compared.
                        }
                    }
                }
            }
            for (client, peer, allowed) in [
                ("10.8.7.6:7890", "203.0.113.9:4567", true),
                ("203.0.113.9:7890", "10.8.7.6:4567", false),
            ] {
                let request = || {
                    let mut request = signed("/rustfs/admin/v3/info", "", "localhost", "info-proxy", USER_SECRET, Signed::Header);
                    request.extensions_mut().insert(Some(RemoteAddr(peer.parse().unwrap())));
                    request
                        .extensions_mut()
                        .insert(rustfs_trusted_proxies::ClientInfo::direct(client.parse().unwrap()));
                    request
                };
                let old = answer(legacy.clone(), request()).await;
                let new = answer(native.clone(), request()).await;
                let expected = if allowed { StatusCode::OK } else { StatusCode::FORBIDDEN };
                check(
                    old.0 == expected && new.0 == expected,
                    format!("source IP {client} vs peer {peer}: legacy={} native={}", old.0, new.0),
                );
                if !allowed {
                    check(refusal(&new.2) == refusal(&old.2), "source IP refusal parity".to_owned());
                }
            }
            let old = answer(
                legacy.clone(),
                signed("/rustfs/admin/v3/info", "", "localhost", ROOT, ROOT_SECRET, Signed::Query),
            )
            .await;
            let new = answer(
                native.clone(),
                signed("/rustfs/admin/v3/info", "", "localhost", ROOT, ROOT_SECRET, Signed::Query),
            )
            .await;
            eprintln!(
                "admin-compare presigned: legacy={} {:?}, native={} {:?}",
                old.0,
                refusal(&old.2),
                new.0,
                refusal(&new.2)
            );
            check(old.0 == StatusCode::OK && new.0 == StatusCode::FORBIDDEN, "presigned floor".to_owned());
            let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
            config.console_enable = false;
            let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
            let selected = answer(
                edge.clone(),
                signed(
                    "/minio/admin/v3/info",
                    "detail=1",
                    "bucket.s3.example.test",
                    ROOT,
                    ROOT_SECRET,
                    Signed::Header,
                ),
            )
            .await;
            check(
                selected.0 == StatusCode::OK && selected.1.get("x-request-id").is_some_and(|value| value == REQUEST_ID),
                "assembled edge reaches native admin".to_owned(),
            );
            for path in ["/rustfs/admin/v3/info", "/minio/admin/v3/info"] {
                // Duplicate keys and malformed percent escapes cannot be signed by this fixture.
                // Their routing exclusions are exercised by server/stack.rs.
                for query in ["lambdaArn=arn", "lambdaArn=", "lambdaArn"] {
                    let old = answer(
                        legacy.clone(),
                        signed(path, query, "bucket.s3.example.test", ROOT, ROOT_SECRET, Signed::Header),
                    )
                    .await;
                    let new = answer(
                        edge.clone(),
                        signed(path, query, "bucket.s3.example.test", ROOT, ROOT_SECRET, Signed::Header),
                    )
                    .await;
                    check(
                        old.0 != StatusCode::OK && old.0 == new.0 && refusal(&old.2) == refusal(&new.2),
                        format!(
                            "object lambda priority {path}?{query}: legacy={} {:?} selected={} {:?}",
                            old.0,
                            refusal(&old.2),
                            new.0,
                            refusal(&new.2)
                        ),
                    );
                }
            }
            assert!(failures.is_empty(), "{}", failures.join("\n"));
        }
    }

    mod native_console_tests {
        use super::*;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tower::ServiceExt;

        #[tokio::test]
        async fn native_console_route_contract() {
            use http_body_util::BodyExt;
            let target = format!("{}/route-fixture.txt", crate::server::console_prefix());
            let (service, calls) = edge(true);
            let response = service.oneshot(console_request(Method::GET, &target, false)).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers().get(http::header::CONTENT_TYPE).unwrap(), "text/plain");
            assert_eq!(response.headers().get(http::header::CONTENT_LENGTH).unwrap(), "28");
            assert_eq!(
                response.into_body().collect().await.unwrap().to_bytes().as_ref(),
                b"console-route-static-content"
            );
            assert_eq!(counts(&calls), [0, 0, 1]);
            public_static_uses_native_console_without_gateway_s3_calls().await;
            neighboring_prefixes_admin_sts_s3_and_console_extension_queries_are_excluded().await;
            disabled_console_keeps_static_requests_off_the_native_console().await;
        }

        fn console_request(method: Method, target: &str, malformed_auth: bool) -> HttpRequest<Empty<Bytes>> {
            let mut builder = HttpRequest::builder().method(method).uri(target).header("host", "localhost");
            if malformed_auth {
                builder = builder.header(http::header::AUTHORIZATION, "invalid");
            }
            builder.body(Empty::new()).expect("static request")
        }

        fn static_console_cases() -> [(Method, String); 5] {
            let prefix = crate::server::console_prefix();
            [
                (Method::GET, format!("{prefix}/index.html")),
                (Method::HEAD, format!("{prefix}/index.html")),
                (Method::OPTIONS, format!("{prefix}/index.html")),
                (Method::GET, "/favicon.ico".to_owned()),
                (Method::GET, format!("{prefix}/missing-static-file.js")),
            ]
        }

        async fn static_response_body(response: Response<EdgeBody>, method: &Method, target: &str) -> Bytes {
            use http_body_util::BodyExt;
            let (fixture, content_type): (&[u8], &str) = if target == "/favicon.ico" {
                (include_bytes!("../../tests/fixtures/native-console/favicon.ico"), "image/x-icon")
            } else {
                (include_bytes!("../../tests/fixtures/native-console/index.html"), "text/html")
            };
            assert_eq!(response.status(), StatusCode::OK, "{method} {target}");
            if method == Method::OPTIONS {
                assert_eq!(
                    response.headers().get("access-control-allow-methods").unwrap(),
                    "GET,POST,PUT,DELETE,OPTIONS"
                );
                assert_eq!(response.headers().get("access-control-allow-headers").unwrap(), "*");
                assert!(response.headers().get(http::header::CONTENT_TYPE).is_none());
                assert!(response.headers().get(http::header::CONTENT_LENGTH).is_none());
            } else {
                assert_eq!(response.headers().get(http::header::CONTENT_TYPE).unwrap(), content_type);
                assert_eq!(
                    response
                        .headers()
                        .get(http::header::CONTENT_LENGTH)
                        .unwrap()
                        .to_str()
                        .unwrap(),
                    fixture.len().to_string()
                );
            }
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let expected = if method == Method::HEAD || method == Method::OPTIONS {
                b"".as_slice()
            } else {
                fixture
            };
            assert_eq!(body.as_ref(), expected, "{method} {target}");
            body
        }

        type Probe = tower::util::BoxCloneService<HttpRequest<Empty<Bytes>>, Response<EdgeBody>, EdgeError>;

        fn counted<S>(inner: S, calls: Arc<AtomicUsize>) -> Probe
        where
            S: Service<HttpRequest<Empty<Bytes>>, Response = Response<EdgeBody>, Error = EdgeError> + Clone + Send + 'static,
            S::Future: Send + 'static,
        {
            Probe::new(tower::service_fn(move |request| {
                calls.fetch_add(1, Ordering::SeqCst);
                inner.clone().oneshot(request)
            }))
        }

        fn answering(status: StatusCode) -> Probe {
            Probe::new(tower::service_fn(move |_| async move {
                Ok::<_, EdgeError>(Response::builder().status(status).body(EdgeBody::default()).unwrap())
            }))
        }

        /// The stack with probes for the control plane (`ACCEPTED`) and the gateway S3 service
        /// (`IM_A_TEAPOT`); `calls` counts the control plane, the gateway and the native console.
        fn edge(enabled: bool) -> (S3StackService<Probe, Probe>, [Arc<AtomicUsize>; 3]) {
            let calls = std::array::from_fn(|_| Arc::new(AtomicUsize::new(0)));
            let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
            config.console_enable = enabled;
            let control_plane = counted(answering(StatusCode::ACCEPTED), calls[0].clone());
            let gateway = counted(answering(StatusCode::IM_A_TEAPOT), calls[1].clone());
            let console = NativeConsoleEdgeService::for_config(&config, ServerContextSlot::new())
                .expect("console endpoints")
                .map(|service| counted(service, calls[2].clone()));
            let edge = S3StackService::new(gateway)
                .with_native_console(console)
                .with_control_plane(Some(control_plane));
            (edge, calls)
        }

        fn counts(calls: &[Arc<AtomicUsize>; 3]) -> [usize; 3] {
            std::array::from_fn(|i| calls[i].load(Ordering::SeqCst))
        }

        async fn public_static_uses_native_console_without_gateway_s3_calls() {
            let (service, calls) = edge(true);
            for malformed_auth in [false, true] {
                for (method, target) in static_console_cases() {
                    let actual = service
                        .clone()
                        .oneshot(console_request(method.clone(), &target, malformed_auth))
                        .await
                        .unwrap();
                    static_response_body(actual, &method, &target).await;
                }
            }
            let prefix = crate::server::console_prefix();
            let extra = [
                (Method::GET, "/apple-touch-icon.png".to_owned()),
                (Method::GET, format!("{prefix}/index.html?events")),
                (Method::HEAD, format!("{prefix}/index.html?lambdaArn=bad")),
                (Method::GET, "/favicon.ico?lambdaArn=bad".to_owned()),
            ];
            for (method, target) in &extra {
                let actual = service
                    .clone()
                    .oneshot(console_request(method.clone(), target, false))
                    .await
                    .unwrap();
                assert_ne!(actual.status(), StatusCode::IM_A_TEAPOT, "{method} {target}");
                assert_ne!(actual.status(), StatusCode::ACCEPTED, "{method} {target}");
            }
            assert_eq!(counts(&calls), [0, 0, static_console_cases().len() * 2 + extra.len()]);
        }

        async fn neighboring_prefixes_admin_sts_s3_and_console_extension_queries_are_excluded() {
            let (service, calls) = edge(true);
            let prefix = crate::server::console_prefix();
            // (method, target, claimed by the control plane, STS form)
            let cases = [
                (Method::GET, format!("{prefix}x/index.html"), false, false),
                (Method::GET, "/favicon.icox".to_owned(), false, false),
                (Method::GET, "/apple-touch-icon.pngx".to_owned(), false, false),
                (Method::GET, "/rustfs/administrator".to_owned(), false, false),
                (Method::GET, "/bucket/key".to_owned(), false, false),
                (Method::PUT, "/bucket/key".to_owned(), false, false),
                (Method::POST, "/".to_owned(), false, false),
                (Method::GET, "/rustfs/admin/v3/info".to_owned(), true, false),
                (Method::GET, "/minio/admin/v3/info".to_owned(), true, false),
                (Method::GET, "/iceberg/v1/config".to_owned(), true, false),
                (Method::POST, "/".to_owned(), true, true),
                (Method::GET, "/favicon.ico?events".to_owned(), true, false),
                (Method::GET, "/favicon.ico?replication-metrics".to_owned(), true, false),
                (Method::GET, format!("{prefix}/index.html?lambdaArn="), true, false),
                (Method::GET, format!("{prefix}/index.html?lambdaArn=bad"), true, false),
                (Method::GET, format!("{prefix}/index.html?lambdaArn=bad&lambdaArn=bad"), true, false),
            ];
            for (method, target, claimed, sts) in &cases {
                for malformed_auth in [false, true] {
                    let mut request = console_request(method.clone(), target, malformed_auth);
                    if *sts {
                        request.headers_mut().insert(
                            http::header::CONTENT_TYPE,
                            http::HeaderValue::from_static("application/x-www-form-urlencoded"),
                        );
                    }
                    let actual = service.clone().oneshot(request).await.unwrap();
                    let expected = if *claimed {
                        StatusCode::ACCEPTED
                    } else {
                        StatusCode::IM_A_TEAPOT
                    };
                    assert_eq!(actual.status(), expected, "{method} {target} malformed={malformed_auth}");
                }
            }
            let claimed = cases.iter().filter(|case| case.2).count();
            assert_eq!(counts(&calls), [claimed * 2, (cases.len() - claimed) * 2, 0]);
        }

        async fn disabled_console_keeps_static_requests_off_the_native_console() {
            let (service, calls) = edge(false);
            let cases = static_console_cases();
            for (method, target) in &cases {
                for malformed_auth in [false, true] {
                    service
                        .clone()
                        .oneshot(console_request(method.clone(), target, malformed_auth))
                        .await
                        .unwrap();
                }
            }
            let [control_plane, gateway, console] = counts(&calls);
            assert_eq!(console, 0);
            assert_eq!(control_plane + gateway, cases.len() * 2);
        }

        #[tokio::test]
        async fn production_s3_stack_reserved_console_contract() {
            use http_body_util::BodyExt;

            let prefix = crate::server::console_prefix();
            let make_assembly = || GatewayAssembly {
                server_ctx: ServerContextSlot::new(),
                root_access_key: "rustfsadmin".to_owned(),
                root_secret_key: "rustfsadmin-secret".to_owned(),
                region: Some("us-east-1".to_owned()),
                server_domains: Vec::new(),
                console_origin: false,
                body_read_timeout: Duration::from_secs(30),
                keystone_auth: None,
            };

            let mut s3_port_config = config::Config::new("127.0.0.1:9000", Vec::new());
            s3_port_config.console_enable = false;
            let s3_port = assemble_s3_stack(&s3_port_config, None, make_assembly()).expect("s3 port stack assembles");

            for target in [
                format!("{prefix}/"),
                format!("{prefix}/index.html?v=1"),
                "/favicon.ico".to_owned(),
            ] {
                let response = s3_port
                    .clone()
                    .oneshot(console_request(Method::GET, &target, false))
                    .await
                    .expect("s3 port response");
                assert_eq!(response.status(), StatusCode::FORBIDDEN, "anonymous S3 port {target}");
                let body = response.into_body().collect().await.unwrap().to_bytes();
                let body = String::from_utf8_lossy(&body);
                assert!(
                    body.contains("<Code>AccessDenied</Code>"),
                    "anonymous S3 port {target} expected AccessDenied XML, got: {body}"
                );
            }

            let mut console_port_config = config::Config::new("127.0.0.1:9001", Vec::new());
            console_port_config.console_enable = true;
            let console_port =
                assemble_s3_stack(&console_port_config, None, make_assembly()).expect("console port stack assembles");
            let target = format!("{prefix}/index.html");
            let response = console_port
                .oneshot(console_request(Method::GET, &target, false))
                .await
                .expect("console port response");
            static_response_body(response, &Method::GET, &target).await;
        }
    }

    type RateLimitTestCore = tower::util::BoxCloneService<
        HttpRequest<s3s::Body>,
        Response<crate::server::hybrid::HybridBody<s3s::Body, Empty<Bytes>>>,
        Box<dyn std::error::Error + Send + Sync>,
    >;
    type RateLimitTestStack = tower::util::BoxCloneService<
        HttpRequest<s3s::Body>,
        Response<
            super::super::layer::ForegroundResponseBody<
                tower_http::body::UnsyncBoxBody<Bytes, Box<dyn std::error::Error + Send + Sync>>,
            >,
        >,
        Box<dyn std::error::Error + Send + Sync>,
    >;

    fn rate_limited_external_stack(
        peer: SocketAddr,
        proxy_layer: Option<rustfs_trusted_proxies::TrustedProxyLayer>,
        connection_is_tls: bool,
        inner: RateLimitTestCore,
    ) -> RateLimitTestStack {
        use crate::server::rate_limit::RateLimitQuota;

        let readiness = Arc::new(GlobalReadiness::new());
        readiness.mark_stage(rustfs_common::SystemStage::FullReady);
        RateLimitTestStack::new(external_service_stack!(
            inner,
            Some(RemoteAddr(peer)),
            proxy_layer,
            ListenerSettings::DATA,
            Some(RateLimitLayer::new(
                Some(RateLimitQuota {
                    requests_per_minute: 1,
                    burst: 1
                }),
                None,
                vec![]
            )),
            connection_is_tls,
            readiness,
            None::<Arc<rustfs_keystone::KeystoneAuthProvider>>,
            HttpCompressionConfig::default(),
            ServerContextSlot::new(),
            Arc::default(),
            None
        ))
    }

    async fn http_leaf_fixture(control: Arc<HttpLeafTestControl>) -> (ShutdownHandle, SocketAddr) {
        let mut config = config::Config::new("127.0.0.1:0", Vec::new());
        config.console_enable = false;
        let readiness = Arc::new(GlobalReadiness::new());
        readiness.mark_stage(rustfs_common::SystemStage::FullReady);
        start_http_server_inner(
            &config,
            BoundHttpListener::bind(&config, ListenerRole::Data).expect("bind data listener"),
            readiness,
            ServerContextSlot::new(),
            Some(control),
        )
        .await
        .expect("actual production HTTP listener")
    }

    async fn http_tls_leaf_fixture(control: Arc<HttpLeafTestControl>) -> (ShutdownHandle, SocketAddr, tempfile::TempDir) {
        if rustls::crypto::CryptoProvider::get_default().is_none() {
            let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        }
        let directory = tempfile::TempDir::new().expect("TLS fixture directory");
        let pair = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).expect("TLS fixture certificate");
        std::fs::write(directory.path().join(rustfs_config::RUSTFS_TLS_CERT), pair.cert.pem())
            .expect("TLS fixture certificate file");
        std::fs::write(directory.path().join(rustfs_config::RUSTFS_TLS_KEY), pair.signing_key.serialize_pem())
            .expect("TLS fixture key file");
        let mut config = config::Config::new("127.0.0.1:0", Vec::new());
        config.console_enable = false;
        config.tls_path = Some(directory.path().to_str().expect("TLS fixture path").to_owned());
        let readiness = Arc::new(GlobalReadiness::new());
        readiness.mark_stage(rustfs_common::SystemStage::FullReady);
        let (shutdown, address) = start_http_server_inner(
            &config,
            BoundHttpListener::bind(&config, ListenerRole::Data).expect("bind data listener"),
            readiness,
            ServerContextSlot::new(),
            Some(control),
        )
        .await
        .expect("actual production TLS listener");
        (shutdown, address, directory)
    }

    #[tokio::test]
    async fn http12_tls_stalled_handshake_retires_before_shutdown_deadline() {
        let control = Arc::new(HttpLeafTestControl::default());
        let (mut shutdown, address, _directory) = http_tls_leaf_fixture(control.clone()).await;
        let socket = TcpStream::connect(address).await.expect("open TCP without a ClientHello");
        let entered = tokio::time::timeout(Duration::from_secs(5), control.tls_handshake_started.cancelled()).await;
        shutdown.signal();
        let timely = tokio::time::timeout(Duration::from_secs(1), shutdown.wait_checked()).await;
        // Always release the peer and join the original owner, including on a regression.
        drop(socket);
        let (timely, joined) = match timely {
            Ok(joined) => (true, joined),
            Err(_) => (false, shutdown.wait_checked().await),
        };
        entered.expect("accepted TLS handshake was actually polled");
        joined.expect("original TLS owner remains joined");
        assert!(timely, "an unestablished TLS peer must not hold the HTTP drain");
        assert!(!control.body_entered.is_cancelled(), "no HTTP request reached a handler");
    }

    #[tokio::test]
    async fn http12_tls_established_h2_response_keeps_graceful_drain() {
        use rustls::pki_types::pem::PemObject;

        let control = Arc::new(HttpLeafTestControl::default());
        let (mut shutdown, address, directory) = http_tls_leaf_fixture(control.clone()).await;
        let mut client = None;
        let observations = async {
            let mut roots = rustls::RootCertStore::empty();
            let certificate =
                rustls::pki_types::CertificateDer::from_pem_file(directory.path().join(rustfs_config::RUSTFS_TLS_CERT))
                    .map_err(Error::other)?;
            roots.add(certificate).map_err(Error::other)?;
            let mut config = rustfs_tls_runtime::client_config_builder()
                .expect("test TLS client provider")
                .with_root_certificates(roots)
                .with_no_client_auth();
            config.alpn_protocols = vec![b"h2".to_vec()];
            let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
            let stream = connector
                .connect("localhost".try_into().map_err(Error::other)?, TcpStream::connect(address).await?)
                .await?;
            let (mut sender, connection) =
                hyper::client::conn::http2::handshake::<_, _, Empty<Bytes>>(TokioExecutor::new(), TokioIo::new(stream))
                    .await
                    .map_err(Error::other)?;
            client = Some(tokio::spawn(connection));
            let request = HttpRequest::builder()
                .uri("https://localhost/__http_leaf_hold")
                .body(Empty::new())
                .map_err(Error::other)?;
            let response = tokio::time::timeout(Duration::from_secs(5), sender.send_request(request))
                .await
                .map_err(Error::other)?
                .map_err(Error::other)?;
            tokio::time::timeout(Duration::from_secs(5), control.body_entered.cancelled())
                .await
                .map_err(Error::other)?;
            shutdown.signal();
            let held = tokio::time::timeout(Duration::from_millis(100), shutdown.wait_checked())
                .await
                .is_err();
            control.body_release.cancel();
            tokio::time::timeout(Duration::from_secs(5), response.into_body().collect())
                .await
                .map_err(Error::other)?
                .map_err(Error::other)?;
            drop(sender);
            Ok::<_, Error>(held)
        }
        .await;
        control.body_release.cancel();
        shutdown.signal();
        let joined = shutdown.wait_checked().await;
        if let Some(client) = client {
            client
                .await
                .expect("original TLS client task joined")
                .expect("TLS H2 completed");
        }
        assert!(
            observations.expect("verified TLS H2 observations"),
            "established response must retain its graceful owner"
        );
        joined.expect("TLS response completed before the original shutdown deadline");
    }

    #[cfg(feature = "http3")]
    async fn assert_tls_startup_failure_joins_started_http3_outer(fail: bool) {
        use super::super::tls_material::TlsMaterialError;
        let (shutdown, mut receiver) = tokio::sync::broadcast::channel(1);
        let entered = tokio_util::sync::CancellationToken::new();
        let task_entered = entered.clone();
        let release = tokio_util::sync::CancellationToken::new();
        let task_release = release.clone();
        let actual_outer = tokio::spawn(async move {
            receiver.recv().await.expect("explicit startup stop signal");
            task_entered.cancel();
            task_release.cancelled().await;
            assert!(!fail, "test started H3 outer join failure");
        });
        let mut cleanup = Box::pin(retire_http3_after_tls_startup_failure(
            &shutdown,
            Some(actual_outer),
            TlsMaterialError::ReloadStopping,
        ));
        let pending =
            std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(cleanup.as_mut(), cx).is_pending())).await;
        let signalled = tokio::time::timeout(Duration::from_secs(5), entered.cancelled())
            .await
            .is_ok();
        release.cancel();
        let error = cleanup.await;
        assert!(pending && signalled, "cleanup signals then joins the original held outer task");
        if fail {
            match error {
                TlsMaterialError::ReloadStartupCleanup {
                    reload,
                    http3_join_error,
                } => {
                    assert!(matches!(*reload, TlsMaterialError::ReloadStopping));
                    assert!(http3_join_error.is_panic(), "actual secondary JoinError retained");
                }
                _ => panic!("both real startup cleanup errors must survive"),
            }
        } else {
            assert!(
                matches!(error, TlsMaterialError::ReloadStopping),
                "original typed failure retained after successful join"
            );
        }
    }

    #[cfg(feature = "http3")]
    #[tokio::test]
    async fn tls_startup_failure_joins_original_started_http3_outer() {
        assert_tls_startup_failure_joins_started_http3_outer(false).await;
    }

    #[cfg(feature = "http3")]
    #[tokio::test]
    async fn tls_startup_failure_preserves_both_original_cleanup_errors() {
        assert_tls_startup_failure_joins_started_http3_outer(true).await;
    }

    #[tokio::test]
    async fn http12_actual_h2_held_body_panic_and_deadline_keep_same_join() {
        let control = Arc::new(HttpLeafTestControl::default());
        let (mut shutdown, address) = http_leaf_fixture(control.clone()).await;
        let mut client: Option<tokio::task::JoinHandle<std::result::Result<(), hyper::Error>>> = None;
        let observations = async {
            let stream = TcpStream::connect(address).await?;
            let (mut sender, connection) =
                hyper::client::conn::http2::handshake::<_, _, Empty<Bytes>>(TokioExecutor::new(), TokioIo::new(stream))
                    .await
                    .map_err(Error::other)?;
            client = Some(tokio::spawn(connection));
            let request = HttpRequest::builder()
                .uri("http://localhost/__http_leaf_hold")
                .body(Empty::new())
                .map_err(Error::other)?;
            let held = tokio::time::timeout(Duration::from_secs(5), sender.send_request(request))
                .await
                .map_err(Error::other)?
                .map_err(Error::other)?;
            tokio::time::timeout(Duration::from_secs(5), control.body_entered.cancelled())
                .await
                .map_err(Error::other)?;
            let panic_response = tokio::time::timeout(Duration::from_secs(5), async {
                let request = HttpRequest::builder()
                    .uri("http://localhost/__http_leaf_panic")
                    .body(Empty::new())
                    .map_err(Error::other)?;
                Ok::<_, Error>(match sender.send_request(request).await {
                    Ok(response) => response.into_body().collect().await.is_err(),
                    Err(_) => true,
                })
            })
            .await
            .map_err(Error::other)??;
            shutdown.signal();
            tokio::time::timeout(Duration::from_secs(5), control.shutdown_started.cancelled())
                .await
                .map_err(Error::other)?;
            let deadline = control
                .deadline
                .lock()
                .ok_or_else(|| Error::other("missing owner deadline"))?;
            let id = shutdown
                .task_handle
                .as_ref()
                .ok_or_else(|| Error::other("missing original task"))?
                .id();
            let mut observer = Box::pin(shutdown.wait_checked());
            let pending = std::future::poll_fn(|cx| Poll::Ready(observer.as_mut().poll(cx).is_pending())).await;
            drop(observer);
            tokio::time::sleep_until(deadline + Duration::from_millis(1)).await;
            let same = shutdown.task_handle.as_ref().is_some_and(|task| task.id() == id);
            drop(held);
            drop(sender);
            Ok::<_, Error>((panic_response, pending, same))
        }
        .await;
        // Cleanup runs even when a readiness/API observation above failed.
        control.body_release.cancel();
        shutdown.signal();
        let result = shutdown.wait_checked().await;
        let mut client_timely = true;
        if let Some(mut client) = client
            && tokio::time::timeout(Duration::from_secs(5), &mut client).await.is_err()
        {
            client_timely = false;
            let _ = client.await;
        }
        let (panic_response, pending, same) = observations.expect("actual held H2 fixture observations");
        assert!(panic_response && pending && same && client_timely);
        let error = result.expect_err("late scope and actual child panic cannot become success");
        let outcome = error.http12_outcome().expect("retired HTTP12 scope retained on failure");
        assert!(outcome.deadline_missed());
        assert_eq!(outcome.child_failures, 1);
        let panic_id = control.panic_task.lock().expect("actual Hyper stream task id");
        assert_eq!(outcome.first_child_error.as_ref().expect("real JoinError").id(), panic_id);
        let source = std::error::Error::source(&error).expect("typed child source");
        assert_eq!(
            source
                .downcast_ref::<tokio::task::JoinError>()
                .expect("original JoinError type")
                .id(),
            panic_id
        );
        assert!(
            shutdown
                .wait_checked()
                .await
                .expect_err("sticky failure")
                .http12_outcome()
                .expect("same outcome")
                .deadline_missed()
        );
    }

    #[tokio::test]
    async fn http12_actual_early_body_drain_is_owned_until_release() {
        let control = Arc::new(HttpLeafTestControl::default());
        control.hold_drains.store(true, Ordering::Release);
        let (mut shutdown, address) = http_leaf_fixture(control.clone()).await;
        let mut client: Option<TcpStream> = None;
        let mut early_result = None;
        let observation = async {
            client = Some(TcpStream::connect(address).await?);
            client
                .as_mut()
                .ok_or_else(|| Error::other("missing socket"))?
                .write_all(b"PUT /bucket/object HTTP/1.1\r\nHost: localhost\r\nContent-Length: 64\r\n\r\nx")
                .await?;
            tokio::time::timeout(Duration::from_secs(5), control.drain_started.cancelled())
                .await
                .map_err(Error::other)?;
            // Finish the actual raw read before holding its original task tail;
            // an unpolled raw receiver can otherwise keep Hyper's parent alive.
            drop(client.take());
            tokio::time::timeout(Duration::from_secs(5), async {
                control.drain_entered.cancelled().await;
                loop {
                    let task_id = *control.connection_task.lock();
                    let original_finished = control
                        .connection_abort
                        .lock()
                        .as_ref()
                        .is_some_and(|handle| Some(handle.id()) == task_id && handle.is_finished());
                    let actually_reaped = control.tasks.lock().upgrade().is_some_and(|tasks| {
                        let joins = tasks.joins.lock();
                        !joins.handles.iter().any(|handle| Some(handle.id()) == task_id)
                    });
                    if original_finished && actually_reaped {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .map_err(Error::other)?;
            shutdown.signal();
            tokio::time::timeout(Duration::from_secs(5), async {
                control.shutdown_started.cancelled().await;
                control.graceful_finished.cancelled().await;
            })
            .await
            .map_err(Error::other)?;
            // This borrowed wait is actually polled across a scheduling interval;
            // pending cannot be explained by an unpolled connection/graceful parent.
            let pending_after_scheduling = match tokio::time::timeout(Duration::from_millis(30), shutdown.wait_checked()).await {
                Err(_) => true,
                Ok(result) => {
                    early_result = Some(result);
                    false
                }
            };
            let drain_still_held = !control.drain_release.is_cancelled() && !control.drain_ended.is_cancelled();
            Ok::<_, Error>((pending_after_scheduling, drain_still_held))
        }
        .await;
        // Every failure path first releases and observes the same original work.
        control.drain_release.cancel();
        drop(client);
        shutdown.signal();
        let owner_ready = if early_result.is_some() {
            // The observer already joined the actual original task in the faulty path.
            Ok(())
        } else {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !shutdown.task_handle.as_ref().is_some_and(|task| task.is_finished()) {
                    tokio::task::yield_now().await;
                }
            })
            .await
        };
        let original_deadline = *control.deadline.lock();
        if let Some(deadline) = original_deadline {
            // The real owner observed completion; later Root receipt cannot restart its clock.
            tokio::time::sleep_until(deadline + Duration::from_millis(1)).await;
        }
        let result = match early_result {
            Some(result) => result,
            None => shutdown.wait_checked().await,
        };
        let drain_ended = tokio::time::timeout(Duration::from_secs(5), control.drain_ended.cancelled()).await;
        let (pending_after_scheduling, drain_still_held) =
            observation.expect("actual connection exit/reap and graceful completion");
        // An ownership red is acceptable only after these independent cleanup
        // and typed-result gates succeeded. Elapsed/unknown must emit no witness.
        assert!(owner_ready.is_ok() && original_deadline.is_some() && drain_ended.is_ok());
        let Ok(crate::server::ShutdownReceipt::Http12ChildrenRetired(outcome)) = result else {
            panic!("actual retired HTTP owner result required");
        };
        assert!(!outcome.deadline_missed(), "Root late receipt must retain the owner's timely observation");
        assert!(
            outcome.verified_scope_complete(),
            "compiled optional features alone cannot create configured instances"
        );
        println!(
            "HTTP_EARLY_DRAIN_OWNER_WITNESS connection_finished_reaped=true graceful_completed=true tail_held={drain_still_held} stop_pending_30ms={pending_after_scheduling} root_joined=true tail_ended=true"
        );
        assert!(
            pending_after_scheduling && drain_still_held,
            "raw drainer must hold stop pending after the original connection and graceful parent have retired"
        );
    }

    #[tokio::test]
    async fn http12_actual_idle_h2_reaps_completed_stream_handles() {
        let control = Arc::new(HttpLeafTestControl::default());
        let (mut shutdown, address) = http_leaf_fixture(control.clone()).await;
        let mut client: Option<tokio::task::JoinHandle<std::result::Result<(), hyper::Error>>> = None;
        let observation = async {
            let stream = TcpStream::connect(address).await?;
            let (mut sender, connection) =
                hyper::client::conn::http2::handshake::<_, _, Empty<Bytes>>(TokioExecutor::new(), TokioIo::new(stream))
                    .await
                    .map_err(Error::other)?;
            client = Some(tokio::spawn(connection));
            for _ in 0..64 {
                let request = HttpRequest::builder()
                    .uri("http://localhost/health/live")
                    .body(Empty::new())
                    .map_err(Error::other)?;
                tokio::time::timeout(Duration::from_secs(5), async {
                    sender
                        .send_request(request)
                        .await
                        .map_err(Error::other)?
                        .into_body()
                        .collect()
                        .await
                        .map_err(Error::other)
                })
                .await
                .map_err(Error::other)??;
            }
            // Keep the actual H2 connection live and submit no further work.
            let idle_reaped = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let connection_id = *control.connection_task.lock();
                    let peer_refresh_id = *control.peer_refresh_task.lock();
                    let only_original_connection = control.tasks.lock().upgrade().is_some_and(|tasks| {
                        let joins = tasks.joins.lock();
                        let mut connection_handles = joins.handles.iter().filter(|handle| Some(handle.id()) != peer_refresh_id);
                        connection_handles
                            .next()
                            .is_some_and(|handle| Some(handle.id()) == connection_id && !handle.is_finished())
                            && connection_handles.next().is_none()
                    });
                    if only_original_connection {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_ok();
            drop(sender);
            Ok::<_, Error>(idle_reaped)
        }
        .await;
        control.body_release.cancel();
        control.drain_release.cancel();
        shutdown.signal();
        let retired = shutdown.wait_checked().await;
        let mut client_timely = true;
        if let Some(mut client) = client
            && tokio::time::timeout(Duration::from_secs(5), &mut client).await.is_err()
        {
            client_timely = false;
            let _ = client.await;
        }
        assert!(
            observation.expect("actual H2 requests"),
            "idle accepted owner must reap its completed stream history"
        );
        assert!(client_timely && matches!(retired, Ok(crate::server::ShutdownReceipt::Http12ChildrenRetired(_))));
    }

    #[tokio::test(start_paused = true)]
    async fn http12_late_ready_observation_uses_original_deadline() {
        let tasks = HttpTaskExecutor::new();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let _ = tasks.spawn(async move {
            let _ = release_rx.await;
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut drain = Box::pin(retire_http12_children(std::future::ready(()), tasks.clone(), deadline, false, false, 0));
        let pending = std::future::poll_fn(|cx| Poll::Ready(drain.as_mut().poll(cx).is_pending())).await;
        let _ = release_tx.send(());
        let ready = tokio::time::timeout(Duration::from_secs(5), async {
            while !tasks.0.joins.lock().handles.iter().all(tokio::task::JoinHandle::is_finished) {
                tokio::task::yield_now().await;
            }
        })
        .await;
        // The actual original handles are ready; leave the same drain future unpolled.
        tokio::time::sleep_until(deadline + Duration::from_millis(1)).await;
        let outcome = drain.as_mut().await;
        assert!(pending && ready.is_ok());
        assert!(
            outcome.deadline_missed(),
            "timeout_at inner-ready-first must not wash away an unobserved deadline"
        );
        assert_eq!(outcome.child_failures, 0);
        assert!(outcome.first_child_error.is_none());
        assert!(!outcome.failed(), "a confirmed late join is not a runtime failure");
    }

    #[tokio::test(start_paused = true)]
    async fn http12_grace_expiry_aborts_tracked_children_and_seals_registration() {
        let tasks = HttpTaskExecutor::new();
        let stopped = tokio_util::sync::CancellationToken::new();
        let stop_guard = stopped.clone().drop_guard();
        let _ = tasks.spawn(async move {
            let _stop_guard = stop_guard;
            std::future::pending::<()>().await;
        });
        let grace = Duration::from_secs(10);
        let deadline = tokio::time::Instant::now() + grace;
        let outcome = tokio::time::timeout(
            grace + HTTP_FORCED_RETIREMENT_TIMEOUT + Duration::from_secs(1),
            retire_http12_children(stopped.cancelled(), tasks.clone(), deadline, false, false, 1),
        )
        .await
        .expect("the listener must retire while its child is still waiting");
        assert!(stopped.is_cancelled());
        assert!(outcome.deadline_missed() && outcome.verified_scope_complete());
        assert_eq!(outcome.child_failures, 0);
        assert!(outcome.first_child_error.is_none());
        assert!(tasks.spawn(std::future::ready(())).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn http12_grace_expiry_bounds_unconfirmed_retirement() {
        let tasks = HttpTaskExecutor::new();
        let grace = Duration::from_secs(10);
        let outcome = tokio::time::timeout(
            grace + HTTP_FORCED_RETIREMENT_TIMEOUT + Duration::from_secs(1),
            retire_http12_children(std::future::pending(), tasks, tokio::time::Instant::now() + grace, false, false, 1),
        )
        .await
        .expect("an unconfirmed graceful owner must not wait forever");
        assert!(outcome.deadline_missed() && outcome.retirement_timed_out());
        assert!(!outcome.verified_scope_complete());
    }

    #[tokio::test]
    async fn http12_executor_reaps_finished_history_and_retains_first_actual_failure() {
        let tasks = HttpTaskExecutor::new();
        let mut first_id = None;
        let mut bounded = true;
        let mut all_ready = true;
        for index in 0..128 {
            let id = tasks.spawn(async move {
                if index < 4 {
                    panic!("expected bounded HTTP task failure");
                }
            });
            if index == 0 {
                first_id = id;
            }
            if tokio::time::timeout(Duration::from_secs(5), async {
                while !tasks.0.joins.lock().handles.iter().all(tokio::task::JoinHandle::is_finished) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_err()
            {
                all_ready = false;
                break;
            }
            tasks.reap_ready();
            bounded &= tasks.0.joins.lock().handles.is_empty();
        }
        let (error, failures) = tasks.join().await;
        assert!(bounded && all_ready, "actual joins finish before asserting bounded history");
        assert_eq!(failures, 4);
        assert_eq!(error.expect("first actual failure retained").id(), first_id.expect("first task id"));
        assert!(tasks.0.joins.lock().handles.is_empty());
    }

    #[tokio::test]
    async fn external_stack_limits_socket_peers_without_trusted_proxies() {
        use crate::server::hybrid::HybridBody;
        use tower::ServiceExt;

        for peer in ["192.0.2.10:51000", "[2001:db8::10]:51000"] {
            let peer: SocketAddr = peer.parse().expect("socket peer");
            for version in [Version::HTTP_11, Version::HTTP_2, Version::HTTP_3] {
                let calls = Arc::new(AtomicUsize::new(0));
                let inner_calls = calls.clone();
                let inner = tower::service_fn(move |request: HttpRequest<s3s::Body>| {
                    assert_eq!(
                        request
                            .extensions()
                            .get::<Option<RemoteAddr>>()
                            .copied()
                            .flatten()
                            .map(|addr| addr.0),
                        Some(peer)
                    );
                    inner_calls.fetch_add(1, Ordering::SeqCst);
                    async {
                        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Response::new(
                            HybridBody::<s3s::Body, Empty<Bytes>>::Rest {
                                rest_body: s3s::Body::empty(),
                            },
                        ))
                    }
                });
                let mut service = rate_limited_external_stack(peer, None, false, RateLimitTestCore::new(inner));

                for (forwarded, expected) in [
                    ("203.0.113.1", StatusCode::OK),
                    ("203.0.113.2", StatusCode::TOO_MANY_REQUESTS),
                ] {
                    let request = HttpRequest::builder()
                        .uri("/bucket/object")
                        .version(version)
                        .header("x-forwarded-for", forwarded)
                        .header("x-real-ip", forwarded)
                        .body(s3s::Body::empty())
                        .expect("request");
                    let response = service
                        .ready()
                        .await
                        .expect("service ready")
                        .call(request)
                        .await
                        .expect("response");
                    assert_eq!(response.status(), expected, "peer={peer}, version={version:?}");
                    if expected == StatusCode::TOO_MANY_REQUESTS {
                        assert!(response.headers().contains_key(http::header::RETRY_AFTER));
                        let body = response.into_body().collect().await.expect("body").to_bytes();
                        assert!(String::from_utf8_lossy(&body).contains("<Code>TooManyRequests</Code>"));
                    }
                }
                assert_eq!(calls.load(Ordering::SeqCst), 1, "throttled requests must not reach the inner service");
            }
        }
    }

    #[tokio::test]
    async fn ghsa_h3hj_external_stack_preserves_the_verified_client_scheme() {
        use crate::server::hybrid::HybridBody;
        use rustfs_trusted_proxies::{TrustedProxy, TrustedProxyLayer};
        use tower::ServiceExt;

        let peer: SocketAddr = "192.0.2.100:51000".parse().expect("peer");
        for (version, tls, trusted, expected) in [
            (Version::HTTP_11, true, false, Some("https")),
            (Version::HTTP_2, true, false, Some("https")),
            (Version::HTTP_3, false, false, Some("https")),
            (Version::HTTP_11, false, false, None),
            (Version::HTTP_2, true, true, Some("http")),
        ] {
            let proxy = trusted.then(|| TrustedProxyLayer::with_trusted_proxies(vec![TrustedProxy::Single(peer.ip())]));
            let inner = tower::service_fn(move |request: HttpRequest<s3s::Body>| {
                let info = request.extensions().get::<ClientInfo>();
                assert_eq!(info.and_then(|client| client.forwarded_proto.as_deref()), expected);
                async {
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Response::new(
                        HybridBody::<s3s::Body, Empty<Bytes>>::Rest {
                            rest_body: s3s::Body::empty(),
                        },
                    ))
                }
            });
            let service = rate_limited_external_stack(peer, proxy, tls, RateLimitTestCore::new(inner));
            let request = HttpRequest::builder()
                .uri("/bucket/object")
                .version(version)
                .header("x-forwarded-proto", if trusted { "http" } else { "https" })
                .body(s3s::Body::empty())
                .expect("request");
            assert_eq!(service.oneshot(request).await.expect("response").status(), StatusCode::OK);
        }
    }

    #[tokio::test]
    async fn external_stack_limits_validated_proxy_clients_independently() {
        use crate::server::hybrid::HybridBody;
        use rustfs_trusted_proxies::{
            LegacyTrustedProxyLayer, TrustedProxy, TrustedProxyConfig, TrustedProxyLayer, ValidationMode,
        };
        use tower::ServiceExt;

        let peer: SocketAddr = "192.0.2.100:51000".parse().expect("proxy peer");
        for version in [Version::HTTP_11, Version::HTTP_2, Version::HTTP_3] {
            let proxy_config =
                TrustedProxyConfig::new(vec![TrustedProxy::Single(peer.ip())], ValidationMode::HopByHop, false, 3, false, vec![]);
            let proxy_layer = TrustedProxyLayer::legacy(LegacyTrustedProxyLayer::new(proxy_config, None, true));
            let calls = Arc::new(AtomicUsize::new(0));
            let inner_calls = calls.clone();
            let inner = tower::service_fn(move |request: HttpRequest<s3s::Body>| {
                let info = request.extensions().get::<ClientInfo>().expect("validated client context");
                assert!(info.is_from_trusted_proxy);
                assert_ne!(info.real_ip, peer.ip());
                inner_calls.fetch_add(1, Ordering::SeqCst);
                async {
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Response::new(
                        HybridBody::<s3s::Body, Empty<Bytes>>::Rest {
                            rest_body: s3s::Body::empty(),
                        },
                    ))
                }
            });
            let mut service = rate_limited_external_stack(peer, Some(proxy_layer), false, RateLimitTestCore::new(inner));

            for (client, expected) in [
                ("203.0.113.1", StatusCode::OK),
                ("203.0.113.2", StatusCode::OK),
                ("203.0.113.1", StatusCode::TOO_MANY_REQUESTS),
            ] {
                let request = HttpRequest::builder()
                    .uri("/bucket/object")
                    .version(version)
                    .header("x-forwarded-for", client)
                    .body(s3s::Body::empty())
                    .expect("request");
                let response = service
                    .ready()
                    .await
                    .expect("service ready")
                    .call(request)
                    .await
                    .expect("response");
                assert_eq!(response.status(), expected, "client={client}, version={version:?}");
            }
            assert_eq!(calls.load(Ordering::SeqCst), 2);
        }
    }

    #[test]
    fn peer_transport_close_kind_uses_io_error_sources() {
        #[derive(Debug)]
        struct SourceError(Error);

        impl std::fmt::Display for SourceError {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.fmt(f)
            }
        }

        impl std::error::Error for SourceError {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }

        for (io_kind, expected) in [
            (std::io::ErrorKind::BrokenPipe, "broken_pipe"),
            (std::io::ErrorKind::ConnectionReset, "connection_reset"),
            (std::io::ErrorKind::ConnectionAborted, "connection_aborted"),
        ] {
            let nested = SourceError(Error::new(io_kind, "peer closed"));
            assert_eq!(peer_transport_close_kind(&nested), Some(expected));
        }
        assert_eq!(peer_transport_close_kind(&Error::other("Broken pipe")), None);
        assert_eq!(
            peer_transport_close_kind(&Error::new(std::io::ErrorKind::UnexpectedEof, "stream failed")),
            None
        );
    }

    #[test]
    fn capitalized_hyper_body_write_peer_close_uses_narrow_fallback() {
        let observed = "hyper::Error(BodyWrite, Os { code: 32, kind: BrokenPipe, message: \"Broken pipe\" })";
        assert_eq!(hyper_body_write_close_kind(observed), Some("broken_pipe"));
        assert_eq!(hyper_body_write_close_kind(&observed.to_ascii_lowercase()), Some("broken_pipe"));
        assert_eq!(
            hyper_body_write_close_kind(
                "hyper::Error(BodyWrite, Os { code: 104, kind: ConnectionReset, message: \"Connection reset by peer\" })"
            ),
            Some("connection_reset")
        );
        assert_eq!(
            hyper_body_write_close_kind(
                "hyper::Error(BodyWrite, Os { code: 103, kind: ConnectionAborted, message: \"Software caused connection abort\" })"
            ),
            Some("connection_aborted")
        );
        assert_eq!(hyper_body_write_close_kind("hyper::Error(User, Broken pipe)"), None);
        assert_eq!(hyper_body_write_close_kind("hyper::Error(Parse, Os { kind: BrokenPipe })"), None);
        assert_eq!(
            hyper_body_write_close_kind("hyper::Error(BodyWrite, Os { kind: Other, message: \"Broken pipe\" })"),
            None
        );
        assert_eq!(
            hyper_body_write_close_kind("hyper::Error(BodyWrite, Os { kind: Other, message: \"kind: BrokenPipe\" })"),
            None
        );
    }

    type MetricRow = (
        metrics_util::CompositeKey,
        Option<metrics::Unit>,
        Option<metrics::SharedString>,
        DebugValue,
    );

    /// Baseline constants — reference the authoritative config defaults.
    /// If a config default changes, tests automatically follow.
    mod baseline {
        use rustfs_config::{
            DEFAULT_H2_INITIAL_CONN_WINDOW_SIZE, DEFAULT_H2_INITIAL_STREAM_WINDOW_SIZE, DEFAULT_H2_MAX_FRAME_SIZE,
            DEFAULT_H2_MAX_HEADER_LIST_SIZE, DEFAULT_HTTP1_HEADER_READ_TIMEOUT, DEFAULT_HTTP1_MAX_BUF_SIZE,
        };

        /// Number of middleware layers in the canonical external stack order (see `EXTERNAL_STACK_CENSUS`).
        /// Layers 1-2 are per-connection (`AddExtension`), 3-26 are stateless or conditional
        /// middleware layers retained after T2.12 (`rustfs/backlog#2771`) deleted the five
        /// S3-only s3s patch layers.
        pub const MIDDLEWARE_LAYER_COUNT: usize = 26;

        /// Current HTTP/2 defaults (from rustfs_config).
        pub const H2_INITIAL_STREAM_WINDOW_SIZE: u32 = DEFAULT_H2_INITIAL_STREAM_WINDOW_SIZE;
        pub const H2_INITIAL_CONN_WINDOW_SIZE: u32 = DEFAULT_H2_INITIAL_CONN_WINDOW_SIZE;
        pub const H2_MAX_FRAME_SIZE: u32 = DEFAULT_H2_MAX_FRAME_SIZE;
        pub const H2_MAX_HEADER_LIST_SIZE: u32 = DEFAULT_H2_MAX_HEADER_LIST_SIZE;

        /// Current HTTP/1.1 defaults (from rustfs_config).
        pub const HTTP1_HEADER_READ_TIMEOUT_SECS: u64 = DEFAULT_HTTP1_HEADER_READ_TIMEOUT;
        pub const HTTP1_MAX_BUF_SIZE: usize = DEFAULT_HTTP1_MAX_BUF_SIZE;

        /// Post-accept socket syscalls after T03 optimization.
        /// Linux: 1 (TCP_QUICKACK only). Other platforms: 0.
        #[cfg(target_os = "linux")]
        pub const POST_ACCEPT_SYSCALL_COUNT_LINUX: usize = 1;
        #[cfg(not(target_os = "linux"))]
        pub const POST_ACCEPT_SYSCALL_COUNT_OTHER: usize = 0;
    }

    #[test]
    fn test_baseline_h2_constants() {
        use rustfs_config::{
            DEFAULT_H2_INITIAL_CONN_WINDOW_SIZE, DEFAULT_H2_INITIAL_STREAM_WINDOW_SIZE, DEFAULT_H2_MAX_FRAME_SIZE,
            DEFAULT_H2_MAX_HEADER_LIST_SIZE,
        };
        assert_eq!(baseline::H2_INITIAL_STREAM_WINDOW_SIZE, DEFAULT_H2_INITIAL_STREAM_WINDOW_SIZE);
        assert_eq!(baseline::H2_INITIAL_CONN_WINDOW_SIZE, DEFAULT_H2_INITIAL_CONN_WINDOW_SIZE);
        assert_eq!(baseline::H2_MAX_FRAME_SIZE, DEFAULT_H2_MAX_FRAME_SIZE);
        assert_eq!(baseline::H2_MAX_HEADER_LIST_SIZE, DEFAULT_H2_MAX_HEADER_LIST_SIZE);
    }

    #[test]
    fn test_baseline_http1_constants() {
        use rustfs_config::{DEFAULT_HTTP1_HEADER_READ_TIMEOUT, DEFAULT_HTTP1_MAX_BUF_SIZE};
        assert_eq!(baseline::HTTP1_HEADER_READ_TIMEOUT_SECS, DEFAULT_HTTP1_HEADER_READ_TIMEOUT);
        assert_eq!(baseline::HTTP1_MAX_BUF_SIZE, DEFAULT_HTTP1_MAX_BUF_SIZE);
    }

    #[test]
    fn http_trace_span_is_empty_when_info_is_disabled() {
        let subscriber = tracing_subscriber::fmt().with_max_level(Level::ERROR).finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        let request = HttpRequest::builder()
            .method(Method::GET)
            .uri("/bucket/object.txt")
            .body(())
            .expect("request");

        let span = make_http_trace_span(&request);

        assert!(span.is_disabled());
    }

    #[test]
    fn console_api_prefix_layer_is_mounted_only_on_console_listener() {
        const CHILD_ENV: &str = "RUSTFS_TEST_CONSOLE_API_PREFIX_GATING_PROCESS";
        if std::env::var_os(CHILD_ENV).is_none() {
            let output = std::process::Command::new(std::env::current_exe().expect("current test executable"))
                .args(["console_api_prefix_layer_is_mounted_only_on_console_listener", "--nocapture"])
                .env(CHILD_ENV, "1")
                .env(rustfs_config::ENV_RUSTFS_CONSOLE_API_PREFIX, "/tools/rustfs/api")
                .env_remove(rustfs_config::ENV_RUSTFS_CONSOLE_PREFIX)
                .output()
                .expect("run isolated console API prefix gating test");
            assert!(
                output.status.success(),
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        crate::server::init_console_prefix().expect("console API prefix initializes");
        assert!(crate::server::console_api_prefix().is_some());
        assert!(
            super::console_api_prefix_layer(true).is_some(),
            "the Console listener must install ApiPrefixLayer when configured"
        );
        assert!(
            super::console_api_prefix_layer(false).is_none(),
            "the S3 listener must never install ApiPrefixLayer"
        );
    }

    #[test]
    fn test_baseline_middleware_count() {
        assert_eq!(baseline::MIDDLEWARE_LAYER_COUNT, 26);
        assert_eq!(baseline::MIDDLEWARE_LAYER_COUNT, EXTERNAL_STACK_CENSUS.len());
    }

    #[test]
    fn test_baseline_post_accept_syscall_count() {
        #[cfg(target_os = "linux")]
        assert_eq!(baseline::POST_ACCEPT_SYSCALL_COUNT_LINUX, 1);
        #[cfg(not(target_os = "linux"))]
        assert_eq!(baseline::POST_ACCEPT_SYSCALL_COUNT_OTHER, 0);
    }

    #[test]
    fn test_headermap_carrier_new() {
        let headers = HeaderMap::new();
        let carrier = HeaderMapCarrier::new(&headers);
        assert_eq!(carrier.keys().len(), 0);
    }

    #[test]
    fn test_headermap_carrier_get() {
        let mut headers = HeaderMap::new();
        headers.insert("user-agent", "test-agent".parse().unwrap());
        headers.insert("x-request-id", "12345".parse().unwrap());

        let carrier = HeaderMapCarrier::new(&headers);

        assert_eq!(carrier.get("user-agent"), Some("test-agent"));
        assert_eq!(carrier.get("x-request-id"), Some("12345"));
        assert_eq!(carrier.get("content-type"), None);
    }

    #[test]
    fn test_headermap_carrier_keys() {
        let mut headers = HeaderMap::new();
        headers.insert("user-agent", "test-agent".parse().unwrap());
        headers.insert("content-type", "application/json".parse().unwrap());

        let carrier = HeaderMapCarrier::new(&headers);
        let keys = carrier.keys();

        assert_eq!(keys.len(), 2);
        assert!(keys.contains(&"user-agent"));
        assert!(keys.contains(&"content-type"));
    }

    #[test]
    fn test_http_metric_names_and_labels_use_snake_case() {
        let metric_names = [
            METRIC_HTTP_SERVER_REQUESTS_TOTAL,
            METRIC_HTTP_SERVER_FAILURES_TOTAL,
            METRIC_HTTP_SERVER_ACTIVE_REQUESTS,
            METRIC_HTTP_SERVER_REQUEST_DURATION_SECONDS,
            METRIC_HTTP_SERVER_REQUEST_BODY_BYTES_TOTAL,
            METRIC_HTTP_SERVER_REQUEST_BODY_SIZE_BYTES,
            METRIC_HTTP_SERVER_RESPONSE_BODY_BYTES_TOTAL,
            METRIC_HTTP_SERVER_RESPONSE_BODY_SIZE_BYTES,
            METRIC_HTTP_SERVER_EARLY_RESPONSE_BODY_DRAINS_TOTAL,
        ];

        for metric_name in metric_names {
            assert!(metric_name.starts_with("rustfs_"));
            assert!(!metric_name.contains('.'));
        }

        assert_eq!(LABEL_HTTP_METHOD, "method");
        assert_eq!(LABEL_HTTP_STATUS_CLASS, "status_class");
        assert_eq!(LABEL_HTTP_BODY_DRAIN_RESULT, "result");
    }

    #[test]
    fn cached_http_metric_indexes_match_public_labels() {
        for (method, expected_index) in [
            (Method::GET, HTTP_METHOD_GET_INDEX),
            (Method::PUT, HTTP_METHOD_PUT_INDEX),
            (Method::POST, HTTP_METHOD_POST_INDEX),
            (Method::DELETE, HTTP_METHOD_DELETE_INDEX),
            (Method::HEAD, HTTP_METHOD_HEAD_INDEX),
            (Method::OPTIONS, HTTP_METHOD_OPTIONS_INDEX),
            (Method::PATCH, HTTP_METHOD_PATCH_INDEX),
            (Method::CONNECT, HTTP_METHOD_CONNECT_INDEX),
            (Method::TRACE, HTTP_METHOD_TRACE_INDEX),
        ] {
            assert_eq!(http_method_index(&method), expected_index);
            assert_eq!(HTTP_METHOD_LABELS[expected_index], method.as_str());
        }
        let custom_method = Method::from_bytes(b"PURGE").expect("custom method should parse");
        assert_eq!(http_method_index(&custom_method), HTTP_METHOD_OTHER_INDEX);
        assert_eq!(HTTP_METHOD_LABELS[HTTP_METHOD_OTHER_INDEX], "OTHER");

        for (status, expected_index, expected_label) in [
            (StatusCode::CONTINUE, 0, "1xx"),
            (StatusCode::OK, 1, "2xx"),
            (StatusCode::FOUND, 2, "3xx"),
            (StatusCode::NOT_FOUND, 3, "4xx"),
            (StatusCode::INTERNAL_SERVER_ERROR, 4, "5xx"),
        ] {
            assert_eq!(status_class_index(status), expected_index);
            assert_eq!(HTTP_STATUS_CLASS_LABELS[expected_index], expected_label);
        }
        let unknown_status = StatusCode::from_u16(700).expect("extension status should parse");
        assert_eq!(status_class_index(unknown_status), HTTP_STATUS_UNKNOWN_INDEX);
        assert_eq!(HTTP_STATUS_CLASS_LABELS[HTTP_STATUS_UNKNOWN_INDEX], "unknown");
    }

    struct TrackedRequestBody {
        receiver: mpsc::UnboundedReceiver<Bytes>,
        bytes_polled: Arc<AtomicUsize>,
        dropped: Arc<AtomicBool>,
    }

    impl http_body::Body for TrackedRequestBody {
        type Data = Bytes;
        type Error = Infallible;

        fn is_end_stream(&self) -> bool {
            self.receiver.is_closed() && self.receiver.is_empty()
        }

        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<std::result::Result<Frame<Self::Data>, Self::Error>>> {
            match self.receiver.poll_recv(cx) {
                Poll::Ready(Some(bytes)) => {
                    self.bytes_polled.fetch_add(bytes.len(), Ordering::Relaxed);
                    Poll::Ready(Some(Ok(Frame::data(bytes))))
                }
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            }
        }
    }

    impl Drop for TrackedRequestBody {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Release);
        }
    }

    fn tracked_request_body() -> (mpsc::UnboundedSender<Bytes>, TrackedRequestBody, Arc<AtomicUsize>, Arc<AtomicBool>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        let bytes_polled = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));
        (
            sender,
            TrackedRequestBody {
                receiver,
                bytes_polled: Arc::clone(&bytes_polled),
                dropped: Arc::clone(&dropped),
            },
            bytes_polled,
            dropped,
        )
    }

    #[derive(Clone, Copy)]
    struct ConsumeRequestBodyService;

    impl<B> Service<HttpRequest<B>> for ConsumeRequestBodyService
    where
        B: http_body::Body<Data = Bytes> + Send + 'static,
        B::Error: Send + 'static,
    {
        type Response = Response<Empty<Bytes>>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: HttpRequest<B>) -> Self::Future {
            Box::pin(async move {
                let mut body = Box::pin(req.into_body());
                while let Some(frame) = std::future::poll_fn(|cx| body.as_mut().poll_frame(cx)).await {
                    let _ = frame;
                }
                Ok(Response::new(Empty::new()))
            })
        }
    }

    #[derive(Clone, Copy)]
    struct RejectWithoutReadingBodyService;

    impl<B> Service<HttpRequest<B>> for RejectWithoutReadingBodyService {
        type Response = Response<Empty<Bytes>>;
        type Error = Infallible;
        type Future = Ready<std::result::Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: HttpRequest<B>) -> Self::Future {
            std::future::ready(Ok(Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .body(Empty::new())
                .expect("response")))
        }
    }

    #[derive(Clone, Copy)]
    struct ReadOneFrameThenRejectService;

    impl<B> Service<HttpRequest<B>> for ReadOneFrameThenRejectService
    where
        B: http_body::Body<Data = Bytes> + Send + 'static,
        B::Error: Send + 'static,
    {
        type Response = Response<Empty<Bytes>>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: HttpRequest<B>) -> Self::Future {
            Box::pin(async move {
                let mut body = Box::pin(req.into_body());
                let Some(Ok(frame)) = std::future::poll_fn(|cx| body.as_mut().poll_frame(cx)).await else {
                    panic!("the request must deliver a body frame before the early response");
                };
                assert!(
                    frame.into_data().is_ok_and(|bytes| !bytes.is_empty()),
                    "the early response must follow a non-empty body frame"
                );
                drop(body);
                Ok(Response::builder()
                    .status(StatusCode::SERVICE_UNAVAILABLE)
                    .body(Empty::new())
                    .expect("response"))
            })
        }
    }

    struct TransformCountingBody<B> {
        inner: B,
        polls: Arc<AtomicUsize>,
    }

    impl<B> http_body::Body for TransformCountingBody<B>
    where
        B: http_body::Body<Data = Bytes> + Unpin,
    {
        type Data = Bytes;
        type Error = B::Error;

        fn is_end_stream(&self) -> bool {
            self.inner.is_end_stream()
        }

        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<std::result::Result<Frame<Self::Data>, Self::Error>>> {
            self.polls.fetch_add(1, Ordering::Relaxed);
            Pin::new(&mut self.inner).poll_frame(cx)
        }

        fn size_hint(&self) -> http_body::SizeHint {
            self.inner.size_hint()
        }
    }

    #[derive(Clone)]
    struct TransformThenRejectService {
        transformed_polls: Arc<AtomicUsize>,
    }

    impl<B> Service<HttpRequest<B>> for TransformThenRejectService
    where
        B: http_body::Body<Data = Bytes> + Unpin,
    {
        type Response = Response<Empty<Bytes>>;
        type Error = Infallible;
        type Future = Ready<std::result::Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: HttpRequest<B>) -> Self::Future {
            let transformed = TransformCountingBody {
                inner: req.into_body(),
                polls: Arc::clone(&self.transformed_polls),
            };
            drop(transformed);
            std::future::ready(Ok(Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .body(Empty::new())
                .expect("response")))
        }
    }

    #[tokio::test]
    async fn early_response_body_service_leaves_fully_consumed_http1_body_reusable() {
        let (sender, body, bytes_polled, dropped) = tracked_request_body();
        sender.send(Bytes::from_static(b"payload")).expect("body receiver");
        drop(sender);
        let request = HttpRequest::builder().version(Version::HTTP_11).body(body).expect("request");
        let mut service = EarlyResponseBodyService::new(ConsumeRequestBodyService, Duration::from_secs(1));

        let response = service.call(request).await.expect("response");

        assert_eq!(bytes_polled.load(Ordering::Relaxed), 7);
        assert!(dropped.load(Ordering::Acquire));
        assert!(response.headers().get(CONNECTION).is_none());
    }

    #[tokio::test]
    async fn early_response_body_service_drains_abandoned_http1_body_and_closes_connection() {
        let (sender, body, bytes_polled, dropped) = tracked_request_body();
        let request = HttpRequest::builder().version(Version::HTTP_11).body(body).expect("request");
        let mut service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_secs(1));

        let response = service.call(request).await.expect("response");
        assert_eq!(response.headers().get(CONNECTION), Some(&HeaderValue::from_static("close")));

        sender.send(Bytes::from_static(b"payload")).expect("drain receiver");
        drop(sender);
        tokio::time::timeout(Duration::from_secs(1), async {
            while !dropped.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("abandoned body drain should finish");
        assert_eq!(bytes_polled.load(Ordering::Relaxed), 7);
    }

    #[tokio::test]
    async fn early_response_body_drain_bypasses_downstream_transforms() {
        let (sender, body, raw_bytes_polled, dropped) = tracked_request_body();
        let transformed_polls = Arc::new(AtomicUsize::new(0));
        let request = HttpRequest::builder().version(Version::HTTP_11).body(body).expect("request");
        let inner = TransformThenRejectService {
            transformed_polls: Arc::clone(&transformed_polls),
        };
        let mut service = EarlyResponseBodyService::new(inner, Duration::from_secs(1));

        let response = service.call(request).await.expect("response");
        assert_eq!(response.headers().get(CONNECTION), Some(&HeaderValue::from_static("close")));
        sender.send(Bytes::from_static(b"payload")).expect("drain receiver");
        drop(sender);
        tokio::time::timeout(Duration::from_secs(1), async {
            while !dropped.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("raw body drain should finish");

        assert_eq!(raw_bytes_polled.load(Ordering::Relaxed), 7);
        assert_eq!(transformed_polls.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn early_response_body_service_keeps_http2_stream_cancellation_semantics() {
        let (sender, body, bytes_polled, dropped) = tracked_request_body();
        let request = HttpRequest::builder().version(Version::HTTP_2).body(body).expect("request");
        let mut service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_secs(1));

        let response = service.call(request).await.expect("response");

        assert!(response.headers().get(CONNECTION).is_none());
        assert!(dropped.load(Ordering::Acquire));
        assert!(sender.send(Bytes::from_static(b"payload")).is_err());
        assert_eq!(bytes_polled.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn early_response_body_service_closes_http1_empty_expect_continue_request() {
        for expect_header in ["100-continue", "100-CONTINUE", " foo , 100-continue "] {
            let request = HttpRequest::builder()
                .method(Method::PUT)
                .uri("/bucket/empty")
                .version(Version::HTTP_11)
                .header(http::header::EXPECT, expect_header)
                .body(http_body_util::Empty::<Bytes>::new())
                .expect("request");
            let mut service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_secs(1));

            let response = service.call(request).await.expect("response");
            assert_eq!(
                response.headers().get(CONNECTION),
                Some(&HeaderValue::from_static("close")),
                "HTTP/1.1 empty-body Expect: 100-continue ({expect_header}) must close connection"
            );
        }
    }

    #[tokio::test]
    async fn early_response_body_service_keeps_http1_empty_request_without_expect_reusable() {
        let request = HttpRequest::builder()
            .method(Method::PUT)
            .uri("/bucket/empty")
            .version(Version::HTTP_11)
            .body(http_body_util::Empty::<Bytes>::new())
            .expect("request");
        let mut service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_secs(1));

        let response = service.call(request).await.expect("response");
        assert!(response.headers().get(CONNECTION).is_none());
    }

    #[tokio::test]
    async fn early_response_body_service_keeps_http2_empty_expect_continue_without_connection_close() {
        let request = HttpRequest::builder()
            .method(Method::PUT)
            .uri("/bucket/empty")
            .version(Version::HTTP_2)
            .header(http::header::EXPECT, "100-continue")
            .body(http_body_util::Empty::<Bytes>::new())
            .expect("request");
        let mut service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_secs(1));

        let response = service.call(request).await.expect("response");
        assert!(response.headers().get(CONNECTION).is_none());
    }

    mod conditional_object_http {
        use super::*;
        use crate::app::storage_api::object_usecase::{StorageObjectInfo, check_preconditions};
        use crate::server::hybrid::HybridBody;

        #[derive(Clone)]
        struct ConditionalObjectS3 {
            calls: Arc<AtomicUsize>,
        }

        #[derive(Debug)]
        struct FixtureTransportError(String);

        impl std::fmt::Display for FixtureTransportError {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str(&self.0)
            }
        }

        impl std::error::Error for FixtureTransportError {}

        type HttpConditionCase<'a> = (&'a str, &'a [(&'a str, &'a str)], StatusCode, bool);

        impl<'a> From<Box<dyn std::error::Error + Send + Sync + 'a>> for FixtureTransportError {
            fn from(error: Box<dyn std::error::Error + Send + Sync + 'a>) -> Self {
                Self(error.to_string())
            }
        }

        fn object_info() -> StorageObjectInfo {
            StorageObjectInfo {
                etag: Some("abc".to_owned()),
                mod_time: Some(time::OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("fixture timestamp")),
                user_defined: HashMap::from([("cache-control".to_owned(), "max-age=60".to_owned())]).into(),
                ..Default::default()
            }
        }

        #[async_trait::async_trait]
        impl s3s::S3 for ConditionalObjectS3 {
            async fn get_object(
                &self,
                req: s3s::S3Request<s3s::dto::GetObjectInput>,
            ) -> s3s::S3Result<s3s::S3Response<s3s::dto::GetObjectOutput>> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                assert_eq!(req.input.bucket, "bucket");
                assert_eq!(req.input.key, "object");
                assert_eq!(req.input.if_match.is_some(), req.headers.contains_key(http::header::IF_MATCH));
                assert_eq!(req.input.if_none_match.is_some(), req.headers.contains_key(http::header::IF_NONE_MATCH));
                check_preconditions(&req.headers, &object_info()).map_err(crate::error::legacy_error_for_test)?;
                Ok(s3s::S3Response::new(s3s::dto::GetObjectOutput {
                    body: Some(s3s::dto::StreamingBlob::from_bytes(Bytes::from_static(b"payload"))),
                    content_length: Some(7),
                    e_tag: Some(s3s::dto::ETag::Strong("abc".to_owned())),
                    ..Default::default()
                }))
            }

            async fn head_object(
                &self,
                req: s3s::S3Request<s3s::dto::HeadObjectInput>,
            ) -> s3s::S3Result<s3s::S3Response<s3s::dto::HeadObjectOutput>> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                assert_eq!(req.input.bucket, "bucket");
                assert_eq!(req.input.key, "object");
                assert_eq!(req.input.if_match.is_some(), req.headers.contains_key(http::header::IF_MATCH));
                assert_eq!(req.input.if_none_match.is_some(), req.headers.contains_key(http::header::IF_NONE_MATCH));
                check_preconditions(&req.headers, &object_info()).map_err(crate::error::legacy_error_for_test)?;
                Ok(s3s::S3Response::new(s3s::dto::HeadObjectOutput {
                    content_length: Some(7),
                    e_tag: Some(s3s::dto::ETag::Strong("abc".to_owned())),
                    ..Default::default()
                }))
            }
        }

        #[tokio::test]
        async fn conditional_get_head_http1_http2_parse_headers_and_apply_precedence() {
            let cases: &[HttpConditionCase<'_>] = &[
                ("strong list", &[("if-none-match", "\"other\", \"abc\"")], StatusCode::NOT_MODIFIED, true),
                ("weak list", &[("if-none-match", "\"other\", W/\"abc\"")], StatusCode::NOT_MODIFIED, true),
                ("weak tag", &[("if-none-match", "W/\"abc\"")], StatusCode::NOT_MODIFIED, true),
                ("wildcard", &[("if-none-match", "*")], StatusCode::NOT_MODIFIED, true),
                ("strong match list", &[("if-match", "\"other\", \"abc\"")], StatusCode::OK, true),
                ("weak match fails", &[("if-match", "W/\"abc\"")], StatusCode::PRECONDITION_FAILED, true),
                ("wildcard match", &[("if-match", "*")], StatusCode::OK, true),
                (
                    "If-Match precedes matching If-None-Match",
                    &[("if-match", "\"other\""), ("if-none-match", "\"abc\"")],
                    StatusCode::PRECONDITION_FAILED,
                    true,
                ),
                (
                    "matching If-Match does not suppress If-None-Match",
                    &[("if-match", "\"abc\""), ("if-none-match", "W/\"abc\"")],
                    StatusCode::NOT_MODIFIED,
                    true,
                ),
                (
                    "If-Match suppresses If-Unmodified-Since",
                    &[
                        ("if-match", "\"abc\""),
                        ("if-unmodified-since", "Tue, 14 Nov 2023 22:13:19 GMT"),
                    ],
                    StatusCode::OK,
                    true,
                ),
                (
                    "If-None-Match suppresses If-Modified-Since",
                    &[
                        ("if-none-match", "\"other\""),
                        ("if-modified-since", "Tue, 14 Nov 2023 22:13:21 GMT"),
                    ],
                    StatusCode::OK,
                    true,
                ),
                (
                    "If-Unmodified-Since precedes wildcard If-None-Match",
                    &[
                        ("if-unmodified-since", "Tue, 14 Nov 2023 22:13:19 GMT"),
                        ("if-none-match", "*"),
                    ],
                    StatusCode::PRECONDITION_FAILED,
                    true,
                ),
                (
                    "date matches at same second",
                    &[("if-modified-since", "Tue, 14 Nov 2023 22:13:20 GMT")],
                    StatusCode::NOT_MODIFIED,
                    true,
                ),
                ("unmatched list", &[("if-none-match", "\"other\", W/\"different\"")], StatusCode::OK, true),
                (
                    "empty list member is allowed",
                    &[("if-none-match", "\"other\", , \"abc\"")],
                    StatusCode::NOT_MODIFIED,
                    true,
                ),
                // s3s accepts these quoted fields; the canonical matcher must validate every member.
                (
                    "adjacent tags cannot validate cache",
                    &[("if-none-match", "\"other\"\"abc\"")],
                    StatusCode::OK,
                    true,
                ),
                (
                    "adjacent tags cannot satisfy If-Match",
                    &[("if-match", "\"other\"\"abc\"")],
                    StatusCode::PRECONDITION_FAILED,
                    true,
                ),
                (
                    "matching prefix with trailing garbage",
                    &[("if-none-match", "\"abc\"garbage\"")],
                    StatusCode::OK,
                    true,
                ),
                (
                    "matching prefix cannot satisfy If-Match",
                    &[("if-match", "\"abc\"garbage\"")],
                    StatusCode::PRECONDITION_FAILED,
                    true,
                ),
                (
                    "matching first tag with malformed later member",
                    &[("if-none-match", "\"abc\", \"other\"\"different\"")],
                    StatusCode::OK,
                    true,
                ),
                (
                    "If-Match validates malformed later member",
                    &[("if-match", "\"abc\", \"other\"\"different\"")],
                    StatusCode::PRECONDITION_FAILED,
                    true,
                ),
                // These existing s3s parse boundaries reject the request before the handler.
                ("malformed ETag", &[("if-none-match", "\"abc")], StatusCode::BAD_REQUEST, false),
                ("invalid date", &[("if-modified-since", "not-a-date")], StatusCode::BAD_REQUEST, false),
                (
                    "obsolete date",
                    &[("if-modified-since", "Tuesday, 14-Nov-23 22:13:20 GMT")],
                    StatusCode::BAD_REQUEST,
                    false,
                ),
                (
                    "duplicate condition",
                    &[("if-none-match", "\"other\""), ("if-none-match", "\"abc\"")],
                    StatusCode::BAD_REQUEST,
                    false,
                ),
            ];
            for http2 in [false, true] {
                for method in [Method::GET, Method::HEAD] {
                    for (name, headers, expected_status, reaches_handler) in cases {
                        let calls = Arc::new(AtomicUsize::new(0));
                        let inner = S3ServiceBuilder::new(ConditionalObjectS3 {
                            calls: Arc::clone(&calls),
                        })
                        .build();
                        let service = ServiceBuilder::new()
                            .layer(BodylessStatusFixLayer)
                            .layer(HeadRequestBodyFixLayer)
                            .map_response(|response: Response<s3s::Body>| {
                                response.map(|rest_body| HybridBody::<s3s::Body, Empty<Bytes>>::Rest { rest_body })
                            })
                            .map_err(|error: s3s::HttpError| FixtureTransportError(error.to_string()))
                            .service(inner);
                        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
                        let server = tokio::spawn(async move {
                            let service = TowerToHyperService::new(service);
                            if http2 {
                                hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                                    .serve_connection(TokioIo::new(server_io), service)
                                    .await
                                    .expect("HTTP/2 server");
                            } else {
                                hyper::server::conn::http1::Builder::new()
                                    .serve_connection(TokioIo::new(server_io), service)
                                    .await
                                    .expect("HTTP/1 server");
                            }
                        });
                        let mut request = HttpRequest::builder()
                            .method(method.clone())
                            .uri("http://localhost/bucket/object");
                        for (header, value) in *headers {
                            request = request.header(*header, *value);
                        }
                        let request = request.body(Empty::<Bytes>::new()).expect("conditional request");
                        let (response, client) = if http2 {
                            let (mut sender, connection) =
                                hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(client_io))
                                    .await
                                    .expect("HTTP/2 handshake");
                            let client = tokio::spawn(async move {
                                connection.await.expect("HTTP/2 client");
                            });
                            let response = tokio::time::timeout(Duration::from_secs(5), sender.send_request(request))
                                .await
                                .expect("HTTP/2 response deadline")
                                .expect("HTTP/2 response");
                            (response, client)
                        } else {
                            let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(client_io))
                                .await
                                .expect("HTTP/1 handshake");
                            let client = tokio::spawn(async move {
                                connection.await.expect("HTTP/1 client");
                            });
                            let response = tokio::time::timeout(Duration::from_secs(5), sender.send_request(request))
                                .await
                                .expect("HTTP/1 response deadline")
                                .expect("HTTP/1 response");
                            (response, client)
                        };
                        assert_eq!(response.status(), *expected_status, "{name}: {method}, HTTP/2={http2}");
                        assert_eq!(calls.load(Ordering::Relaxed), usize::from(*reaches_handler), "{name}: parser routing");
                        if *expected_status == StatusCode::NOT_MODIFIED {
                            assert_eq!(response.headers()[http::header::ETAG], "\"abc\"", "{name}");
                            assert_eq!(response.headers()[http::header::CACHE_CONTROL], "max-age=60", "{name}");
                            assert!(response.headers().contains_key(http::header::LAST_MODIFIED), "{name}");
                            assert!(response.headers().contains_key(http::header::DATE), "{name}");
                            assert!(!response.headers().contains_key(CONTENT_LENGTH), "{name}");
                            assert!(!response.headers().contains_key(http::header::TRANSFER_ENCODING), "{name}");
                        }
                        let bytes = tokio::time::timeout(Duration::from_secs(5), response.into_body().collect())
                            .await
                            .expect("body deadline")
                            .expect("response body")
                            .to_bytes();
                        if method == Method::HEAD || *expected_status == StatusCode::NOT_MODIFIED {
                            assert!(bytes.is_empty(), "{name}: {method}, HTTP/2={http2}");
                        } else if *expected_status == StatusCode::OK {
                            assert_eq!(&bytes[..], b"payload", "{name}");
                        } else if *expected_status == StatusCode::PRECONDITION_FAILED {
                            assert!(String::from_utf8_lossy(&bytes).contains("<Code>PreconditionFailed</Code>"), "{name}");
                        }
                        client.abort();
                        server.abort();
                    }
                }
            }
        }
    }

    /// UploadPart reading its whole body, as RustFS's handler reads one; HeadBucket answers at once.
    struct UploadPartReader;

    impl rustfs_gateway::Handler<rustfs_gateway::dto::UploadPart> for UploadPartReader {
        async fn call(
            &self,
            request: rustfs_gateway::Req<rustfs_gateway::dto::UploadPart>,
        ) -> rustfs_gateway::HandlerResult<rustfs_gateway::dto::UploadPart> {
            use futures::StreamExt;
            use tokio_util::io::StreamReader;

            let body = request.into_input().body.expect("upload body").into_body();
            let (chunks, _) = crate::app::object::BodyChunks::with_trailers(body, None);
            let mut reader = StreamReader::new(chunks.map(|item| item.map_err(std::io::Error::other)));
            reader
                .read_to_end(&mut Vec::new())
                .await
                .map_err(|error| crate::server::gateway_handlers::handler_error(crate::error::ApiError::from(error).into()))?;
            Ok(rustfs_gateway::Resp::new(Default::default()))
        }
    }

    impl rustfs_gateway::Handler<rustfs_gateway::dto::HeadBucket> for UploadPartReader {
        async fn call(
            &self,
            _request: rustfs_gateway::Req<rustfs_gateway::dto::HeadBucket>,
        ) -> rustfs_gateway::HandlerResult<rustfs_gateway::dto::HeadBucket> {
            Ok(rustfs_gateway::Resp::new(Default::default()))
        }
    }

    /// The gateway stack as production configures it, with `timeout` as its request-body idle
    /// bound, serving [`UploadPartReader`] to every caller behind the host's early-response drain.
    fn upload_part_timeout_edge(timeout: Duration, drain_timeout: Duration) -> EarlyResponseBodyService<GatewayEdgeService> {
        let handler = Arc::new(UploadPartReader);
        let stack = GatewayStack::assemble_serving(
            GatewayAssembly {
                server_ctx: ServerContextSlot::new(),
                root_access_key: "rustfsgatewayroot".to_owned(),
                root_secret_key: "rustfs-gateway-root-secret".to_owned(),
                region: None,
                server_domains: Vec::new(),
                console_origin: false,
                body_read_timeout: timeout,
                keystone_auth: None,
            },
            |builder| {
                builder
                    .register::<rustfs_gateway::dto::UploadPart, _>(Arc::clone(&handler))
                    .register::<rustfs_gateway::dto::HeadBucket, _>(handler)
            },
        )
        .expect("the gateway stack assembles");
        EarlyResponseBodyService::new(GatewayEdgeService(stack), drain_timeout)
    }

    // Real time: the gateway times a request body out on its own clock, which a paused tokio
    // clock does not drive.
    #[tokio::test]
    async fn upload_part_timeout_preserves_http1_drain_and_http2_stream_drop() {
        for version in [Version::HTTP_11, Version::HTTP_2] {
            let (sender, body, bytes_polled, dropped) = tracked_request_body();
            let request = HttpRequest::builder()
                .version(version)
                .method(Method::PUT)
                .uri("/bucket/object?partNumber=1&uploadId=upload")
                .header(http::header::HOST, "localhost")
                .header(CONTENT_LENGTH, "1024")
                .body(body)
                .expect("upload request");
            let mut service = upload_part_timeout_edge(Duration::from_millis(200), Duration::from_secs(30));
            let mut call = Box::pin(service.call(request));
            assert!(futures::poll!(call.as_mut()).is_pending());
            let response = tokio::time::timeout(Duration::from_secs(5), call)
                .await
                .expect("the stalled body times out")
                .expect("timeout response");
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(response.headers().get(CONNECTION).is_some(), version == Version::HTTP_11);
            let xml = response.into_body().collect().await.expect("timeout XML").to_bytes();
            let xml = String::from_utf8_lossy(&xml);
            assert!(xml.contains("<Code>RequestTimeout</Code>"), "{xml}");
            if version == Version::HTTP_11 {
                assert!(
                    !dropped.load(Ordering::Acquire),
                    "synthetic errors must retain the unfinished raw transport"
                );
                sender
                    .send(Bytes::from_static(b"late payload"))
                    .expect("native drain receiver");
                drop(sender);
                tokio::task::yield_now().await;
                assert_eq!(bytes_polled.load(Ordering::Relaxed), 12);
            } else {
                assert!(sender.is_closed(), "HTTP/2 must drop only the failed body");
                assert_eq!(bytes_polled.load(Ordering::Relaxed), 0);
            }
            assert!(dropped.load(Ordering::Acquire));
        }
    }

    #[tokio::test]
    async fn upload_part_timeout_leaves_other_http2_streams_usable() {
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let service = upload_part_timeout_edge(Duration::from_millis(500), Duration::from_secs(1));
        let server = tokio::spawn(async move {
            hyper::server::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new())
                .serve_connection(TokioIo::new(server_io), TowerToHyperService::new(service))
                .await
        });
        let (mut client, connection) = hyper::client::conn::http2::handshake::<_, _, TrackedRequestBody>(
            hyper_util::rt::TokioExecutor::new(),
            TokioIo::new(client_io),
        )
        .await
        .expect("HTTP/2 handshake");
        let connection = tokio::spawn(connection);
        let (_sender, body, _, _) = tracked_request_body();
        let stalled = client.send_request(
            HttpRequest::builder()
                .method(Method::PUT)
                .uri("http://localhost/bucket/object?partNumber=1&uploadId=upload")
                .header(CONTENT_LENGTH, "1024")
                .body(body)
                .expect("stalled request"),
        );

        client.ready().await.expect("same connection remains ready");
        let (sender, body, _, _) = tracked_request_body();
        drop(sender);
        let response = client
            .send_request(
                HttpRequest::builder()
                    .method(Method::HEAD)
                    .uri("http://localhost/bucket")
                    .body(body)
                    .expect("healthy stream"),
            )
            .await
            .expect("healthy response");
        assert_eq!(response.status(), StatusCode::OK);
        assert!(!response.headers().contains_key(CONNECTION));
        response.into_body().collect().await.expect("healthy stream completes");
        let response = tokio::time::timeout(Duration::from_secs(5), stalled)
            .await
            .expect("stream timeout")
            .expect("S3 response");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let xml = response.into_body().collect().await.expect("timeout body").to_bytes();
        let xml = String::from_utf8_lossy(&xml);
        assert!(xml.contains("<Code>RequestTimeout</Code>"), "{xml}");
        client.ready().await.expect("connection after failed stream");
        let (sender, body, _, _) = tracked_request_body();
        drop(sender);
        let response = client
            .send_request(
                HttpRequest::builder()
                    .method(Method::HEAD)
                    .uri("http://localhost/bucket")
                    .body(body)
                    .expect("later stream"),
            )
            .await
            .expect("later response");
        assert_eq!(response.status(), StatusCode::OK);
        drop(client);
        connection.abort();
        server.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn early_response_body_drain_releases_stalled_body_after_idle_timeout() {
        let (_sender, body, _bytes_polled, dropped) = tracked_request_body();
        let request = HttpRequest::builder().version(Version::HTTP_11).body(body).expect("request");
        let mut service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_secs(10));

        let response = service.call(request).await.expect("response");
        assert_eq!(response.headers().get(CONNECTION), Some(&HeaderValue::from_static("close")));
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(11)).await;
        tokio::task::yield_now().await;

        assert!(dropped.load(Ordering::Acquire));
    }

    /// A body the gateway stack refuses unread is drained by `EarlyResponseBodyService` under the
    /// configured idle bound, and zero leaves that drain unbounded.
    #[tokio::test(start_paused = true)]
    async fn gateway_rejected_http1_body_uses_the_configured_drain_timeout() {
        for timeout in [Duration::from_secs(1), Duration::ZERO] {
            let stack = GatewayStack::assemble(GatewayAssembly {
                server_ctx: ServerContextSlot::new(),
                root_access_key: "rustfsgatewayroot".to_owned(),
                root_secret_key: "rustfs-gateway-root-secret".to_owned(),
                region: None,
                server_domains: Vec::new(),
                console_origin: false,
                body_read_timeout: timeout,
                keystone_auth: None,
            })
            .expect("the gateway stack assembles");
            let mut service = EarlyResponseBodyService::new(GatewayEdgeService(stack), timeout);
            let (_sender, body, _bytes_polled, dropped) = tracked_request_body();
            let request = HttpRequest::builder()
                .method(Method::PUT)
                .uri("/bucket/object")
                .version(Version::HTTP_11)
                .header(http::header::HOST, "localhost")
                .header(http::header::AUTHORIZATION, "invalid")
                .body(body)
                .expect("request");

            let response = service.call(request).await.expect("response");
            assert!(response.status().is_client_error(), "{}", response.status());
            assert_eq!(response.headers().get(CONNECTION), Some(&HeaderValue::from_static("close")));
            tokio::task::yield_now().await;
            assert!(!dropped.load(Ordering::Acquire), "the host drain must retain the stalled body");
            let elapsed = if timeout.is_zero() { 301 } else { 2 };
            tokio::time::advance(Duration::from_secs(elapsed)).await;
            tokio::task::yield_now().await;
            assert_eq!(
                dropped.load(Ordering::Acquire),
                !timeout.is_zero(),
                "the configured timeout must govern the host drain"
            );
        }
    }

    #[tokio::test]
    async fn early_response_http1_closes_a_stalled_chunked_body_after_idle() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind test listener");
        let addr = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("server accept");
            let service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_millis(100));
            hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
                .await
        });
        let mut stream = TcpStream::connect(addr).await.expect("client connect");
        stream
            .write_all(
                format!(
                    "PUT /bucket/object HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n"
                )
                .as_bytes(),
            )
            .await
            .expect("send an incomplete chunked body");
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
            .await
            .expect("the stalled connection must close")
            .expect("read response");
        let response = String::from_utf8(response).expect("HTTP response is text");
        assert!(response.contains("HTTP/1.1 503"), "{response}");
        assert!(response.to_ascii_lowercase().contains("connection: close"), "{response}");
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("server connection must finish")
            .expect("server task")
            .expect("HTTP connection");
    }

    #[tokio::test]
    async fn early_response_http1_closes_a_partially_read_stalled_chunked_body() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind test listener");
        let addr = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("server accept");
            let service = EarlyResponseBodyService::new(ReadOneFrameThenRejectService, Duration::from_millis(100));
            hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
                .await
        });
        let mut stream = TcpStream::connect(addr).await.expect("client connect");
        stream
            .write_all(
                format!(
                    "PUT /bucket/object HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n"
                )
                .as_bytes(),
            )
            .await
            .expect("send an incomplete chunked body");
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
            .await
            .expect("the stalled connection must close")
            .expect("read response");
        let response = String::from_utf8(response).expect("HTTP response is text");
        assert!(response.contains("HTTP/1.1 503"), "{response}");
        assert!(response.to_ascii_lowercase().contains("connection: close"), "{response}");
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("server connection must finish")
            .expect("server task")
            .expect("HTTP connection");
    }

    async fn assert_http1_early_response_accepts_streaming_body(expect_continue: bool) {
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("server accept");
            let service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_secs(5));
            hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
                .await
        });

        let stream = TcpStream::connect(addr).await.expect("client connect");
        SockRef::from(&stream).set_send_buffer_size(4096).expect("client send buffer");
        let (mut reader, mut writer) = stream.into_split();
        let total_body_len = 2 * 1024 * 1024;
        let expect_header = if expect_continue { "Expect: 100-continue\r\n" } else { "" };
        let headers = format!(
            "PUT /bucket/object?partNumber=1&uploadId=test HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {total_body_len}\r\n{expect_header}\r\n"
        );
        writer.write_all(headers.as_bytes()).await.expect("request headers");
        if expect_continue {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        const FIRST_CHUNK_LEN: usize = 4096;
        let first_chunk = [b'a'; FIRST_CHUNK_LEN];
        writer.write_all(&first_chunk).await.expect("first body chunk");
        let continue_upload = Arc::new(Notify::new());
        let writer_gate = Arc::clone(&continue_upload);
        let writer_task = tokio::spawn(async move {
            writer_gate.notified().await;
            let remaining_body = vec![b'b'; total_body_len - FIRST_CHUNK_LEN];
            writer.write_all(&remaining_body).await?;
            writer.shutdown().await
        });

        let mut response_bytes = Vec::new();
        let final_response = tokio::time::timeout(Duration::from_secs(5), async {
            let mut chunk = [0_u8; 1024];
            loop {
                let read = reader.read(&mut chunk).await?;
                if read == 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "connection closed before the final response",
                    ));
                }
                response_bytes.extend_from_slice(&chunk[..read]);
                let Some(status_offset) = response_bytes
                    .windows(b"HTTP/1.1 503".len())
                    .position(|window| window == b"HTTP/1.1 503")
                else {
                    continue;
                };
                if response_bytes[status_offset..].windows(4).any(|window| window == b"\r\n\r\n") {
                    return Ok::<(), std::io::Error>(());
                }
            }
        })
        .await;
        continue_upload.notify_one();
        final_response
            .expect("early response should arrive before the remaining upload")
            .expect("final response should be readable");

        let response_text = String::from_utf8_lossy(&response_bytes).to_ascii_lowercase();
        assert!(response_text.contains("http/1.1 503"));
        assert!(response_text.contains("connection: close"));
        if expect_continue {
            assert!(
                !response_text.contains("100 continue"),
                "early rejection must not invite the client to keep uploading"
            );
        }
        writer_task
            .await
            .expect("writer task")
            .expect("proxy-side upload must not see a broken pipe");
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("server connection should close after the body drain")
            .expect("server task")
            .expect("HTTP/1 connection should complete cleanly");
    }

    #[tokio::test]
    async fn early_response_body_http1_transport_does_not_break_streaming_upload() {
        assert_http1_early_response_accepts_streaming_body(false).await;
    }

    #[tokio::test]
    async fn early_response_body_http1_transport_handles_expect_continue_upload() {
        assert_http1_early_response_accepts_streaming_body(true).await;
    }

    #[tokio::test]
    async fn early_response_body_http1_expect_continue_empty_body_closes_connection() {
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("server accept");
            let service = EarlyResponseBodyService::new(ConsumeRequestBodyService, Duration::from_secs(5));
            hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
                .await
        });

        let mut stream = TcpStream::connect(addr).await.expect("client connect");
        stream
            .write_all(
                format!("PUT /bucket/empty HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\nExpect: 100-continue\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .expect("send 0-byte expect-continue request");

        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
            .await
            .expect("empty-body expect-continue response must close connection")
            .expect("read response");
        let response_text = String::from_utf8(response).expect("HTTP response is UTF-8");
        let lower = response_text.to_ascii_lowercase();
        assert!(lower.contains("http/1.1 200 ok"), "{response_text}");
        assert!(!lower.contains("100 continue"), "{response_text}");
        assert!(
            lower.contains("connection: close"),
            "0-byte HTTP/1.1 Expect: 100-continue response must set Connection: close to prevent botocore keep-alive poisoning: {response_text}"
        );

        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("server connection must finish cleanly")
            .expect("server task")
            .expect("HTTP/1 connection should complete cleanly");
    }

    #[tokio::test]
    async fn early_response_body_http1_expect_continue_non_empty_consumed_body_keeps_alive() {
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("server accept");
            let service = EarlyResponseBodyService::new(ConsumeRequestBodyService, Duration::from_secs(5));
            hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
                .await
        });

        let mut stream = TcpStream::connect(addr).await.expect("client connect");
        stream
            .write_all(
                format!("PUT /bucket/obj1 HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .expect("send req 1 headers");

        let mut buf = Vec::new();
        let mut chunk = [0_u8; 512];
        tokio::time::timeout(Duration::from_secs(5), async {
            while !String::from_utf8_lossy(&buf)
                .to_ascii_lowercase()
                .contains("100 continue\r\n\r\n")
            {
                let n = stream.read(&mut chunk).await.expect("read 100-continue");
                assert!(n > 0, "unexpected EOF waiting for 100 Continue");
                buf.extend_from_slice(&chunk[..n]);
            }
        })
        .await
        .expect("server must send 100 Continue for non-empty upload");

        stream.write_all(b"test").await.expect("send req 1 body");
        buf.clear();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = stream.read(&mut chunk).await.expect("read req 1 response");
                assert!(n > 0, "unexpected EOF waiting for req 1 200 OK");
                buf.extend_from_slice(&chunk[..n]);
            }
        })
        .await
        .expect("req 1 200 OK");
        let resp1 = String::from_utf8_lossy(&buf).to_ascii_lowercase();
        assert!(resp1.contains("http/1.1 200 ok"), "{resp1}");
        assert!(
            !resp1.contains("connection: close"),
            "normal consumed non-empty Expect: 100-continue upload must keep HTTP/1.1 keep-alive: {resp1}"
        );

        // Reuse the exact same keep-alive socket for a second Expect: 100-continue upload.
        stream
            .write_all(
                format!(
                    "PUT /bucket/obj2 HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 5\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .expect("send req 2 headers");
        buf.clear();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !String::from_utf8_lossy(&buf)
                .to_ascii_lowercase()
                .contains("100 continue\r\n\r\n")
            {
                let n = stream.read(&mut chunk).await.expect("read req 2 100-continue");
                assert!(n > 0, "unexpected EOF waiting for req 2 100 Continue");
                buf.extend_from_slice(&chunk[..n]);
            }
        })
        .await
        .expect("req 2 100 Continue over reused keep-alive socket");
        stream.write_all(b"hello").await.expect("send req 2 body");
        let mut resp2 = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut resp2))
            .await
            .expect("req 2 final response")
            .expect("read req 2 response");
        let resp2_text = String::from_utf8_lossy(&resp2).to_ascii_lowercase();
        assert!(resp2_text.contains("http/1.1 200 ok"), "{resp2_text}");

        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("server finish")
            .expect("server task")
            .expect("HTTP/1 connection");
    }

    #[tokio::test]
    async fn early_response_body_service_http2_expect_continue_empty_body_does_not_set_connection_close() {
        let request = HttpRequest::builder()
            .version(Version::HTTP_2)
            .header(http::header::EXPECT, "100-continue")
            .body(Empty::<Bytes>::new())
            .expect("request");
        let mut service = EarlyResponseBodyService::new(ConsumeRequestBodyService, Duration::from_secs(1));

        let response = service.call(request).await.expect("response");

        assert!(
            response.headers().get(CONNECTION).is_none(),
            "HTTP/2 responses must never carry hop-by-hop Connection: close"
        );
    }

    fn test_config_with_domains(domains: &[&str]) -> config::Config {
        let mut config = config::Config::new("127.0.0.1:9000", vec!["/tmp/rustfs-data".to_string()]);
        config.server_domains = domains.iter().map(|domain| (*domain).to_string()).collect();
        config.console_enable = false;
        config
    }

    #[test]
    fn s3_host_domains_accepts_bare_domain_without_listener_port_variant() {
        let config = test_config_with_domains(&["oss.example.com"]);

        let domains = s3_host_domains(&config, ListenerRole::Data)
            .expect("bare domain should be valid")
            .expect("domains");

        assert_eq!(domains, vec!["oss.example.com"]);
    }

    #[test]
    fn s3_host_domains_deduplicates_port_equivalent_domains() {
        let config = test_config_with_domains(&["oss.example.com", "oss.example.com:9000", "logs.example.com:1234"]);

        let domains = s3_host_domains(&config, ListenerRole::Data)
            .expect("port-equivalent duplicates should collapse")
            .expect("domains");

        assert_eq!(domains, vec!["oss.example.com", "logs.example.com:1234"]);
    }

    #[test]
    fn s3_host_domains_rejects_real_subdomain_overlap_with_context() {
        let config = test_config_with_domains(&["example.com", "s3.example.com"]);

        let err = s3_host_domains(&config, ListenerRole::Data).expect_err("real subdomain overlap must stay rejected");

        assert_eq!(
            err.to_string(),
            r#"invalid RUSTFS_SERVER_DOMAINS ["example.com", "s3.example.com"]: Some subdomains overlap with each other"#
        );
    }

    #[test]
    fn s3_host_domains_reports_invalid_entries_before_later_overlaps() {
        let config = test_config_with_domains(&["example.com:9000", "example.com", "bad_name", "s3.example.com"]);
        assert_eq!(
            s3_host_domains(&config, ListenerRole::Data).unwrap_err().to_string(),
            r#"invalid RUSTFS_SERVER_DOMAINS ["example.com:9000", "example.com", "bad_name", "s3.example.com"]: The domain is invalid"#
        );
    }

    #[test]
    fn website_host_domains_preserves_startup_errors_and_normalization() {
        let config = test_config_with_domains(&["s3.example:9000"]);
        for (value, message) in [
            (
                "Site.Example, BAD_NAME",
                r#"invalid RUSTFS_WEBSITE_DOMAINS ["site.example", "bad_name"]: The domain is invalid"#,
            ),
            (
                "SITE.example,k.site.example",
                r#"invalid RUSTFS_WEBSITE_DOMAINS ["site.example", "k.site.example"]: Some subdomains overlap with each other"#,
            ),
            ("site.example, SITE.example", "duplicate RUSTFS_WEBSITE_DOMAINS entry: SITE.example"),
            ("website.s3.example", "website domain overlaps RUSTFS_SERVER_DOMAINS: website.s3.example"),
            ("site.example:9000", "invalid RUSTFS_WEBSITE_DOMAINS entry: site.example:9000"),
            ("site.example.", "invalid RUSTFS_WEBSITE_DOMAINS entry: site.example."),
        ] {
            temp_env::with_var("RUSTFS_WEBSITE_DOMAINS", Some(value), || {
                assert_eq!(website_host_domains(&config, ListenerRole::Data).unwrap_err().to_string(), message);
            });
        }
        temp_env::with_var("RUSTFS_WEBSITE_DOMAINS", Some("Z.Example, ,A.Example"), || {
            assert_eq!(
                website_host_domains(&config, ListenerRole::Data).unwrap().unwrap(),
                ["z.example", "a.example"]
            );
        });
    }

    #[test]
    fn startup_host_domains_skip_empty_lists_and_console_configuration() {
        let mut config = test_config_with_domains(&[]);
        assert_eq!(s3_host_domains(&config, ListenerRole::Data).unwrap(), None);
        temp_env::with_var("RUSTFS_WEBSITE_DOMAINS", Some(", ,"), || {
            assert_eq!(website_host_domains(&config, ListenerRole::Data).unwrap(), None);
        });
        config.server_domains.push("bad_name".to_owned());
        temp_env::with_var("RUSTFS_WEBSITE_DOMAINS", Some("bad_name"), || {
            for enabled in [false, true] {
                config.console_enable = enabled;
                assert_eq!(s3_host_domains(&config, ListenerRole::Management).unwrap(), None);
                assert_eq!(website_host_domains(&config, ListenerRole::Management).unwrap(), None);
            }
        });
    }

    #[test]
    fn rustfs_s3_config_preserves_compatibility_over_s3s_defaults() {
        let mut s3_config = s3s::config::S3Config::default();
        s3_config.normalize_forward_slash_path = true;
        s3_config.enable_sig_v2 = true;
        s3_config.put_object_max_size = Some(rustfs_config::MAX_SINGLE_PUT_OBJECT_SIZE);
        s3_config.sig_v4_allowed_services.push("s3tables".to_string());

        assert!(s3_config.normalize_forward_slash_path);
        assert!(s3_config.normalize_content_length);
        assert!(s3_config.enable_sig_v2);
        assert_eq!(s3_config.put_object_max_size, Some(rustfs_config::MAX_SINGLE_PUT_OBJECT_SIZE));
        assert!(s3_config.sig_v4_allowed_services.iter().any(|service| service == "s3"));
        assert!(s3_config.sig_v4_allowed_services.iter().any(|service| service == "sts"));
        assert!(s3_config.sig_v4_allowed_services.iter().any(|service| service == "s3tables"));
    }

    #[test]
    fn listener_metrics_keep_roles_and_response_classes_separate() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let route = ListenerRoute::new("ready");
        with_local_recorder(&recorder, || {
            route.observe(ListenerRole::Management, Some(StatusCode::SERVICE_UNAVAILABLE), Duration::from_millis(5));
            route.observe(ListenerRole::Data, Some(StatusCode::OK), Duration::from_millis(2));
            record_tls_handshake_failure(ListenerRole::Management, "local", TlsHandshakeFailureKind::Timeout, &"timeout");
        });
        let rows = snapshotter.snapshot().into_vec();
        for (listener, status, seconds) in [("s3", "2xx", 0.002), ("management", "5xx", 0.005)] {
            assert_metric_counter(
                &rows,
                "rustfs_listener_requests_total",
                &[("listener", listener), ("route", "ready"), ("status_class", status)],
                1,
            );
            assert_metric_histogram(
                &rows,
                "rustfs_listener_request_duration_seconds",
                &[("listener", listener), ("route", "ready")],
                &[seconds],
            );
        }
        assert_metric_counter(
            &rows,
            "rustfs_tls_handshake_failures",
            &[
                ("listener", "management"),
                ("failure_type", TlsHandshakeFailureKind::Timeout.as_str()),
            ],
            1,
        );
    }

    #[test]
    #[serial_test::serial]
    fn cached_http_metric_handles_preserve_metric_labels() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let active_before = active_http_requests();

        with_local_recorder(&recorder, || {
            record_active_http_requests(1);
            record_active_http_requests(-1);

            let request = HttpRequest::builder()
                .method(Method::GET)
                .header("content-length", "7")
                .body(Empty::<Bytes>::new())
                .expect("request");
            let method_metrics = http_method_metrics(request.method());
            method_metrics.requests.increment(1);
            REQUEST_BODY_BYTES_COUNTER.increment(7);
            method_metrics.request_body_size.record(7.0);

            let response = Response::builder()
                .status(StatusCode::OK)
                .header("content-length", "1024")
                .body(Empty::<Bytes>::new())
                .expect("response");
            trace_on_response(&response, Duration::from_millis(5), &Span::none());

            HTTP_TRANSPORT_FAILURES_COUNTER.increment(1);
        });

        assert_eq!(active_http_requests(), active_before, "active request counter must be restored");
        let rows = snapshotter.snapshot().into_vec();
        assert_metric_counter(&rows, METRIC_HTTP_SERVER_REQUESTS_TOTAL, &[(LABEL_HTTP_METHOD, "GET")], 1);
        assert_metric_counter(&rows, METRIC_HTTP_SERVER_REQUEST_BODY_BYTES_TOTAL, &[], 7);
        assert_metric_histogram(&rows, METRIC_HTTP_SERVER_REQUEST_BODY_SIZE_BYTES, &[(LABEL_HTTP_METHOD, "GET")], &[7.0]);
        assert_metric_histogram(
            &rows,
            METRIC_HTTP_SERVER_REQUEST_DURATION_SECONDS,
            &[(LABEL_HTTP_STATUS_CLASS, "2xx")],
            &[0.005],
        );
        assert_metric_histogram(
            &rows,
            METRIC_HTTP_SERVER_RESPONSE_BODY_SIZE_BYTES,
            &[(LABEL_HTTP_STATUS_CLASS, "2xx")],
            &[1024.0],
        );
        assert_metric_counter(&rows, METRIC_HTTP_SERVER_FAILURES_TOTAL, &[(LABEL_HTTP_STATUS_CLASS, "transport")], 1);
    }

    fn assert_metric_counter(rows: &[MetricRow], name: &str, labels: &[(&str, &str)], expected: u64) {
        let value = metric_debug_value(rows, name, labels);
        match value {
            DebugValue::Counter(value) => assert_eq!(*value, expected),
            other => panic!("{name} should be a counter, got {other:?}"),
        }
    }

    fn assert_metric_histogram(rows: &[MetricRow], name: &str, labels: &[(&str, &str)], expected: &[f64]) {
        let value = metric_debug_value(rows, name, labels);
        match value {
            DebugValue::Histogram(samples) => {
                let actual: Vec<_> = samples.iter().map(|sample| sample.0).collect();
                assert_eq!(actual, expected);
            }
            other => panic!("{name} should be a histogram, got {other:?}"),
        }
    }

    fn metric_debug_value<'a>(rows: &'a [MetricRow], name: &str, labels: &[(&str, &str)]) -> &'a DebugValue {
        let mut matching = rows.iter().filter(|(composite, _, _, _)| {
            composite.key().name() == name
                && labels.iter().all(|(key, value)| {
                    composite
                        .key()
                        .labels()
                        .any(|label| label.key() == *key && label.value() == *value)
                })
        });
        let (_, _, _, value) = matching
            .next()
            .unwrap_or_else(|| panic!("{name} with labels {labels:?} was not recorded"));
        assert!(matching.next().is_none(), "{name} with labels {labels:?} was recorded more than once");
        value
    }

    #[test]
    fn test_headermap_carrier_get_all() {
        let mut headers = HeaderMap::new();
        headers.append("x-custom-header", "value1".parse().unwrap());
        headers.append("x-custom-header", "value2".parse().unwrap());
        headers.insert("user-agent", "test-agent".parse().unwrap());

        let carrier = HeaderMapCarrier::new(&headers);

        // Test multi-value header
        let values = carrier.get_all("x-custom-header");
        assert!(values.is_some());
        let v = values.unwrap();
        assert_eq!(v.len(), 2);
        assert!(v.contains(&"value1"));
        assert!(v.contains(&"value2"));

        // Test single value header
        let values = carrier.get_all("user-agent");
        assert!(values.is_some());
        let v = values.unwrap();
        assert_eq!(v.len(), 1);
        assert_eq!(v[0], "test-agent");

        // Test missing header
        assert_eq!(carrier.get_all("missing-header"), None);
    }

    #[test]
    fn test_headermap_carrier_case_insensitivity() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());

        let carrier = HeaderMapCarrier::new(&headers);

        // HeaderMap::get is case insensitive
        assert_eq!(carrier.get("Content-Type"), Some("application/json"));
        assert_eq!(carrier.get("CONTENT-TYPE"), Some("application/json"));
    }

    #[derive(Clone, Copy)]
    struct ObserveCategoryLayer;

    #[derive(Clone)]
    struct ObserveCategoryService<S> {
        inner: S,
    }

    impl<S> Layer<S> for ObserveCategoryLayer {
        type Service = ObserveCategoryService<S>;

        fn layer(&self, inner: S) -> Self::Service {
            ObserveCategoryService { inner }
        }
    }

    impl<S, ReqBody, ResBody> Service<HttpRequest<ReqBody>> for ObserveCategoryService<S>
    where
        S: Service<HttpRequest<ReqBody>, Response = Response<ResBody>, Error = Infallible>,
    {
        type Response = Response<ResBody>;
        type Error = Infallible;
        type Future = Ready<std::result::Result<Response<ResBody>, Infallible>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: HttpRequest<ReqBody>) -> Self::Future {
            let response = futures::executor::block_on(self.inner.call(req)).expect("infallible");
            let mut response = response;
            let seen = response.extensions().get::<RequestPathCategory>().is_some();
            response
                .headers_mut()
                .insert("x-category-seen", if seen { "true" } else { "false" }.parse().expect("header"));
            std::future::ready(Ok(response))
        }
    }

    #[derive(Clone, Copy)]
    struct OkService;

    impl<ReqBody> Service<HttpRequest<ReqBody>> for OkService {
        type Response = Response<Empty<Bytes>>;
        type Error = Infallible;
        type Future = Ready<std::result::Result<Response<Empty<Bytes>>, Infallible>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: HttpRequest<ReqBody>) -> Self::Future {
            std::future::ready(Ok(Response::new(Empty::new())))
        }
    }

    #[derive(Clone, Copy)]
    struct RpcPathObserver;

    impl<ReqBody> Service<HttpRequest<ReqBody>> for RpcPathObserver {
        type Response = Response<Empty<Bytes>>;
        type Error = Infallible;
        type Future = Ready<std::result::Result<Response<Empty<Bytes>>, Infallible>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: HttpRequest<ReqBody>) -> Self::Future {
            let mut response = Response::new(Empty::new());
            if let Some(target) = req.extensions().get::<RpcRequestTarget>() {
                response.extensions_mut().insert(target.clone());
            }
            std::future::ready(Ok(response))
        }
    }

    #[test]
    fn rpc_request_path_service_preserves_exact_http_target() {
        let expected_path = "/node_service.NodeService/BackgroundHealStatus";
        let request = HttpRequest::builder()
            .method(Method::POST)
            .uri(format!("http://node-a:9000{expected_path}"))
            .body(())
            .expect("request");
        let mut service = RpcRequestPathService::new(RpcPathObserver);

        let response = futures::executor::block_on(service.call(request)).expect("response");
        let captured = response
            .extensions()
            .get::<RpcRequestTarget>()
            .expect("inner gRPC service should receive the exact request URI");
        assert_eq!(captured.uri.path(), expected_path);
        assert_eq!(captured.uri.authority().map(|authority| authority.as_str()), Some("node-a:9000"));
        assert_eq!(captured.method, Method::POST);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn node_rpc_routes_keep_the_interceptor_and_decoding_limit() {
        use bytes::BufMut;
        use prost::Message;
        use rustfs_protos::proto_gen::node_service::{PingRequest, ReadVersionRequest};

        let _ = rustfs_credentials::set_global_rpc_secret(uuid::Uuid::new_v4().to_string());
        let previous_node_name = rustfs_common::get_global_local_node_name().await;
        let audience = "127.0.0.1:9000";
        rustfs_common::set_global_local_node_name(audience).await;
        let node = NodeServiceServer::new(make_server()).max_decoding_message_size(1);
        let mut service = RpcRequestPathService::new(node_rpc_routes(node, Routes::default()));

        // Both the direct ReadVersion call and the routed Ping must reach the same configured server.
        let read = ReadVersionRequest {
            disk: "disk1".into(),
            ..Default::default()
        };
        let ping = PingRequest {
            version: 1,
            ..Default::default()
        };
        for (method, message) in [("ReadVersion", read.encode_to_vec()), ("Ping", ping.encode_to_vec())] {
            let mut frame = Vec::with_capacity(message.len() + 5);
            frame.put_u8(0);
            frame.put_u32(u32::try_from(message.len()).expect("test message length"));
            frame.extend_from_slice(&message);
            let challenge = uuid::Uuid::new_v4();
            let mut request = HttpRequest::builder()
                .method(Method::POST)
                .uri(format!("http://{audience}/node_service.NodeService/{method}"))
                .header("content-type", "application/grpc")
                .header("x-rustfs-rpc-boot-epoch-challenge", challenge.to_string())
                .body(Full::new(Bytes::from(frame)))
                .expect("node request");
            let headers = storage::gen_tonic_signature_headers(audience, "node_service.NodeService", method, None)
                .expect("signed node request");
            request.headers_mut().extend(headers);

            let response = service.call(request).await.expect("node response");
            storage::verify_tonic_boot_epoch_response(audience, challenge, response.headers()).expect("verified node response");
            let status = Status::from_header_map(response.headers()).expect("gRPC status");
            assert_eq!(status.code(), tonic::Code::OutOfRange, "{method}");
        }
        rustfs_common::set_global_local_node_name(&previous_node_name).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rpc_request_path_service_advertises_msgpack_capability_only_when_requested() {
        let _ = rustfs_credentials::set_global_rpc_secret("rpc-msgpack-capability-test-secret".to_string());
        let previous_node_name = rustfs_common::get_global_local_node_name().await;
        let audience = "127.0.0.1:9000";
        rustfs_common::set_global_local_node_name(audience).await;
        let challenge = uuid::Uuid::new_v4();
        let node = InterceptedService::new(NodeServiceServer::new(make_server()), check_auth);
        let service = RpcRequestPathService::new(Routes::new(node).prepare());

        let response_for = |signed: bool, request_capability: bool| {
            let mut service = service.clone();
            async move {
                let mut request = HttpRequest::builder()
                    .method(Method::POST)
                    .uri(format!("http://{audience}/node_service.NodeService/Ping"))
                    .header("content-type", "application/grpc")
                    .body(Empty::<Bytes>::new())
                    .expect("capability request");
                if signed {
                    let auth = storage::gen_tonic_signature_headers(audience, "node_service.NodeService", "Ping", None)
                        .expect("signed capability request");
                    request.headers_mut().extend(auth);
                }
                request.headers_mut().insert(
                    "x-rustfs-rpc-boot-epoch-challenge",
                    challenge.to_string().parse().expect("challenge header"),
                );
                if request_capability {
                    request.headers_mut().insert(
                        "x-rustfs-rpc-msgpack-manifest-request",
                        HeaderValue::from_static("msgpack-compat-manifest-v1"),
                    );
                }
                service.call(request).await.expect("capability response")
            }
        };

        let legacy = response_for(true, false).await;
        storage::verify_tonic_boot_epoch_response(audience, challenge, legacy.headers())
            .expect("signed legacy request must still receive boot-epoch proof");
        assert!(!legacy.headers().contains_key("x-rustfs-rpc-msgpack-manifest-capability"));
        assert!(
            !legacy
                .headers()
                .contains_key("x-rustfs-rpc-msgpack-manifest-capability-proof")
        );

        let capable = response_for(true, true).await;
        storage::verify_tonic_boot_epoch_response(audience, challenge, capable.headers())
            .expect("signed capable request must receive boot-epoch proof");
        assert_eq!(
            capable
                .headers()
                .get("x-rustfs-rpc-msgpack-manifest-capability")
                .and_then(|value| value.to_str().ok()),
            Some("msgpack-compat-manifest-v1")
        );
        assert!(
            capable
                .headers()
                .contains_key("x-rustfs-rpc-msgpack-manifest-capability-proof")
        );

        let unsigned = response_for(false, true).await;
        for name in [
            "x-rustfs-rpc-boot-epoch",
            "x-rustfs-rpc-boot-epoch-proof",
            "x-rustfs-rpc-replay-cache-capability",
            "x-rustfs-rpc-replay-cache-capability-proof",
            "x-rustfs-rpc-msgpack-manifest-capability",
            "x-rustfs-rpc-msgpack-manifest-capability-proof",
        ] {
            assert!(!unsigned.headers().contains_key(name), "unsigned request must not receive {name}");
        }

        rustfs_common::set_global_local_node_name(&previous_node_name).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rpc_completion_waits_for_the_grpc_stream_trailer() {
        use http_body_util::StreamBody;
        use rustfs_common::trace_bus::subscribe_telemetry_trace_events;
        use tokio_stream::wrappers::ReceiverStream;

        let mut subscription = subscribe_telemetry_trace_events();
        let (tx, rx) = mpsc::channel::<std::result::Result<Frame<Bytes>, Infallible>>(2);
        let mut body = RpcCompletionBody::new(StreamBody::new(ReceiverStream::new(rx)), Instant::now(), None);

        tx.send(Ok(Frame::data(Bytes::from_static(b"rpc-data"))))
            .await
            .expect("response data frame should send");
        let frame = body
            .frame()
            .await
            .expect("response data frame")
            .expect("response body should remain valid");
        assert!(frame.is_data());
        assert!(matches!(subscription.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)));

        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", HeaderValue::from_static("0"));
        tx.send(Ok(Frame::trailers(trailers)))
            .await
            .expect("response trailer should send");
        let frame = body
            .frame()
            .await
            .expect("response trailer frame")
            .expect("response body should remain valid");
        assert!(frame.is_trailers());

        let event = tokio::time::timeout(Duration::from_secs(1), subscription.recv())
            .await
            .expect("RPC completion event should arrive")
            .expect("telemetry source should remain open");
        assert_eq!(event.operation, TelemetryTraceOperation::InternalRpc);
        assert_eq!(event.status, TelemetryTraceStatus::Ok);
        assert!(event.duration > Duration::ZERO);
    }

    #[derive(Debug)]
    struct CountingTracePropagator {
        inner: opentelemetry_sdk::propagation::TraceContextPropagator,
        extractions: Arc<AtomicUsize>,
    }

    impl opentelemetry::propagation::TextMapPropagator for CountingTracePropagator {
        fn inject_context(&self, cx: &opentelemetry::Context, injector: &mut dyn opentelemetry::propagation::Injector) {
            self.inner.inject_context(cx, injector);
        }

        fn extract_with_context(&self, cx: &opentelemetry::Context, extractor: &dyn Extractor) -> opentelemetry::Context {
            self.extractions.fetch_add(1, Ordering::Relaxed);
            self.inner.extract_with_context(cx, extractor)
        }

        fn fields(&self) -> opentelemetry::propagation::text_map_propagator::FieldIter<'_> {
            self.inner.fields()
        }
    }

    #[test]
    #[serial_test::serial]
    fn http_trace_disabled_span_skips_parent_extraction() {
        let extractions = Arc::new(AtomicUsize::new(0));
        global::set_text_map_propagator(CountingTracePropagator {
            inner: opentelemetry_sdk::propagation::TraceContextPropagator::new(),
            extractions: Arc::clone(&extractions),
        });
        use tracing_subscriber::{Layer as _, layer::SubscriberExt};
        let subscriber = tracing_subscriber::Registry::default().with(
            tracing_subscriber::fmt::layer().with_filter(tracing_subscriber::filter::filter_fn(|metadata| !metadata.is_span())),
        );
        tracing::subscriber::with_default(subscriber, || {
            assert!(tracing::enabled!(Level::INFO), "the generic hint must not decide span filtering");
            let request = HttpRequest::builder()
                .header("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
                .body(())
                .expect("test HTTP request");
            assert!(make_http_trace_span(&request).is_disabled());
            assert_eq!(extractions.load(Ordering::Relaxed), 0, "disabled spans must not parse a remote parent");
        });
    }

    #[test]
    #[serial_test::serial]
    fn http_trace_span_only_subscriber_keeps_remote_parent() {
        use opentelemetry::trace::TracerProvider as _;
        use tracing_subscriber::{Layer as _, layer::SubscriberExt};

        let extractions = Arc::new(AtomicUsize::new(0));
        global::set_text_map_propagator(CountingTracePropagator {
            inner: opentelemetry_sdk::propagation::TraceContextPropagator::new(),
            extractions: Arc::clone(&extractions),
        });
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
        let subscriber = tracing_subscriber::Registry::default().with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("span-only-test"))
                .with_filter(tracing_subscriber::filter::filter_fn(|metadata| metadata.is_span())),
        );
        tracing::subscriber::with_default(subscriber, || {
            assert!(!tracing::enabled!(Level::INFO), "a span-only subscriber rejects generic hints");
            let request = HttpRequest::builder()
                .header("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
                .body(())
                .expect("test HTTP request");
            let span = make_http_trace_span(&request);
            assert!(!span.is_disabled(), "the span's own filter must determine whether it is enabled");
            let _entered = span.enter();
            assert_eq!(
                span.context().span().span_context().trace_id().to_string(),
                "4bf92f3577b34da6a3ce929d0e0e4736"
            );
            assert_eq!(extractions.load(Ordering::Relaxed), 1);
        });
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rpc_auth_disabled_span_does_not_warn_for_valid_trace_context() {
        let extractions = Arc::new(AtomicUsize::new(0));
        global::set_text_map_propagator(CountingTracePropagator {
            inner: opentelemetry_sdk::propagation::TraceContextPropagator::new(),
            extractions: Arc::clone(&extractions),
        });
        let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
        let previous_node_name = rustfs_common::get_global_local_node_name().await;
        rustfs_common::set_global_local_node_name("127.0.0.1:9000").await;
        let make_request = || {
            let mut headers = storage::gen_tonic_signature_headers("127.0.0.1:9000", "node_service.NodeService", "Ping", None)
                .expect("test RPC signature should build");
            headers.insert(
                "traceparent",
                HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
            );
            let mut request = Request::new(());
            request.metadata_mut().as_mut().extend(headers);
            request.extensions_mut().insert(RpcRequestTarget {
                uri: "http://127.0.0.1:9000/node_service.NodeService/Ping"
                    .parse()
                    .expect("test RPC URI"),
                method: Method::POST,
            });
            request
        };
        let request = make_request();
        let incoming_headers = request.metadata().clone().into_headers();
        let context = global::get_text_map_propagator(|propagator| propagator.extract(&HeaderMapCarrier::new(&incoming_headers)));
        assert!(context.has_active_span(), "the request must exercise valid remote trace context");
        let log_file = tempfile::NamedTempFile::new().expect("create trace propagation log capture");
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(Level::WARN)
            .with_writer(Arc::new(log_file.reopen().expect("open trace propagation log writer")))
            .finish();
        extractions.store(0, Ordering::Relaxed);
        tracing::subscriber::with_default(subscriber, || {
            assert!(tracing::Span::current().is_disabled());
            assert!(check_auth(request).is_ok(), "disabled tracing must preserve RPC authentication");
        });
        let logs = std::fs::read_to_string(log_file.path()).expect("read trace propagation logs");
        assert!(logs.is_empty(), "disabled tracing is normal and must not emit a warning per RPC: {logs}");
        use opentelemetry::trace::TracerProvider as _;
        use tracing_subscriber::{Layer as _, layer::SubscriberExt};
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
        let subscriber = tracing_subscriber::Registry::default()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("rpc-trace-test")))
            .with(
                tracing_subscriber::fmt::layer()
                    .with_ansi(false)
                    .with_writer(Arc::new(log_file.reopen().expect("open enabled trace log writer")))
                    .with_filter(tracing_subscriber::filter::LevelFilter::WARN),
            );
        let enabled_request = make_request();
        extractions.store(0, Ordering::Relaxed);
        tracing::subscriber::with_default(subscriber, || {
            let http_request = HttpRequest::builder()
                .uri("http://127.0.0.1:9000/node_service.NodeService/Ping")
                .header("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
                .body(())
                .expect("test RPC HTTP request");
            let span = make_http_trace_span(&http_request);
            let _entered = span.enter();
            assert!(check_auth(enabled_request).is_ok(), "enabled tracing must preserve RPC authentication");
            assert_eq!(
                extractions.load(Ordering::Relaxed),
                1,
                "the HTTP span factory must be the only parent extractor"
            );
            assert_eq!(
                span.context().span().span_context().trace_id().to_string(),
                "4bf92f3577b34da6a3ce929d0e0e4736",
                "enabled tracing must retain the remote trace parent"
            );
        });
        let logs = std::fs::read_to_string(log_file.path()).expect("read enabled trace logs");
        assert!(logs.is_empty(), "authentication must not reparent an already active HTTP span: {logs}");
        rustfs_common::set_global_local_node_name(&previous_node_name).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rpc_auth_binds_post_method_authority_and_exact_path() {
        let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
        let previous_node_name = rustfs_common::get_global_local_node_name().await;
        rustfs_common::set_global_local_node_name("127.0.0.1:9000").await;
        let headers =
            storage::gen_tonic_signature_headers("127.0.0.1:9000", "node_service.NodeService", "BackgroundHealStatus", None)
                .expect("v2 auth headers should build");
        let uri: Uri = "http://127.0.0.1:9000/node_service.NodeService/BackgroundHealStatus"
            .parse()
            .expect("test RPC URI should parse");

        let mut request = Request::new(());
        request.metadata_mut().as_mut().extend(headers.clone());
        request.extensions_mut().insert(RpcRequestTarget {
            uri: uri.clone(),
            method: Method::POST,
        });
        assert!(check_auth(request).is_ok(), "matching trusted node audience should authenticate");

        let heal_headers =
            storage::gen_tonic_signature_headers("127.0.0.1:9000", "node_service.HealControlService", "HealControl", None)
                .expect("heal control auth headers should build");
        let mut heal_request = Request::new(());
        heal_request.metadata_mut().as_mut().extend(heal_headers);
        heal_request.extensions_mut().insert(RpcRequestTarget {
            uri: "http://127.0.0.1:9000/node_service.HealControlService/HealControl"
                .parse()
                .expect("heal control URI should parse"),
            method: Method::POST,
        });
        assert!(check_auth(heal_request).is_ok(), "heal control service path should authenticate");

        let tier_headers = storage::gen_tonic_signature_headers(
            "127.0.0.1:9000",
            "node_service.TierMutationControlService",
            "PrepareTierMutation",
            None,
        )
        .expect("tier mutation auth headers should build");
        let mut tier_request = Request::new(());
        tier_request.metadata_mut().as_mut().extend(tier_headers);
        tier_request.extensions_mut().insert(RpcRequestTarget {
            uri: TIER_MUTATION_PREPARE_TONIC_RPC_PATH
                .parse()
                .expect("tier mutation path should parse"),
            method: Method::POST,
        });
        assert!(check_auth(tier_request).is_ok(), "tier mutation control service path should authenticate");

        let replay_headers = storage::gen_tonic_signature_headers("127.0.0.1:9000", "node_service.NodeService", "Ping", None)
            .expect("node service auth headers should build");
        let mut cross_service_replay = Request::new(());
        cross_service_replay.metadata_mut().as_mut().extend(replay_headers);
        cross_service_replay.extensions_mut().insert(RpcRequestTarget {
            uri: HEAL_CONTROL_TONIC_RPC_PATH.parse().expect("heal control path should parse"),
            method: Method::POST,
        });
        assert!(
            check_auth(cross_service_replay).is_err(),
            "node service signature must not replay to heal control"
        );

        let replay_headers = storage::gen_tonic_signature_headers("127.0.0.1:9000", "node_service.NodeService", "Ping", None)
            .expect("node service auth headers should build");
        let mut cross_service_replay = Request::new(());
        cross_service_replay.metadata_mut().as_mut().extend(replay_headers);
        cross_service_replay.extensions_mut().insert(RpcRequestTarget {
            uri: TIER_MUTATION_PREPARE_TONIC_RPC_PATH
                .parse()
                .expect("tier mutation path should parse"),
            method: Method::POST,
        });
        assert!(
            check_auth(cross_service_replay).is_err(),
            "node service signature must not replay to tier mutation control"
        );

        rustfs_common::set_global_local_node_name("127.0.0.1:9001").await;
        let mut replay_to_other_node = Request::new(());
        replay_to_other_node.metadata_mut().as_mut().extend(headers.clone());
        replay_to_other_node.extensions_mut().insert(RpcRequestTarget {
            uri: uri.clone(),
            method: Method::POST,
        });
        assert!(
            check_auth(replay_to_other_node).is_err(),
            "same-host request must not replay across node ports"
        );

        rustfs_common::set_global_local_node_name("127.0.0.1:9000").await;
        let mut get_request = Request::new(());
        get_request.metadata_mut().as_mut().extend(headers);
        get_request.extensions_mut().insert(RpcRequestTarget {
            uri,
            method: Method::GET,
        });
        let error = check_auth(get_request).expect_err("wire GET must not reuse a POST gRPC signature");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        assert_eq!(error.message(), "Invalid RPC request method");
        rustfs_common::set_global_local_node_name(&previous_node_name).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn read_version_stream_signed_handshake_and_shutdown() {
        check_read_stream_retirement(false).await;
        check_read_stream_retirement(true).await;
    }

    async fn check_read_stream_retirement(rotate: bool) {
        use rustfs_protos::proto_gen::node_service::{
            ReadVersionRequest, ReadVersionStreamRequest, read_version_service_client::ReadVersionServiceClient,
            read_version_stream_response::Result as Outcome,
        };
        use tokio_stream::wrappers::ReceiverStream;
        let _ = rustfs_credentials::set_global_rpc_secret(uuid::Uuid::new_v4().to_string());
        let old = rustfs_common::get_global_local_node_name().await;
        let audience = "127.0.0.1:9000";
        rustfs_common::set_global_local_node_name(audience).await;
        let shutdown = tokio_util::sync::CancellationToken::new();
        let rotation = tokio_util::sync::CancellationToken::new();
        let service =
            InterceptedService::new(make_server().into_read_version_service(shutdown.clone(), rotation.clone()), check_auth);
        let routes = RpcRequestPathService::new(node_rpc_routes(NodeServiceServer::new(make_server()), Routes::new(service)));
        let mut client = ReadVersionServiceClient::with_origin(routes, format!("https://{audience}").parse().expect("origin"));
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        let request = signed_read_stream(audience, ReceiverStream::new(rx));
        let result = tokio::time::timeout(Duration::from_secs(3), async {
            let unsigned = client.read_version_stream(tokio_stream::empty()).await.expect_err("unsigned");
            assert_eq!(unsigned.code(), tonic::Code::Unauthenticated);
            let mut inbound = client.read_version_stream(request).await.expect("open stream").into_inner();
            let first = inbound.message().await.expect("handshake").expect("frame");
            assert_eq!(first.request_id, 0);
            assert_eq!(first.result, Some(Outcome::ReadyVersion(rustfs_protos::READ_STREAM_VERSION)));
            for id in 1..=2 {
                tx.send(ReadVersionStreamRequest {
                    request_id: id,
                    timeout_ms: 1000,
                    request: Some(ReadVersionRequest {
                        disk: "missing-drive".into(),
                        volume: "bucket".into(),
                        path: "object".into(),
                        opts_bin: Bytes::from_static(&[0x93, 0xc2, 0xc3, 0xc2]),
                        ..Default::default()
                    }),
                })
                .await
                .expect("send item");
                let frame = inbound.message().await.expect("item status").expect("item");
                assert_eq!(frame.request_id, id);
                assert!(matches!(frame.result,Some(Outcome::Response(r)) if !r.success && r.error.is_some()));
            }
            if rotate {
                rotation.cancel();
                assert_eq!(inbound.message().await.expect_err("TLS retired").code(), tonic::Code::Aborted);
            } else {
                shutdown.cancel();
                assert!(inbound.message().await.expect("clean shutdown").is_none());
            }
        })
        .await;
        rustfs_common::set_global_local_node_name(&old).await;
        result.expect("bounded stream test");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rename_stream_requires_foreground_auth_and_retires_on_rotation() {
        use rustfs_protos::proto_gen::node_service::{
            RenameStreamRequest, rename_stream_response::Result as Outcome,
            rename_stream_service_client::RenameStreamServiceClient,
        };
        let _ = rustfs_credentials::set_global_rpc_secret(uuid::Uuid::new_v4().to_string());
        let old = rustfs_common::get_global_local_node_name().await;
        let audience = "127.0.0.1:9000";
        rustfs_common::set_global_local_node_name(audience).await;
        let rotation = tokio_util::sync::CancellationToken::new();
        let service = InterceptedService::new(
            make_server().into_rename_stream_service(tokio_util::sync::CancellationToken::new(), rotation.clone()),
            check_auth,
        );
        let routes = RpcRequestPathService::new(node_rpc_routes(NodeServiceServer::new(make_server()), Routes::new(service)));
        let mut client = RenameStreamServiceClient::with_origin(routes, format!("https://{audience}").parse().expect("origin"));
        let outcome = tokio::time::timeout(Duration::from_secs(3), async {
            let unsigned = client.rename_data_stream(tokio_stream::empty()).await.expect_err("unsigned");
            assert_eq!(unsigned.code(), tonic::Code::Unauthenticated);
            let (tx, rx) = tokio::sync::mpsc::channel::<RenameStreamRequest>(1);
            let legacy = signed_stream(audience, tokio_stream::empty(), rustfs_protos::RENAME_STREAM_PATH);
            assert_eq!(
                client.rename_data_stream(legacy).await.expect_err("v1 must fall back").code(),
                tonic::Code::Unimplemented
            );
            let mut v2 = signed_stream(audience, tokio_stream::empty(), rustfs_protos::RENAME_STREAM_PATH);
            v2.metadata_mut()
                .insert(rustfs_protos::RENAME_STREAM_VERSION_HEADER, "2".parse().expect("version"));
            assert_eq!(
                client.rename_data_stream(v2).await.expect_err("v2 must fall back").code(),
                tonic::Code::Unimplemented
            );
            let mut request = signed_stream(
                audience,
                tokio_stream::wrappers::ReceiverStream::new(rx),
                rustfs_protos::RENAME_STREAM_PATH,
            );
            request.metadata_mut().insert(
                rustfs_protos::RENAME_STREAM_VERSION_HEADER,
                rustfs_protos::RENAME_STREAM_VERSION.parse().expect("version"),
            );
            let mut stream = client.rename_data_stream(request).await.expect("authenticated").into_inner();
            let ready = stream.message().await.expect("ready").expect("first frame");
            assert_eq!(ready.request_id, 0);
            assert!(matches!(ready.result,Some(Outcome::ReadySessionV3(ref bytes)) if bytes.len()==16));
            rotation.cancel();
            let marker = stream.message().await.expect("retirement").expect("boundary frame");
            assert_eq!(marker.request_id, 0);
            assert_eq!(marker.result, Some(Outcome::RetiredAfterRequestId(0)));
            assert!(stream.message().await.expect("retired").is_none());
            drop(tx);
        })
        .await;
        rustfs_common::set_global_local_node_name(&old).await;
        outcome.expect("rename stream must retire without any writes");
    }

    fn signed_read_stream<T>(audience: &str, body: T) -> Request<T> {
        signed_stream(audience, body, rustfs_protos::READ_STREAM_PATH)
    }

    fn signed_stream<T>(audience: &str, body: T, path: &str) -> Request<T> {
        let mut request = Request::new(body);
        let challenge = uuid::Uuid::new_v4();
        let proof = storage::tonic_boot_epoch_response_headers(audience, challenge).expect("signed epoch");
        let epoch = storage::verify_tonic_boot_epoch_response(audience, challenge, &proof).expect("epoch");
        let (service, method) = path.trim_start_matches('/').split_once('/').expect("RPC path");
        let mut headers = storage::gen_tonic_signature_headers(audience, service, method, None).expect("signature");
        let replay = storage::gen_tonic_replay_scope_headers(
            audience,
            path,
            headers["x-rustfs-timestamp"].to_str().expect("timestamp"),
            headers["x-rustfs-content-sha256"].to_str().expect("digest"),
            epoch,
        )
        .expect("scope");
        headers.extend(replay);
        request.metadata_mut().as_mut().extend(headers);
        request
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn read_version_stream_control_pool_redials_after_leaf_swap() {
        use crate::startup_runtime_sources::{current_outbound_tls_state, publish_outbound_tls_state};
        use rustfs_protos::{
            ChannelClass, get_internode_channel_for_class,
            proto_gen::node_service::{
                read_version_service_client::ReadVersionServiceClient, read_version_stream_response::Result as Outcome,
            },
        };
        use rustfs_tls_runtime::{OutboundTlsMaterial, TlsGeneration};
        use tokio_util::sync::CancellationToken;
        rustfs_tls_runtime::ensure_crypto_provider().expect("TLS provider");
        let _ = rustfs_credentials::set_global_rpc_secret(uuid::Uuid::new_v4().to_string());
        let dir = tempfile::tempdir().expect("TLS directory");
        let make_holder = || async {
            let pair = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).expect("leaf");
            let pem = pair.cert.pem();
            std::fs::write(dir.path().join(rustfs_config::RUSTFS_TLS_CERT), &pem).expect("write leaf");
            std::fs::write(dir.path().join(rustfs_config::RUSTFS_TLS_KEY), pair.signing_key.serialize_pem()).expect("write key");
            let material = crate::server::tls_material::load_tls_material(dir.path().to_str().expect("path"))
                .await
                .expect("snapshot");
            (
                PreparedServerTls::from_snapshot(&material)
                    .expect("prepare")
                    .expect("TLS")
                    .tcp_acceptor()
                    .expect("acceptor"),
                pem,
            )
        };
        let (holder, first) = make_holder().await;
        let (replacement, second) = make_holder().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let audience = listener.local_addr().expect("addr").to_string();
        let addr = format!("https://{audience}");
        let previous = current_outbound_tls_state().await;
        let generation = TlsGeneration(previous.generation.0 + 1);
        let old = rustfs_common::get_global_local_node_name().await;
        rustfs_common::set_global_local_node_name(&audience).await;
        publish_outbound_tls_state(
            generation,
            &OutboundTlsMaterial {
                root_ca_pem: format!("{first}\n{second}").into_bytes(),
                mtls_identity: None,
            },
        )
        .await;
        let shutdown = CancellationToken::new();
        let serve = {
            let holder = holder.clone();
            let shutdown = shutdown.clone();
            async move {
                for step in 0..2 {
                    let (socket, _) = listener.accept().await.expect("control dial");
                    let (acceptor, rotation) = holder.handshake_snapshot();
                    let stream = acceptor.accept(socket).await.expect("handshake");
                    let service = InterceptedService::new(
                        make_server().into_read_version_service(shutdown.clone(), rotation.clone()),
                        check_auth,
                    );
                    let routes =
                        RpcRequestPathService::new(node_rpc_routes(NodeServiceServer::new(make_server()), Routes::new(service)));
                    let builder = ConnBuilder::new(TokioExecutor::new());
                    let conn = builder.serve_connection(TokioIo::new(stream), TowerToHyperService::new(routes));
                    let graceful = GracefulShutdown::new();
                    let result = serve_rotating_h2(conn, graceful.watcher(), &rotation, &shutdown).await;
                    assert_eq!(rotation.is_cancelled(), step == 0);
                    assert_eq!(shutdown.is_cancelled(), step == 1);
                    // The peer can close after receiving trailers but before Hyper's final write.
                    // The client below must still observe the exact terminal status and transport close.
                    if let Err(err) = result {
                        assert_eq!(peer_transport_close_kind(&*err), Some("broken_pipe"), "drain HTTP/2: {err:?}");
                    }
                }
            }
        };
        let client = async {
            let mut last = None;
            for step in 0..2 {
                let channel = get_internode_channel_for_class(&addr, ChannelClass::Control)
                    .await
                    .expect("pooled control");
                let snapshot = channel.connection_snapshot().expect("physical generation");
                assert_ne!(last, Some(snapshot));
                last = Some(snapshot);
                let cached = get_internode_channel_for_class(&addr, ChannelClass::Control)
                    .await
                    .expect("cached");
                assert_eq!(cached.connection_snapshot(), last);
                let state = channel.connection_state().expect("tracked");
                let mut client = ReadVersionServiceClient::new(channel);
                let (tx, rx) = tokio::sync::mpsc::channel(1);
                let mut responses = client
                    .read_version_stream(signed_read_stream(&audience, tokio_stream::wrappers::ReceiverStream::new(rx)))
                    .await
                    .expect("open")
                    .into_inner();
                let ready = responses.message().await.expect("ready").expect("frame");
                assert_eq!(ready.result, Some(Outcome::ReadyVersion(rustfs_protos::READ_STREAM_VERSION)));
                assert_eq!(current_outbound_tls_state().await.generation, generation);
                if step == 0 {
                    holder.swap(&replacement);
                    // Finish the request half while the server drains the retired connection.
                    drop(tx);
                    let status = responses.message().await.expect_err("rotation");
                    assert_eq!(status.code(), tonic::Code::Aborted);
                    assert_eq!(status.message(), rustfs_protos::READ_STREAM_TLS_RETIRED);
                } else {
                    shutdown.cancel();
                    drop(tx);
                    assert!(responses.message().await.expect("end").is_none());
                }
                drop(responses);
                while !state.transport_closed() {
                    tokio::task::yield_now().await;
                }
            }
        };
        let result = tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, client) }).await;
        rustfs_protos::evict_failed_connection(&addr).await;
        publish_outbound_tls_state(
            TlsGeneration(generation.0 + 1),
            &OutboundTlsMaterial {
                root_ca_pem: previous.root_ca_pem.unwrap_or_default(),
                mtls_identity: previous.mtls_identity,
            },
        )
        .await;
        rustfs_common::set_global_local_node_name(&old).await;
        result.expect("pooled channel replacement");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rpc_auth_stale_boot_epoch_is_retryable_after_signature_verification() {
        let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
        let previous_node_name = rustfs_common::get_global_local_node_name().await;
        let audience = "127.0.0.1:9000";
        let path = "/node_service.NodeService/ReadAll";
        rustfs_common::set_global_local_node_name(audience).await;
        let challenge = uuid::Uuid::new_v4();
        let proof = storage::tonic_boot_epoch_response_headers(audience, challenge).expect("signed epoch proof");
        let epoch = storage::verify_tonic_boot_epoch_response(audience, challenge, &proof).expect("authenticated epoch");
        let stale_epoch = uuid::Uuid::from_u128(epoch.as_u128() ^ 1);
        let signed_headers = |audience: &str, epoch| {
            let mut headers = storage::gen_tonic_signature_headers(audience, "node_service.NodeService", "ReadAll", None)
                .expect("method-bound signature");
            let replay = storage::gen_tonic_replay_scope_headers(
                audience,
                path,
                headers["x-rustfs-timestamp"].to_str().expect("timestamp"),
                headers["x-rustfs-content-sha256"].to_str().expect("body digest"),
                epoch,
            )
            .expect("replay-scoped signature");
            headers.extend(replay);
            headers
        };
        let request = |headers: HeaderMap, peer: Option<SocketAddr>| {
            let mut request = Request::new(());
            request.metadata_mut().as_mut().extend(headers);
            request.extensions_mut().insert(RpcRequestTarget {
                uri: format!("http://{audience}{path}").parse().expect("RPC URI"),
                method: Method::POST,
            });
            // The connection stack stores this optional wrapper, not a bare RemoteAddr.
            request.extensions_mut().insert(peer.map(RemoteAddr));
            request
        };
        let log_file = tempfile::NamedTempFile::new().expect("create RPC auth log capture");
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_ansi(false)
            .with_max_level(Level::TRACE)
            .with_writer(Arc::new(log_file.reopen().expect("open RPC auth log writer")))
            .finish();
        let peer: SocketAddr = "192.0.2.10:51000".parse().expect("test peer address");
        let stale = signed_headers(audience, stale_epoch);
        tracing::subscriber::with_default(subscriber, || {
            let error = check_auth(request(stale.clone(), Some(peer))).expect_err("a stale epoch must still reject the request");
            assert_eq!(error.code(), tonic::Code::Unavailable);
            assert_eq!(error.message(), "RPC boot epoch changed");
            let mut forged = stale.clone();
            forged.insert("x-rustfs-rpc-signature-v3", HeaderValue::from_static("00"));
            let error = check_auth(request(forged, Some(peer))).expect_err("a forged stale-epoch signature must remain terminal");
            assert_eq!(error.code(), tonic::Code::Unauthenticated);
            let error = check_auth(request(signed_headers("127.0.0.1:9001", stale_epoch), Some(peer)))
                .expect_err("a stale epoch must not hide an audience mismatch");
            assert_eq!(error.code(), tonic::Code::Unauthenticated);

            let current = signed_headers(audience, epoch);
            assert!(
                check_auth(request(current.clone(), Some(peer))).is_ok(),
                "a fresh authenticated scope must succeed"
            );
            let error = check_auth(request(current, Some(peer))).expect_err("a same-epoch nonce replay must remain terminal");
            assert_eq!(error.code(), tonic::Code::Unauthenticated);
            let error =
                check_auth(request(stale.clone(), None)).expect_err("a missing peer address must not affect authentication");
            assert_eq!(error.code(), tonic::Code::Unavailable);
        });
        rustfs_common::set_global_local_node_name(&previous_node_name).await;

        let logs = std::fs::read_to_string(log_file.path()).expect("read RPC auth logs");
        let events: Vec<serde_json::Value> = logs
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("valid JSON log event"))
            .filter(|event| event["fields"]["event"] == EVENT_RPC_SIGNATURE_VERIFICATION_FAILED)
            .collect();
        assert_eq!(events.len(), 5, "each authentication rejection must retain its diagnostic event");
        let stale_events: Vec<_> = events
            .iter()
            .filter(|event| event["fields"]["failure_reason"] == "stale_boot_epoch")
            .collect();
        assert_eq!(stale_events.len(), 2);
        for event in &stale_events {
            assert_eq!(event["level"], "WARN");
            assert_eq!(event["fields"]["result"], "retryable_rejection");
            assert_eq!(event["fields"]["rpc_method"], "ReadAll");
        }
        assert_eq!(stale_events[0]["fields"]["peer_addr"], peer.to_string());
        assert_eq!(stale_events[1]["fields"]["peer_addr"], "unknown");
        for event in events
            .iter()
            .filter(|event| event["fields"]["failure_reason"] != "stale_boot_epoch")
        {
            assert_eq!(event["level"], "ERROR");
            assert_eq!(event["fields"]["result"], "rejected");
            assert_eq!(event["fields"]["peer_addr"], peer.to_string());
        }
        assert!(!logs.contains("rpc-http-test-secret"), "logs must not expose the RPC secret");
        for header in ["x-rustfs-signature", "x-rustfs-rpc-signature-v2", "x-rustfs-rpc-signature-v3"] {
            if let Some(signature) = stale.get(header) {
                assert!(
                    !logs.contains(signature.to_str().expect("ASCII signature")),
                    "logs must not expose {header}"
                );
            }
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn authenticated_background_rpc_enforces_receiver_capacity_on_http_and_grpc() {
        use rustfs_concurrency::adaptive::{
            AdaptiveAdmission, FeedbackController, FeedbackObservation, NodeAdmission, ResourcePressure,
        };
        use std::num::NonZeroU16;
        use storage::DiskAPI;

        const CHILD: &str = "RUSTFS_BACKGROUND_MEMORY_RPC_TEST_CHILD";
        const TEST: &str = "server::http::tests::authenticated_background_rpc_enforces_receiver_capacity_on_http_and_grpc";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
                .args(["--exact", TEST, "--nocapture", "--test-threads=1"])
                .env(CHILD, "1")
                .output()
                .expect("isolated process-wide memory owner test");
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success(), "receiver memory integration: {stdout}{stderr}");
            assert!(
                stdout.contains("BACKGROUND_MEMORY_RPC_OK"),
                "missing transport execution evidence: {stdout}"
            );
            return;
        }
        let memory = crate::storage_api::startup::background::BackgroundMemoryBudget::new();
        assert!(memory.install(), "isolated test installs the production process owner once");

        temp_env::async_with_vars(
            [
                ("RUSTFS_INTERNODE_PREWARM", Some("false")),
                ("RUSTFS_INTERNODE_IDEMPOTENT_READ_RETRIES", Some("0")),
            ],
            async {
                let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
                assert!(
                    crate::startup_background::background_node_admission().is_none(),
                    "requires an unpublished owner"
                );
                let root = tempfile::tempdir().expect("receiver disk");
                tokio::fs::create_dir(root.path().join("bucket"))
                    .await
                    .expect("fixture bucket");
                const DATA: &[u8] = b"receiver-owned resource";
                tokio::fs::write(root.path().join("bucket/object"), DATA)
                    .await
                    .expect("fixture object");
                let listener = TcpListener::bind("127.0.0.1:0").await.expect("receiver listener");
                let address = listener.local_addr().expect("receiver address");
                // A URL path needs a leading '/' and forward slashes; a Windows
                // path such as `C:\Users\...` has neither, so it would run into the port.
                let disk_path = root.path().to_string_lossy().replace('\\', "/");
                let disk_path = if disk_path.starts_with('/') {
                    disk_path
                } else {
                    format!("/{disk_path}")
                };
                let mut endpoint =
                    Endpoint::try_from(format!("http://{address}{disk_path}").as_str()).expect("receiver endpoint");
                endpoint.is_local = true;
                endpoint.set_pool_index(0);
                endpoint.set_set_index(0);
                endpoint.set_disk_index(0);
                storage::init_local_disks(EndpointServerPools::from(vec![PoolEndpoints {
                    legacy: false,
                    set_count: 1,
                    drives_per_set: 1,
                    endpoints: Endpoints::from(vec![endpoint.clone()]),
                    cmd_line: "receiver-admission-test".into(),
                    platform: "test".into(),
                }]))
                .await
                .expect("register receiver disk");
                let disk = storage::find_local_disk_by_ref(&endpoint.to_string())
                    .await
                    .expect("registered local disk");
                let physical = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
                let node_owner = NodeAdmission::new(NonZeroU16::MIN);
                let sender_owner = NodeAdmission::new(NonZeroU16::MIN);
                let previous_name = rustfs_common::get_global_local_node_name().await;
                rustfs_common::set_global_local_node_name(&address.to_string()).await;
                let node = InterceptedService::new(NodeServiceServer::new(make_server()), check_auth);
                let fallback =
                    tower::service_fn(|_| async { Ok::<_, Infallible>(Response::new(rustfs_s3_types::Body::empty())) });
                let service = hybrid(
                    InternodeRpcService::new(fallback),
                    RpcRequestPathService::new(Routes::new(node).prepare()),
                );
                let server = tokio::spawn(async move {
                    let mut connections = tokio::task::JoinSet::new();
                    loop {
                        let (socket, _) = listener.accept().await.expect("receiver connection");
                        let service = service.clone();
                        connections.spawn(async move {
                            let _ = ConnBuilder::new(TokioExecutor::new())
                                .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
                                .await;
                        });
                    }
                });
                let mut remote_endpoint = endpoint.clone();
                remote_endpoint.is_local = false;
                let remote = storage::new_disk(
                    &remote_endpoint,
                    &storage::DiskOption {
                        cleanup: false,
                        health_check: false,
                    },
                )
                .await
                .expect("production remote client");
                let mut controller = FeedbackController::new();
                for (generation, phase) in ["disabled", "physical_closed", "memory_closed", "ready", "node_busy"]
                    .into_iter()
                    .enumerate()
                {
                    memory.set_sampled_limit(if phase == "memory_closed" { 0 } else { 4 * 1024 * 1024 }, Duration::from_secs(30));
                    if phase == "physical_closed" {
                        let headers = storage::with_remote_background_io(
                            Some(storage::RemoteBackgroundIo::new(sender_owner.clone())),
                            async {
                                storage::gen_tonic_signature_headers(
                                    &address.to_string(),
                                    "node_service.NodeService",
                                    "ReadAll",
                                    None,
                                )
                            },
                        )
                        .await
                        .expect("early request signature");
                        let mut request = HttpRequest::builder()
                            .method(Method::POST)
                            .uri(format!("http://{address}/node_service.NodeService/ReadAll"))
                            .body(())
                            .expect("early request");
                        request.headers_mut().extend(headers);
                        let mut early_service =
                            RpcRequestPathService::new(tower::service_fn(|request: HttpRequest<()>| async move {
                                let (parts, ()) = request.into_parts();
                                let mut request = Request::new(());
                                request.metadata_mut().as_mut().extend(parts.headers);
                                *request.extensions_mut() = parts.extensions;
                                assert_eq!(
                                    check_auth(request)
                                        .expect_err("request entered before admission was enabled")
                                        .code(),
                                    tonic::Code::ResourceExhausted
                                );
                                Ok::<_, Infallible>(Response::new(Empty::<Bytes>::new()))
                            }));
                        let early_request = early_service.call(request);
                        crate::startup_background::install_background_node_admission_for_test(node_owner.clone());
                        early_request.await.expect("startup race must fail closed");
                    }
                    node_owner.update(
                        &mut controller,
                        Some(FeedbackObservation {
                            generation: u64::try_from(generation + 1).expect("small generation"),
                            max_concurrency: 1,
                            pressure: ResourcePressure::Unknown,
                            completed_units: None,
                        }),
                    );
                    physical.set_limit(if phase == "physical_closed" { 0 } else { 1 });
                    disk.physical_admission()
                        .expect("physical binding")
                        .set_test_capacity(vec![physical.clone()])
                        .expect("renew receiver device plan");
                    let held = (phase == "node_busy").then(|| node_owner.try_acquire().expect("occupy receiver node"));
                    for background in [false, true] {
                        for stream in [false, true] {
                            let operation = async {
                                if stream {
                                    let mut reader = remote.read_file_stream("bucket", "object", 0, DATA.len()).await?;
                                    let mut bytes = Vec::new();
                                    reader.read_to_end(&mut bytes).await?;
                                    Ok(bytes)
                                } else {
                                    remote.read_all("bucket", "object").await.map(|bytes| bytes.to_vec())
                                }
                            };
                            let result = tokio::time::timeout(
                                Duration::from_secs(5),
                                storage::with_remote_background_io(
                                    background.then(|| storage::RemoteBackgroundIo::new(sender_owner.clone())),
                                    operation,
                                ),
                            )
                            .await
                            .expect("receiver must defer without waiting under storage locks");
                            if !background || phase == "ready" {
                                assert_eq!(
                                    result.unwrap_or_else(|error| panic!(
                                        "{phase}, background={background}, stream={stream}: {error}"
                                    )),
                                    DATA,
                                    "{phase}, background={background}, stream={stream}"
                                );
                            } else {
                                assert!(
                                    result.is_err(),
                                    "{phase}, stream={stream}: background request bypassed receiver admission"
                                );
                            }
                            assert_eq!(node_owner.snapshot().active, u32::from(held.is_some()));
                            tokio::time::timeout(Duration::from_secs(1), async {
                                while physical.snapshot().active != 0 {
                                    tokio::task::yield_now().await;
                                }
                            })
                            .await
                            .expect("receiver native I/O and response body must drain");
                            assert_eq!(physical.snapshot().active, 0, "completed response releases receiver device");
                            assert_eq!(memory.snapshot().used, 0, "completed response releases native buffer storage");
                        }
                    }
                    drop(held);
                }
                assert_eq!(node_owner.completed(), Some(2), "failed response bodies do not count completed work");
                assert_eq!(physical.completed(), Some(2));
                let mut upload =
                    reqwest::Url::parse(&format!("http://{address}/rustfs/rpc/put_file_stream")).expect("upload URL");
                upload.query_pairs_mut().extend_pairs([
                    ("disk", endpoint.to_string().as_str()),
                    ("volume", "bucket"),
                    ("path", "incomplete"),
                    ("append", "false"),
                    ("size", "4"),
                ]);
                let headers =
                    storage::with_remote_background_io(Some(storage::RemoteBackgroundIo::new(sender_owner.clone())), async {
                        storage::gen_signature_headers(upload.as_str(), &Method::PUT)
                    })
                    .await
                    .expect("background upload signature");
                let response = reqwest::Client::builder()
                    .no_proxy()
                    .timeout(Duration::from_secs(5))
                    .build()
                    .expect("upload client")
                    .put(upload)
                    .headers(headers)
                    .body("bad")
                    .send()
                    .await
                    .expect("incomplete upload response");
                assert_eq!(response.status(), StatusCode::BAD_REQUEST);
                let message = response.text().await.expect("upload error body");
                assert!(message.contains("body size mismatch"), "unexpected upload failure: {message}");
                assert!(root.path().join("bucket/incomplete").exists(), "file creation completed before failure");
                assert_eq!(node_owner.completed(), Some(2), "failed upload must not count its successful preparation");
                assert_eq!(physical.completed(), Some(2));
                let large = tokio::fs::File::create(root.path().join("bucket/large"))
                    .await
                    .expect("large response fixture");
                const LARGE_LENGTH: usize = 64 * 1024 * 1024;
                large
                    .set_len(u64::try_from(LARGE_LENGTH).expect("fixture length"))
                    .await
                    .expect("sparse response size");
                drop(large);
                let mut reader = storage::with_remote_background_io(
                    Some(storage::RemoteBackgroundIo::new(sender_owner.clone())),
                    remote.read_file_stream("bucket", "large", 0, LARGE_LENGTH),
                )
                .await
                .expect("admitted streaming response");
                let mut first_byte = [1];
                reader.read_exact(&mut first_byte).await.expect("response body started");
                assert_eq!(first_byte, [0]);
                assert_eq!(node_owner.snapshot().active, 0, "stream body cannot retain the handler's node unit");
                assert_eq!(physical.snapshot().active, 1, "escaped response keeps its receiver disk capacity");
                let retained = memory.snapshot().used;
                assert!(
                    retained > 0 && retained <= memory.snapshot().limit,
                    "live response retains bounded receiver storage"
                );
                drop(reader);
                tokio::time::timeout(Duration::from_secs(5), async {
                    while physical.snapshot().active != 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("disconnect must retire the receiver stream and native reads");
                assert_eq!(memory.snapshot().used, 0, "disconnect releases the actual receiver buffer");
                assert_eq!(node_owner.completed(), Some(2), "disconnected body must not count as completed work");
                assert_eq!(physical.completed(), Some(2));
                for (path, length) in [("object", 0), ("large", LARGE_LENGTH)] {
                    let mut reader = storage::with_remote_background_io(
                        Some(storage::RemoteBackgroundIo::new(sender_owner.clone())),
                        remote.read_file_stream("bucket", path, 0, length),
                    )
                    .await
                    .expect("open valid stream before injecting truncation");
                    if length != 0 {
                        reader.read_exact(&mut first_byte).await.expect("bounded body started");
                        let file = tokio::fs::OpenOptions::new()
                            .write(true)
                            .open(root.path().join("bucket/large"))
                            .await
                            .expect("open truncation fixture");
                        file.set_len(1)
                            .await
                            .expect("inject short source after valid response headers");
                    }
                    let mut bytes = Vec::new();
                    let result = reader.read_to_end(&mut bytes).await;
                    if length == 0 {
                        result.expect("unbounded stream reaches EOF");
                        assert_eq!(bytes, DATA);
                    } else {
                        assert!(result.is_err(), "short response must fail its declared Content-Length");
                    }
                    drop(reader);
                    tokio::time::timeout(Duration::from_secs(5), async {
                        while physical.snapshot().active != 0 {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("finished stream releases physical ownership");
                    assert_eq!(node_owner.completed(), Some(3), "only a complete body credits progress");
                    assert_eq!(physical.completed(), Some(3));
                    assert_eq!(memory.snapshot().used, 0);
                }
                let warm_writer = remote
                    .create_file("bucket", "bucket", "writer-capability", 0)
                    .await
                    .expect("negotiate writer authentication before testing payload admission");
                drop(warm_writer);
                let source_disk = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
                memory.set_sampled_limit(0, Duration::ZERO);
                let denied = storage::with_background_resource_unit(
                    source_disk.try_acquire().expect("sender disk admission"),
                    storage::with_remote_background_io(
                        Some(storage::RemoteBackgroundIo::new(sender_owner.clone())),
                        remote.create_file("bucket", "bucket", "client-memory-closed", i64::try_from(DATA.len()).expect("size")),
                    ),
                )
                .await;
                let error = match denied {
                    Ok(_) => panic!("closed sender memory budget must reject the HTTP writer"),
                    Err(error) => error,
                };
                let error = std::io::Error::from(error);
                assert_eq!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock,
                    "sender memory denial remains retryable: {error}"
                );
                assert_eq!(source_disk.snapshot().active, 0);
                assert_eq!(memory.snapshot().used, 0);
                assert!(!root.path().join("bucket/client-memory-closed").exists());
                assert_eq!(node_owner.completed(), Some(3));

                memory.set_sampled_limit(4 * 1024 * 1024, Duration::from_secs(30));
                node_owner.update(
                    &mut controller,
                    Some(FeedbackObservation {
                        generation: 6,
                        max_concurrency: 1,
                        pressure: ResourcePressure::Unknown,
                        completed_units: None,
                    }),
                );
                disk.physical_admission()
                    .expect("physical binding")
                    .set_test_capacity(vec![physical.clone()])
                    .expect("renew upload receiver device plan");
                let mut writer = storage::with_background_resource_unit(
                    source_disk.try_acquire().expect("sender disk admission"),
                    storage::with_remote_background_io(
                        Some(storage::RemoteBackgroundIo::new(sender_owner.clone())),
                        remote.create_file("bucket", "bucket", "accounted-upload", i64::try_from(DATA.len()).expect("size")),
                    ),
                )
                .await
                .expect("admitted production HTTP writer");
                assert_eq!(source_disk.snapshot().active, 0, "escaped HTTP writer retains only memory ownership");
                assert_eq!(memory.snapshot().used, 1024 * 1024, "sender reserves the whole pending chunk");
                writer
                    .write_all(DATA)
                    .await
                    .expect("write authenticated body after leaving sender scope");
                tokio::time::timeout(Duration::from_secs(5), writer.shutdown())
                    .await
                    .expect("bounded authenticated upload")
                    .expect("authenticated upload completes");
                drop(writer);
                tokio::time::timeout(Duration::from_secs(5), async {
                    while memory.snapshot().used != 0 || physical.snapshot().active != 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("sender frames and receiver native writes release their storage");
                assert_eq!(
                    tokio::fs::read(root.path().join("bucket/accounted-upload"))
                        .await
                        .expect("uploaded bytes"),
                    DATA
                );
                assert_eq!(node_owner.completed(), Some(4), "complete authenticated upload earns one completion");
                assert_eq!(physical.completed(), Some(4));
                remote.close().await.expect("close remote client");
                disk.close().await.expect("stop receiver disk monitors");
                server.abort();
                assert!(server.await.expect_err("stop fixture server").is_cancelled());
                rustfs_common::set_global_local_node_name(&previous_name).await;
            },
        )
        .await;
        println!("BACKGROUND_MEMORY_RPC_OK");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rpc_auth_read_all_recovers_after_stale_boot_epoch() {
        use storage::DiskAPI;

        temp_env::async_with_vars(
            [
                ("RUSTFS_INTERNODE_IDEMPOTENT_READ_RETRIES", Some("1")),
                ("RUSTFS_INTERNODE_PREWARM", Some("false")),
            ],
            async {
                let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
                let listener = TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind ReadAll epoch recovery peer");
                let addr = listener.local_addr().expect("ReadAll recovery address");
                let audience = addr.to_string();
                let previous_node_name = rustfs_common::get_global_local_node_name().await;
                rustfs_common::set_global_local_node_name(&audience).await;
                let challenge = uuid::Uuid::new_v4();
                let proof = storage::tonic_boot_epoch_response_headers(&audience, challenge).expect("current epoch proof");
                let epoch = storage::verify_tonic_boot_epoch_response(&audience, challenge, &proof).expect("current epoch");
                let stale_epoch = uuid::Uuid::from_u128(epoch.as_u128() ^ 1);
                let admitted = Arc::new(AtomicUsize::new(0));
                let admitted_by_server = Arc::clone(&admitted);
                let node = InterceptedService::new(NodeServiceServer::new(make_server()), move |request: Request<()>| {
                    let request = check_auth(request)?;
                    assert!(
                        request.extensions().get::<Option<RemoteAddr>>().copied().flatten().is_some(),
                        "production auth must receive the connection's optional peer address"
                    );
                    admitted_by_server.fetch_add(1, Ordering::SeqCst);
                    Ok(request)
                });
                let scopes = Arc::new(Mutex::new(Vec::new()));
                let observed_scopes = Arc::clone(&scopes);
                let service = ServiceBuilder::new()
                    .map_request(move |mut request: HttpRequest<hyper::body::Incoming>| {
                        assert_eq!(request.uri().path(), "/node_service.NodeService/ReadAll");
                        let mut scopes = observed_scopes.lock().expect("captured replay scopes");
                        if scopes.is_empty() {
                            assert!(
                                !request.headers().contains_key("x-rustfs-rpc-boot-epoch"),
                                "the fresh peer must start without a cached epoch"
                            );
                            // Inject a correctly signed stale scope at the transport boundary.
                            // The retry must learn its scope from the real server response proof.
                            let replay = storage::gen_tonic_replay_scope_headers(
                                &audience,
                                request.uri().path(),
                                request.headers()["x-rustfs-timestamp"].to_str().expect("timestamp"),
                                request.headers()["x-rustfs-content-sha256"].to_str().expect("body digest"),
                                stale_epoch,
                            )
                            .expect("signed stale scope");
                            request.headers_mut().extend(replay);
                        }
                        let parse_uuid = |name: &str| {
                            uuid::Uuid::parse_str(request.headers()[name].to_str().expect("UUID header"))
                                .expect("valid replay scope UUID")
                        };
                        scopes.push((parse_uuid("x-rustfs-rpc-boot-epoch"), parse_uuid("x-rustfs-rpc-replay-nonce")));
                        request
                    })
                    .service(RpcRequestPathService::new(Routes::new(node).prepare()));
                let server = tokio::spawn(async move {
                    let mut connections = tokio::task::JoinSet::new();
                    loop {
                        // A retried bulk read can use a different physical channel.
                        let Ok((socket, peer)) = listener.accept().await else {
                            break;
                        };
                        let service = ServiceBuilder::new()
                            .layer(AddExtensionLayer::new(Some(RemoteAddr(peer))))
                            .service(service.clone());
                        connections.spawn(async move {
                            let _ = ConnBuilder::new(TokioExecutor::new())
                                .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
                                .await;
                        });
                    }
                });
                let mut endpoint =
                    Endpoint::try_from(format!("http://{addr}/missing-read-all-disk").as_str()).expect("ReadAll remote endpoint");
                endpoint.is_local = false;
                let disk = storage::new_disk(
                    &endpoint,
                    &storage::DiskOption {
                        cleanup: false,
                        health_check: false,
                    },
                )
                .await
                .expect("production remote disk client");
                let result = tokio::time::timeout(Duration::from_secs(10), disk.read_all("bucket", "object")).await;
                server.abort();
                let _ = server.await;
                rustfs_common::set_global_local_node_name(&previous_node_name).await;

                let error = result
                    .expect("bounded ReadAll retry must complete")
                    .expect_err("missing disk must remain an error");
                assert_eq!(
                    error.to_string(),
                    "io error io error cannot find disk",
                    "the retry must reach the real ReadAll missing-disk handler"
                );
                let scopes = scopes.lock().expect("captured replay scopes");
                assert_eq!(scopes.len(), 2, "stale epoch recovery must use one bounded retry");
                assert_eq!(scopes[0].0, stale_epoch);
                assert_eq!(scopes[1].0, epoch, "the retry must use the authenticated response epoch");
                assert_ne!(scopes[0].1, scopes[1].1, "the retry must carry a fresh replay nonce");
                assert_eq!(admitted.load(Ordering::SeqCst), 1, "the stale request must not reach the handler");
            },
        )
        .await;
    }

    #[test]
    fn rpc_auth_resource_exhaustion_does_not_report_invalid_credentials() {
        for source in [
            storage::RpcReplayCacheAdmissionError::Capacity,
            storage::RpcReplayCacheAdmissionError::MemoryBudget,
        ] {
            let error = std::io::Error::new(std::io::ErrorKind::WouldBlock, source);
            let status = rpc_auth_failure_status(&error);
            assert_eq!(status.code(), tonic::Code::ResourceExhausted);
            let api = crate::error::ApiError::from(crate::storage_api::error::StorageError::from(status));
            let response = s3s::S3Error::from(api);
            assert_eq!(response.status_code(), Some(http::StatusCode::SERVICE_UNAVAILABLE));
        }
        for message in [
            "RPC request replay detected",
            "Invalid RPC v2 signature",
            "Missing signature header",
        ] {
            assert_eq!(
                rpc_auth_failure_status(&std::io::Error::other(message)).code(),
                tonic::Code::Unauthenticated
            );
        }
        assert_eq!(
            rpc_auth_failure_status(&std::io::Error::other("RPC boot epoch is stale")).code(),
            tonic::Code::Unavailable
        );
    }

    #[test]
    fn rpc_auth_failure_verified_signature_classifies_post_hmac_errors_only() {
        for error in [
            std::io::Error::new(std::io::ErrorKind::WouldBlock, storage::RpcReplayCacheAdmissionError::Capacity),
            std::io::Error::new(std::io::ErrorKind::WouldBlock, storage::RpcReplayCacheAdmissionError::MemoryBudget),
            std::io::Error::new(std::io::ErrorKind::OutOfMemory, "replay cache allocation failed"),
            std::io::Error::other("RPC boot epoch is stale"),
            std::io::Error::other("RPC replay-scoped authentication required"),
            std::io::Error::other("RPC request replay detected"),
            std::io::Error::other("RPC replay cache unavailable"),
            std::io::Error::other("RPC request timestamp expired after clock regression"),
        ] {
            let reason = storage::tonic_rpc_auth_failure_reason(&error);
            assert!(
                rpc_auth_failure_verified_signature(&error, reason),
                "post-HMAC error ({reason}) must allow boot-epoch/capability proofs"
            );
        }

        for error in [
            std::io::Error::other("Missing signature header"),
            std::io::Error::other("Invalid signature"),
            std::io::Error::other("RPC v2 authentication required"),
            std::io::Error::other("Invalid RPC v2 signature"),
            std::io::Error::other("Invalid RPC replay scope signature"),
            std::io::Error::other("Request timestamp expired"),
            std::io::Error::other("Missing RPC boot epoch"),
            std::io::Error::other("RPC background admission requires v2 authentication"),
            std::io::Error::other("opaque failure"),
        ] {
            let reason = storage::tonic_rpc_auth_failure_reason(&error);
            assert!(
                !rpc_auth_failure_verified_signature(&error, reason),
                "pre-HMAC error ({reason}) must never receive boot-epoch/capability proofs"
            );
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rpc_boot_epoch_proof_requires_verified_request_signature() {
        let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
        let previous_node_name = rustfs_common::get_global_local_node_name().await;
        let audience = "127.0.0.1:9000";
        let ping = "/node_service.NodeService/Ping";
        let read_all = "/node_service.NodeService/ReadAll";
        rustfs_common::set_global_local_node_name(audience).await;

        let node = InterceptedService::new(NodeServiceServer::new(make_server()), check_auth);
        let mut service = RpcRequestPathService::new(Routes::new(node).prepare());

        let epoch_probe_challenge = uuid::Uuid::new_v4();
        let current_epoch = storage::verify_tonic_boot_epoch_response(
            audience,
            epoch_probe_challenge,
            &storage::tonic_boot_epoch_response_headers(audience, epoch_probe_challenge).expect("current epoch proof"),
        )
        .expect("current boot epoch");
        let stale_epoch = uuid::Uuid::from_u128(current_epoch.as_u128() ^ 1);

        let signed_v2 = storage::gen_tonic_signature_headers(audience, "node_service.NodeService", "Ping", None)
            .expect("method-bound signature");
        let mut signed_v3_current = signed_v2.clone();
        signed_v3_current.extend(
            storage::gen_tonic_replay_scope_headers(
                audience,
                ping,
                signed_v2["x-rustfs-timestamp"].to_str().expect("timestamp"),
                signed_v2["x-rustfs-content-sha256"].to_str().expect("body digest"),
                current_epoch,
            )
            .expect("current-epoch replay-scoped signature"),
        );
        let signed_v3_replay = signed_v3_current.clone();
        let mut signed_v3_stale = signed_v2.clone();
        signed_v3_stale.extend(
            storage::gen_tonic_replay_scope_headers(
                audience,
                ping,
                signed_v2["x-rustfs-timestamp"].to_str().expect("timestamp"),
                signed_v2["x-rustfs-content-sha256"].to_str().expect("body digest"),
                stale_epoch,
            )
            .expect("stale-epoch replay-scoped signature"),
        );
        let mut forged_v2 = signed_v2.clone();
        forged_v2.insert("x-rustfs-rpc-signature-v2", HeaderValue::from_static("invalid"));
        let mut forged_v3 = signed_v3_stale.clone();
        forged_v3.insert("x-rustfs-rpc-signature-v3", HeaderValue::from_static("invalid"));
        let cross_method = signed_v2.clone();
        let unrouted_signed = signed_v2.clone();

        for (label, path, headers, expect_proof) in [
            ("signed v2 ping", ping, signed_v2, true),
            ("signed v3 current epoch ping", ping, signed_v3_current, true),
            ("replayed signed v3 ping", ping, signed_v3_replay, true),
            ("signed v3 stale epoch ping", ping, signed_v3_stale, true),
            ("forged v2 ping", ping, forged_v2, false),
            ("forged v3 ping", ping, forged_v3, false),
            ("cross-method v2 read_all", read_all, cross_method, false),
            ("unsigned ping", ping, HeaderMap::new(), false),
            ("unrouted unsigned", "/unrouted.Service/Method", HeaderMap::new(), false),
            ("unrouted signed", "/unrouted.Service/Method", unrouted_signed, false),
        ] {
            let challenge = uuid::Uuid::new_v4();
            let mut request = HttpRequest::builder()
                .method(Method::POST)
                .uri(format!("http://{audience}{path}"))
                .header("content-type", "application/grpc")
                .header("x-rustfs-rpc-boot-epoch-challenge", challenge.to_string())
                .header("x-rustfs-rpc-msgpack-manifest-request", "msgpack-compat-manifest-v1")
                .body(Empty::<Bytes>::new())
                .expect("request");
            request.headers_mut().extend(headers);
            let response = service.call(request).await.expect("response");
            if expect_proof {
                let verified_epoch = storage::verify_tonic_boot_epoch_response(audience, challenge, response.headers())
                    .unwrap_or_else(|err| panic!("{label} must receive verifiable boot-epoch proof: {err}"));
                assert_eq!(verified_epoch, current_epoch, "{label} must return current boot epoch");
                assert!(
                    response.headers().contains_key("x-rustfs-rpc-replay-cache-capability-proof"),
                    "{label} must receive replay-cache capability proof"
                );
                assert!(
                    response
                        .headers()
                        .contains_key("x-rustfs-rpc-msgpack-manifest-capability-proof"),
                    "{label} must receive requested msgpack capability proof"
                );
                continue;
            }
            for name in [
                "x-rustfs-rpc-boot-epoch",
                "x-rustfs-rpc-boot-epoch-proof",
                "x-rustfs-rpc-replay-cache-capability",
                "x-rustfs-rpc-replay-cache-capability-proof",
                "x-rustfs-rpc-msgpack-manifest-capability",
                "x-rustfs-rpc-msgpack-manifest-capability-proof",
                storage::RPC_CAPABILITY_BITSET_HEADER,
                storage::RPC_CAPABILITY_BITSET_PROOF_HEADER,
            ] {
                assert!(
                    !response.headers().contains_key(name),
                    "{label} ({path}) must not return {name} to an unverified caller"
                );
            }
        }

        // Verify that a configured fleet topology emits a verifiable capability bitset proof
        // only after request HMAC verification and leaves active_writer_bits at 0 in PR 1.
        let topology_fingerprint = "rpc-http-test-topology-sha256";
        let capability_node = InterceptedService::new(NodeServiceServer::new(make_server()), check_auth);
        let mut capability_service =
            RpcRequestPathService::with_test_topology_fingerprint(Routes::new(capability_node).prepare(), topology_fingerprint);
        let signed_ping = storage::gen_tonic_signature_headers(audience, "node_service.NodeService", "Ping", None)
            .expect("signed ping headers");
        let cap_challenge = uuid::Uuid::new_v4();
        let mut verified_req = HttpRequest::builder()
            .method(Method::POST)
            .uri(format!("http://{audience}{ping}"))
            .header("content-type", "application/grpc")
            .header("x-rustfs-rpc-boot-epoch-challenge", cap_challenge.to_string())
            .body(Empty::<Bytes>::new())
            .expect("verified capability request");
        verified_req.headers_mut().extend(signed_ping);
        let verified_resp = capability_service
            .call(verified_req)
            .await
            .expect("verified capability response");
        let observed = storage::verify_tonic_peer_capability_bitset_response(
            audience,
            cap_challenge,
            topology_fingerprint,
            verified_resp.headers(),
        )
        .expect("verified RPC response must carry a valid capability bitset proof");
        assert_eq!(
            observed,
            storage::PeerCapabilityBitsetObservation::Supported(storage::AuthenticatedPeerCapabilityBitset {
                boot_epoch: current_epoch,
                bitset_version: storage::RPC_CAPABILITY_BITSET_VERSION_V1,
                supported_reader_bits: storage::FleetCapabilityRuntime::local_supported_reader_bits(),
                active_writer_bits: storage::CapabilityBits::EMPTY,
            })
        );
        assert!(
            storage::verify_tonic_peer_capability_bitset_response(
                audience,
                cap_challenge,
                "mismatched-topology-sha256",
                verified_resp.headers(),
            )
            .is_err(),
            "capability bitset proof must reject mismatched topology fingerprint"
        );

        let unverified_req = HttpRequest::builder()
            .method(Method::POST)
            .uri(format!("http://{audience}{ping}"))
            .header("content-type", "application/grpc")
            .header("x-rustfs-rpc-boot-epoch-challenge", uuid::Uuid::new_v4().to_string())
            .body(Empty::<Bytes>::new())
            .expect("unverified capability request");
        let unverified_resp = capability_service
            .call(unverified_req)
            .await
            .expect("unverified capability response");
        assert!(!unverified_resp.headers().contains_key(storage::RPC_CAPABILITY_BITSET_HEADER));
        assert!(
            !unverified_resp
                .headers()
                .contains_key(storage::RPC_CAPABILITY_BITSET_PROOF_HEADER)
        );

        // Verify that a post-HMAC ResourceExhausted rejection from background admission still
        // raises `RpcSignatureVerified` so the peer does not falsely revoke capabilities.
        let bg_owner = rustfs_concurrency::adaptive::NodeAdmission::new(std::num::NonZeroU16::MIN);
        let bg_headers = storage::with_remote_background_io(Some(storage::RemoteBackgroundIo::new(bg_owner)), async {
            storage::gen_tonic_signature_headers(audience, "node_service.NodeService", "ReadAll", None)
        })
        .await
        .expect("signed background RPC headers");
        let verified_marker = RpcSignatureVerified::default();
        let mut bg_request = Request::new(());
        bg_request.metadata_mut().as_mut().extend(bg_headers);
        bg_request.extensions_mut().insert(RpcRequestTarget {
            uri: format!("http://{audience}{read_all}").parse().expect("RPC URI"),
            method: Method::POST,
        });
        bg_request.extensions_mut().insert(verified_marker.clone());
        let bg_error = check_auth(bg_request).expect_err("background request without admission token must reject");
        assert_eq!(bg_error.code(), tonic::Code::ResourceExhausted);
        assert!(
            verified_marker.is_verified(),
            "post-HMAC ResourceExhausted rejection must still mark RpcSignatureVerified"
        );

        rustfs_common::set_global_local_node_name(&previous_node_name).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rpc_auth_rejection_records_failure_reason_metric() {
        let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
        let previous_node_name = rustfs_common::get_global_local_node_name().await;
        rustfs_common::set_global_local_node_name("127.0.0.1:9000").await;
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        with_local_recorder(&recorder, || {
            let mut request = Request::new(());
            request.extensions_mut().insert(RpcRequestTarget {
                uri: "http://127.0.0.1:9000/node_service.NodeService/ReadAll"
                    .parse()
                    .expect("test RPC URI should parse"),
                method: Method::POST,
            });
            let error = check_auth(request).expect_err("missing signature must be rejected");
            assert_eq!(error.code(), tonic::Code::Unauthenticated);
            assert_eq!(error.message(), "No valid auth token");
        });

        let entries: Vec<_> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(composite, _, _, _)| composite.key().name() == "rustfs_system_network_internode_rpc_auth_failures_total")
            .collect();
        assert_eq!(entries.len(), 1);
        let labels: HashMap<_, _> = entries[0]
            .0
            .key()
            .labels()
            .map(|label| (label.key().to_string(), label.value().to_string()))
            .collect();
        assert_eq!(labels.get("operation").map(String::as_str), Some(INTERNODE_OPERATION_GRPC_READ_ALL));
        assert_eq!(labels.get("backend").map(String::as_str), Some(INTERNODE_TRANSPORT_BACKEND_GRPC));
        assert_eq!(labels.get("failure_reason").map(String::as_str), Some("missing_v1_signature"));
        assert!(labels.get("server").is_some_and(|value| !value.is_empty()));

        rustfs_common::set_global_local_node_name(&previous_node_name).await;
    }

    /// Rolling-upgrade compatibility anchor for <https://github.com/rustfs/backlog/issues/1327>:
    /// a legacy-only peer (constant-target signature, no v2 headers) must keep authenticating
    /// through the real production path (`check_auth` + `RpcRequestTarget` extension), and every
    /// such acceptance must increment the v1-fallback convergence counter exactly once. That
    /// counter reading zero fleet-wide is the precondition for ever enabling
    /// `RUSTFS_INTERNODE_RPC_SIGNATURE_STRICT`.
    #[tokio::test]
    #[serial_test::serial]
    async fn rpc_auth_accepts_legacy_only_peer_and_counts_v1_fallback() {
        use rustfs_io_metrics::internode_metrics::global_internode_metrics;

        let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
        let previous_node_name = rustfs_common::get_global_local_node_name().await;
        rustfs_common::set_global_local_node_name("127.0.0.1:9000").await;

        // Exactly what an old peer sends on the gRPC plane: the legacy constant-target signature
        // and timestamp headers, nothing else.
        let legacy_headers = storage::gen_signature_headers(TONIC_RPC_PREFIX, &Method::GET).expect("legacy headers should build");
        let mut request = Request::new(());
        request.metadata_mut().as_mut().extend(legacy_headers);
        request.extensions_mut().insert(RpcRequestTarget {
            uri: "http://127.0.0.1:9000/node_service.NodeService/Ping"
                .parse()
                .expect("test RPC URI should parse"),
            method: Method::POST,
        });

        let before = global_internode_metrics().snapshot().signature_v1_fallback_total;
        assert!(
            check_auth(request).is_ok(),
            "a legacy-only peer must keep authenticating during rolling upgrades"
        );
        let after = global_internode_metrics().snapshot().signature_v1_fallback_total;
        assert_eq!(
            after,
            before + 1,
            "an accepted legacy-only request must increment signature_v1_fallback_total exactly once"
        );

        rustfs_common::set_global_local_node_name(&previous_node_name).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn scoped_dirty_usage_peer_probe_reaches_handler_through_production_auth() {
        let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind scoped ACK auth test");
        let addr = listener.local_addr().expect("listener address");
        let previous_node_name = rustfs_common::get_global_local_node_name().await;
        rustfs_common::set_global_local_node_name(&addr.to_string()).await;
        let node = NodeServiceServer::new(make_server());
        let scanner = InterceptedService::new(storage::tonic_service::make_scanner_control_server(), check_auth);
        let service = RpcRequestPathService::new(node_rpc_routes(node, Routes::new(scanner)));
        let service = crate::server::ReadinessGateLayer::new(Arc::new(rustfs_common::GlobalReadiness::new())).layer(service);
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("accept test connection");
            ConnBuilder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
                .await
                .expect("serve scoped ACK auth test");
        });
        let host = rustfs_utils::XHost::try_from(addr.to_string()).expect("peer address");
        let client = storage::PeerRestClient::new(host, format!("http://{addr}"));
        let result = client
            .scanner_scoped_dirty_usage_capability(
                "11111111-1111-1111-1111-111111111111".to_string(),
                "a".repeat(32),
                vec![ScannerScopedDirtyUsageAckEntry {
                    bucket: "photos".to_string(),
                    bucket_incarnation: uuid::Uuid::from_u128(0x11111111111111111111111111111111),
                    generation: 8,
                }],
            )
            .await;
        client.evict_connection().await;
        server.abort();
        let _ = server.await;
        rustfs_common::set_global_local_node_name(&previous_node_name).await;
        let error = result
            .expect_err("probe must fail closed without the requested storage owner")
            .to_string();
        assert!(
            error.contains("storage layer is not initialized") || error.contains("scoped dirty usage peer or process changed"),
            "signed probe must pass production path authentication and reach owner validation: {error}"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn cold_delete_recovery_discovery_uses_production_body_auth() {
        use storage::DiskAPI;
        temp_env::async_with_vars([("RUSTFS_INTERNODE_RPC_BODY_DIGEST_STRICT", Some("false"))], async {
            let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind recovery RPC peer");
            let addr = listener.local_addr().expect("recovery RPC address");
            let previous_node_name = rustfs_common::get_global_local_node_name().await;
            rustfs_common::set_global_local_node_name(&addr.to_string()).await;
            let node = NodeServiceServer::new(make_server());
            let service = RpcRequestPathService::new(node_rpc_routes(node, Routes::default()));
            let server = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.expect("accept recovery RPC connection");
                ConnBuilder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
                    .await
                    .expect("serve recovery RPC connection");
            });
            let mut endpoint =
                Endpoint::try_from(format!("http://{addr}/cold-recovery-disk").as_str()).expect("remote recovery endpoint");
            endpoint.is_local = false;
            let disk = storage::new_disk(
                &endpoint,
                &storage::DiskOption {
                    cleanup: false,
                    health_check: false,
                },
            )
            .await
            .expect("production remote disk client");
            // Recovery may race a heal-control peer-state refresh, before another
            // authenticated response has repopulated the shared peer state.
            let result = disk.discover_delete_transactions("cold-recovery-bucket", None, None, 1).await;
            server.abort();
            let _ = server.await;
            rustfs_common::set_global_local_node_name(&previous_node_name).await;
            assert!(
                matches!(result, Err(crate::storage_api::error::DiskError::DiskNotFound)),
                "the cold request must pass production authentication and reach the missing-disk handler: {result:?}"
            );
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn peer_rest_heal_control_uses_production_auth_and_keeps_validation_errors_online() {
        let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = listener.local_addr().expect("listener address should be available");
        let previous_node_name = rustfs_common::get_global_local_node_name().await;
        rustfs_common::set_global_local_node_name(&addr.to_string()).await;

        let endpoint_pools = EndpointServerPools::from(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 1,
            endpoints: Endpoints::from(vec![{
                let mut endpoint = Endpoint::try_from("http://node-a:9000/disk1").expect("test endpoint should parse");
                endpoint.set_pool_index(0);
                endpoint.set_set_index(0);
                endpoint.set_disk_index(0);
                endpoint
            }]),
            cmd_line: String::new(),
            platform: String::new(),
        }]);
        let fingerprint = heal_topology_fingerprint(&endpoint_pools).expect("test topology should hash");
        let (heal_control_server, endpoint_pools_source) = make_heal_control_server_for_source();
        let node_service = NodeServiceServer::new(make_server());
        let heal_control_service = InterceptedService::new(
            HealControlServiceServer::new(heal_control_server)
                .max_decoding_message_size(rustfs_protos::HEAL_CONTROL_RPC_MAX_MESSAGE_SIZE)
                .max_encoding_message_size(rustfs_protos::HEAL_CONTROL_RPC_MAX_MESSAGE_SIZE),
            check_auth,
        );
        let service = RpcRequestPathService::new(node_rpc_routes(node_service, Routes::new(heal_control_service)));
        let service = crate::server::ReadinessGateLayer::new(Arc::new(rustfs_common::GlobalReadiness::new())).layer(service);
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("test server should accept a connection");
            let builder = ConnBuilder::new(TokioExecutor::new());
            builder
                .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
                .await
                .expect("test connection should complete");
        });

        let grid_host = format!("http://{addr}");
        let host = rustfs_utils::XHost::try_from(addr.to_string()).expect("test address should resolve");
        let client = storage::PeerRestClient::new(host, grid_host);
        let not_ready = client
            .probe_heal_control(fingerprint.clone())
            .await
            .expect_err("an uninitialized topology must fail closed");
        assert!(not_ready.to_string().contains("topology is not initialized"));
        assert!(!not_ready.to_string().contains("temporarily offline"));
        *endpoint_pools_source.write().await = Some(endpoint_pools);

        for _ in 0..2 {
            let error = client
                .heal_control(rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION, "fingerprint".to_string(), b"query".to_vec())
                .await
                .expect_err("a divergent topology must fail closed");
            let message = error.to_string();
            assert!(message.contains("topology does not match"));
            assert!(!message.contains("temporarily offline"));
        }
        client
            .probe_heal_control(fingerprint.clone())
            .await
            .expect("production client should accept an exact capability acknowledgement");

        let mismatch = client
            .probe_heal_control("different-topology".to_string())
            .await
            .expect_err("a divergent topology must fail closed");
        assert!(mismatch.to_string().contains("topology does not match"));
        assert!(!mismatch.to_string().contains("temporarily offline"));

        for unsupported_version in [
            rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION - 1,
            rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION + 1,
        ] {
            let unsupported = client
                .heal_control(
                    unsupported_version,
                    fingerprint.clone(),
                    rustfs_protos::heal_control_capability_probe(&[9; 16]),
                )
                .await
                .expect_err("an unsupported protocol version must fail closed");
            assert!(unsupported.to_string().contains("unsupported heal control protocol version"));
            assert!(!unsupported.to_string().contains("temporarily offline"));
        }

        client
            .probe_heal_control(fingerprint)
            .await
            .expect("semantic probe failures must not mark a reachable peer offline");

        client.evict_connection().await;
        server.abort();
        rustfs_common::set_global_local_node_name(&previous_node_name).await;
    }

    struct MarkerService {
        name: &'static str,
        hits: Arc<Mutex<Vec<&'static str>>>,
    }

    impl MarkerService {
        fn new(name: &'static str, hits: Arc<Mutex<Vec<&'static str>>>) -> Self {
            Self { name, hits }
        }
    }

    impl Clone for MarkerService {
        fn clone(&self) -> Self {
            self.hits.lock().expect("hits").push("clone");
            Self::new(self.name, Arc::clone(&self.hits))
        }
    }

    impl<ReqBody> Service<HttpRequest<ReqBody>> for MarkerService {
        type Response = Response<Full<Bytes>>;
        type Error = Infallible;
        type Future = Ready<std::result::Result<Response<Full<Bytes>>, Infallible>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
            self.hits.lock().expect("hits").push("ready");
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: HttpRequest<ReqBody>) -> Self::Future {
            self.hits.lock().expect("hits").push(self.name);
            std::future::ready(Ok(Response::builder()
                .status(StatusCode::OK)
                .body(Full::from(Bytes::from_static(self.name.as_bytes())))
                .expect("response")))
        }
    }

    #[test]
    fn test_service_builder_order_regression_for_response_extensions() {
        let request = HttpRequest::builder().uri("/bucket/archive.zip").body(()).expect("request");

        let mut broken_order = ServiceBuilder::new()
            .layer(PathCategoryInjectionLayer)
            .layer(ObserveCategoryLayer)
            .service(OkService);

        let broken_response = futures::executor::block_on(broken_order.call(request)).expect("response");
        assert_eq!(
            broken_response.headers().get("x-category-seen").and_then(|v| v.to_str().ok()),
            Some("false")
        );

        let request = HttpRequest::builder().uri("/bucket/archive.zip").body(()).expect("request");

        let mut fixed_order = ServiceBuilder::new()
            .layer(ObserveCategoryLayer)
            .layer(PathCategoryInjectionLayer)
            .service(OkService);

        let fixed_response = futures::executor::block_on(fixed_order.call(request)).expect("response");
        assert_eq!(
            fixed_response.headers().get("x-category-seen").and_then(|v| v.to_str().ok()),
            Some("true")
        );
    }

    #[tokio::test]
    async fn path_dispatch_only_clones_and_polls_the_selected_stack() {
        let hits = Arc::new(Mutex::new(Vec::new()));
        let service = PathDispatchService::new(
            MarkerService::new("external", Arc::clone(&hits)),
            Some(MarkerService::new("internode", Arc::clone(&hits))),
            Arc::default(),
        );
        for (path, expected) in [
            (crate::server::RPC_PREFIX, "internode"),
            ("/rustfs/rpc/put_file_stream", "internode"),
            ("/bucket/object.txt", "external"),
            ("/rustfs/rpcx", "external"),
        ] {
            let request = HttpRequest::builder().uri(path).body(()).expect("request");
            hyper::service::Service::call(&service, request).await.expect("response");
            let mut hits = hits.lock().expect("hits");
            assert_eq!(*hits, ["clone", "ready", expected], "{path}");
            hits.clear();
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn vector_drain_keeps_signed_ping_available_and_rejects_unsigned_peers() {
        use crate::server::vector::peer_worker_status;
        use rustfs_protos::proto_gen::node_service::{PingRequest, node_service_client::NodeServiceClient};

        let _ = rustfs_credentials::set_global_rpc_secret(uuid::Uuid::new_v4().to_string());
        let previous = rustfs_common::get_global_local_node_name().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{addr}");
        rustfs_common::set_global_local_node_name(&addr.to_string()).await;
        let slot = ServerContextSlot::new();
        let stopping = tokio_util::sync::CancellationToken::new();
        let owner = slot.track_vector_worker(&stopping);
        let stopped = Arc::new(AtomicBool::new(false));
        let gate = stopped.clone();
        let node = InterceptedService::new(NodeServiceServer::new(make_server_for_slot(slot)), check_auth);
        let rpc = RpcRequestPathService::new(Routes::new(node).prepare());
        let server = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            while let Ok((socket, peer)) = listener.accept().await {
                let service = ServiceBuilder::new()
                    .layer(AddExtensionLayer::new(Some(RemoteAddr(peer))))
                    .map_response(|res: Response<RpcCompletionBody<tonic::body::Body>>| res.map(BodyExt::boxed_unsync))
                    .service(rpc.clone());
                let service = PathDispatchService::new(service.clone(), Some(service), gate.clone());
                connections.spawn(async move {
                    let _ = ConnBuilder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        let observed = tokio::time::timeout(Duration::from_secs(10), async {
            let running = peer_worker_status(&url).await;
            stopping.cancel();
            stopped.store(true, Ordering::Release);
            let draining = peer_worker_status(&url).await;
            let channel = tonic::transport::Endpoint::from_shared(url.clone()).unwrap().connect_lazy();
            let mut client = NodeServiceClient::new(channel);
            let unsigned = client
                .ping(PingRequest {
                    version: 1,
                    body: Bytes::new(),
                })
                .await;
            drop(owner);
            (running, draining, unsigned, peer_worker_status(&url).await)
        })
        .await;
        server.abort();
        let _ = server.await;
        rustfs_common::set_global_local_node_name(&previous).await;
        let (running, draining, unsigned, finished) = observed.expect("bounded peer observation");
        assert_eq!(running.as_deref(), Some("running"));
        assert_eq!(draining.as_deref(), Some("draining"));
        assert_eq!(unsigned.unwrap_err().code(), tonic::Code::Unauthenticated);
        assert_eq!(finished, None);
    }

    #[tokio::test]
    async fn draining_data_listener_accepts_only_internode_calls_on_existing_connections() {
        let hits = Arc::new(Mutex::new(Vec::new()));
        let stopped = Arc::new(AtomicBool::new(false));
        let service = PathDispatchService::new(
            MarkerService::new("external", Arc::clone(&hits)),
            Some(MarkerService::new("internode", Arc::clone(&hits))),
            Arc::clone(&stopped),
        );
        let accepted = hyper::service::Service::call(&service, HttpRequest::new(()));
        stopped.store(true, Ordering::Release);
        assert_eq!(accepted.await.unwrap().status(), StatusCode::OK);
        hits.lock().unwrap().clear();
        for (path, grpc, lane) in [
            ("/bucket/object", false, None),
            ("/bucket/object", true, None),
            ("/rustfs/rpcx", false, None),
            ("/node_service.NodeService/Lock", false, None),
            ("/rustfs/rpc/put_file_stream", false, Some("internode")),
            ("/node_service.NodeService/Lock", true, Some("external")),
            (rustfs_protos::READ_STREAM_PATH, true, Some("external")),
            (rustfs_protos::RENAME_STREAM_PATH, true, Some("external")),
        ] {
            let mut request = HttpRequest::builder().uri(path).version(Version::HTTP_2);
            if grpc {
                request = request.header(http::header::CONTENT_TYPE, "application/grpc");
            }
            let response = hyper::service::Service::call(&service, request.body(()).unwrap())
                .await
                .unwrap();
            let mut hits = hits.lock().unwrap();
            if let Some(lane) = lane {
                assert_eq!(response.status(), StatusCode::OK, "{path}");
                assert_eq!(*hits, ["clone", "ready", lane], "{path}");
            } else {
                assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
                assert!(hits.is_empty(), "{path}");
            }
            hits.clear();
        }
    }

    #[tokio::test]
    async fn management_rpc_paths_cannot_bypass_the_external_boundary() {
        let hits = Arc::new(Mutex::new(Vec::new()));
        let service =
            PathDispatchService::new(MarkerService::new("external", Arc::clone(&hits)), None::<MarkerService>, Arc::default());
        let request = HttpRequest::builder()
            .uri("/rustfs/rpc/put_file_stream")
            .body(())
            .expect("request");
        hyper::service::Service::call(&service, request).await.expect("response");
        assert_eq!(*hits.lock().expect("hits"), ["clone", "ready", "external"]);
    }

    #[tokio::test]
    async fn path_dispatch_preserves_distinct_response_bodies() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("route listener");
        let address = listener.local_addr().expect("route address");
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.expect("route connection");
                let external = tower::service_fn(|_: HttpRequest<Incoming>| async {
                    Ok::<_, Infallible>(
                        Response::builder()
                            .header("x-lane", "external")
                            .body(Full::new(Bytes::from_static(b"external body")))
                            .expect("external response"),
                    )
                });
                let internode = tower::service_fn(|_: HttpRequest<Incoming>| async {
                    let frames =
                        futures::stream::iter([Ok::<_, Infallible>(http_body::Frame::data(Bytes::from_static(b"rpc body")))]);
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(201)
                            .header("x-lane", "internode")
                            .body(http_body_util::StreamBody::new(frames))
                            .expect("internode response"),
                    )
                });
                hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), PathDispatchService::new(external, Some(internode), Arc::default()))
                    .await
                    .expect("route connection completion");
            }
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("route client");
        for (path, status, lane, body) in [
            ("/bucket/object", 200, "external", "external body"),
            ("/rustfs/rpc/example", 201, "internode", "rpc body"),
        ] {
            let response = client
                .get(format!("http://{address}{path}"))
                .header(http::header::CONNECTION, "close")
                .send()
                .await
                .expect("route response");
            assert_eq!(response.status().as_u16(), status);
            assert_eq!(response.headers()["x-lane"], lane);
            assert_eq!(response.bytes().await.expect("route body"), body.as_bytes());
        }
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("bounded route shutdown")
            .expect("route server");
    }

    // backlog#806-35: in-flight gauge must be adjusted exactly once per request.

    #[derive(Clone, Copy)]
    struct StatusService {
        status: StatusCode,
    }

    impl<ReqBody> Service<HttpRequest<ReqBody>> for StatusService {
        type Response = Response<Empty<Bytes>>;
        type Error = Infallible;
        type Future = Ready<std::result::Result<Response<Empty<Bytes>>, Infallible>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: HttpRequest<ReqBody>) -> Self::Future {
            std::future::ready(Ok(Response::builder().status(self.status).body(Empty::new()).expect("response")))
        }
    }

    #[derive(Clone, Copy)]
    struct ErrService;

    impl<ReqBody> Service<HttpRequest<ReqBody>> for ErrService {
        type Response = Response<Empty<Bytes>>;
        type Error = std::io::Error;
        type Future = Ready<std::result::Result<Response<Empty<Bytes>>, std::io::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: HttpRequest<ReqBody>) -> Self::Future {
            std::future::ready(Err(std::io::Error::other("simulated transport error")))
        }
    }

    /// All in-flight gauge assertions live in a single test so they run
    /// sequentially: `ACTIVE_HTTP_REQUESTS` is a process-global static and no
    /// other test in this binary touches it, so a single-threaded test avoids
    /// cross-test races on the shared counter.
    #[test]
    fn in_flight_gauge_nets_to_zero_for_every_outcome() {
        // Guard in isolation: +1 on construct, -1 on drop.
        let base = active_http_requests();
        {
            let _guard = InFlightGuard::new();
            assert_eq!(active_http_requests(), base + 1, "guard must increment on construct");
        }
        assert_eq!(active_http_requests(), base, "guard must decrement on drop");

        // Drive the layer for a 2xx and a 5xx response. The 5xx is the crux of
        // backlog#806-35: under the old hook arithmetic it netted -1, not 0.
        for status in [StatusCode::OK, StatusCode::INTERNAL_SERVER_ERROR] {
            let before = active_http_requests();
            let mut svc = InFlightLayer.layer(StatusService { status });
            let req = HttpRequest::builder().body(Empty::<Bytes>::new()).expect("request");
            let response = futures::executor::block_on(svc.call(req)).expect("response");
            assert_eq!(response.status(), status);
            assert_eq!(active_http_requests(), before, "gauge must net to zero for {status}");
        }

        // No-response service error: guard still fires exactly once.
        let before = active_http_requests();
        let mut svc = InFlightLayer.layer(ErrService);
        let req = HttpRequest::builder().body(Empty::<Bytes>::new()).expect("request");
        let result = futures::executor::block_on(svc.call(req));
        assert!(result.is_err(), "ErrService must return an error");
        assert_eq!(active_http_requests(), before, "gauge must net to zero on service error");

        // Retaining a completed or panicked future without dropping it must still release the guard.
        let mut cx = Context::from_waker(std::task::Waker::noop());
        {
            let before = active_http_requests();
            let mut svc = InFlightLayer.layer(StatusService { status: StatusCode::OK });
            let req = HttpRequest::builder().body(Empty::<Bytes>::new()).expect("request");
            let mut fut = Box::pin(svc.call(req));
            assert_eq!(active_http_requests(), before + 1, "guard must be active before poll");
            assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
            assert_eq!(active_http_requests(), before, "completed Ok future must release guard before drop");
            drop(fut);
            assert_eq!(active_http_requests(), before);
        }
        {
            let before = active_http_requests();
            let mut svc = InFlightLayer.layer(ErrService);
            let req = HttpRequest::builder().body(Empty::<Bytes>::new()).expect("request");
            let mut fut = Box::pin(svc.call(req));
            assert_eq!(active_http_requests(), before + 1, "guard must be active before poll");
            assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
            assert_eq!(active_http_requests(), before, "completed Err future must release guard before drop");
            drop(fut);
            assert_eq!(active_http_requests(), before);
        }
        {
            let before = active_http_requests();
            let panic_svc = tower::service_fn(|_req: HttpRequest<Empty<Bytes>>| {
                std::future::poll_fn(|_| -> Poll<std::result::Result<Response<Empty<Bytes>>, std::convert::Infallible>> {
                    panic!("in-flight inner panic")
                })
            });
            let mut svc = InFlightLayer.layer(panic_svc);
            let req = HttpRequest::builder().body(Empty::<Bytes>::new()).expect("request");
            let mut fut = Box::pin(svc.call(req));
            assert_eq!(active_http_requests(), before + 1, "guard must be active before poll");
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| fut.as_mut().poll(&mut cx)));
            assert!(panicked.is_err());
            assert_eq!(active_http_requests(), before, "unwinding poll must release guard before drop");
            drop(fut);
            assert_eq!(active_http_requests(), before);
        }
    }
    #[cfg(feature = "http3")]
    #[tokio::test]
    #[serial_test::serial]
    async fn http3_external_stack_enforces_readiness_keystone_context_and_rate_limit() -> http3::tests::TestResult {
        use crate::server::rate_limit::RateLimitQuota;
        use http3::tests::{client_endpoint, configs, connect, request};
        use rustfs_keystone::{KeystoneAuthProvider, KeystoneClient, KeystoneVersion};
        temp_env::async_with_vars([("NO_PROXY", Some("127.0.0.1,localhost")), ("no_proxy", Some("127.0.0.1,localhost"))], async {
            let mock = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let auth_url = format!("http://{}", mock.local_addr()?);
            let mock_task = tokio::spawn(async move {
                let (socket, _) = mock.accept().await.expect("Keystone connection");
                hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(socket), hyper::service::service_fn(|request: HttpRequest<Incoming>| async move {
                    assert_eq!(request.uri().path(), "/v3/auth/tokens");
                    let valid = request.headers().get("x-subject-token").is_some_and(|value| value == "valid-token");
                    let mut response = Response::new(http_body_util::Full::new(Bytes::from_static(br#"{"token":{"user":{"id":"user-id","name":"test-user"},"expires_at":"2099-01-01T00:00:00Z"}}"#)));
                    if !valid { *response.status_mut() = http::StatusCode::UNAUTHORIZED; }
                    response.headers_mut().insert("content-type", HeaderValue::from_static("application/json"));
                    Ok::<_, std::convert::Infallible>(response)
                })).await.expect("Keystone mock");
            });
            let provider = Arc::new(KeystoneAuthProvider::new(KeystoneClient::new(auth_url, KeystoneVersion::V3,
                None, None, None, "Default".to_owned(), true, Duration::from_secs(5)), 10, Duration::from_secs(60), false));
            let readiness = Arc::new(GlobalReadiness::new());
            let server_readiness = readiness.clone();
            let rate = RateLimitLayer::new(Some(RateLimitQuota { requests_per_minute: 1, burst: 4 }), None, vec![]);
            let (config, cert) = configs()?;
            let (shutdown, receiver) = tokio::sync::broadcast::channel(1);
            let (endpoint, task) = http3::spawn(config, "127.0.0.1:0".parse()?, move |peer| {
                let inner = tower::service_fn(move |request: HttpRequest<http3::RequestBody>| async move {
                    assert_eq!(request.version(), Version::HTTP_3);
                    assert_eq!(request.extensions().get::<Option<RemoteAddr>>().copied().flatten().expect("peer").0, peer);
                    let info = request.extensions().get::<ClientInfo>().expect("policy context");
                    assert_eq!(info.real_ip, peer.ip());
                    assert_eq!(info.forwarded_proto.as_deref(), Some("https"));
                    let identity = rustfs_keystone::KEYSTONE_CREDENTIALS.try_with(Clone::clone).ok().flatten().map(|credentials| credentials.parent_user).unwrap_or_else(|| "anonymous".to_owned());
                    if request.headers().contains_key("x-auth-token") { assert_eq!(identity, "keystone:user-id"); }
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Response::new(HybridBody::<EdgeBody, http_body_util::Empty<Bytes>>::Rest { rest_body: EdgeBody::from(Bytes::from(identity)) }))
                });
                let inner = Http3CoreService::new(inner);
                Http3ExternalService::new(external_service_stack!(inner, Some(RemoteAddr(peer)), None::<rustfs_trusted_proxies::TrustedProxyLayer>, ListenerSettings::DATA,
                    Some(rate.clone()), true, server_readiness.clone(), Some(provider.clone()),
                    HttpCompressionConfig::default(), ServerContextSlot::new(), Arc::default(), None))
            }, 0, Duration::from_secs(1), receiver)?;
            let client_endpoint = client_endpoint(vec![cert])?;
            let (quic, mut client, driver) = connect(&client_endpoint, endpoint.local_addr()?).await?;
            let make_request = || HttpRequest::builder().uri("https://localhost/bucket/key").body(());
            assert_eq!(request(&mut client, make_request()?, Bytes::new()).await?.0, http::StatusCode::SERVICE_UNAVAILABLE);
            readiness.mark_stage(rustfs_common::SystemStage::FullReady);
            assert_eq!(request(&mut client, HttpRequest::builder().uri("https://localhost/bucket/key").header("x-auth-token", "invalid-token").body(())?, Bytes::new()).await?.0, http::StatusCode::UNAUTHORIZED);
            let (status, headers, body) = request(&mut client, HttpRequest::builder().uri("https://localhost/bucket/key").header("x-auth-token", "valid-token").header("x-forwarded-for", "203.0.113.1").body(())?, Bytes::new()).await?;
            assert_eq!(status, http::StatusCode::OK);
            assert_eq!(body, "keystone:user-id");
            assert!(headers.contains_key("x-amz-request-id"), "request context must survive HTTP/3 dispatch");
            assert_eq!(request(&mut client, make_request()?, Bytes::new()).await?.2, "anonymous", "Keystone task-local credentials must not leak between streams");
            assert_eq!(request(&mut client, make_request()?, Bytes::new()).await?.0, http::StatusCode::TOO_MANY_REQUESTS);
            shutdown.send(())?;
            drop(client);
            quic.close(0u32.into(), b"test complete");
            tokio::time::timeout(Duration::from_secs(5), task).await??;
            driver.abort();
            mock_task.abort();
            Ok(())
        }).await
    }
    #[cfg(feature = "http3")]
    #[tokio::test]
    async fn http3_upload_part_timeout_preserves_s3_error_and_other_streams() -> http3::tests::TestResult {
        use bytes::Buf;
        use http3::tests::{client_endpoint, configs, connect};
        let (config, cert) = configs()?;
        let readiness = Arc::new(GlobalReadiness::new());
        readiness.mark_stage(rustfs_common::SystemStage::FullReady);
        let edge = upload_part_timeout_edge(Duration::from_secs(1), Duration::from_secs(1));
        let (shutdown, receiver) = tokio::sync::broadcast::channel(1);
        let (endpoint, task) = http3::spawn(
            config,
            "127.0.0.1:0".parse()?,
            move |peer| {
                let inner = ServiceBuilder::new()
                    .map_response(|response: Response<EdgeBody>| {
                        response.map(|rest_body| HybridBody::<EdgeBody, http_body_util::Empty<Bytes>>::Rest { rest_body })
                    })
                    .service(edge.clone());
                let inner = Http3CoreService::new(inner);
                Http3ExternalService::new(external_service_stack!(
                    inner,
                    Some(RemoteAddr(peer)),
                    None::<rustfs_trusted_proxies::TrustedProxyLayer>,
                    ListenerSettings::DATA,
                    None::<RateLimitLayer>,
                    true,
                    readiness.clone(),
                    None::<Arc<rustfs_keystone::KeystoneAuthProvider>>,
                    HttpCompressionConfig::default(),
                    ServerContextSlot::new(),
                    Arc::default(),
                    None
                ))
            },
            0,
            Duration::from_secs(1),
            receiver,
        )?;
        let client_endpoint = client_endpoint(vec![cert])?;
        let (quic, mut client, driver) = connect(&client_endpoint, endpoint.local_addr()?).await?;
        let mut stalled = client
            .send_request(
                HttpRequest::builder()
                    .method("PUT")
                    .uri("https://localhost/bucket/object?partNumber=1&uploadId=upload")
                    .header("content-length", 1024)
                    .body(())?,
            )
            .await?;
        stalled.send_data(Bytes::from_static(b"x")).await?;
        let response = tokio::time::timeout(Duration::from_secs(5), stalled.recv_response()).await??;
        assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
        let mut xml = Vec::new();
        while let Some(mut chunk) = stalled.recv_data().await? {
            xml.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
        }
        assert!(String::from_utf8(xml)?.contains("<Code>RequestTimeout</Code>"));
        let mut subsequent = client
            .send_request(
                HttpRequest::builder()
                    .method("PUT")
                    .uri("https://localhost/bucket/object?partNumber=1&uploadId=upload")
                    .header("content-length", 0)
                    .body(())?,
            )
            .await?;
        subsequent.finish().await?;
        let response = tokio::time::timeout(Duration::from_secs(5), subsequent.recv_response()).await??;
        assert_eq!(
            response.status(),
            http::StatusCode::OK,
            "timed-out uploads must not close unrelated HTTP/3 streams"
        );
        while subsequent.recv_data().await?.is_some() {}
        drop(stalled);
        drop(subsequent);
        shutdown.send(())?;
        drop(client);
        quic.close(0u32.into(), b"test complete");
        tokio::time::timeout(Duration::from_secs(5), task).await??;
        driver.abort();
        Ok(())
    }
    #[cfg(feature = "http3")]
    struct SignedS3;

    #[cfg(feature = "http3")]
    #[async_trait::async_trait]
    impl s3s::S3 for SignedS3 {
        async fn list_buckets(
            &self,
            req: s3s::S3Request<s3s::dto::ListBucketsInput>,
        ) -> s3s::S3Result<s3s::S3Response<s3s::dto::ListBucketsOutput>> {
            assert_eq!(req.credentials.expect("verified SigV4 credentials").access_key, "test-key");
            Ok(s3s::S3Response::new(s3s::dto::ListBucketsOutput {
                buckets: Some(vec![s3s::dto::Bucket {
                    name: Some("http3-bucket".to_owned()),
                    ..Default::default()
                }]),
                ..Default::default()
            }))
        }
    }

    #[cfg(feature = "http3")]
    #[tokio::test]
    async fn http3_s3_service_verifies_sigv4_before_dispatch() -> http3::tests::TestResult {
        use http3::tests::{client_endpoint, configs, connect, request};
        use s3s_sigv4::{
            AmzDate, EMPTY_STRING_SHA256_HASH, Payload, calculate_signature, create_canonical_request, create_string_to_sign,
        };
        let (config, cert) = configs()?;
        let mut builder = s3s::service::S3ServiceBuilder::new(SignedS3);
        builder.set_auth(s3s::auth::SimpleAuth::from_single("test-key", "test-secret"));
        let service = builder.build();
        let (shutdown, receiver) = tokio::sync::broadcast::channel(1);
        let (endpoint, task) = http3::spawn(
            config,
            "127.0.0.1:0".parse()?,
            move |_| service.clone(),
            0,
            Duration::from_secs(1),
            receiver,
        )?;
        let endpoint_client = client_endpoint(vec![cert])?;
        let (quic, mut client, driver) = connect(&endpoint_client, endpoint.local_addr()?).await?;
        let timestamp = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let date = AmzDate::parse(&timestamp)?;
        let canonical = create_canonical_request(
            "GET",
            "/",
            &[] as &[(&str, &str)],
            [
                ("host", "localhost"),
                ("x-amz-content-sha256", EMPTY_STRING_SHA256_HASH),
                ("x-amz-date", timestamp.as_str()),
            ],
            Payload::SingleChunk(EMPTY_STRING_SHA256_HASH),
        );
        let string_to_sign = create_string_to_sign(&canonical, &date, "us-east-1", "s3");
        let make_request = |secret| {
            let signature = calculate_signature(&string_to_sign, secret, &date, "us-east-1", "s3");
            HttpRequest::builder().uri("https://localhost/").header("host", "localhost")
                .header("x-amz-date", &timestamp).header("x-amz-content-sha256", EMPTY_STRING_SHA256_HASH)
                .header("authorization", format!("AWS4-HMAC-SHA256 Credential=test-key/{}/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={signature}", date.fmt_date()))
                .body(())
        };
        let (status, _, body) = request(&mut client, make_request("wrong-secret")?, Bytes::new()).await?;
        assert_eq!(status, http::StatusCode::FORBIDDEN);
        assert!(String::from_utf8(body.to_vec())?.contains("SignatureDoesNotMatch"));
        let (status, _, body) = request(&mut client, make_request("test-secret")?, Bytes::new()).await?;
        assert_eq!(status, http::StatusCode::OK);
        assert!(String::from_utf8(body.to_vec())?.contains("<Name>http3-bucket</Name>"));
        shutdown.send(())?;
        drop(client);
        quic.close(0u32.into(), b"test complete");
        tokio::time::timeout(Duration::from_secs(5), task).await??;
        driver.abort();
        Ok(())
    }

    /// The external stack census: the service chain `external_service_stack!`
    /// nests, outermost first, committed here on purpose rather than derived
    /// from the macro so that a reorder, insertion or removal is a visible diff.
    /// Optional layers (`option_layer`, `Either`) are listed because their type
    /// is part of the chain whether or not the layer is installed at runtime.
    /// The fixture's own inner service is not part of it. `legacy_compat` marks
    /// the patch layers that `server::legacy_compat` still groups.
    const EXTERNAL_STACK_CENSUS: [&str; 26] = [
        "AddExtension",                        // Option<RemoteAddr>
        "AddExtension",                        // SocketAddr (optional)
        "TrustedProxyMiddleware",              // TrustedProxyLayer (optional)
        "MapRequest",                          // HTTP/3 forwarded-proto normalisation
        "ApiPrefixService",                    // RUSTFS_CONSOLE_API_PREFIX (optional)
        "ExternalRequestContextService",       //
        "ListenerBoundaryService",             // immutable data or management role
        "StsQueryApiCompatService",            // legacy_compat
        "EmptyBodyContentLengthCompatService", // legacy_compat
        "CatchPanic",                          //
        "RateLimitService",                    // optional
        "SsecTransportService",                // RUSTFS_SSE_C_REQUIRE_TLS
        "ReadinessGateService",                //
        "KeystoneAuthMiddleware",              //
        "InFlightService",                     // in-flight gauge guard
        "Trace",                               //
        "RequestLoggingService",               //
        "ResponseCompressionService",          //
        "PathCategoryInjectionService",        // optional
        "IcebergRestErrorCompatService",       // legacy_compat
        "PostObjectLocationFixService",        // POST Object Location encoding
        "ConditionalCorsService",              //
        "RedirectService",                     // optional
        "BodylessStatusFixService",            // legacy_compat
        "HeadRequestBodyFixService",           // legacy_compat
        "PublicHealthEndpointService",         //
    ];

    /// Walks a `type_name` string along its service chain: at every node the
    /// last path segment before `<`, then the first generic argument (every
    /// Tower service in the stack wraps its inner service there), descending
    /// into the installed branch of an `Either` without listing it. Stops at
    /// the fixture's `ServiceFn` or at an empty node.
    fn render_stack_census(type_name: &str) -> Vec<String> {
        let mut names = Vec::new();
        let mut rest = type_name.trim();
        loop {
            let (head, args) = match rest.find('<') {
                Some(open) => (&rest[..open], Some(&rest[open + 1..])),
                None => (rest, None),
            };
            let name = head.rsplit("::").next().unwrap_or(head).trim();
            if name.is_empty() || name == "ServiceFn" {
                break;
            }
            if name != "Either" {
                names.push(name.to_owned());
            }
            let Some(args) = args else {
                break;
            };
            let mut depth = 0usize;
            let mut end = args.len();
            for (index, ch) in args.char_indices() {
                match ch {
                    '<' => depth += 1,
                    '>' if depth == 0 => {
                        end = index;
                        break;
                    }
                    '>' => depth -= 1,
                    ',' if depth == 0 => {
                        end = index;
                        break;
                    }
                    _ => {}
                }
            }
            rest = args[..end].trim();
        }
        names
    }

    #[test]
    fn census_walker_follows_the_inner_service_through_either_and_extra_generics() {
        let rendered = render_stack_census(
            "a::Outer<tower::util::either::Either<b::Opt<c::Mid<d::ServiceFn<e::{{closure}}>, f::Extra<g::Inner>>, h::X>, c::Mid<d::ServiceFn<e::{{closure}}>, f::Extra<g::Inner>>>, i::Y>",
        );
        assert_eq!(rendered, ["Outer", "Opt", "Mid"]);
    }

    #[test]
    fn census_walker_rejects_shapes_that_are_not_a_chain() {
        assert_eq!(render_stack_census("a::Leaf"), ["Leaf"], "a bare type is a one-node chain");
        assert_eq!(
            render_stack_census("d::ServiceFn<e::{{closure}}>"),
            Vec::<String>::new(),
            "the fixture alone is empty"
        );
        assert_eq!(
            render_stack_census("tower::util::either::Either<d::ServiceFn<x>, y>"),
            Vec::<String>::new(),
            "Either is never listed"
        );
        assert_eq!(
            render_stack_census("a::Outer<"),
            ["Outer"],
            "an unterminated argument list ends the chain"
        );
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum MatrixVerdict {
        /// RustFS-owned / non-s3s middleware kept on the external stack.
        Keep,
        /// Retained outer-edge compatibility layer in `server::legacy_compat` still serving
        /// non-S3 or shared outer-edge responsibilities per T2.12 (`rustfs/backlog#2771`).
        KeepRetainedCompat,
    }

    const EXTERNAL_MIDDLEWARE_MATRIX: [(&str, MatrixVerdict); 26] = [
        ("AddExtension", MatrixVerdict::Keep),
        ("AddExtension", MatrixVerdict::Keep),
        ("TrustedProxyMiddleware", MatrixVerdict::Keep),
        ("MapRequest", MatrixVerdict::Keep),
        ("ApiPrefixService", MatrixVerdict::Keep),
        ("ExternalRequestContextService", MatrixVerdict::Keep),
        ("ListenerBoundaryService", MatrixVerdict::Keep),
        ("StsQueryApiCompatService", MatrixVerdict::KeepRetainedCompat),
        ("EmptyBodyContentLengthCompatService", MatrixVerdict::KeepRetainedCompat),
        ("CatchPanic", MatrixVerdict::Keep),
        ("RateLimitService", MatrixVerdict::Keep),
        ("SsecTransportService", MatrixVerdict::Keep),
        ("ReadinessGateService", MatrixVerdict::Keep),
        ("KeystoneAuthMiddleware", MatrixVerdict::Keep),
        ("InFlightService", MatrixVerdict::Keep),
        ("Trace", MatrixVerdict::Keep),
        ("RequestLoggingService", MatrixVerdict::Keep),
        ("ResponseCompressionService", MatrixVerdict::Keep),
        ("PathCategoryInjectionService", MatrixVerdict::Keep),
        ("IcebergRestErrorCompatService", MatrixVerdict::KeepRetainedCompat),
        ("PostObjectLocationFixService", MatrixVerdict::Keep),
        ("ConditionalCorsService", MatrixVerdict::Keep),
        ("RedirectService", MatrixVerdict::Keep),
        ("BodylessStatusFixService", MatrixVerdict::KeepRetainedCompat),
        ("HeadRequestBodyFixService", MatrixVerdict::KeepRetainedCompat),
        ("PublicHealthEndpointService", MatrixVerdict::Keep),
    ];

    /// S3-only s3s patch layers deleted in T2.12 (`rustfs/backlog#2771`); none may reappear on the
    /// external gateway stack.
    const RETIRED_S3S_COMPAT_LAYERS: [&str; 5] = [
        "SigV4HeaderGuard",
        "S3ErrorMessageCompat",
        "DoubleSlashListBucketsCompat",
        "VirtualHostStyleHint",
        "ObjectAttributesEtagFix",
    ];

    fn rendered_external_stack_census() -> Vec<String> {
        let inner = tower::service_fn(|_request: HttpRequest<Incoming>| async {
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Response::new(crate::server::hybrid::HybridBody::<
                s3s::Body,
                Empty<Bytes>,
            >::Rest {
                rest_body: s3s::Body::empty(),
            }))
        });
        let readiness = Arc::new(GlobalReadiness::new());
        let stack = external_service_stack!(
            inner,
            None::<RemoteAddr>,
            None::<rustfs_trusted_proxies::TrustedProxyLayer>,
            ListenerSettings::DATA,
            None::<RateLimitLayer>,
            false,
            readiness,
            None::<Arc<rustfs_keystone::KeystoneAuthProvider>>,
            HttpCompressionConfig::default(),
            ServerContextSlot::new(),
            Arc::default(),
            None
        );
        fn pin_request_type<S: Service<HttpRequest<Incoming>>>(_: &S) {}
        pin_request_type(&stack);
        render_stack_census(std::any::type_name_of_val(&stack))
    }

    #[test]
    fn stack_census() {
        let rendered = rendered_external_stack_census();
        assert_eq!(
            rendered, EXTERNAL_STACK_CENSUS,
            "the external stack order drifted from the committed census"
        );
    }

    #[test]
    fn middleware_matrix_census() {
        let rendered = rendered_external_stack_census();
        let matrix_names: Vec<&str> = EXTERNAL_MIDDLEWARE_MATRIX.iter().map(|(name, _)| *name).collect();
        assert_eq!(
            matrix_names, EXTERNAL_STACK_CENSUS,
            "T2.12 middleware matrix drifted from EXTERNAL_STACK_CENSUS"
        );
        assert_eq!(
            rendered, matrix_names,
            "real external_service_stack! expansion drifted from T2.12 middleware matrix"
        );
        assert_eq!(
            EXTERNAL_MIDDLEWARE_MATRIX.len(),
            baseline::MIDDLEWARE_LAYER_COUNT,
            "baseline::MIDDLEWARE_LAYER_COUNT must match the external middleware matrix"
        );

        let keep_count = EXTERNAL_MIDDLEWARE_MATRIX
            .iter()
            .filter(|(_, verdict)| *verdict == MatrixVerdict::Keep)
            .count();
        let retained_compat_count = EXTERNAL_MIDDLEWARE_MATRIX
            .iter()
            .filter(|(_, verdict)| *verdict == MatrixVerdict::KeepRetainedCompat)
            .count();
        assert_eq!(keep_count, 21);
        assert_eq!(retained_compat_count, 5);

        for retired in RETIRED_S3S_COMPAT_LAYERS {
            assert!(
                !rendered.iter().any(|layer| layer.contains(retired)),
                "retired s3s compat layer `{retired}` must not be mounted on the gateway stack: {rendered:?}"
            );
        }
    }

    #[test]
    fn http1_max_buf_size_clamps_below_hyper_minimum() {
        for (raw, expected) in [
            ("0", MIN_HTTP1_MAX_BUF_SIZE),
            ("1", MIN_HTTP1_MAX_BUF_SIZE),
            ("8191", MIN_HTTP1_MAX_BUF_SIZE),
            ("8192", 8192),
            ("131072", 131072),
        ] {
            temp_env::with_var(rustfs_config::ENV_HTTP1_MAX_BUF_SIZE, Some(raw), || {
                assert_eq!(configured_http1_max_buf_size(), expected, "raw value {raw}");
            });
        }
        temp_env::with_var_unset(rustfs_config::ENV_HTTP1_MAX_BUF_SIZE, || {
            assert_eq!(configured_http1_max_buf_size(), rustfs_config::DEFAULT_HTTP1_MAX_BUF_SIZE);
        });
    }

    #[tokio::test]
    async fn http1_listener_serves_when_max_buf_size_is_below_hyper_minimum() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind test listener");
        let addr = listener.local_addr().expect("local addr");
        let h2_params = Http2TransportParams {
            stream_window: rustfs_config::DEFAULT_H2_INITIAL_STREAM_WINDOW_SIZE,
            conn_window: rustfs_config::DEFAULT_H2_INITIAL_CONN_WINDOW_SIZE,
            max_frame_size: rustfs_config::DEFAULT_H2_MAX_FRAME_SIZE,
            max_header_list_size: rustfs_config::DEFAULT_H2_MAX_HEADER_LIST_SIZE,
            max_concurrent_streams: rustfs_config::DEFAULT_H2_MAX_CONCURRENT_STREAMS,
            keep_alive_interval_secs: rustfs_config::DEFAULT_H2_KEEP_ALIVE_INTERVAL,
            keep_alive_timeout_secs: rustfs_config::DEFAULT_H2_KEEP_ALIVE_TIMEOUT,
        };
        let builder = build_http_conn_builder(
            TokioExecutor::new(),
            rustfs_config::DEFAULT_HTTP1_HEADER_READ_TIMEOUT,
            1,
            h2_params,
            rustfs_config::DEFAULT_H2_MAX_PENDING_ACCEPT_RESET_STREAMS,
        );
        let server_task = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("accept client");
            let service = hyper::service::service_fn(|_req: HttpRequest<Incoming>| async move {
                Ok::<_, std::convert::Infallible>(Response::new(http_body_util::Full::new(Bytes::from_static(b"ok"))))
            });
            let _ = builder.serve_connection(TokioIo::new(socket), service).await;
        });
        let mut stream = TcpStream::connect(addr).await.expect("connect to test server");
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("send HTTP/1 request");
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
            .await
            .expect("read response before timeout")
            .expect("read response");
        let response = String::from_utf8(response).expect("utf-8 response");
        assert!(response.starts_with("HTTP/1.1 200 OK"), "unexpected response: {response}");
        server_task.await.expect("listener task must not panic");
    }

    #[tokio::test]
    async fn internode_h2_reset_limit_tolerates_peer_reset_burst_while_external_remains_bounded() {
        async fn drive_pending_accept_resets(limit: usize, resets: usize) -> std::result::Result<http::StatusCode, String> {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind test listener");
            let addr = listener.local_addr().expect("local addr");
            let h2_params = Http2TransportParams {
                stream_window: rustfs_config::DEFAULT_H2_INITIAL_STREAM_WINDOW_SIZE,
                conn_window: rustfs_config::DEFAULT_H2_INITIAL_CONN_WINDOW_SIZE,
                max_frame_size: rustfs_config::DEFAULT_H2_MAX_FRAME_SIZE,
                max_header_list_size: rustfs_config::DEFAULT_H2_MAX_HEADER_LIST_SIZE,
                max_concurrent_streams: rustfs_config::DEFAULT_H2_MAX_CONCURRENT_STREAMS,
                keep_alive_interval_secs: rustfs_config::DEFAULT_H2_KEEP_ALIVE_INTERVAL,
                keep_alive_timeout_secs: rustfs_config::DEFAULT_H2_KEEP_ALIVE_TIMEOUT,
            };
            let builder = build_http_conn_builder(
                TokioExecutor::new(),
                rustfs_config::DEFAULT_HTTP1_HEADER_READ_TIMEOUT,
                rustfs_config::DEFAULT_HTTP1_MAX_BUF_SIZE,
                h2_params,
                limit,
            );
            let server_task = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.expect("accept client");
                let service = hyper::service::service_fn(|_req: HttpRequest<Incoming>| async move {
                    Ok::<_, std::convert::Infallible>(Response::new(http_body_util::Full::new(Bytes::from_static(b"ok"))))
                });
                let _ = builder.serve_connection(TokioIo::new(socket), service).await;
            });

            let stream = TcpStream::connect(addr).await.expect("connect to test server");
            let (send_request, conn) = h2::client::Builder::new()
                .max_concurrent_reset_streams(4096)
                .handshake::<_, Bytes>(stream)
                .await
                .expect("h2 handshake");
            let conn_task = tokio::spawn(conn);

            // Queue >20 HEADERS + immediate RST_STREAM(CANCEL) frames back-to-back before
            // yielding to the server accept loop so they accumulate as pending-accept resets.
            for _ in 0..resets {
                let mut ready = match send_request.clone().ready().await {
                    Ok(ready) => ready,
                    Err(err) => {
                        drop(send_request);
                        let _ = server_task.await;
                        let _ = conn_task.await;
                        return Err(format!("{err:?}"));
                    }
                };
                let req = HttpRequest::builder()
                    .method(Method::POST)
                    .uri("http://localhost/node_service.NodeService/ReadAll")
                    .body(())
                    .unwrap();
                match ready.send_request(req, true) {
                    Ok((resp_fut, _)) => drop(resp_fut),
                    Err(err) => {
                        drop(send_request);
                        let _ = server_task.await;
                        let _ = conn_task.await;
                        return Err(format!("{err:?}"));
                    }
                }
            }

            tokio::time::sleep(Duration::from_millis(50)).await;

            let probe = async {
                let mut ready = send_request.clone().ready().await.map_err(|err| format!("{err:?}"))?;
                let req = HttpRequest::builder()
                    .method(Method::GET)
                    .uri("http://localhost/probe")
                    .body(())
                    .unwrap();
                let (resp_fut, _) = ready.send_request(req, true).map_err(|err| format!("{err:?}"))?;
                let resp = resp_fut.await.map_err(|err| format!("{err:?}"))?;
                Ok::<_, String>(resp.status())
            }
            .await;

            drop(send_request);
            let _ = tokio::time::timeout(Duration::from_secs(2), conn_task).await;
            server_task.abort();
            probe
        }

        let internode_result =
            drive_pending_accept_resets(rustfs_config::DEFAULT_H2_INTERNODE_MAX_PENDING_ACCEPT_RESET_STREAMS, 64).await;
        assert_eq!(
            internode_result,
            Ok(http::StatusCode::OK),
            "cluster peer connection must survive >20 pending-accept RST_STREAM bursts"
        );

        let external_result = drive_pending_accept_resets(rustfs_config::DEFAULT_H2_MAX_PENDING_ACCEPT_RESET_STREAMS, 64).await;
        assert!(
            external_result.is_err(),
            "external connection must still reject >20 pending-accept RST_STREAM bursts with GOAWAY(ENHANCE_YOUR_CALM)"
        );
    }

    #[test]
    fn http_listener_socket_keepalive_policy() {
        let socket =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, Some(socket2::Protocol::TCP)).expect("TCP socket");
        configure_listener_socket(&socket, 0, false).expect("configure listener socket");

        #[cfg(target_vendor = "apple")]
        {
            assert!(
                !socket.keepalive().expect("read listener SO_KEEPALIVE"),
                "Apple listening sockets must not enable TCP keepalive before accept"
            );
            assert_ne!(
                socket.tcp_keepalive_time().expect("read listener TCP_KEEPALIVE"),
                Duration::from_secs(60),
                "Apple listening sockets must not set TCP_KEEPALIVE before accept (triggers XNU <14 60s listener drop)"
            );
        }

        #[cfg(not(target_vendor = "apple"))]
        {
            assert!(
                socket.keepalive().expect("read listener SO_KEEPALIVE"),
                "non-Apple listening sockets should keep SO_KEEPALIVE enabled for inheritance"
            );
        }
    }

    #[tokio::test]
    async fn http_accepted_socket_receives_tcp_keepalive() {
        let raw_listener =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, Some(socket2::Protocol::TCP)).expect("TCP socket");
        configure_listener_socket(&raw_listener, 0, false).expect("configure listener socket");
        let bind_addr: SocketAddr = "127.0.0.1:0".parse().expect("loopback address");
        raw_listener.bind(&bind_addr.into()).expect("bind loopback listener");
        raw_listener.listen(16).expect("listen loopback listener");
        let listener = TcpListener::from_std(raw_listener.into()).expect("tokio listener");
        let addr = listener.local_addr().expect("listener address");

        let connect_task = tokio::spawn(async move { TcpStream::connect(addr).await });
        let (accepted, _) = listener.accept().await.expect("accept loopback connection");
        let _client = connect_task
            .await
            .expect("connect task join")
            .expect("connect loopback client");

        configure_accepted_socket(&accepted);
        let accepted_ref = SockRef::from(&accepted);

        assert!(
            accepted_ref.keepalive().expect("read accepted SO_KEEPALIVE"),
            "accepted connection must have SO_KEEPALIVE enabled"
        );

        #[cfg(any(target_os = "macos", target_os = "linux"))]
        {
            assert_eq!(
                accepted_ref.tcp_keepalive_time().expect("read accepted TCP_KEEPALIVE"),
                Duration::from_secs(60),
                "accepted connection must receive 60s TCP keepalive idle time"
            );
            assert_eq!(
                accepted_ref.tcp_keepalive_interval().expect("read accepted TCP_KEEPINTVL"),
                Duration::from_secs(5),
                "accepted connection must receive 5s TCP keepalive interval"
            );
            assert_eq!(
                accepted_ref.tcp_keepalive_retries().expect("read accepted TCP_KEEPCNT"),
                3,
                "accepted connection must receive 3 TCP keepalive retries"
            );
        }
    }

    #[test]
    fn resolve_incoming_rpc_audience_rejects_missing_port_and_foreign_hosts_on_wildcard_bind() {
        let make_req = |authority: Option<&str>, uri_str: &str| {
            let mut req = Request::new(());
            if let Some(auth) = authority {
                req.extensions_mut().insert(RpcRequestAuthority(Some(auth.to_owned())));
            }
            let target = RpcRequestTarget {
                method: Method::POST,
                uri: uri_str.parse().expect("valid uri"),
            };
            (req, target)
        };

        // 1. Missing port on non-default local port 9000 must be rejected.
        let (req, target) = make_req(Some("127.0.0.1"), "/node_service.NodeService/Ping");
        assert!(
            resolve_incoming_rpc_audience(":::9000", &req, &target).is_err(),
            "missing port without matching default scheme port must be rejected"
        );
        let (req, target) = make_req(Some("127.0.0.1"), "http://127.0.0.1/node_service.NodeService/Ping");
        assert!(
            resolve_incoming_rpc_audience(":::9000", &req, &target).is_err(),
            "http default port 80 must not match local port 9000"
        );
        let (req, target) = make_req(Some("127.0.0.1"), "http://127.0.0.1/node_service.NodeService/Ping");
        assert_eq!(
            resolve_incoming_rpc_audience(":::80", &req, &target).expect("http default port 80 matches local port 80"),
            "127.0.0.1"
        );

        // 2. Arbitrary foreign peer host or non-local IP must be rejected on wildcard bind
        // (blocks cross-node v2 HMAC replay).
        let (req, target) = make_req(Some("peer-a.example:9000"), "/node_service.NodeService/Ping");
        assert!(
            resolve_incoming_rpc_audience("0.0.0.0:9000", &req, &target).is_err(),
            "foreign peer hostname must be rejected on wildcard bind"
        );
        let (req, target) = make_req(Some("198.51.100.7:9000"), "/node_service.NodeService/Ping");
        assert!(
            resolve_incoming_rpc_audience("0.0.0.0:9000", &req, &target).is_err(),
            "foreign non-local IP must be rejected on wildcard bind"
        );

        // 3. Verified local loopback alias is accepted on wildcard bind.
        let (req, target) = make_req(Some("127.0.0.1:9000"), "/node_service.NodeService/Ping");
        assert_eq!(
            resolve_incoming_rpc_audience("0.0.0.0:9000", &req, &target).expect("loopback local IP must be accepted"),
            "127.0.0.1:9000"
        );

        // 4. Explicitly staged promotion identity is accepted while staged and rejected once dropped.
        let staged_ctx = crate::storage_api::pool_reload::current_ctx();
        let staged_guard = staged_ctx.register_staged_local_identities(["promoted-node1.internal:9000".to_owned()]);
        let (req, target) = make_req(Some("promoted-node1.internal:9000"), "/node_service.NodeService/Ping");
        assert_eq!(
            resolve_incoming_rpc_audience("0.0.0.0:9000", &req, &target)
                .expect("staged local promotion identity must be accepted"),
            "promoted-node1.internal:9000"
        );
        drop(staged_guard);
        let (req, target) = make_req(Some("promoted-node1.internal:9000"), "/node_service.NodeService/Ping");
        assert!(
            resolve_incoming_rpc_audience("0.0.0.0:9000", &req, &target).is_err(),
            "revoked staged promotion identity must be rejected again"
        );
    }

    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn cutover_write_fence_is_isolated_per_server_context_slot_and_skips_control_plane() {
        use http_body_util::BodyExt as _;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tower::ServiceExt as _;

        let make_inner = |calls: Arc<AtomicUsize>| {
            tower::service_fn(move |_req: HttpRequest<Empty<Bytes>>| {
                let calls = Arc::clone(&calls);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let mut resp = Response::new(EdgeBody::default());
                    *resp.status_mut() = StatusCode::OK;
                    Ok::<_, EdgeError>(resp)
                }
            })
        };

        let slot_a = ServerContextSlot::new();
        let slot_b = ServerContextSlot::new();
        let slot_unregistered = ServerContextSlot::new();
        crate::pool_reload::register_test_runtime_for_cutover_fence(Arc::clone(&slot_a));
        crate::pool_reload::register_test_runtime_for_cutover_fence(Arc::clone(&slot_b));

        let calls_a = Arc::new(AtomicUsize::new(0));
        let calls_b = Arc::new(AtomicUsize::new(0));
        let calls_u = Arc::new(AtomicUsize::new(0));
        let svc_a = TopologyCutoverWriteFenceService::new(make_inner(Arc::clone(&calls_a)), Arc::clone(&slot_a));
        let svc_b = TopologyCutoverWriteFenceService::new(make_inner(Arc::clone(&calls_b)), Arc::clone(&slot_b));
        let svc_u = TopologyCutoverWriteFenceService::new(make_inner(Arc::clone(&calls_u)), Arc::clone(&slot_unregistered));

        let make_req = |method: Method, uri: &str| {
            HttpRequest::builder()
                .method(method)
                .uri(uri)
                .body(Empty::<Bytes>::new())
                .expect("request")
        };

        // Fencing slot_a must fence S3 PUT on svc_a with 503 while leaving:
        // - GET reads on svc_a unfenced (zero-downtime reads)
        // - Admin control-plane POST on svc_a unfenced
        // - S3 PUT on svc_b (registered most recently) unfenced
        // - S3 PUT on svc_u (unregistered slot) unfenced
        let reconcile = crate::pool_reload::defer_pending_cutover_for_test(&slot_a);
        let mut put = std::pin::pin!(svc_a.clone().oneshot(make_req(Method::PUT, "/bucket/key")));
        assert!(futures::poll!(&mut put).is_pending());
        reconcile();
        assert!(futures::poll!(&mut put).is_pending());
        let resp_a = put.await.expect("svc_a put");
        assert_eq!(resp_a.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(resp_a.headers().get(http::header::RETRY_AFTER).and_then(|v| v.to_str().ok()), Some("1"));
        assert_eq!(
            resp_a.headers().get(http::header::CONNECTION).and_then(|v| v.to_str().ok()),
            Some("close")
        );
        let body_a = resp_a.into_body().collect().await.expect("collect body").to_bytes();
        let body_a = String::from_utf8_lossy(&body_a);
        assert!(body_a.contains("ServiceUnavailable"), "expected ServiceUnavailable XML: {body_a}");
        assert_eq!(calls_a.load(Ordering::SeqCst), 0, "fenced slot_a must not call inner S3 PUT");

        let resp_a_get = svc_a
            .clone()
            .oneshot(make_req(Method::GET, "/bucket/key"))
            .await
            .expect("svc_a get");
        assert_eq!(resp_a_get.status(), StatusCode::OK);
        assert_eq!(calls_a.load(Ordering::SeqCst), 1, "GET must never be fenced");

        let resp_a_admin = svc_a
            .clone()
            .oneshot(make_req(Method::POST, "/rustfs/admin/v3/pools/maintenance/exit"))
            .await
            .expect("svc_a admin post");
        assert_eq!(resp_a_admin.status(), StatusCode::OK);
        assert_eq!(calls_a.load(Ordering::SeqCst), 2, "control-plane admin POST must never be fenced");

        let resp_b = svc_b
            .clone()
            .oneshot(make_req(Method::PUT, "/bucket/key"))
            .await
            .expect("svc_b put");
        assert_eq!(resp_b.status(), StatusCode::OK, "unfenced slot_b must not be fenced by slot_a");
        assert_eq!(calls_b.load(Ordering::SeqCst), 1);

        let resp_u = svc_u
            .clone()
            .oneshot(make_req(Method::PUT, "/bucket/key"))
            .await
            .expect("svc_u put");
        assert_eq!(
            resp_u.status(),
            StatusCode::OK,
            "unregistered slot must not fall back to another instance's fence"
        );
        assert_eq!(calls_u.load(Ordering::SeqCst), 1);

        // Conversely, fencing slot_b must fence svc_b while leaving unfenced slot_a
        // and unregistered slot unaffected.
        crate::pool_reload::set_cutover_write_fence_for_test(&slot_a, false);
        crate::pool_reload::set_cutover_write_fence_for_test(&slot_b, true);

        let resp_a2 = svc_a
            .clone()
            .oneshot(make_req(Method::PUT, "/bucket/key"))
            .await
            .expect("svc_a2 put");
        assert_eq!(resp_a2.status(), StatusCode::OK, "unfenced slot_a must not be fenced by slot_b");
        assert_eq!(calls_a.load(Ordering::SeqCst), 3);

        let resp_b2 = svc_b
            .clone()
            .oneshot(make_req(Method::PUT, "/bucket/key"))
            .await
            .expect("svc_b2 put");
        assert_eq!(resp_b2.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(calls_b.load(Ordering::SeqCst), 1, "fenced slot_b must not invoke inner S3 PUT");

        let resp_u2 = svc_u
            .clone()
            .oneshot(make_req(Method::PUT, "/bucket/key"))
            .await
            .expect("svc_u2 put");
        assert_eq!(resp_u2.status(), StatusCode::OK);
        assert_eq!(calls_u.load(Ordering::SeqCst), 2);

        crate::pool_reload::unregister_runtime(&slot_a);
        crate::pool_reload::unregister_runtime(&slot_b);
    }
}
