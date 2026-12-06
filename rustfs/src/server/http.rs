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
use crate::server::stack::S3StackService;
use crate::server::{
    Http12ShutdownOutcome, ReadinessGateLayer, RemoteAddr, ShutdownHandle,
    compress::{HttpCompressionConfig, PathAwareHttpCompressionPredicate, PathCategoryInjectionLayer},
    hybrid::hybrid,
    layer::{
        ConditionalCorsLayer, ExternalRequestContextLayer, PublicHealthEndpointLayer, RedirectLayer, RequestContextLayer,
        RequestLoggingLayer, redact_sensitive_uri_query,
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
    heal_control_service_server::HealControlServiceServer, node_service_server::NodeServiceServer,
    tier_mutation_control_service_server::TierMutationControlServiceServer,
};
use rustfs_trusted_proxies::ClientInfo;
use rustfs_utils::net::parse_and_resolve_address;
use socket2::{SockRef, TcpKeepalive};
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
use tower_http::compression::CompressionLayer;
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
use tracing::{Span, debug, error, info, instrument, trace, warn};
use tracing_opentelemetry::OpenTelemetrySpanExt;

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

fn s3_host_domains(config: &config::Config) -> Result<Option<Vec<String>>> {
    if config.server_domains.is_empty() || config.console_enable {
        return Ok(None);
    }

    let hosts = validated_domains("RUSTFS_SERVER_DOMAINS", &config.server_domains)?;
    Ok(Some(hosts.domains().map(str::to_owned).collect()))
}

fn website_host_domains(config: &config::Config) -> Result<Option<Vec<String>>> {
    if config.console_enable {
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

#[derive(Clone)]
struct RpcRequestPathService<S> {
    inner: S,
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
        Self { inner }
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
                        storage::tonic_boot_epoch_response_headers_with_msgpack_capability(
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

fn log_tls_handshake_failure(peer_addr: &str, kind: TlsHandshakeFailureKind, err: &dyn std::fmt::Display) {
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

impl<S, B, ResBody> Service<HttpRequest<B>> for InFlightService<S>
where
    S: Service<HttpRequest<B>, Response = Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    B: Send + 'static,
{
    type Response = Response<ResBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: HttpRequest<B>) -> Self::Future {
        // Clone-and-replace so the guard lives for exactly THIS request's
        // future (the standard tower pattern for a `Clone` inner service). The
        // guard is dropped when the future resolves to a response (any status)
        // or a service error, or if the future is cancelled — decrementing the
        // gauge exactly once in every case.
        let mut inner = self.inner.clone();
        Box::pin(async move {
            let _guard = InFlightGuard::new();
            inner.call(req).await
        })
    }
}

#[derive(Default)]
struct HttpJoinState {
    handles: FuturesUnordered<tokio::task::JoinHandle<()>>,
    first_error: Option<Arc<tokio::task::JoinError>>,
    failures: u64,
}

impl HttpJoinState {
    fn record(&mut self, result: std::result::Result<(), tokio::task::JoinError>) -> Option<tokio::task::JoinError> {
        if let Err(error) = result {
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

    fn spawn(&self, future: impl std::future::Future<Output = ()> + Send + 'static) -> tokio::task::Id {
        let tracked = self.0.tracker.track_future(future);
        self.reap_ready();
        let joins = self.0.joins.lock();
        let handle = tokio::spawn(tracked);
        let id = handle.id();
        joins.handles.push(handle);
        drop(joins);
        // FuturesUnordered::push does not poll a newly registered JoinHandle.
        self.0.registered.notify_one();
        id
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
        self.spawn(future);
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
            budget_ms = deadline.saturating_duration_since(started).as_secs_f64() * 1000.0,
            tracked_futures = tasks.0.tracker.len(),
            active_connections,
            timeout_secs = 10,
            "HTTP connection drain timed out"
        );
    }
    let (first_child_error, child_failures) = match observed {
        Ok(result) => result,
        Err(_) => drain.as_mut().await,
    };
    debug!(
        event = EVENT_HTTP_CONNECTION_DRAIN,
        component = LOG_COMPONENT_SERVER,
        subsystem = LOG_SUBSYSTEM_TRANSPORT,
        state = "children_retired",
        deadline_missed,
        child_failures,
        elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
        "HTTP child tasks retired"
    );
    Http12ShutdownOutcome {
        deadline_missed,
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
    outcome.tls_reloader = Some(match observed {
        Ok(receipt) => receipt,
        Err(_) => stop.as_mut().await,
    });
    debug!(
        event = EVENT_HTTP_CONNECTION_DRAIN,
        component = LOG_COMPONENT_SERVER,
        subsystem = LOG_SUBSYSTEM_TRANSPORT,
        state = "tls_reloader_retired",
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
    tasks.spawn(future);
    retire_http12_children(std::future::ready(()), tasks, deadline, false, false, 0).await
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
impl<S, B, R> Service<HttpRequest<B>> for HttpLeafTestService<S>
where
    S: Service<HttpRequest<B>, Response = Response<R>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    R: http_body::Body + Send + 'static,
{
    type Response = Response<HttpLeafTestBody<R>>;
    type Error = S::Error;
    type Future = Pin<Box<dyn std::future::Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: HttpRequest<B>) -> Self::Future {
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
    state: Arc<EarlyResponseBodyState<B>>,
    complete: bool,
}

impl<B> EarlyResponseBody<B>
where
    B: http_body::Body<Data = Bytes> + Unpin,
{
    fn new(body: B, state: Arc<EarlyResponseBodyState<B>>) -> Self {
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
        self.state.mark_polled();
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

        let Some(body) = self.inner.take() else {
            return;
        };
        if body.is_end_stream() {
            return;
        }

        self.state.abandon(body);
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
        + Clone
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
    type Future = Pin<Box<dyn Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: HttpRequest<B>) -> Self::Future {
        let task_owner = self.task_owner.clone();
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
        let mut inner = self.inner.clone();
        let mut req = req;
        let control = BodyReadControl::default();
        req.extensions_mut().insert(control.clone());

        let mut drain_context = EarlyResponseBodyDrainContext::from_request(&req, self.idle_timeout);
        let state = Arc::new(EarlyResponseBodyState::default());
        let guarded_req = req.map({
            let state = Arc::clone(&state);
            move |body| ObservedBody::new(EarlyResponseBody::new(body, state), control)
        });

        Box::pin(async move {
            let result = inner.call(guarded_req).await;
            if let Some(abandoned) = state.take_abandoned() {
                if !preserve_on_drop {
                    return result;
                }
                return match result {
                    Ok(mut response) => {
                        response.headers_mut().insert(CONNECTION, HeaderValue::from_static("close"));
                        drain_context.status_code = response.status().as_u16();
                        spawn_early_response_body_drain(abandoned, drain_context, task_owner);
                        Ok(response)
                    }
                    Err(err) => Err(err),
                };
            }
            if expect_continue && (body_is_empty || !state.was_polled()) {
                return result.map(|mut response| {
                    response.headers_mut().insert(CONNECTION, HeaderValue::from_static("close"));
                    response
                });
            }
            result
        })
    }
}

/// The error of the S3 service under the middleware.
pub(crate) type EdgeError = Box<dyn std::error::Error + Send + Sync>;

/// The body of the S3 service under the middleware: whatever the gateway, the native console or a
/// refusal written in this file answers, behind one type the middleware is written against.
pub(crate) struct EdgeBody(http_body_util::combinators::UnsyncBoxBody<Bytes, EdgeError>);

impl EdgeBody {
    pub(super) fn new<B>(body: B) -> Self
    where
        B: http_body::Body<Data = Bytes> + Send + 'static,
        B::Error: Into<EdgeError>,
    {
        use http_body_util::BodyExt;
        Self(body.map_err(Into::into).boxed_unsync())
    }
}

impl Default for EdgeBody {
    fn default() -> Self {
        Self::new(http_body_util::Empty::new())
    }
}

impl From<Bytes> for EdgeBody {
    fn from(bytes: Bytes) -> Self {
        Self::new(http_body_util::Full::new(bytes))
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
        Pin::new(&mut self.0).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.0.size_hint()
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
type S3EdgeService = TopologyCutoverWriteFenceService<super::vector::VectorDispatch<GatewayS3Service>>;

/// The gateway stack under the middleware, answering in the middleware's body and error types.
#[derive(Clone)]
struct GatewayEdgeService(GatewayStack);

impl<B> Service<HttpRequest<B>> for GatewayEdgeService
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
        let answer = self.0.call(request);
        Box::pin(async move { Ok(answer.await.map(EdgeBody::new)) })
    }
}

#[derive(Clone)]
struct NativeConsoleEdgeService {
    router: axum::Router,
    server_ctx: Arc<ServerContextSlot>,
}

impl NativeConsoleEdgeService {
    fn for_config(config: &config::Config, server_ctx: Arc<ServerContextSlot>) -> Option<Self> {
        config.console_enable.then(|| Self {
            router: admin::console::make_console_server(),
            server_ctx,
        })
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
    assembly: GatewayAssembly,
) -> Result<GatewayS3Service> {
    let server_ctx = Arc::clone(&assembly.server_ctx);
    let native_admin = GatewayEdgeService(GatewayStack::assemble_admin(assembly.clone()).map_err(Error::other)?);
    let router = admin::make_admin_router(config.console_enable, Arc::clone(&server_ctx))?;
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
        .with_native_console(NativeConsoleEdgeService::for_config(config, server_ctx))
        .with_reserved_console(reserved_console)
        .with_native_website(NativeWebsiteEdgeService::claiming(website))
        .with_native_admin(Some(native_admin))
        .with_control_plane(Some(control_plane)))
}

/// Restricts dedicated console listeners to control-plane routes without reading or buffering any
/// request body. S3 request integrity and digest checks are enforced post-auth by `rustfs-gateway`
/// (and post-auth SigV2 `Content-MD5` admission in `gateway_handlers::access`).
#[derive(Clone)]
struct ConsoleListenerRouteService<S> {
    inner: S,
    console_listener: bool,
}

impl<S> ConsoleListenerRouteService<S> {
    fn new(inner: S, console_listener: bool) -> Self {
        Self { inner, console_listener }
    }
}

impl<S, B, R> Service<HttpRequest<B>> for ConsoleListenerRouteService<S>
where
    S: Service<HttpRequest<B>, Response = Response<R>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    B: Send + 'static,
    R: Default + Send + 'static,
{
    type Response = Response<R>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: HttpRequest<B>) -> Self::Future {
        if self.console_listener && !admin::router::console_listener_route(request.method(), request.uri(), request.headers()) {
            let mut response = Response::new(R::default());
            *response.status_mut() = http::StatusCode::NOT_FOUND;
            return Box::pin(async move { Ok(response) });
        }
        Box::pin(self.inner.call(request))
    }
}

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
    type Future = Pin<Box<dyn Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: HttpRequest<B>) -> Self::Future {
        let is_s3_write = matches!(*request.method(), http::Method::PUT | http::Method::POST | http::Method::DELETE)
            && !admin::router::claims_route(request.method(), request.uri(), request.headers())
            && !admin::router::claims_native_console_route(request.method(), request.uri());
        if !is_s3_write {
            return Box::pin(self.inner.call(request));
        }
        let server_ctx = Arc::clone(&self.server_ctx);
        let http1 = request.version() < http::Version::HTTP_2;
        let request_id = request
            .extensions()
            .get::<crate::storage_api::server::http::request_context::RequestContext>()
            .and_then(rustfs_gateway_adapter::host_request_id)
            .map(|id| id.request_id().as_str().to_owned());
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        Box::pin(async move {
            if let Err(message) = crate::pool_reload::wait_or_fence_s3_write_during_cutover(Some(&server_ctx)).await {
                let request_id = request_id.unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
                return Ok(topology_cutover_write_fence_response(&message, &request_id, http1));
            }
            inner.call(request).await
        })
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

/// Renders an S3 `503 ServiceUnavailable` response when data-plane writes are fenced during an
/// unresolved distributed pool topology cutover.
fn topology_cutover_write_fence_response(message: &str, request_id: &str, http1: bool) -> Response<EdgeBody> {
    let message = escape_cutover_xml_text(message);
    let request_id_xml = escape_cutover_xml_text(request_id);
    let xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>ServiceUnavailable</Code><Message>{message}</Message><RequestId>{request_id_xml}</RequestId></Error>"
    );
    let content_length = xml.len();
    let mut response = Response::new(EdgeBody::from(Bytes::from(xml)));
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
        peer_addr = %request_peer_addr(request),
        uri = %redact_sensitive_uri_query(request.uri()),
        version = ?request.version(),
        user_agent = tracing::field::Empty,
        content_type = tracing::field::Empty,
        content_length = tracing::field::Empty,
    );
    if span.is_disabled() {
        return span;
    }
    let parent_context =
        global::get_text_map_propagator(|propagator| propagator.extract(&HeaderMapCarrier::new(request.headers())));
    if let Err(e) = span.set_parent(parent_context) {
        debug!(component = LOG_COMPONENT_SERVER, subsystem = LOG_SUBSYSTEM_HTTP, error = ?e, "Failed to propagate tracing context");
    }
    for (header_name, header_value) in request.headers() {
        let value = header_value.to_str().unwrap_or("invalid");
        if header_name == "user-agent" {
            span.record("user_agent", value);
        } else if header_name == "content-type" {
            span.record("content_type", value);
        } else if header_name == "content-length" {
            span.record("content_length", value);
        }
    }

    span
}

// Keep TCP and QUIC on the same external request stack. A macro preserves the
// concrete Tower types for each streaming request body without boxing TCP.
macro_rules! external_service_stack {
    ($service:expr, $remote_addr:expr, $trusted_proxy_layer:expr, $is_console:expr,
     $rate_limit_layer:expr, $connection_is_tls:expr, $readiness:expr, $keystone_auth:expr,
     $compression_config:expr, $server_ctx:expr, $vh_domain_hosts:expr) => {{
        let remote_addr = $remote_addr;
        let trusted_proxy_layer = $trusted_proxy_layer;
        let is_console = $is_console;
        let rate_limit_layer = $rate_limit_layer;
        let connection_is_tls = $connection_is_tls;
        let readiness = $readiness;
        let keystone_auth = $keystone_auth;
        let compression_config = $compression_config;
        let server_ctx = $server_ctx;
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
                if request.version() == Version::HTTP_3 {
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
            .layer(ExternalRequestContextLayer::new(is_console))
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
            .layer(ReadinessGateLayer::new(readiness.clone()))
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
            .layer(CompressionLayer::new().compress_when(PathAwareHttpCompressionPredicate::new(compression_config.clone())))
            .option_layer(compression_config.enabled.then_some(PathCategoryInjectionLayer))
            .layer(IcebergRestErrorCompatLayer)
            .layer(PostObjectLocationFixLayer::new(vh_domain_hosts.clone(), connection_is_tls))
            .layer(ConditionalCorsLayer::new().with_vh_domain_hosts(vh_domain_hosts))
            .option_layer(if is_console { Some(RedirectLayer) } else { None })
            .layer(BodylessStatusFixLayer)
            .layer(HeadRequestBodyFixLayer)
            .layer(PublicHealthEndpointLayer::new(server_ctx, readiness))
            .service($service)
    }};
}

pub async fn start_http_server(
    config: &config::Config,
    readiness: Arc<GlobalReadiness>,
    server_ctx: Arc<ServerContextSlot>,
) -> Result<(ShutdownHandle, SocketAddr)> {
    #[cfg(test)]
    {
        start_http_server_inner(config, readiness, server_ctx, None).await
    }
    #[cfg(not(test))]
    {
        start_http_server_inner(config, readiness, server_ctx).await
    }
}

async fn start_http_server_inner(
    config: &config::Config,
    readiness: Arc<GlobalReadiness>,
    server_ctx: Arc<ServerContextSlot>,
    #[cfg(test)] test_control: Option<Arc<HttpLeafTestControl>>,
) -> Result<(ShutdownHandle, SocketAddr)> {
    crate::server::init_console_prefix()?;
    let server_addr = parse_and_resolve_address(config.address.as_str()).map_err(Error::other)?;

    // The listening address and port are obtained from the parameters
    let listener = {
        let mut server_addr = server_addr;

        // Try to create a socket for the address family; if that fails, fallback to IPv4.
        let mut socket = match socket2::Socket::new(
            socket2::Domain::for_address(server_addr),
            socket2::Type::STREAM,
            Some(socket2::Protocol::TCP),
        ) {
            Ok(s) => s,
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

        // If address is IPv6 try to enable dual-stack; on failure, switch to IPv4 socket.
        #[cfg(not(target_os = "openbsd"))]
        if server_addr.is_ipv6()
            && let Err(e) = socket.set_only_v6(false)
        {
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

        configure_listener_socket(&socket, recv_buffer_bytes)?;

        // Attempt bind; if bind fails for IPv6, try IPv4 fallback once more.
        if let Err(bind_err) = socket.bind(&server_addr.into()) {
            warn!(
                event = EVENT_HTTP_BIND_FAILED,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_STARTUP,
                bind_addr = %server_addr,
                error = %bind_err,
                "HTTP listener bind failed"
            );
            if server_addr.is_ipv6() {
                // Try IPv4 fallback
                let ipv4_addr = SocketAddr::new(std::net::Ipv4Addr::UNSPECIFIED.into(), server_addr.port());
                server_addr = ipv4_addr;
                socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, Some(socket2::Protocol::TCP))?;
                configure_listener_socket(&socket, recv_buffer_bytes)?;
                socket.bind(&server_addr.into())?;
                socket.listen(backlog)?;
            } else {
                return Err(bind_err);
            }
        } else {
            // Listen on the socket when initial bind succeeded
            socket.listen(backlog)?;
        }
        TcpListener::from_std(socket.into())?
    };

    let tls_path = config.tls_path.as_deref().map(str::trim).unwrap_or_default();
    let tls_path_configured = !tls_path.is_empty();

    #[cfg(feature = "http3")]
    let http3_enabled = !config.console_enable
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
    if config.console_enable {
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
    let host_domain_sets = s3_host_domains(config)?;
    let rate_limit_vh_domains: Vec<String> = host_domain_sets.iter().flatten().cloned().collect();
    // Same domain set for resolving the bucket of virtual-hosted-style CORS requests.
    let vh_domain_hosts = rate_limit_vh_domain_hosts(rate_limit_vh_domains.clone());

    let website_domains = website_host_domains(config)?.unwrap_or_default();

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
        crate::vector::lance::ManifestIoLimits {
            max_manifest_bytes: std::num::NonZeroU64::new(64 * 1024 * 1024).expect("positive manifest read limit"),
            max_concurrent_reads: std::num::NonZeroUsize::new(4).expect("positive manifest concurrency"),
        },
        std::num::NonZeroUsize::new(3).expect("positive Vector write attempt limit"),
    );
    let s3_service = super::vector::VectorDispatch::new(s3_service, vector_service);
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
                false,
                h3_rate_limit.clone(),
                true,
                h3_readiness.clone(),
                h3_keystone.clone(),
                h3_compression.clone(),
                h3_server_ctx.clone(),
                h3_vh_domain_hosts.clone()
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

    let is_console = config.console_enable;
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
        let http1_max_buf_size =
            rustfs_utils::get_env_usize(rustfs_config::ENV_HTTP1_MAX_BUF_SIZE, rustfs_config::DEFAULT_HTTP1_MAX_BUF_SIZE);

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
        let stopped_during_warmup = if is_console {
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
                *control.peer_refresh_task.lock() = Some(peer_refresh_task);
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
        let tls_handshake_stop = tokio_util::sync::CancellationToken::new();
        debug!(
            event = EVENT_HTTP_ACCEPT_LOOP_STATE,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_TRANSPORT,
            state = "started",
            "HTTP accept loop started"
        );

        'accept_root: loop {
            tasks.reap_ready();
            trace!("Waiting for new connection");
            if stopped_during_warmup || !matches!(shutdown_rx.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty))
            {
                break;
            }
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
                                _ = shutdown_rx.recv() => {
                            info!(
                                event = EVENT_HTTP_ACCEPT_LOOP_STATE,
                                component = LOG_COMPONENT_SERVER,
                                subsystem = LOG_SUBSYSTEM_TRANSPORT,
                                state = "shutdown_signal_received",
                                "HTTP accept loop state changed"
                            );
                                    break 'accept_root;
                                }
                                result = permit.as_mut() => match result {
                                    Ok(permit) => break Some(permit),
                                    Err(_) => break 'accept_root,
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
                            _ = shutdown_rx.recv() => {
                            info!(
                                event = EVENT_HTTP_ACCEPT_LOOP_STATE,
                                component = LOG_COMPONENT_SERVER,
                                subsystem = LOG_SUBSYSTEM_TRANSPORT,
                                state = "shutdown_signal_received",
                                "HTTP accept loop state changed"
                            );
                                break 'accept_root;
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
                            _ = shutdown_rx.recv() => {
                            info!(
                                event = EVENT_HTTP_ACCEPT_LOOP_STATE,
                                component = LOG_COMPONENT_SERVER,
                                subsystem = LOG_SUBSYSTEM_TRANSPORT,
                                state = "shutdown_signal_received",
                                "HTTP accept loop state changed"
                            );
                                break 'accept_root;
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
            if !matches!(shutdown_rx.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)) {
                break;
            }
            configure_accepted_socket(&socket);

            let connection_ctx = ConnectionContext {
                http_server: http_server.clone(),
                internode_http_server: internode_http_server.clone(),
                cluster_peer_ips: Arc::clone(&cluster_peer_ips),
                task_owner: tasks.clone(),
                s3_service: s3_service.clone(),
                compression_config: compression_config.clone(),
                is_console,
                vh_domain_hosts: vh_domain_hosts.clone(),
                readiness: readiness.clone(),
                keystone_auth: auth_keystone::get_keystone_auth(),
                trusted_proxy_layer: rustfs_trusted_proxies::is_enabled().then(|| rustfs_trusted_proxies::layer().clone()),
                rate_limit_layer: api_rate_limit_layer.clone(),
                server_ctx: Arc::clone(&server_ctx),
                tls_handshake_timeout: Duration::from_secs(http1_header_read_timeout),
                tls_handshake_stop: tls_handshake_stop.clone(),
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
                *control.connection_task.lock() = Some(connection_task);
                *control.connection_abort.lock() = tasks
                    .0
                    .joins
                    .lock()
                    .handles
                    .iter()
                    .find(|handle| handle.id() == connection_task)
                    .map(tokio::task::JoinHandle::abort_handle);
            }
            #[cfg(not(test))]
            let _ = connection_task;
        }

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
        drop(http_server);
        drop(internode_http_server);
        #[cfg(feature = "http3")]
        let unverified_h3 = http3_server.is_some();
        #[cfg(not(feature = "http3"))]
        let unverified_h3 = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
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
        .max_buf_size(http1_max_buf_size)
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
    is_console: bool,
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
    tls_handshake_stop: tokio_util::sync::CancellationToken,
    /// Inter-chunk timeout used while discarding a raw HTTP/1 request body
    /// after an S3 operation has already produced its response.
    request_body_idle_timeout: Duration,
}

#[derive(Clone)]
struct PathDispatchService<A, B> {
    external: A,
    internode: B,
}

impl<A, B> PathDispatchService<A, B> {
    fn new(external: A, internode: B) -> Self {
        Self { external, internode }
    }

    fn is_internode_path(path: &str) -> bool {
        crate::server::has_path_prefix(path, crate::server::RPC_PREFIX)
    }
}

impl<A, B, ExternalBody, InternodeBody> Service<HttpRequest<Incoming>> for PathDispatchService<A, B>
where
    A: Service<HttpRequest<Incoming>, Response = Response<ExternalBody>> + Clone + Send + 'static,
    A::Future: Send + 'static,
    B: Service<HttpRequest<Incoming>, Response = Response<InternodeBody>, Error = A::Error> + Clone + Send + 'static,
    B::Future: Send + 'static,
    ExternalBody: 'static,
    InternodeBody: 'static,
{
    type Response = Response<http_body_util::Either<ExternalBody, InternodeBody>>;
    type Error = A::Error;
    type Future = Pin<Box<dyn Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        match self.external.poll_ready(cx)? {
            Poll::Ready(()) => self.internode.poll_ready(cx),
            Poll::Pending => Poll::Pending,
        }
    }

    fn call(&mut self, req: HttpRequest<Incoming>) -> Self::Future {
        if Self::is_internode_path(req.uri().path()) {
            let future = self.internode.call(req);
            Box::pin(async move {
                let (parts, body) = future.await?.into_parts();
                Ok(Response::from_parts(parts, http_body_util::Either::Right(body)))
            })
        } else {
            let future = self.external.call(req);
            Box::pin(async move {
                let (parts, body) = future.await?.into_parts();
                Ok(Response::from_parts(parts, http_body_util::Either::Left(body)))
            })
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

/// Process a single incoming TCP connection.
///
/// This function is executed in a new Tokio task, and it will:
/// 1. If TLS is configured, perform TLS handshake.
/// 2. Build a complete service stack for this connection, including S3, RPC services, and all middleware.
/// 3. Use Hyper to handle HTTP requests on this connection.
/// 4. Incorporate connections into the management of elegant closures.
#[instrument(skip_all, fields(peer_addr = %socket.peer_addr().map(|a| a.to_string()).unwrap_or_else(|_| "unknown".to_string())
))]
fn process_connection(
    socket: TcpStream,
    tls_acceptor: Option<Arc<TlsAcceptorHolder>>,
    context: ConnectionContext,
    graceful: Watcher,
    connection_permit: Option<OwnedSemaphorePermit>,
) -> impl std::future::Future<Output = ()> + Send + 'static {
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
            is_console,
            vh_domain_hosts,
            readiness,
            keystone_auth,
            trusted_proxy_layer,
            rate_limit_layer,
            server_ctx,
            tls_handshake_timeout,
            tls_handshake_stop,
            request_body_idle_timeout,
        } = context;

        // Whether this listener terminated TLS for this connection; the SSE-C
        // transport policy needs the connection's own answer, not a
        // deployment-wide setting.
        let connection_is_tls = tls_acceptor.is_some();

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
        let node_service = InterceptedService::new(
            NodeServiceServer::new(make_server_for_slot(Arc::clone(&server_ctx)))
                .max_decoding_message_size(rpc_max_message_size)
                .max_encoding_message_size(rpc_max_message_size),
            check_auth,
        );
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
        let rpc_service = RpcRequestPathService::new(
            Routes::new(node_service)
                .add_service(InterceptedService::new(
                    storage::tonic_service::make_scanner_control_server_for_slot(Arc::clone(&server_ctx)),
                    check_auth,
                ))
                .add_service(heal_control_service)
                .add_service(tier_mutation_control_service)
                .prepare(),
        );

        let http_service = ConsoleListenerRouteService::new(s3_service, is_console);
        #[cfg(feature = "swift")]
        let http_service = SwiftService::new(!is_console, None, http_service);
        let http_service =
            EarlyResponseBodyService::new(http_service, request_body_idle_timeout).with_task_owner(task_owner.clone());
        #[cfg(not(feature = "internode-transport"))]
        let http_service = InternodeRpcService::new(http_service);
        #[cfg(feature = "internode-transport")]
        let http_service =
            InternodeRpcService::with_external_control(http_service, if is_console { None } else { server_ctx.peer_control() });

        let external_service = hybrid(http_service.clone(), rpc_service.clone());
        let internode_service = hybrid(http_service, rpc_service);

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
        // Only AddExtensionLayer (layers 1-2) are per-connection; layers 3-24 are stateless or conditional.
        //
        //  1. AddExtensionLayer<RemoteAddr>           — per-connection peer address
        //  2. AddExtensionLayer<SocketAddr>           — per-connection raw socket addr (TrustedProxy)
        //  3. TrustedProxyLayer                       — conditional, parses X-Forwarded-For
        //  4. MapRequest                              — HTTP/3 forwarded-proto normalization
        //  5. ExternalRequestContextLayer             — S3 canonical ID / control-plane propagated ID
        //  6. StsQueryApiCompatLayer                  — route-scoped STS envelopes, including outer short-circuit errors
        //  7. EmptyBodyContentLengthCompatLayer       — adds Content-Length: 0 for admin, console and internode routes (S3 half retired)
        //  8. CatchPanicLayer                         — panic → 500
        //  9. RateLimitLayer                          — conditional (external stack only), per-client 429 throttling
        // 10. SsecTransportLayer                      — SSE-C plaintext transport check / RUSTFS_SSE_C_REQUIRE_TLS
        // 11. ReadinessGateLayer                      — blocks until ready
        // 12. KeystoneAuthLayer                       — X-Auth-Token validation
        // 13. InFlightLayer                           — RAII in-flight request gauge guard
        // 14. TraceLayer                              — request span creation + metrics
        // 15. RequestLoggingLayer                     — single completion event per request
        // 16. CompressionLayer                        — response compression predicate (whitelist, path-aware)
        // 17. PathCategoryInjectionLayer              — conditional, injects path category when compression is enabled
        // 18. IcebergRestErrorCompatLayer             — Iceberg REST JSON error compatibility
        // 19. PostObjectLocationFixLayer              — absolute, encoded POST Object Location
        // 20. ConditionalCorsLayer                    — S3 API CORS
        // 21. RedirectLayer                           — console redirect (conditional)
        // 22. BodylessStatusFixLayer                  — clears body for 1xx/204/205/304 responses across gateway/website/console
        // 23. HeadRequestBodyFixLayer                 — strips actual body bytes from HEAD responses across gateway/website/console
        // 24. PublicHealthEndpointLayer               — handles public health before the stack
        // `tests::stack_census` and `tests::middleware_matrix_census` pin this 24-layer order
        // against the real `external_service_stack!` expansion. Per T2.12 (rustfs/backlog#2771),
        // the five S3-only s3s patch layers were deleted (SigV4HeaderGuard, S3ErrorMessageCompat,
        // DoubleSlashListBucketsCompat, VirtualHostStyleHint, ObjectAttributesEtagFix), while
        // layers 6, 7, 18, 22 and 23 in `server::legacy_compat` remain retained on the outer stack
        // for their active non-S3 / shared outer-edge responsibilities.
        // The internode lane below intentionally keeps only the shared
        // transport/auth/observability subset needed by `/rustfs/rpc/...`.
        // ─────────────────────────────────────────────────────────────
        let build_external_stack = |service| {
            external_service_stack!(
                service,
                remote_addr,
                trusted_proxy_layer.clone(),
                is_console,
                rate_limit_layer.clone(),
                connection_is_tls,
                readiness.clone(),
                keystone_auth.clone(),
                compression_config.clone(),
                server_ctx.clone(),
                vh_domain_hosts.clone()
            )
        };
        let build_internode_stack = |service| {
            ServiceBuilder::new()
                .layer(AddExtensionLayer::new(remote_addr))
                .option_layer(remote_addr.map(|ra| AddExtensionLayer::new(ra.0)))
                .option_layer(trusted_proxy_layer.clone())
                .layer(SetRequestIdLayer::x_request_id(MakeRequestUuid))
                .layer(RequestContextLayer)
                .layer(EmptyBodyContentLengthCompatLayer)
                .layer(CatchPanicLayer::new())
                .layer(ReadinessGateLayer::new(readiness.clone()))
                .layer(KeystoneAuthLayer::new(keystone_auth.clone()))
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
                .layer(PropagateRequestIdLayer::x_request_id())
                .layer(CompressionLayer::new().compress_when(PathAwareHttpCompressionPredicate::new(compression_config.clone())))
                .option_layer(compression_config.enabled.then_some(PathCategoryInjectionLayer))
                // The internode lane only serves `/rustfs/rpc/...` gRPC requests.
                // Keep safety/observability layers above, but leave S3/REST
                // compatibility rewrites on the external lane.
                .service(service)
        };
        let external_stack_service = build_external_stack(external_service);
        let internode_stack_service = build_internode_stack(internode_service);
        let hybrid_service = PathDispatchService::new(external_stack_service, internode_stack_service);

        #[cfg(test)]
        let hybrid_service = HttpLeafTestService {
            inner: hybrid_service,
            control: task_owner.test_control(),
        };
        let hybrid_service = TowerToHyperService::new(hybrid_service);

        let conn_server = || {
            if !is_console
                && let Some(remote) = remote_addr
                && cluster_peer_ips.contains(remote.0.ip())
            {
                &internode_http_server
            } else {
                &http_server
            }
        };

        // Decide whether to handle HTTPS or HTTP connections based on the existence of TLS Acceptor
        if let Some(holder) = tls_acceptor {
            trace!("TLS handshake start");
            let peer_addr = socket
                .peer_addr()
                .ok()
                .map_or_else(|| "unknown".to_string(), |addr| addr.to_string());
            let acceptor = holder.get();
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
                    let stream = TokioIo::new(tls_socket);
                    let conn = conn_server().serve_connection(stream, hybrid_service);
                    if let Err(err) = graceful.watch(conn).await {
                        handle_connection_error(Some(peer_addr.as_str()), &*err);
                    }
                }
                Err(TlsAcceptFailure::Timeout) => {
                    let kind = TlsHandshakeFailureKind::Timeout;
                    let err = format!("TLS handshake did not complete within {}s", tls_handshake_timeout.as_secs());
                    log_tls_handshake_failure(&peer_addr, kind, &err);
                    counter!("rustfs_tls_handshake_failures", &[("failure_type", kind.as_str())]).increment(1);

                    return;
                }
                Err(TlsAcceptFailure::Handshake(err)) => {
                    let err_str = err.to_string();
                    let kind = TlsHandshakeFailureKind::classify(&err_str);
                    log_tls_handshake_failure(&peer_addr, kind, &err);
                    counter!("rustfs_tls_handshake_failures", &[("failure_type", kind.as_str())]).increment(1);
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
fn check_auth(req: Request<()>) -> std::result::Result<Request<()>, Status> {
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

fn configure_listener_socket(socket: &socket2::Socket, recv_buffer_bytes: usize) -> Result<()> {
    if let Err(e) = socket.set_reuse_address(true) {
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

    // 2. Enable SO_REUSEPORT for better multi-core scalability on supported platforms
    #[cfg(all(unix, not(target_os = "solaris"), not(target_os = "illumos")))]
    if let Err(e) = socket.set_reuse_port(true) {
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
    if let Err(e) = socket.set_send_buffer_size(4 * rustfs_config::MI_B) {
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
mod tests;
