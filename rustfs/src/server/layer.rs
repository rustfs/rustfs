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

use super::health::HealthResponseParts;
use super::http::ListenerRoute;
use super::runtime_sources;
use crate::admin::console::is_console_path;
use crate::app::object_traffic_health::ObjectTrafficHealth;
use crate::server::cors;
use crate::server::hybrid::{HybridBody, is_grpc_request};
use crate::server::rate_limit::virtual_host_bucket;
use crate::server::{
    ADMIN_PREFIX, ApiPathMatch, HEALTH_COMPAT_LIVE_PATH, HEALTH_PREFIX, HEALTH_READY_PATH, HealthProbe, MINIO_ADMIN_PREFIX,
    MINIO_HEALTH_CLUSTER_PATH, MINIO_HEALTH_CLUSTER_READ_PATH, MINIO_HEALTH_LIVE_PATH, MINIO_HEALTH_READY_PATH, PROFILE_CPU_PATH,
    PROFILE_MEMORY_PATH, RPC_PREFIX, VERSION, active_http_requests, build_health_response_parts, collect_probe_readiness,
    console_api_prefix, console_prefix, has_path_prefix, is_admin_path, is_table_catalog_path, kms_probe_staleness_limit,
    kms_ready_from_probe, strip_console_api_prefix,
};
use crate::server::{ListenerRole, RemoteAddr};
use crate::shared_types::ReadinessDegradedReason;
use crate::storage_api::server::layer::apply_cors_headers;
#[cfg(feature = "diagnostic-local-batch")]
use crate::storage_api::server::layer::batch_diagnostic;
use crate::storage_api::server::layer::request_context::{
    RequestContext, extract_request_id_from_headers, in_propagated_request_id,
};
use bytes::Bytes;
use futures::future::{BoxFuture, Either, Ready, ready};
use http::{HeaderMap, HeaderValue, Method, Request as HttpRequest, Response, StatusCode, Uri};
use http_body::Body;
#[cfg(test)]
use http_body_util::{BodyExt, Full};
#[cfg(test)]
use hyper::body::Incoming;
use pin_project_lite::pin_project;
use rustfs_common::GlobalReadiness;
use rustfs_common::trace_bus::{
    TelemetryTraceEvent, TelemetryTraceOperation, TelemetryTraceStatus, telemetry_trace_emit, telemetry_trace_subscriber_count,
};
use rustfs_concurrency::foreground::{CompletionOutcome, ForegroundClass, ForegroundObservation};
use rustfs_io_metrics::s3_http_metrics::S3HttpRequestGuard;
use rustfs_obs::HTTP_SERVER_LOG_TARGET;
#[cfg(feature = "swift")]
use rustfs_protocols::swift::SwiftRouter;
use rustfs_utils::get_env_opt_str;
use rustfs_utils::http::headers::{AMZ_REQUEST_ID, REQUEST_ID_HEADER};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tower::{Layer, Service};
use tracing::{Level, debug, error, info, warn};
use url::form_urlencoded;

const HTTP_REQUEST_COMPLETED_EVENT: &str = "http_request_completed";
pub(super) const S3_503_SUBCAUSE_HEADER: http::HeaderName = http::HeaderName::from_static("x-rustfs-503-subcause");

const HTTP_REQUEST_FAILED_EVENT: &str = "http_request_failed";

const HTTP_REQUEST_INFLIGHT_SLOW_EVENT: &str = "http_request_inflight_slow";

pub(super) const LOG_COMPONENT_SERVER: &str = "server";

pub(super) const LOG_SUBSYSTEM_HTTP: &str = "http";

const REDACTED_QUERY_VALUE: &str = "redacted";
#[cfg(feature = "diagnostic-local-batch")]
type BatchDiagnosticRequest = Option<Arc<str>>;
#[cfg(not(feature = "diagnostic-local-batch"))]
type BatchDiagnosticRequest = ();
const OBJECT_ZIP_DOWNLOADS_PATH: &str = "/v3/object-zip-downloads/";

const HTTP_REQUEST_INFLIGHT_WARN_THRESHOLD: Duration = Duration::from_secs(5);

static HTTP_SERVER_ERROR_LOGS: [rustfs_utils::LogThrottle; 100] = [const { rustfs_utils::LogThrottle::new(5_000) }; 100];

#[cfg(feature = "swift")]
const SWIFT_API_PATH_PREFIX: &str = "/v1/";

pub(crate) fn redact_sensitive_uri_query(uri: &http::Uri) -> String {
    redact_sensitive_uri_query_under(uri, console_api_prefix())
}

fn redact_sensitive_uri_query_under(uri: &http::Uri, api_prefix: Option<&str>) -> String {
    let path = uri.path();
    let Some(query) = uri.query() else {
        return uri.to_string();
    };
    let raw_matching_path = path_under_console_api_prefix(path, api_prefix);
    let decoded_matching_path = path.contains('%').then(|| {
        let decoded = percent_encoding::percent_decode_str(path).decode_utf8_lossy();
        path_under_console_api_prefix(&decoded, api_prefix).to_string()
    });
    let matching_paths = || std::iter::once(raw_matching_path).chain(decoded_matching_path.as_deref());
    let is_zip_download = matching_paths().any(is_object_zip_download_path);
    let is_oidc_sensitive = matching_paths().any(is_oidc_sensitive_query_path);

    let mut redacted_token = false;
    let mut serializer = form_urlencoded::Serializer::new(String::new());
    for (key, value) in form_urlencoded::parse(query.as_bytes()) {
        let oidc_secret = is_oidc_sensitive
            && ["code", "state", "logout_token"]
                .iter()
                .any(|sensitive| key.eq_ignore_ascii_case(sensitive));
        if ["X-Amz-Signature", "X-Amz-Security-Token", "Signature"]
            .iter()
            .any(|sensitive| key.eq_ignore_ascii_case(sensitive))
            || (key == "token" && is_zip_download)
            || oidc_secret
        {
            redacted_token = true;
            serializer.append_pair(&key, REDACTED_QUERY_VALUE);
        } else {
            serializer.append_pair(&key, &value);
        }
    }

    if !redacted_token {
        return uri.to_string();
    }

    let redacted_query = serializer.finish();
    let path_and_query = if redacted_query.is_empty() {
        path.to_string()
    } else {
        format!("{path}?{redacted_query}")
    };
    let mut parts = uri.clone().into_parts();
    match path_and_query.parse() {
        Ok(path_and_query) => {
            parts.path_and_query = Some(path_and_query);
            http::Uri::from_parts(parts)
                .map(|uri| uri.to_string())
                .unwrap_or_else(|_| uri.to_string())
        }
        Err(_) => uri.to_string(),
    }
}

fn path_under_console_api_prefix<'a>(path: &'a str, api_prefix: Option<&str>) -> &'a str {
    api_prefix
        .and_then(|prefix| path.strip_prefix(prefix))
        .filter(|remainder| remainder.starts_with('/'))
        .unwrap_or(path)
}

fn is_object_zip_download_path(path: &str) -> bool {
    (path.starts_with(ADMIN_PREFIX) || path.starts_with(MINIO_ADMIN_PREFIX))
        && (path.contains(OBJECT_ZIP_DOWNLOADS_PATH) || path.contains("/media/v5/objectZipDownloads/"))
        && path.ends_with(".zip")
}

fn is_oidc_sensitive_query_path(path: &str) -> bool {
    path.strip_prefix(ADMIN_PREFIX)
        .or_else(|| path.strip_prefix(MINIO_ADMIN_PREFIX))
        .is_some_and(|path| {
            path.starts_with("/v3/oidc/callback/")
                || has_path_prefix(path, "/v3/oidc/logout")
                || has_path_prefix(path, "/v3/oidc/backchannel-logout")
                || path.starts_with("/auth/v5/oidc/callback/")
                || has_path_prefix(path, "/auth/v5/oidc/logout")
                || has_path_prefix(path, "/auth/v5/oidc/backchannel-logout")
        })
}

/// Tower middleware layer that creates a canonical [`RequestContext`] from HTTP headers
/// and injects it into `request.extensions()`.
///
/// This layer must be placed after `SetRequestIdLayer` in the middleware stack,
/// as it reads the `x-request-id` header that `SetRequestIdLayer` generates.
#[derive(Clone, Default)]
pub struct RequestContextLayer;

impl<S> Layer<S> for RequestContextLayer {
    type Service = RequestContextService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        RequestContextService { inner }
    }
}

/// Service that injects [`RequestContext`] into every request.
#[derive(Clone)]
pub struct RequestContextService<S> {
    inner: S,
}

impl<S, B> Service<HttpRequest<B>> for RequestContextService<S>
where
    S: Service<HttpRequest<B>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: HttpRequest<B>) -> Self::Future {
        let request_context = RequestContext::from_headers(req.headers());
        req.extensions_mut().insert(request_context);

        self.inner.call(req)
    }
}

fn uses_server_owned_s3_request_id<B>(req: &HttpRequest<B>, console_redirect_enabled: bool) -> bool {
    if is_grpc_request(req)
        || req.uri().path().starts_with(RPC_PREFIX)
        || is_sts_query_request(req.method(), req.uri(), req.headers())
        || (console_redirect_enabled && is_console_redirect_request(req))
    {
        return false;
    }

    #[cfg(feature = "swift")]
    if req.uri().path().starts_with(SWIFT_API_PATH_PREFIX) && SwiftRouter::new(true, None).matches(req.uri()) {
        return false;
    }

    let path = req.uri().path();
    let method = req.method();
    let is_public_health_alias_request = (method == Method::GET || method == Method::HEAD)
        && matches!(
            path,
            HEALTH_COMPAT_LIVE_PATH
                | MINIO_HEALTH_LIVE_PATH
                | MINIO_HEALTH_READY_PATH
                | MINIO_HEALTH_CLUSTER_PATH
                | MINIO_HEALTH_CLUSTER_READ_PATH
        )
        && is_public_health_endpoint_request(method, req.uri(), req.headers());

    !(is_control_plane_route(method, req.uri(), req.headers()) || is_public_health_alias_request)
}

/// Serves the embedded console's admin, STS and S3 requests under `RUSTFS_CONSOLE_API_PREFIX`.
///
/// The bundled console signs the unprefixed path and places the prefix on the wire
/// (`NEXT_PUBLIC_API_PREFIX`). Stripping the prefix before routing and signature verification makes
/// the gateway verify exactly the path the client signed. Only install this layer when the prefix
/// is configured.
#[derive(Clone)]
pub struct ApiPrefixLayer;

impl<S> Layer<S> for ApiPrefixLayer {
    type Service = ApiPrefixService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ApiPrefixService { inner }
    }
}

#[derive(Clone)]
pub struct ApiPrefixService<S> {
    inner: S,
}

impl<S, ReqBody, ResBody> Service<HttpRequest<ReqBody>> for ApiPrefixService<S>
where
    S: Service<HttpRequest<ReqBody>, Response = Response<ResBody>>,
    ResBody: Default,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Either<S::Future, Ready<Result<S::Response, S::Error>>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: HttpRequest<ReqBody>) -> Self::Future {
        if !strip_console_api_prefix_from_request(&mut req) {
            let response = Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(ResBody::default())
                .expect("valid response");
            return Either::Right(ready(Ok(response)));
        }
        Either::Left(self.inner.call(req))
    }
}

/// Returns false when the request must be rejected for a percent-encoded prefix variant.
fn strip_console_api_prefix_from_request<B>(req: &mut HttpRequest<B>) -> bool {
    strip_api_prefix_from_request(req, strip_console_api_prefix)
}

fn strip_api_prefix_from_request<B>(req: &mut HttpRequest<B>, strip: impl FnOnce(&str) -> ApiPathMatch<'_>) -> bool {
    let rewritten = match strip(req.uri().path()) {
        ApiPathMatch::Reject => return false,
        ApiPathMatch::PassThrough => return true,
        ApiPathMatch::Strip(remainder) => rewrite_console_api_prefixed_uri(req.uri(), remainder),
    };
    let Some(rewritten) = rewritten else {
        return false;
    };
    *req.uri_mut() = rewritten;
    true
}

/// Keeps scheme, authority and query. The bare prefix becomes `/`.
fn rewrite_console_api_prefixed_uri(uri: &Uri, remainder: &str) -> Option<Uri> {
    let remainder = if remainder.is_empty() { "/" } else { remainder };
    let path_and_query = match uri.query() {
        Some(query) => format!("{remainder}?{query}"),
        None => remainder.to_string(),
    };
    let mut parts = uri.clone().into_parts();
    parts.path_and_query = Some(path_and_query.parse().ok()?);
    Uri::from_parts(parts).ok()
}

/// Enforce the accepted socket's role after API prefix stripping and before
/// auth, website routing, alternate protocols and static site fallback.
#[derive(Clone, Copy)]
pub(crate) struct ListenerBoundaryLayer {
    role: ListenerRole,
    legacy_on_s3: Option<bool>,
    console: bool,
}

impl ListenerBoundaryLayer {
    pub(crate) fn new(role: ListenerRole, legacy_on_s3: Option<bool>, console: bool) -> Self {
        Self {
            role,
            legacy_on_s3,
            console,
        }
    }

    fn metric_route<B>(&self, request: &HttpRequest<B>, permitted: bool, v5: bool) -> &'static ListenerRoute {
        static WRONG_LISTENER: ListenerRoute = ListenerRoute::new("wrong_listener");
        static V5: ListenerRoute = ListenerRoute::new("admin_v5");
        static LEGACY: ListenerRoute = ListenerRoute::new("admin_legacy");
        static LIVE: ListenerRoute = ListenerRoute::new("live");
        static READY: ListenerRoute = ListenerRoute::new("ready");
        static CONSOLE: ListenerRoute = ListenerRoute::new("console");
        static DATA: ListenerRoute = ListenerRoute::new("data");

        if !permitted {
            return &WRONG_LISTENER;
        }
        if v5 {
            return &V5;
        }
        let path = request.uri().path();
        if has_path_prefix(path, ADMIN_PREFIX)
            || has_path_prefix(path, MINIO_ADMIN_PREFIX)
            || (request.method() == Method::GET && matches!(path, PROFILE_CPU_PATH | PROFILE_MEMORY_PATH))
        {
            return &LEGACY;
        }
        if self.role == ListenerRole::Management {
            if let Some(probe) = management_probe(path) {
                if matches!(*request.method(), Method::GET | Method::HEAD)
                    && is_health_bucket_request(request.method(), request.uri(), request.headers())
                {
                    return &WRONG_LISTENER;
                }
                return match probe {
                    ManagementProbe::Live | ManagementProbe::Legacy(HealthProbe::Liveness) => &LIVE,
                    ManagementProbe::Ready | ManagementProbe::Legacy(_) => &READY,
                    ManagementProbe::DataOnly => &WRONG_LISTENER,
                };
            }
            return &CONSOLE;
        }
        match resolve_public_health_probe(request.method(), path) {
            Some(probe) if !is_health_bucket_request(request.method(), request.uri(), request.headers()) => match probe {
                HealthProbe::Liveness => &LIVE,
                _ => &READY,
            },
            _ => &DATA,
        }
    }

    fn permits<B>(&self, request: &HttpRequest<B>) -> bool {
        let path = request.uri().path();
        let v5 = crate::admin::route_table::is_management_path(path);
        // An unconfigured installation keeps its original listener topology
        // and cannot accidentally advertise a new management endpoint.
        let Some(legacy) = self.legacy_on_s3 else {
            return !v5;
        };
        let admin = has_path_prefix(path, ADMIN_PREFIX) || has_path_prefix(path, MINIO_ADMIN_PREFIX);
        let profile = request.method() == Method::GET && matches!(path, PROFILE_CPU_PATH | PROFILE_MEMORY_PATH);
        if self.role == ListenerRole::Data {
            if !admin {
                return !profile || legacy;
            }
            let suffix = path
                .strip_prefix(ADMIN_PREFIX)
                .or_else(|| path.strip_prefix(MINIO_ADMIN_PREFIX))
                .unwrap_or_default();
            return legacy
                && (has_path_prefix(suffix, "/v3")
                    || has_path_prefix(suffix, "/v4")
                    || has_path_prefix(suffix, "/debug")
                    || matches!(suffix, "/export-bucket-metadata" | "/import-bucket-metadata"));
        }

        if is_grpc_request(request)
            || request.headers().contains_key("x-amz-target")
            || super::vector::claims_scope_service(request, "s3vectors")
            || super::vector::claims_scope_service(request, "s3tables")
            || crate::admin::router::is_object_lambda_request(request.method(), request.uri())
            || crate::admin::handlers::s3_extension::route_key(request.method(), request.uri()).is_some()
        {
            return false;
        }
        if admin {
            return !(v5 && has_path_prefix(path, MINIO_ADMIN_PREFIX))
                && (!has_path_prefix(path, "/rustfs/admin/auth")
                    || crate::admin::handlers::oidc::is_v5_oidc_request(request.method(), path))
                && !has_path_prefix(path, "/minio/admin/auth");
        }
        // The embedded Console signs its version request. Keep this exception
        // on the exact endpoint, separate from static assets and S3 URLs.
        if self.console && path.strip_prefix(console_prefix()) == Some(VERSION) && request.uri().query().is_none() {
            return matches!(*request.method(), Method::GET | Method::HEAD | Method::OPTIONS);
        }
        profile
            || management_probe(path).is_some()
            || (self.console
                && matches!(*request.method(), Method::GET | Method::HEAD)
                && !crate::auth::has_s3_signature_markers(request.headers(), request.uri().query())
                && (is_console_path(path) || is_console_redirect_request(request)))
    }
}

impl<S> Layer<S> for ListenerBoundaryLayer {
    type Service = ListenerBoundaryService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ListenerBoundaryService { inner, boundary: *self }
    }
}

#[derive(Clone)]
pub(crate) struct ListenerBoundaryService<S> {
    inner: S,
    boundary: ListenerBoundaryLayer,
}

type BoundaryBody = tower_http::body::UnsyncBoxBody<Bytes, tower::BoxError>;
type BoundaryDispatch<F, E> = Either<F, BoxFuture<'static, Result<Response<BoundaryBody>, E>>>;

pin_project! {
    pub(crate) struct ListenerBoundaryFuture<F> {
        #[pin]
        inner: F,
        role: ListenerRole,
        route: &'static ListenerRoute,
        start: Instant,
    }
}

impl<F, E> Future for ListenerBoundaryFuture<F>
where
    F: Future<Output = Result<Response<BoundaryBody>, E>>,
{
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let result = std::task::ready!(this.inner.poll(cx));
        this.route
            .observe(*this.role, result.as_ref().ok().map(Response::status), this.start.elapsed());
        Poll::Ready(result)
    }
}

fn boundary_body(bytes: Bytes) -> BoundaryBody {
    use http_body_util::{BodyExt as _, Full};
    BoundaryBody::new(Full::new(bytes).map_err(|never| -> tower::BoxError { match never {} }))
}

impl<S, ReqBody> Service<HttpRequest<ReqBody>> for ListenerBoundaryService<S>
where
    S: Service<HttpRequest<ReqBody>, Response = Response<BoundaryBody>>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = ListenerBoundaryFuture<BoundaryDispatch<S::Future, S::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: HttpRequest<ReqBody>) -> Self::Future {
        let v5 = crate::admin::route_table::is_management_path(request.uri().path());
        let head = request.method() == Method::HEAD;
        let permitted = self.boundary.permits(&request);
        let oidc = crate::admin::handlers::oidc::is_v5_oidc_request(request.method(), request.uri().path());
        let oidc_logout = oidc && request.method() == http::Method::POST;
        let route = self.boundary.metric_route(&request, permitted, v5);
        let role = self.boundary.role;
        let start = Instant::now();
        let observe = |inner: BoundaryDispatch<S::Future, S::Error>| ListenerBoundaryFuture {
            inner,
            role,
            route,
            start,
        };
        let token = request.headers().contains_key("x-auth-token") || request.headers().contains_key("x-storage-token");
        if !permitted || (v5 && token) {
            let http1 = request.version() < http::Version::HTTP_2;
            return observe(Either::Right(Box::pin(async move {
                let mut response = Response::new(BoundaryBody::default());
                *response.status_mut() = StatusCode::NOT_FOUND;
                if v5 {
                    let status = if permitted {
                        StatusCode::UNAUTHORIZED
                    } else {
                        StatusCode::NOT_FOUND
                    };
                    crate::admin::handlers::admin_v5::write_error(&mut response, status, head, boundary_body);
                }
                if http1 {
                    response
                        .headers_mut()
                        .insert(http::header::CONNECTION, HeaderValue::from_static("close"));
                }
                Ok(response)
            })));
        }
        let future = self.inner.call(request);
        if !v5 {
            return observe(Either::Left(future));
        }
        observe(Either::Right(Box::pin(async move {
            let mut response = future.await?;
            let status = response.status();
            if !status.is_success()
                && !(oidc && status.is_redirection())
                && !(oidc_logout && matches!(status, http::StatusCode::BAD_REQUEST | http::StatusCode::TOO_MANY_REQUESTS))
                && !response
                    .headers()
                    .get(http::header::CONTENT_TYPE)
                    .is_some_and(|v| v == "application/json")
            {
                crate::admin::handlers::admin_v5::write_error(&mut response, status, head, boundary_body);
            }
            Ok(response)
        })))
    }
}

/// Creates a server-owned context and response ID for S3 requests while
/// preserving the existing request-ID propagation contract for non-S3 routes.
#[derive(Clone, Default)]
pub struct ExternalRequestContextLayer {
    console_redirect_enabled: bool,
    #[cfg(test)]
    feedback_recorder: Option<&'static rustfs_concurrency::foreground::ForegroundRecorder>,
}

impl ExternalRequestContextLayer {
    pub(crate) fn new(console_redirect_enabled: bool) -> Self {
        Self {
            console_redirect_enabled,
            #[cfg(test)]
            feedback_recorder: None,
        }
    }
}

impl<S> Layer<S> for ExternalRequestContextLayer {
    type Service = ExternalRequestContextService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ExternalRequestContextService {
            inner,
            console_redirect_enabled: self.console_redirect_enabled,
            #[cfg(test)]
            feedback_recorder: self.feedback_recorder,
        }
    }
}

#[derive(Clone)]
pub struct ExternalRequestContextService<S> {
    inner: S,
    console_redirect_enabled: bool,
    #[cfg(test)]
    feedback_recorder: Option<&'static rustfs_concurrency::foreground::ForegroundRecorder>,
}

impl<S, B, ResBody> Service<HttpRequest<B>> for ExternalRequestContextService<S>
where
    S: Service<HttpRequest<B>, Response = Response<ResBody>>,
{
    type Response = Response<ForegroundResponseBody<ResBody>>;
    type Error = S::Error;
    type Future = ExternalRequestContextFuture<S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: HttpRequest<B>) -> Self::Future {
        let is_s3 = uses_server_owned_s3_request_id(&req, self.console_redirect_enabled);
        let has_request_id = req.headers().contains_key(REQUEST_ID_HEADER);
        let request_context = if is_s3 {
            let request_context = RequestContext::from_external_headers(req.headers());
            if !has_request_id && let Ok(request_id) = HeaderValue::from_str(&request_context.request_id) {
                req.headers_mut().insert(REQUEST_ID_HEADER, request_id);
            }
            request_context
        } else {
            if !has_request_id {
                let request_id = uuid::Uuid::new_v4().to_string();
                if let Ok(request_id) = HeaderValue::from_str(&request_id) {
                    req.headers_mut().insert(REQUEST_ID_HEADER, request_id);
                }
            }
            RequestContext::from_propagated_headers(req.headers())
        };
        let request_id = if is_s3 {
            HeaderValue::from_str(&request_context.request_id).ok()
        } else {
            req.headers().get(REQUEST_ID_HEADER).cloned()
        };
        let propagated_request_id: Option<Arc<str>> =
            (!request_context.request_id.is_empty()).then(|| Arc::from(request_context.request_id.as_str()));
        #[cfg(feature = "diagnostic-local-batch")]
        let diagnostic_request = is_s3
            .then(|| batch_diagnostic::request_context(&request_context.request_id))
            .flatten();
        #[cfg(not(feature = "diagnostic-local-batch"))]
        let diagnostic_request = ();
        req.extensions_mut().insert(request_context);

        // This outer boundary includes readiness, rate-limit and auth
        // rejections. Metric attribution never depends on an enabled span.
        let mut feedback = is_s3
            .then(|| {
                #[cfg(test)]
                if let Some(recorder) = self.feedback_recorder {
                    return Some(recorder.start());
                }
                crate::foreground_observation::start_request()
            })
            .flatten();
        let head_request = req.method() == Method::HEAD;
        let mut metrics = is_s3.then(|| s3_http_request_guard(req.method().as_str()));
        #[cfg(feature = "diagnostic-local-batch")]
        let inner = in_propagated_request_id(propagated_request_id.as_ref(), || {
            batch_diagnostic::in_request_context(diagnostic_request.as_ref(), || match metrics.as_mut() {
                Some(metrics) => metrics.in_scope(|| self.inner.call(req)),
                None => self.inner.call(req),
            })
        });
        #[cfg(not(feature = "diagnostic-local-batch"))]
        let inner = in_propagated_request_id(propagated_request_id.as_ref(), || match metrics.as_mut() {
            Some(metrics) => metrics.in_scope(|| self.inner.call(req)),
            None => self.inner.call(req),
        });
        if let Some(feedback) = feedback.as_mut() {
            feedback.set_class(foreground_class(metrics.as_ref().and_then(S3HttpRequestGuard::operation)));
        }
        ExternalRequestContextFuture {
            inner,
            propagated_request_id,
            diagnostic_request,
            request_id,
            is_s3,
            metrics,
            feedback,
            head_request,
        }
    }
}

/// Start accounting for an external S3 request. While a typed telemetry trace
/// is being recorded, the finished request is also published to the trace bus
/// as a pre-classified event. The separate metrics-gated entry-to-dispatch
/// timer measures wall time through authentication, parsing and scheduling.
/// Neither timer reads a clock when its own gate is disabled.
pub fn s3_http_request_guard(method: &str) -> S3HttpRequestGuard {
    let guard = S3HttpRequestGuard::new(method);
    if telemetry_trace_subscriber_count() == 0 {
        return guard;
    }
    guard.with_completion_observer(emit_s3_request_telemetry)
}

fn emit_s3_request_telemetry(operation: rustfs_s3_ops::S3Operation, duration: Duration, succeeded: bool) {
    let Some(operation) = telemetry_operation(operation) else {
        return;
    };
    let status = if succeeded {
        TelemetryTraceStatus::Ok
    } else {
        TelemetryTraceStatus::Error
    };
    telemetry_trace_emit(|| TelemetryTraceEvent::new(operation, duration, status));
}

fn telemetry_operation(operation: rustfs_s3_ops::S3Operation) -> Option<TelemetryTraceOperation> {
    use rustfs_s3_ops::S3Operation;
    match operation {
        S3Operation::GetObject => Some(TelemetryTraceOperation::GetObject),
        S3Operation::PutObject | S3Operation::PostObject => Some(TelemetryTraceOperation::PutObject),
        S3Operation::HeadObject => Some(TelemetryTraceOperation::HeadObject),
        S3Operation::ListObjects | S3Operation::ListObjectsV2 => Some(TelemetryTraceOperation::ListObjects),
        _ => None,
    }
}

pin_project! {
    pub struct ExternalRequestContextFuture<F> {
        #[pin]
        inner: F,
        propagated_request_id: Option<Arc<str>>,
        diagnostic_request: BatchDiagnosticRequest,
        request_id: Option<HeaderValue>,
        is_s3: bool,
        metrics: Option<S3HttpRequestGuard>,
        feedback: Option<ForegroundObservation<'static>>,
        head_request: bool,
    }
}

impl<F, ResBody, E> Future for ExternalRequestContextFuture<F>
where
    F: Future<Output = Result<Response<ResBody>, E>>,
{
    type Output = Result<Response<ForegroundResponseBody<ResBody>>, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        #[cfg(feature = "diagnostic-local-batch")]
        let result = in_propagated_request_id(this.propagated_request_id.as_ref(), || {
            batch_diagnostic::in_request_context(this.diagnostic_request.as_ref(), || match this.metrics.as_mut() {
                Some(metrics) => metrics.in_scope(|| this.inner.poll(cx)),
                None => this.inner.poll(cx),
            })
        });
        #[cfg(not(feature = "diagnostic-local-batch"))]
        let result = in_propagated_request_id(this.propagated_request_id.as_ref(), || match this.metrics.as_mut() {
            Some(metrics) => metrics.in_scope(|| this.inner.poll(cx)),
            None => this.inner.poll(cx),
        });
        if let Some(feedback) = this.feedback.as_mut() {
            feedback.set_class(foreground_class(this.metrics.as_ref().and_then(S3HttpRequestGuard::operation)));
        }
        let mut response = match result {
            Poll::Ready(Ok(response)) => response,
            Poll::Ready(Err(error)) => {
                if let Some(metrics) = this.metrics.as_mut() {
                    metrics.service_error();
                }
                if let Some(mut feedback) = this.feedback.take() {
                    feedback.finish(CompletionOutcome::Failed);
                }
                return Poll::Ready(Err(error));
            }
            Poll::Pending => return Poll::Pending,
        };

        if let Some(metrics) = this.metrics.as_mut() {
            if response.status() == StatusCode::SERVICE_UNAVAILABLE {
                let readiness_pending = response.headers().get(&S3_503_SUBCAUSE_HEADER)
                    == Some(&HeaderValue::from_static(super::readiness::READINESS_503_SUBCAUSE));
                let code = match response
                    .extensions()
                    .get::<rustfs_gateway::S3Error>()
                    .and_then(|error| error.code())
                    .map(|code| code.as_str())
                {
                    Some("ServiceUnavailable") => "ServiceUnavailable",
                    Some("SlowDown") => "SlowDown",
                    Some("SlowDownRead") => "SlowDownRead",
                    Some("Busy") => "Busy",
                    _ if readiness_pending => "ServiceUnavailable",
                    _ => "Other503",
                };
                let subcause = if readiness_pending {
                    super::readiness::READINESS_503_SUBCAUSE
                } else {
                    metrics.subcause_503().unwrap_or("unclassified")
                };
                response
                    .headers_mut()
                    .insert(S3_503_SUBCAUSE_HEADER, HeaderValue::from_static(subcause));
                metrics.record_503_response(code, subcause);
            }
            metrics.response(response.status().as_u16());
        }
        if let Some(request_id) = this.request_id.take() {
            if *this.is_s3 {
                response.headers_mut().insert(REQUEST_ID_HEADER, request_id.clone());
                response.headers_mut().insert(AMZ_REQUEST_ID, request_id);
            } else if !response.headers().contains_key(REQUEST_ID_HEADER) {
                response.headers_mut().insert(REQUEST_ID_HEADER, request_id);
            }
        }

        super::gateway_stack::indeterminate_audit::finish(&mut response);

        let status = response.status();
        let suppressed = *this.head_request
            || status.is_informational()
            || status == StatusCode::NO_CONTENT
            || status == StatusCode::NOT_MODIFIED;
        Poll::Ready(Ok(response.map(|body| {
            ForegroundResponseBody::new(
                body,
                this.feedback.take(),
                !status.is_client_error() && !status.is_server_error(),
                suppressed,
            )
        })))
    }
}

fn foreground_class(operation: Option<rustfs_s3_ops::S3Operation>) -> ForegroundClass {
    use rustfs_s3_ops::S3Operation;
    match operation {
        Some(S3Operation::GetObject | S3Operation::SelectObjectContent) => ForegroundClass::Read,
        Some(
            S3Operation::PutObject
            | S3Operation::PostObject
            | S3Operation::CopyObject
            | S3Operation::UploadPart
            | S3Operation::UploadPartCopy
            | S3Operation::CompleteMultipartUpload
            | S3Operation::AbortMultipartUpload
            | S3Operation::DeleteObject
            | S3Operation::DeleteObjects,
        ) => ForegroundClass::Write,
        Some(_) => ForegroundClass::Metadata,
        None => ForegroundClass::Other,
    }
}

pin_project! {
    /// Inline ownership of a foreground observation through the response body.
    /// EOF means the server produced the body, not that the client acknowledged
    /// its bytes. Other drops are censored and never successful latency samples.
    pub struct ForegroundResponseBody<B> {
        #[pin]
        inner: B,
        // Body::is_end_stream only has a shared reference. Empty responses can
        // finish there without being polled; Cell adds no mutex or allocation.
        observation: Cell<Option<ForegroundObservation<'static>>>,
        succeeded: bool,
    }
}

fn finish_foreground_observation(observation: &Cell<Option<ForegroundObservation<'_>>>, outcome: CompletionOutcome) {
    if let Some(mut observation) = observation.take() {
        observation.finish(outcome);
    }
}

/// A synthesized response (such as the trusted-proxy layer's rejection) carries
/// no foreground observation and is never counted as a completed request.
impl<B: Default> Default for ForegroundResponseBody<B> {
    fn default() -> Self {
        Self::new(B::default(), None, false, false)
    }
}

impl<B> ForegroundResponseBody<B> {
    fn new(inner: B, observation: Option<ForegroundObservation<'static>>, succeeded: bool, suppressed: bool) -> Self {
        let body = Self {
            inner,
            observation: Cell::new(observation),
            succeeded,
        };
        if suppressed {
            body.complete();
        }
        body
    }

    fn complete(&self) {
        finish_foreground_observation(
            &self.observation,
            if self.succeeded {
                CompletionOutcome::Success
            } else {
                CompletionOutcome::Failed
            },
        );
    }
}

impl<B: Body> Body for ForegroundResponseBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let mut this = self.project();
        let result = this.inner.as_mut().poll_frame(cx);
        if this.observation.get_mut().is_none() {
            return result;
        }
        let outcome = match &result {
            Poll::Ready(Some(Err(_))) => Some(CompletionOutcome::Failed),
            Poll::Ready(None) => Some(if *this.succeeded {
                CompletionOutcome::Success
            } else {
                CompletionOutcome::Failed
            }),
            Poll::Ready(Some(Ok(_))) if this.inner.as_ref().get_ref().is_end_stream() => Some(if *this.succeeded {
                CompletionOutcome::Success
            } else {
                CompletionOutcome::Failed
            }),
            _ => None,
        };
        if let Some(outcome) = outcome {
            finish_foreground_observation(this.observation, outcome);
        }
        result
    }

    fn is_end_stream(&self) -> bool {
        let finished = self.inner.is_end_stream();
        if finished {
            self.complete();
        }
        finished
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

#[derive(Clone, Default)]
pub struct RequestLoggingLayer;

impl<S> Layer<S> for RequestLoggingLayer {
    type Service = RequestLoggingService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        RequestLoggingService { inner }
    }
}

#[derive(Clone)]
pub struct RequestLoggingService<S> {
    inner: S,
}

#[derive(Debug)]
struct RequestLogContext {
    request_started_at: Option<RequestContext>,
    fallback_request_id: Option<String>,
    client_ip: Option<IpAddr>,
    peer_addr: Option<SocketAddr>,
    method: Method,
    uri: Uri,
    fallback_start: Instant,
    has_s3_accounting: bool,
    watchdog_cancelled: AtomicBool,
}

impl RequestLogContext {
    fn from_request<B>(req: &HttpRequest<B>) -> Self {
        let request_context = req.extensions().get::<RequestContext>().cloned();
        let fallback_request_id = request_context
            .is_none()
            .then(|| extract_request_id_from_headers(req.headers()));
        Self {
            request_started_at: request_context,
            fallback_request_id,
            client_ip: super::rate_limit::client_ip(req),
            peer_addr: req
                .extensions()
                .get::<RemoteAddr>()
                .map(|addr| addr.0)
                .or_else(|| req.extensions().get::<SocketAddr>().copied()),
            method: req.method().clone(),
            uri: req.uri().clone(),
            fallback_start: Instant::now(),
            has_s3_accounting: S3HttpRequestGuard::is_active(),
            watchdog_cancelled: AtomicBool::new(false),
        }
    }

    fn request_id(&self) -> &str {
        self.request_started_at
            .as_ref()
            .map(|ctx| ctx.request_id.as_str())
            .or(self.fallback_request_id.as_deref())
            .unwrap_or("unknown")
    }

    fn trace_id(&self) -> &str {
        self.request_started_at
            .as_ref()
            .and_then(|ctx| ctx.trace_id.as_deref())
            .unwrap_or("unknown")
    }

    fn span_id(&self) -> &str {
        self.request_started_at
            .as_ref()
            .and_then(|ctx| ctx.span_id.as_deref())
            .unwrap_or("unknown")
    }

    fn duration_ms(&self) -> u64 {
        self.request_started_at
            .as_ref()
            .map(RequestContext::duration_ms)
            .unwrap_or_else(|| self.fallback_start.elapsed().as_millis().try_into().unwrap_or(u64::MAX))
    }

    fn result_label(status: StatusCode) -> &'static str {
        if status.is_server_error() {
            "server_error"
        } else if status.is_client_error() {
            "client_error"
        } else if status.is_redirection() {
            "redirect"
        } else {
            "success"
        }
    }

    fn peer_addr(&self) -> String {
        self.client_ip
            .map(|addr| addr.to_string())
            .or_else(|| self.peer_addr.map(|addr| addr.to_string()))
            .unwrap_or_else(|| "unknown".to_string())
    }

    fn redacted_uri(&self) -> String {
        redact_sensitive_uri_query(&self.uri)
    }

    fn log_slow_inflight(&self) {
        if !tracing::enabled!(target: HTTP_SERVER_LOG_TARGET, Level::WARN) {
            return;
        }
        warn!(
            target: HTTP_SERVER_LOG_TARGET,
            event = HTTP_REQUEST_INFLIGHT_SLOW_EVENT,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_HTTP,
            request_id = %self.request_id(),
            trace_id = %self.trace_id(),
            span_id = %self.span_id(),
            peer_addr = %self.peer_addr(),
            method = %self.method.as_str(),
            uri = %self.redacted_uri(),
            duration_ms = self.duration_ms(),
            active_requests = active_http_requests(),
            threshold_ms = HTTP_REQUEST_INFLIGHT_WARN_THRESHOLD.as_millis() as u64,
            state = "response_pending",
            "HTTP request remains in flight"
        );
    }

    fn log_response<ResBody>(&self, response: &Response<ResBody>) {
        let status = response.status();
        let status_code = status.as_u16();
        if self.has_s3_accounting {
            rustfs_obs::observations::record_response(self.method.as_str(), status_code, self.duration_ms());
        }

        if status.is_server_error() {
            if !tracing::enabled!(target: HTTP_SERVER_LOG_TARGET, Level::ERROR) {
                return;
            }
            let suppressed_errors = if self.has_s3_accounting {
                let Some(suppressed) = HTTP_SERVER_ERROR_LOGS[usize::from(status_code - 500)].claim() else {
                    return;
                };
                suppressed
            } else {
                0
            };
            let error_code = response
                .extensions()
                .get::<rustfs_gateway::S3Error>()
                .and_then(|error| error.code())
                .map(|code| code.as_str())
                .unwrap_or("none");
            let error_cause = response
                .headers()
                .get("x-rustfs-error-cause")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("none");
            let subcause_503 = if status == StatusCode::SERVICE_UNAVAILABLE {
                if let Some(header_subcause) = response
                    .headers()
                    .get(&S3_503_SUBCAUSE_HEADER)
                    .and_then(|value| value.to_str().ok())
                {
                    header_subcause
                } else {
                    rustfs_io_metrics::s3_http_metrics::current_s3_http_503_subcause().unwrap_or("unclassified")
                }
            } else {
                "none"
            };
            error!(
                target: HTTP_SERVER_LOG_TARGET,
                event = HTTP_REQUEST_COMPLETED_EVENT,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_HTTP,
                request_id = %self.request_id(),
                trace_id = %self.trace_id(),
                span_id = %self.span_id(),
                peer_addr = %self.peer_addr(),
                method = %self.method.as_str(),
                uri = self.uri.path(),
                status_code,
                error_code,
                error_cause,
                subcause_503,
                suppressed_errors,
                duration_ms = self.duration_ms(),
                result = Self::result_label(status),
                "HTTP request completed"
            );
        } else {
            if !tracing::enabled!(target: HTTP_SERVER_LOG_TARGET, Level::INFO) {
                return;
            }
            info!(
                target: HTTP_SERVER_LOG_TARGET,
                event = HTTP_REQUEST_COMPLETED_EVENT,
                component = LOG_COMPONENT_SERVER,
                subsystem = LOG_SUBSYSTEM_HTTP,
                request_id = %self.request_id(),
                trace_id = %self.trace_id(),
                span_id = %self.span_id(),
                peer_addr = %self.peer_addr(),
                method = %self.method.as_str(),
                uri = %self.redacted_uri(),
                status_code,
                duration_ms = self.duration_ms(),
                result = Self::result_label(status),
                "HTTP request completed"
            );
        }
    }

    fn log_failure<E>(&self, error: &E)
    where
        E: std::fmt::Display,
    {
        error!(
            target: HTTP_SERVER_LOG_TARGET,
            event = HTTP_REQUEST_FAILED_EVENT,
            component = LOG_COMPONENT_SERVER,
            subsystem = LOG_SUBSYSTEM_HTTP,
            request_id = %self.request_id(),
            trace_id = %self.trace_id(),
            span_id = %self.span_id(),
            peer_addr = %self.peer_addr(),
            method = %self.method.as_str(),
            uri = %self.redacted_uri(),
            duration_ms = self.duration_ms(),
            result = "service_error",
            error = %error,
            "HTTP request failed before a response was produced"
        );
    }
}

const INFLIGHT_WATCHDOG_SHARDS: usize = 8;
type WatchdogKey = (tokio::time::Instant, u64);

struct WatchdogEntry {
    context: Arc<RequestLogContext>,
    dispatch: tracing::Dispatch,
    span: tracing::Span,
}

struct WatchdogShard {
    entries: parking_lot::Mutex<BTreeMap<WatchdogKey, WatchdogEntry>>,
    notify: tokio::sync::Notify,
    task_started: AtomicBool,
}

impl Default for WatchdogShard {
    fn default() -> Self {
        Self {
            entries: parking_lot::Mutex::new(BTreeMap::new()),
            notify: tokio::sync::Notify::new(),
            task_started: AtomicBool::new(false),
        }
    }
}

struct RuntimeWatchdog {
    shards: [Arc<WatchdogShard>; INFLIGHT_WATCHDOG_SHARDS],
    active_tasks: AtomicUsize,
}

impl RuntimeWatchdog {
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| Arc::new(WatchdogShard::default())),
            active_tasks: AtomicUsize::new(0),
        }
    }
}

static RUNTIME_WATCHDOGS: std::sync::LazyLock<
    parking_lot::RwLock<std::collections::HashMap<tokio::runtime::Id, Arc<RuntimeWatchdog>>>,
> = std::sync::LazyLock::new(|| parking_lot::RwLock::new(std::collections::HashMap::new()));

static NEXT_WATCHDOG_SHARD: AtomicUsize = AtomicUsize::new(0);
static NEXT_WATCHDOG_ID: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static THREAD_WATCHDOG_SHARD: usize = NEXT_WATCHDOG_SHARD.fetch_add(1, Ordering::Relaxed) % INFLIGHT_WATCHDOG_SHARDS;
}

struct RuntimeShardCleanup {
    runtime_id: tokio::runtime::Id,
    owner: Arc<RuntimeWatchdog>,
    shard: Arc<WatchdogShard>,
}

impl Drop for RuntimeShardCleanup {
    fn drop(&mut self) {
        let mut map = RUNTIME_WATCHDOGS.write();
        self.shard.task_started.store(false, Ordering::Release);
        if self.owner.active_tasks.fetch_sub(1, Ordering::AcqRel) == 1
            && self.owner.active_tasks.load(Ordering::Acquire) == 0
            && map.get(&self.runtime_id).is_some_and(|cur| Arc::ptr_eq(cur, &self.owner))
        {
            map.remove(&self.runtime_id);
        }
    }
}

fn watchdog_shard_for(handle: &tokio::runtime::Handle) -> (Arc<RuntimeWatchdog>, Arc<WatchdogShard>) {
    let id = handle.id();
    let runtime = {
        let read = RUNTIME_WATCHDOGS.read();
        read.get(&id).cloned()
    }
    .unwrap_or_else(|| {
        let mut write = RUNTIME_WATCHDOGS.write();
        Arc::clone(write.entry(id).or_insert_with(|| Arc::new(RuntimeWatchdog::new())))
    });
    let shard_idx = THREAD_WATCHDOG_SHARD.with(|idx| *idx);
    let shard = Arc::clone(&runtime.shards[shard_idx]);
    (runtime, shard)
}

struct InflightWatchdogGuard {
    shard: Arc<WatchdogShard>,
    context: Arc<RequestLogContext>,
    key: WatchdogKey,
}

impl InflightWatchdogGuard {
    fn register(context: &Arc<RequestLogContext>) -> Option<Self> {
        let handle = tokio::runtime::Handle::try_current().ok()?;
        let runtime_id = handle.id();
        let (runtime, shard) = watchdog_shard_for(&handle);
        let entry = WatchdogEntry {
            context: Arc::clone(context),
            dispatch: tracing::dispatcher::get_default(Clone::clone),
            span: tracing::Span::current(),
        };
        let (key, wake) = {
            let mut entries = shard.entries.lock();
            let id = NEXT_WATCHDOG_ID.fetch_add(1, Ordering::Relaxed);
            let deadline = tokio::time::Instant::now() + HTTP_REQUEST_INFLIGHT_WARN_THRESHOLD;
            let wake = entries.first_key_value().is_none_or(|(&(head, _), _)| deadline < head);
            let key = (deadline, id);
            entries.insert(key, entry);
            (key, wake)
        };
        if !shard.task_started.swap(true, Ordering::AcqRel) {
            runtime.active_tasks.fetch_add(1, Ordering::AcqRel);
            let cleanup = RuntimeShardCleanup {
                runtime_id,
                owner: runtime,
                shard: Arc::clone(&shard),
            };
            let task_shard = Arc::clone(&shard);
            handle.spawn(async move {
                let _cleanup = cleanup;
                run_inflight_watchdog(task_shard).await;
            });
        } else if wake {
            shard.notify.notify_one();
        }
        Some(Self {
            shard,
            context: Arc::clone(context),
            key,
        })
    }
}

impl Drop for InflightWatchdogGuard {
    fn drop(&mut self) {
        self.context.watchdog_cancelled.store(true, Ordering::Release);
        let entry = self.shard.entries.lock().remove(&self.key);
        drop(entry);
    }
}

fn pop_due_watchdog_entries(
    shard: &WatchdogShard,
    now: tokio::time::Instant,
) -> (Vec<WatchdogEntry>, Option<tokio::time::Instant>) {
    let mut due = Vec::new();
    let mut entries = shard.entries.lock();
    while let Some((&(deadline, _), _)) = entries.first_key_value() {
        if deadline <= now {
            if let Some((_, entry)) = entries.pop_first() {
                due.push(entry);
            }
        } else {
            break;
        }
    }
    let next_deadline = entries.first_key_value().map(|(&(deadline, _), _)| deadline);
    (due, next_deadline)
}

fn emit_due_watchdog_entries(due: Vec<WatchdogEntry>) {
    for entry in due {
        if entry.context.watchdog_cancelled.load(Ordering::Acquire) {
            continue;
        }
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            tracing::dispatcher::with_default(&entry.dispatch, || {
                let _enter = entry.span.enter();
                entry.context.log_slow_inflight();
            });
        }));
    }
}

async fn run_inflight_watchdog(shard: Arc<WatchdogShard>) {
    loop {
        let (due, next_deadline) = pop_due_watchdog_entries(&shard, tokio::time::Instant::now());
        emit_due_watchdog_entries(due);
        match next_deadline {
            Some(deadline) => {
                tokio::select! {
                    biased;
                    _ = shard.notify.notified() => {},
                    _ = tokio::time::sleep_until(deadline) => {},
                }
            }
            None => shard.notify.notified().await,
        }
    }
}

impl<S, B, ResBody> Service<HttpRequest<B>> for RequestLoggingService<S>
where
    S: Service<HttpRequest<B>, Response = Response<ResBody>>,
    S::Future: Send + 'static,
    S::Error: std::fmt::Display + Send + 'static,
    ResBody: Send + 'static,
{
    type Response = Response<ResBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: HttpRequest<B>) -> Self::Future {
        let context = Arc::new(RequestLogContext::from_request(&req));
        let host = req.headers().get(http::header::HOST).cloned();
        let user_agent = req.headers().get(http::header::USER_AGENT).cloned();
        // An unpolled or unwinding response future drops `watchdog_guard` automatically.
        let watchdog_guard = tracing::enabled!(target: HTTP_SERVER_LOG_TARGET, Level::WARN)
            .then(|| InflightWatchdogGuard::register(&context))
            .flatten();
        let inner_fut = self.inner.call(req);

        Box::pin(async move {
            let (mut result, pending) = super::gateway_stack::indeterminate_audit::collect(inner_fut).await;
            drop(watchdog_guard);
            if let (Ok(response), Some(pending)) = (&mut result, pending) {
                pending.attach(
                    response,
                    context.request_started_at.as_ref(),
                    context.uri.path(),
                    context.client_ip.or_else(|| context.peer_addr.map(|addr| addr.ip())),
                    host.as_ref(),
                    user_agent.as_ref(),
                );
            }
            match &result {
                Ok(response) => context.log_response(response),
                Err(error) => context.log_failure(error),
            }
            result
        })
    }
}

/// Redirect layer that redirects browser requests to the console
#[derive(Clone)]
pub struct RedirectLayer;

impl<S> Layer<S> for RedirectLayer {
    type Service = RedirectService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        RedirectService { inner }
    }
}

/// Service implementation for redirect functionality
#[derive(Clone)]
pub struct RedirectService<S> {
    inner: S,
}

fn is_console_redirect_request<B>(req: &HttpRequest<B>) -> bool {
    let path = req.uri().path().trim_end_matches('/');
    req.method() == http::Method::GET
        && !req.headers().contains_key(http::header::AUTHORIZATION)
        && req
            .headers()
            .get(http::header::USER_AGENT)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|user_agent| user_agent.contains("Mozilla"))
        && (path.is_empty() || path == "/rustfs" || path == "/index.html")
}

impl<S, ReqBody, RestBody, GrpcBody> Service<HttpRequest<ReqBody>> for RedirectService<S>
where
    S: Service<HttpRequest<ReqBody>, Response = Response<HybridBody<RestBody, GrpcBody>>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Into<Box<dyn std::error::Error + Send + Sync>> + Send + 'static,
    ReqBody: Send + 'static,
    RestBody: Default + Send + 'static,
    GrpcBody: Send + 'static,
{
    type Response = Response<HybridBody<RestBody, GrpcBody>>;
    type Error = Box<dyn std::error::Error + Send + Sync>;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, req: HttpRequest<ReqBody>) -> Self::Future {
        let path = req.uri().path().trim_end_matches('/');
        if is_console_redirect_request(&req) {
            debug!("Redirecting browser request from {} to console", path);

            // Create redirect response
            let redirect_response = Response::builder()
                .status(StatusCode::FOUND)
                .header(http::header::LOCATION, format!("{}/", console_prefix()))
                .body(HybridBody::Rest {
                    rest_body: RestBody::default(),
                })
                .expect("failed to build redirect response");

            return Box::pin(async move { Ok(redirect_response) });
        }

        // Otherwise, forward to the next service
        let mut inner = self.inner.clone();
        Box::pin(async move { inner.call(req).await.map_err(Into::into) })
    }
}

/// The S3 API accepts a bucket named `health`, including objects named `live` and `ready`.
/// Keep plain GET/HEAD probes public, but send signed requests and S3 listings through the S3 stack.
pub(super) fn is_health_bucket_request(method: &Method, uri: &Uri, headers: &HeaderMap) -> bool {
    if !matches!(uri.path(), HEALTH_PREFIX | HEALTH_READY_PATH | HEALTH_COMPAT_LIVE_PATH) {
        return false;
    }

    (method != Method::GET && method != Method::HEAD)
        || crate::auth::has_s3_signature_markers(headers, uri.query())
        || uri.query().is_some_and(|query| {
            form_urlencoded::parse(query.as_bytes()).any(|(name, _)| {
                matches!(
                    name.as_ref(),
                    "list-type"
                        | "prefix"
                        | "delimiter"
                        | "marker"
                        | "max-keys"
                        | "encoding-type"
                        | "location"
                        | "versions"
                        | "uploads"
                        | "versionId"
                )
            })
        })
}

/// The routes the admin router answers that are not S3 operations: the admin and table-catalog
/// APIs, the console, STS, the public health probes and profiling. The one predicate every place
/// that tells them from S3 requests reads.
pub(crate) fn is_control_plane_route(method: &Method, uri: &Uri, headers: &HeaderMap) -> bool {
    let path = uri.path();
    is_admin_path(path)
        || is_console_path(path)
        || (matches!(path, HEALTH_PREFIX | HEALTH_READY_PATH) && !is_health_bucket_request(method, uri, headers))
        || (method == Method::GET && matches!(path, PROFILE_CPU_PATH | PROFILE_MEMORY_PATH))
        || is_sts_query_request(method, uri, headers)
}

pub(crate) fn is_sts_query_request(method: &Method, uri: &Uri, headers: &HeaderMap) -> bool {
    method == Method::POST
        && uri.path() == "/"
        && headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/x-www-form-urlencoded"))
}

#[derive(Clone)]
enum HealthListener {
    Data(Arc<GlobalReadiness>),
    Management(CancellationToken),
}

#[derive(Clone)]
pub struct PublicHealthEndpointLayer {
    server_ctx: Arc<crate::runtime_sources::ServerContextSlot>,
    listener: HealthListener,
}

impl PublicHealthEndpointLayer {
    pub fn new(server_ctx: Arc<crate::runtime_sources::ServerContextSlot>, readiness: Arc<GlobalReadiness>) -> Self {
        Self {
            server_ctx,
            listener: HealthListener::Data(readiness),
        }
    }

    pub(super) fn management(server_ctx: Arc<crate::runtime_sources::ServerContextSlot>, shutdown: CancellationToken) -> Self {
        Self {
            server_ctx,
            listener: HealthListener::Management(shutdown),
        }
    }
}

impl<S> Layer<S> for PublicHealthEndpointLayer {
    type Service = PublicHealthEndpointService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        PublicHealthEndpointService {
            inner,
            health: self.clone(),
        }
    }
}

#[derive(Clone)]
pub struct PublicHealthEndpointService<S> {
    inner: S,
    health: PublicHealthEndpointLayer,
}

fn health_endpoint_enabled() -> bool {
    rustfs_utils::get_env_bool(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, rustfs_config::DEFAULT_HEALTH_ENDPOINT_ENABLE)
}

fn health_compat_busy_check_enabled() -> bool {
    rustfs_utils::get_env_bool(
        rustfs_config::ENV_HEALTH_COMPAT_BUSY_CHECK_ENABLE,
        rustfs_config::DEFAULT_HEALTH_COMPAT_BUSY_CHECK_ENABLE,
    )
}

fn health_compat_busy_max_active_requests() -> u64 {
    rustfs_utils::get_env_usize(
        rustfs_config::ENV_HEALTH_COMPAT_BUSY_MAX_ACTIVE_REQUESTS,
        rustfs_config::DEFAULT_HEALTH_COMPAT_BUSY_MAX_ACTIVE_REQUESTS,
    ) as u64
}

fn health_compat_kms_ready_check_enabled() -> bool {
    rustfs_utils::get_env_bool(
        rustfs_config::ENV_HEALTH_COMPAT_KMS_READY_CHECK_ENABLE,
        rustfs_config::DEFAULT_HEALTH_COMPAT_KMS_READY_CHECK_ENABLE,
    )
}

fn resolve_public_health_probe(method: &Method, path: &str) -> Option<HealthProbe> {
    if method != Method::GET && method != Method::HEAD {
        return None;
    }

    let probe = match path {
        HEALTH_PREFIX | HEALTH_COMPAT_LIVE_PATH | MINIO_HEALTH_LIVE_PATH => HealthProbe::Liveness,
        HEALTH_READY_PATH | MINIO_HEALTH_READY_PATH => HealthProbe::Readiness,
        MINIO_HEALTH_CLUSTER_PATH => HealthProbe::ClusterWrite,
        MINIO_HEALTH_CLUSTER_READ_PATH => HealthProbe::ClusterRead,
        _ => return None,
    };
    health_endpoint_enabled().then_some(probe)
}

fn alias_busy_threshold_exceeded(active_requests: u64) -> bool {
    if !health_compat_busy_check_enabled() {
        return false;
    }

    let max_active_requests = health_compat_busy_max_active_requests();
    max_active_requests > 0 && active_requests >= max_active_requests
}

fn is_public_health_endpoint_request(method: &Method, uri: &Uri, headers: &HeaderMap) -> bool {
    resolve_public_health_probe(method, uri.path()).is_some() && !is_health_bucket_request(method, uri, headers)
}

async fn health_kms_ready() -> bool {
    let Some(service_manager) = runtime_sources::current_kms_runtime_service_manager() else {
        return true;
    };

    let service_running = matches!(service_manager.get_status().await, rustfs_kms::KmsServiceStatus::Running);
    let probe_status = service_manager.probe_status();
    kms_ready_from_probe(service_running, probe_status.as_deref(), kms_probe_staleness_limit())
}

async fn build_public_health_http_response<RestBody, GrpcBody>(
    method: Method,
    path: String,
    object_traffic_health: Option<Arc<ObjectTrafficHealth>>,
    readiness: &GlobalReadiness,
) -> Response<HybridBody<RestBody, GrpcBody>>
where
    RestBody: From<Bytes>,
{
    let probe = resolve_public_health_probe(&method, path.as_str())
        .expect("public health endpoint request should always resolve health probe");

    if probe == HealthProbe::Readiness && alias_busy_threshold_exceeded(active_http_requests()) {
        let retry_after = HeaderValue::from_static("5");
        let body_bytes = Bytes::from_static(b"{\"status\":\"busy\",\"ready\":false}");
        let mut builder = Response::builder()
            .status(StatusCode::TOO_MANY_REQUESTS)
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::RETRY_AFTER, retry_after);
        if let Ok(val) = HeaderValue::from_str(&body_bytes.len().to_string()) {
            builder = builder.header(http::header::CONTENT_LENGTH, val);
        }
        return builder
            .body(HybridBody::Rest {
                rest_body: RestBody::from(body_bytes),
            })
            .expect("failed to build health busy response");
    }

    let mut readiness_report = collect_probe_readiness(probe, object_traffic_health.as_deref()).await;
    if probe == HealthProbe::Readiness
        && !readiness.is_ready()
        && let Some(report) = readiness_report.as_mut()
    {
        report
            .degraded_reasons
            .push(ReadinessDegradedReason::StartupFinalizationPending);
    }
    let kms_ready = if probe == HealthProbe::Readiness && health_compat_kms_ready_check_enabled() {
        Some(health_kms_ready().await)
    } else {
        None
    };

    let response_parts =
        build_health_response_parts(method, probe, readiness_report.as_ref(), "rustfs-endpoint", None, kms_ready);
    if let Some(probe_label) = match probe {
        HealthProbe::ClusterWrite => Some("write"),
        HealthProbe::ClusterRead => Some("read"),
        HealthProbe::Readiness | HealthProbe::Liveness => None,
    } {
        metrics::gauge!("rustfs_cluster_health_ready", "probe" => probe_label).set(if response_parts.status_code.is_success() {
            1.0
        } else {
            0.0
        });
    }
    health_http_response(response_parts)
}

fn health_http_response<RestBody: From<Bytes>, GrpcBody>(
    response_parts: HealthResponseParts,
) -> Response<HybridBody<RestBody, GrpcBody>> {
    let body = response_parts
        .payload
        .map(|payload| Bytes::from(serde_json::to_vec(&payload).unwrap_or_else(|_| b"{}".to_vec())))
        .unwrap_or_default();

    Response::builder()
        .status(response_parts.status_code)
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(HybridBody::Rest {
            rest_body: RestBody::from(body),
        })
        .expect("failed to build health response")
}

enum ManagementProbe {
    Live,
    Ready,
    Legacy(HealthProbe),
    DataOnly,
}

fn management_probe(path: &str) -> Option<ManagementProbe> {
    match path {
        HEALTH_PREFIX => Some(ManagementProbe::Live),
        HEALTH_READY_PATH => Some(ManagementProbe::Ready),
        HEALTH_COMPAT_LIVE_PATH
        | MINIO_HEALTH_LIVE_PATH
        | MINIO_HEALTH_READY_PATH
        | MINIO_HEALTH_CLUSTER_PATH
        | MINIO_HEALTH_CLUSTER_READ_PATH => Some(ManagementProbe::DataOnly),
        _ => match path.strip_prefix(console_prefix())? {
            HEALTH_PREFIX | HEALTH_COMPAT_LIVE_PATH => Some(ManagementProbe::Legacy(HealthProbe::Liveness)),
            HEALTH_READY_PATH => Some(ManagementProbe::Legacy(HealthProbe::Readiness)),
            _ => None,
        },
    }
}

async fn management_health_response(
    method: Method,
    probe: ManagementProbe,
    server_ctx: &crate::runtime_sources::ServerContextSlot,
    shutdown: &CancellationToken,
) -> HealthResponseParts {
    if !health_endpoint_enabled() || matches!(probe, ManagementProbe::DataOnly) {
        return HealthResponseParts {
            status_code: StatusCode::NOT_FOUND,
            payload: None,
        };
    }
    if method != Method::GET && method != Method::HEAD {
        return HealthResponseParts {
            status_code: StatusCode::METHOD_NOT_ALLOWED,
            payload: None,
        };
    }
    // The original Console probes describe the data service even when the UI is off.
    if let ManagementProbe::Legacy(probe) = probe {
        let traffic = server_ctx
            .installed_app_context()
            .map(|context| context.object_traffic_health());
        let report = collect_probe_readiness(probe, traffic.as_deref()).await;
        let uptime = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        return build_health_response_parts(method, probe, report.as_ref(), "rustfs-console", Some(uptime), None);
    }

    // Only this listener's published authentication context can admit a signed request.
    let ready = !shutdown.is_cancelled()
        && (matches!(probe, ManagementProbe::Live)
            || server_ctx.installed_app_context().is_some_and(|context| {
                context.iam().is_ready()
                    && context
                        .action_credentials_ref()
                        .get_shared()
                        .is_some_and(|credentials| credentials.is_valid())
            }));
    let payload = (method == Method::GET).then(|| {
        if matches!(probe, ManagementProbe::Live) {
            serde_json::json!({"status": if ready { "ok" } else { "unavailable" }})
        } else {
            serde_json::json!({"ready": ready})
        }
    });
    HealthResponseParts {
        status_code: if ready {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        payload,
    }
}

type PublicHealthBoxFuture<R, E> = Pin<Box<dyn Future<Output = Result<R, E>> + Send>>;

impl<S, ReqBody, RestBody, GrpcBody> Service<HttpRequest<ReqBody>> for PublicHealthEndpointService<S>
where
    S: Service<HttpRequest<ReqBody>, Response = Response<HybridBody<RestBody, GrpcBody>>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    ReqBody: Send + 'static,
    RestBody: From<Bytes> + Send + 'static,
    GrpcBody: Send + 'static,
{
    type Response = Response<HybridBody<RestBody, GrpcBody>>;
    type Error = S::Error;
    type Future = futures::future::Either<S::Future, PublicHealthBoxFuture<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: HttpRequest<ReqBody>) -> Self::Future {
        let method = req.method();
        let path = req.uri().path();

        match &self.health.listener {
            HealthListener::Management(shutdown) => {
                if let Some(mut probe) = management_probe(path) {
                    if is_health_bucket_request(method, req.uri(), req.headers())
                        && (method == Method::GET || method == Method::HEAD)
                    {
                        probe = ManagementProbe::DataOnly;
                    }
                    let method = method.clone();
                    let server_ctx = Arc::clone(&self.health.server_ctx);
                    let shutdown = shutdown.clone();
                    return Either::Right(Box::pin(async move {
                        let parts = management_health_response(method, probe, &server_ctx, &shutdown).await;
                        let mut response = health_http_response(parts);
                        response
                            .headers_mut()
                            .insert(http::header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
                        if response.status() == StatusCode::METHOD_NOT_ALLOWED {
                            response
                                .headers_mut()
                                .insert(http::header::ALLOW, HeaderValue::from_static("GET, HEAD"));
                        }
                        Ok(response)
                    }));
                }
            }
            HealthListener::Data(readiness) if is_public_health_endpoint_request(method, req.uri(), req.headers()) => {
                let method = method.clone();
                let path = path.to_owned();
                let object_traffic_health = self
                    .health
                    .server_ctx
                    .installed_app_context()
                    .map(|context| context.object_traffic_health());
                let readiness = Arc::clone(readiness);
                return Either::Right(Box::pin(async move {
                    Ok(build_public_health_http_response(method, path, object_traffic_health, readiness.as_ref()).await)
                }));
            }
            HealthListener::Data(_) => {}
        }

        futures::future::Either::Left(self.inner.call(req))
    }
}

/// Applies bucket/global CORS grants and origin cache variation to external responses.
/// Cache variation also protects grants supplied by inner website and console handlers.
#[derive(Clone)]
pub struct ConditionalCorsLayer {
    cors_origins: Option<String>,
    management: bool,
    /// Port-stripped `RUSTFS_SERVER_DOMAINS` hosts, used to resolve the bucket
    /// of virtual-hosted-style requests. Empty when virtual hosting is off.
    vh_domain_hosts: Arc<[String]>,
}

impl ConditionalCorsLayer {
    pub fn new() -> Self {
        Self::for_listener(false)
    }

    pub(crate) fn for_listener(management: bool) -> Self {
        let variable = if management {
            rustfs_config::ENV_CONSOLE_CORS_ALLOWED_ORIGINS
        } else {
            rustfs_config::ENV_CORS_ALLOWED_ORIGINS
        };
        Self {
            cors_origins: get_env_opt_str(variable).filter(|s| !s.is_empty()),
            management,
            vh_domain_hosts: Arc::default(),
        }
    }

    /// Resolve bucket-level CORS for virtual-hosted-style requests on these domains.
    pub fn with_vh_domain_hosts(mut self, vh_domain_hosts: Arc<[String]>) -> Self {
        self.vh_domain_hosts = vh_domain_hosts;
        self
    }

    /// Exact paths that should be excluded from being treated as S3 paths.
    const EXCLUDED_EXACT_PATHS: &'static [&'static str] = &[
        "/health",
        "/health/live",
        "/health/ready",
        "/minio/health/live",
        "/minio/health/ready",
        "/minio/health/cluster",
        "/minio/health/cluster/read",
        "/profile/cpu",
        "/profile/memory",
    ];

    pub(super) fn is_s3_path(path: &str) -> bool {
        // Exclude Admin, Console, RPC, and configured special paths
        !has_path_prefix(path, ADMIN_PREFIX)
            && !has_path_prefix(path, MINIO_ADMIN_PREFIX)
            && !is_table_catalog_path(path)
            && !has_path_prefix(path, RPC_PREFIX)
            && !is_console_path(path)
            && !Self::EXCLUDED_EXACT_PATHS.contains(&path)
    }
}

#[derive(Debug)]
enum GlobalCorsPolicy {
    Disabled,
    Any,
    Origins(Box<[HeaderValue]>),
    Management(Box<[HeaderValue]>),
}

impl GlobalCorsPolicy {
    fn parse(config: Option<&str>) -> Self {
        let Some(config) = config.map(str::trim).filter(|config| !config.is_empty()) else {
            return Self::Disabled;
        };
        if config == "*" {
            return Self::Any;
        }
        // Only a standalone wildcard enables the wildcard policy. Keep empty
        // list entries and exact, case-sensitive matching for compatibility.
        let origins = config
            .split(',')
            .map(str::trim)
            .filter_map(|origin| HeaderValue::from_str(origin).ok())
            .collect();
        Self::Origins(origins)
    }

    fn management(config: Option<&str>) -> Self {
        // A data-plane wildcard or the static site's "*" must not publish
        // signed management APIs to arbitrary browser origins.
        let origins = config
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|origin| {
                url::Url::parse(origin)
                    .is_ok_and(|url| matches!(url.scheme(), "http" | "https") && url.origin().ascii_serialization() == *origin)
            })
            .filter_map(|origin| HeaderValue::from_str(origin).ok())
            .collect();
        Self::Management(origins)
    }

    fn apply(&self, origin: Option<&HeaderValue>, response_headers: &mut HeaderMap) {
        let Some(origin) = origin.filter(|origin| origin.to_str().is_ok()) else {
            return;
        };
        let (allow_origin, allow_credentials) = match self {
            Self::Any => (HeaderValue::from_static("*"), false),
            Self::Origins(origins) if origins.contains(origin) => (origin.clone(), true),
            Self::Management(origins) if origins.contains(origin) => (origin.clone(), false),
            Self::Disabled | Self::Origins(_) | Self::Management(_) => return,
        };
        let (methods, headers) = if matches!(self, Self::Management(_)) {
            (
                "GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS",
                "Authorization, Content-Type, If-Match, X-Amz-Date, X-Amz-Content-Sha256, X-Amz-Security-Token, X-Request-Id",
            )
        } else {
            ("GET, POST, PUT, DELETE, OPTIONS, HEAD", "*")
        };
        response_headers.insert(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN, allow_origin);
        response_headers.insert(cors::response::ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static(methods));
        response_headers.insert(cors::response::ACCESS_CONTROL_ALLOW_HEADERS, HeaderValue::from_static(headers));
        response_headers.insert(
            cors::response::ACCESS_CONTROL_EXPOSE_HEADERS,
            HeaderValue::from_static(
                "x-request-id, x-amz-request-id, x-amz-id-2, content-type, content-length, etag, last-modified, accept-ranges, content-range, location, x-amz-bucket-arn, x-amz-bucket-location-name, x-amz-bucket-location-type, x-amz-bucket-region, x-amz-access-point-alias, x-amz-object-size, x-amz-mp-parts-count, x-amz-storage-class, x-amz-version-id, x-amz-copy-source-version-id, x-amz-checksum-crc32, x-amz-checksum-crc32c, x-amz-checksum-crc64nvme, x-amz-checksum-sha1, x-amz-checksum-sha256, x-amz-checksum-type, x-amz-checksum-algorithm, x-amz-server-side-encryption, x-amz-server-side-encryption-aws-kms-key-id, x-amz-server-side-encryption-bucket-key-enabled",
            ),
        );
        // Credentials are only safe for origins matched from an explicit allow-list.
        if allow_credentials {
            response_headers.insert(cors::response::ACCESS_CONTROL_ALLOW_CREDENTIALS, HeaderValue::from_static("true"));
        }
    }
}

impl Default for ConditionalCorsLayer {
    fn default() -> Self {
        Self::new()
    }
}

impl<S> Layer<S> for ConditionalCorsLayer {
    type Service = ConditionalCorsService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ConditionalCorsService {
            inner,
            global_policy: Arc::new(if self.management {
                GlobalCorsPolicy::management(self.cors_origins.as_deref())
            } else {
                GlobalCorsPolicy::parse(self.cors_origins.as_deref())
            }),
            vh_domain_hosts: self.vh_domain_hosts.clone(),
        }
    }
}

/// Service implementation for conditional CORS
#[derive(Clone)]
pub struct ConditionalCorsService<S> {
    inner: S,
    global_policy: Arc<GlobalCorsPolicy>,
    vh_domain_hosts: Arc<[String]>,
}

async fn resolve_s3_options_cors_headers(bucket: &str, cors_request: &cors::CorsRequest) -> Option<HeaderMap> {
    apply_cors_headers(bucket, &http::Method::OPTIONS, cors_request).await
}

fn preflight_error<B: From<Bytes>>(
    request_id: Option<rustfs_gateway::RequestId>,
    context: rustfs_gateway::ErrorContext,
) -> Response<B> {
    use rustfs_gateway::{HostId, RequestId, RequestTrace, ResponseKind, S3Error, document, resolve};

    let trace = RequestTrace::new(
        request_id.unwrap_or_else(|| RequestId::uuid_from_bits(uuid::Uuid::new_v4().as_u128())),
        HostId::from_bits(uuid::Uuid::new_v4().as_u128()),
    );
    let error = S3Error::from(resolve(context, ResponseKind::Other));
    let mut response = Response::new(B::from(Bytes::from(document(&error, &trace))));
    *response.status_mut() = error.status();
    response
        .headers_mut()
        .insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/xml"));
    trace.apply(response.headers_mut());
    response
}

fn clear_cors_response_headers(headers: &mut HeaderMap) {
    headers.remove(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN);
    headers.remove(cors::response::ACCESS_CONTROL_ALLOW_METHODS);
    headers.remove(cors::response::ACCESS_CONTROL_ALLOW_HEADERS);
    headers.remove(cors::response::ACCESS_CONTROL_EXPOSE_HEADERS);
    headers.remove(cors::response::ACCESS_CONTROL_ALLOW_CREDENTIALS);
    headers.remove(cors::response::ACCESS_CONTROL_MAX_AGE);
}

/// Preserve all existing cache selectors, including multiple field lines and `*`.
fn append_vary_headers(headers: &mut HeaderMap, fields: &'static str) {
    if !headers.contains_key(cors::standard::VARY) {
        headers.insert(cors::standard::VARY, HeaderValue::from_static(fields));
        return;
    }
    for field in fields.split(',').map(str::trim) {
        let covered = headers.get_all(cors::standard::VARY).iter().any(|value| {
            value.as_bytes().split(|byte| *byte == b',').any(|token| {
                let token = token.trim_ascii();
                token == b"*" || token.eq_ignore_ascii_case(field.as_bytes())
            })
        });
        if !covered {
            headers.append(cors::standard::VARY, HeaderValue::from_static(field));
        }
    }
}

fn apply_bucket_cors_result(response_headers: &mut HeaderMap, bucket_cors_headers: &HeaderMap) {
    // Bucket-level CORS is authoritative for S3 object/bucket paths.
    // Clear any previously-populated CORS response headers (e.g. generic/system defaults),
    // then apply the evaluated bucket result (which may be intentionally empty).
    clear_cors_response_headers(response_headers);
    for (key, value) in bucket_cors_headers.iter() {
        if key == cors::standard::VARY {
            response_headers.append(key, value.clone());
        } else {
            response_headers.insert(key, value.clone());
        }
    }
}

pin_project! {
    /// Adds cache selectors after policy evaluation without boxing the direct inner future.
    pub struct CorsResponseFuture<F> {
        #[pin]
        inner: F,
        vary_fields: &'static str,
    }
}

impl<F, ResBody, E> Future for CorsResponseFuture<F>
where
    F: Future<Output = Result<Response<ResBody>, E>>,
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Output = Result<Response<ResBody>, Box<dyn std::error::Error + Send + Sync>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.inner.poll(cx) {
            Poll::Ready(Ok(mut response)) => {
                // Grants can come from inner handlers even on non-S3 paths.
                // Cache variation is independent of routing and policy matching.
                append_vary_headers(response.headers_mut(), this.vary_fields);
                Poll::Ready(Ok(response))
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(error.into())),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<S, ReqBody, ResBody> Service<HttpRequest<ReqBody>> for ConditionalCorsService<S>
where
    S: Service<HttpRequest<ReqBody>, Response = Response<ResBody>> + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Into<Box<dyn std::error::Error + Send + Sync>> + Send + 'static,
    ReqBody: Send + 'static,
    ResBody: Default + From<Bytes> + Send + 'static,
{
    type Response = Response<ResBody>;
    type Error = Box<dyn std::error::Error + Send + Sync>;
    type Future = CorsResponseFuture<Either<S::Future, BoxFuture<'static, Result<Self::Response, S::Error>>>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, req: HttpRequest<ReqBody>) -> Self::Future {
        let is_options = req.method() == Method::OPTIONS;
        let has_origin = req.headers().contains_key(cors::standard::ORIGIN);
        if !is_options && !has_origin {
            return CorsResponseFuture {
                inner: Either::Left(self.inner.call(req)),
                vary_fields: "Origin",
            };
        }

        let global_policy = self.global_policy.clone();
        let uri = req.uri().clone();
        let method = req.method().clone();
        let cors_request = cors::CorsRequest::from_headers(req.headers());
        let is_s3 = !matches!(global_policy.as_ref(), GlobalCorsPolicy::Management(_))
            && (ConditionalCorsLayer::is_s3_path(uri.path()) || is_health_bucket_request(&method, &uri, req.headers()));
        // A virtual-hosted-style request carries its bucket in the host, so its
        // path is the object key (or `/` for a bucket-level request).
        let vh_bucket = virtual_host_bucket(&req, &self.vh_domain_hosts).map(str::to_owned);
        let is_root = uri.path() == "/" && vh_bucket.is_none();

        let future: BoxFuture<'static, Result<Self::Response, S::Error>> = if is_options {
            // Classify all field lines before a first-value snapshot or the global
            // fallback can turn a malformed S3 preflight into a grant.
            let malformed = is_s3
                && (!matches!(
                    rustfs_gateway::classify(&method, &rustfs_gateway_http::HeaderView::new(req.headers())),
                    rustfs_gateway::PreflightClass::Preflight(_)
                ) || cors_request
                    .requested_headers
                    .as_ref()
                    .is_some_and(|value| value.to_str().is_err()));
            let request_id = req
                .extensions()
                .get::<RequestContext>()
                .and_then(rustfs_gateway_adapter::host_request_id)
                .map(|id| *id.request_id());
            Box::pin(async move {
                let has_acrm = cors_request.requested_method.is_some();
                if is_s3 && (!has_acrm || !has_origin) {
                    let context = rustfs_gateway::ErrorContext::ordinary(rustfs_gateway::HandlerError::new(
                        rustfs_gateway_types::ErrorCode::BAD_REQUEST,
                        "S3 OPTIONS requires Origin and Access-Control-Request-Method headers",
                    ))
                    .expect("BadRequest accepts a static message without additional context");
                    return Ok(preflight_error(request_id, context));
                }

                if malformed {
                    return Ok(preflight_error(request_id, rustfs_gateway::ErrorContext::cors_forbidden()));
                }
                if is_s3 && !is_root {
                    let bucket = vh_bucket
                        .as_deref()
                        .unwrap_or_else(|| uri.path().trim_start_matches('/').split('/').next().unwrap_or(""));
                    if let Some(cors_headers) = resolve_s3_options_cors_headers(bucket, &cors_request).await {
                        if !cors_headers.contains_key(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN) {
                            return Ok(preflight_error(request_id, rustfs_gateway::ErrorContext::cors_forbidden()));
                        }
                        let mut response = Response::builder()
                            .status(StatusCode::OK)
                            .body(ResBody::default())
                            .expect("valid response body");
                        apply_bucket_cors_result(response.headers_mut(), &cors_headers);
                        return Ok(response);
                    }
                }

                // No bucket policy applies: retain the existing global/default policy.
                let mut response = Response::builder()
                    .status(StatusCode::OK)
                    .body(ResBody::default())
                    .expect("valid response body");
                global_policy.apply(cors_request.origin.as_ref(), response.headers_mut());
                Ok(response)
            })
        } else {
            // Forward through the instance whose readiness was polled. A clone
            // may not hold the resources reserved by poll_ready.
            let future = self.inner.call(req);
            Box::pin(async move {
                let mut response = future.await?;
                if !response.headers().contains_key(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN) {
                    if is_s3 {
                        let bucket = vh_bucket
                            .as_deref()
                            .unwrap_or_else(|| uri.path().trim_start_matches('/').split('/').next().unwrap_or(""));
                        if is_root {
                            global_policy.apply(cors_request.origin.as_ref(), response.headers_mut());
                        } else if !bucket.is_empty() {
                            match apply_cors_headers(bucket, &method, &cors_request).await {
                                Some(bucket_cors_headers) => {
                                    // Bucket-level CORS is authoritative even when no rule matched.
                                    apply_bucket_cors_result(response.headers_mut(), &bucket_cors_headers);
                                }
                                None => {
                                    // No bucket-level CORS config: fall back to global/default policy.
                                    global_policy.apply(cors_request.origin.as_ref(), response.headers_mut());
                                }
                            }
                        } else {
                            global_policy.apply(cors_request.origin.as_ref(), response.headers_mut());
                        }
                    } else {
                        global_policy.apply(cors_request.origin.as_ref(), response.headers_mut());
                    }
                }
                Ok(response)
            })
        };

        CorsResponseFuture {
            inner: Either::Right(future),
            // Actual requests retain method overrides and credential-sensitive
            // wildcard grants. Nominate their inputs even when absent so cached
            // responses cannot hide later changes to those inputs.
            vary_fields: if is_options {
                "Origin, Access-Control-Request-Method, Access-Control-Request-Headers, Authorization, Cookie, X-Amz-Security-Token, X-Amz-Content-Sha256"
            } else {
                "Origin, Access-Control-Request-Method, Authorization, Cookie, X-Amz-Security-Token, X-Amz-Content-Sha256"
            },
        }
    }
}

#[cfg(test)]
pub(in crate::server) mod tests {
    #[cfg(feature = "diagnostic-local-batch")]
    #[test]
    fn diagnostic_external_request_uses_server_id_not_client_header() {
        const CHILD: &str = "RUSTFS_TEST_BATCH_REQUEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().expect("current test executable"))
                .args([
                    "--exact",
                    "server::layer::tests::diagnostic_external_request_uses_server_id_not_client_header",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .env("RUSTFS_DIAGNOSTIC_LOCAL_BATCH_SAMPLE_EVERY", "1")
                .status()
                .expect("run isolated request correlation test");
            assert!(status.success(), "isolated request correlation test failed");
            return;
        }
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(std::io::sink)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let inner = tower::service_fn(|request: HttpRequest<Full<Bytes>>| {
                let context = request
                    .extensions()
                    .get::<RequestContext>()
                    .expect("canonical request context");
                let expected = context.request_id.clone();
                assert_ne!(expected, "client-controlled-id");
                assert_eq!(batch_diagnostic::current_request_id().as_deref(), Some(expected.as_str()));
                async move {
                    assert_eq!(batch_diagnostic::current_request_id().as_deref(), Some(expected.as_str()));
                    Ok::<_, std::convert::Infallible>(Response::new(Full::new(Bytes::new())))
                }
            });
            let mut service = ExternalRequestContextLayer::new(false).layer(inner);
            let request = HttpRequest::builder()
                .method(Method::GET)
                .uri("/diagnostic-bucket/object")
                .header(REQUEST_ID_HEADER, "client-controlled-id")
                .body(Full::new(Bytes::new()))
                .expect("test request");
            let response = futures::executor::block_on(service.call(request)).expect("correlated response");
            assert_eq!(response.status(), StatusCode::OK);
            assert!(batch_diagnostic::current_request_id().is_none());
        });
    }

    #[cfg(feature = "diagnostic-local-batch")]
    #[test]
    fn diagnostic_request_scope_is_present_on_every_poll_and_restored() {
        let mut polls = 0;
        let inner = std::future::poll_fn(|cx| {
            assert_eq!(batch_diagnostic::current_request_id().as_deref(), Some("server-owned-test"));
            polls += 1;
            if polls == 1 {
                cx.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(Ok::<_, std::convert::Infallible>(Response::new(http_body_util::Full::new(Bytes::new()))))
            }
        });
        let future = ExternalRequestContextFuture {
            inner,
            diagnostic_request: Some(Arc::from("server-owned-test")),
            request_id: None,
            is_s3: false,
            metrics: None,
            feedback: None,
            head_request: false,
        };
        let response = futures::executor::block_on(future).expect("diagnostic request future");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(polls, 2);
        assert!(batch_diagnostic::current_request_id().is_none());
    }
    #[tokio::test]
    async fn foreground_feedback_unobserved_body_is_a_direct_passthrough() {
        struct EndProbe(Full<Bytes>);
        impl Body for EndProbe {
            type Data = Bytes;
            type Error = Infallible;

            fn poll_frame(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Result<http_body::Frame<Bytes>, Infallible>>> {
                Pin::new(&mut self.0).poll_frame(cx)
            }

            fn is_end_stream(&self) -> bool {
                panic!("unobserved frame polling must not add EOF queries")
            }

            fn size_hint(&self) -> http_body::SizeHint {
                self.0.size_hint()
            }
        }

        let mut body =
            ForegroundResponseBody::new(EndProbe(Full::new(Bytes::from_static(b"unobserved body"))), None, false, false);
        assert_eq!(body.size_hint().exact(), Some(15));
        assert_eq!(
            body.frame().await.expect("frame").expect("data").into_data().expect("bytes"),
            Bytes::from_static(b"unobserved body")
        );
        assert!(body.frame().await.is_none());
    }

    #[tokio::test]
    async fn foreground_feedback_empty_head_and_bodyless_responses_finish_once() {
        use rustfs_concurrency::foreground::ForegroundRecorder;
        let recorder = Box::leak(Box::new(ForegroundRecorder::new()));
        let mut reader = recorder.take_reader().expect("isolated reader");
        let mut service = ExternalRequestContextLayer {
            feedback_recorder: Some(recorder),
            ..Default::default()
        }
        .layer(tower::service_fn(|req: Request<()>| async move {
            rustfs_io_metrics::record_s3_op(rustfs_s3_ops::S3Operation::HeadObject);
            let status = match req.uri().path() {
                "/bucket/no-content" => StatusCode::NO_CONTENT,
                "/bucket/not-modified" => StatusCode::NOT_MODIFIED,
                _ => StatusCode::OK,
            };
            Ok::<_, Infallible>(
                Response::builder()
                    .status(status)
                    .body(Empty::<Bytes>::new())
                    .expect("empty response"),
            )
        }));
        for (method, path) in [
            (Method::GET, "/bucket/empty"),
            (Method::HEAD, "/bucket/head"),
            (Method::GET, "/bucket/no-content"),
            (Method::GET, "/bucket/not-modified"),
        ] {
            let response = service
                .call(Request::builder().method(method).uri(path).body(()).expect("request"))
                .await
                .expect("response");
            assert!(response.body().is_end_stream());
            assert!(response.body().is_end_stream(), "repeated inspection is idempotent");
            drop(response);
        }
        let window = reader.sample().expect("completed empty bodies");
        let metadata = window.classes[2].expect("metadata count");
        assert_eq!(window.started, Some(4));
        assert_eq!(
            (window.in_flight, metadata.finished, metadata.failed, metadata.cancelled),
            (Some(0), 4, 0, 0)
        );
    }

    #[tokio::test]
    async fn foreground_feedback_preserves_service_and_body_errors() {
        use rustfs_concurrency::foreground::ForegroundRecorder;
        let recorder = Box::leak(Box::new(ForegroundRecorder::new()));
        let mut reader = recorder.take_reader().expect("isolated reader");
        let layer = ExternalRequestContextLayer {
            feedback_recorder: Some(recorder),
            ..Default::default()
        };
        let mut service = layer.layer(tower::service_fn(|_: Request<()>| async {
            rustfs_io_metrics::record_s3_op(rustfs_s3_ops::S3Operation::PutObject);
            Err::<Response<Empty<Bytes>>, _>(io::Error::new(io::ErrorKind::PermissionDenied, "service sentinel"))
        }));
        let error = match service
            .call(Request::builder().uri("/bucket/object").body(()).expect("request"))
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("service error must be preserved"),
        };
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(error.to_string(), "service sentinel");

        let mut streaming = layer.layer(tower::service_fn(|_: Request<()>| async {
            rustfs_io_metrics::record_s3_op(rustfs_s3_ops::S3Operation::GetObject);
            let frames = futures::stream::iter([
                Ok(http_body::Frame::data(Bytes::from_static(b"partial"))),
                Err(io::Error::new(io::ErrorKind::UnexpectedEof, "body sentinel")),
            ]);
            Ok::<_, Infallible>(Response::new(http_body_util::StreamBody::new(frames)))
        }));
        let mut response = streaming
            .call(Request::builder().uri("/bucket/object").body(()).expect("request"))
            .await
            .expect("headers");
        assert_eq!(
            response
                .body_mut()
                .frame()
                .await
                .expect("partial frame")
                .expect("data frame")
                .into_data()
                .expect("bytes"),
            Bytes::from_static(b"partial")
        );
        let error = response
            .body_mut()
            .frame()
            .await
            .expect("error frame")
            .expect_err("must preserve body error");
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(error.to_string(), "body sentinel");
        drop(response);
        let window = reader.sample().expect("failed requests");
        assert_eq!((window.started, window.in_flight), (Some(2), Some(0)));
        for class in [0, 1] {
            let counts = window.classes[class].expect("known class");
            assert_eq!((counts.finished, counts.failed, counts.cancelled), (1, 1, 0));
        }
    }

    #[tokio::test]
    async fn foreground_feedback_http_failure_and_trailers_are_preserved() {
        use rustfs_concurrency::foreground::ForegroundRecorder;
        let recorder = Box::leak(Box::new(ForegroundRecorder::new()));
        let mut reader = recorder.take_reader().expect("isolated reader");
        let mut service = ExternalRequestContextLayer {
            feedback_recorder: Some(recorder),
            ..Default::default()
        }
        .layer(tower::service_fn(|_: Request<()>| async {
            let mut trailers = HeaderMap::new();
            trailers.insert("x-body-sentinel", HeaderValue::from_static("unchanged"));
            let frames = futures::stream::iter([
                Ok::<_, Infallible>(http_body::Frame::data(Bytes::from_static(b"failure"))),
                Ok(http_body::Frame::trailers(trailers)),
            ]);
            Ok::<_, Infallible>(
                Response::builder()
                    .status(503)
                    .body(http_body_util::StreamBody::new(frames))
                    .expect("response"),
            )
        }));
        let mut response = service
            .call(Request::builder().uri("/bucket/object").body(()).expect("request"))
            .await
            .expect("headers");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response
                .body_mut()
                .frame()
                .await
                .expect("data")
                .expect("frame")
                .into_data()
                .expect("bytes"),
            Bytes::from_static(b"failure")
        );
        assert_eq!(reader.sample().expect("before trailers").in_flight, Some(1));
        let trailers = response
            .body_mut()
            .frame()
            .await
            .expect("trailers")
            .expect("frame")
            .into_trailers()
            .expect("trailers");
        assert_eq!(trailers["x-body-sentinel"], "unchanged");
        assert!(response.body_mut().frame().await.is_none());
        drop(response);
        let window = reader.sample().expect("complete failure body");
        let other = window.classes[3].expect("pre-dispatch failure");
        assert_eq!((window.in_flight, other.finished, other.failed, other.cancelled), (Some(0), 1, 1, 0));
    }

    #[test]
    fn foreground_feedback_classifies_synchronous_dispatch_before_first_poll() {
        use rustfs_concurrency::foreground::ForegroundRecorder;
        let recorder = Box::leak(Box::new(ForegroundRecorder::new()));
        let mut reader = recorder.take_reader().expect("isolated reader");
        let mut service = ExternalRequestContextLayer {
            feedback_recorder: Some(recorder),
            ..Default::default()
        }
        .layer(tower::service_fn(|_: Request<()>| {
            rustfs_io_metrics::record_s3_op(rustfs_s3_ops::S3Operation::PutObject);
            std::future::pending::<Result<Response<Empty<Bytes>>, Infallible>>()
        }));
        let request = service.call(Request::builder().uri("/bucket/object").body(()).expect("request"));
        drop(request);
        let window = reader.sample().expect("cancelled unpolled request");
        let write = window.classes[1].expect("dispatched write");
        assert_eq!((window.started, window.in_flight, write.cancelled), (Some(1), Some(0), 1));
    }

    #[tokio::test]
    async fn foreground_feedback_excludes_control_plane_and_internal_requests() {
        use rustfs_concurrency::foreground::ForegroundRecorder;
        let recorder = Box::leak(Box::new(ForegroundRecorder::new()));
        let mut reader = recorder.take_reader().expect("isolated reader");
        let mut service = ExternalRequestContextLayer {
            feedback_recorder: Some(recorder),
            ..Default::default()
        }
        .layer(tower::service_fn(|_: Request<()>| async {
            Ok::<_, Infallible>(Response::new(Empty::<Bytes>::new()))
        }));
        for path in ["/health/ready", "/rustfs/admin/v3/info", "/minio/health/live"] {
            let response = service
                .call(Request::builder().uri(path).body(()).expect("request"))
                .await
                .expect("response");
            assert!(response.body().is_end_stream());
        }
        let window = reader.sample().expect("no S3 events");
        assert_eq!((window.started, window.in_flight), (Some(0), Some(0)));
        assert!(window.classes.iter().all(|class| class.expect("known class").finished == 0));
    }

    #[tokio::test]
    async fn foreground_feedback_keeps_body_ownership_after_response_headers() {
        use rustfs_concurrency::foreground::ForegroundRecorder;
        let recorder = Box::leak(Box::new(ForegroundRecorder::new()));
        let mut reader = recorder.take_reader().expect("isolated reader");
        let layer = ExternalRequestContextLayer {
            feedback_recorder: Some(recorder),
            ..Default::default()
        };
        let inner = tower::service_fn(|_: Request<()>| async {
            rustfs_io_metrics::record_s3_op(rustfs_s3_ops::S3Operation::GetObject);
            Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(b"body is still owned"))))
        });
        let mut response = layer
            .layer(inner)
            .call(Request::builder().uri("/bucket/object").body(()).expect("request"))
            .await
            .expect("response headers");
        let headers = reader.sample().expect("header boundary");
        assert_eq!(headers.started, Some(1));
        assert_eq!(headers.in_flight, Some(1), "headers do not finish the body");
        assert_eq!(headers.classes[0].expect("read count").finished, 0);
        let frame = response.body_mut().frame().await.expect("data frame").expect("body success");
        assert_eq!(frame.into_data().expect("data"), Bytes::from_static(b"body is still owned"));
        drop(response);
        let body = reader.sample().expect("body boundary");
        let read = body.classes[0].expect("read count");
        assert_eq!((body.in_flight, read.finished, read.failed, read.cancelled), (Some(0), 1, 0, 0));
    }

    #[tokio::test]
    async fn foreground_feedback_records_dropped_body_as_censored() {
        use rustfs_concurrency::foreground::ForegroundRecorder;
        let recorder = Box::leak(Box::new(ForegroundRecorder::new()));
        let mut reader = recorder.take_reader().expect("isolated reader");
        let mut service = ExternalRequestContextLayer {
            feedback_recorder: Some(recorder),
            ..Default::default()
        }
        .layer(tower::service_fn(|_: Request<()>| async {
            rustfs_io_metrics::record_s3_op(rustfs_s3_ops::S3Operation::GetObject);
            Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(b"undrained"))))
        }));
        let response = service
            .call(Request::builder().uri("/bucket/object").body(()).expect("request"))
            .await
            .expect("response");
        drop(response);
        let window = reader.sample().expect("cancelled body");
        assert_eq!(window.started, Some(1));
        let read = window.classes[0].expect("read count");
        assert_eq!((window.in_flight, read.finished, read.cancelled, read.p99), (Some(0), 1, 1, None));
    }

    #[tokio::test]
    async fn foreground_feedback_counts_cancellation_before_headers() {
        use rustfs_concurrency::foreground::ForegroundRecorder;
        let recorder = Box::leak(Box::new(ForegroundRecorder::new()));
        let mut reader = recorder.take_reader().expect("isolated reader");
        let mut service = ExternalRequestContextLayer {
            feedback_recorder: Some(recorder),
            ..Default::default()
        }
        .layer(tower::service_fn(|_: Request<()>| async {
            rustfs_io_metrics::record_s3_op(rustfs_s3_ops::S3Operation::PutObject);
            std::future::pending::<Result<Response<Full<Bytes>>, Infallible>>().await
        }));
        let mut pending = Box::pin(
            service.call(
                Request::builder()
                    .method("PUT")
                    .uri("/bucket/object")
                    .body(())
                    .expect("request"),
            ),
        );
        assert!(matches!(futures::poll!(pending.as_mut()), Poll::Pending));
        drop(pending);
        let window = reader.sample().expect("cancelled service future");
        assert_eq!(window.started, Some(1));
        let write = window.classes[1].expect("write count");
        assert_eq!((window.in_flight, write.finished, write.cancelled), (Some(0), 1, 1));
    }

    #[tokio::test]
    async fn console_prefix_process_case_browser_redirect() {
        if std::env::var_os("RUSTFS_TEST_CONSOLE_PREFIX_PROCESS").is_none() {
            return;
        }
        crate::server::init_console_prefix().expect("initialize console prefix");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("redirect listener");
        let addr = listener.local_addr().expect("redirect listener address");
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("redirect client");
            let inner = tower::service_fn(|_request: Request<Incoming>| async {
                Ok::<_, Infallible>(Response::new(HybridBody::<Empty<Bytes>, Empty<Bytes>>::Rest { rest_body: Empty::new() }))
            });
            let service = RedirectLayer.layer(inner);
            hyper::server::conn::http1::Builder::new()
                .serve_connection(
                    hyper_util::rt::TokioIo::new(stream),
                    hyper_util::service::TowerToHyperService::new(service),
                )
                .await
                .expect("redirect connection");
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .http1_only()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(5))
            .build()
            .expect("redirect client");
        let response = client
            .get(format!("http://{addr}/"))
            .header(http::header::USER_AGENT, "Mozilla/5.0")
            .header(http::header::CONNECTION, "close")
            .send()
            .await
            .expect("browser response");
        assert_eq!(response.status(), StatusCode::FOUND);
        assert_eq!(response.headers()[http::header::LOCATION], format!("{}/", console_prefix()));
        response.bytes().await.expect("redirect body");
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("bounded redirect server shutdown")
            .expect("redirect task");
    }

    #[test]
    fn console_prefix_process_case_classification() {
        if std::env::var_os("RUSTFS_TEST_CONSOLE_PREFIX_PROCESS").is_none() {
            return;
        }
        crate::server::init_console_prefix().expect("initialize console prefix");
        let prefix = crate::server::console_prefix();
        let console_uri = format!("{prefix}/index.html").parse().expect("console URI");
        assert!(is_empty_body_console_path(&Method::GET, &console_uri));
    }

    use super::*;
    use crate::server::CONSOLE_PREFIX;
    use crate::server::legacy_compat::{IcebergRestErrorCompatLayer, MAX_XML_COMPAT_BODY_BYTES, is_empty_body_console_path};
    use futures::future::{Ready, ready};
    use http::Request;
    use http_body_util::Empty;
    use opentelemetry::global;
    use opentelemetry_sdk::propagation::TraceContextPropagator;
    use serial_test::serial;
    use std::convert::Infallible;
    use std::io::{self, Write};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use temp_env::{async_with_vars, with_var};
    use tracing_subscriber::{Registry, fmt::MakeWriter, layer::SubscriberExt};

    #[test]
    #[serial]
    fn listener_metrics_distinguish_health_admin_and_data_routes() {
        let data = ListenerBoundaryLayer::new(ListenerRole::Data, Some(false), false);
        let compat = ListenerBoundaryLayer::new(ListenerRole::Data, Some(true), false);
        let admin = ListenerBoundaryLayer::new(ListenerRole::Management, Some(false), false);
        let ui = ListenerBoundaryLayer::new(ListenerRole::Management, Some(false), true);
        for (layer, path, expected) in [
            (data, "/health", "live"),
            (admin, "/health/ready", "ready"),
            (data, "/bucket/object?value=private", "data"),
            (data, "/rustfs/admin/v3/info", "wrong_listener"),
            (compat, "/rustfs/admin/v3/info", "admin_legacy"),
            (compat, "/rustfs/admin/v5/apiCapabilities", "wrong_listener"),
            (admin, "/rustfs/admin/media/v5/report", "admin_v5"),
            (admin, "/minio/admin/v3/info", "admin_legacy"),
            (admin, "/bucket/object", "wrong_listener"),
            (ui, "/rustfs/console/index.html", "console"),
        ] {
            let request = Request::builder().uri(path).body(()).unwrap();
            let v5 = crate::admin::route_table::is_management_path(request.uri().path());
            assert_eq!(layer.metric_route(&request, layer.permits(&request), v5).label(), expected, "{path}");
        }
        let signed = Request::builder()
            .uri("/health/ready")
            .header("authorization", "AWS4-HMAC-SHA256 example")
            .body(())
            .unwrap();
        assert_eq!(data.metric_route(&signed, true, false).label(), "data");
        assert_eq!(admin.metric_route(&signed, true, false).label(), "wrong_listener");
    }

    #[test]
    fn listener_boundary_keeps_admin_and_s3_roles_independent_of_hosts() {
        let data = ListenerBoundaryLayer::new(ListenerRole::Data, Some(false), false);
        let compat = ListenerBoundaryLayer::new(ListenerRole::Data, Some(true), false);
        let management = ListenerBoundaryLayer::new(ListenerRole::Management, Some(false), false);
        let bundled = ListenerBoundaryLayer::new(ListenerRole::Management, Some(true), true);
        for (method, path, expected) in [
            ("POST", "/rustfs/admin/buckets/photos/objectDownloads", [false, false, true, true]),
            ("GET", "/rustfs/admin/media/objectDownloads/id", [false, false, true, true]),
            ("PUT", "/rustfs/admin/media/objectUploads/id/parts/1", [false, false, true, true]),
            ("GET", "/minio/admin/media/objectDownloads/id", [false; 4]),
            ("GET", "/rustfs/admin/v5/apiCapabilities", [false, false, true, true]),
            ("GET", "/rustfs/admin/v5/account?lambdaArn=x", [false, false, true, true]),
            ("GET", "/rustfs/admin/media/v5/upload", [false, false, true, true]),
            ("GET", "/minio/admin/v5/account", [false; 4]),
            ("OPTIONS", "/minio/admin/media/v5", [false; 4]),
            ("GET", "/rustfs/admin/auth/login", [false; 4]),
            ("GET", "/rustfs/admin/auth/v5/oidc/providers", [false, false, true, true]),
            ("POST", "/rustfs/admin/auth/v5/oidc/providers", [false; 4]),
            ("POST", "/rustfs/admin/auth/v5/oidc/backchannel-logout/idp", [false, false, true, true]),
            ("GET", "/rustfs/admin/auth/v5/oidc/backchannel-logout/idp", [false; 4]),
            ("POST", "/rustfs/admin/auth/v5/oidc/backchannel-logout/idp/extra", [false; 4]),
            ("POST", "/minio/admin/auth/v5/oidc/backchannel-logout/idp", [false; 4]),
            ("GET", "/rustfs/admin/auth/v5/oidc/config", [false; 4]),
            ("GET", "/minio/admin/auth/v5/oidc/providers", [false; 4]),
            ("GET", "/rustfs/admin/peer/v5/siteReplication/join", [false, false, true, true]),
            ("GET", "/minio/admin/peer/v5/siteReplication/join", [false; 4]),
            ("GET", "/rustfs/admin/v3/info", [false, true, true, true]),
            ("GET", "/minio/admin/v4/unknown", [false, true, true, true]),
            ("PUT", "/minio/admin/import-bucket-metadata", [false, true, true, true]),
            ("GET", "/profile/cpu", [false, true, true, true]),
            ("GET", "/rustfs/administrator/object", [true, true, false, false]),
            ("GET", "/minio/admin-files/item", [true, true, false, false]),
            ("GET", "/iceberg/v1/config", [true, true, false, false]),
            ("GET", "/_iceberg/v1/config", [true, true, false, false]),
            ("GET", "/bucket/object", [true, true, false, false]),
            ("GET", "/?events=", [true, true, false, false]),
            ("POST", "/", [true, true, false, false]),
            ("GET", "/health/ready", [true; 4]),
            ("GET", "/rustfs/admin/v3/info?lambdaArn=x", [false, true, false, false]),
        ] {
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header("host", "elsewhere:9000")
                .header("origin", "https://elsewhere:9001")
                .header("x-forwarded-host", "elsewhere:9001")
                .body(())
                .unwrap();
            assert_eq!(
                [data, compat, management, bundled].map(|layer| layer.permits(&request)),
                expected,
                "{method} {path}"
            );
        }
        let page = Request::builder()
            .uri(format!("{}/buckets", console_prefix()))
            .body(())
            .unwrap();
        assert!(bundled.permits(&page));
        assert!(!management.permits(&page));
        for (method, suffix, allowed) in [
            ("GET", "/version", true),
            ("HEAD", "/version", true),
            ("OPTIONS", "/version", true),
            ("POST", "/version", false),
            ("GET", "/version?key=item", false),
            ("GET", "/version/other", false),
            ("GET", "/index.html", false),
        ] {
            let signed = Request::builder()
                .method(method)
                .uri(format!("{}{suffix}", console_prefix()))
                .header("authorization", "AWS4-HMAC-SHA256 Credential=key/20261223/us-east-1/s3/aws4_request")
                .body(())
                .unwrap();
            assert_eq!(bundled.permits(&signed), allowed, "{method} {suffix}");
            assert!(!management.permits(&signed));
        }
        let grpc = Request::builder()
            .uri("/rustfs/admin/v5/account")
            .version(http::Version::HTTP_2)
            .header("content-type", "application/grpc")
            .body(())
            .unwrap();
        assert!(!management.permits(&grpc));
        let alternate = Request::builder()
            .uri("/rustfs/admin/v3/info")
            .header(
                "authorization",
                "AWS4-HMAC-SHA256 Credential=key/20261223/us-east-1/s3vectors/aws4_request, SignedHeaders=host, Signature=abc",
            )
            .body(())
            .unwrap();
        assert!(!management.permits(&alternate));
    }

    #[tokio::test]
    async fn listener_boundary_refuses_the_wrong_socket_before_any_inner_service() {
        use tower::ServiceExt as _;
        let path = "/rustfs/admin/v5/account";
        for layer in [
            ListenerBoundaryLayer::new(ListenerRole::Data, None, false),
            ListenerBoundaryLayer::new(ListenerRole::Data, Some(false), false),
            ListenerBoundaryLayer::new(ListenerRole::Data, Some(true), false),
            ListenerBoundaryLayer::new(ListenerRole::Management, None, true),
        ] {
            let calls = Arc::new(AtomicUsize::new(0));
            let handler_calls = Arc::clone(&calls);
            let inner = tower::service_fn(move |_: Request<()>| {
                handler_calls.fetch_add(1, Ordering::Relaxed);
                ready(Ok::<_, Infallible>(Response::new(BoundaryBody::default())))
            });
            let request = Request::builder().uri(path).header("accept", "text/html").body(()).unwrap();
            let response = layer.layer(inner).oneshot(request).await.unwrap();
            assert_eq!(calls.load(Ordering::Relaxed), 0);
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
            assert_eq!(response.headers()["cache-control"], "no-store");
            assert_eq!(response.headers()["content-type"], "application/json");
            assert!(!response.headers().contains_key("location"));
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(error["error"]["status"], "NOT_FOUND");
        }
    }

    fn strip_under_p(path: &str) -> ApiPathMatch<'_> {
        let decoded = percent_encoding::percent_decode_str(path).decode_utf8_lossy();
        if has_path_prefix(&decoded, "/p") && !has_path_prefix(path, "/p") && !has_path_prefix(&decoded, "/p/console") {
            return ApiPathMatch::Reject;
        }
        if has_path_prefix(path, "/p/console") || !has_path_prefix(path, "/p") {
            return ApiPathMatch::PassThrough;
        }
        path.strip_prefix("/p").map_or(ApiPathMatch::PassThrough, ApiPathMatch::Strip)
    }

    fn strip_request(uri: &str) -> (String, bool) {
        let mut request = Request::builder().uri(uri).body(()).expect("request");
        let accepted = strip_api_prefix_from_request(&mut request, strip_under_p);
        (request.uri().to_string(), accepted)
    }

    #[test]
    fn console_api_prefix_strips_path_and_keeps_authority_and_query() {
        assert_eq!(strip_request("/p/b/k?x=1"), ("/b/k?x=1".to_string(), true));
        assert_eq!(strip_request("/p"), ("/".to_string(), true));
        assert_eq!(strip_request("/p/"), ("/".to_string(), true));
        assert_eq!(strip_request("/p/?list-type=2"), ("/?list-type=2".to_string(), true));
        assert_eq!(
            strip_request("http://example.com:9000/p/b/k?x=1"),
            ("http://example.com:9000/b/k?x=1".to_string(), true)
        );
    }

    #[test]
    fn console_api_prefix_preserves_percent_encoded_signed_path() {
        assert_eq!(strip_request("/p/b/a%2Fb%20c%2B?x=%2F"), ("/b/a%2Fb%20c%2B?x=%2F".to_string(), true));
    }

    #[test]
    fn console_api_prefix_leaves_other_paths_untouched() {
        for uri in [
            "/px/b",
            "/b/k?x=1",
            "/",
            "/p/console",
            "/p/console/index.html?x=1",
            "/b/a%2Fb",
            "/%70x/b",
        ] {
            assert_eq!(strip_request(uri), (uri.to_string(), true), "{uri}");
        }
    }

    #[test]
    fn console_api_prefix_rejects_percent_encoded_prefix_variants() {
        for uri in ["/%70/b/k", "/p%2Fb/k", "/%70", "/%70/?x=1"] {
            assert_eq!(strip_request(uri), (uri.to_string(), false), "{uri}");
        }
    }

    #[test]
    fn console_api_prefix_fails_closed_when_rewritten_uri_is_invalid() {
        let mut request = Request::builder().uri("/p/b/k").body(()).expect("request");
        let accepted = strip_api_prefix_from_request(&mut request, |_| ApiPathMatch::Strip("bad path with spaces"));
        assert!(!accepted, "an invalid rewritten URI must fail closed");
        assert_eq!(request.uri().to_string(), "/p/b/k");
    }

    #[test]
    fn telemetry_adapter_accepts_only_the_frozen_s3_operations() {
        use rustfs_s3_ops::S3Operation;
        assert_eq!(telemetry_operation(S3Operation::GetObject), Some(TelemetryTraceOperation::GetObject));
        assert_eq!(telemetry_operation(S3Operation::PutObject), Some(TelemetryTraceOperation::PutObject));
        assert_eq!(telemetry_operation(S3Operation::HeadObject), Some(TelemetryTraceOperation::HeadObject));
        assert_eq!(telemetry_operation(S3Operation::ListObjects), Some(TelemetryTraceOperation::ListObjects));
        assert_eq!(
            telemetry_operation(S3Operation::ListObjectsV2),
            Some(TelemetryTraceOperation::ListObjects)
        );
        assert_eq!(telemetry_operation(S3Operation::DeleteObject), None);
    }

    fn public_health_layer() -> PublicHealthEndpointLayer {
        let readiness = Arc::new(GlobalReadiness::new());
        readiness.mark_stage(rustfs_common::SystemStage::FullReady);
        PublicHealthEndpointLayer::new(crate::runtime_sources::ServerContextSlot::new(), readiness)
    }

    #[test]
    fn external_s3_http_entry_to_dispatch_metrics() {
        const CHILD_ENV: &str = "RUSTFS_TEST_HTTP_DISPATCH_METRICS_PROCESS";
        if std::env::var_os(CHILD_ENV).is_none() {
            // The metric gate is process-wide. Match the console-prefix test
            // pattern to isolate this switch from other server unit tests.
            let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
                .args([
                    "server::layer::tests::external_s3_http_entry_to_dispatch_metrics",
                    "--exact",
                    "--test-threads=1",
                ])
                .env(CHILD_ENV, "1")
                .output()
                .expect("run isolated dispatch timing test");
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed; 0 failed"),
                "isolated dispatch timing test must execute exactly once: {stdout}{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        use rustfs_io_metrics::record_s3_op;
        use rustfs_s3_ops::S3Operation;

        let previous_gate = rustfs_io_metrics::metrics_enabled();
        let recorder = DebuggingRecorder::new();
        metrics::with_local_recorder(&recorder, || {
            rustfs_io_metrics::set_metrics_enabled(true);
            let inner = tower::service_fn(|req: Request<()>| async move {
                match req.uri().path() {
                    "/bucket/rejected" => Ok(Response::builder().status(403).body(()).expect("rejected response")),
                    "/bucket/service-error" => Err(io::Error::other("pre-dispatch service failure")),
                    "/bucket/cancelled" => std::future::pending::<Result<Response<()>, io::Error>>().await,
                    _ => {
                        record_s3_op(S3Operation::DeleteObjects);
                        Ok(Response::new(()))
                    }
                }
            });
            let mut service = ExternalRequestContextLayer::default().layer(inner);
            let mut cx = Context::from_waker(std::task::Waker::noop());
            for path in [
                "/bucket/dispatched",
                "/bucket/rejected",
                "/health/ready",
                "/rustfs/admin/v3/info",
            ] {
                let mut response = std::pin::pin!(service.call(Request::builder().uri(path).body(()).expect("request")));
                assert!(matches!(response.as_mut().poll(&mut cx), Poll::Ready(Ok(_))), "{path}");
            }
            let mut failed = std::pin::pin!(
                service.call(
                    Request::builder()
                        .uri("/bucket/service-error")
                        .body(())
                        .expect("service-error request"),
                )
            );
            assert!(matches!(failed.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
            let mut cancelled = Box::pin(
                service.call(
                    Request::builder()
                        .uri("/bucket/cancelled")
                        .body(())
                        .expect("cancelled request"),
                ),
            );
            assert!(cancelled.as_mut().poll(&mut cx).is_pending());
            drop(cancelled);
            rustfs_io_metrics::set_metrics_enabled(previous_gate);
        });
        let samples: std::collections::BTreeMap<_, _> = recorder
            .snapshotter()
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, _, _, _)| key.key().name() == "rustfs_s3_http_entry_to_dispatch_duration_seconds")
            .map(|(key, _, _, value)| {
                let labels: std::collections::BTreeMap<_, _> =
                    key.key().labels().map(|label| (label.key(), label.value())).collect();
                assert_eq!(labels.keys().copied().collect::<Vec<_>>(), ["op", "outcome"]);
                let DebugValue::Histogram(samples) = value else {
                    panic!("dispatch timing must be a histogram");
                };
                ((labels["op"].to_owned(), labels["outcome"].to_owned()), samples.len())
            })
            .collect();
        assert_eq!(samples.len(), 4, "health/admin requests cannot manufacture S3 timing samples");
        for (operation, outcome) in [
            ("s3:DeleteObjects", "dispatched"),
            ("unknown", "4xx"),
            ("unknown", "service_error"),
            ("unknown", "cancelled"),
        ] {
            assert_eq!(samples[&(operation.to_owned(), outcome.to_owned())], 1, "{operation}/{outcome}");
        }
    }

    #[tokio::test]
    async fn external_s3_http_outcomes_cover_response_error_cancel_and_exclusions_at_warn() {
        use rustfs_io_metrics::{record_s3_op, s3_http_metrics::s3_http_metrics_snapshot};
        use rustfs_s3_ops::S3Operation;
        let _logs = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::WARN)
                .with_writer(std::io::sink)
                .finish(),
        );
        let totals = || {
            s3_http_metrics_snapshot()
                .into_iter()
                .filter(|series| series.operation == S3Operation::RestoreObject.as_str())
                .fold(std::collections::BTreeMap::<String, u64>::new(), |mut result, series| {
                    *result.entry(series.outcome.to_string()).or_default() += series.total;
                    result
                })
        };
        let before = totals();
        let inner = tower::service_fn(|req: Request<()>| async move {
            record_s3_op(S3Operation::RestoreObject);
            match req.uri().path() {
                "/bucket/cancel" => std::future::pending::<Result<Response<()>, io::Error>>().await,
                "/bucket/service-error" => Err(io::Error::other("test service failure")),
                path => Ok(Response::builder()
                    .status(match path {
                        "/bucket/denied" => StatusCode::FORBIDDEN,
                        "/bucket/unavailable" => StatusCode::SERVICE_UNAVAILABLE,
                        _ => StatusCode::OK,
                    })
                    .body(())
                    .expect("response")),
            }
        });
        let mut service = ExternalRequestContextLayer::default().layer(inner);
        for path in ["/bucket/ok", "/bucket/denied", "/bucket/unavailable"] {
            let response = service
                .call(Request::builder().method(Method::PATCH).uri(path).body(()).expect("request"))
                .await
                .expect("response");
            assert!(response.headers().contains_key(AMZ_REQUEST_ID));
        }
        let error = service
            .call(
                Request::builder()
                    .method(Method::PATCH)
                    .uri("/bucket/service-error")
                    .body(())
                    .expect("request"),
            )
            .await;
        assert!(error.is_err());
        let mut cancelled = Box::pin(
            service.call(
                Request::builder()
                    .method(Method::PATCH)
                    .uri("/bucket/cancel")
                    .body(())
                    .expect("request"),
            ),
        );
        assert!(futures::poll!(cancelled.as_mut()).is_pending());
        drop(cancelled);
        for path in [
            "/rustfs/admin/v3/realtime",
            "/minio/admin/v3/storageinfo",
            CONSOLE_PREFIX,
            "/rustfs/rpc/test",
            "/health/ready",
            "/_iceberg/v1/config",
        ] {
            service
                .call(Request::builder().uri(path).body(()).expect("excluded request"))
                .await
                .expect("excluded response");
        }
        let after = totals();
        for outcome in ["2xx", "4xx", "5xx", "service_error", "cancelled"] {
            assert_eq!(
                after.get(outcome).copied().unwrap_or_default() - before.get(outcome).copied().unwrap_or_default(),
                1,
                "{outcome}"
            );
        }
    }

    #[tokio::test]
    async fn external_s3_http_outcomes_include_real_readiness_rejections() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        use rustfs_io_metrics::s3_http_metrics::s3_http_metrics_snapshot;
        let recorder = DebuggingRecorder::new();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let sts_response = tower::ServiceBuilder::new()
            .layer(ExternalRequestContextLayer::default())
            .layer(crate::server::ReadinessGateLayer::new(Arc::new(GlobalReadiness::new())))
            .service(StatusService::new(StatusCode::OK))
            .call(
                Request::builder()
                    .method(Method::POST)
                    .uri("/")
                    .header(http::header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .body(Full::new(Bytes::from_static(b"Action=AssumeRole")))
                    .expect("STS request"),
            )
            .await
            .expect("STS readiness response");
        assert_eq!(sts_response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(!sts_response.headers().contains_key(AMZ_REQUEST_ID));
        let rejected = || {
            s3_http_metrics_snapshot()
                .into_iter()
                .filter(|series| series.method == "TRACE" && series.operation == "unknown" && series.outcome == "5xx")
                .map(|series| series.total)
                .sum::<u64>()
        };
        let before = rejected();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("isolated HTTP listener");
        let addr = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("HTTP client");
            let service = tower::ServiceBuilder::new()
                .layer(ExternalRequestContextLayer::default())
                .layer(crate::server::ReadinessGateLayer::new(Arc::new(GlobalReadiness::new())))
                .service(StatusService::new(StatusCode::OK));
            hyper::server::conn::http1::Builder::new()
                .serve_connection(
                    hyper_util::rt::TokioIo::new(stream),
                    hyper_util::service::TowerToHyperService::new(service),
                )
                .await
                .expect("HTTP connection");
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .http1_only()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("local HTTP client");
        let response = client
            .request(Method::TRACE, format!("http://{addr}/bucket/object"))
            .header(http::header::CONNECTION, "close")
            .send()
            .await
            .expect("readiness response");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(response.headers().contains_key(AMZ_REQUEST_ID));
        assert_eq!(response.headers()[S3_503_SUBCAUSE_HEADER], "readiness_pending");
        let _body = response.bytes().await.expect("readiness body");
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("bounded HTTP server shutdown")
            .expect("server task");
        assert_eq!(rejected() - before, 1, "rejection is counted before the inner trace layer");
        let series = recorder
            .snapshotter()
            .snapshot()
            .into_vec()
            .into_iter()
            .find(|(key, _, _, _)| key.key().name() == "rustfs_s3_503_responses_total")
            .expect("the final HTTP 503 is attributed");
        assert_eq!(series.3, DebugValue::Counter(1));
        for (key, value) in [
            ("op", "unknown"),
            ("code", "ServiceUnavailable"),
            ("subcause", "readiness_pending"),
        ] {
            assert!(
                series
                    .0
                    .key()
                    .labels()
                    .any(|label| label.key() == key && label.value() == value),
                "{key}"
            );
        }
    }

    async fn public_health_layer_with_tracker(object_traffic_health: Arc<ObjectTrafficHealth>) -> PublicHealthEndpointLayer {
        let readiness = Arc::new(GlobalReadiness::new());
        readiness.mark_stage(rustfs_common::SystemStage::FullReady);
        public_health_layer_with_tracker_and_readiness(object_traffic_health, readiness).await
    }

    async fn public_health_layer_with_tracker_and_readiness(
        object_traffic_health: Arc<ObjectTrafficHealth>,
        readiness: Arc<GlobalReadiness>,
    ) -> PublicHealthEndpointLayer {
        let app_context = crate::app::gating_test_env::app_context_with_object_traffic_health(object_traffic_health).await;
        let server_ctx = crate::runtime_sources::ServerContextSlot::new();
        assert!(server_ctx.install(app_context));
        PublicHealthEndpointLayer::new(server_ctx, readiness)
    }

    #[derive(Clone, Debug)]
    struct CaptureService;

    impl<B> Service<Request<B>> for CaptureService {
        type Response = Request<B>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: Request<B>) -> Self::Future {
            ready(Ok(req))
        }
    }

    #[derive(Clone, Default)]
    pub(in crate::server) struct HeaderCaptureService {
        headers: Arc<Mutex<Option<HeaderMap>>>,
        request_context: Arc<Mutex<Option<RequestContext>>>,
        response_request_id: Option<HeaderValue>,
    }

    impl HeaderCaptureService {
        pub(in crate::server) fn with_response_request_id(request_id: &'static str) -> Self {
            Self {
                response_request_id: Some(HeaderValue::from_static(request_id)),
                ..Self::default()
            }
        }

        pub(in crate::server) fn headers(&self) -> Arc<Mutex<Option<HeaderMap>>> {
            Arc::clone(&self.headers)
        }

        pub(in crate::server) fn request_context(&self) -> Arc<Mutex<Option<RequestContext>>> {
            Arc::clone(&self.request_context)
        }
    }

    impl<B: Send + 'static> Service<Request<B>> for HeaderCaptureService {
        type Response = Response<Full<Bytes>>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: Request<B>) -> Self::Future {
            *self.headers.lock().expect("capture headers") = Some(req.headers().clone());
            *self.request_context.lock().expect("capture request context") = req.extensions().get::<RequestContext>().cloned();
            let mut response = Response::new(Full::from(Bytes::new()));
            if let Some(request_id) = self.response_request_id.clone() {
                response.headers_mut().insert(REQUEST_ID_HEADER, request_id);
            }
            ready(Ok(response))
        }
    }

    async fn assert_non_s3_request_id_contract(mut request: Request<()>, route: &str) {
        let capture = HeaderCaptureService::default();
        let captured_context = capture.request_context();
        let mut service = ExternalRequestContextLayer::default().layer(capture);
        request
            .headers_mut()
            .insert(REQUEST_ID_HEADER, HeaderValue::from_static("client-request-id"));
        request
            .headers_mut()
            .insert(AMZ_REQUEST_ID, HeaderValue::from_static("client-amz-request-id"));

        let response = service.call(request).await.expect("non-S3 response");

        assert_eq!(
            response
                .headers()
                .get(REQUEST_ID_HEADER)
                .and_then(|value| value.to_str().ok()),
            Some("client-request-id"),
            "non-S3 x-request-id contract changed for {route}"
        );
        assert!(
            !response.headers().contains_key(AMZ_REQUEST_ID),
            "non-S3 response unexpectedly gained x-amz-request-id for {route}"
        );
        let context = captured_context
            .lock()
            .expect("captured request context")
            .clone()
            .expect("non-S3 request context");
        assert_eq!(context.request_id, "client-request-id", "non-S3 context changed for {route}");
        assert_eq!(context.x_amz_request_id, "client-request-id");
        assert!(context.trace_id.is_none());
        assert!(context.span_id.is_none());
    }

    #[tokio::test]
    async fn external_request_context_rejects_client_request_id_as_canonical() {
        global::set_text_map_propagator(TraceContextPropagator::new());
        let capture = HeaderCaptureService::default();
        let captured_headers = capture.headers();
        let captured_context = capture.request_context();
        let mut service = ExternalRequestContextLayer::default().layer(capture);
        let mut request = Request::builder().uri("/bucket/object").body(()).expect("build S3 request");
        request
            .headers_mut()
            .insert(REQUEST_ID_HEADER, HeaderValue::from_static("client-supplied-request-id"));
        request
            .headers_mut()
            .insert(AMZ_REQUEST_ID, HeaderValue::from_static("client-supplied-amz-request-id"));
        request.headers_mut().insert(
            "traceparent",
            HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        );

        let response = service.call(request).await.expect("response");
        let request_id = response
            .headers()
            .get(REQUEST_ID_HEADER)
            .and_then(|value| value.to_str().ok())
            .expect("canonical request ID");

        assert!(uuid::Uuid::parse_str(request_id).is_ok());
        assert_ne!(request_id, "client-supplied-request-id");
        assert_eq!(
            response.headers().get(AMZ_REQUEST_ID).and_then(|value| value.to_str().ok()),
            Some(request_id)
        );
        let headers = captured_headers.lock().expect("captured headers");
        let headers = headers.as_ref().expect("inner request headers");
        assert_eq!(headers.get(REQUEST_ID_HEADER).expect("client x-request-id"), "client-supplied-request-id");
        assert_eq!(
            headers.get(AMZ_REQUEST_ID).expect("client x-amz-request-id"),
            "client-supplied-amz-request-id"
        );
        assert_eq!(
            headers.get("traceparent").expect("client traceparent"),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        );
        let context = captured_context
            .lock()
            .expect("captured request context")
            .clone()
            .expect("S3 request context");
        assert_eq!(context.request_id, request_id);
        assert_eq!(context.trace_id.as_deref(), Some("4bf92f3577b34da6a3ce929d0e0e4736"));
        assert_eq!(context.span_id.as_deref(), Some("00f067aa0ba902b7"));
    }

    #[tokio::test]
    async fn external_request_context_replaces_empty_response_id() {
        let capture = HeaderCaptureService::default();
        let captured_headers = capture.headers();
        let mut service = ExternalRequestContextLayer::default().layer(capture);
        let mut request = Request::builder().uri("/bucket/object").body(()).expect("build S3 request");
        request.headers_mut().insert(REQUEST_ID_HEADER, HeaderValue::from_static(""));
        request.headers_mut().insert(AMZ_REQUEST_ID, HeaderValue::from_static("   "));

        let response = service.call(request).await.expect("response");
        let request_id = response
            .headers()
            .get(REQUEST_ID_HEADER)
            .and_then(|value| value.to_str().ok())
            .expect("canonical request ID");

        assert!(uuid::Uuid::parse_str(request_id).is_ok());
        assert_eq!(
            response.headers().get(AMZ_REQUEST_ID).and_then(|value| value.to_str().ok()),
            Some(request_id)
        );
        let headers = captured_headers.lock().expect("captured headers");
        let headers = headers.as_ref().expect("inner request headers");
        assert_eq!(headers.get(REQUEST_ID_HEADER).expect("empty client x-request-id"), "");
        assert_eq!(headers.get(AMZ_REQUEST_ID).expect("blank client x-amz-request-id"), "   ");
    }

    #[tokio::test]
    async fn external_request_context_inserts_generated_id_when_header_is_absent() {
        let capture = HeaderCaptureService::default();
        let captured_headers = capture.headers();
        let mut service = ExternalRequestContextLayer::default().layer(capture);
        let request = Request::builder().uri("/bucket/object").body(()).expect("build S3 request");

        let response = service.call(request).await.expect("response");
        let response_request_id = response
            .headers()
            .get(REQUEST_ID_HEADER)
            .and_then(|value| value.to_str().ok())
            .expect("canonical request ID");
        let headers = captured_headers.lock().expect("captured headers");
        let headers = headers.as_ref().expect("inner request headers");

        assert_eq!(
            headers.get(REQUEST_ID_HEADER).and_then(|value| value.to_str().ok()),
            Some(response_request_id)
        );
    }

    #[tokio::test]
    async fn non_s3_request_id_contract_preserves_client_correlation() {
        for path in [
            "/rustfs/admin/v3/info",
            "/minio/admin/v3/info",
            CONSOLE_PREFIX,
            HEALTH_PREFIX,
            "/iceberg/v1/config",
            "/rustfs/rpc/v1/read-file",
            "/rustfs/rpcx",
        ] {
            let request = Request::builder().uri(path).body(()).expect("build non-S3 request");
            assert_non_s3_request_id_contract(request, path).await;
        }
    }

    #[tokio::test]
    async fn non_s3_request_context_preserves_propagated_trace_context() {
        global::set_text_map_propagator(TraceContextPropagator::new());
        let capture = HeaderCaptureService::default();
        let captured_context = capture.request_context();
        let mut service = ExternalRequestContextLayer::default().layer(capture);
        let request = Request::builder()
            .uri("/rustfs/admin/v3/info")
            .header(REQUEST_ID_HEADER, "client-request-id")
            .header("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
            .body(())
            .expect("build admin request");

        let response = service.call(request).await.expect("admin response");
        let context = captured_context
            .lock()
            .expect("captured request context")
            .clone()
            .expect("admin request context");

        assert_eq!(
            response
                .headers()
                .get(REQUEST_ID_HEADER)
                .and_then(|value| value.to_str().ok()),
            Some("client-request-id")
        );
        assert_eq!(context.request_id, "client-request-id");
        assert_eq!(context.x_amz_request_id, "client-request-id");
        assert_eq!(context.trace_id.as_deref(), Some("4bf92f3577b34da6a3ce929d0e0e4736"));
        assert_eq!(context.span_id.as_deref(), Some("00f067aa0ba902b7"));
    }

    #[test]
    fn console_redirect_request_id_contract_follows_redirect_enablement() {
        for path in ["/", "/rustfs", "/index.html"] {
            let request = Request::builder()
                .method(Method::GET)
                .uri(path)
                .header(http::header::USER_AGENT, "Mozilla/5.0")
                .body(())
                .expect("build console redirect request");

            assert!(!uses_server_owned_s3_request_id(&request, true));
            assert!(uses_server_owned_s3_request_id(&request, false));
        }
    }

    #[test]
    fn method_scoped_control_routes_preserve_request_id_contract() {
        for path in [HEALTH_READY_PATH, PROFILE_CPU_PATH, PROFILE_MEMORY_PATH] {
            let control_request = Request::builder()
                .method(Method::GET)
                .uri(path)
                .body(())
                .expect("build control-plane request");
            assert!(!uses_server_owned_s3_request_id(&control_request, false));

            let s3_request = Request::builder()
                .method(Method::POST)
                .uri(path)
                .body(())
                .expect("build S3 request");
            assert!(uses_server_owned_s3_request_id(&s3_request, false));
        }
    }

    #[test]
    #[serial]
    fn public_health_alias_request_id_contract_follows_enablement() {
        let request = Request::builder()
            .method(Method::GET)
            .uri(MINIO_HEALTH_LIVE_PATH)
            .body(())
            .expect("build health request");

        with_var(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("true"), || {
            assert!(!uses_server_owned_s3_request_id(&request, false));
        });
        with_var(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("false"), || {
            assert!(uses_server_owned_s3_request_id(&request, false));
        });
    }

    #[tokio::test]
    async fn grpc_request_id_contract_preserves_client_correlation() {
        for path in [
            "/node_service.NodeService/GetMetrics",
            "/node_service.HealControlService/HealControl",
            "/node_service.TierMutationControlService/PrepareTierMutation",
        ] {
            let request = Request::builder()
                .version(http::Version::HTTP_2)
                .uri(path)
                .header(http::header::CONTENT_TYPE, "application/grpc")
                .body(())
                .expect("build gRPC request");
            assert_non_s3_request_id_contract(request, path).await;
        }
    }

    #[tokio::test]
    async fn sts_query_request_id_contract_preserves_client_correlation() {
        let request = Request::builder()
            .method(Method::POST)
            .uri("/")
            .header(http::header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(())
            .expect("build STS Query request");
        assert_non_s3_request_id_contract(request, "STS Query").await;
    }

    #[cfg(feature = "swift")]
    #[tokio::test]
    async fn swift_request_id_contract_preserves_client_correlation() {
        let path = "/v1/AUTH_project/container/object";
        let request = Request::builder().uri(path).body(()).expect("build Swift request");
        assert_non_s3_request_id_contract(request, path).await;
    }

    #[cfg(feature = "swift")]
    #[test]
    fn swift_request_id_classification_preserves_v1_prefix_boundary() {
        let swift_request = Request::builder()
            .uri("/v1/AUTH_project/container/object")
            .body(())
            .expect("build Swift request");
        assert!(!uses_server_owned_s3_request_id(&swift_request, false));

        let double_slash_request = Request::builder()
            .uri("//v1/AUTH_project/container/object")
            .body(())
            .expect("build double-slash request");
        assert!(uses_server_owned_s3_request_id(&double_slash_request, false));
    }

    #[cfg(feature = "swift")]
    #[tokio::test]
    async fn non_swift_v1_path_keeps_s3_request_id_contract() {
        let capture = HeaderCaptureService::default();
        let mut service = ExternalRequestContextLayer::default().layer(capture);
        let mut request = Request::builder()
            .uri("/v1/not-a-swift-account/object")
            .body(())
            .expect("build S3 request");
        request
            .headers_mut()
            .insert(REQUEST_ID_HEADER, HeaderValue::from_static("client-request-id"));

        let response = service.call(request).await.expect("S3 response");
        let response_request_id = response
            .headers()
            .get(REQUEST_ID_HEADER)
            .and_then(|value| value.to_str().ok())
            .expect("S3 response request ID");

        assert!(uuid::Uuid::parse_str(response_request_id).is_ok());
        assert_eq!(
            response.headers().get(AMZ_REQUEST_ID).and_then(|value| value.to_str().ok()),
            Some(response_request_id)
        );
    }

    #[tokio::test]
    async fn non_s3_response_preserves_handler_request_id() {
        let capture = HeaderCaptureService::with_response_request_id("handler-request-id");
        let mut service = ExternalRequestContextLayer::default().layer(capture);
        let mut request = Request::builder()
            .uri("/rustfs/admin/v3/info")
            .body(())
            .expect("build admin request");
        request
            .headers_mut()
            .insert(REQUEST_ID_HEADER, HeaderValue::from_static("client-request-id"));

        let response = service.call(request).await.expect("admin response");

        assert_eq!(
            response
                .headers()
                .get(REQUEST_ID_HEADER)
                .and_then(|value| value.to_str().ok()),
            Some("handler-request-id")
        );
        assert!(!response.headers().contains_key(AMZ_REQUEST_ID));
    }

    #[tokio::test]
    async fn non_s3_request_without_id_generates_only_x_request_id() {
        let capture = HeaderCaptureService::default();
        let captured_context = capture.request_context();
        let mut service = ExternalRequestContextLayer::default().layer(capture);
        let request = Request::builder()
            .uri("/rustfs/admin/v3/info")
            .body(())
            .expect("build admin request");

        let response = service.call(request).await.expect("admin response");
        let response_request_id = response
            .headers()
            .get(REQUEST_ID_HEADER)
            .and_then(|value| value.to_str().ok())
            .expect("generated admin request ID");

        assert!(uuid::Uuid::parse_str(response_request_id).is_ok());
        assert!(!response.headers().contains_key(AMZ_REQUEST_ID));
        let context = captured_context
            .lock()
            .expect("captured request context")
            .clone()
            .expect("admin request context");
        assert_eq!(context.request_id, response_request_id);
    }

    #[derive(Clone, Default)]
    pub(in crate::server) struct CountingHybridService {
        calls: Arc<AtomicUsize>,
    }

    impl CountingHybridService {
        pub(in crate::server) fn calls(&self) -> Arc<AtomicUsize> {
            Arc::clone(&self.calls)
        }
    }

    impl<B: Send + 'static> Service<Request<B>> for CountingHybridService {
        type Response = Response<HybridBody<Full<Bytes>, Full<Bytes>>>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: Request<B>) -> Self::Future {
            self.calls.fetch_add(1, Ordering::SeqCst);
            ready(Ok(Response::builder()
                .status(StatusCode::IM_A_TEAPOT)
                .body(HybridBody::Rest {
                    rest_body: Full::from(Bytes::from_static(b"inner")),
                })
                .expect("response")))
        }
    }

    #[tokio::test]
    #[serial]
    async fn management_probes_never_fall_back_to_static_or_data_routes() {
        let shutdown = CancellationToken::new();
        let inner = CountingHybridService::default();
        let calls = inner.calls();
        let mut service =
            PublicHealthEndpointLayer::management(crate::runtime_sources::ServerContextSlot::new(), shutdown.clone())
                .layer(inner);
        let prefix = console_prefix();
        let paths = [
            HEALTH_PREFIX.to_owned(),
            HEALTH_READY_PATH.to_owned(),
            format!("{prefix}{HEALTH_PREFIX}"),
            format!("{prefix}{HEALTH_COMPAT_LIVE_PATH}"),
            format!("{prefix}{HEALTH_READY_PATH}"),
        ];
        async_with_vars([(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("false"))], async {
            for path in &paths {
                for method in [Method::GET, Method::HEAD] {
                    let request = Request::builder().method(method).uri(path).body(()).expect("probe");
                    let response = service.call(request).await.expect("disabled probe");
                    assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
                    assert!(
                        response
                            .into_body()
                            .collect()
                            .await
                            .expect("disabled body")
                            .to_bytes()
                            .is_empty()
                    );
                }
            }
        })
        .await;

        async_with_vars([(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("true"))], async {
            for path in [
                HEALTH_COMPAT_LIVE_PATH,
                MINIO_HEALTH_LIVE_PATH,
                MINIO_HEALTH_READY_PATH,
                MINIO_HEALTH_CLUSTER_PATH,
                MINIO_HEALTH_CLUSTER_READ_PATH,
                "/health?list-type=2",
                "/health/ready?versionId=1",
            ] {
                let response = service
                    .call(Request::builder().uri(path).body(()).expect("data request"))
                    .await
                    .expect("response");
                assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
            }
            let signed = Request::builder()
                .uri(HEALTH_READY_PATH)
                .header(http::header::AUTHORIZATION, "AWS4-HMAC-SHA256 Credential=example")
                .body(())
                .expect("signed request");
            assert_eq!(service.call(signed).await.expect("signed response").status(), StatusCode::NOT_FOUND);
            for path in &paths {
                let request = Request::builder()
                    .method(Method::POST)
                    .uri(path)
                    .body(())
                    .expect("POST probe");
                let response = service.call(request).await.expect("wrong method");
                assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED, "{path}");
                assert_eq!(response.headers()[http::header::ALLOW], "GET, HEAD");
            }
            shutdown.cancel();
            for path in [HEALTH_PREFIX, HEALTH_READY_PATH] {
                let request = Request::builder().uri(path).body(()).expect("probe");
                assert_eq!(
                    service.call(request).await.expect("draining probe").status(),
                    StatusCode::SERVICE_UNAVAILABLE
                );
            }
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            let unrelated = Request::builder().uri("/healthcheck").body(()).expect("non-probe");
            assert_eq!(service.call(unrelated).await.expect("forward").status(), StatusCode::IM_A_TEAPOT);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn public_health_endpoint_layer_handles_health_before_inner_service() {
        async_with_vars(
            [
                (rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("true")),
                (rustfs_config::ENV_HEALTH_MINIMAL_RESPONSE_ENABLE, Some("false")),
            ],
            async {
                let inner = CountingHybridService::default();
                let calls = inner.calls();
                let mut service = public_health_layer().layer(inner);

                let response = service
                    .call(
                        Request::builder()
                            .method(Method::GET)
                            .uri(HEALTH_PREFIX)
                            .header(http::header::HOST, "localhost:9000")
                            .body(Full::<Bytes>::from(Bytes::new()))
                            .expect("request"),
                    )
                    .await
                    .expect("health response");

                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                assert_eq!(
                    response
                        .headers()
                        .get(http::header::CONTENT_TYPE)
                        .and_then(|value| value.to_str().ok()),
                    Some("application/json")
                );

                let body = BodyExt::collect(response.into_body()).await.expect("body").to_bytes();
                let payload: serde_json::Value =
                    serde_json::from_slice(&body).expect("public liveness health response should be valid JSON");
                assert_eq!(payload["status"], "ok");
                assert!(payload.get("ready").is_none());
                assert!(payload.get("details").is_none());
                assert!(payload.get("degradedReasons").is_none());

                let listing = Request::builder()
                    .uri("/health?list-type=2")
                    .body(Full::<Bytes>::default())
                    .expect("listing");
                assert!(!is_control_plane_route(listing.method(), listing.uri(), listing.headers()));
                service.call(listing).await.expect("forward listing");
                assert_eq!(calls.load(Ordering::SeqCst), 1);
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn public_health_endpoint_layer_handles_ready_head_before_inner_service() {
        async_with_vars([(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("true"))], async {
            let inner = CountingHybridService::default();
            let calls = inner.calls();
            let mut service = public_health_layer().layer(inner);

            let response = service
                .call(
                    Request::builder()
                        .method(Method::HEAD)
                        .uri(HEALTH_READY_PATH)
                        .body(Full::<Bytes>::from(Bytes::new()))
                        .expect("request"),
                )
                .await
                .expect("health response");

            assert!(response.status() == StatusCode::OK || response.status() == StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(calls.load(Ordering::SeqCst), 0);

            let body = BodyExt::collect(response.into_body()).await.expect("body").to_bytes();
            assert!(body.is_empty());
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn public_health_endpoint_layer_handles_health_live_path() {
        async_with_vars([(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("true"))], async {
            let inner = CountingHybridService::default();
            let calls = inner.calls();
            let mut service = public_health_layer().layer(inner);

            let response = service
                .call(
                    Request::builder()
                        .method(Method::GET)
                        .uri(HEALTH_COMPAT_LIVE_PATH)
                        .body(Full::<Bytes>::from(Bytes::new()))
                        .expect("request"),
                )
                .await
                .expect("health response");

            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn public_health_endpoint_layer_handles_minio_health_live_path() {
        async_with_vars([(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("true"))], async {
            let inner = CountingHybridService::default();
            let calls = inner.calls();
            let mut service = public_health_layer().layer(inner);

            let response = service
                .call(
                    Request::builder()
                        .method(Method::GET)
                        .uri(MINIO_HEALTH_LIVE_PATH)
                        .body(Full::<Bytes>::from(Bytes::new()))
                        .expect("request"),
                )
                .await
                .expect("health response");

            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn public_health_endpoint_layer_handles_minio_health_ready_head_before_inner_service() {
        async_with_vars([(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("true"))], async {
            let inner = CountingHybridService::default();
            let calls = inner.calls();
            let mut service = public_health_layer().layer(inner);

            let response = service
                .call(
                    Request::builder()
                        .method(Method::HEAD)
                        .uri(MINIO_HEALTH_READY_PATH)
                        .body(Full::<Bytes>::from(Bytes::new()))
                        .expect("request"),
                )
                .await
                .expect("health response");

            assert!(response.status() == StatusCode::OK || response.status() == StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(calls.load(Ordering::SeqCst), 0);

            let body = BodyExt::collect(response.into_body()).await.expect("body").to_bytes();
            assert!(body.is_empty());
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn public_readiness_waits_for_s3_admission_publication() {
        async_with_vars(
            [
                (rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("true")),
                (rustfs_config::ENV_HEALTH_MINIMAL_RESPONSE_ENABLE, Some("false")),
            ],
            async {
                let object_traffic_health = Arc::new(ObjectTrafficHealth::enabled_for_test(Duration::ZERO));
                let readiness = Arc::new(GlobalReadiness::new());
                readiness.mark_stage(rustfs_common::SystemStage::IamReady);
                let inner = CountingHybridService::default();
                let calls = inner.calls();
                let public_health =
                    public_health_layer_with_tracker_and_readiness(object_traffic_health, Arc::clone(&readiness)).await;
                let mut service =
                    crate::server::ReadinessGateLayer::new(Arc::clone(&readiness)).layer(public_health.layer(inner));

                for published in [false, true] {
                    if published {
                        readiness.mark_stage(rustfs_common::SystemStage::FullReady);
                    }
                    for method in [Method::GET, Method::HEAD] {
                        for path in [
                            HEALTH_READY_PATH,
                            MINIO_HEALTH_READY_PATH,
                            MINIO_HEALTH_CLUSTER_PATH,
                            MINIO_HEALTH_CLUSTER_READ_PATH,
                            HEALTH_COMPAT_LIVE_PATH,
                        ] {
                            let liveness = path == HEALTH_COMPAT_LIVE_PATH;
                            let ready = published || !matches!(path, HEALTH_READY_PATH | MINIO_HEALTH_READY_PATH);
                            let response = service
                                .call(
                                    Request::builder()
                                        .method(method.clone())
                                        .uri(path)
                                        .body(Full::<Bytes>::from(Bytes::new()))
                                        .expect("node readiness request"),
                                )
                                .await
                                .expect("node readiness response");
                            let expected = if ready {
                                StatusCode::OK
                            } else {
                                StatusCode::SERVICE_UNAVAILABLE
                            };
                            assert_eq!(response.status(), expected, "{method} {path}, published={published}");
                            let body = BodyExt::collect(response.into_body())
                                .await
                                .expect("readiness body")
                                .to_bytes();
                            if method == Method::HEAD {
                                assert!(body.is_empty(), "HEAD {path}");
                            } else {
                                let payload: serde_json::Value = serde_json::from_slice(&body).expect("readiness JSON");
                                if liveness {
                                    assert_eq!(payload["status"], "ok");
                                    assert!(payload.get("ready").is_none());
                                    continue;
                                }
                                assert_eq!(payload["ready"], ready);
                                for component in ["storage", "iam", "lock"] {
                                    assert_eq!(payload["details"][component]["ready"], true, "{component}");
                                }
                                let reasons = if ready {
                                    serde_json::json!([])
                                } else {
                                    serde_json::json!(["startup_finalization_pending"])
                                };
                                assert_eq!(payload["degradedReasons"], reasons);
                            }
                        }
                    }
                    assert_eq!(calls.load(Ordering::SeqCst), 0, "health probes bypass the inner service");
                    for method in [Method::GET, Method::PUT] {
                        let response = service
                            .call(
                                Request::builder()
                                    .method(method.clone())
                                    .uri("/bucket/object")
                                    .body(Full::<Bytes>::from(Bytes::new()))
                                    .expect("object request"),
                            )
                            .await
                            .expect("object admission response");
                        if published {
                            assert_eq!(response.status(), StatusCode::IM_A_TEAPOT, "{method} reaches the inner service");
                        } else {
                            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE, "{method} stays gated");
                            assert_eq!(response.headers()[http::header::RETRY_AFTER], "5");
                            assert_eq!(response.headers()["x-rustfs-readiness-pending"], "startup_finalization");
                        }
                    }
                    assert_eq!(calls.load(Ordering::SeqCst), if published { 2 } else { 0 });
                }
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn public_readiness_aliases_use_the_installed_object_progress() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        async_with_vars(
            [
                (rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("true")),
                (rustfs_config::ENV_HEALTH_MINIMAL_RESPONSE_ENABLE, Some("false")),
            ],
            async {
                let object_traffic_health = Arc::new(ObjectTrafficHealth::enabled_for_test(Duration::ZERO));
                let stalled = object_traffic_health
                    .track_read_storage()
                    .expect("read tracking must be enabled");
                let inner = CountingHybridService::default();
                let calls = inner.calls();
                let mut service = public_health_layer_with_tracker(Arc::clone(&object_traffic_health))
                    .await
                    .layer(inner);

                let response = service
                    .call(
                        Request::builder()
                            .method(Method::GET)
                            .uri(HEALTH_READY_PATH)
                            .body(Full::<Bytes>::from(Bytes::new()))
                            .expect("canonical readiness request"),
                    )
                    .await
                    .expect("canonical readiness response");
                assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
                let body = BodyExt::collect(response.into_body())
                    .await
                    .expect("readiness body")
                    .to_bytes();
                let payload: serde_json::Value = serde_json::from_slice(&body).expect("readiness JSON");
                assert_eq!(payload["ready"], false);
                assert_eq!(payload["degradedReasons"], serde_json::json!(["object_read_stalled"]));

                let response = service
                    .call(
                        Request::builder()
                            .method(Method::HEAD)
                            .uri(MINIO_HEALTH_READY_PATH)
                            .body(Full::<Bytes>::from(Bytes::new()))
                            .expect("MinIO readiness request"),
                    )
                    .await
                    .expect("MinIO readiness response");
                assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
                assert!(
                    BodyExt::collect(response.into_body())
                        .await
                        .expect("HEAD body")
                        .to_bytes()
                        .is_empty()
                );

                let response = service
                    .call(
                        Request::builder()
                            .method(Method::GET)
                            .uri(HEALTH_COMPAT_LIVE_PATH)
                            .body(Full::<Bytes>::from(Bytes::new()))
                            .expect("liveness request"),
                    )
                    .await
                    .expect("liveness response");
                assert_eq!(response.status(), StatusCode::OK);
                let body = BodyExt::collect(response.into_body())
                    .await
                    .expect("liveness body")
                    .to_bytes();
                let payload: serde_json::Value = serde_json::from_slice(&body).expect("liveness JSON");
                assert_eq!(payload["status"], "ok");
                assert!(payload.get("ready").is_none());
                assert!(payload.get("degradedReasons").is_none());
                assert_eq!(calls.load(Ordering::SeqCst), 0);

                let recorder = DebuggingRecorder::new();
                let _recorder = metrics::set_default_local_recorder(&recorder);
                drop(stalled);
                for (read_stall, write_stall) in [(true, false), (false, true), (false, false)] {
                    let read_stall = read_stall.then(|| object_traffic_health.track_read_storage().expect("read tracking"));
                    let write_stall = write_stall.then(|| object_traffic_health.track_write_storage().expect("write tracking"));
                    for (path, probe, stalled) in [
                        (MINIO_HEALTH_CLUSTER_READ_PATH, "read", read_stall.is_some()),
                        (MINIO_HEALTH_CLUSTER_PATH, "write", write_stall.is_some()),
                    ] {
                        let response = service
                            .call(
                                Request::builder()
                                    .method(Method::HEAD)
                                    .uri(path)
                                    .body(Full::<Bytes>::from(Bytes::new()))
                                    .expect("cluster probe"),
                            )
                            .await
                            .expect("cluster health response");
                        let status = if stalled {
                            StatusCode::SERVICE_UNAVAILABLE
                        } else {
                            StatusCode::OK
                        };
                        assert_eq!(response.status(), status, "{path}");
                        let gauge = recorder
                            .snapshotter()
                            .snapshot()
                            .into_vec()
                            .into_iter()
                            .find_map(|(key, _, _, value)| {
                                (key.key().name() == "rustfs_cluster_health_ready"
                                    && key
                                        .key()
                                        .labels()
                                        .any(|label| label.key() == "probe" && label.value() == probe))
                                .then_some(value)
                            });
                        let ready = if stalled { 0.0 } else { 1.0 };
                        assert!(
                            matches!(gauge, Some(DebugValue::Gauge(value)) if value.into_inner() == ready),
                            "{path} returned {status}, cluster health gauge was {gauge:?}"
                        );
                    }
                }

                let response = service
                    .call(
                        Request::builder()
                            .method(Method::HEAD)
                            .uri(HEALTH_READY_PATH)
                            .body(Full::<Bytes>::from(Bytes::new()))
                            .expect("recovered readiness request"),
                    )
                    .await
                    .expect("recovered readiness response");
                assert_eq!(response.status(), StatusCode::OK);
                assert!(
                    BodyExt::collect(response.into_body())
                        .await
                        .expect("HEAD body")
                        .to_bytes()
                        .is_empty()
                );
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn public_health_endpoint_layer_handles_minio_health_cluster_before_inner_service() {
        async_with_vars([(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("true"))], async {
            let inner = CountingHybridService::default();
            let calls = inner.calls();
            let mut service = public_health_layer().layer(inner);

            let response = service
                .call(
                    Request::builder()
                        .method(Method::GET)
                        .uri(MINIO_HEALTH_CLUSTER_PATH)
                        .body(Full::<Bytes>::from(Bytes::new()))
                        .expect("request"),
                )
                .await
                .expect("health response");

            assert!(response.status() == StatusCode::OK || response.status() == StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn public_health_endpoint_layer_handles_minio_health_cluster_read_before_inner_service() {
        async_with_vars([(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("true"))], async {
            let inner = CountingHybridService::default();
            let calls = inner.calls();
            let mut service = public_health_layer().layer(inner);

            let response = service
                .call(
                    Request::builder()
                        .method(Method::GET)
                        .uri(MINIO_HEALTH_CLUSTER_READ_PATH)
                        .body(Full::<Bytes>::from(Bytes::new()))
                        .expect("request"),
                )
                .await
                .expect("health response");

            assert!(response.status() == StatusCode::OK || response.status() == StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn public_health_endpoint_layer_forwards_unknown_health_path_when_endpoint_disabled() {
        async_with_vars([(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("false"))], async {
            let inner = CountingHybridService::default();
            let calls = inner.calls();
            let mut service = public_health_layer().layer(inner);

            let response = service
                .call(
                    Request::builder()
                        .method(Method::GET)
                        .uri("/health/live")
                        .body(Full::<Bytes>::from(Bytes::new()))
                        .expect("request"),
                )
                .await
                .expect("inner response");

            assert_eq!(response.status(), StatusCode::IM_A_TEAPOT);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn public_health_endpoint_layer_forwards_minio_health_alias_when_endpoint_disabled() {
        async_with_vars([(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("false"))], async {
            let inner = CountingHybridService::default();
            let calls = inner.calls();
            let mut service = public_health_layer().layer(inner);

            let response = service
                .call(
                    Request::builder()
                        .method(Method::GET)
                        .uri(MINIO_HEALTH_LIVE_PATH)
                        .body(Full::<Bytes>::from(Bytes::new()))
                        .expect("request"),
                )
                .await
                .expect("inner response");

            assert_eq!(response.status(), StatusCode::IM_A_TEAPOT);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        })
        .await;
    }

    #[test]
    fn alias_busy_threshold_exceeded_requires_switch_and_positive_threshold() {
        with_var(rustfs_config::ENV_HEALTH_COMPAT_BUSY_CHECK_ENABLE, Some("true"), || {
            with_var(rustfs_config::ENV_HEALTH_COMPAT_BUSY_MAX_ACTIVE_REQUESTS, Some("2"), || {
                assert!(!alias_busy_threshold_exceeded(1));
                assert!(alias_busy_threshold_exceeded(2));
                assert!(alias_busy_threshold_exceeded(3));
            });
        });

        with_var(rustfs_config::ENV_HEALTH_COMPAT_BUSY_CHECK_ENABLE, Some("false"), || {
            with_var(rustfs_config::ENV_HEALTH_COMPAT_BUSY_MAX_ACTIVE_REQUESTS, Some("1"), || {
                assert!(!alias_busy_threshold_exceeded(100));
            });
        });
    }

    #[tokio::test]
    #[serial]
    async fn public_health_endpoint_layer_forwards_health_when_endpoint_disabled() {
        async_with_vars([(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("false"))], async {
            let inner = CountingHybridService::default();
            let calls = inner.calls();
            let mut service = public_health_layer().layer(inner);

            let response = service
                .call(
                    Request::builder()
                        .method(Method::GET)
                        .uri(HEALTH_PREFIX)
                        .body(Full::<Bytes>::from(Bytes::new()))
                        .expect("request"),
                )
                .await
                .expect("inner response");

            assert_eq!(response.status(), StatusCode::IM_A_TEAPOT);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        })
        .await;
    }

    #[tokio::test]
    async fn public_health_endpoint_layer_forwards_non_health_requests() {
        let inner = CountingHybridService::default();
        let calls = inner.calls();
        let mut service = public_health_layer().layer(inner);

        let response = service
            .call(
                Request::builder()
                    .method(Method::GET)
                    .uri("/bucket/object")
                    .body(Full::<Bytes>::from(Bytes::new()))
                    .expect("request"),
            )
            .await
            .expect("inner response");

        assert_eq!(response.status(), StatusCode::IM_A_TEAPOT);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn sts_query_route_match_requires_post_root_and_form_content_type() {
        let uri = Uri::from_static("/");
        let mut headers = HeaderMap::new();

        assert!(!is_sts_query_request(&Method::POST, &uri, &headers));

        headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        assert!(!is_sts_query_request(&Method::POST, &uri, &headers));

        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded; charset=utf-8"),
        );
        assert!(is_sts_query_request(&Method::POST, &uri, &headers));
        assert!(!is_sts_query_request(&Method::GET, &uri, &headers));
        assert!(!is_sts_query_request(&Method::POST, &Uri::from_static("/bucket"), &headers));
    }

    #[test]
    fn test_is_s3_path_excludes_admin_and_special_paths() {
        assert!(ConditionalCorsLayer::is_s3_path("/my-bucket/key"));
        assert!(ConditionalCorsLayer::is_s3_path("/"));
        assert!(!ConditionalCorsLayer::is_s3_path("/rustfs/admin/v3/info"));
        assert!(!ConditionalCorsLayer::is_s3_path("/minio/admin/v3/info"));
        assert!(!ConditionalCorsLayer::is_s3_path(&format!(
            "{}/config",
            crate::server::TABLE_CATALOG_PREFIX
        )));
        assert!(!ConditionalCorsLayer::is_s3_path("/_iceberg/v1/config"));
        assert!(ConditionalCorsLayer::is_s3_path("/minio/adminx/object"));
        assert!(!ConditionalCorsLayer::is_s3_path("/health"));
        assert!(!ConditionalCorsLayer::is_s3_path("/health/ready"));
    }

    #[test]
    fn test_generic_cors_layer_omits_headers_without_configured_origins() {
        let policy = GlobalCorsPolicy::parse(None);
        let mut req_headers = HeaderMap::new();
        req_headers.insert("origin", "https://example.com".parse().unwrap());

        let mut resp_headers = HeaderMap::new();
        policy.apply(req_headers.get(cors::standard::ORIGIN), &mut resp_headers);

        assert!(resp_headers.get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN).is_none());
        assert!(resp_headers.get(cors::response::ACCESS_CONTROL_ALLOW_CREDENTIALS).is_none());
        assert!(resp_headers.get(cors::response::ACCESS_CONTROL_ALLOW_METHODS).is_none());
        assert!(resp_headers.get(cors::response::ACCESS_CONTROL_ALLOW_HEADERS).is_none());
        assert!(resp_headers.get(cors::response::ACCESS_CONTROL_EXPOSE_HEADERS).is_none());
    }

    #[test]
    fn test_generic_cors_layer_respects_configured_origins() {
        let policy = GlobalCorsPolicy::parse(Some("https://allowed.com"));

        let mut req_headers = HeaderMap::new();
        req_headers.insert("origin", "https://denied.com".parse().unwrap());
        let mut resp_headers = HeaderMap::new();
        policy.apply(req_headers.get(cors::standard::ORIGIN), &mut resp_headers);
        assert!(resp_headers.get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN).is_none());

        let mut req_headers = HeaderMap::new();
        req_headers.insert("origin", "https://allowed.com".parse().unwrap());
        let mut resp_headers = HeaderMap::new();
        policy.apply(req_headers.get(cors::standard::ORIGIN), &mut resp_headers);
        assert_eq!(
            resp_headers.get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN).unwrap(),
            "https://allowed.com"
        );
        assert_eq!(resp_headers.get(cors::response::ACCESS_CONTROL_ALLOW_CREDENTIALS).unwrap(), "true");
        let exposed = resp_headers
            .get(cors::response::ACCESS_CONTROL_EXPOSE_HEADERS)
            .and_then(|value| value.to_str().ok())
            .expect("exposed response headers");
        assert!(exposed.split(',').any(|header| header.trim() == "x-request-id"));
        assert!(exposed.split(',').any(|header| header.trim() == "x-amz-request-id"));
        for express_header in [
            "x-amz-bucket-location-name",
            "x-amz-bucket-location-type",
            "x-amz-access-point-alias",
            "x-amz-object-size",
            "x-amz-checksum-crc32",
            "x-amz-checksum-crc64nvme",
            "x-amz-checksum-type",
            "x-amz-server-side-encryption",
        ] {
            assert!(
                exposed.split(',').any(|header| header.trim() == express_header),
                "missing exposed header {express_header} in {exposed}"
            );
        }
        assert!(
            !exposed
                .split(',')
                .any(|header| matches!(header.trim(), "x-amz-s3session-token" | "x-amz-security-token")),
            "session/security credential tokens must never be added to Access-Control-Expose-Headers: {exposed}"
        );
    }

    #[test]
    fn test_generic_cors_layer_wildcard_does_not_allow_credentials() {
        let policy = GlobalCorsPolicy::parse(Some("*"));

        let mut req_headers = HeaderMap::new();
        req_headers.insert("origin", "https://example.com".parse().unwrap());
        let mut resp_headers = HeaderMap::new();
        policy.apply(req_headers.get(cors::standard::ORIGIN), &mut resp_headers);

        assert_eq!(resp_headers.get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN).unwrap(), "*");
        assert!(resp_headers.get(cors::response::ACCESS_CONTROL_ALLOW_CREDENTIALS).is_none());
    }

    #[test]
    fn global_cors_policy_preserves_configuration_edge_cases() {
        for (config, origin, expected, credentials) in [
            (None, "https://allowed.example", None, false),
            (Some(""), "https://allowed.example", None, false),
            (Some(" \t "), "https://allowed.example", None, false),
            (Some(" * "), "https://allowed.example", Some("*"), false),
            (Some("*, https://allowed.example"), "https://denied.example", None, false),
            (Some("*, https://allowed.example"), "*", Some("*"), true),
            (Some(","), "", Some(""), true),
            (Some(","), "https://allowed.example", None, false),
            (Some(", https://allowed.example, "), "", Some(""), true),
            (
                Some(" https://allowed.example , https://other.example "),
                "https://other.example",
                Some("https://other.example"),
                true,
            ),
            (Some("https://Allowed.example"), "https://allowed.example", None, false),
            (
                Some("https://Allowed.example"),
                "https://Allowed.example",
                Some("https://Allowed.example"),
                true,
            ),
            (
                Some("https://bad\norigin, https://allowed.example"),
                "https://allowed.example",
                Some("https://allowed.example"),
                true,
            ),
        ] {
            let policy = GlobalCorsPolicy::parse(config);
            let origin = HeaderValue::from_str(origin).expect("test origin");
            let mut response = HeaderMap::new();
            policy.apply(Some(&origin), &mut response);
            assert_eq!(
                response
                    .get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN)
                    .and_then(|value| value.to_str().ok()),
                expected,
                "config={config:?}, origin={origin:?}"
            );
            assert_eq!(response.contains_key(cors::response::ACCESS_CONTROL_ALLOW_CREDENTIALS), credentials);
        }
        for config in [None, Some("*"), Some("https://allowed.example")] {
            let policy = GlobalCorsPolicy::parse(config);
            let mut response = HeaderMap::new();
            policy.apply(None, &mut response);
            assert!(response.is_empty());
            let opaque_origin = HeaderValue::from_bytes(&[0x80]).expect("opaque Origin");
            policy.apply(Some(&opaque_origin), &mut response);
            assert!(response.is_empty());
        }
    }

    #[tokio::test]
    async fn conditional_cors_reuses_policy_captured_when_layered() {
        let mut layer = ConditionalCorsLayer {
            management: false,
            cors_origins: Some("https://allowed.example".to_owned()),
            vh_domain_hosts: Arc::default(),
        };
        let mut service = layer.layer(CorsOkService);
        layer.cors_origins = Some("https://denied.example".to_owned());
        for _ in 0..3 {
            for (origin, allowed) in [("https://allowed.example", true), ("https://denied.example", false)] {
                let request = Request::builder()
                    .uri("/")
                    .header(cors::standard::ORIGIN, origin)
                    .body(())
                    .expect("CORS request");
                let response = service.call(request).await.expect("CORS response");
                assert_eq!(
                    response
                        .headers()
                        .get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN)
                        .and_then(|value| value.to_str().ok()),
                    allowed.then_some(origin)
                );
            }
        }
    }

    #[test]
    fn test_conditional_cors_layer_reads_env() {
        with_var(rustfs_config::ENV_CORS_ALLOWED_ORIGINS, Some("https://allowed.com"), || {
            let cors = ConditionalCorsLayer::new();
            assert_eq!(cors.cors_origins.as_deref(), Some("https://allowed.com"));
        });
    }

    #[derive(Clone)]
    struct CorsOkService;

    impl<B> Service<Request<B>> for CorsOkService {
        type Response = Response<Full<Bytes>>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: Request<B>) -> Self::Future {
            ready(Ok(Response::builder()
                .status(StatusCode::OK)
                .body(Full::default())
                .expect("response")))
        }
    }

    #[tokio::test]
    async fn management_cors_grants_only_explicit_origins_for_signed_requests() {
        let allowed = "https://console.example";
        let mut service = ConditionalCorsLayer {
            cors_origins: Some(format!("*, null, {allowed}, https://other.example:9443")),
            management: true,
            vh_domain_hosts: Arc::default(),
        }
        .layer(CorsOkService);
        for (origin, grant) in [
            (allowed, true),
            ("https://other.example:9443", true),
            ("https://other.example", false),
            ("https://console.example.invalid", false),
            ("null", false),
        ] {
            for method in [Method::OPTIONS, Method::GET] {
                let request = Request::builder()
                    .method(method)
                    .uri("/rustfs/admin/v5/apiCapabilities")
                    .header("origin", origin)
                    .header("access-control-request-method", "GET")
                    .header(
                        "access-control-request-headers",
                        "authorization,x-amz-date,x-amz-content-sha256,x-amz-security-token",
                    )
                    .body(())
                    .unwrap();
                let response = service.call(request).await.unwrap();
                let headers = response.headers();
                assert_eq!(
                    headers.get("access-control-allow-origin").and_then(|v| v.to_str().ok()),
                    grant.then_some(origin)
                );
                if grant {
                    let names = headers["access-control-allow-headers"].to_str().unwrap().to_ascii_lowercase();
                    for name in ["authorization", "x-amz-date", "x-amz-content-sha256", "x-amz-security-token"] {
                        assert!(names.split(", ").any(|entry| entry == name));
                    }
                    assert!(headers["access-control-allow-methods"].to_str().unwrap().contains("PATCH"));
                    assert!(!headers.contains_key("access-control-allow-credentials"));
                }
            }
        }
    }

    #[tokio::test]
    async fn conditional_cors_passthrough_without_origin() {
        let layer = ConditionalCorsLayer {
            management: false,
            cors_origins: Some("*".to_string()),
            vh_domain_hosts: Arc::default(),
        };
        let mut service = layer.layer(CorsOkService);
        let request = Request::builder()
            .method(Method::GET)
            .uri("/bucket/object")
            .body(())
            .expect("request");

        let response = service.call(request).await.expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN).is_none());
        assert_eq!(cors_vary_tokens(response.headers()), ["Origin"]);
    }

    #[tokio::test]
    async fn conditional_cors_applies_origin_headers() {
        let layer = ConditionalCorsLayer {
            management: false,
            cors_origins: Some("*".to_string()),
            vh_domain_hosts: Arc::default(),
        };
        let mut service = layer.layer(CorsOkService);
        let request = Request::builder()
            .method(Method::GET)
            .uri("/bucket/object")
            .header(cors::standard::ORIGIN, "https://example.com")
            .body(())
            .expect("request");

        let response = service.call(request).await.expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers().get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN).unwrap(), "*");
        assert_eq!(cors_vary_tokens(response.headers()), expected_cors_vary(false, true));
    }

    #[test]
    fn request_context_layer_populates_context_without_mutating_signed_headers() {
        let mut service = RequestContextLayer.layer(CaptureService);
        let request = Request::builder()
            .uri("/bucket/object")
            .header("x-request-id", "req-123")
            .body(())
            .expect("request");

        let request = service.call(request).into_inner().expect("service call should succeed");
        let context = request
            .extensions()
            .get::<RequestContext>()
            .expect("request context should be present");

        assert_eq!(context.request_id, "req-123");
        assert_eq!(context.x_amz_request_id, "req-123");
        assert!(context.trace_id.is_none());
        assert!(context.span_id.is_none());
        assert!(request.headers().get(AMZ_REQUEST_ID).is_none());
    }

    #[test]
    fn request_context_layer_does_not_mutate_upstream_s3_request_id() {
        let mut service = RequestContextLayer.layer(CaptureService);
        let request = Request::builder()
            .uri("/bucket/object")
            .header("x-request-id", "req-123")
            .header(AMZ_REQUEST_ID, "amz-456")
            .body(())
            .expect("request");

        let request = service.call(request).into_inner().expect("service call should succeed");
        let context = request
            .extensions()
            .get::<RequestContext>()
            .expect("request context should be present");

        assert_eq!(context.request_id, "req-123");
        assert_eq!(context.x_amz_request_id, "amz-456");
        assert_eq!(request.headers().get(AMZ_REQUEST_ID).unwrap(), "amz-456");
    }

    #[test]
    fn request_context_layer_extracts_trace_context_from_traceparent_header() {
        global::set_text_map_propagator(TraceContextPropagator::new());

        let mut service = RequestContextLayer.layer(CaptureService);
        let request = Request::builder()
            .uri("/bucket/object")
            .header("x-request-id", "req-trace-123")
            .header("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
            .body(())
            .expect("request");

        let request = service.call(request).into_inner().expect("service call should succeed");
        let context = request
            .extensions()
            .get::<RequestContext>()
            .expect("request context should be present");

        assert_eq!(context.request_id, "req-trace-123");
        assert_eq!(context.trace_id.as_deref(), Some("4bf92f3577b34da6a3ce929d0e0e4736"));
        assert_eq!(context.span_id.as_deref(), Some("00f067aa0ba902b7"));
    }

    #[tokio::test]
    async fn test_resolve_s3_options_cors_headers_no_headers_without_match() {
        let mut req_headers = HeaderMap::new();
        req_headers.insert("origin", "https://example.com".parse().unwrap());
        req_headers.insert("access-control-request-method", "GET".parse().unwrap());

        let headers = resolve_s3_options_cors_headers("bbb", &cors::CorsRequest::from_headers(&req_headers)).await;
        assert!(headers.is_none());
    }

    #[test]
    fn test_apply_bucket_cors_result_clears_existing_cors_headers_with_empty_result() {
        let mut response_headers = HeaderMap::new();
        response_headers.insert(
            cors::response::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("https://foo.example"),
        );
        response_headers.insert(
            cors::response::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("GET, POST, PUT, DELETE, OPTIONS, HEAD"),
        );
        response_headers.insert(cors::response::ACCESS_CONTROL_ALLOW_HEADERS, HeaderValue::from_static("*"));
        response_headers.insert(cors::response::ACCESS_CONTROL_EXPOSE_HEADERS, HeaderValue::from_static("etag"));
        response_headers.insert(cors::response::ACCESS_CONTROL_ALLOW_CREDENTIALS, HeaderValue::from_static("true"));
        response_headers.insert(cors::response::ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("3600"));

        let bucket_cors_headers = HeaderMap::new();
        apply_bucket_cors_result(&mut response_headers, &bucket_cors_headers);

        assert!(response_headers.get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN).is_none());
        assert!(response_headers.get(cors::response::ACCESS_CONTROL_ALLOW_METHODS).is_none());
        assert!(response_headers.get(cors::response::ACCESS_CONTROL_ALLOW_HEADERS).is_none());
        assert!(response_headers.get(cors::response::ACCESS_CONTROL_EXPOSE_HEADERS).is_none());
        assert!(
            response_headers
                .get(cors::response::ACCESS_CONTROL_ALLOW_CREDENTIALS)
                .is_none()
        );
        assert!(response_headers.get(cors::response::ACCESS_CONTROL_MAX_AGE).is_none());
    }

    #[test]
    fn test_apply_bucket_cors_result_replaces_existing_cors_headers() {
        let mut response_headers = HeaderMap::new();
        response_headers.insert(
            cors::response::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("https://foo.example"),
        );
        response_headers.insert(
            cors::response::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("GET, POST, PUT, DELETE, OPTIONS, HEAD"),
        );

        let mut bucket_cors_headers = HeaderMap::new();
        bucket_cors_headers.insert(
            cors::response::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("https://allowed.example"),
        );
        bucket_cors_headers.insert(cors::response::ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static("GET"));

        apply_bucket_cors_result(&mut response_headers, &bucket_cors_headers);

        assert_eq!(
            response_headers.get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN).unwrap(),
            "https://allowed.example"
        );
        assert_eq!(response_headers.get(cors::response::ACCESS_CONTROL_ALLOW_METHODS).unwrap(), "GET");
    }

    #[derive(Clone)]
    struct StatusService {
        status: StatusCode,
    }

    impl StatusService {
        fn new(status: StatusCode) -> Self {
            Self { status }
        }
    }

    impl<B> Service<Request<B>> for StatusService {
        type Response = Response<Full<Bytes>>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: Request<B>) -> Self::Future {
            ready(Ok(Response::builder()
                .status(self.status)
                .body(Full::from(Bytes::new()))
                .expect("response")))
        }
    }

    #[derive(Clone, Default)]
    struct SharedWriter {
        buffer: Arc<Mutex<Vec<u8>>>,
    }

    struct SharedWriterGuard {
        buffer: Arc<Mutex<Vec<u8>>>,
    }

    impl Write for SharedWriterGuard {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.buffer.lock().expect("log buffer").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'writer> MakeWriter<'writer> for SharedWriter {
        type Writer = SharedWriterGuard;

        fn make_writer(&'writer self) -> Self::Writer {
            SharedWriterGuard {
                buffer: self.buffer.clone(),
            }
        }
    }

    #[test]
    fn request_log_context_classifies_statuses() {
        assert_eq!(RequestLogContext::result_label(StatusCode::OK), "success");
        assert_eq!(RequestLogContext::result_label(StatusCode::TEMPORARY_REDIRECT), "redirect");
        assert_eq!(RequestLogContext::result_label(StatusCode::BAD_REQUEST), "client_error");
        assert_eq!(RequestLogContext::result_label(StatusCode::INTERNAL_SERVER_ERROR), "server_error");
    }

    #[test]
    fn request_log_context_prefers_request_context_and_remote_addr_extensions() {
        let mut request = Request::builder()
            .method(Method::PUT)
            .uri("/bucket/object.txt")
            .body(())
            .expect("request");
        request.extensions_mut().insert(RequestContext {
            request_id: "req-ctx".to_string(),
            x_amz_request_id: "amz-ctx".to_string(),
            trace_id: Some("trace-123".to_string()),
            span_id: Some("span-456".to_string()),
            start_time: Instant::now(),
        });
        request
            .extensions_mut()
            .insert(RemoteAddr("127.0.0.1:9000".parse().expect("socket addr")));

        let context = RequestLogContext::from_request(&request);

        assert_eq!(context.request_id(), "req-ctx");
        assert_eq!(context.trace_id(), "trace-123");
        assert_eq!(context.span_id(), "span-456");
        assert_eq!(context.peer_addr(), "127.0.0.1:9000");
        assert_eq!(context.method.as_str(), "PUT");
        assert_eq!(context.redacted_uri(), "/bucket/object.txt");
    }

    #[test]
    fn request_log_context_redacts_object_zip_download_tokens() {
        let request = Request::builder()
            .method(Method::GET)
            .uri("/rustfs/admin/v3/object-zip-downloads/download-id.zip?token=secret-token&part=1")
            .body(())
            .expect("request");

        let context = RequestLogContext::from_request(&request);

        let uri = context.redacted_uri();
        assert_eq!(uri, "/rustfs/admin/v3/object-zip-downloads/download-id.zip?token=redacted&part=1");
        assert!(!uri.contains("secret-token"));
    }

    #[test]
    fn request_log_context_redacts_object_zip_download_tokens_for_minio_admin_prefix() {
        let request = Request::builder()
            .method(Method::GET)
            .uri("/minio/admin/v3/object-zip-downloads/download-id.zip?token=secret-token&part=1")
            .body(())
            .expect("request");

        let context = RequestLogContext::from_request(&request);

        let uri = context.redacted_uri();
        assert_eq!(uri, "/minio/admin/v3/object-zip-downloads/download-id.zip?token=redacted&part=1");
        assert!(!uri.contains("secret-token"));
    }

    #[test]
    fn redact_v5_browser_tokens_and_oauth_parameters() {
        for (path, key) in [
            ("/rustfs/admin/auth/v5/oidc/callback/default", "code"),
            ("/rustfs/admin/auth/v5/oidc/callback/default", "state"),
            ("/rustfs/admin/auth/v5/oidc/logout", "logout_token"),
            ("/rustfs/admin/auth/v5/oidc/backchannel-logout/default", "logout_token"),
            ("/rustfs/admin/media/v5/objectZipDownloads/example.zip", "token"),
        ] {
            let uri = format!("{path}?{key}=sensitive").parse().unwrap();
            assert_eq!(redact_sensitive_uri_query(&uri), format!("{path}?{key}=redacted"));
        }
    }

    #[test]
    fn request_log_context_redacts_oidc_callback_and_logout_query_secrets() {
        for (uri, expected) in [
            (
                "/rustfs/admin/v3/oidc/callback/default?code=secret-code&state=secret-state",
                "/rustfs/admin/v3/oidc/callback/default?code=redacted&state=redacted",
            ),
            (
                "/minio/admin/v3/oidc/callback/default?code=secret-code&state=secret-state",
                "/minio/admin/v3/oidc/callback/default?code=redacted&state=redacted",
            ),
            (
                "/rustfs/admin/v3/oidc/logout?logout_token=signed-logout-token",
                "/rustfs/admin/v3/oidc/logout?logout_token=redacted",
            ),
            (
                "/minio/admin/v3/oidc/backchannel-logout/default?logout_token=signed-logout-token",
                "/minio/admin/v3/oidc/backchannel-logout/default?logout_token=redacted",
            ),
        ] {
            let request = Request::builder().method(Method::GET).uri(uri).body(()).expect("request");
            let context = RequestLogContext::from_request(&request);
            let redacted = context.redacted_uri();
            assert_eq!(redacted, expected);
            assert!(!redacted.contains("secret-") && !redacted.contains("signed-logout-token"));
        }
    }

    #[test]
    fn request_log_context_redacts_prefixed_console_api_paths() {
        const CHILD_ENV: &str = "RUSTFS_TEST_PREFIXED_CONSOLE_API_REDACTION_CHILD";
        if std::env::var_os(CHILD_ENV).is_none() {
            let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
                .args(["request_log_context_redacts_prefixed_console_api_paths", "--nocapture"])
                .env(CHILD_ENV, "1")
                .env(rustfs_config::ENV_RUSTFS_CONSOLE_API_PREFIX, "/tools/rustfs/api")
                .env_remove(rustfs_config::ENV_RUSTFS_CONSOLE_PREFIX)
                .output()
                .expect("run isolated prefixed console API redaction test");
            assert!(
                output.status.success(),
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        crate::server::init_console_prefix().expect("console API prefix initializes");
        assert_eq!(crate::server::console_api_prefix(), Some("/tools/rustfs/api"));

        for (uri, expected) in [
            (
                "/tools/rustfs/api/rustfs/admin/v3/object-zip-downloads/download-id.zip?token=secret-token&part=1",
                "/tools/rustfs/api/rustfs/admin/v3/object-zip-downloads/download-id.zip?token=redacted&part=1",
            ),
            (
                "/tools/rustfs/api/minio/admin/v3/object-zip-downloads/download-id.zip?token=secret-token",
                "/tools/rustfs/api/minio/admin/v3/object-zip-downloads/download-id.zip?token=redacted",
            ),
            (
                "/tools/rustfs/api/rustfs/admin/v3/oidc/callback/default?code=secret-code&state=secret-state",
                "/tools/rustfs/api/rustfs/admin/v3/oidc/callback/default?code=redacted&state=redacted",
            ),
            (
                "/tools/rustfs/api/rustfs/admin/v3/oidc/logout?logout_token=signed-logout-token",
                "/tools/rustfs/api/rustfs/admin/v3/oidc/logout?logout_token=redacted",
            ),
            (
                "/tools/rustfs/api/rustfs/admin/v3/oidc/backchannel-logout/default?logout_token=signed-logout-token",
                "/tools/rustfs/api/rustfs/admin/v3/oidc/backchannel-logout/default?logout_token=redacted",
            ),
            (
                "/tools/rustfs/api/minio/admin/v3/oidc/backchannel-logout/default?logout_token=signed-logout-token",
                "/tools/rustfs/api/minio/admin/v3/oidc/backchannel-logout/default?logout_token=redacted",
            ),
            (
                "/tools/rustfs/api/rustfs/admin/v3/oidc/logout/?logout_token=signed-logout-token",
                "/tools/rustfs/api/rustfs/admin/v3/oidc/logout/?logout_token=redacted",
            ),
            (
                "/tools/rustfs/api/rustfs/admin/v3/oidc/logout/extra?logout_token=signed-logout-token&code=secret-code&state=secret-state",
                "/tools/rustfs/api/rustfs/admin/v3/oidc/logout/extra?logout_token=redacted&code=redacted&state=redacted",
            ),
            (
                "/tools/rustfs/api/rustfs/admin/v3/oidc/logoutish?logout_token=visible-token",
                "/tools/rustfs/api/rustfs/admin/v3/oidc/logoutish?logout_token=visible-token",
            ),
            (
                "/tools/rustfs/apix/rustfs/admin/v3/object-zip-downloads/download-id.zip?token=visible-token",
                "/tools/rustfs/apix/rustfs/admin/v3/object-zip-downloads/download-id.zip?token=visible-token",
            ),
            (
                "/tools/rustfs/api/rustfs/admin/v3/users?token=visible-token",
                "/tools/rustfs/api/rustfs/admin/v3/users?token=visible-token",
            ),
            (
                "/%74ools/rustfs/api/rustfs/admin/v3/oidc/callback/default?code=secret-code&state=secret-state",
                "/%74ools/rustfs/api/rustfs/admin/v3/oidc/callback/default?code=redacted&state=redacted",
            ),
            (
                "/tools/rustfs/api/%72ustfs/admin/v3/object-zip-downloads/download-id.zip?token=secret-token",
                "/tools/rustfs/api/%72ustfs/admin/v3/object-zip-downloads/download-id.zip?token=redacted",
            ),
        ] {
            let request = Request::builder().method(Method::GET).uri(uri).body(()).expect("request");
            let context = RequestLogContext::from_request(&request);
            let redacted = context.redacted_uri();
            assert_eq!(redacted, expected, "{uri}");
            assert!(!redacted.contains("secret-") && !redacted.contains("signed-logout-token"), "{redacted}");
        }
    }

    #[test]
    fn redact_sensitive_uri_query_redacts_encoded_console_api_paths() {
        for (uri, expected) in [
            (
                "/%74ools/rustfs/api/rustfs/admin/v3/oidc/callback/default?code=secret-code&state=secret-state",
                "/%74ools/rustfs/api/rustfs/admin/v3/oidc/callback/default?code=redacted&state=redacted",
            ),
            (
                "/tools%2Frustfs/api/rustfs/admin/v3/oidc/logout?logout_token=signed-logout-token",
                "/tools%2Frustfs/api/rustfs/admin/v3/oidc/logout?logout_token=redacted",
            ),
            (
                "/rustfs/admin/v3/oidc/logout%2F?logout_token=signed-logout-token",
                "/rustfs/admin/v3/oidc/logout%2F?logout_token=redacted",
            ),
            (
                "/tools/rustfs/api/%72ustfs/admin/v3/object-zip-downloads/download-id.zip?token=secret-token",
                "/tools/rustfs/api/%72ustfs/admin/v3/object-zip-downloads/download-id.zip?token=redacted",
            ),
            (
                "/tools/rustfs/api/bucket/%72ustfs/admin/v3/oidc/callback/default?code=visible-code",
                "/tools/rustfs/api/bucket/%72ustfs/admin/v3/oidc/callback/default?code=visible-code",
            ),
        ] {
            let uri: http::Uri = uri.parse().expect("uri");
            assert_eq!(redact_sensitive_uri_query_under(&uri, Some("/tools/rustfs/api")), expected, "{uri}");
        }
    }

    #[test]
    fn redact_sensitive_uri_query_preserves_oidc_named_params_outside_oidc_paths() {
        let uri: http::Uri = "/rustfs/admin/v3/users?code=not-oidc&state=visible".parse().expect("uri");

        assert_eq!(redact_sensitive_uri_query(&uri), "/rustfs/admin/v3/users?code=not-oidc&state=visible");
    }

    #[test]
    fn redact_sensitive_uri_query_preserves_non_zip_download_uris() {
        let uri: http::Uri = "/rustfs/admin/v3/users?token=not-a-download-token".parse().expect("uri");

        assert_eq!(redact_sensitive_uri_query(&uri), "/rustfs/admin/v3/users?token=not-a-download-token");
    }

    #[tokio::test(start_paused = true)]
    async fn request_logging_watchdog_cancels_dropped_futures() {
        for poll_request in [false, true] {
            for deadline_ready in [false, true] {
                let attempts = if deadline_ready { 32 } else { 1 };
                for attempt in 0..attempts {
                    let writer = SharedWriter::default();
                    let captured = writer.buffer.clone();
                    let _subscriber = tracing::subscriber::set_default(
                        tracing_subscriber::fmt()
                            .without_time()
                            .with_ansi(false)
                            .with_writer(writer)
                            .finish(),
                    );
                    assert!(tracing::enabled!(target: HTTP_SERVER_LOG_TARGET, Level::WARN));
                    let inner =
                        tower::service_fn(|_: HttpRequest<()>| std::future::pending::<Result<Response<()>, Infallible>>());
                    let mut service = RequestLoggingLayer.layer(inner);
                    let mut response = service.call(HttpRequest::new(()));
                    if poll_request {
                        assert!(futures::poll!(&mut response).is_pending());
                    }
                    tokio::task::yield_now().await;
                    if deadline_ready {
                        tokio::time::advance(HTTP_REQUEST_INFLIGHT_WARN_THRESHOLD).await;
                    }
                    drop(response);
                    tokio::time::advance(HTTP_REQUEST_INFLIGHT_WARN_THRESHOLD + Duration::from_millis(1)).await;
                    tokio::task::yield_now().await;

                    let output = String::from_utf8(captured.lock().expect("logs").clone()).expect("UTF-8 logs");
                    assert!(
                        !output.contains(HTTP_REQUEST_INFLIGHT_SLOW_EVENT),
                        "polled={poll_request}, deadline_ready={deadline_ready}, attempt={attempt}: {output}"
                    );
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn request_logging_watchdog_cancels_panicking_future() {
        let writer = SharedWriter::default();
        let captured = writer.buffer.clone();
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .without_time()
                .with_ansi(false)
                .with_writer(writer)
                .finish(),
        );
        assert!(tracing::enabled!(target: HTTP_SERVER_LOG_TARGET, Level::WARN));
        let inner = tower::service_fn(|_: HttpRequest<()>| {
            std::future::poll_fn(|_| -> Poll<Result<Response<()>, Infallible>> { panic!("test service panic") })
        });
        let mut service = RequestLoggingLayer.layer(inner);
        let mut response = service.call(HttpRequest::new(()));
        tokio::task::yield_now().await;
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            response.as_mut().poll(&mut Context::from_waker(std::task::Waker::noop()))
        }));
        assert!(panic.is_err());
        tokio::time::advance(HTTP_REQUEST_INFLIGHT_WARN_THRESHOLD + Duration::from_millis(1)).await;
        tokio::task::yield_now().await;

        let output = String::from_utf8(captured.lock().expect("logs").clone()).expect("UTF-8 logs");
        assert!(!output.contains(HTTP_REQUEST_INFLIGHT_SLOW_EVENT), "{output}");
        drop(response);
    }

    #[tokio::test(start_paused = true)]
    async fn request_logging_watchdog_cancels_completed_futures() {
        for fail_request in [false, true] {
            let writer = SharedWriter::default();
            let captured = writer.buffer.clone();
            let _subscriber = tracing::subscriber::set_default(
                tracing_subscriber::fmt()
                    .without_time()
                    .with_ansi(false)
                    .with_writer(writer)
                    .finish(),
            );
            assert!(tracing::enabled!(target: HTTP_SERVER_LOG_TARGET, Level::WARN));
            let inner = tower::service_fn(move |_: HttpRequest<()>| {
                std::future::ready(if fail_request {
                    Err(io::Error::other("test service failure"))
                } else {
                    Ok(Response::new(()))
                })
            });
            let mut service = RequestLoggingLayer.layer(inner);
            let mut response = service.call(HttpRequest::new(()));
            tokio::task::yield_now().await;
            let Poll::Ready(result) = futures::poll!(&mut response) else {
                panic!("service should complete immediately");
            };
            assert_eq!(result.is_err(), fail_request);
            // Retaining a completed future must not retain an active watchdog.
            tokio::time::advance(HTTP_REQUEST_INFLIGHT_WARN_THRESHOLD + Duration::from_millis(1)).await;
            tokio::task::yield_now().await;

            let output = String::from_utf8(captured.lock().expect("logs").clone()).expect("UTF-8 logs");
            assert!(!output.contains(HTTP_REQUEST_INFLIGHT_SLOW_EVENT), "{output}");
            let expected_event = if fail_request {
                HTTP_REQUEST_FAILED_EVENT
            } else {
                HTTP_REQUEST_COMPLETED_EVENT
            };
            assert_eq!(output.matches(expected_event).count(), 1, "{output}");
            drop(response);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn request_logging_watchdog_warns_once_for_pending_request() {
        let writer = SharedWriter::default();
        let captured = writer.buffer.clone();
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .without_time()
                .with_ansi(false)
                .with_writer(writer)
                .finish(),
        );
        assert!(tracing::enabled!(target: HTTP_SERVER_LOG_TARGET, Level::WARN));
        let inner = tower::service_fn(|_: HttpRequest<()>| std::future::pending::<Result<Response<()>, Infallible>>());
        let mut service = RequestLoggingLayer.layer(inner);
        let mut response = service.call(HttpRequest::new(()));
        assert!(futures::poll!(&mut response).is_pending());
        tokio::task::yield_now().await;
        tokio::time::advance(HTTP_REQUEST_INFLIGHT_WARN_THRESHOLD - Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert!(captured.lock().expect("logs").is_empty());

        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        let output = String::from_utf8(captured.lock().expect("logs").clone()).expect("UTF-8 logs");
        assert_eq!(output.matches(HTTP_REQUEST_INFLIGHT_SLOW_EVENT).count(), 1, "{output}");
        assert!(output.contains("response_pending"), "{output}");

        tokio::time::advance(HTTP_REQUEST_INFLIGHT_WARN_THRESHOLD).await;
        tokio::task::yield_now().await;
        let output = String::from_utf8(captured.lock().expect("logs").clone()).expect("UTF-8 logs");
        assert_eq!(output.matches(HTTP_REQUEST_INFLIGHT_SLOW_EVENT).count(), 1, "{output}");
        drop(response);
    }

    #[tokio::test(start_paused = true)]
    async fn request_logging_watchdog_preserves_span_and_survives_overlapping_completion() {
        let writer = SharedWriter::default();
        let captured = writer.buffer.clone();
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .without_time()
                .with_ansi(false)
                .with_writer(writer)
                .finish(),
        );
        let inner = tower::service_fn(|req: HttpRequest<()>| {
            let path = req.uri().path().to_owned();
            async move {
                if path == "/first" {
                    tokio::time::sleep(HTTP_REQUEST_INFLIGHT_WARN_THRESHOLD + Duration::from_secs(1)).await;
                } else {
                    std::future::pending::<()>().await;
                }
                Ok::<_, Infallible>(Response::new(()))
            }
        });
        let mut service = RequestLoggingLayer.layer(inner);
        let mut first = {
            let span = tracing::warn_span!("parent_http_span", req_tag = "alpha");
            let _enter = span.enter();
            service.call(HttpRequest::builder().uri("/first").body(()).expect("req"))
        };
        assert!(futures::poll!(&mut first).is_pending());
        tokio::task::yield_now().await;

        tokio::time::advance(HTTP_REQUEST_INFLIGHT_WARN_THRESHOLD).await;
        tokio::task::yield_now().await;
        let output = String::from_utf8(captured.lock().expect("logs").clone()).expect("UTF-8 logs");
        assert_eq!(output.matches(HTTP_REQUEST_INFLIGHT_SLOW_EVENT).count(), 1, "{output}");
        assert!(output.contains("parent_http_span"), "slow warning must retain span context: {output}");

        // Register a second request after the first warned, then let the first complete;
        // dropping the first guard must never cancel the second request's warning.
        let mut second = service.call(HttpRequest::builder().uri("/second").body(()).expect("req"));
        assert!(futures::poll!(&mut second).is_pending());
        tokio::task::yield_now().await;

        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(futures::poll!(&mut first).is_ready());
        drop(first);

        tokio::time::advance(HTTP_REQUEST_INFLIGHT_WARN_THRESHOLD).await;
        tokio::task::yield_now().await;
        let output = String::from_utf8(captured.lock().expect("logs").clone()).expect("UTF-8 logs");
        assert_eq!(output.matches(HTTP_REQUEST_INFLIGHT_SLOW_EVENT).count(), 2, "{output}");
        assert!(output.contains("/second"), "{output}");
        drop(second);
    }

    #[tokio::test(start_paused = true)]
    async fn request_logging_watchdog_skips_entries_cancelled_after_batch_extraction() {
        let writer = SharedWriter::default();
        let captured = writer.buffer.clone();
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .without_time()
                .with_ansi(false)
                .with_writer(writer)
                .finish(),
        );
        assert!(tracing::enabled!(target: HTTP_SERVER_LOG_TARGET, Level::WARN));

        let shard = Arc::new(WatchdogShard::default());
        let deadline = tokio::time::Instant::now();
        let ctx_live = Arc::new(RequestLogContext::from_request(
            &HttpRequest::builder().uri("/still-pending").body(()).expect("req"),
        ));
        let ctx_cancelled = Arc::new(RequestLogContext::from_request(
            &HttpRequest::builder().uri("/completed-during-batch").body(()).expect("req"),
        ));
        let guard_live = {
            let key = (deadline, NEXT_WATCHDOG_ID.fetch_add(1, Ordering::Relaxed));
            shard.entries.lock().insert(
                key,
                WatchdogEntry {
                    context: Arc::clone(&ctx_live),
                    dispatch: tracing::dispatcher::get_default(Clone::clone),
                    span: tracing::Span::current(),
                },
            );
            InflightWatchdogGuard {
                shard: Arc::clone(&shard),
                context: Arc::clone(&ctx_live),
                key,
            }
        };
        let guard_cancelled = {
            let key = (deadline, NEXT_WATCHDOG_ID.fetch_add(1, Ordering::Relaxed));
            shard.entries.lock().insert(
                key,
                WatchdogEntry {
                    context: Arc::clone(&ctx_cancelled),
                    dispatch: tracing::dispatcher::get_default(Clone::clone),
                    span: tracing::Span::current(),
                },
            );
            InflightWatchdogGuard {
                shard: Arc::clone(&shard),
                context: Arc::clone(&ctx_cancelled),
                key,
            }
        };

        let (due, next_deadline) = pop_due_watchdog_entries(&shard, deadline);
        assert_eq!(due.len(), 2);
        assert!(next_deadline.is_none());

        drop(guard_cancelled);
        emit_due_watchdog_entries(due);

        let output = String::from_utf8(captured.lock().expect("logs").clone()).expect("UTF-8 logs");
        assert_eq!(output.matches(HTTP_REQUEST_INFLIGHT_SLOW_EVENT).count(), 1, "{output}");
        assert!(output.contains("/still-pending"), "{output}");
        assert!(!output.contains("/completed-during-batch"), "{output}");
        drop(guard_live);
    }

    #[tokio::test]
    async fn request_logging_bounds_s3_failure_bursts_without_losing_counts_or_leaking_queries() {
        use rustfs_io_metrics::s3_http_metrics::s3_http_metrics_snapshot;
        let count = || {
            s3_http_metrics_snapshot()
                .iter()
                .filter(|series| series.method == "CONNECT" && series.operation == "unknown" && series.outcome == "5xx")
                .map(|series| series.total)
                .sum::<u64>()
        };
        let before = count();
        let writer = SharedWriter::default();
        let captured = writer.buffer.clone();
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::WARN)
                .without_time()
                .with_ansi(false)
                .with_writer(writer)
                .finish(),
        );
        // A distinct status isolates this test's process-wide log window.
        let mut service = tower::ServiceBuilder::new()
            .layer(ExternalRequestContextLayer::default())
            .layer(RequestLoggingLayer)
            .service(StatusService::new(StatusCode::from_u16(599).expect("server error")));
        for _ in 0..10 {
            service
                .call(
                    Request::builder()
                        .method(Method::CONNECT)
                        .uri("/bucket/object?X-Amz-Signature=private-signature&X-Amz-Security-Token=private-session")
                        .body(())
                        .expect("request"),
                )
                .await
                .expect("response");
        }
        assert_eq!(count() - before, 10);
        let output = String::from_utf8(captured.lock().expect("logs").clone()).expect("UTF-8 logs");
        assert_eq!(output.matches("http_request_completed").count(), 1, "{output}");
        assert!(output.contains("/bucket/object"));
        assert!(!output.contains("private-"));
        assert!(!output.contains("X-Amz-"));
        for _ in 0..2 {
            service
                .call(
                    Request::builder()
                        .uri("/rustfs/admin/v3/info")
                        .body(())
                        .expect("admin request"),
                )
                .await
                .expect("admin response");
        }
        let output = String::from_utf8(captured.lock().expect("logs").clone()).expect("UTF-8 logs");
        assert_eq!(
            output.matches("http_request_completed").count(),
            3,
            "admin logging is not throttled: {output}"
        );
        assert_eq!(count() - before, 10);
    }

    #[tokio::test]
    async fn request_logging_layer_emits_single_completion_event_with_standard_fields() {
        let writer = SharedWriter::default();
        let captured = writer.buffer.clone();
        let subscriber = Registry::default().with(
            tracing_subscriber::fmt::layer()
                .without_time()
                .with_target(false)
                .with_level(false)
                .with_ansi(false)
                .with_writer(writer),
        );

        let _guard = tracing::subscriber::set_default(subscriber);

        let mut service = tower::ServiceBuilder::new()
            .layer(RequestContextLayer)
            .layer(RequestLoggingLayer)
            .service(StatusService::new(StatusCode::OK));

        let mut request: Request<Full<Bytes>> = Request::builder()
            .method(Method::GET)
            .uri("/bucket/object.txt")
            .header("x-request-id", "req-123")
            .body(Full::from(Bytes::new()))
            .expect("request");
        request
            .extensions_mut()
            .insert(RemoteAddr("127.0.0.1:9000".parse().expect("socket addr")));

        let response = service.call(request).await.expect("response");
        assert_eq!(response.status(), StatusCode::OK);

        let output = String::from_utf8(captured.lock().expect("captured logs").clone()).expect("utf8 logs");
        assert_eq!(output.matches("HTTP request completed").count(), 1, "{output}");
        assert!(output.contains("event"), "{output}");
        assert!(output.contains("http_request_completed"), "{output}");
        assert!(output.contains("component"), "{output}");
        assert!(output.contains("server"), "{output}");
        assert!(output.contains("subsystem"), "{output}");
        assert!(output.contains("http"), "{output}");
        assert!(output.contains("request_id"), "{output}");
        assert!(output.contains("req-123"), "{output}");
        assert!(output.contains("peer_addr"), "{output}");
        assert!(output.contains("127.0.0.1:9000"), "{output}");
        assert!(output.contains("method"), "{output}");
        assert!(output.contains("GET"), "{output}");
        assert!(output.contains("uri"), "{output}");
        assert!(output.contains("/bucket/object.txt"), "{output}");
        assert!(output.contains("status_code"), "{output}");
        assert!(output.contains("200"), "{output}");
        assert!(output.contains("result"), "{output}");
        assert!(output.contains("success"), "{output}");
        assert!(output.contains("duration_ms"), "{output}");
    }

    #[tokio::test]
    async fn xml_compat_layers_do_not_poll_large_or_unbounded_bodies() {
        struct UnpolledXmlBody(Option<u64>);
        impl From<Bytes> for UnpolledXmlBody {
            fn from(_: Bytes) -> Self {
                panic!("streaming bodies must not be rewritten")
            }
        }
        impl Body for UnpolledXmlBody {
            type Data = Bytes;
            type Error = Infallible;
            fn poll_frame(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Option<Result<http_body::Frame<Bytes>, Infallible>>> {
                panic!("compatibility layer must not consume the object stream")
            }
            fn size_hint(&self) -> http_body::SizeHint {
                let mut hint = http_body::SizeHint::new();
                if let Some(length) = self.0 {
                    hint.set_exact(length);
                }
                hint
            }
        }
        #[derive(Clone)]
        struct StreamingXmlResponse {
            length: Option<u64>,
            status: StatusCode,
        }
        impl Service<Request<()>> for StreamingXmlResponse {
            type Response = Response<HybridBody<UnpolledXmlBody, Empty<Bytes>>>;
            type Error = Infallible;
            type Future = Ready<Result<Self::Response, Self::Error>>;
            fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }
            fn call(&mut self, _: Request<()>) -> Self::Future {
                ready(Ok(Response::builder()
                    .status(self.status)
                    .header(http::header::CONTENT_TYPE, "application/xml")
                    .body(HybridBody::Rest {
                        rest_body: UnpolledXmlBody(self.length),
                    })
                    .expect("streaming response")))
            }
        }
        for length in [None, Some(MAX_XML_COMPAT_BODY_BYTES + 1)] {
            for (path, status) in [("/iceberg/v1/warehouse/namespaces/ns/tables/table", StatusCode::FORBIDDEN)] {
                let inner = StreamingXmlResponse { length, status };
                let request = Request::builder()
                    .method(Method::GET)
                    .uri(path)
                    .body(())
                    .expect("XML request");
                let response = IcebergRestErrorCompatLayer
                    .layer(inner)
                    .call(request)
                    .await
                    .expect("stream passed through");
                assert_eq!(response.status(), status);
                assert_eq!(response.headers()[http::header::CONTENT_TYPE], "application/xml");
            }
        }
    }

    struct CorsReadyService {
        ready: bool,
        calls: Arc<AtomicUsize>,
    }

    impl Service<Request<()>> for CorsReadyService {
        type Response = Response<Full<Bytes>>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.ready = true;
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: Request<()>) -> Self::Future {
            assert!(std::mem::take(&mut self.ready), "call must consume this instance's readiness");
            self.calls.fetch_add(1, Ordering::SeqCst);
            ready(Ok(Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(http::header::VARY, "Accept-Encoding")
                .header(http::header::ETAG, "original-etag")
                .body(Full::new(Bytes::from_static(b"original body")))
                .expect("inner response")))
        }
    }

    #[tokio::test]
    async fn conditional_cors_calls_the_ready_non_clone_service() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut service = ConditionalCorsLayer {
            management: false,
            cors_origins: Some("https://allowed.example".to_owned()),
            vh_domain_hosts: Arc::default(),
        }
        .layer(CorsReadyService {
            ready: false,
            calls: calls.clone(),
        });
        for (index, origin) in [None, Some("https://allowed.example"), None].into_iter().enumerate() {
            std::future::poll_fn(|cx| service.poll_ready(cx))
                .await
                .expect("inner readiness");
            let mut request = Request::builder().uri("/");
            if let Some(origin) = origin {
                request = request.header(cors::standard::ORIGIN, origin);
            }
            let future = service.call(request.body(()).expect("request"));
            assert_eq!(calls.load(Ordering::SeqCst), index + 1, "call forwards through the ready instance");
            let response = future.await.expect("response");
            assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
            assert_eq!(response.headers()[http::header::ETAG], "original-etag");
            let mut expected_vary = vec!["Accept-Encoding"];
            expected_vary.extend(expected_cors_vary(false, origin.is_some()));
            assert_eq!(cors_vary_tokens(response.headers()), expected_vary);
            assert_eq!(
                response
                    .headers()
                    .get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN)
                    .and_then(|v| v.to_str().ok()),
                origin
            );
            assert_eq!(response.into_body().collect().await.expect("body").to_bytes(), "original body");
        }
    }

    #[tokio::test]
    async fn conditional_cors_options_preserves_inner_readiness_without_calling_it() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut service = ConditionalCorsLayer {
            management: false,
            cors_origins: Some("https://allowed.example".to_owned()),
            vh_domain_hosts: Arc::default(),
        }
        .layer(CorsReadyService {
            ready: false,
            calls: calls.clone(),
        });
        std::future::poll_fn(|cx| service.poll_ready(cx))
            .await
            .expect("inner readiness");
        let request = Request::builder()
            .method(Method::OPTIONS)
            .uri("/")
            .header(cors::standard::ORIGIN, "https://allowed.example")
            .header(cors::request::ACCESS_CONTROL_REQUEST_METHOD, "GET")
            .body(())
            .expect("preflight request");
        let future = service.call(request);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let response = future.await.expect("preflight response");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(service.inner.ready, "synthesized preflight does not consume inner readiness");
        assert_eq!(cors_vary_tokens(response.headers()), expected_cors_vary(true, true));
        assert!(response.into_body().collect().await.expect("body").to_bytes().is_empty());
    }

    #[tokio::test]
    async fn conditional_cors_preserves_pending_response_and_transport_error() {
        for origin in [None, Some("https://allowed.example")] {
            for fail in [false, true] {
                let (sender, receiver) = tokio::sync::oneshot::channel::<Result<Response<Full<Bytes>>, io::Error>>();
                let mut receiver = Some(receiver);
                let inner = tower::service_fn(move |_: Request<()>| {
                    let receiver = receiver.take().expect("one inner call");
                    async move { receiver.await.expect("controlled response") }
                });
                let mut service = ConditionalCorsLayer {
                    management: false,
                    cors_origins: Some("https://allowed.example".to_owned()),
                    vh_domain_hosts: Arc::default(),
                }
                .layer(inner);
                std::future::poll_fn(|cx| service.poll_ready(cx))
                    .await
                    .expect("inner readiness");
                let mut request = Request::builder().uri("/");
                if let Some(origin) = origin {
                    request = request.header(cors::standard::ORIGIN, origin);
                }
                let mut future = Box::pin(service.call(request.body(()).expect("request")));
                assert!(futures::poll!(future.as_mut()).is_pending());
                let result = if fail {
                    Err(io::Error::new(io::ErrorKind::BrokenPipe, "controlled transport failure"))
                } else {
                    Ok(Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(http::header::ETAG, "pending-etag")
                        .header(http::header::VARY, "Accept-Encoding")
                        .body(Full::new(Bytes::from_static(b"pending body")))
                        .expect("inner response"))
                };
                sender.send(result).expect("response receiver alive");
                if fail {
                    let error = future.await.expect_err("transport error");
                    let error = error.downcast_ref::<io::Error>().expect("original error type");
                    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
                    assert_eq!(error.to_string(), "controlled transport failure");
                } else {
                    let response = future.await.expect("completed response");
                    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
                    assert_eq!(response.headers()[http::header::ETAG], "pending-etag");
                    let mut expected_vary = vec!["Accept-Encoding"];
                    expected_vary.extend(expected_cors_vary(false, origin.is_some()));
                    assert_eq!(cors_vary_tokens(response.headers()), expected_vary);
                    assert_eq!(
                        response
                            .headers()
                            .get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN)
                            .and_then(|v| v.to_str().ok()),
                        origin
                    );
                    assert_eq!(response.into_body().collect().await.expect("body").to_bytes(), "pending body");
                }
            }
        }
    }

    #[tokio::test]
    async fn conditional_cors_cancellation_drops_the_inner_future() {
        for origin in [None, Some("https://allowed.example")] {
            for poll_request in [false, true] {
                let (sender, receiver) = tokio::sync::oneshot::channel::<Response<Full<Bytes>>>();
                let mut receiver = Some(receiver);
                let inner = tower::service_fn(move |_: Request<()>| {
                    let receiver = receiver.take().expect("one inner call");
                    async move { Ok::<_, Infallible>(receiver.await.expect("controlled response")) }
                });
                let mut service = ConditionalCorsLayer {
                    management: false,
                    cors_origins: Some("https://allowed.example".to_owned()),
                    vh_domain_hosts: Arc::default(),
                }
                .layer(inner);
                std::future::poll_fn(|cx| service.poll_ready(cx))
                    .await
                    .expect("inner readiness");
                let mut request = Request::builder().uri("/");
                if let Some(origin) = origin {
                    request = request.header(cors::standard::ORIGIN, origin);
                }
                let mut future = Box::pin(service.call(request.body(()).expect("request")));
                if poll_request {
                    assert!(futures::poll!(future.as_mut()).is_pending());
                }
                drop(future);
                assert!(sender.is_closed(), "cancellation must release the inner receiver");
            }
        }
    }

    fn expected_cors_vary(preflight: bool, has_origin: bool) -> Vec<&'static str> {
        if preflight {
            vec![
                "Origin",
                "Access-Control-Request-Method",
                "Access-Control-Request-Headers",
                "Authorization",
                "Cookie",
                "X-Amz-Security-Token",
                "X-Amz-Content-Sha256",
            ]
        } else if has_origin {
            vec![
                "Origin",
                "Access-Control-Request-Method",
                "Authorization",
                "Cookie",
                "X-Amz-Security-Token",
                "X-Amz-Content-Sha256",
            ]
        } else {
            vec!["Origin"]
        }
    }

    fn cors_vary_tokens(headers: &HeaderMap) -> Vec<&str> {
        headers
            .get_all(cors::standard::VARY)
            .iter()
            .flat_map(|value| value.to_str().expect("valid Vary header").split(','))
            .map(str::trim)
            .collect()
    }

    #[tokio::test]
    async fn conditional_cors_varies_all_global_response_variants() {
        for config in [None, Some("*"), Some("https://allowed.example")] {
            for method in [Method::GET, Method::HEAD] {
                for origin in [
                    None,
                    Some(HeaderValue::from_static("https://allowed.example")),
                    Some(HeaderValue::from_static("https://denied.example")),
                    Some(HeaderValue::from_bytes(&[0x80]).expect("opaque origin")),
                ] {
                    for status in [
                        StatusCode::OK,
                        StatusCode::NOT_MODIFIED,
                        StatusCode::FORBIDDEN,
                        StatusCode::INTERNAL_SERVER_ERROR,
                    ] {
                        let inner = tower::service_fn(move |_: Request<()>| async move {
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(status)
                                    .header(http::header::VARY, "Accept-Encoding")
                                    .header(http::header::CACHE_CONTROL, "public, max-age=3600")
                                    .body(Full::<Bytes>::default())
                                    .expect("response"),
                            )
                        });
                        let mut service = ConditionalCorsLayer {
                            management: false,
                            cors_origins: config.map(str::to_owned),
                            vh_domain_hosts: Arc::default(),
                        }
                        .layer(inner);
                        let mut request = Request::builder().method(method.clone()).uri("/");
                        if let Some(origin) = &origin {
                            request = request.header(cors::standard::ORIGIN, origin.clone());
                        }
                        let response = service.call(request.body(()).expect("request")).await.expect("response");
                        assert_eq!(response.status(), status);
                        assert_eq!(response.headers()[http::header::CACHE_CONTROL], "public, max-age=3600");
                        let mut expected_vary = vec!["Accept-Encoding"];
                        expected_vary.extend(expected_cors_vary(false, origin.is_some()));
                        assert_eq!(cors_vary_tokens(response.headers()), expected_vary);
                        let valid_origin = origin.as_ref().and_then(|value| value.to_str().ok());
                        let expected_origin = match (config, valid_origin) {
                            (Some("*"), Some(_)) => Some("*"),
                            (Some(allowed), Some(origin)) if allowed == origin => Some(origin),
                            _ => None,
                        };
                        assert_eq!(
                            response
                                .headers()
                                .get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN)
                                .and_then(|value| value.to_str().ok()),
                            expected_origin,
                            "{method} {status} config={config:?}, origin={origin:?}"
                        );
                        assert_eq!(
                            response
                                .headers()
                                .contains_key(cors::response::ACCESS_CONTROL_ALLOW_CREDENTIALS),
                            expected_origin.is_some_and(|value| value != "*")
                        );
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn conditional_cors_preserves_existing_vary_fields_and_inner_grants() {
        for (existing_vary, needs_origin) in [
            (vec![], true),
            (vec!["Accept-Encoding"], true),
            (vec!["Accept-Encoding", "Accept-Language"], true),
            (vec!["Accept-Encoding, oRiGiN"], false),
            (vec!["X-Origin"], true),
            (vec!["*"], false),
            (vec!["Accept-Encoding", "*"], false),
        ] {
            for origin in [None, Some("https://allowed.example")] {
                let initial_vary: Vec<_> = existing_vary.iter().map(|value| HeaderValue::from_static(value)).collect();
                let retained_vary = initial_vary.clone();
                let inner = tower::service_fn(move |_: Request<()>| {
                    let mut response = Response::new(Full::<Bytes>::default());
                    for value in &retained_vary {
                        response.headers_mut().append(http::header::VARY, value.clone());
                    }
                    response.headers_mut().insert(
                        cors::response::ACCESS_CONTROL_ALLOW_ORIGIN,
                        HeaderValue::from_static("https://inner.example"),
                    );
                    ready(Ok::<_, Infallible>(response))
                });
                let mut service = ConditionalCorsLayer {
                    management: false,
                    cors_origins: Some("https://allowed.example".to_owned()),
                    vh_domain_hosts: Arc::default(),
                }
                .layer(inner);
                let mut request = Request::builder().uri("/bucket/object");
                if let Some(origin) = origin {
                    request = request.header(cors::standard::ORIGIN, origin);
                }
                let response = service.call(request.body(()).expect("request")).await.expect("response");
                assert_eq!(response.headers()[cors::response::ACCESS_CONTROL_ALLOW_ORIGIN], "https://inner.example");
                let expected_vary = if initial_vary.is_empty() {
                    vec![HeaderValue::from_str(&expected_cors_vary(false, origin.is_some()).join(", ")).expect("Vary fields")]
                } else {
                    let mut values = initial_vary;
                    if needs_origin {
                        values.push(HeaderValue::from_static("Origin"));
                    }
                    if origin.is_some() && !existing_vary.contains(&"*") {
                        values.extend(
                            expected_cors_vary(false, true)
                                .into_iter()
                                .skip(1)
                                .map(HeaderValue::from_static),
                        );
                    }
                    values
                };
                assert_eq!(
                    response
                        .headers()
                        .get_all(http::header::VARY)
                        .iter()
                        .cloned()
                        .collect::<Vec<_>>(),
                    expected_vary,
                    "existing Vary {existing_vary:?}, origin={origin:?}"
                );
            }
        }
    }

    async fn assert_preflight_error(response: Response<Full<Bytes>>, code: &str) {
        assert!(
            !response
                .headers()
                .keys()
                .any(|key| key.as_str().starts_with("access-control-"))
        );
        assert_eq!(response.headers()[http::header::CONTENT_TYPE], "application/xml");
        let expected_id = response.headers()["x-amz-request-id"]
            .to_str()
            .expect("request id")
            .to_owned();
        assert!(!expected_id.is_empty());
        let host_id = response.headers()["x-amz-id-2"].to_str().expect("host id").to_owned();
        let body = response.into_body().collect().await.expect("body").to_bytes();
        let xml = std::str::from_utf8(&body).expect("XML");
        assert!(xml.contains(&format!("<Code>{code}</Code>")));
        assert!(xml.contains(&format!("<RequestId>{expected_id}</RequestId>")));
        assert!(xml.contains(&format!("<HostId>{host_id}</HostId>")));
    }

    #[tokio::test]
    async fn malformed_s3_preflights_cannot_use_the_global_cors_fallback() {
        let mut service = ConditionalCorsLayer {
            management: false,
            cors_origins: Some("*".to_owned()),
            vh_domain_hosts: Arc::default(),
        }
        .layer(CorsOkService);
        let origin = "https://allowed.example";
        let method = cors::request::ACCESS_CONTROL_REQUEST_METHOD;
        let headers = cors::request::ACCESS_CONTROL_REQUEST_HEADERS;
        let long_origin = "a".repeat(2049);
        for (first_origin, extra) in [
            (origin, Some(("origin", HeaderValue::from_static(origin)))),
            (origin, Some((method, HeaderValue::from_static("PUT")))),
            (origin, Some((headers, HeaderValue::from_bytes(&[0xff]).expect("opaque header")))),
            (origin, Some((headers, HeaderValue::from_static("x-one,,x-two")))),
            ("", None),
            ("https://a.example https://b.example", None),
            (long_origin.as_str(), None),
        ] {
            let mut request = Request::builder()
                .method(Method::OPTIONS)
                .uri("/bucket/key")
                .header("origin", first_origin)
                .header(method, "PUT");
            if let Some((name, value)) = extra {
                request = request.header(name, value);
            }
            let mut request = request.body(()).expect("request");
            let context = RequestContext::from_external_headers(request.headers());
            let expected_id = context.request_id.clone();
            request.extensions_mut().insert(context);
            let response = service.call(request).await.expect("response");
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            assert_eq!(cors_vary_tokens(response.headers()), expected_cors_vary(true, true));
            assert_eq!(response.headers()["x-amz-request-id"], expected_id);
            assert_preflight_error(response, "AccessForbidden").await;
        }
    }

    #[tokio::test]
    async fn conditional_cors_varies_preflight_success_and_invalid_requests() {
        for path in ["/", "/bucket/object"] {
            for config in [None, Some("*"), Some("https://allowed.example")] {
                for origin in [
                    None,
                    Some(HeaderValue::from_static("https://allowed.example")),
                    Some(HeaderValue::from_static("https://denied.example")),
                    Some(HeaderValue::from_bytes(&[0x80]).expect("opaque origin")),
                ] {
                    for requested_method in [None, Some("GET")] {
                        let mut service = ConditionalCorsLayer {
                            management: false,
                            cors_origins: config.map(str::to_owned),
                            vh_domain_hosts: Arc::default(),
                        }
                        .layer(CorsOkService);
                        let mut request = Request::builder().method(Method::OPTIONS).uri(path);
                        if let Some(origin) = &origin {
                            request = request.header(cors::standard::ORIGIN, origin.clone());
                        }
                        if let Some(method) = requested_method {
                            request = request.header(cors::request::ACCESS_CONTROL_REQUEST_METHOD, method);
                        }
                        let response = service.call(request.body(()).expect("request")).await.expect("response");
                        assert_eq!(
                            response.status(),
                            if origin.is_none() || requested_method.is_none() {
                                StatusCode::BAD_REQUEST
                            } else if origin.as_ref().is_some_and(|value| value.to_str().is_err()) {
                                StatusCode::FORBIDDEN
                            } else {
                                StatusCode::OK
                            }
                        );
                        assert_eq!(cors_vary_tokens(response.headers()), expected_cors_vary(true, true));
                        if origin.is_none() || requested_method.is_none() {
                            assert_preflight_error(response, "BadRequest").await;
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn conditional_cors_bucket_result_preserves_unrelated_cache_selectors() {
        let mut response = HeaderMap::new();
        response.append(http::header::VARY, HeaderValue::from_static("Accept-Encoding"));
        response.append(http::header::VARY, HeaderValue::from_static("Accept-Language"));
        response.insert(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
        response.insert(cors::response::ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("3600"));
        let mut bucket_result = HeaderMap::new();
        bucket_result.insert(http::header::VARY, HeaderValue::from_static("Origin"));
        bucket_result.insert(
            cors::response::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("https://allowed.example"),
        );

        apply_bucket_cors_result(&mut response, &bucket_result);

        assert_eq!(cors_vary_tokens(&response), ["Accept-Encoding", "Accept-Language", "Origin"]);
        assert_eq!(response[cors::response::ACCESS_CONTROL_ALLOW_ORIGIN], "https://allowed.example");
        assert!(!response.contains_key(cors::response::ACCESS_CONTROL_MAX_AGE));

        apply_bucket_cors_result(&mut response, &HeaderMap::new());

        assert_eq!(cors_vary_tokens(&response), ["Accept-Encoding", "Accept-Language", "Origin"]);
        assert!(!response.contains_key(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN));
    }

    #[tokio::test]
    async fn conditional_cors_varies_generic_responses_with_and_without_global_policy() {
        for config in [None, Some("*"), Some("https://allowed.example")] {
            for origin in [None, Some("https://allowed.example"), Some("https://denied.example")] {
                let mut service = ConditionalCorsLayer {
                    management: false,
                    cors_origins: config.map(str::to_owned),
                    vh_domain_hosts: Arc::default(),
                }
                .layer(CorsOkService);
                let mut request = Request::builder().uri("/health/ready");
                if let Some(origin) = origin {
                    request = request.header(cors::standard::ORIGIN, origin);
                }
                let response = service.call(request.body(()).expect("request")).await.expect("response");
                assert_eq!(cors_vary_tokens(response.headers()), expected_cors_vary(false, origin.is_some()));
            }
        }
    }

    #[tokio::test]
    async fn conditional_cors_varies_reserved_website_paths_without_s3_domains() {
        for path in ["/favicon.ico", "/health", "/rustfs/admin/v3/info"] {
            for host in [
                "bucket.website.example",
                "bucket.website.example.",
                "website.example",
                "bucket.other.example",
            ] {
                for config in [None, Some("*")] {
                    for origin in [None, Some("https://allowed.example")] {
                        let inner = tower::service_fn(|request: Request<()>| async move {
                            let mut response = Response::new(Full::<Bytes>::default());
                            if let Some(origin) = request.headers().get(cors::standard::ORIGIN) {
                                response
                                    .headers_mut()
                                    .insert(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone());
                            }
                            Ok::<_, Infallible>(response)
                        });
                        let mut service = ConditionalCorsLayer {
                            management: false,
                            cors_origins: config.map(str::to_owned),
                            vh_domain_hosts: Arc::default(),
                        }
                        .layer(inner);
                        let mut request = Request::builder().uri(path).header(http::header::HOST, host);
                        if let Some(origin) = origin {
                            request = request.header(cors::standard::ORIGIN, origin);
                        }
                        let response = service.call(request.body(()).expect("request")).await.expect("response");
                        assert_eq!(
                            response
                                .headers()
                                .get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN)
                                .and_then(|value| value.to_str().ok()),
                            origin,
                            "{host}{path} must preserve the website handler's grant"
                        );
                        assert_eq!(
                            cors_vary_tokens(response.headers()),
                            expected_cors_vary(false, origin.is_some()),
                            "{host}{path}, origin={origin:?}"
                        );
                    }
                }
            }
        }
    }

    // These fixtures use canonical single-value fields. This checks Vary's
    // nominated-field matching, not freshness or a complete HTTP cache engine.
    fn cors_vary_allows_reuse(stored_request: &HeaderMap, stored_response: &HeaderMap, next_request: &HeaderMap) -> bool {
        cors_vary_tokens(stored_response)
            .into_iter()
            .all(|field| field != "*" && stored_request.get_all(field).iter().eq(next_request.get_all(field).iter()))
    }

    #[test]
    #[serial_test::serial]
    fn conditional_cors_cache_keys_separate_policy_input_variants() {
        crate::app::gating_test_env::run_large_stack_test("cors-cache-keys", || async {
            use crate::app::storage_api::bucket::{metadata::BUCKET_CORS_CONFIG, metadata_sys};
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

            async fn assert_pair(
                service: &mut ConditionalCorsService<CorsOkService>,
                bucket: &str,
                method: Method,
                requests: [HeaderMap; 2],
                grants: [(Option<&str>, bool); 2],
                can_reuse: bool,
            ) {
                let mut responses = Vec::new();
                for (headers, (allow_origin, allow_credentials)) in requests.iter().zip(grants) {
                    let mut request = Request::builder()
                        .method(method.clone())
                        .uri(format!("/{bucket}/object"))
                        .body(())
                        .expect("cache variant request");
                    *request.headers_mut() = headers.clone();
                    let response = service.call(request).await.expect("cache variant response");
                    assert_eq!(
                        response
                            .headers()
                            .get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN)
                            .and_then(|value| value.to_str().ok()),
                        allow_origin,
                        "{method}, request={headers:?}"
                    );
                    assert_eq!(
                        response
                            .headers()
                            .contains_key(cors::response::ACCESS_CONTROL_ALLOW_CREDENTIALS),
                        allow_credentials
                    );
                    assert!(cors_vary_allows_reuse(headers, response.headers(), headers));
                    responses.push(response.into_parts().0.headers);
                }
                for (stored, next) in [(0, 1), (1, 0)] {
                    assert_eq!(
                        cors_vary_allows_reuse(&requests[stored], &responses[stored], &requests[next]),
                        can_reuse,
                        "{method}, stored={:?}, next={:?}",
                        requests[stored],
                        requests[next]
                    );
                }
            }

            let store = crate::app::gating_test_env::shared_gating_ecstore().await;
            let suffix = uuid::Uuid::new_v4().simple().to_string();
            let owner = format!("cors-cache-owner-{suffix}");
            let wildcard = format!("cors-cache-wildcard-{suffix}");
            for (bucket, origin, allowed_header) in [(&owner, "https://app.example", "x-allowed"), (&wildcard, "*", "*")] {
                store
                    .make_bucket(bucket, &MakeBucketOptions::default())
                    .await
                    .expect("cache variant bucket");
                let xml = format!(
                    "<CORSConfiguration><CORSRule><AllowedOrigin>{origin}</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>HEAD</AllowedMethod><AllowedHeader>{allowed_header}</AllowedHeader></CORSRule></CORSConfiguration>"
                );
                metadata_sys::update(bucket, BUCKET_CORS_CONFIG, xml.into_bytes())
                    .await
                    .expect("persist cache variant CORS rule");
            }
            let mut service = ConditionalCorsLayer {
                management: false,
                cors_origins: Some("*".to_owned()),
                vh_domain_hosts: Arc::default(),
            }
            .layer(CorsOkService);
            let mut origin = HeaderMap::new();
            origin.insert(cors::standard::ORIGIN, HeaderValue::from_static("https://app.example"));
            let granted = (Some("https://app.example"), false);
            let denied = (None, false);

            for method in [Method::GET, Method::HEAD] {
                assert_pair(&mut service, &owner, method, [HeaderMap::new(), origin.clone()], [denied, granted], false).await;
            }
            for name in ["authorization", "cookie", "x-amz-security-token", "x-amz-content-sha256"] {
                for value in ["", "present"] {
                    let mut credentialed = origin.clone();
                    credentialed.insert(name, HeaderValue::from_static(value));
                    assert_pair(
                        &mut service,
                        &wildcard,
                        Method::GET,
                        [origin.clone(), credentialed],
                        [(Some("*"), false), (Some("https://app.example"), true)],
                        false,
                    )
                    .await;
                }
            }
            let mut get_override = origin.clone();
            get_override.insert(cors::request::ACCESS_CONTROL_REQUEST_METHOD, HeaderValue::from_static("GET"));
            let mut put_override = origin.clone();
            put_override.insert(cors::request::ACCESS_CONTROL_REQUEST_METHOD, HeaderValue::from_static("PUT"));
            for allowed in [origin.clone(), get_override.clone()] {
                assert_pair(
                    &mut service,
                    &owner,
                    Method::GET,
                    [allowed, put_override.clone()],
                    [granted, denied],
                    false,
                )
                .await;
            }
            let opaque = HeaderValue::from_bytes(&[0x80]).expect("opaque CORS selector");
            let mut invalid_method = origin.clone();
            invalid_method.insert(cors::request::ACCESS_CONTROL_REQUEST_METHOD, opaque.clone());
            for denied_preflight in [origin.clone(), put_override, invalid_method] {
                assert_pair(
                    &mut service,
                    &owner,
                    Method::OPTIONS,
                    [get_override.clone(), denied_preflight],
                    [granted, denied],
                    false,
                )
                .await;
            }
            let mut allowed_headers = get_override.clone();
            allowed_headers.insert(cors::request::ACCESS_CONTROL_REQUEST_HEADERS, HeaderValue::from_static("x-allowed"));
            let mut denied_headers = get_override.clone();
            denied_headers.insert(cors::request::ACCESS_CONTROL_REQUEST_HEADERS, HeaderValue::from_static("x-denied"));
            let mut blank_headers = get_override.clone();
            blank_headers.insert(cors::request::ACCESS_CONTROL_REQUEST_HEADERS, HeaderValue::from_static(""));
            let mut opaque_headers = get_override.clone();
            opaque_headers.insert(cors::request::ACCESS_CONTROL_REQUEST_HEADERS, opaque);
            for (left, right, right_grant) in [
                (get_override.clone(), allowed_headers.clone(), granted),
                (get_override.clone(), denied_headers.clone(), denied),
                (allowed_headers, denied_headers, denied),
                (get_override.clone(), blank_headers, granted),
                (get_override.clone(), opaque_headers, denied),
            ] {
                assert_pair(&mut service, &owner, Method::OPTIONS, [left, right], [granted, right_grant], false).await;
            }
            let mut no_origin_preflight = HeaderMap::new();
            no_origin_preflight.insert(cors::request::ACCESS_CONTROL_REQUEST_METHOD, HeaderValue::from_static("GET"));
            assert_pair(
                &mut service,
                &owner,
                Method::OPTIONS,
                [no_origin_preflight, get_override],
                [denied, granted],
                false,
            )
            .await;

            let mut originless_credentials = HeaderMap::new();
            originless_credentials.insert(http::header::COOKIE, HeaderValue::from_static("present"));
            assert_pair(
                &mut service,
                &wildcard,
                Method::GET,
                [HeaderMap::new(), originless_credentials],
                [denied, denied],
                true,
            )
            .await;
            let mut ignored_actual_headers = origin.clone();
            ignored_actual_headers.insert(cors::request::ACCESS_CONTROL_REQUEST_HEADERS, HeaderValue::from_static("x-denied"));
            assert_pair(
                &mut service,
                &owner,
                Method::GET,
                [origin, ignored_actual_headers],
                [granted, granted],
                true,
            )
            .await;
            let mut never_reusable = HeaderMap::new();
            never_reusable.insert(http::header::VARY, HeaderValue::from_static("*"));
            assert!(!cors_vary_allows_reuse(&HeaderMap::new(), &never_reusable, &HeaderMap::new()));
        });
    }

    #[test]
    #[serial_test::serial]
    fn conditional_cors_uses_the_host_bucket_with_real_distinct_bucket_configs() {
        crate::app::gating_test_env::run_large_stack_test("cors-bucket-authority", || async {
            use crate::app::storage_api::bucket::{metadata::BUCKET_CORS_CONFIG, metadata_sys};
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            let store = crate::app::gating_test_env::shared_gating_ecstore().await;
            let suffix = uuid::Uuid::new_v4().simple().to_string();
            let owner = format!("cors-owner-{suffix}");
            let other = format!("cors-other-{suffix}");
            let wildcard = format!("cors-wildcard-{suffix}");
            for (bucket, origin) in [
                (&owner, "https://owner.example"),
                (&other, "https://other.example"),
                (&wildcard, "*"),
            ] {
                store
                    .make_bucket(bucket, &MakeBucketOptions::default())
                    .await
                    .expect("CORS bucket");
                let allowed_header = if origin == "*" { "*" } else { "x-allowed" };
                let xml = format!(
                    "<CORSConfiguration><CORSRule><AllowedOrigin>{origin}</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>HEAD</AllowedMethod><AllowedHeader>{allowed_header}</AllowedHeader></CORSRule></CORSConfiguration>"
                );
                metadata_sys::update(bucket, BUCKET_CORS_CONFIG, xml.into_bytes())
                    .await
                    .expect("persist distinct bucket CORS rules");
            }
            let layer = ConditionalCorsLayer {
                management: false,
                cors_origins: Some("*".to_owned()),
                vh_domain_hosts: Arc::from(["s3.example".to_owned(), "website.example".to_owned()]),
            };
            let mut service = layer.layer(CorsOkService);
            for (uri, host, rule_origin) in [
                (format!("/{other}/q3.csv"), Some(format!("{owner}.s3.example")), "https://owner.example"),
                (
                    format!("/{other}/q3.csv"),
                    Some(format!("{owner}.website.example")),
                    "https://owner.example",
                ),
                (format!("http://{owner}.s3.example/{other}/q3.csv"), None, "https://owner.example"),
                ("/".to_owned(), Some(format!("{owner}.s3.example")), "https://owner.example"),
                (format!("/{owner}/{other}/q3.csv"), Some("s3.example".to_owned()), "https://owner.example"),
                (format!("/{wildcard}/q3.csv"), Some("s3.example".to_owned()), "*"),
                ("/q3.csv".to_owned(), Some(format!("{wildcard}.s3.example")), "*"),
            ] {
                for method in [Method::GET, Method::HEAD, Method::OPTIONS] {
                    for origin in [None, Some("https://owner.example"), Some("https://other.example")] {
                        let mut request = Request::builder().method(method.clone()).uri(&uri);
                        if let Some(origin) = origin {
                            request = request.header(cors::standard::ORIGIN, origin);
                        }
                        if let Some(host) = &host {
                            request = request.header(http::header::HOST, host);
                        }
                        if method == Method::OPTIONS {
                            request = request.header(cors::request::ACCESS_CONTROL_REQUEST_METHOD, "GET");
                        }
                        let response = service
                            .call(request.body(()).expect("CORS request"))
                            .await
                            .expect("CORS service");
                        let allowed = origin.is_some_and(|origin| rule_origin == "*" || origin == rule_origin);
                        assert_eq!(
                            response
                                .headers()
                                .get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN)
                                .and_then(|value| value.to_str().ok()),
                            if allowed { Some(rule_origin) } else { None },
                            "{method} {uri}: the object owner's CORS rule must be authoritative"
                        );
                        assert_eq!(
                            response.status(),
                            if method == Method::OPTIONS && origin.is_none() {
                                StatusCode::BAD_REQUEST
                            } else if method == Method::OPTIONS && !allowed {
                                StatusCode::FORBIDDEN
                            } else {
                                StatusCode::OK
                            }
                        );
                        assert_eq!(
                            cors_vary_tokens(response.headers()),
                            expected_cors_vary(method == Method::OPTIONS, origin.is_some()),
                            "{method} {uri}, origin={origin:?}"
                        );
                    }
                }
            }
            let opaque = HeaderValue::from_bytes(&[0x80]).expect("opaque header");
            let get = HeaderValue::from_static("GET");
            for (method, requested_method, requested_headers, allowed) in [
                (Method::PUT, Some(get.clone()), None, true),
                (Method::GET, Some(HeaderValue::from_static("PUT")), None, false),
                (Method::GET, Some(opaque.clone()), None, true),
                (Method::OPTIONS, Some(opaque.clone()), None, false),
                (Method::OPTIONS, Some(get.clone()), Some(HeaderValue::from_static("")), true),
                (Method::OPTIONS, Some(get.clone()), Some(opaque), false),
                (Method::OPTIONS, Some(get), Some(HeaderValue::from_static("x-denied")), false),
                (Method::GET, None, Some(HeaderValue::from_static("x-denied")), true),
            ] {
                let mut request = Request::builder()
                    .method(method.clone())
                    .uri(format!("/{owner}/q3.csv"))
                    .header(cors::standard::ORIGIN, "https://owner.example");
                if let Some(value) = requested_method {
                    request = request.header(cors::request::ACCESS_CONTROL_REQUEST_METHOD, value);
                }
                if let Some(value) = requested_headers {
                    request = request.header(cors::request::ACCESS_CONTROL_REQUEST_HEADERS, value);
                }
                let response = service.call(request.body(()).expect("CORS request")).await.expect("response");
                assert_eq!(
                    response
                        .headers()
                        .get(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN)
                        .and_then(|v| v.to_str().ok()),
                    allowed.then_some("https://owner.example")
                );
                assert_eq!(
                    response.status(),
                    if method == Method::OPTIONS && !allowed {
                        StatusCode::FORBIDDEN
                    } else {
                        StatusCode::OK
                    }
                );
                assert!(!response.headers().contains_key(cors::response::ACCESS_CONTROL_ALLOW_HEADERS));
            }
            for credential_header in ["authorization", "cookie", "x-amz-security-token", "x-amz-content-sha256"] {
                let request = Request::builder()
                    .uri(format!("/{wildcard}/q3.csv"))
                    .header(cors::standard::ORIGIN, "https://credentialed.example")
                    .header(credential_header, "")
                    .body(())
                    .expect("credential-presence request");
                let response = service.call(request).await.expect("response");
                assert_eq!(
                    response.headers()[cors::response::ACCESS_CONTROL_ALLOW_ORIGIN],
                    "https://credentialed.example"
                );
                assert_eq!(response.headers()[cors::response::ACCESS_CONTROL_ALLOW_CREDENTIALS], "true");
            }
            let request = Request::builder()
                .method(Method::OPTIONS)
                .uri(format!("/{wildcard}/q3.csv"))
                .header(cors::standard::ORIGIN, "https://credentialed.example")
                .header(cors::request::ACCESS_CONTROL_REQUEST_METHOD, "GET")
                .header(cors::request::ACCESS_CONTROL_REQUEST_HEADERS, "x-amz-content-sha256")
                .header(http::header::AUTHORIZATION, "AWS4-HMAC-SHA256 test")
                .body(())
                .expect("credentialed preflight");
            let response = service.call(request).await.expect("credentialed CORS response");
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers()[cors::response::ACCESS_CONTROL_ALLOW_ORIGIN],
                "https://credentialed.example"
            );
            assert_eq!(response.headers()[cors::response::ACCESS_CONTROL_ALLOW_CREDENTIALS], "true");
            assert_eq!(response.headers()[cors::response::ACCESS_CONTROL_ALLOW_HEADERS], "x-amz-content-sha256");
            assert_eq!(cors_vary_tokens(response.headers()), expected_cors_vary(true, true));
        });
    }

    #[tokio::test]
    async fn request_logging_layer_uses_request_context_trace_fields() {
        let writer = SharedWriter::default();
        let captured = writer.buffer.clone();
        let subscriber = Registry::default().with(
            tracing_subscriber::fmt::layer()
                .without_time()
                .with_target(false)
                .with_level(false)
                .with_ansi(false)
                .with_writer(writer),
        );

        let _guard = tracing::subscriber::set_default(subscriber);

        let mut service = RequestLoggingLayer.layer(StatusService::new(StatusCode::INTERNAL_SERVER_ERROR));

        let mut request = Request::builder()
            .method(Method::GET)
            .uri("/bucket/object.txt")
            .body(())
            .expect("request");
        request.extensions_mut().insert(RequestContext {
            request_id: "req-ctx".to_string(),
            x_amz_request_id: "amz-ctx".to_string(),
            trace_id: Some("trace-ctx".to_string()),
            span_id: Some("span-ctx".to_string()),
            start_time: Instant::now(),
        });
        request
            .extensions_mut()
            .insert(RemoteAddr("127.0.0.1:9000".parse().expect("socket addr")));

        let response = service.call(request).await.expect("response");
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

        let output = String::from_utf8(captured.lock().expect("captured logs").clone()).expect("utf8 logs");
        assert!(output.contains("http_request_completed"), "{output}");
        assert!(output.contains("req-ctx"), "{output}");
        assert!(output.contains("trace-ctx"), "{output}");
        assert!(output.contains("span-ctx"), "{output}");
        assert!(output.contains("500"), "{output}");
        assert!(output.contains("server_error"), "{output}");
    }

    #[tokio::test]
    async fn request_logging_layer_logs_503_error_code_cause_and_subcause() {
        let writer = SharedWriter::default();
        let captured = writer.buffer.clone();
        let subscriber = Registry::default().with(
            tracing_subscriber::fmt::layer()
                .without_time()
                .with_target(false)
                .with_level(false)
                .with_ansi(false)
                .with_writer(writer),
        );

        let _guard = tracing::subscriber::set_default(subscriber);

        let inner = tower::service_fn(|_req: Request<()>| async {
            rustfs_io_metrics::s3_http_metrics::observe_s3_http_503_subcause(|| "namespace_lock_timeout");
            let mut resp = Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .header("x-rustfs-error-cause", "namespace_lock_timeout")
                .body(Full::new(Bytes::new()))
                .expect("503 response");
            let resolution = rustfs_gateway::resolve(
                rustfs_gateway::ErrorContext::ordinary(rustfs_gateway::HandlerError::new(
                    rustfs_gateway_types::ErrorCode::SERVICE_UNAVAILABLE,
                    "lock timeout",
                ))
                .expect("valid error context"),
                rustfs_gateway::ResponseKind::Other,
            );
            resp.extensions_mut().insert(rustfs_gateway::S3Error::from(resolution));
            Ok::<_, Infallible>(resp)
        });
        let mut service = ExternalRequestContextLayer::new(false).layer(RequestLoggingLayer.layer(inner));

        let request = Request::builder()
            .method(Method::PUT)
            .uri("/bucket/chunks/0001/obj")
            .body(())
            .expect("request");

        let response = service.call(request).await.expect("response");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[&S3_503_SUBCAUSE_HEADER], "namespace_lock_timeout");

        let output = String::from_utf8(captured.lock().expect("captured logs").clone()).expect("utf8 logs");
        assert!(output.contains("http_request_completed"), "{output}");
        assert!(output.contains("error_code=\"ServiceUnavailable\""), "{output}");
        assert!(output.contains("error_cause=\"namespace_lock_timeout\""), "{output}");
        assert!(output.contains("subcause_503=\"namespace_lock_timeout\""), "{output}");
    }
}
