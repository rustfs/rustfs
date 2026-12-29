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

use crate::admin::runtime_sources::{current_federated_identity_service, default_admin_usecase};
use crate::admin::storage_api::access::RequestContext;
use crate::license::has_valid_license_for;
use crate::server::has_path_prefix;
use crate::server::rate_limit::{
    LABEL_RATE_LIMIT_DIMENSION, LABEL_RATE_LIMIT_SCOPE, METRIC_HTTP_SERVER_REQUESTS_RATE_LIMITED_TOTAL,
    RATE_LIMIT_DIMENSION_CLIENT_IP, RATE_LIMIT_SCOPE_CONSOLE, RateLimitDecision, RateLimitQuota, RateLimiter,
    apply_throttle_headers, client_ip,
};
use crate::server::{
    APPLE_TOUCH_ICON_PATH, APPLE_TOUCH_ICON_PRECOMPOSED_PATH, FAVICON_PATH, HEALTH_COMPAT_LIVE_PATH, HEALTH_PREFIX,
    HEALTH_READY_PATH, HeaderMapCarrier, LICENSE, RUSTFS_ADMIN_PREFIX, RequestContextLayer, VERSION, console_prefix,
};
use crate::version::{self, build};
use axum::{
    Json, Router,
    body::Body,
    extract::Request,
    middleware,
    response::{IntoResponse, Response},
    routing::get,
};
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri};
use mime_guess::from_path;
use opentelemetry::global;
use rustfs_iam::federation::FederatedProviderView;
use serde::Serialize;
use std::{
    net::{IpAddr, SocketAddr},
    sync::{Arc, OnceLock},
    time::Duration,
};
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::compression::CompressionLayer;
use tower_http::cors::{AllowOrigin, Any, CorsLayer};
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::TraceLayer;
use tracing::{Span, debug, error, info, instrument, warn};
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// An isolated management listener serves only the exported routes and files.
#[derive(Clone, Copy)]
pub(crate) struct ExportedConsoleRoutes;

/// Only explicitly configured browser addresses may appear in the public HTML.
#[derive(Clone)]
pub(crate) struct ConsoleEndpoints(Arc<str>);

impl ConsoleEndpoints {
    pub(crate) fn from_env() -> std::io::Result<Option<Self>> {
        let mut tags = String::new();
        for (var, name) in [
            (rustfs_config::ENV_RUSTFS_CONSOLE_S3_ENDPOINT, "rustfs-s3-endpoint"),
            (rustfs_config::ENV_RUSTFS_CONSOLE_STS_ENDPOINT, "rustfs-sts-endpoint"),
        ] {
            if let Some(value) = std::env::var_os(var).filter(|value| !value.is_empty()) {
                let url = value.to_str().and_then(public_console_endpoint).ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("{var} requires an HTTP(S) URL without credentials, query or fragment"),
                    )
                })?;
                let endpoint = quick_xml::escape::escape(url.as_str());
                tags.push_str(&format!(r#"<meta name="{name}" content="{endpoint}">"#));
            }
        }
        Ok((!tags.is_empty()).then(|| Self(tags.into())))
    }
}

fn public_console_endpoint(value: &str) -> Option<url::Url> {
    let (scheme, rest) = value.split_once("://")?;
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return None;
    }
    let authority = rest.split('/').next()?;
    if authority.is_empty()
        || authority.contains('@')
        || value.contains('\\')
        || value.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return None;
    }
    let url = url::Url::parse(value).ok()?;
    let valid_host = match url.host()? {
        url::Host::Domain(host) => !host.contains('*'),
        url::Host::Ipv4(ip) => !ip.is_unspecified(),
        url::Host::Ipv6(ip) => !ip.is_unspecified(),
    };
    (valid_host
        && url.port() != Some(0)
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none())
    .then_some(url)
}

/// Static file handler
///
/// Serves static files embedded in the binary via `rustfs-console-assets`.
/// Only the original Console listener retains the root index fallback.
///
/// # Arguments:
/// - `uri`: The request URI.
///
/// # Returns:
/// - An `impl IntoResponse` containing the static file content or a 404 response.
///
async fn static_handler(
    uri: Uri,
    exported: Option<axum::Extension<ExportedConsoleRoutes>>,
    endpoints: Option<axum::Extension<ConsoleEndpoints>>,
) -> impl IntoResponse {
    // Nested fallbacks receive different paths for the mount point and its
    // trailing-slash form. Resolve both against the same exported directory.
    let path = uri
        .path()
        .strip_prefix(console_prefix())
        .filter(|suffix| suffix.is_empty() || suffix.starts_with('/'))
        .unwrap_or(uri.path());
    // The management listener owns these aliases even when probes or the UI are disabled.
    if matches!(path, HEALTH_PREFIX | HEALTH_COMPAT_LIVE_PATH | HEALTH_READY_PATH) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let mut path = path.trim_start_matches('/');
    if path.is_empty() {
        path = "index.html"
    }

    let render = |path: &str, data| {
        let mime_type = from_path(path).first_or_octet_stream();
        let mut response = Response::builder().header("Content-Type", mime_type.to_string());
        if endpoints.is_some() && path.ends_with(".html") {
            response = response.header(http::header::CACHE_CONTROL, "no-store");
        }
        let tags = endpoints.as_deref().map_or("", |endpoints| endpoints.0.as_ref());
        response
            .body(Body::from(rewrite_console_asset(path, data, console_prefix(), tags)))
            .unwrap()
    };
    // Try the exact path first
    if let Some(data) = rustfs_console_assets::get(path) {
        return render(path, data);
    }

    // For directory paths (with or without a trailing slash), try <path>/index.html
    // so Next.js static export routes like `/pool-decommission` and `/pool-decommission/`
    // both resolve to their exported page instead of falling back to root `index.html`.
    let index_path = if path.ends_with('/') {
        format!("{path}index.html")
    } else {
        format!("{path}/index.html")
    };
    if let Some(data) = rustfs_console_assets::get(&index_path) {
        return render(&index_path, data);
    }

    if exported.is_some() {
        return StatusCode::NOT_FOUND.into_response();
    }

    // SPA fallback for legacy clients.
    if let Some(data) = rustfs_console_assets::get("index.html") {
        render("index.html", data)
    } else {
        Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Body::from(" 404 Not Found \n RustFS "))
            .unwrap()
    }
}

fn rewrite_console_asset<'a>(
    path: &str,
    data: std::borrow::Cow<'a, [u8]>,
    prefix: &str,
    endpoint_tags: &str,
) -> std::borrow::Cow<'a, [u8]> {
    let data = rewrite_console_base_path(path, data, prefix);
    inject_runtime_config_into_html(path, data, crate::server::console_api_prefix(), endpoint_tags)
}

// The console bundle reads NEXT_PUBLIC_API_PREFIX at runtime through its `process.env` polyfill.
// It signs the unprefixed path and puts the prefix on the wire; RustFS strips it before verification.
fn inject_runtime_config_into_html<'a>(
    path: &str,
    data: std::borrow::Cow<'a, [u8]>,
    api_prefix: Option<&str>,
    endpoint_tags: &str,
) -> std::borrow::Cow<'a, [u8]> {
    use std::borrow::Cow;

    if (api_prefix.is_none() && endpoint_tags.is_empty()) || !path.ends_with(".html") {
        return data;
    }
    let Ok(text) = std::str::from_utf8(&data) else {
        return data;
    };
    match inject_runtime_config(text, api_prefix, endpoint_tags) {
        Some(html) => Cow::Owned(html.into_bytes()),
        None => data,
    }
}

/// Inserts the runtime config as the first child of `<head>`. The prefix is validated URL-safe
/// at startup, so it needs no JS escaping. Returns `None` when the document has no `<head>` tag.
fn inject_runtime_config(html: &str, api_prefix: Option<&str>, endpoint_tags: &str) -> Option<String> {
    let head = html.match_indices("<head").find_map(|(offset, tag)| {
        let after = offset + tag.len();
        matches!(html.as_bytes().get(after), Some(b'>' | b'/' | b' ' | b'\t' | b'\r' | b'\n'))
            .then(|| html[after..].find('>').map(|end| after + end + 1))
            .flatten()
    })?;
    let script = api_prefix.map_or_else(String::new, |api_prefix| format!(
        r#"<script>(function(){{var g=globalThis,p=g.process||{{}},e=p.env||{{}};e.NEXT_PUBLIC_API_PREFIX="{api_prefix}";p.env=e;g.process=p;}})()</script>"#
    ));
    Some(format!("{}{script}{endpoint_tags}{}", &html[..head], &html[head..]))
}

// Next exports bake the base path into HTML, chunk loaders, and RSC text payloads.
// Rewrite only path references, preserving external URLs such as the source repository.
fn rewrite_console_base_path<'a>(path: &str, data: std::borrow::Cow<'a, [u8]>, prefix: &str) -> std::borrow::Cow<'a, [u8]> {
    use std::borrow::Cow;

    if prefix == crate::server::CONSOLE_PREFIX
        || !matches!(
            path.rsplit('.').next(),
            Some("html" | "js" | "css" | "json" | "txt" | "webmanifest" | "svg")
        )
    {
        return data;
    }
    let Ok(text) = std::str::from_utf8(&data) else {
        return data;
    };
    let mut rewritten = Cow::Borrowed(text);
    let escaped_default = crate::server::CONSOLE_PREFIX.replace('/', "\\/");
    let escaped_prefix = prefix.replace('/', "\\/");
    for (source, target) in [
        (crate::server::CONSOLE_PREFIX, prefix),
        (escaped_default.as_str(), escaped_prefix.as_str()),
    ] {
        let mut output = String::new();
        let mut copied = 0;
        for (offset, _) in rewritten.match_indices(source) {
            let end = offset + source.len();
            let before = rewritten.as_bytes().get(offset.wrapping_sub(1)).copied();
            let after = rewritten.as_bytes().get(end).copied();
            let starts_path = before
                .is_none_or(|byte| byte.is_ascii_whitespace() || matches!(byte, b'"' | b'\'' | b'`' | b'(' | b'=' | b'}' | b'>'));
            let ends_prefix = after.is_none_or(|byte| {
                byte.is_ascii_whitespace() || matches!(byte, b'/' | b'\\' | b'"' | b'\'' | b'`' | b'?' | b'#' | b')' | b'<')
            });
            if starts_path && ends_prefix {
                output.push_str(&rewritten[copied..offset]);
                output.push_str(target);
                copied = end;
            }
        }
        if copied != 0 {
            output.push_str(&rewritten[copied..]);
            rewritten = Cow::Owned(output);
        }
    }
    match rewritten {
        Cow::Borrowed(_) => data,
        Cow::Owned(text) => Cow::Owned(text.into_bytes()),
    }
}

#[derive(Debug, Serialize, Clone)]
pub(crate) struct Config {
    #[serde(skip)]
    #[allow(
        dead_code,
        reason = "reachable only from this file's tests: no route registers config_handler (backlog#1823)"
    )]
    port: u16,
    api: Api,
    s3: S3,
    release: Release,
    license: License,
    doc: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    oidc: Vec<FederatedProviderView>,
}

impl Config {
    fn new(local_ip: IpAddr, port: u16, version: &str, date: &str) -> Self {
        let http_prefix = rustfs_config::RUSTFS_HTTP_PREFIX;

        // Collect OIDC provider info if available
        let oidc = current_federated_identity_service()
            .map(|federation| federation.list_visible_providers())
            .unwrap_or_default();

        Config {
            port,
            api: Api {
                base_url: build_console_api_base_url(&format!("{http_prefix}{local_ip}:{port}")),
                discovery: console_api_discovery(),
            },
            s3: S3 {
                endpoint: format!("{http_prefix}{local_ip}:{port}"),
                region: rustfs_config::RUSTFS_REGION.to_string(),
            },
            release: Release {
                version: version.to_string(),
                date: date.to_string(),
            },
            license: License {
                name: rustfs_config::RUSTFS_LICENSE.to_string(),
                url: rustfs_config::RUSTFS_LICENSE_URL.to_string(),
            },
            doc: rustfs_config::RUSTFS_DOCS_URL.to_string(),
            oidc,
        }
    }

    #[allow(
        dead_code,
        reason = "reachable only from this file's tests: no route registers config_handler (backlog#1823)"
    )]
    fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    pub(crate) fn version_info(&self) -> String {
        format!(
            "RELEASE.{}@{} (rust {} {})",
            self.release.date.clone(),
            self.release.version.clone().trim_start_matches('@'),
            build::RUST_VERSION,
            build::BUILD_TARGET
        )
    }
}

fn build_console_api_base_url(base_url: &str) -> String {
    format!("{base_url}{RUSTFS_ADMIN_PREFIX}")
}

#[derive(Debug, Serialize, Clone)]
struct Api {
    #[serde(rename = "baseURL")]
    base_url: String,
    discovery: ApiDiscovery,
}

#[derive(Debug, Serialize, Clone)]
struct ApiDiscovery {
    #[serde(rename = "runtimeCapabilities")]
    runtime_capabilities: String,
    #[serde(rename = "clusterSnapshot")]
    cluster_snapshot: String,
    #[serde(rename = "extensionsCatalog")]
    extensions_catalog: String,
    #[serde(rename = "ilmExpiryStatus")]
    ilm_expiry_status: String,
    #[serde(rename = "ilmTransitionRun")]
    ilm_transition_run: String,
    #[serde(rename = "ilmTransitionJob")]
    ilm_transition_job: String,
}

fn console_api_discovery() -> ApiDiscovery {
    let usecase = default_admin_usecase();
    ApiDiscovery {
        runtime_capabilities: usecase.runtime_capabilities_route().to_string(),
        cluster_snapshot: usecase.cluster_snapshot_route().to_string(),
        extensions_catalog: usecase.extensions_catalog_route().to_string(),
        ilm_expiry_status: format!("{RUSTFS_ADMIN_PREFIX}/ilm/expiry/status"),
        ilm_transition_run: format!("{RUSTFS_ADMIN_PREFIX}/ilm/transition/run"),
        ilm_transition_job: format!("{RUSTFS_ADMIN_PREFIX}/ilm/transition/jobs/{{job_id}}"),
    }
}

#[derive(Debug, Serialize, Clone)]
struct S3 {
    endpoint: String,
    region: String,
}

#[derive(Debug, Serialize, Clone)]
struct Release {
    version: String,
    date: String,
}

#[derive(Debug, Serialize, Clone)]
struct License {
    name: String,
    url: String,
}

/// Global console configuration
static CONSOLE_CONFIG: OnceLock<Config> = OnceLock::new();

#[allow(clippy::const_is_empty)]
pub(crate) fn init_console_cfg(local_ip: IpAddr, port: u16) {
    CONSOLE_CONFIG.get_or_init(|| {
        let ver = version::DISPLAY_VERSION.to_string();

        Config::new(local_ip, port, ver.as_str(), build::COMMIT_DATE_3339)
    });
}

#[derive(Serialize)]
struct LicensePublicStatus {
    licensed: bool,
}

/// Returns coarse public license status without exposing license metadata.
#[instrument]
async fn license_handler(
    slot: Option<axum::Extension<Arc<crate::admin::runtime_sources::ServerContextSlot>>>,
) -> impl IntoResponse {
    let app = slot.and_then(|slot| slot.installed_app_context());
    Json(LicensePublicStatus {
        licensed: has_valid_license_for(app.as_deref()),
    })
}

/// Check if the given IP address is a private IP
fn _is_private_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let octets = ip.octets();
            // 10.0.0.0/8
            octets[0] == 10 ||
                // 172.16.0.0/12
                (octets[0] == 172 && (octets[1] >= 16 && octets[1] <= 31)) ||
                // 192.168.0.0/16
                (octets[0] == 192 && octets[1] == 168)
        }
        IpAddr::V6(_) => false,
    }
}

/// Version handler
/// Returns the current version information of the console.
///
/// # Returns:
/// - 200 OK with JSON body containing version details if configuration is initialized.
/// - 500 Internal Server Error if configuration is not initialized.
#[instrument]
async fn version_handler() -> impl IntoResponse {
    match CONSOLE_CONFIG.get() {
        Some(cfg) => Response::builder()
            .header("content-type", "application/json")
            .status(StatusCode::OK)
            .body(Body::from(
                serde_json::json!({
                    "version": cfg.release.version,
                    "version_info": cfg.version_info(),
                    "date": cfg.release.date,
                })
                .to_string(),
            ))
            .unwrap(),
        None => Response::builder()
            .status(StatusCode::INTERNAL_SERVER_ERROR)
            .body(Body::from("Console configuration not initialized"))
            .unwrap(),
    }
}

/// Configuration handler
/// Returns the current console configuration in JSON format.
/// The configuration is dynamically adjusted based on the request's host and scheme.
///
/// # Arguments:
/// - `uri`: The request URI.
/// - `headers`: The request headers.
///
/// # Returns:
/// - 200 OK with JSON body containing the console configuration if initialized.
/// - 500 Internal Server Error if configuration is not initialized.
#[instrument(fields(uri))]
#[allow(
    dead_code,
    reason = "reachable only from this file's tests: no route registers it (backlog#1823)"
)]
async fn config_handler(uri: Uri, headers: HeaderMap) -> impl IntoResponse {
    // Get the scheme from the headers or use the URI scheme
    let scheme = headers
        .get(HeaderName::from_static("x-forwarded-proto"))
        .and_then(|value| value.to_str().ok())
        .unwrap_or_else(|| uri.scheme().map(|s| s.as_str()).unwrap_or("http"));

    // Prefer URI host, fallback to `Host` header
    let header_host = headers
        .get(http::header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();

    let raw_host = uri.host().unwrap_or(header_host);

    let host_for_url = if let Ok(socket_addr) = raw_host.parse::<SocketAddr>() {
        // Successfully parsed, it's in IP:Port format.
        // For IPv6, we need to enclose it in brackets to form a valid URL.
        let ip = socket_addr.ip();
        if ip.is_ipv6() { format!("[{ip}]") } else { format!("{ip}") }
    } else if let Ok(ip) = raw_host.parse::<IpAddr>() {
        // Pure IP (no ports)
        if ip.is_ipv6() { format!("[{ip}]") } else { ip.to_string() }
    } else {
        // The domain name may not be able to resolve directly to IP, remove the port
        raw_host.split(':').next().unwrap_or(raw_host).to_string()
    };

    // Make a copy of the current configuration
    let mut cfg = match CONSOLE_CONFIG.get() {
        Some(cfg) => cfg.clone(),
        None => {
            error!("Console configuration not initialized");
            return Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .body(Body::from("Console configuration not initialized"))
                .unwrap();
        }
    };

    let url = format!("{}://{}:{}", scheme, host_for_url, cfg.port);
    cfg.api.base_url = build_console_api_base_url(&url);
    cfg.s3.endpoint = url;

    Response::builder()
        .header("content-type", "application/json")
        .status(StatusCode::OK)
        .body(Body::from(cfg.to_json()))
        .unwrap()
}

/// Buffers brotli-encoded responses to add a `Content-Length` header.
///
/// `tower_http`'s `CompressionLayer` streams brotli via `Transfer-Encoding: chunked`
/// without a `Content-Length`. Firefox's incremental brotli decoder aborts on this
/// combination (`NS_BINDING_ERROR`). Chrome and Safari buffer the full chunked body
/// before decompressing and are unaffected.
///
/// This middleware collects the complete body for any brotli response that lacks a
/// `Content-Length`, then re-emits it with the correct length so Firefox can decode it.
pub(crate) async fn buffer_brotli_responses(request: Request, next: middleware::Next) -> Response {
    let response = next.run(request).await;

    let is_brotli = response
        .headers()
        .get(http::header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v == "br");

    if !is_brotli || response.headers().contains_key(http::header::CONTENT_LENGTH) {
        return response;
    }

    let (mut parts, body) = response.into_parts();
    match axum::body::to_bytes(body, 32 * 1024 * 1024).await {
        Ok(bytes) => {
            if let Ok(value) = HeaderValue::from_str(&bytes.len().to_string()) {
                parts.headers.insert(http::header::CONTENT_LENGTH, value);
            }
            Response::from_parts(parts, Body::from(bytes))
        }
        Err(err) => {
            warn!(
                error = %err,
                "Failed to buffer brotli console response; sending empty body without Content-Encoding"
            );
            parts.headers.remove(http::header::CONTENT_ENCODING);
            Response::from_parts(parts, Body::empty())
        }
    }
}

/// Console access logging middleware
/// Logs each console access with method, URI, status code, and duration.
///
/// # Arguments:
/// - `req`: The incoming request.
/// - `next`: The next middleware or handler in the chain.
///
/// # Returns:
/// - The response from the next middleware or handler.
async fn console_logging_middleware(req: Request, next: middleware::Next) -> Response {
    let method = req.method().clone();
    let uri = req.uri().clone();
    let start = std::time::Instant::now();
    let response = next.run(req).await;
    let duration = start.elapsed();
    let request_id = response
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown")
        .to_string();

    info!(
        target: "rustfs::console::access",
        request_id = %request_id,
        method = %method,
        uri = %uri,
        status = %response.status(),
        duration_ms = %duration.as_millis(),
        "Console access"
    );

    response
}

/// Get console configuration from environment variables
/// Returns a tuple containing console configuration values from environment variables.
///
/// # Returns:
/// - rate_limit_enable: bool indicating if rate limiting is enabled.
/// - rate_limit_rpm: u32 indicating the rate limit in requests per minute.
/// - auth_timeout: u64 indicating the authentication timeout in seconds.
/// - cors_allowed_origins: String containing allowed CORS origins.
///
fn get_console_config_from_env() -> (bool, u32, u64, String) {
    let rate_limit_enable = std::env::var(rustfs_config::ENV_CONSOLE_RATE_LIMIT_ENABLE)
        .unwrap_or_else(|_| rustfs_config::DEFAULT_CONSOLE_RATE_LIMIT_ENABLE.to_string())
        .parse::<bool>()
        .unwrap_or(rustfs_config::DEFAULT_CONSOLE_RATE_LIMIT_ENABLE);

    let rate_limit_rpm = std::env::var(rustfs_config::ENV_CONSOLE_RATE_LIMIT_RPM)
        .unwrap_or_else(|_| rustfs_config::DEFAULT_CONSOLE_RATE_LIMIT_RPM.to_string())
        .parse::<u32>()
        .unwrap_or(rustfs_config::DEFAULT_CONSOLE_RATE_LIMIT_RPM);

    let auth_timeout = std::env::var(rustfs_config::ENV_CONSOLE_AUTH_TIMEOUT)
        .unwrap_or_else(|_| rustfs_config::DEFAULT_CONSOLE_AUTH_TIMEOUT.to_string())
        .parse::<u64>()
        .unwrap_or(rustfs_config::DEFAULT_CONSOLE_AUTH_TIMEOUT);
    let cors_allowed_origins = std::env::var(rustfs_config::ENV_CONSOLE_CORS_ALLOWED_ORIGINS)
        .unwrap_or_else(|_| rustfs_config::DEFAULT_CONSOLE_CORS_ALLOWED_ORIGINS.to_string())
        .parse::<String>()
        .unwrap_or_else(|_| rustfs_config::DEFAULT_CONSOLE_CORS_ALLOWED_ORIGINS.to_string());

    (rate_limit_enable, rate_limit_rpm, auth_timeout, cors_allowed_origins)
}

/// Check if the given path is for console access
///
/// # Arguments:
/// - `path`: The request path.
///
/// # Returns:
/// - `true` if the path is for console access, `false` otherwise.
pub fn is_console_path(path: &str) -> bool {
    matches!(path, FAVICON_PATH | APPLE_TOUCH_ICON_PATH | APPLE_TOUCH_ICON_PRECOMPOSED_PATH)
        || has_path_prefix(path, console_prefix())
}

/// Setup comprehensive middleware stack with tower-http features
///
/// # Arguments:
/// - `cors_layer`: The CORS layer to apply.
/// - `rate_limit_enable`: bool indicating if rate limiting is enabled.
/// - `rate_limit_rpm`: u32 indicating the rate limit in requests per minute.
/// - `auth_timeout`: u64 indicating the authentication timeout in seconds.
///
/// # Returns:
/// - A `Router` with the configured middleware stack.
fn setup_console_middleware_stack(
    cors_layer: CorsLayer,
    rate_limit_enable: bool,
    rate_limit_rpm: u32,
    auth_timeout: u64,
) -> Router {
    let console_prefix = console_prefix();
    let mut app = Router::new()
        .route(FAVICON_PATH, get(static_handler))
        .route(&format!("{console_prefix}{LICENSE}"), get(license_handler))
        .route(&format!("{console_prefix}{VERSION}"), get(version_handler))
        .fallback_service(get(static_handler));

    // Add comprehensive middleware layers using tower-http features
    app = app
        .layer(CatchPanicLayer::new())
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(|request: &Request| {
                    let request_context = request.extensions().get::<RequestContext>();
                    let request_id = request_context.map(|ctx| ctx.request_id.as_str()).unwrap_or("unknown");
                    let trace_id = request_context.and_then(|ctx| ctx.trace_id.as_deref()).unwrap_or("unknown");
                    let span_id = request_context.and_then(|ctx| ctx.span_id.as_deref()).unwrap_or("unknown");

                    let parent_context = global::get_text_map_propagator(|propagator| {
                        propagator.extract(&HeaderMapCarrier::new(request.headers()))
                    });

                    let span = tracing::info_span!(
                        "console-request",
                        request_id = %request_id,
                        trace_id = %trace_id,
                        span_id = %span_id,
                        method = %request.method(),
                        uri = %request.uri(),
                        status_code = tracing::field::Empty,
                    );

                    if span.is_disabled() {
                        return span;
                    }

                    if let Err(err) = span.set_parent(parent_context) {
                        debug!(error = ?err, "Failed to propagate tracing context for console request");
                    }

                    span
                })
                .on_response(|response: &Response, _latency: Duration, span: &Span| {
                    span.record("status_code", tracing::field::display(response.status()));
                }),
        )
        .layer(PropagateRequestIdLayer::x_request_id())
        .layer(RequestContextLayer)
        .layer(SetRequestIdLayer::x_request_id(MakeRequestUuid))
        // Compress responses
        .layer(CompressionLayer::new())
        // Buffer brotli responses to add Content-Length
        .layer(middleware::from_fn(buffer_brotli_responses))
        .layer(middleware::from_fn(console_logging_middleware))
        .layer(cors_layer)
        // Add timeout layer - convert auth_timeout from seconds to Duration
        .layer(TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            Duration::from_secs(auth_timeout),
        ))
        // Add request body limit (10MB for console uploads)
        .layer(RequestBodyLimitLayer::new(5 * 1024 * 1024 * 1024));

    // Per-client console rate limiting, sharing the S3 API limiter core
    // (`server::rate_limit`). Added last so it is the outermost layer and
    // over-limit requests are rejected before any other middleware runs.
    // The client identity comes from validated request extensions only
    // (trusted-proxy `ClientInfo`, then socket peer address); requests
    // without one fail open rather than trusting spoofable headers.
    if rate_limit_enable {
        if let Some(quota) = RateLimitQuota::per_minute(rate_limit_rpm, 0) {
            let limiter: Arc<RateLimiter> = Arc::new(RateLimiter::new(quota));
            app = app.layer(middleware::from_fn(move |req: Request, next: middleware::Next| {
                let limiter = limiter.clone();
                async move {
                    match client_ip(&req).map(|ip| limiter.check(&ip)) {
                        Some(RateLimitDecision::Limited(throttle)) => {
                            metrics::counter!(
                                METRIC_HTTP_SERVER_REQUESTS_RATE_LIMITED_TOTAL,
                                LABEL_RATE_LIMIT_SCOPE => RATE_LIMIT_SCOPE_CONSOLE,
                                LABEL_RATE_LIMIT_DIMENSION => RATE_LIMIT_DIMENSION_CLIENT_IP
                            )
                            .increment(1);
                            debug!(retry_after_secs = throttle.retry_after_secs, "Console request rejected by rate limit");
                            let mut response = StatusCode::TOO_MANY_REQUESTS.into_response();
                            apply_throttle_headers(response.headers_mut(), limiter.quota().requests_per_minute, &throttle);
                            response
                        }
                        _ => next.run(req).await,
                    }
                }
            }));
            info!("Console rate limiting enabled: {} requests per minute", rate_limit_rpm);
        } else {
            warn!("Console rate limiting enabled but RPM is 0; it stays inactive");
        }
    }

    app
}

/// Parse CORS allowed origins from configuration.
///
/// When no origins are configured (None or an empty string), the layer is
/// left without `Access-Control-Allow-Origin` so browsers treat responses
/// as same-origin only. Operators that need cross-origin access set
/// `RUSTFS_CONSOLE_CORS_ALLOWED_ORIGINS` to a comma-separated allow-list,
/// or to `*` to allow any origin.
///
/// # Arguments
/// - `origins`: An optional reference to a string containing allowed origins.
///
/// # Returns
/// - A `CorsLayer` configured with the specified origins.
pub fn parse_cors_origins(origins: Option<&String>) -> CorsLayer {
    let cors_layer = CorsLayer::new()
        .allow_methods([Method::GET, Method::POST, Method::PUT, Method::DELETE, Method::OPTIONS])
        .allow_headers(Any);

    match origins {
        Some(origins_str) if origins_str.trim() == "*" => cors_layer.allow_origin(Any).expose_headers(Any),
        Some(origins_str) if !origins_str.trim().is_empty() => {
            let origins: Vec<&str> = origins_str.split(',').map(|s| s.trim()).filter(|s| !s.is_empty()).collect();
            let mut valid_origins = Vec::new();
            for origin in origins {
                match origin.parse::<HeaderValue>() {
                    Ok(header_value) => valid_origins.push(header_value),
                    Err(e) => warn!("Invalid CORS origin '{}': {}", origin, e),
                }
            }

            if valid_origins.is_empty() {
                warn!("No valid CORS origins parsed from configuration; defaulting to same-origin only");
                cors_layer
            } else {
                info!("Console CORS origins configured: {:?}", valid_origins);
                cors_layer.allow_origin(AllowOrigin::list(valid_origins)).expose_headers(Any)
            }
        }
        _ => {
            debug!("No CORS origins configured for console; same-origin only");
            cors_layer
        }
    }
}

/// Create and configure the console server router
///
/// # Returns:
/// - A `Router` configured for the console server with middleware.
pub(crate) fn make_console_server() -> Router {
    let (rate_limit_enable, rate_limit_rpm, auth_timeout, cors_allowed_origins) = get_console_config_from_env();
    // String to Option<&String>
    let cors_allowed_origins = if cors_allowed_origins.is_empty() {
        None
    } else {
        Some(&cors_allowed_origins)
    };
    // Configure CORS based on settings
    let cors_layer = parse_cors_origins(cors_allowed_origins);

    // Build console router with enhanced middleware stack using tower-http features
    setup_console_middleware_stack(cors_layer, rate_limit_enable, rate_limit_rpm, auth_timeout)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::CONSOLE_PREFIX;
    use axum::body::Body;
    use axum::routing::get;
    use http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use serial_test::serial;
    use std::io;
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::{Arc, Mutex};
    use tower::ServiceExt;
    use tracing_subscriber::{Registry, layer::SubscriberExt};

    #[tokio::test]
    async fn management_console_serves_exported_files_without_masking_missing_routes() {
        let legacy = make_console_server();
        let management = legacy.clone().layer(axum::Extension(ExportedConsoleRoutes));
        for (path, expected) in [
            ("", StatusCode::OK),
            ("/", StatusCode::OK),
            ("/index.html", StatusCode::OK),
            ("/route-fixture.txt", StatusCode::OK),
            ("/_next/static/missing.js", StatusCode::NOT_FOUND),
            ("/unknown-page/", StatusCode::NOT_FOUND),
        ] {
            for method in [Method::GET, Method::HEAD] {
                let request = Request::builder()
                    .method(method)
                    .uri(format!("{}{path}", console_prefix()))
                    .body(Body::empty())
                    .unwrap();
                let response = management.clone().oneshot(request).await.unwrap();
                assert_eq!(response.status(), expected, "management {path}");
            }
        }
        let request = Request::builder()
            .uri(format!("{}/unknown-page/", console_prefix()))
            .body(Body::empty())
            .unwrap();
        assert_eq!(legacy.oneshot(request).await.unwrap().status(), StatusCode::OK);
    }

    #[derive(Clone, Default)]
    struct SharedWriter {
        inner: Arc<Mutex<Vec<u8>>>,
    }

    struct SharedWriterGuard {
        inner: Arc<Mutex<Vec<u8>>>,
    }

    impl<'writer> tracing_subscriber::fmt::MakeWriter<'writer> for SharedWriter {
        type Writer = SharedWriterGuard;

        fn make_writer(&'writer self) -> Self::Writer {
            SharedWriterGuard {
                inner: Arc::clone(&self.inner),
            }
        }
    }

    impl io::Write for SharedWriterGuard {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let mut inner = self.inner.lock().expect("shared writer lock should not be poisoned");
            inner.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn console_api_base_url_keeps_rustfs_admin_prefix() {
        let cfg = Config::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9001, "test", "2026-03-16T00:00:00Z");

        assert!(
            cfg.api.base_url.ends_with("/rustfs/admin/v3"),
            "console baseURL must keep using the RustFS admin prefix"
        );
        assert!(
            !cfg.api.base_url.ends_with("/minio/admin/v3"),
            "console baseURL must not switch to the MinIO admin prefix by default"
        );
    }

    #[test]
    fn console_api_base_url_builder_preserves_existing_console_contract() {
        assert_eq!(
            build_console_api_base_url("http://127.0.0.1:9001"),
            "http://127.0.0.1:9001/rustfs/admin/v3"
        );
    }

    #[test]
    fn console_config_exposes_admin_discovery_paths() {
        let cfg = Config::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9001, "test", "2026-03-16T00:00:00Z");

        assert_eq!(cfg.api.discovery.runtime_capabilities, "/rustfs/admin/v4/runtime/capabilities");
        assert_eq!(cfg.api.discovery.cluster_snapshot, "/rustfs/admin/v4/cluster/snapshot");
        assert_eq!(cfg.api.discovery.extensions_catalog, "/rustfs/admin/v4/extensions/catalog");
        assert_eq!(cfg.api.discovery.ilm_expiry_status, "/rustfs/admin/v3/ilm/expiry/status");
        assert_eq!(cfg.api.discovery.ilm_transition_run, "/rustfs/admin/v3/ilm/transition/run");
        assert_eq!(cfg.api.discovery.ilm_transition_job, "/rustfs/admin/v3/ilm/transition/jobs/{job_id}");
    }

    #[tokio::test]
    async fn console_config_handler_serializes_admin_discovery_paths() {
        init_console_cfg(IpAddr::V4(Ipv4Addr::LOCALHOST), 9001);

        let response = config_handler(
            format!("http://127.0.0.1:9001{CONSOLE_PREFIX}/api/v1/config")
                .parse()
                .expect("console URI"),
            HeaderMap::new(),
        )
        .await
        .into_response();

        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body();
        let bytes = body.collect().await.expect("collect console config body").to_bytes();
        let value: serde_json::Value = serde_json::from_slice(&bytes).expect("console config JSON should deserialize");

        assert_eq!(value["api"]["discovery"]["runtimeCapabilities"], "/rustfs/admin/v4/runtime/capabilities");
        assert_eq!(value["api"]["discovery"]["clusterSnapshot"], "/rustfs/admin/v4/cluster/snapshot");
        assert_eq!(value["api"]["discovery"]["extensionsCatalog"], "/rustfs/admin/v4/extensions/catalog");
        assert_eq!(value["api"]["discovery"]["ilmExpiryStatus"], "/rustfs/admin/v3/ilm/expiry/status");
        assert_eq!(value["api"]["discovery"]["ilmTransitionRun"], "/rustfs/admin/v3/ilm/transition/run");
        assert_eq!(
            value["api"]["discovery"]["ilmTransitionJob"],
            "/rustfs/admin/v3/ilm/transition/jobs/{job_id}"
        );
    }

    #[test]
    fn external_admin_paths_are_not_console_paths() {
        assert!(is_console_path(&format!("{CONSOLE_PREFIX}/")));
        assert!(!is_console_path(&format!("{CONSOLE_PREFIX}-other/index.html")));
        assert!(is_console_path("/apple-touch-icon.png"));
        assert!(is_console_path("/apple-touch-icon-precomposed.png"));
        assert!(!is_console_path("/minio/admin/v3/info"));
        assert!(!is_console_path("/rustfs/admin/v3/info"));
    }

    #[tokio::test]
    #[serial]
    async fn console_middleware_stack_propagates_request_id_header() {
        let app = setup_console_middleware_stack(parse_cors_origins(None), false, 0, 30);
        let request = Request::builder()
            .uri(format!("{CONSOLE_PREFIX}{LICENSE}"))
            .body(Body::empty())
            .expect("failed to build request");

        let response = app.oneshot(request).await.expect("request should succeed");
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response.headers().contains_key("x-request-id"),
            "console response should include propagated x-request-id header"
        );
    }

    #[tokio::test]
    #[serial]
    async fn console_rate_limit_rejects_over_limit_clients_with_429() {
        let app = setup_console_middleware_stack(parse_cors_origins(None), true, 1, 30);

        let request_for = |last_octet: u8| {
            let mut request = Request::builder()
                .uri(format!("{CONSOLE_PREFIX}/index.html"))
                .body(Body::empty())
                .expect("failed to build request");
            request
                .extensions_mut()
                .insert(Some(crate::server::RemoteAddr(SocketAddr::new(
                    IpAddr::from([198, 51, 100, last_octet]),
                    50000,
                ))));
            request
        };

        let first = app.clone().oneshot(request_for(7)).await.expect("request should succeed");
        assert_ne!(first.status(), StatusCode::TOO_MANY_REQUESTS);

        let second = app.clone().oneshot(request_for(7)).await.expect("request should succeed");
        assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(
            second.headers().contains_key(http::header::RETRY_AFTER),
            "console 429 must carry Retry-After"
        );

        // A different client IP has its own budget.
        let other = app.oneshot(request_for(8)).await.expect("request should succeed");
        assert_ne!(other.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn console_trace_layer_records_request_id_on_current_span() {
        let writer = SharedWriter::default();
        let subscriber = Registry::default().with(
            tracing_subscriber::fmt::layer()
                .without_time()
                .with_target(false)
                .with_level(false)
                .with_ansi(false)
                .json()
                .flatten_event(true)
                .with_current_span(true)
                .with_span_list(true)
                .with_writer(writer.clone()),
        );
        let _guard = tracing::subscriber::set_default(subscriber);

        let app = Router::new()
            .route(
                "/trace-test",
                get(|| async {
                    tracing::info!("console handler log");
                    StatusCode::OK
                }),
            )
            .layer(
                TraceLayer::new_for_http()
                    .make_span_with(|request: &http::Request<_>| {
                        let request_context = request.extensions().get::<RequestContext>();
                        let request_id = request_context.map(|ctx| ctx.request_id.as_str()).unwrap_or("unknown");
                        let trace_id = request_context.and_then(|ctx| ctx.trace_id.as_deref()).unwrap_or("unknown");
                        let span_id = request_context.and_then(|ctx| ctx.span_id.as_deref()).unwrap_or("unknown");

                        let parent_context = global::get_text_map_propagator(|propagator| {
                            propagator.extract(&HeaderMapCarrier::new(request.headers()))
                        });

                        let span = tracing::info_span!(
                            "console-request",
                            request_id = %request_id,
                            trace_id = %trace_id,
                            span_id = %span_id,
                            method = %request.method(),
                            uri = %request.uri(),
                            status_code = tracing::field::Empty,
                        );

                        if span.is_disabled() {
                            return span;
                        }

                        if let Err(err) = span.set_parent(parent_context) {
                            debug!(error = ?err, "Failed to propagate tracing context for console request");
                        }

                        span
                    })
                    .on_response(|response: &Response, _latency: Duration, span: &Span| {
                        span.record("status_code", tracing::field::display(response.status()));
                    }),
            )
            .layer(RequestContextLayer)
            .layer(SetRequestIdLayer::x_request_id(MakeRequestUuid));

        app.oneshot(
            Request::builder()
                .uri("/trace-test")
                .body(Body::empty())
                .expect("failed to build trace test request"),
        )
        .await
        .expect("trace test request should complete");

        let output = String::from_utf8(
            writer
                .inner
                .lock()
                .expect("shared writer lock should not be poisoned")
                .clone(),
        )
        .expect("console trace log output should be valid UTF-8");

        let log = output
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("console log line should be valid JSON"))
            .find(|value| value.get("message").and_then(serde_json::Value::as_str) == Some("console handler log"))
            .expect("expected console handler log entry");

        assert_eq!(log["span"]["method"], serde_json::Value::String("GET".to_string()));
        assert_eq!(log["span"]["name"], serde_json::Value::String("console-request".to_string()));
        assert!(
            log.get("span")
                .and_then(|span| span.get("request_id"))
                .and_then(serde_json::Value::as_str)
                .is_some(),
            "{output}"
        );
        assert_ne!(
            log.get("span")
                .and_then(|span| span.get("request_id"))
                .and_then(serde_json::Value::as_str),
            Some("unknown"),
            "{output}"
        );
    }

    /// Regression: when no console CORS origins are configured (the new
    /// default), the layer must NOT emit `Access-Control-Allow-Origin`, so
    /// browsers treat responses as same-origin only.
    #[tokio::test]
    #[serial]
    async fn default_console_cors_is_same_origin_only() {
        let app = setup_console_middleware_stack(parse_cors_origins(None), false, 0, 30);

        let request = Request::builder()
            .method("OPTIONS")
            .uri(format!("{CONSOLE_PREFIX}/license"))
            .header("origin", "https://example.com")
            .header("access-control-request-method", "GET")
            .body(Body::empty())
            .expect("build preflight");

        let response = app.oneshot(request).await.expect("preflight should complete");

        assert!(
            response.headers().get("access-control-allow-origin").is_none(),
            "default console CORS must not emit Access-Control-Allow-Origin"
        );
        assert!(
            response.headers().get("access-control-allow-credentials").is_none(),
            "default console CORS must not emit Access-Control-Allow-Credentials"
        );
    }

    /// Operators that opt in to wildcard origins (via `*`) keep the previous
    /// permissive behavior.
    #[tokio::test]
    #[serial]
    async fn explicit_wildcard_console_cors_allows_any_origin() {
        let star = "*".to_string();
        let app = setup_console_middleware_stack(parse_cors_origins(Some(&star)), false, 0, 30);

        let request = Request::builder()
            .method("OPTIONS")
            .uri(format!("{CONSOLE_PREFIX}/license"))
            .header("origin", "https://example.com")
            .header("access-control-request-method", "GET")
            .body(Body::empty())
            .expect("build preflight");

        let response = app.oneshot(request).await.expect("preflight should complete");

        assert_eq!(
            response
                .headers()
                .get("access-control-allow-origin")
                .and_then(|v| v.to_str().ok()),
            Some("*"),
            "explicit `*` origin must produce wildcard Allow-Origin"
        );
    }

    /// Whitespace-padded wildcard ("` * `") must still be treated as wildcard
    /// rather than falling into the comma-separated parser. Common when the
    /// origin string is templated through env vars.
    #[tokio::test]
    #[serial]
    async fn whitespace_padded_wildcard_console_cors_allows_any_origin() {
        let star = " * ".to_string();
        let app = setup_console_middleware_stack(parse_cors_origins(Some(&star)), false, 0, 30);

        let request = Request::builder()
            .method("OPTIONS")
            .uri(format!("{CONSOLE_PREFIX}/license"))
            .header("origin", "https://example.com")
            .header("access-control-request-method", "GET")
            .body(Body::empty())
            .expect("build preflight");

        let response = app.oneshot(request).await.expect("preflight should complete");

        assert_eq!(
            response
                .headers()
                .get("access-control-allow-origin")
                .and_then(|v| v.to_str().ok()),
            Some("*"),
            "whitespace-padded `*` origin must produce wildcard Allow-Origin"
        );
    }

    #[tokio::test]
    async fn console_middleware_stack_never_serves_html_for_probe_paths() {
        let app = setup_console_middleware_stack(parse_cors_origins(None), false, 0, 30);
        for suffix in [HEALTH_PREFIX, HEALTH_COMPAT_LIVE_PATH, HEALTH_READY_PATH] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(format!("{CONSOLE_PREFIX}{suffix}"))
                        .body(Body::empty())
                        .expect("health request"),
                )
                .await
                .expect("health response");
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{suffix}");
        }
    }

    #[tokio::test]
    async fn console_license_route_returns_public_status_only() {
        let app = setup_console_middleware_stack(parse_cors_origins(None), false, 0, 30);
        let request = Request::builder()
            .uri(format!("{CONSOLE_PREFIX}{LICENSE}"))
            .body(Body::empty())
            .expect("failed to build license request");

        let response = app.oneshot(request).await.expect("license request should complete");
        assert_eq!(response.status(), StatusCode::OK);

        let body = response
            .into_body()
            .collect()
            .await
            .expect("license body should collect")
            .to_bytes();
        let value: serde_json::Value = serde_json::from_slice(&body).expect("license response should be valid JSON");

        assert_eq!(value, serde_json::json!({ "licensed": false }));
        assert!(value.get("name").is_none());
        assert!(value.get("expired").is_none());
    }
}

#[cfg(test)]
mod console_asset_prefix_tests {
    use super::{
        ConsoleEndpoints, inject_runtime_config, inject_runtime_config_into_html, public_console_endpoint, rewrite_console_asset,
    };
    use crate::server::CONSOLE_PREFIX;
    use std::borrow::Cow;

    #[test]
    fn public_endpoints_are_inserted_into_html_independently_of_the_api_prefix() {
        use rustfs_config::{ENV_RUSTFS_CONSOLE_S3_ENDPOINT as S3, ENV_RUSTFS_CONSOLE_STS_ENDPOINT as STS};

        let html = b"<html><head><title>Console</title></head></html>";
        temp_env::with_vars(
            [
                (S3, Some("https://objects.example:9443/a&b")),
                (STS, Some("http://[::1]:9100/session")),
            ],
            || {
                let tags = ConsoleEndpoints::from_env().unwrap().unwrap();
                for prefix in [None, Some("/admin-proxy")] {
                    let data = inject_runtime_config_into_html("users/index.html", Cow::Borrowed(html), prefix, &tags.0);
                    let text = std::str::from_utf8(&data).unwrap();
                    assert_eq!(text.matches("NEXT_PUBLIC_API_PREFIX").count(), usize::from(prefix.is_some()));
                    assert_eq!(
                        text.matches(r#"<meta name="rustfs-s3-endpoint" content="https://objects.example:9443/a&amp;b">"#)
                            .count(),
                        1
                    );
                    assert_eq!(
                        text.matches(r#"<meta name="rustfs-sts-endpoint" content="http://[::1]:9100/session">"#)
                            .count(),
                        1
                    );
                    assert!(text.find("rustfs-sts-endpoint").unwrap() < text.find("<title>").unwrap());
                }
                let script = inject_runtime_config_into_html("app.js", Cow::Borrowed(html), None, &tags.0);
                assert!(matches!(script, Cow::Borrowed(_)));
            },
        );
        temp_env::with_vars([(S3, Some("https://objects.example")), (STS, None)], || {
            let tags = ConsoleEndpoints::from_env().unwrap().unwrap();
            assert!(!tags.0.contains("rustfs-sts-endpoint"));
        });
        temp_env::with_vars([(S3, Some("")), (STS, None)], || assert!(ConsoleEndpoints::from_env().unwrap().is_none()));
    }

    #[test]
    fn invalid_public_endpoints_fail_without_echoing_the_value() {
        for input in [
            "relative",
            "https:example.com",
            "http:///example.com",
            "file:///tmp",
            "https://*",
            "https://*.example",
            "http://0.0.0.0:9000",
            "http://0",
            "http://[::]:9000",
            "http://user:secret@host",
            "https://host/?token",
            "https://host/#fragment",
            "https://host:0",
            "https://host\\other",
            "https://host\n/",
        ] {
            assert!(public_console_endpoint(input).is_none());
        }
        let key = rustfs_config::ENV_RUSTFS_CONSOLE_STS_ENDPOINT;
        temp_env::with_vars(
            [
                (rustfs_config::ENV_RUSTFS_CONSOLE_S3_ENDPOINT, None),
                (key, Some("https://user:sensitive@host")),
            ],
            || {
                let error = ConsoleEndpoints::from_env().err().unwrap();
                assert!(error.to_string().contains(key));
                assert!(!error.to_string().contains("sensitive"));
            },
        );
    }

    proptest::proptest! {
        #[test]
        fn public_endpoint_never_accepts_credentials_or_signed_parameters(raw in ".{0,300}") {
            if let Some(url) = public_console_endpoint(&raw) {
                proptest::prop_assert!(matches!(url.scheme(), "http" | "https"));
                proptest::prop_assert!(url.has_host() && url.username().is_empty() && url.password().is_none());
                proptest::prop_assert!(url.query().is_none() && url.fragment().is_none());
                proptest::prop_assert_eq!(public_console_endpoint(url.as_str()), Some(url));
            }
        }
    }

    #[test]
    fn rewrites_exported_assets_and_client_routes() {
        let fixtures = [
            (
                "index.html",
                r#"<script src="/rustfs/console/_next/app.js"></script>"#,
                r#"<script src="/console/_next/app.js"></script>"#,
            ),
            (
                "app.js",
                r#"let base="/rustfs/console";fetch(`${host}/rustfs/console/version`)"#,
                r#"let base="/console";fetch(`${host}/console/version`)"#,
            ),
            ("app.css", "url(/rustfs/console/logo.svg)", "url(/console/logo.svg)"),
            (
                "route.txt",
                r#"2:I[1,["/rustfs/console/_next/app.js"],"default"]"#,
                r#"2:I[1,["/console/_next/app.js"],"default"]"#,
            ),
            ("config.json", r#"{"url":"\/rustfs\/console\/login"}"#, r#"{"url":"\/console\/login"}"#),
            ("site.webmanifest", r#"{"start_url":"/rustfs/console/"}"#, r#"{"start_url":"/console/"}"#),
            (
                "logo.svg",
                r#"<image href="/rustfs/console/logo.png"/>"#,
                r#"<image href="/console/logo.png"/>"#,
            ),
        ];
        for (path, input, expected) in fixtures {
            let input = input
                .replace("/rustfs/console", CONSOLE_PREFIX)
                .replace("\\/rustfs\\/console", &CONSOLE_PREFIX.replace('/', "\\/"));
            assert_eq!(
                rewrite_console_asset(path, Cow::Borrowed(input.as_bytes()), "/console", "").as_ref(),
                expected.as_bytes(),
                "{path}"
            );
        }
    }

    #[test]
    fn restores_the_standard_path_from_an_oem_build() {
        let input = format!(r#"<script src="{CONSOLE_PREFIX}/_next/app.js"></script>"#);
        let output =
            rewrite_console_asset("index.html", Cow::Borrowed(input.as_bytes()), rustfs_config::DEFAULT_CONSOLE_PREFIX, "");
        assert_eq!(output.as_ref(), br#"<script src="/rustfs/console/_next/app.js"></script>"#);
    }

    #[test]
    fn preserves_unrelated_urls_paths_and_default_bytes() {
        let input = format!(
            r#"["https://github.com/rustfs/console","/other{CONSOLE_PREFIX}","{CONSOLE_PREFIX}-extra","{CONSOLE_PREFIX}/index.html"]"#
        );
        let expected = format!(
            r#"["https://github.com/rustfs/console","/other{CONSOLE_PREFIX}","{CONSOLE_PREFIX}-extra","/console/index.html"]"#
        );
        assert_eq!(
            rewrite_console_asset("app.js", Cow::Borrowed(input.as_bytes()), "/console", "").as_ref(),
            expected.as_bytes()
        );
        let unchanged = rewrite_console_asset("app.js", Cow::Borrowed(input.as_bytes()), CONSOLE_PREFIX, "");
        assert!(matches!(unchanged, Cow::Borrowed(_)));
        assert_eq!(unchanged.as_ref(), input.as_bytes());
    }

    #[test]
    fn preserves_binary_invalid_utf8_and_text_without_paths() {
        let invalid_utf8 = [b"\xff".as_slice(), CONSOLE_PREFIX.as_bytes()].concat();
        for (path, bytes) in [
            ("image.png", CONSOLE_PREFIX.as_bytes()),
            ("app.js", invalid_utf8.as_slice()),
            ("app.js", b"https://github.com/rustfs/console".as_slice()),
        ] {
            let output = rewrite_console_asset(path, Cow::Borrowed(bytes), "/console", "");
            assert!(matches!(output, Cow::Borrowed(_)), "{path}");
            assert_eq!(output.as_ref(), bytes);
        }
    }

    const RUNTIME_CONFIG_SCRIPT: &str = r#"<script>(function(){var g=globalThis,p=g.process||{},e=p.env||{};e.NEXT_PUBLIC_API_PREFIX="/tools/rustfs/api";p.env=e;g.process=p;})()</script>"#;

    #[test]
    fn injects_console_api_prefix_as_first_head_child_once() {
        for (input, expected) in [
            (
                "<html><head><meta charset=\"utf-8\"/><script src=\"a.js\"></script></head><body></body></html>".to_string(),
                format!(
                    "<html><head>{RUNTIME_CONFIG_SCRIPT}<meta charset=\"utf-8\"/><script src=\"a.js\"></script></head><body></body></html>"
                ),
            ),
            (
                "<!DOCTYPE html><html><head lang=\"en\">\n<title>x</title></head></html>".to_string(),
                format!("<!DOCTYPE html><html><head lang=\"en\">{RUNTIME_CONFIG_SCRIPT}\n<title>x</title></head></html>"),
            ),
            (
                "<html><header>x</header><head><title>y</title></head></html>".to_string(),
                format!("<html><header>x</header><head>{RUNTIME_CONFIG_SCRIPT}<title>y</title></head></html>"),
            ),
        ] {
            let output =
                inject_runtime_config_into_html("index.html", Cow::Borrowed(input.as_bytes()), Some("/tools/rustfs/api"), "");
            assert_eq!(output.as_ref(), expected.as_bytes());
            assert_eq!(
                std::str::from_utf8(&output)
                    .expect("UTF-8 HTML")
                    .matches("NEXT_PUBLIC_API_PREFIX")
                    .count(),
                1
            );
        }
    }

    #[test]
    fn runtime_config_requires_a_head_tag() {
        assert_eq!(inject_runtime_config("<html><header></header></html>", Some("/p"), ""), None);
        let input = "<html><body></body></html>";
        let output = inject_runtime_config_into_html("index.html", Cow::Borrowed(input.as_bytes()), Some("/p"), "");
        assert!(matches!(output, Cow::Borrowed(_)));
    }

    #[test]
    fn runtime_config_is_absent_without_api_prefix_and_outside_html() {
        let html = "<html><head></head></html>";
        let output = inject_runtime_config_into_html("index.html", Cow::Borrowed(html.as_bytes()), None, "");
        assert!(matches!(output, Cow::Borrowed(_)));
        assert!(matches!(
            rewrite_console_asset("index.html", Cow::Borrowed(html.as_bytes()), CONSOLE_PREFIX, ""),
            Cow::Borrowed(_)
        ));
        for (path, input) in [
            ("app.js", "<head>"),
            ("app.css", "<head>"),
            ("data.json", "<head>"),
            ("logo.png", "<head>"),
        ] {
            let output = inject_runtime_config_into_html(path, Cow::Borrowed(input.as_bytes()), Some("/p"), "");
            assert!(matches!(output, Cow::Borrowed(_)), "{path}");
        }
        let invalid_utf8 = b"<head>\xff".as_slice();
        let output = inject_runtime_config_into_html("index.html", Cow::Borrowed(invalid_utf8), Some("/p"), "");
        assert_eq!(output.as_ref(), invalid_utf8);
    }
}
