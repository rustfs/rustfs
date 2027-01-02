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

//! Common utilities for all E2E tests
//!
//! This module provides general-purpose functionality needed across
//! different test modules, including:
//! - RustFS server process management
//! - AWS S3 client creation and configuration
//! - Basic health checks and server readiness detection
//! - Common test constants and utilities

use aws_sdk_s3::config::{Credentials, Region};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::operation::list_buckets::ListBucketsError;
use aws_sdk_s3::{Client, Config};
use aws_smithy_http_client::Builder as SmithyHttpClientBuilder;
use http::header::{CONTENT_TYPE, HOST};
use reqwest::Client as HttpClient;
use reqwest::StatusCode;
use rustfs_s3_types::Body;
use rustfs_signer::constants::UNSIGNED_PAYLOAD;
use rustfs_signer::sign_v4;
use serde_json;
use std::fs as stdfs;
use std::io::{self, ErrorKind};
use std::net::{Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Once;
use std::time::Duration;
use tokio::fs;
use tokio::net::TcpStream;
use tokio::time::sleep;
use tracing::{error, info, warn};
use uuid::Uuid;

// Common constants for all E2E tests
pub const DEFAULT_ACCESS_KEY: &str = "rustfsadmin";
pub const DEFAULT_SECRET_KEY: &str = "rustfsadmin";

fn fixture_access_key(default: &str) -> String {
    if std::env::var("RUSTFS_CORPUS_RECORD").as_deref() == Ok("1") {
        "rustfsadmin-ci".to_owned()
    } else {
        default.to_owned()
    }
}

pub const ENV_RUSTFS_BUILD_FEATURES: &str = "RUSTFS_BUILD_FEATURES";
pub(crate) const FAST_DATA_USAGE_SCANNER_ENV: &[(&str, &str)] =
    &[("RUSTFS_SCANNER_CYCLE", "1"), ("RUSTFS_SCANNER_START_DELAY_SECS", "0")];
pub const TEST_BUCKET: &str = "e2e-test-bucket";
const RUSTFS_FULL_FEATURE: &str = "full";
const TEST_PORT_MIN: u16 = 20_000;
// Keep allocator ports below the ephemeral range used by bind(..., 0) test helpers.
const TEST_PORT_RANGE: u16 = 10_000;
const TEST_PORT_MIN_ENV: &str = "RUSTFS_E2E_TEST_PORT_MIN";
const TEST_PORT_RANGE_ENV: &str = "RUSTFS_E2E_TEST_PORT_RANGE";
const TEST_PORT_COUNTER_PATH: &str = "/tmp/rustfs_e2e_next_port";
const TEST_PORT_LOCK_DIR: &str = "/tmp/rustfs_e2e_port_allocator.lock";
const TEST_PORT_LOCK_STALE_AFTER: Duration = Duration::from_secs(30);

fn list_buckets_readiness_error(err: &SdkError<ListBucketsError>) -> String {
    // SDK Display reports only the category. Do not expose raw response bodies or headers.
    let service_code = err.as_service_error().and_then(|error| error.code()).filter(|code| {
        matches!(
            *code,
            "ServiceUnavailable"
                | "ServerNotInitialized"
                | "InternalError"
                | "AccessDenied"
                | "InvalidAccessKeyId"
                | "SignatureDoesNotMatch"
        )
    });
    let transport = match err {
        SdkError::DispatchFailure(failure) if failure.is_timeout() => Some("timeout"),
        SdkError::DispatchFailure(failure) if failure.is_io() => Some("io"),
        SdkError::DispatchFailure(failure) if failure.is_user() => Some("user"),
        SdkError::DispatchFailure(failure) if failure.is_other() => Some("other"),
        _ => None,
    };
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(err);
    let mut io_error = None;
    while let Some(error) = source {
        if let Some(error) = error.downcast_ref::<std::io::Error>() {
            io_error = Some((error.kind(), error.raw_os_error()));
            break;
        }
        source = error.source();
    }
    format!(
        "{err}; http_status={:?}; service_code={service_code:?}; transport={transport:?}; io_error={io_error:?}",
        err.raw_response().map(|response| response.status().as_u16())
    )
}

fn capture_log_path(log_dir: &Path, temp_dir: &str) -> Option<PathBuf> {
    let temp_name = Path::new(temp_dir).file_name()?.to_string_lossy();
    Some(log_dir.join(format!("{temp_name}.log")))
}

fn configured_capture_log_path(temp_dir: &str) -> Option<String> {
    let log_dir = std::env::var_os("RUSTFS_E2E_LOG_DIR")?;
    if stdfs::create_dir_all(&log_dir).is_err() {
        warn!(?log_dir, "failed to create configured E2E server log directory");
        return None;
    }

    capture_log_path(Path::new(&log_dir), temp_dir).map(|path| path.to_string_lossy().into_owned())
}

fn fixture_ssec_require_tls(url: &str) -> Option<&'static str> {
    // Plaintext HTTP fixtures exercise SSE-C object semantics; HTTPS fixtures keep the server default.
    url.starts_with("http://").then_some("false")
}

struct PortAllocatorGuard;

impl PortAllocatorGuard {
    async fn acquire() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        loop {
            match stdfs::create_dir(TEST_PORT_LOCK_DIR) {
                Ok(()) => return Ok(Self),
                Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                    remove_stale_port_allocator_lock();
                    sleep(Duration::from_millis(10)).await;
                }
                Err(err) => return Err(err.into()),
            }
        }
    }
}

impl Drop for PortAllocatorGuard {
    fn drop(&mut self) {
        let _ = stdfs::remove_dir(TEST_PORT_LOCK_DIR);
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TestPortAllocatorConfig {
    min: u16,
    range: u16,
}

impl TestPortAllocatorConfig {
    fn max_exclusive(self) -> u32 {
        u32::from(self.min) + u32::from(self.range)
    }

    fn contains(self, port: &u16) -> bool {
        (u32::from(self.min)..self.max_exclusive()).contains(&u32::from(*port))
    }

    fn allocation_end(self, first: u16, pair: bool, excluded: &[u16]) -> Option<u16> {
        let last = first.checked_add(u16::from(pair))?;
        (self.contains(&last) && !excluded.contains(&first) && !excluded.contains(&last)).then_some(last)
    }
}

fn parse_test_port_allocator_config(
    min_override: Option<&str>,
    range_override: Option<&str>,
) -> Result<TestPortAllocatorConfig, Box<dyn std::error::Error + Send + Sync>> {
    let min = match min_override {
        Some(value) => value
            .parse::<u16>()
            .map_err(|err| format!("{TEST_PORT_MIN_ENV} must be a valid u16: {err}"))?,
        None => TEST_PORT_MIN,
    };
    let range = match range_override {
        Some(value) => value
            .parse::<u16>()
            .map_err(|err| format!("{TEST_PORT_RANGE_ENV} must be a valid u16: {err}"))?,
        None => TEST_PORT_RANGE,
    };
    if range == 0 {
        return Err(format!("{TEST_PORT_RANGE_ENV} must be greater than zero").into());
    }
    if min < 1024 {
        return Err(format!("{TEST_PORT_MIN_ENV} must be at least 1024").into());
    }
    let max_exclusive = u32::from(min) + u32::from(range);
    if max_exclusive > u32::from(u16::MAX) + 1 {
        return Err(format!("{TEST_PORT_MIN_ENV} + {TEST_PORT_RANGE_ENV} exceeds u16 port space").into());
    }
    Ok(TestPortAllocatorConfig { min, range })
}

fn test_port_allocator_config() -> Result<TestPortAllocatorConfig, Box<dyn std::error::Error + Send + Sync>> {
    parse_test_port_allocator_config(
        std::env::var(TEST_PORT_MIN_ENV).ok().as_deref(),
        std::env::var(TEST_PORT_RANGE_ENV).ok().as_deref(),
    )
}

fn advance_test_port(port: u16, config: TestPortAllocatorConfig) -> u16 {
    let offset = (port - config.min + 1) % config.range;
    config.min + offset
}

fn seeded_test_port(config: TestPortAllocatorConfig) -> u16 {
    let offset = (Uuid::new_v4().as_u128() % u128::from(config.range)) as u16;
    config.min + offset
}

fn read_next_test_port(config: TestPortAllocatorConfig) -> u16 {
    stdfs::read_to_string(TEST_PORT_COUNTER_PATH)
        .ok()
        .and_then(|value| value.trim().parse::<u16>().ok())
        .filter(|port| config.contains(port))
        .unwrap_or_else(|| seeded_test_port(config))
}

fn remove_stale_port_allocator_lock() {
    let Ok(metadata) = stdfs::metadata(TEST_PORT_LOCK_DIR) else {
        return;
    };
    let Ok(modified) = metadata.modified() else {
        return;
    };
    if modified.elapsed().is_ok_and(|elapsed| elapsed > TEST_PORT_LOCK_STALE_AFTER) {
        let _ = stdfs::remove_dir(TEST_PORT_LOCK_DIR);
    }
}

fn write_next_test_port(port: u16) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    stdfs::write(TEST_PORT_COUNTER_PATH, port.to_string())?;
    Ok(())
}

fn no_available_test_port_error(config: TestPortAllocatorConfig, attempts: u16, last_error: Option<&std::io::Error>) -> String {
    let max_inclusive = config.max_exclusive() - 1;
    let detail = last_error.map(|err| format!("; last bind error: {err}")).unwrap_or_default();
    format!(
        "no available E2E test port found in {}..={} after {} attempts{}",
        config.min, max_inclusive, attempts, detail
    )
}

pub(crate) fn capture_command_logs(
    command: &mut Command,
    log_path: Option<&str>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(log_path) = log_path else {
        return Ok(());
    };
    let file = stdfs::OpenOptions::new().create(true).append(true).open(log_path)?;
    let stderr_file = file.try_clone()?;
    command.stdout(Stdio::from(file)).stderr(Stdio::from(stderr_file));
    Ok(())
}

pub(crate) fn trusted_https_client(
    ca_pem: Vec<u8>,
) -> Result<aws_sdk_s3::config::SharedHttpClient, Box<dyn std::error::Error + Send + Sync>> {
    use aws_smithy_http_client::tls::{Provider, TlsContext, TrustStore, rustls_provider::CryptoMode};
    let tls = TlsContext::builder()
        .with_trust_store(TrustStore::empty().with_pem_certificate(ca_pem))
        .build()?;
    Ok(SmithyHttpClientBuilder::new()
        .tls_provider(Provider::Rustls(CryptoMode::AwsLc))
        .tls_context(tls)
        .build_https())
}

pub(crate) fn build_test_s3_config(
    endpoint_url: &str,
    access_key: &str,
    secret_key: &str,
    session_token: Option<&str>,
    provider_name: &'static str,
) -> Config {
    let credentials = Credentials::new(access_key, secret_key, session_token.map(str::to_owned), None, provider_name);
    let mut config = Config::builder()
        .credentials_provider(credentials)
        .region(Region::new("us-east-1"))
        .endpoint_url(endpoint_url)
        .force_path_style(true)
        .behavior_version_latest();

    if endpoint_url.starts_with("http://") {
        config = config.http_client(SmithyHttpClientBuilder::new().build_http());
    }

    config.build()
}

pub(crate) fn build_test_sts_client(
    endpoint_url: &str,
    access_key: &str,
    secret_key: &str,
    session_token: Option<&str>,
    provider_name: &'static str,
) -> aws_sdk_sts::Client {
    let mut config = aws_sdk_sts::Config::builder()
        .credentials_provider(aws_sdk_sts::config::Credentials::new(
            access_key,
            secret_key,
            session_token.map(str::to_owned),
            None,
            provider_name,
        ))
        .region(aws_sdk_sts::config::Region::new("us-east-1"))
        .endpoint_url(endpoint_url)
        .retry_config(aws_sdk_sts::config::retry::RetryConfig::standard().with_max_attempts(1))
        .behavior_version_latest();

    if endpoint_url.starts_with("http://") {
        config = config.http_client(SmithyHttpClientBuilder::new().build_http());
    }

    aws_sdk_sts::Client::from_conf(config.build())
}

pub fn workspace_root() -> PathBuf {
    let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    path.pop(); // e2e_test
    path.pop(); // crates
    path
}

pub fn local_http_client() -> HttpClient {
    HttpClient::builder()
        .no_proxy()
        .build()
        .expect("failed to build local reqwest client")
}

pub(crate) fn signal_process(pid: u32, signal: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let output = Command::new("kill").arg(format!("-{signal}")).arg(pid.to_string()).output()?;
    if output.status.success() {
        return Ok(());
    }

    Err(format!("kill -{signal} {pid} failed: {}", String::from_utf8_lossy(&output.stderr)).into())
}

#[cfg(windows)]
pub(crate) fn control_windows_child(child: &Child, action: &str) -> io::Result<()> {
    use std::os::windows::io::AsRawHandle;

    let python = std::env::var_os("RUSTFS_E2E_PYTHON")
        .ok_or_else(|| io::Error::other("Windows process control requires scripts/e2e_windows_ctrl_c.py --run"))?;
    let mut helper = Command::new(python)
        .args(["-I", "-S", "-c", include_str!("../../../scripts/e2e_windows_child.py")])
        .arg(child.as_raw_handle().addr().to_string())
        .arg(child.id().to_string())
        .arg(action)
        .spawn()?;
    let status = wait_for_control_helper(&mut helper, Duration::from_secs(5))?;
    if !status.success() {
        return Err(io::Error::other(format!("Windows child {action} failed: {status}")));
    }
    Ok(())
}

// Called from Drop as well as the test body. Bound both normal completion and
// cleanup without depending on a runtime that may already be shutting down.
#[cfg(windows)]
fn wait_for_control_helper(helper: &mut Child, limit: Duration) -> io::Result<std::process::ExitStatus> {
    let wait = |process: &mut Child, timeout: Duration| {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(status) = process.try_wait()? {
                return Ok(status);
            }
            if std::time::Instant::now() >= deadline {
                return Err(io::Error::new(ErrorKind::TimedOut, "Windows process control helper did not exit"));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    wait(helper, limit).map_err(|cause| {
        let kill = helper.kill();
        match wait(helper, WINDOWS_REAP_TIMEOUT) {
            Ok(_) => cause,
            Err(err) => io::Error::other(format!("{cause}; helper cleanup failed: {err} (kill: {kill:?})")),
        }
    })
}

/// Keep the original child borrowed through resume, including on early return.
pub(crate) struct SuspendedPeer<'a> {
    child: &'a Child,
    suspended: bool,
}

impl ClusterNode {
    pub(crate) fn suspend(&self) -> Result<SuspendedPeer<'_>, Box<dyn std::error::Error + Send + Sync>> {
        let child = self.process.as_ref().ok_or("peer process missing")?;
        #[cfg(not(windows))]
        signal_process(child.id(), "STOP")?;
        // The helper may have suspended the child before failing or timing out.
        // Arm cleanup before starting it so errors also attempt a resume.
        let peer = SuspendedPeer { child, suspended: true };
        #[cfg(windows)]
        control_windows_child(child, "suspend")?;
        Ok(peer)
    }
}

impl SuspendedPeer<'_> {
    pub(crate) fn resume(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.suspended {
            #[cfg(windows)]
            control_windows_child(self.child, "resume")?;
            #[cfg(not(windows))]
            signal_process(self.child.id(), "CONT")?;
            self.suspended = false;
        }
        Ok(())
    }
}

impl Drop for SuspendedPeer<'_> {
    fn drop(&mut self) {
        let _ = self.resume();
    }
}

pub(crate) async fn signed_s3_request(
    method: http::Method,
    url: &str,
    body: Option<String>,
    content_type: Option<&str>,
    access_key: &str,
    secret_key: &str,
) -> Result<reqwest::Response, Box<dyn std::error::Error + Send + Sync>> {
    signed_s3_request_with_headers(method, url, body, content_type, access_key, secret_key, &http::HeaderMap::new()).await
}

pub(crate) async fn signed_s3_request_with_headers(
    method: http::Method,
    url: &str,
    body: Option<String>,
    content_type: Option<&str>,
    access_key: &str,
    secret_key: &str,
    extra_headers: &http::HeaderMap,
) -> Result<reqwest::Response, Box<dyn std::error::Error + Send + Sync>> {
    signed_s3_request_with_session_token(
        &local_http_client(),
        method,
        url,
        body,
        content_type,
        SigningCredentials {
            access_key,
            secret_key,
            session_token: None,
        },
        extra_headers,
    )
    .await
}

struct SigningCredentials<'a> {
    access_key: &'a str,
    secret_key: &'a str,
    session_token: Option<&'a str>,
}

async fn signed_s3_request_with_session_token(
    client: &HttpClient,
    method: http::Method,
    url: &str,
    body: Option<String>,
    content_type: Option<&str>,
    credentials: SigningCredentials<'_>,
    extra_headers: &http::HeaderMap,
) -> Result<reqwest::Response, Box<dyn std::error::Error + Send + Sync>> {
    let uri = url.parse::<http::Uri>()?;
    let authority = uri.authority().ok_or("S3 URL missing authority")?.to_string();
    let payload_hash = body
        .as_deref()
        .filter(|_| uri.path().starts_with("/rustfs/admin/v5/"))
        .map(|value| rustfs_signer::request_signature_v4::payload_sha256(value.as_bytes()));
    let mut request = http::Request::builder()
        .method(method.clone())
        .uri(uri)
        .header(HOST, authority)
        .header("x-amz-content-sha256", payload_hash.as_deref().unwrap_or(UNSIGNED_PAYLOAD));
    if let Some(content_type) = content_type {
        request = request.header(CONTENT_TYPE, content_type);
    }
    for (name, value) in extra_headers {
        request = request.header(name, value);
    }

    let content_length = i64::try_from(body.as_ref().map_or(0, String::len)).map_err(|_| "S3 request body is too large")?;
    let signed = sign_v4(
        request.body(Body::empty())?,
        content_length,
        credentials.access_key,
        credentials.secret_key,
        credentials.session_token.unwrap_or_default(),
        "us-east-1",
    );

    let mut request = client.request(method, url);
    for (name, value) in signed.headers() {
        request = request.header(name, value);
    }
    if let Some(body) = body {
        request = request.body(body);
    }
    Ok(request.send().await?)
}

/// Signs and sends an admin HTTP request with the given credentials.
pub(crate) async fn admin_request(
    base_url: &str,
    method: http::Method,
    path_and_query: &str,
    body: Option<String>,
    access_key: &str,
    secret_key: &str,
) -> Result<(StatusCode, String), Box<dyn std::error::Error + Send + Sync>> {
    admin_request_with_session_token(base_url, method, path_and_query, body, access_key, secret_key, None).await
}

pub(crate) async fn admin_request_with_session_token(
    base_url: &str,
    method: http::Method,
    path_and_query: &str,
    body: Option<String>,
    access_key: &str,
    secret_key: &str,
    session_token: Option<&str>,
) -> Result<(StatusCode, String), Box<dyn std::error::Error + Send + Sync>> {
    let url = format!("{base_url}{path_and_query}");
    let content_type = body.as_ref().map(|_| "application/json");
    let response = signed_s3_request_with_session_token(
        &local_http_client(),
        method,
        &url,
        body,
        content_type,
        SigningCredentials {
            access_key,
            secret_key,
            session_token,
        },
        &http::HeaderMap::new(),
    )
    .await?;
    let status = response.status();
    let body = response.text().await?;
    Ok((status, body))
}

impl RustFSTestEnvironment {
    /// Sign and send a root request with this fixture's transport and trust roots.
    pub(crate) async fn signed_s3_request(
        &self,
        method: http::Method,
        url: &str,
        body: Option<String>,
        content_type: Option<&str>,
        headers: &http::HeaderMap,
    ) -> Result<reqwest::Response, Box<dyn std::error::Error + Send + Sync>> {
        signed_s3_request_with_session_token(
            &self.http_client_builder().build()?,
            method,
            url,
            body,
            content_type,
            SigningCredentials {
                access_key: &self.access_key,
                secret_key: &self.secret_key,
                session_token: None,
            },
            headers,
        )
        .await
    }
}

/// Sends a root-credential admin request to the fixture’s admin listener and returns its body.
pub(crate) async fn admin_ok(
    env: &RustFSTestEnvironment,
    method: http::Method,
    path_and_query: &str,
    body: Option<String>,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let base_url = env.admin_url();
    let url = format!("{base_url}{path_and_query}");
    let content_type = body.as_ref().map(|_| "application/json");
    let response = env
        .signed_s3_request(method.clone(), &url, body, content_type, &http::HeaderMap::new())
        .await?;
    let status = response.status();
    let response_body = response.text().await?;
    if !status.is_success() {
        return Err(format!("{method} {path_and_query} failed: {status} {response_body}").into());
    }
    Ok(response_body)
}

/// Replace direct policies using the access revision, independent of credential changes.
pub(crate) async fn set_user_policies(
    env: &RustFSTestEnvironment,
    user: &str,
    policies: &[&str],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let path = format!("/rustfs/admin/v5/users/{}", urlencoding::encode(user));
    let current = admin_ok(env, http::Method::GET, &format!("{path}?view=DETAIL"), None).await?;
    let current: serde_json::Value = serde_json::from_str(&current)?;
    assert_eq!(current["name"], format!("users/{user}"));
    let etag = current["accessEtag"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or("missing user access revision")?;
    let names: Vec<_> = policies.iter().map(|name| format!("policies/{name}")).collect();
    let updated = admin_ok(
        env,
        http::Method::POST,
        &format!("{path}:setAccess"),
        Some(serde_json::json!({"etag":etag,"policies":names}).to_string()),
    )
    .await?;
    let updated: serde_json::Value = serde_json::from_str(&updated)?;
    assert_eq!(updated["name"], current["name"]);
    assert!(updated["accessEtag"].as_str().is_some_and(|s| !s.is_empty()));
    Ok(())
}

/// Resolve the RustFS binary relative to the workspace.
pub fn rustfs_binary_path() -> PathBuf {
    rustfs_binary_path_with_features(requested_rustfs_build_features().as_deref())
}

fn selected_server_path(workspace: &Path) -> PathBuf {
    std::env::var_os("CARGO_BIN_EXE_rustfs")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            let target = std::env::var_os("CARGO_TARGET_DIR").map(PathBuf::from);
            resolve_rustfs_binary_path(workspace, target.as_deref())
        })
}

fn is_workspace_server(binary: &Path) -> bool {
    let selected = selected_server_path(&workspace_root());
    selected == binary || selected.canonicalize().is_ok_and(|path| path == binary)
}

fn resolve_rustfs_binary_path(workspace: &Path, configured_target_dir: Option<&Path>) -> PathBuf {
    let mut path = match configured_target_dir {
        Some(path) if path.is_absolute() => path.to_path_buf(),
        Some(path) => workspace.join(path),
        None => workspace.join("target"),
    };
    path.push(if cfg!(debug_assertions) { "debug" } else { "release" });
    path.push(format!("rustfs{}", std::env::consts::EXE_SUFFIX));
    path
}

/// Resolve the server verified by `scripts/e2e_binary.py run` for this test invocation.
/// Requested features are a required subset of the server's resolved Cargo features.
pub fn rustfs_binary_path_with_features(requested_features: Option<&str>) -> PathBuf {
    let workspace = workspace_root();
    let binary_path = selected_server_path(&workspace);
    let receipt_path = std::env::var_os("RUSTFS_E2E_BINARY_RECEIPT").map(PathBuf::from);
    receipt_path
        .ok_or_else(|| std::io::Error::new(ErrorKind::NotFound, "missing E2E run receipt"))
        .and_then(|receipt| verify_e2e_binary_receipt(&receipt, &workspace, &binary_path, requested_features))
        .unwrap_or_else(|error| {
            panic!(
                "E2E server prerequisite failed: {error}. Build with `python3 scripts/e2e_binary.py build --features <features>` and run tests with `python3 scripts/e2e_binary.py run --features <features> -- cargo nextest run ...`"
            )
        })
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct E2eBinaryReceipt {
    schema: u32,
    workspace: PathBuf,
    binary: PathBuf,
    size: u64,
    modified_ns: u128,
    features: Vec<String>,
}

fn receipt_path_matches(recorded: &Path, canonical: &Path) -> std::io::Result<bool> {
    if cfg!(windows) {
        // Python may remove the extended-length prefix that Rust's canonicalize adds.
        return Ok(recorded.is_absolute() && recorded.canonicalize()? == canonical);
    }
    Ok(recorded == canonical)
}

fn verify_e2e_binary_receipt(
    receipt_path: &Path,
    workspace: &Path,
    binary_path: &Path,
    requested_features: Option<&str>,
) -> std::io::Result<PathBuf> {
    let receipt: E2eBinaryReceipt = serde_json::from_slice(&stdfs::read(receipt_path)?)?;
    let binary = binary_path.canonicalize()?;
    let metadata = binary.metadata()?;
    let modified_ns = metadata
        .modified()?
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(std::io::Error::other)?
        .as_nanos();
    // The runner hashes source and binary before/after the entire suite. Each
    // nextest process checks only this invocation's path, features, and file stat.
    if receipt.schema != 1
        || !receipt_path_matches(&receipt.workspace, &workspace.canonicalize()?)?
        || !receipt_path_matches(&receipt.binary, &binary)?
        || !metadata.is_file()
        || receipt.size != metadata.len()
        || receipt.modified_ns != modified_ns
    {
        return Err(std::io::Error::new(
            ErrorKind::InvalidData,
            "E2E server differs from this run's verified binary",
        ));
    }
    if let Some(requested) = requested_features.and_then(normalize_rustfs_build_features)
        && requested
            .split(',')
            .any(|feature| !receipt.features.iter().any(|actual| actual == feature))
    {
        return Err(std::io::Error::new(
            ErrorKind::InvalidInput,
            "E2E server is missing a requested build feature",
        ));
    }
    Ok(binary)
}

pub fn requested_rustfs_build_features() -> Option<String> {
    std::env::var(ENV_RUSTFS_BUILD_FEATURES)
        .ok()
        .and_then(|value| normalize_rustfs_build_features(&value))
}

pub fn normalize_rustfs_build_features(features: &str) -> Option<String> {
    let features = features
        .split(',')
        .map(str::trim)
        .filter(|feature| !feature.is_empty())
        .map(str::to_ascii_lowercase)
        .collect::<Vec<_>>();

    if features.is_empty() { None } else { Some(features.join(",")) }
}

pub fn rustfs_build_feature_enabled(requested_features: Option<&str>, required_feature: &str) -> bool {
    let Some(requested_features) = requested_features.and_then(normalize_rustfs_build_features) else {
        return true;
    };

    requested_features
        .split(',')
        .any(|feature| feature.eq_ignore_ascii_case(RUSTFS_FULL_FEATURE) || feature.eq_ignore_ascii_case(required_feature))
}

fn awscurl_binary_path() -> PathBuf {
    std::env::var_os("AWSCURL_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("awscurl"))
}

fn verify_awscurl_path(path: &Path) -> std::io::Result<()> {
    let output = Command::new(path).arg("--help").output()?;
    if output.status.success() {
        return Ok(());
    }

    Err(std::io::Error::other(format!(
        "awscurl prerequisite check failed: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    )))
}

pub fn require_awscurl() -> std::io::Result<()> {
    verify_awscurl_path(&awscurl_binary_path())
}

// Global initialization
static INIT: Once = Once::new();

/// Initialize tracing for all E2E tests
pub fn init_logging() {
    INIT.call_once(|| {
        tracing_subscriber::fmt().with_env_filter("rustfs=info,e2e_test=debug").init();
    });
}

struct LoopbackTls {
    directory: tempfile::TempDir,
    certificate: reqwest::Certificate,
    certificate_pem: String,
    client: aws_sdk_s3::config::SharedHttpClient,
}

/// RustFS server environment for E2E testing
pub struct RustFSTestEnvironment {
    pub temp_dir: String,
    pub address: String,
    pub url: String,
    management_address: Option<String>,
    legacy_listener: bool,
    pub access_key: String,
    pub secret_key: String,
    pub process: Option<Child>,
    tls: Option<LoopbackTls>,
    /// When set, the spawned server's stdout+stderr are redirected (append) to
    /// this file instead of being inherited by the test process. Lets a test
    /// grep the child's logs (e.g. to confirm which GET reader path ran).
    pub capture_log_path: Option<String>,
    #[cfg(windows)]
    pub(crate) private_console: bool,
}

impl RustFSTestEnvironment {
    /// Create a new test environment with unique temporary directory and port
    pub async fn new() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let port = Self::find_available_port().await?;
        Self::with_address(&format!("127.0.0.1:{port}")).await
    }

    /// Start with separate data and management addresses when the test starts the server.
    pub(crate) async fn new_with_management() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::new().await?.with_management().await
    }

    pub(crate) async fn with_management(mut self) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        self.management_address = Some(self.allocate_management_address().await?);
        Ok(self)
    }

    /// Also allocate a private listener for tests that explicitly keep legacy S3 admin routing.
    pub(crate) async fn allocate_management_address(&self) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let data_port = self.address.parse::<SocketAddr>()?.port();
        let reserved = [data_port.saturating_sub(1), data_port, data_port.saturating_add(1)];
        let management_port = Self::find_available_port_excluding(&reserved).await?;
        Ok(format!("127.0.0.1:{management_port}"))
    }

    /// Return the configured management endpoint for a split-listener test.
    fn active_management_address(&self) -> Option<&str> {
        self.management_address.as_deref().filter(|_| !self.legacy_listener)
    }

    pub(crate) fn admin_address(&self) -> &str {
        self.active_management_address().unwrap_or(&self.address)
    }

    pub(crate) fn management_url(&self) -> io::Result<String> {
        let address = self
            .active_management_address()
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "fixture has no separate management listener"))?;
        let scheme = if self.tls.is_some() { "https" } else { "http" };
        Ok(format!("{scheme}://{address}"))
    }

    pub(crate) fn admin_url(&self) -> String {
        self.management_url().unwrap_or_else(|_| self.url.clone())
    }

    /// Use an isolated certificate for loopback tests that send customer keys.
    pub(crate) async fn new_https() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let mut env = Self::new().await?;
        let directory = tempfile::tempdir()?;
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()])?;
        let pem = cert.cert.pem();
        fs::write(directory.path().join("rustfs_cert.pem"), &pem).await?;
        fs::write(directory.path().join("rustfs_key.pem"), cert.signing_key.serialize_pem()).await?;
        env.url = format!("https://{}", env.address);
        env.tls = Some(LoopbackTls {
            directory,
            certificate: reqwest::Certificate::from_pem(pem.as_bytes())?,
            client: trusted_https_client(pem.as_bytes().to_vec())?,
            certificate_pem: pem,
        });
        Ok(env)
    }

    /// Create a new test environment with specific address
    pub async fn with_address(address: &str) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        // Keep the existing fixture location. Clap splits volume arguments on
        // spaces, and a Windows profile's TEMP directory may contain them.
        let temp_dir = std::path::absolute("/tmp")?
            .join(format!("rustfs_e2e_test_{}", Uuid::new_v4()))
            .into_os_string()
            .into_string()
            .map_err(|_| "test data directory must be valid UTF-8")?;
        fs::create_dir_all(&temp_dir).await?;
        let capture_log_path = configured_capture_log_path(&temp_dir);

        let url = format!("http://{address}");

        Ok(Self {
            temp_dir,
            address: address.to_string(),
            url,
            management_address: None,
            legacy_listener: false,
            access_key: fixture_access_key(DEFAULT_ACCESS_KEY),
            secret_key: DEFAULT_SECRET_KEY.to_string(),
            process: None,
            tls: None,
            capture_log_path,
            #[cfg(windows)]
            private_console: false,
        })
    }

    /// Find an available port for the test
    pub async fn find_available_port() -> Result<u16, Box<dyn std::error::Error + Send + Sync>> {
        Self::find_available_port_excluding(&[]).await
    }

    pub(crate) async fn find_available_port_excluding(excluded: &[u16]) -> Result<u16, Box<dyn std::error::Error + Send + Sync>> {
        Self::allocate_test_port(excluded, false).await
    }

    /// Vault dev mode also binds its cluster listener on the following port.
    pub(crate) async fn allocate_vault_port(&self) -> Result<u16, Box<dyn std::error::Error + Send + Sync>> {
        let data = self.address.parse::<SocketAddr>()?.port();
        let admin = self.admin_address().parse::<SocketAddr>()?.port();
        Self::allocate_test_port(&[data, admin], true).await
    }

    async fn allocate_test_port(excluded: &[u16], pair: bool) -> Result<u16, Box<dyn std::error::Error + Send + Sync>> {
        use std::net::TcpListener;
        // A cluster can reserve a port before the first single-node fixture exists.
        #[cfg(windows)]
        fs::create_dir_all("/tmp").await?;
        let _guard = PortAllocatorGuard::acquire().await?;
        let config = test_port_allocator_config()?;
        let mut next_port = read_next_test_port(config);
        let mut last_error = None;

        for _ in 0..config.range {
            let port = next_port;
            next_port = advance_test_port(next_port, config);
            let Some(last) = config.allocation_end(port, pair, excluded) else {
                continue;
            };
            match TcpListener::bind(("127.0.0.1", port)) {
                Ok(_listener) => {
                    if last != port
                        && let Err(err) = TcpListener::bind(("127.0.0.1", last))
                    {
                        last_error = Some(err);
                        continue;
                    }
                    write_next_test_port(advance_test_port(last, config))?;
                    return Ok(port);
                }
                Err(err) => last_error = Some(err),
            }
        }

        Err(no_available_test_port_error(config, config.range, last_error.as_ref()).into())
    }

    /// Kill any existing RustFS processes
    pub async fn cleanup_existing_processes(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        info!("Cleaning up any existing RustFS processes for {}", self.address);

        for pattern in [&self.address, &self.temp_dir] {
            let output = Command::new("pkill").args(["-f", pattern]).output();

            if let Ok(output) = output
                && output.status.success()
            {
                info!("Killed existing RustFS processes matching: {}", pattern);
                sleep(Duration::from_millis(250)).await;
            }
        }
        Ok(())
    }

    fn build_start_args<'a>(&'a self, extra_args: Vec<&'a str>) -> Vec<&'a str> {
        let mut args = vec![
            "--address",
            &self.address,
            "--access-key",
            &self.access_key,
            "--secret-key",
            &self.secret_key,
        ];

        args.extend(extra_args);
        args.push(&self.temp_dir);
        args
    }

    async fn start_rustfs_server_inner(
        &mut self,
        extra_args: Vec<&str>,
        extra_env: &[(&str, &str)],
        cleanup_existing: bool,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let binary_path = rustfs_binary_path();
        self.start_rustfs_server_inner_with_binary(&binary_path, extra_args, extra_env, cleanup_existing, false)
            .await
    }

    async fn start_rustfs_server_inner_with_binary(
        &mut self,
        binary_path: &Path,
        extra_args: Vec<&str>,
        extra_env: &[(&str, &str)],
        cleanup_existing: bool,
        read_quorum_only: bool,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if cleanup_existing {
            self.cleanup_existing_processes().await?;
        }

        // Pinned releases and tests that start their own Console choose their own listeners.
        self.legacy_listener =
            !is_workspace_server(binary_path) || extra_env.iter().any(|(key, _)| *key == "RUSTFS_CONSOLE_ADDRESS");
        if !self.legacy_listener && self.management_address.is_none() {
            self.management_address = Some(self.allocate_management_address().await?);
        }
        let args = self.build_start_args(extra_args);

        info!("Starting RustFS server with args: {:?}", args);

        let mut command = Command::new(binary_path);
        if let Some(require_tls) = fixture_ssec_require_tls(&self.url)
            && std::env::var_os("RUSTFS_SSE_C_REQUIRE_TLS").is_none()
        {
            command.env("RUSTFS_SSE_C_REQUIRE_TLS", require_tls);
        }
        command.env("RUST_LOG", "rustfs=info,rustfs_notify=debug");
        // Keep static pages disabled while the split fixture exercises signed management requests.
        command.env("RUSTFS_CONSOLE_ENABLE", "false");
        if let Some(tls) = &self.tls {
            command.env("RUSTFS_TLS_PATH", tls.directory.path());
        }
        for (key, value) in extra_env {
            command.env(key, value);
        }
        if let Some(address) = self.active_management_address() {
            command.env("RUSTFS_CONSOLE_ADDRESS", address);
            command.env("RUSTFS_ADMIN_LEGACY_ON_S3", "false");
        }
        capture_command_logs(&mut command, self.capture_log_path.as_deref())?;
        #[cfg(windows)]
        if self.private_console {
            use std::os::windows::process::CommandExt;
            const CREATE_NEW_CONSOLE: u32 = 0x10;
            command.creation_flags(CREATE_NEW_CONSOLE);
        }
        let process = command.args(&args).spawn()?;

        self.process = Some(process);

        let result = self.wait_for_server_ready_with_probe(read_quorum_only).await;
        if result.is_err() && !self.legacy_listener {
            self.stop_server();
        }
        result
    }

    /// Start a specific RustFS binary against this environment's isolated
    /// data directory. Upgrade tests use this to seed an old on-disk format
    /// before restarting the same environment with the workspace binary.
    pub async fn start_rustfs_server_from_binary(
        &mut self,
        binary_path: &Path,
        extra_args: Vec<&str>,
        extra_env: &[(&str, &str)],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.start_rustfs_server_inner_with_binary(binary_path, extra_args, extra_env, true, false)
            .await
    }

    /// Like [`Self::start_rustfs_server_from_binary`], but leaves other running RustFS processes
    /// alone, so that two servers of different binaries can be alive at once.
    pub async fn start_rustfs_server_from_binary_without_cleanup(
        &mut self,
        binary_path: &Path,
        extra_args: Vec<&str>,
        extra_env: &[(&str, &str)],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.start_rustfs_server_inner_with_binary(binary_path, extra_args, extra_env, false, false)
            .await
    }

    /// Start RustFS server with basic configuration
    pub async fn start_rustfs_server(&mut self, extra_args: Vec<&str>) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.start_rustfs_server_inner(extra_args, &[], true).await
    }

    /// Start RustFS server with extra child-process environment variables.
    pub async fn start_rustfs_server_with_env(
        &mut self,
        extra_args: Vec<&str>,
        extra_env: &[(&str, &str)],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.start_rustfs_server_inner(extra_args, extra_env, true).await
    }

    /// Start a degraded read-serving process using the node readiness probe.
    /// ListBuckets retains its namespace write-quorum requirement.
    pub async fn start_rustfs_server_with_env_at_read_quorum(
        &mut self,
        extra_args: Vec<&str>,
        extra_env: &[(&str, &str)],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let binary_path = rustfs_binary_path();
        self.start_rustfs_server_inner_with_binary(&binary_path, extra_args, extra_env, true, true)
            .await
    }

    /// Start RustFS server without cleaning up other running RustFS processes.
    ///
    /// This is useful for tests that need multiple independent RustFS instances
    /// alive at the same time.
    pub async fn start_rustfs_server_without_cleanup(
        &mut self,
        extra_args: Vec<&str>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.start_rustfs_server_inner(extra_args, &[], false).await
    }

    pub async fn start_rustfs_server_without_cleanup_with_env(
        &mut self,
        extra_env: &[(&str, &str)],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.start_rustfs_server_inner(vec![], extra_env, false).await
    }

    /// Wait for RustFS server to be ready.
    ///
    /// A listening TCP port is not sufficient here: the process may accept
    /// connections before the S3 stack is fully initialized, which causes
    /// early requests to fail intermittently. Treat readiness as "S3 API
    /// responds successfully" instead.
    ///
    /// Fails immediately if the spawned server process has already exited
    /// (e.g. a port bind failure) instead of polling out the full timeout.
    pub async fn wait_for_server_ready(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.wait_for_server_ready_with_probe(false).await
    }

    async fn wait_for_server_ready_with_probe(
        &mut self,
        read_quorum_only: bool,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        info!("Waiting for RustFS server to be ready on {}", self.address);
        let client = self.create_s3_client();
        let health_client = self
            .http_client_builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(2))
            .build()?;
        let management_health = self
            .active_management_address()
            .map(|_| format!("{}/health/ready", self.admin_url()));

        for i in 0..60 {
            if let Some(process) = self.process.as_mut()
                && let Ok(Some(status)) = process.try_wait()
            {
                return Err(format!("RustFS server process exited before becoming ready: {status}").into());
            }

            let ready = if read_quorum_only {
                health_client
                    .get(format!("{}/minio/health/ready", self.url))
                    .send()
                    .await
                    .is_ok_and(|response| response.status().is_success())
            } else {
                TcpStream::connect(&self.address).await.is_ok() && client.list_buckets().send().await.is_ok()
            };
            if ready {
                let management_ready = match &management_health {
                    Some(url) => health_client
                        .get(url)
                        .send()
                        .await
                        .is_ok_and(|response| response.status() == StatusCode::OK),
                    None => true,
                };
                if management_ready {
                    info!("✅ RustFS server is ready after {} attempts", i + 1);
                    return Ok(());
                }
            }

            if i == 59 {
                return Err("RustFS server failed to become ready within 60 seconds".into());
            }

            sleep(Duration::from_secs(1)).await;
        }

        Ok(())
    }

    pub(crate) fn tls_certificate_pem(&self) -> Option<&str> {
        self.tls.as_ref().map(|tls| tls.certificate_pem.as_str())
    }

    pub(crate) fn http_client_builder(&self) -> reqwest::ClientBuilder {
        let builder = HttpClient::builder().no_proxy();
        match &self.tls {
            Some(tls) => builder.tls_certs_only([tls.certificate.clone()]),
            None => builder,
        }
    }

    /// Create an AWS S3 client configured for this RustFS instance
    pub fn create_s3_client(&self) -> Client {
        self.create_s3_client_with_credentials(&self.access_key, &self.secret_key)
    }

    /// Create an AWS S3 client with explicit credentials for this RustFS instance.
    pub fn create_s3_client_with_credentials(&self, access_key: &str, secret_key: &str) -> Client {
        Client::from_conf(self.s3_config(access_key, secret_key))
    }

    pub(crate) fn s3_config(&self, access_key: &str, secret_key: &str) -> Config {
        let config = build_test_s3_config(&self.url, access_key, secret_key, None, "e2e-test");
        match &self.tls {
            Some(tls) => config.to_builder().http_client(tls.client.clone()).build(),
            None => config,
        }
    }

    /// Create test bucket
    pub async fn create_test_bucket(&self, bucket_name: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let s3_client = self.create_s3_client();
        s3_client.create_bucket().bucket(bucket_name).send().await?;
        info!("Created test bucket: {}", bucket_name);
        Ok(())
    }

    /// Delete test bucket
    pub async fn delete_test_bucket(&self, bucket_name: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let s3_client = self.create_s3_client();
        let _ = s3_client.delete_bucket().bucket(bucket_name).send().await;
        info!("Deleted test bucket: {}", bucket_name);
        Ok(())
    }

    /// Stop the RustFS server
    pub fn stop_server(&mut self) {
        if let Some(mut process) = self.process.take() {
            info!("Stopping RustFS server");
            if let Err(e) = process.kill() {
                error!("Failed to kill RustFS process: {}", e);
            } else {
                let _ = process.wait();
                info!("RustFS server stopped");
            }
        }
    }

    /// Restart this server in place, preserving its on-disk data directory,
    /// listen address, and credentials.
    ///
    /// Failure-recovery tests (backlog#1147 repl-5) need the *same* instance to
    /// come back up after a crash/stop with its persisted state intact:
    /// per-object replication status in `xl.meta`, the MRF recovery file, and
    /// resync metadata all live under `temp_dir`, which this method keeps. The
    /// address is reused too (the server sets `SO_REUSEADDR`/`SO_REUSEPORT`), so
    /// existing S3 clients keep working without reconfiguration.
    ///
    /// The previous process is stopped first. `cleanup_existing` is false so a
    /// sibling server sharing the harness (e.g. a replication target on another
    /// port) is left untouched — only this instance is recycled. Pass the same
    /// `extra_args` / `extra_env` the instance was originally started with;
    /// background tasks read their env once at startup.
    pub async fn restart_server_preserving_data(
        &mut self,
        extra_args: Vec<&str>,
        extra_env: &[(&str, &str)],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.stop_server();
        self.start_rustfs_server_inner(extra_args, extra_env, false).await
    }
}

impl Drop for RustFSTestEnvironment {
    fn drop(&mut self) {
        self.stop_server();

        // Clean up temp directory
        if let Err(e) = std::fs::remove_dir_all(&self.temp_dir) {
            warn!("Failed to clean up temp directory {}: {}", self.temp_dir, e);
        }
    }
}

/// Short-interval replication timing overrides for fast e2e runs
/// (backlog#1147 repl-4).
///
/// Returns the full set of replication background-loop env vars with
/// millisecond values so failure-recovery scenarios converge in seconds
/// instead of the production defaults (health check 5s, MRF flush 10s,
/// resync retry poll up to 60s). Pass to
/// [`RustFSTestEnvironment::start_rustfs_server_with_env`] as
/// `&replication_fast_env()`. The server reads each value once at background
/// task startup, so the vars must be set before the process starts. Values
/// below 10ms are clamped server-side to avoid busy-spin.
pub fn replication_fast_env() -> Vec<(&'static str, &'static str)> {
    // Env var names mirror `crates/ecstore/src/bucket/replication/replication_timing.rs`
    // (this is a process-boundary contract: the vars are passed to the spawned
    // server, not consumed in-process). The names are pinned by the
    // `env_var_names_are_a_cross_process_contract` test in that module.
    vec![
        ("RUSTFS_REPL_HEALTH_CHECK_INTERVAL_MS", "200"),
        ("RUSTFS_REPL_MRF_FLUSH_INTERVAL_MS", "100"),
        ("RUSTFS_REPL_RESYNC_POLL_MAX_MS", "250"),
    ]
}

async fn execute_awscurl_with_service(
    url: &str,
    method: &str,
    body: Option<&str>,
    access_key: &str,
    secret_key: &str,
    service: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let mut args = vec![
        "--fail-with-body",
        "--service",
        service,
        "--region",
        "us-east-1",
        "--access_key",
        access_key,
        "--secret_key",
        secret_key,
        "-X",
        method,
        url,
    ];

    if let Some(body_content) = body {
        args.extend(&["-d", body_content]);
    }

    info!("Executing awscurl: {} {} (service={})", method, url, service);
    let awscurl_path = awscurl_binary_path();
    let output = Command::new(&awscurl_path).args(&args).output()?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        return Err(format!("awscurl failed: stderr='{stderr}', stdout='{stdout}'").into());
    }

    let response = String::from_utf8_lossy(&output.stdout).to_string();
    Ok(response)
}

/// Utility function to execute awscurl commands (SigV4 service `s3` for admin APIs).
pub async fn execute_awscurl(
    url: &str,
    method: &str,
    body: Option<&str>,
    access_key: &str,
    secret_key: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    execute_awscurl_with_service(url, method, body, access_key, secret_key, "s3").await
}

/// `POST` with SigV4 `--service sts` and explicit `Content-Type: application/x-www-form-urlencoded`.
///
/// RustFS uses this content type to recognize an STS query on `POST /`.
pub async fn awscurl_post_sts_form_urlencoded(
    url: &str,
    body: &str,
    access_key: &str,
    secret_key: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let args = vec![
        "--fail-with-body",
        "--service",
        "sts",
        "--region",
        "us-east-1",
        "--access_key",
        access_key,
        "--secret_key",
        secret_key,
        "-H",
        "Content-Type: application/x-www-form-urlencoded",
        "-X",
        "POST",
        url,
        "-d",
        body,
    ];

    info!(
        "Executing awscurl: POST {} (service=sts, Content-Type=application/x-www-form-urlencoded)",
        url
    );
    let awscurl_path = awscurl_binary_path();
    let output = Command::new(&awscurl_path).args(&args).output()?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        return Err(format!("awscurl failed: stderr='{stderr}', stdout='{stdout}'").into());
    }

    let response = String::from_utf8_lossy(&output.stdout).to_string();
    Ok(response)
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(xml[start..end].to_string())
}

/// Returns `(access_key, secret_key, session_token)` from an STS `AssumeRole` XML response.
pub fn parse_assume_role_credentials(xml: &str) -> Result<(String, String, String), Box<dyn std::error::Error + Send + Sync>> {
    let access_key = extract_xml_tag(xml, "AccessKeyId").ok_or("missing AccessKeyId in AssumeRole response")?;
    let secret_key = extract_xml_tag(xml, "SecretAccessKey").ok_or("missing SecretAccessKey in AssumeRole response")?;
    let session_token = extract_xml_tag(xml, "SessionToken").ok_or("missing SessionToken in AssumeRole response")?;
    Ok((access_key, secret_key, session_token))
}

/// Helper function for POST requests
pub async fn awscurl_post(
    url: &str,
    body: &str,
    access_key: &str,
    secret_key: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    execute_awscurl(url, "POST", Some(body), access_key, secret_key).await
}

/// Helper function for GET requests
pub async fn awscurl_get(
    url: &str,
    access_key: &str,
    secret_key: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    execute_awscurl(url, "GET", None, access_key, secret_key).await
}

/// Helper function for PUT requests
pub async fn awscurl_put(
    url: &str,
    body: &str,
    access_key: &str,
    secret_key: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    execute_awscurl(url, "PUT", Some(body), access_key, secret_key).await
}

/// Helper function for DELETE requests
pub async fn awscurl_delete(
    url: &str,
    access_key: &str,
    secret_key: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    execute_awscurl(url, "DELETE", None, access_key, secret_key).await
}

/// Cluster topology declaration for a `RustFSTestClusterEnvironment`.
///
/// Describes how many nodes to launch, how many data drives each node exposes,
/// and how those nodes are grouped into erasure pools. The topology drives both
/// on-disk directory creation and the `RUSTFS_VOLUMES` string assembled for the
/// node processes.
///
/// # Single-host expressibility constraints
///
/// The harness runs every node on `127.0.0.1` with a distinct port, so the
/// `RUSTFS_VOLUMES` string can only use the two forms the server parser accepts
/// on a single machine (verified against `ecstore` `DisksLayout::from_volumes`):
///
/// * **Single pool** — every `(node, drive)` endpoint listed explicitly, no
///   ellipses. This is the legacy form and yields exactly one pool spanning all
///   nodes and drives (`DistErasure`). Any `drives_per_node >= 1` works.
/// * **Multiple pools** — one ellipses arg per pool. A pool argument is a single
///   URL template, so it can enumerate several drives on *one* host but cannot
///   enumerate multiple distinct-port hosts. A pool that spanned two localhost
///   nodes would need a host ellipses (`127.0.0.1:900{0...1}`), which forces the
///   *same* on-disk path across those ports and collides physically. Therefore
///   every pool in a multi-pool topology owns exactly one node. In addition, the
///   parser rejects a single-drive ellipses pool (`drive{0...0}`), so a
///   multi-pool topology requires `drives_per_node >= 2`.
///
/// Genuine multi-node pools (a pool striped across several hosts) require real
/// multi-host infrastructure and are deferred to the nightly cluster CI lane
/// (backlog #1313 / #1314); they are intentionally not expressible here.
#[derive(Clone, Debug)]
pub struct ClusterTopology {
    /// Number of node processes to launch.
    pub node_count: usize,
    /// Number of independent data drives (directories) each node exposes.
    pub drives_per_node: usize,
    /// Pool membership as a list of node-index groups. An empty vector means a
    /// single pool spanning every node.
    pub pools: Vec<Vec<usize>>,
}

impl ClusterTopology {
    /// Single pool, one drive per node — identical to the historical
    /// `RustFSTestClusterEnvironment::new` layout.
    pub fn single_pool(node_count: usize) -> Self {
        Self {
            node_count,
            drives_per_node: 1,
            pools: Vec::new(),
        }
    }

    /// Single pool with `drives_per_node` drives on every node. The pool spans
    /// all nodes and all drives (one `DistErasure` pool).
    pub fn single_pool_multidrive(node_count: usize, drives_per_node: usize) -> Self {
        Self {
            node_count,
            drives_per_node,
            pools: Vec::new(),
        }
    }

    /// Multi-pool topology where every pool owns exactly one node. `pools` lists
    /// the node index backing each pool (e.g. `vec![vec![0], vec![1]]` for a
    /// two-pool cluster). Requires `drives_per_node >= 2` (see the type-level
    /// note on single-host expressibility).
    pub fn per_node_pools(drives_per_node: usize, pools: Vec<Vec<usize>>) -> Self {
        let node_count = pools.iter().flatten().copied().max().map(|m| m + 1).unwrap_or(0);
        Self {
            node_count,
            drives_per_node,
            pools,
        }
    }

    /// Normalized pool membership: an empty `pools` becomes a single pool over
    /// all node indices.
    fn normalized_pools(&self) -> Vec<Vec<usize>> {
        if self.pools.is_empty() {
            vec![(0..self.node_count).collect()]
        } else {
            self.pools.clone()
        }
    }

    /// Validate that the topology is expressible on a single localhost machine.
    fn validate(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.node_count == 0 {
            return Err("Node count must be greater than zero".into());
        }
        if self.drives_per_node == 0 {
            return Err("drives_per_node must be greater than zero".into());
        }

        let pools = self.normalized_pools();

        // Every referenced node index must be in range.
        for (pool_idx, nodes) in pools.iter().enumerate() {
            if nodes.is_empty() {
                return Err(format!("pool {pool_idx} has no nodes").into());
            }
            for &n in nodes {
                if n >= self.node_count {
                    return Err(format!("pool {pool_idx} references node {n} but node_count is {}", self.node_count).into());
                }
            }
        }

        // Each node must belong to exactly one pool.
        let mut seen = vec![0usize; self.node_count];
        for nodes in &pools {
            for &n in nodes {
                seen[n] += 1;
            }
        }
        for (n, count) in seen.iter().enumerate() {
            match count {
                0 => return Err(format!("node {n} is not assigned to any pool").into()),
                1 => {}
                _ => return Err(format!("node {n} is assigned to more than one pool").into()),
            }
        }

        // Multi-pool constraints imposed by the single-host RUSTFS_VOLUMES syntax.
        if pools.len() > 1 {
            if self.drives_per_node < 2 {
                return Err(
                    "multi-pool topology requires drives_per_node >= 2 (the server parser rejects a single-drive ellipses pool)"
                        .into(),
                );
            }
            for (pool_idx, nodes) in pools.iter().enumerate() {
                if nodes.len() != 1 {
                    return Err(format!(
                        "pool {pool_idx} spans {} nodes; a pool striped across multiple localhost nodes is not expressible (needs host ellipses, which collides on shared paths). Use one node per pool, or the nightly multi-host lane (backlog #1313/#1314).",
                        nodes.len()
                    )
                    .into());
                }
            }
        }

        Ok(())
    }
}

/// Represents a single RustFS server instance in a test cluster.
///
/// Each `ClusterNode` tracks the node's network address, base URL for
/// S3-compatible requests, on-disk data directories, and the underlying
/// child process handle when the node is running.
pub struct ClusterNode {
    pub address: String,
    pub url: String,
    management_address: Option<SocketAddr>,
    legacy_listener: bool,
    /// Primary data directory for the node. For single-drive nodes this is the
    /// node's only drive; for multi-drive nodes it is the first drive. Kept as a
    /// stable field so existing single-drive tests continue to compile.
    pub data_dir: String,
    /// All data drives exposed by this node (`data_dirs[0] == data_dir`).
    pub data_dirs: Vec<String>,
    /// Index of the pool this node belongs to.
    pub pool_idx: usize,
    pub process: Option<Child>,
}

impl ClusterNode {
    /// Only a node explicitly started from the previous binary uses the historical contract.
    pub(crate) fn admin_path<'a>(&self, current: &'a str, previous: &'a str) -> &'a str {
        if self.legacy_listener { previous } else { current }
    }

    fn management_url(&self) -> Option<String> {
        let scheme = if self.url.starts_with("https://") { "https" } else { "http" };
        self.management_address
            .filter(|_| !self.legacy_listener)
            .map(|address| format!("{scheme}://{address}"))
    }

    /// Use the dedicated management listener when configured, or the shared listener on legacy fixtures.
    pub(crate) fn admin_url(&self) -> String {
        self.management_url().unwrap_or_else(|| self.url.clone())
    }
}

/// Encode a local drive as a URL path without letting its drive letter join the port.
pub(crate) fn volume_url_path(dir: &str) -> String {
    let url = url::Url::from_file_path(dir).expect("cluster drives use absolute paths");
    assert!(!url.has_host(), "cluster drives must be local");
    url.path().to_owned()
}

/// Keep one volume URL usable by RustFS 1.0.1 and current nodes during an upgrade.
pub(crate) fn upgrade_volume_url_path(dir: &str) -> String {
    let path = volume_url_path(dir);
    // 1.0.1 leaves the leading slash in /C:/..., which Windows rejects.
    // Decode to the local DOS device path //.\C:\... instead. The encoded
    // separator after the dot keeps the URL parser from removing the dot.
    #[cfg(windows)]
    let path = format!("//.%5C{}", path[1..].replace('/', "%5C").replace(':', "%3A"));
    path
}

/// Test environment for managing a multi-node RustFS cluster.
///
/// `RustFSTestClusterEnvironment` is responsible for starting and stopping
/// a group of `ClusterNode`s, managing their temporary storage directory,
/// and providing the shared access and secret keys used by tests to
/// interact with the cluster.
pub struct RustFSTestClusterEnvironment {
    pub nodes: Vec<ClusterNode>,
    pub temp_dir: String,
    pub access_key: String,
    pub secret_key: String,
    pub extra_env: Vec<(String, String)>,
    pub node_extra_env: Vec<Vec<(String, String)>>,
    pub node_capture_log_paths: Vec<Option<String>>,
    pub topology: ClusterTopology,
    /// Optional socket proxies used for the corresponding node's volume
    /// endpoints. Proxies must be installed before [`Self::start`].
    volume_proxy_addresses: Vec<Option<SocketAddr>>,
    tls_ca_pem: Option<Vec<u8>>,
    retain_data: bool,
}

impl RustFSTestClusterEnvironment {
    /// Create a new RustFS test cluster environment with the specified number of nodes.
    ///
    /// Generates a unique temporary root directory for the cluster, allocates an available TCP port
    /// for each node, creates an independent data directory for every node, and initializes basic
    /// cluster node configurations (node processes are not started at this stage).
    ///
    /// # Arguments
    ///
    /// * `node_count` - The number of nodes to create in the cluster, must be a positive integer
    ///   (an empty cluster will cause errors in subsequent startup operations).
    ///
    /// # Returns
    ///
    /// * `Ok(Self)` - A new instance of `RustFSTestClusterEnvironment` with initialized node
    ///   configurations and temporary directory info on success.
    /// * `Err(Box<dyn Error + Send + Sync>)` - An error if any step fails, such as temporary
    ///   directory creation failure or available port lookup failure.
    pub async fn new(node_count: usize) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::with_topology(ClusterTopology::single_pool(node_count)).await
    }

    /// Create a RustFS test cluster environment from an explicit topology.
    ///
    /// Allocates a unique temporary root directory, an available TCP port per
    /// node, and one data directory per drive. The topology is validated up front
    /// (node/pool assignment, single-host multi-pool constraints); node processes
    /// are not started at this stage.
    ///
    /// When the topology exposes more than one local drive on a node (multi-drive
    /// or multi-pool layouts), `RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true` is added to
    /// every node's environment: those drives live on the same temp filesystem, so
    /// the server's distinct-physical-disk safety check would otherwise reject
    /// startup. Single-drive single-pool clusters keep the historical environment
    /// unchanged.
    pub async fn with_topology(topology: ClusterTopology) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        topology.validate()?;

        let temp_dir = std::env::temp_dir()
            .join(format!("rustfs_cluster_test_{}", Uuid::new_v4()))
            .to_string_lossy()
            .into_owned();
        fs::create_dir_all(&temp_dir).await?;

        // Map every node to its owning pool index.
        let pools = topology.normalized_pools();
        let mut pool_of_node = vec![0usize; topology.node_count];
        for (pool_idx, nodes) in pools.iter().enumerate() {
            for &n in nodes {
                pool_of_node[n] = pool_idx;
            }
        }

        let multidrive = topology.drives_per_node > 1;

        let mut nodes = Vec::with_capacity(topology.node_count);
        for (i, &pool_idx) in pool_of_node.iter().enumerate() {
            let port = RustFSTestEnvironment::find_available_port().await?;
            let address = format!("127.0.0.1:{}", port);
            let url = format!("http://{}", address);

            // Single-drive nodes keep the historical `{temp}/node{i}` path so
            // existing tests (and their on-disk assertions) are unaffected.
            // Multi-drive nodes nest one `drive{d}` directory per drive so the
            // ellipses form `drive{0...N-1}` can address them.
            let data_dirs: Vec<String> = if multidrive {
                (0..topology.drives_per_node)
                    .map(|d| format!("{}/node{}/drive{}", temp_dir, i, d))
                    .collect()
            } else {
                vec![format!("{}/node{}", temp_dir, i)]
            };
            for dir in &data_dirs {
                fs::create_dir_all(dir).await?;
            }

            nodes.push(ClusterNode {
                address,
                url,
                management_address: None,
                legacy_listener: false,
                data_dir: data_dirs[0].clone(),
                data_dirs,
                pool_idx,
                process: None,
            });
        }

        let mut extra_env = Vec::new();
        extra_env.push(("RUSTFS_RPC_SECRET".to_string(), String::new()));
        if multidrive {
            extra_env.push(("RUSTFS_UNSAFE_BYPASS_DISK_CHECK".to_string(), "true".to_string()));
        }

        let node_count = topology.node_count;
        Ok(Self {
            nodes,
            temp_dir,
            access_key: fixture_access_key("rustfs-cluster-test-access"),
            secret_key: "rustfs-cluster-test-secret".to_string(),
            extra_env,
            node_extra_env: vec![Vec::new(); topology.node_count],
            node_capture_log_paths: vec![None; topology.node_count],
            topology,
            volume_proxy_addresses: vec![None; node_count],
            tls_ca_pem: None,
            retain_data: false,
        })
    }

    /// Allocate a distinct management listener for each stopped node, retaining it across restarts.
    pub(crate) async fn enable_management_listeners(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if !self.all_stopped() {
            return Err("configure cluster management listeners before starting nodes".into());
        }
        if self.nodes.iter().all(|node| node.management_address.is_some()) {
            return Ok(());
        }

        let data_ports = self.allocated_ports()?;
        let mut excluded: Vec<_> = data_ports
            .iter()
            .flat_map(|port| [port.saturating_sub(1), *port, port.saturating_add(1)])
            .collect();
        let mut management_addresses = Vec::with_capacity(self.nodes.len());
        for node in &self.nodes {
            if let Some(address) = node.management_address {
                management_addresses.push(address);
                continue;
            }
            let port = RustFSTestEnvironment::find_available_port_excluding(&excluded).await?;
            excluded.push(port);
            management_addresses.push(SocketAddr::from(([127, 0, 0, 1], port)));
        }
        for (node, address) in self.nodes.iter_mut().zip(management_addresses) {
            node.management_address = Some(address);
        }
        Ok(())
    }

    fn allocated_ports(&self) -> Result<Vec<u16>, std::net::AddrParseError> {
        let mut ports = Vec::with_capacity(self.nodes.len() * 2);
        for node in &self.nodes {
            ports.push(node.address.parse::<SocketAddr>()?.port());
            if let Some(address) = node.management_address {
                ports.push(address.port());
            }
        }
        Ok(ports)
    }

    /// Preserve this cluster's directories, including evidence from failed tests.
    #[cfg(all(feature = "catalog-fault-worker", unix))]
    pub(crate) fn retain_data(&mut self) -> io::Result<()> {
        if self.nodes.iter().any(|node| node.process.is_some()) {
            return Err(io::Error::new(ErrorKind::InvalidInput, "select data retention before starting nodes"));
        }
        self.retain_data = true;
        Ok(())
    }

    /// Configure verified HTTPS for both volume endpoints and S3 clients.
    /// The bundle must be generated before any node starts.
    pub async fn enable_tls(&mut self, directory: &Path) -> std::io::Result<()> {
        if self.nodes.iter().any(|node| node.process.is_some()) {
            return Err(std::io::Error::new(
                ErrorKind::InvalidInput,
                "configure cluster TLS before starting nodes",
            ));
        }
        let directory = fs::canonicalize(directory).await?;
        let ca_pem = fs::read(directory.join("ca.crt")).await?;
        reqwest::Certificate::from_pem(&ca_pem).map_err(|error| std::io::Error::new(ErrorKind::InvalidData, error))?;
        self.set_env(
            "RUSTFS_TLS_PATH",
            directory
                .to_str()
                .ok_or_else(|| std::io::Error::new(ErrorKind::InvalidInput, "TLS directory is not UTF-8"))?,
        );
        for node in &mut self.nodes {
            node.url = format!("https://{}", node.address);
        }
        self.tls_ca_pem = Some(ca_pem);
        Ok(())
    }

    /// Disable TLS on a stopped cluster, switching node URLs back to `http://`
    /// and removing `RUSTFS_TLS_PATH` from cluster process environment overrides.
    pub fn disable_tls(&mut self) -> std::io::Result<()> {
        if self.nodes.iter().any(|node| node.process.is_some()) {
            return Err(std::io::Error::new(
                ErrorKind::InvalidInput,
                "disable cluster TLS only while all nodes are stopped",
            ));
        }
        self.extra_env.retain(|(key, _)| key != "RUSTFS_TLS_PATH");
        for node_env in &mut self.node_extra_env {
            node_env.retain(|(key, _)| key != "RUSTFS_TLS_PATH");
        }
        for node in &mut self.nodes {
            node.url = format!("http://{}", node.address);
        }
        self.tls_ca_pem = None;
        Ok(())
    }

    /// Add an extra environment variable applied to every cluster node process.
    pub fn set_env<K, V>(&mut self, key: K, value: V)
    where
        K: Into<String>,
        V: Into<String>,
    {
        self.extra_env.push((key.into(), value.into()));
    }

    /// Add an extra environment variable applied to a single cluster node.
    pub fn set_node_env<K, V>(
        &mut self,
        node_idx: usize,
        key: K,
        value: V,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
    where
        K: Into<String>,
        V: Into<String>,
    {
        self.ensure_node_index(node_idx)?;
        self.node_extra_env[node_idx].push((key.into(), value.into()));
        Ok(())
    }

    /// Capture stdout+stderr for a single cluster node process.
    pub fn set_node_capture_log_path<P>(
        &mut self,
        node_idx: usize,
        path: P,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
    where
        P: Into<String>,
    {
        self.ensure_node_index(node_idx)?;
        self.node_capture_log_paths[node_idx] = Some(path.into());
        Ok(())
    }

    fn ensure_node_index(&self, node_idx: usize) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if node_idx >= self.nodes.len() {
            return Err(format!("node_idx {node_idx} is invalid").into());
        }
        Ok(())
    }

    /// Build the `RUSTFS_VOLUMES` argument string for the cluster's topology.
    ///
    /// * **Single pool** — every `(node, drive)` endpoint is listed explicitly and
    ///   space-joined. With no ellipses the server parser collapses them into one
    ///   legacy pool spanning all nodes and drives.
    /// * **Multiple pools** — each pool (exactly one node) contributes one ellipses
    ///   argument `http://<addr><node-base>/drive{0...N-1}`; the space-separated
    ///   arguments become one pool each.
    ///
    /// The server splits `RUSTFS_VOLUMES` on spaces (`value_delimiter = ' '`), which
    /// this assembly matches, and the resulting layout is verified against the
    /// `ecstore` parser in the unit tests below.
    /// Public view of the assembled `RUSTFS_VOLUMES` string, so tests can assert
    /// the pool/drive layout without starting node processes.
    pub fn rustfs_volumes_arg(&self) -> String {
        self.build_volumes_arg()
    }

    /// Start a socket proxy for one node's volume endpoints and route all
    /// subsequent `RUSTFS_VOLUMES` references for that node through it.
    ///
    /// Call this before [`Self::start`], then use the returned proxy's
    /// [`crate::fault_proxy::FaultProxy::set_mode`] to inject latency,
    /// blackhole, or one-way partition faults. The node's own listen address
    /// remains direct, so S3 clients can still reach it while peer disk/RPC
    /// traffic is steered through the proxy.
    pub async fn start_volume_proxy_for_node(
        &mut self,
        node_idx: usize,
    ) -> Result<crate::fault_proxy::FaultProxy, Box<dyn std::error::Error + Send + Sync>> {
        self.ensure_node_index(node_idx)?;
        if self.volume_proxy_addresses[node_idx].is_some() {
            return Err(format!("a volume proxy is already configured for node {node_idx}").into());
        }
        let target = self.nodes[node_idx].address.parse::<SocketAddr>()?;
        // Endpoint locality and RPC audience both use the advertised authority.
        // Keep the node's port while the second loopback IP separates the proxy
        // listener from the direct IPv4 server and S3 client address.
        let listen = SocketAddr::from((Ipv6Addr::LOCALHOST, target.port()));
        let proxy = crate::fault_proxy::FaultProxy::start_on(listen, target).await?;
        self.volume_proxy_addresses[node_idx] = Some(proxy.local_addr());
        Ok(proxy)
    }

    /// Route internode traffic through a method-aware HTTP proxy.
    pub(crate) async fn start_rpc_proxy_for_node(
        &mut self,
        node_idx: usize,
    ) -> io::Result<crate::rpc_fault_proxy::RpcFaultProxy> {
        self.ensure_node_index(node_idx)
            .map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))?;
        if self.volume_proxy_addresses[node_idx].is_some() {
            return Err(io::Error::new(
                ErrorKind::AlreadyExists,
                format!("a volume proxy is already configured for node {node_idx}"),
            ));
        }
        let target = self.nodes[node_idx]
            .address
            .parse::<SocketAddr>()
            .map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))?;
        let listen = SocketAddr::from((Ipv6Addr::LOCALHOST, target.port()));
        let proxy = crate::rpc_fault_proxy::RpcFaultProxy::start_on(listen, target).await?;
        self.volume_proxy_addresses[node_idx] = Some(proxy.local_addr());
        Ok(proxy)
    }

    fn volume_address(&self, node_idx: usize) -> String {
        self.volume_proxy_addresses[node_idx]
            .map(|address| address.to_string())
            .unwrap_or_else(|| self.nodes[node_idx].address.clone())
    }

    fn build_explicit_volumes_arg(&self, scheme: &str, volume_path: fn(&str) -> String) -> String {
        self.nodes
            .iter()
            .enumerate()
            .flat_map(|(node_idx, node)| {
                let address = self.volume_address(node_idx);
                node.data_dirs
                    .iter()
                    .map(move |dir| format!("{scheme}://{address}{}", volume_path(dir)))
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// Retain the same on-wire disk identities across Windows upgrade restarts.
    #[cfg(windows)]
    pub(crate) fn use_upgrade_volume_paths(&mut self) {
        assert_eq!(self.topology.normalized_pools().len(), 1, "upgrade fixture uses a single pool");
        let volumes = self.build_explicit_volumes_arg("http", upgrade_volume_url_path);
        self.set_env("RUSTFS_VOLUMES", volumes);
    }

    fn build_volumes_arg(&self) -> String {
        let pools = self.topology.normalized_pools();
        let scheme = if self.tls_ca_pem.is_some() { "https" } else { "http" };

        if pools.len() <= 1 {
            // Single pool: explicit enumeration of every drive on every node.
            return self.build_explicit_volumes_arg(scheme, volume_url_path);
        }

        // Multi-pool: one ellipses argument per single-node pool. The drive
        // directories are `<temp>/node{i}/drive{0..N-1}`, so the ellipses base is
        // the shared parent of the node's drives.
        pools
            .iter()
            .map(|nodes| {
                let node_idx = nodes[0];
                let node = &self.nodes[node_idx];
                let first_drive = volume_url_path(&node.data_dir);
                let (base, _) = first_drive.rsplit_once('/').expect("pool drive has a parent");
                format!(
                    "{scheme}://{}{}/drive{{0...{}}}",
                    self.volume_address(node_idx),
                    base,
                    self.topology.drives_per_node - 1
                )
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// Start all node processes in the RustFS cluster and wait for the cluster service to be ready.
    ///
    /// Spawns a RustFS binary process for each node with necessary environment variable configurations,
    /// first waits for each node's TCP port to be reachable, then verifies the cluster's S3-compatible
    /// service availability via the S3 API.
    ///
    /// # Returns
    ///
    /// * `Ok(())` - All nodes start successfully and the cluster S3 service is ready for requests.
    /// * `Err(Box<dyn Error + Send + Sync>)` - An error if process spawning fails, TCP port readiness
    ///   times out, or cluster service readiness times out.
    pub async fn start(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let binary_path = rustfs_binary_path();
        self.start_with_binary(&binary_path).await
    }

    /// Start every cluster node with a specific RustFS binary.
    ///
    /// Launchers can opt into the same management listeners as the workspace server.
    pub async fn start_with_binary(&mut self, binary_path: &Path) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.start_cluster(binary_path, false).await
    }

    /// A full rollback keeps the reserved ports, but the previous release only serves the shared listener.
    pub(crate) async fn start_with_previous_binary(
        &mut self,
        binary_path: &Path,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.start_cluster(binary_path, true).await
    }

    async fn start_cluster(
        &mut self,
        binary_path: &Path,
        legacy_listener: bool,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if !self.all_stopped() {
            return Err("stop all cluster nodes before starting the cluster".into());
        }
        if !legacy_listener && is_workspace_server(binary_path) {
            self.enable_management_listeners().await?;
        }
        let result = self.start_all_nodes(binary_path, legacy_listener).await;
        if result.is_err() {
            self.stop();
        }
        result
    }

    async fn start_all_nodes(
        &mut self,
        binary_path: &Path,
        legacy_listener: bool,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let volumes_arg = self.build_volumes_arg();

        for node_idx in 0..self.nodes.len() {
            self.spawn_node(node_idx, binary_path, &volumes_arg, legacy_listener)?;
        }

        for node_idx in 0..self.nodes.len() {
            self.wait_for_node_ready(node_idx).await?;
        }

        for node_idx in 0..self.nodes.len() {
            self.wait_for_node_service_ready(node_idx).await?;
        }

        Ok(())
    }

    /// Start one node process using the cluster's existing volume layout.
    pub async fn start_node(&mut self, node_idx: usize) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let binary_path = rustfs_binary_path();
        self.start_node_from_binary(node_idx, &binary_path).await
    }

    /// Start a process and wait only for TCP, allowing tests to bring up a
    /// quorum one node at a time before the S3 service can become ready.
    pub async fn start_node_process(&mut self, node_idx: usize) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let binary_path = rustfs_binary_path();
        self.start_one_node(node_idx, &binary_path, false, false).await
    }

    /// Start a stopped node without changing the other nodes' listeners.
    pub async fn start_node_from_binary(
        &mut self,
        node_idx: usize,
        binary_path: &Path,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.start_one_node(node_idx, binary_path, true, false).await
    }

    /// A downgrade keeps the reserved management port for the next workspace restart.
    pub(crate) async fn start_node_from_previous_binary(
        &mut self,
        node_idx: usize,
        binary_path: &Path,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.start_one_node(node_idx, binary_path, true, true).await
    }

    async fn start_one_node(
        &mut self,
        node_idx: usize,
        binary_path: &Path,
        wait_for_service: bool,
        legacy_listener: bool,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.ensure_node_index(node_idx)?;
        if self.nodes[node_idx].process.is_some() {
            return Err(format!("cluster node {node_idx} is already running").into());
        }
        if !legacy_listener && is_workspace_server(binary_path) && self.nodes[node_idx].management_address.is_none() {
            let mut excluded = self.allocated_ports()?;
            let data_port = self.nodes[node_idx].address.parse::<SocketAddr>()?.port();
            excluded.extend([data_port.saturating_sub(1), data_port.saturating_add(1)]);
            let port = RustFSTestEnvironment::find_available_port_excluding(&excluded).await?;
            self.nodes[node_idx].management_address = Some(SocketAddr::from(([127, 0, 0, 1], port)));
        }
        let volumes_arg = self.build_volumes_arg();
        self.spawn_node(node_idx, binary_path, &volumes_arg, legacy_listener)?;
        let result: Result<(), Box<dyn std::error::Error + Send + Sync>> = async {
            self.wait_for_node_ready(node_idx).await?;
            if wait_for_service {
                self.wait_for_node_service_ready(node_idx).await?;
            }
            Ok(())
        }
        .await;
        if result.is_err() {
            self.stop_node(node_idx)?;
        }
        result
    }

    fn spawn_node(
        &mut self,
        node_idx: usize,
        binary_path: &Path,
        volumes_arg: &str,
        legacy_listener: bool,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.ensure_node_index(node_idx)?;
        if self.nodes[node_idx].process.is_some() {
            return Err(format!("cluster node {node_idx} is already running").into());
        }
        if !binary_path.is_file() {
            return Err(format!("RustFS binary does not exist: {}", binary_path.display()).into());
        }

        let log_path = self.node_capture_log_paths[node_idx].clone();
        let node = &mut self.nodes[node_idx];
        info!("Starting cluster node {} on {} with {}", node_idx, node.address, binary_path.display());

        let mut command = Command::new(binary_path);
        if let Some(require_tls) = fixture_ssec_require_tls(&node.url)
            && std::env::var_os("RUSTFS_SSE_C_REQUIRE_TLS").is_none()
        {
            command.env("RUSTFS_SSE_C_REQUIRE_TLS", require_tls);
        }
        command
            .env("RUSTFS_VOLUMES", volumes_arg)
            .env("RUSTFS_ADDRESS", &node.address)
            .env("RUSTFS_ACCESS_KEY", &self.access_key)
            .env("RUSTFS_SECRET_KEY", &self.secret_key)
            .env("RUSTFS_CONSOLE_ENABLE", "false")
            .env("RUST_LOG", "rustfs=info,rustfs_notify=debug");

        for (key, value) in &self.extra_env {
            command.env(key, value);
        }
        for (key, value) in &self.node_extra_env[node_idx] {
            command.env(key, value);
        }
        node.legacy_listener = legacy_listener;
        if let Some(management_address) = node.management_address.filter(|_| !legacy_listener) {
            command
                .env("RUSTFS_CONSOLE_ADDRESS", management_address.to_string())
                .env("RUSTFS_ADMIN_LEGACY_ON_S3", "false");
        }
        capture_command_logs(&mut command, log_path.as_deref())?;

        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            const CREATE_NEW_CONSOLE: u32 = 0x10;
            if std::env::var_os("RUSTFS_E2E_PYTHON").is_some() {
                command.creation_flags(CREATE_NEW_CONSOLE);
            }
        }
        let process = command.current_dir(&node.data_dir).spawn()?;
        node.process = Some(process);
        Ok(())
    }

    /// Wait for a single cluster node's TCP port to become reachable (internal helper method).
    ///
    /// Attempts to establish a TCP connection to the node's address, retries up to 60 times
    /// with a 1-second interval between attempts. Fails if the port is unreachable after all retries.
    async fn wait_for_node_ready(&mut self, idx: usize) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let node = &mut self.nodes[idx];
        for attempt in 0..60 {
            if let Some(process) = &mut node.process
                && let Some(status) = process.try_wait()?
            {
                node.process = None;
                return Err(format!("cluster node {idx} exited before TCP readiness: {status}").into());
            }
            let address = &node.address;
            if TcpStream::connect(address).await.is_ok() {
                info!("Node {} ({}) TCP ready after {} attempts", idx, address, attempt + 1);
                return Ok(());
            }
            sleep(Duration::from_secs(1)).await;
        }
        Err(format!("Node {} failed to become ready", idx).into())
    }

    /// Wait for a specific node's S3-compatible service to be ready (internal helper method).
    ///
    /// Verifies service availability by calling the S3 `list_buckets` API against the requested node,
    /// retries up to 120 times with a 1-second interval between attempts.
    async fn wait_for_node_service_ready(&mut self, node_idx: usize) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let client = self.create_s3_client(node_idx)?;
        let management = if let Some(url) = self.nodes[node_idx].management_url() {
            let mut client = reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(2));
            if let Some(ca_pem) = &self.tls_ca_pem {
                client = client.add_root_certificate(reqwest::Certificate::from_pem(ca_pem)?);
            }
            Some((client.build()?, format!("{url}/health/ready")))
        } else {
            None
        };
        let mut last_error = None;
        let mut last_management_error = None;

        for attempt in 0..120 {
            match client.list_buckets().send().await {
                Ok(_) => {
                    last_error = None;
                    if let Some((http, url)) = &management {
                        last_management_error = match http.get(url).send().await {
                            Ok(response) if response.status() == StatusCode::OK => None,
                            Ok(response) => Some(response.status().to_string()),
                            Err(error) => Some(error.to_string()),
                        };
                    }
                    if last_management_error.is_none() {
                        info!("Cluster node {} service ready after {} attempts", node_idx, attempt + 1);
                        return Ok(());
                    }
                }
                Err(err) => last_error = Some(err),
            }
            sleep(Duration::from_secs(1)).await;
        }

        let last_error = last_error.as_ref().map(list_buckets_readiness_error);
        // Observe liveness only after the existing readiness budget is exhausted, before cleanup.
        let process_status = match self.nodes[node_idx].process.as_mut() {
            Some(process) => match process.try_wait() {
                Ok(Some(status)) => format!("exited ({status})"),
                Ok(None) => "running".to_string(),
                Err(error) => format!("unavailable (kind={:?}, os_code={:?})", error.kind(), error.raw_os_error()),
            },
            None => "not started".to_string(),
        };
        Err(format!(
            "Cluster node {node_idx} service failed to become ready; last ListBuckets error={last_error:?}; management readiness error={last_management_error:?}; process_status={process_status}; capture_log_path={:?}",
            self.node_capture_log_paths[node_idx]
        )
        .into())
    }

    /// Create an S3 client configured to communicate with a specific cluster node.
    ///
    /// Configures the S3 client with the cluster's authentication credentials, a fixed `us-east-1` region,
    /// the target node's endpoint URL, and enforces path-style access (required for RustFS S3 compatibility).
    /// Performs a validity check on the node index before creating the client to avoid out-of-bounds errors.
    ///
    /// # Arguments
    ///
    /// * `node_idx` - The zero-based index of the target cluster node. Must be in the range `[0, total_nodes - 1]`.
    ///
    /// # Returns
    ///
    /// * `Ok(Client)` - A fully configured AWS S3 `Client` instance for the specified node on success.
    /// * `Err(Box<dyn Error + Send + Sync>)` - An error if the node index is invalid, or if the S3 client configuration fails.
    pub fn create_s3_client(&self, node_idx: usize) -> Result<Client, Box<dyn std::error::Error + Send + Sync>> {
        if node_idx >= self.nodes.len() {
            return Err("node_idx is invalid".into());
        }
        let mut config =
            build_test_s3_config(&self.nodes[node_idx].url, &self.access_key, &self.secret_key, None, "cluster-test");
        if let Some(ca_pem) = &self.tls_ca_pem {
            let client = trusted_https_client(ca_pem.clone())?;
            config = config.to_builder().http_client(client).build();
        }
        Ok(Client::from_conf(config))
    }

    /// Create S3 clients for all nodes in the RustFS cluster and collect them into a vector.
    ///
    /// Iterates over all cluster node indices, calls `create_s3_client` for each index, and aggregates
    /// the resulting clients into a pre-allocated vector. Terminates immediately and returns an error
    /// if any single node's S3 client creation fails (fails fast behavior).
    ///
    /// # Returns
    ///
    /// * `Ok(Vec<Client>)` - A vector of configured S3 `Client` instances (one per cluster node) on full success.
    /// * `Err(Box<dyn Error + Send + Sync>)` - An error with a descriptive message if any client creation fails,
    ///   including the underlying error from `create_s3_client`.
    pub fn create_all_clients(&self) -> Result<Vec<Client>, Box<dyn std::error::Error + Send + Sync>> {
        (0..self.nodes.len()).map(|i| self.create_s3_client(i)).try_fold(
            Vec::with_capacity(self.nodes.len()),
            |mut clients, result| match result {
                Ok(client) => {
                    clients.push(client);
                    Ok(clients)
                }
                Err(e) => Err(format!("Failed to create S3 client for node: {}", e).into()),
            },
        )
    }

    /// Create a test S3 bucket in the RustFS cluster.
    ///
    /// Uses the S3 client of the first cluster node to call the S3 `create_bucket` API and
    /// create a bucket with the specified name (follows S3 bucket naming conventions).
    ///
    /// # Arguments
    ///
    /// * `bucket_name` - The name of the bucket to create, must comply with S3 bucket naming
    ///   rules (lowercase, no spaces, valid characters only).
    ///
    /// # Returns
    ///
    /// * `Ok(())` - The test bucket is created successfully via the S3 API.
    /// * `Err(Box<dyn Error + Send + Sync>)` - An error if the S3 `create_bucket` API call fails,
    ///   such as invalid bucket name, insufficient permissions, or an unready cluster.
    pub async fn create_test_bucket(&self, bucket_name: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let client = self.create_s3_client(0)?;
        client.create_bucket().bucket(bucket_name).send().await?;
        info!("Created test bucket: {}", bucket_name);
        Ok(())
    }

    /// Stop all running node processes in the RustFS cluster.
    ///
    /// Iterates over all cluster nodes, attempts to kill the spawned RustFS process (if running),
    /// and waits for the process to exit. Logs an error if process termination or waiting fails,
    /// but does not panic (fails gracefully).
    ///
    /// This method is automatically called by the `Drop` trait when the cluster environment
    /// is destroyed, and can also be called manually to stop the cluster early.
    pub fn stop(&mut self) {
        for (i, node) in self.nodes.iter_mut().enumerate() {
            if let Some(mut process) = node.process.take() {
                info!("Stopping cluster node {}", i);
                if let Err(e) = process.kill() {
                    error!("Failed to kill cluster node {}: {}", i, e);
                }
                #[cfg(not(windows))]
                let waited = process.wait();
                #[cfg(windows)]
                let waited = {
                    // Drop cannot await. Never remove a running node's data if
                    // Windows failed to terminate it during cleanup.
                    let deadline = std::time::Instant::now() + WINDOWS_REAP_TIMEOUT;
                    loop {
                        match windows_node_reaped(&mut process, deadline) {
                            Ok(true) => break Ok(()),
                            Ok(false) => std::thread::sleep(Duration::from_millis(50)),
                            Err(err) => {
                                node.process = Some(process);
                                self.retain_data = true;
                                break Err(err);
                            }
                        }
                    }
                };
                if let Err(e) = waited {
                    error!("Failed to wait for cluster node {} to exit: {}", i, e);
                }
            }
        }
    }

    /// External fixture directories must outlive any node whose exit is unconfirmed.
    pub(crate) fn all_stopped(&self) -> bool {
        self.nodes.iter().all(|node| node.process.is_none())
    }

    /// Stop a single cluster node and wait for its process to exit.
    pub fn stop_node(&mut self, node_idx: usize) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.ensure_node_index(node_idx)?;
        let Some(mut process) = self.nodes[node_idx].process.take() else {
            return Ok(());
        };

        info!("Stopping cluster node {}", node_idx);
        process.kill()?;
        process.wait()?;
        Ok(())
    }

    /// Append a new single-node erasure pool to a stopped multi-pool cluster.
    ///
    /// Used to simulate pool expansion on localhost: every pool already owns
    /// exactly one node with `drives_per_node >= 2` (the only multi-pool layout
    /// the single-host `RUSTFS_VOLUMES` syntax can express). The new node is
    /// allocated a fresh port and empty drive directories; callers must
    /// [`Self::start`] afterwards so every process picks up the extended
    /// volumes argument. Existing data directories are left untouched.
    pub async fn append_single_node_pool(&mut self) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
        if self.nodes.iter().any(|node| node.process.is_some()) {
            return Err("stop the cluster before appending a pool".into());
        }
        if self.topology.drives_per_node < 2 {
            return Err(
                "append_single_node_pool requires drives_per_node >= 2 (the server parser rejects a single-drive ellipses pool)"
                    .into(),
            );
        }

        let mut pools = self.topology.normalized_pools();
        for (pool_idx, nodes) in pools.iter().enumerate() {
            if nodes.len() != 1 {
                return Err(format!(
                    "pool {pool_idx} spans {} nodes; append_single_node_pool requires one node per pool",
                    nodes.len()
                )
                .into());
            }
        }

        let new_idx = self.nodes.len();
        let mut excluded = self.allocated_ports()?;
        let port = RustFSTestEnvironment::find_available_port_excluding(&excluded).await?;
        let address = format!("127.0.0.1:{port}");
        let management_address = if self.nodes.first().is_some_and(|node| node.management_address.is_some()) {
            excluded.extend([port.saturating_sub(1), port, port.saturating_add(1)]);
            let management_port = RustFSTestEnvironment::find_available_port_excluding(&excluded).await?;
            Some(SocketAddr::from(([127, 0, 0, 1], management_port)))
        } else {
            None
        };
        let data_dirs: Vec<String> = (0..self.topology.drives_per_node)
            .map(|drive| format!("{}/node{}/drive{}", self.temp_dir, new_idx, drive))
            .collect();
        for dir in &data_dirs {
            fs::create_dir_all(dir).await?;
        }

        self.nodes.push(ClusterNode {
            url: format!("{}://{address}", if self.tls_ca_pem.is_some() { "https" } else { "http" }),
            address,
            management_address,
            legacy_listener: false,
            data_dir: data_dirs[0].clone(),
            data_dirs,
            pool_idx: pools.len(),
            process: None,
        });
        pools.push(vec![new_idx]);
        self.topology.node_count = self.nodes.len();
        self.topology.pools = pools;
        self.node_extra_env.push(Vec::new());
        self.node_capture_log_paths.push(None);
        self.volume_proxy_addresses.push(None);

        if !self.extra_env.iter().any(|(key, _)| key == "RUSTFS_UNSAFE_BYPASS_DISK_CHECK") {
            self.extra_env
                .push(("RUSTFS_UNSAFE_BYPASS_DISK_CHECK".to_string(), "true".to_string()));
        }

        Ok(new_idx)
    }

    /// Remove retired single-node pools from a stopped multi-pool cluster.
    ///
    /// A decommissioned pool must leave the server command line before the
    /// next start; the server refuses to start while it is still listed. The
    /// remaining pools keep their node order and are renumbered from zero.
    /// Data directories are left on disk for the owning harness to clean up.
    pub fn remove_single_node_pools(&mut self, retired: &[usize]) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.nodes.iter().any(|node| node.process.is_some()) {
            return Err("stop the cluster before removing a pool".into());
        }
        let pools = self.topology.normalized_pools();
        if pools.iter().any(|nodes| nodes.len() != 1) {
            return Err("remove_single_node_pools requires one node per pool".into());
        }
        if retired.iter().any(|pool| *pool >= pools.len()) || retired.len() >= pools.len() {
            return Err(format!("cannot remove pools {retired:?} from {} pools", pools.len()).into());
        }
        let keep: Vec<usize> = (0..self.nodes.len())
            .filter(|node_idx| !retired.contains(&self.nodes[*node_idx].pool_idx))
            .collect();
        fn retain_indices<T>(values: &mut Vec<T>, keep: &[usize]) {
            let old = std::mem::take(values);
            *values = old
                .into_iter()
                .enumerate()
                .filter(|(idx, _)| keep.contains(idx))
                .map(|(_, value)| value)
                .collect();
        }
        retain_indices(&mut self.nodes, &keep);
        retain_indices(&mut self.node_extra_env, &keep);
        retain_indices(&mut self.node_capture_log_paths, &keep);
        retain_indices(&mut self.volume_proxy_addresses, &keep);
        for (pool_idx, node) in self.nodes.iter_mut().enumerate() {
            node.pool_idx = pool_idx;
        }
        self.topology.node_count = self.nodes.len();
        self.topology.pools = (0..self.nodes.len()).map(|node_idx| vec![node_idx]).collect();
        Ok(())
    }

    /// Gracefully stop one cluster node and wait for its process to exit.
    ///
    /// This is intentionally separate from [`Self::stop_node`]: the latter is
    /// a hard kill used by crash-recovery tests, while this path lets RustFS
    /// complete its normal shutdown hooks before a test restarts the node.
    pub async fn stop_node_gracefully(&mut self, node_idx: usize) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.ensure_node_index(node_idx)?;

        #[cfg(unix)]
        {
            let Some(process) = self.nodes[node_idx].process.as_ref() else {
                return Ok(());
            };
            let pid = process.id().to_string();
            let signal_status = Command::new("kill").args(["-TERM", &pid]).status()?;
            if !signal_status.success() {
                return Err(format!("failed to send SIGTERM to cluster node {node_idx} (pid {pid})").into());
            }

            let mut process = self.nodes[node_idx]
                .process
                .take()
                .ok_or_else(|| format!("cluster node {node_idx} process disappeared while stopping"))?;
            let deadline = std::time::Instant::now() + Duration::from_secs(45);
            loop {
                if let Some(status) = process.try_wait()? {
                    info!("Cluster node {} stopped gracefully with {}", node_idx, status);
                    return Ok(());
                }
                if std::time::Instant::now() >= deadline {
                    let _ = process.kill();
                    let _ = process.wait();
                    return Err(format!("cluster node {node_idx} did not stop gracefully within 45 seconds").into());
                }
                sleep(Duration::from_millis(100)).await;
            }
        }

        #[cfg(windows)]
        {
            stop_windows_child(&mut self.nodes[node_idx].process, Duration::from_secs(45))
                .await
                .map_err(|err| format!("node {node_idx}: {err}").into())
        }

        #[cfg(not(any(unix, windows)))]
        {
            Err("graceful cluster-node stop requires Unix or Windows".into())
        }
    }
}

#[cfg(windows)]
const WINDOWS_REAP_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(windows)]
fn windows_node_reaped(process: &mut Child, deadline: std::time::Instant) -> io::Result<bool> {
    if process.try_wait()?.is_some() {
        return Ok(true);
    }
    if std::time::Instant::now() >= deadline {
        return Err(io::Error::new(ErrorKind::TimedOut, "cluster node is still running after forced stop"));
    }
    Ok(false)
}

#[cfg(windows)]
pub(crate) async fn stop_windows_child(slot: &mut Option<Child>, limit: Duration) -> io::Result<()> {
    let Some(process) = slot.as_mut() else {
        return Ok(());
    };
    let python = std::env::var_os("RUSTFS_E2E_PYTHON").ok_or_else(|| {
        io::Error::other("Windows graceful stop requires scripts/e2e_windows_ctrl_c.py --run before cargo nextest")
    })?;
    let result = tokio::time::timeout(limit, stop_windows_node(process, &python))
        .await
        .unwrap_or_else(|_| Err(io::Error::new(ErrorKind::TimedOut, format!("graceful stop exceeded {limit:?}"))));
    if let Err(cause) = &result {
        // Forced termination is cleanup only. Keep the handle in the
        // fixture until exit is confirmed, including on cancellation.
        let kill = process.kill();
        let deadline = std::time::Instant::now() + WINDOWS_REAP_TIMEOUT;
        loop {
            match windows_node_reaped(process, deadline) {
                Ok(true) => break,
                Ok(false) => sleep(Duration::from_millis(50)).await,
                Err(err) => {
                    return Err(io::Error::other(format!("{cause}; cleanup failed: {err} (kill: {kill:?})")));
                }
            }
        }
    }
    *slot = None;
    result
}

#[cfg(windows)]
async fn stop_windows_node(process: &mut Child, python: &std::ffi::OsStr) -> io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // Never detach the test runner from its own console. Only the short-lived
    // helper attaches to the node's private console.
    const DETACHED_PROCESS: u32 = 0x08;
    if let Some(status) = process.try_wait()? {
        return Err(io::Error::other(format!("cluster node already exited: {status}")));
    }
    let mut helper = tokio::process::Command::new(python)
        .args(["-I", "-S", "-c", include_str!("../../../scripts/e2e_windows_ctrl_c.py")])
        .arg(process.id().to_string())
        .creation_flags(DETACHED_PROCESS)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    if helper.stdout.as_mut().expect("piped stdout").read_u8().await? != b'?' || process.try_wait()?.is_some() {
        return Err(io::Error::other("could not confirm the running cluster node"));
    }
    helper.stdin.as_mut().expect("piped stdin").write_u8(b'!').await?;
    if !helper.wait().await?.success() {
        return Err(io::Error::other("failed to signal the private cluster node console"));
    }
    loop {
        if let Some(status) = process.try_wait()? {
            return if status.success() {
                Ok(())
            } else {
                Err(io::Error::other(format!("cluster node exited abnormally: {status}")))
            };
        }
        sleep(Duration::from_millis(100)).await;
    }
}

impl Drop for RustFSTestClusterEnvironment {
    /// Clean up the RustFS test cluster environment when the instance is dropped.
    ///
    /// Automatically calls the `stop` method to terminate all running node processes, then
    /// attempts to delete the cluster's temporary root directory and all its contents.
    /// Logs a warning if directory deletion fails (does not affect program exit).
    fn drop(&mut self) {
        self.stop();
        if self.retain_data {
            return;
        }
        if let Err(e) = std::fs::remove_dir_all(&self.temp_dir) {
            warn!("Failed to clean up cluster temp directory {}: {}", self.temp_dir, e);
        }
    }
}

/// Send a SigV4-signed HTTP request and return the raw `reqwest::Response`.
///
/// Unlike [`signed_s3_request`], this variant accepts `body: Option<Vec<u8>>`
/// (binary-safe) and reorders parameters so that `access_key`/`secret_key`
/// appear before the body — matching the convention used by the replication
/// extension and object-lambda e2e suites.
pub(crate) async fn signed_request(
    method: http::Method,
    url: &str,
    access_key: &str,
    secret_key: &str,
    body: Option<Vec<u8>>,
    content_type: Option<&str>,
) -> Result<reqwest::Response, Box<dyn std::error::Error + Send + Sync>> {
    signed_request_with_client(&local_http_client(), method, url, access_key, secret_key, body, content_type).await
}

/// Like [`signed_request`], but uses a caller-supplied `reqwest::Client`
/// instead of the shared [`local_http_client`].
pub(crate) async fn signed_request_with_client(
    client: &reqwest::Client,
    method: http::Method,
    url: &str,
    access_key: &str,
    secret_key: &str,
    body: Option<Vec<u8>>,
    content_type: Option<&str>,
) -> Result<reqwest::Response, Box<dyn std::error::Error + Send + Sync>> {
    let uri = url.parse::<http::Uri>()?;
    let authority = uri.authority().ok_or("request URL missing authority")?.to_string();
    let bucket_config = method == http::Method::PUT
        && content_type == Some("application/xml")
        && matches!(uri.query(), Some("replication" | "versioning"));
    let mut request = http::Request::builder().method(method.clone()).uri(uri);
    request = request.header(HOST, authority);
    request = request.header("x-amz-content-sha256", UNSIGNED_PAYLOAD);
    if let Some(content_type) = content_type {
        request = request.header(CONTENT_TYPE, content_type);
    }

    if bucket_config && let Some(bytes) = body.as_deref() {
        use md5::{Digest, Md5};

        request = request.header("content-md5", base64_simd::STANDARD.encode_to_string(Md5::digest(bytes)));
    }

    let content_len = body.as_ref().map(|body| body.len() as i64).unwrap_or_default();
    let signed = sign_v4(request.body(Body::empty())?, content_len, access_key, secret_key, "", "us-east-1");

    let reqwest_method = reqwest::Method::from_bytes(method.as_str().as_bytes())?;
    let mut request_builder = client.request(reqwest_method, url);
    for (name, value) in signed.headers() {
        request_builder = request_builder.header(name, value);
    }
    if let Some(body) = body {
        request_builder = request_builder.body(body);
    }

    Ok(request_builder.send().await?)
}

/// Like [`signed_request`], but includes a `session_token` in the
/// `x-amz-security-token` header and passes it to the SigV4 signer.
pub(crate) async fn signed_request_with_session_token(
    method: http::Method,
    url: &str,
    access_key: &str,
    secret_key: &str,
    session_token: &str,
    body: Option<Vec<u8>>,
    content_type: Option<&str>,
) -> Result<reqwest::Response, Box<dyn std::error::Error + Send + Sync>> {
    let uri = url.parse::<http::Uri>()?;
    let authority = uri.authority().ok_or("request URL missing authority")?.to_string();
    let mut request = http::Request::builder().method(method.clone()).uri(uri);
    request = request.header(HOST, authority);
    request = request.header("x-amz-content-sha256", UNSIGNED_PAYLOAD);
    if !session_token.is_empty() {
        request = request.header("x-amz-security-token", session_token);
    }
    if let Some(content_type) = content_type {
        request = request.header(CONTENT_TYPE, content_type);
    }

    let content_len = body.as_ref().map(|body| body.len() as i64).unwrap_or_default();
    let signed = sign_v4(
        request.body(Body::empty())?,
        content_len,
        access_key,
        secret_key,
        session_token,
        "us-east-1",
    );

    let reqwest_method = reqwest::Method::from_bytes(method.as_str().as_bytes())?;
    let client = local_http_client();
    let mut request_builder = client.request(reqwest_method, url);
    for (name, value) in signed.headers() {
        request_builder = request_builder.header(name, value);
    }
    if let Some(body) = body {
        request_builder = request_builder.body(body);
    }

    Ok(request_builder.send().await?)
}

/// Create a new user via the admin API.
pub(crate) async fn admin_create_user(
    env: &RustFSTestEnvironment,
    username: &str,
    secret_key: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    admin_create_user_via(
        AdminTransport::Signed,
        &env.admin_url(),
        &env.access_key,
        &env.secret_key,
        username,
        secret_key,
    )
    .await
}

/// Transport used by the shared admin-API helpers: in-process SigV4 signing
/// via [`signed_request`], or the external `awscurl` binary (an independent
/// SigV4 implementation exercised by the awscurl-gated suites).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AdminTransport {
    Signed,
    Awscurl,
}

/// Both transports must exercise the same V5 contract, including the binding read.
async fn iam_request(
    transport: AdminTransport,
    base_url: &str,
    access: &str,
    secret: &str,
    method: http::Method,
    resource: &str,
    body: Option<serde_json::Value>,
) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
    let path = format!("/rustfs/admin/v5/{resource}");
    let body = body.map(|b| b.to_string());
    let response = match transport {
        AdminTransport::Signed => {
            let (status, response) = admin_request(base_url, method.clone(), &path, body, access, secret).await?;
            if !status.is_success() {
                return Err(format!("{method} {} failed with {status}", path.split('?').next().unwrap_or_default()).into());
            }
            response
        }
        AdminTransport::Awscurl => {
            execute_awscurl(&format!("{base_url}{path}"), method.as_str(), body.as_deref(), access, secret).await?
        }
    };
    Ok(serde_json::from_str(&response)?)
}

fn binding_revision<'a>(page: &'a serde_json::Value, principal: &str) -> std::io::Result<&'a str> {
    let invalid = || std::io::Error::other("expected one current binding for the requested principal");
    let [binding] = page["policyBindings"].as_array().ok_or_else(invalid)?.as_slice() else {
        return Err(invalid());
    };
    if binding["principal"] != principal || page.get("nextPageToken").is_some() {
        return Err(invalid());
    }
    binding["etag"].as_str().filter(|etag| !etag.is_empty()).ok_or_else(invalid)
}

/// Create a new IAM user via the admin API over the chosen transport.
pub(crate) async fn admin_create_user_via(
    transport: AdminTransport,
    base_url: &str,
    admin_access_key: &str,
    admin_secret_key: &str,
    username: &str,
    secret_key: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let user = iam_request(
        transport,
        base_url,
        admin_access_key,
        admin_secret_key,
        http::Method::POST,
        &format!("users?userId={}", urlencoding::encode(username)),
        Some(serde_json::json!({"secretKey": secret_key})),
    )
    .await?;
    if user["name"] != format!("users/{username}") || user["accessKey"] != username || user["status"] != "ENABLED" {
        return Err("unexpected V5 user receipt".into());
    }
    Ok(())
}

/// Install a canned policy via the admin API over the chosen transport.
pub(crate) async fn admin_add_canned_policy_via(
    transport: AdminTransport,
    base_url: &str,
    admin_access_key: &str,
    admin_secret_key: &str,
    policy_name: &str,
    policy_json: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let document: serde_json::Value = serde_json::from_str(policy_json)?;
    let policy = iam_request(
        transport,
        base_url,
        admin_access_key,
        admin_secret_key,
        http::Method::POST,
        &format!("policies?policyId={}", urlencoding::encode(policy_name)),
        Some(serde_json::json!({"document":document})),
    )
    .await?;
    if policy["name"] != format!("policies/{policy_name}") || policy["builtIn"] != false {
        return Err("unexpected V5 policy receipt".into());
    }
    Ok(())
}

/// Replace a fixture policy explicitly. Creating an existing policy is a conflict in V5.
pub(crate) async fn update_iam_policy(
    env: &RustFSTestEnvironment,
    policy: &str,
    document: &serde_json::Value,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let path = format!("policies/{}", urlencoding::encode(policy));
    let admin = env.management_url()?;
    let current = iam_request(
        AdminTransport::Signed,
        &admin,
        &env.access_key,
        &env.secret_key,
        http::Method::GET,
        &path,
        None,
    )
    .await?;
    let name = format!("policies/{policy}");
    if current["name"] != name || current["builtIn"] != false {
        return Err("unexpected policy before update".into());
    }
    let etag = current["etag"]
        .as_str()
        .filter(|etag| !etag.is_empty())
        .ok_or("missing policy revision")?;
    let updated = iam_request(
        AdminTransport::Signed,
        &admin,
        &env.access_key,
        &env.secret_key,
        http::Method::PATCH,
        &format!("{path}?updateMask=document"),
        Some(serde_json::json!({"name":name, "document":document,"etag":etag})),
    )
    .await?;
    if updated["name"] != name || updated["builtIn"] != false {
        return Err("unexpected policy update receipt".into());
    }
    Ok(())
}

/// Attach a canned policy to a user via the admin API over the chosen transport.
pub(crate) async fn admin_attach_user_policy_via(
    transport: AdminTransport,
    base_url: &str,
    admin_access_key: &str,
    admin_secret_key: &str,
    policy_name: &str,
    username: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    set_iam_policy_via(
        transport,
        base_url,
        admin_access_key,
        admin_secret_key,
        policy_name,
        &format!("users/{username}"),
    )
    .await
}

/// The previous set-user-or-group-policy operation replaced the principal's policy.
pub(crate) async fn set_iam_policy_via(
    transport: AdminTransport,
    base_url: &str,
    admin_access_key: &str,
    admin_secret_key: &str,
    policy_name: &str,
    principal: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let policy = format!("policies/{policy_name}");
    // Binding mutations are single-node only. SetUserAccess uses the access
    // revision on both topologies and leaves existing group membership alone.
    if let Some(id) = principal.strip_prefix("users/") {
        let path = format!("users/{}", urlencoding::encode(id));
        let user = iam_request(
            transport,
            base_url,
            admin_access_key,
            admin_secret_key,
            http::Method::GET,
            &format!("{path}?view=DETAIL"),
            None,
        )
        .await?;
        if user["name"] != principal || user["accessKey"] != id {
            return Err("unexpected user before policy assignment".into());
        }
        let etag = user["accessEtag"]
            .as_str()
            .filter(|value| !value.is_empty())
            .ok_or("missing user access revision")?;
        let updated = iam_request(
            transport,
            base_url,
            admin_access_key,
            admin_secret_key,
            http::Method::POST,
            &format!("{path}:setAccess"),
            Some(serde_json::json!({"etag":etag, "policies":[policy]})),
        )
        .await?;
        if updated["name"] != principal || updated["accessKey"] != id || updated["accessEtag"].as_str().is_none_or(str::is_empty)
        {
            return Err("unexpected user access receipt".into());
        }
        return Ok(());
    }
    if !principal.starts_with("groups/") {
        return Err("invalid fixture principal".into());
    }
    let page = iam_request(
        transport,
        base_url,
        admin_access_key,
        admin_secret_key,
        http::Method::POST,
        "policyBindings:search",
        Some(serde_json::json!({"principals":[principal]})),
    )
    .await?;
    let etag = binding_revision(&page, principal)?;
    let binding = iam_request(
        transport,
        base_url,
        admin_access_key,
        admin_secret_key,
        http::Method::POST,
        "policyBindings:replace",
        Some(serde_json::json!({"principal":principal,"policies":[policy],"etag":etag})),
    )
    .await?;
    if binding["principal"] != principal || binding["policies"] != serde_json::json!([policy]) {
        return Err("V5 policy binding did not include the requested principal and policy".into());
    }
    Ok(())
}

/// V5 refuses to delete a user or policy while an assignment is active.
pub(crate) async fn remove_iam_fixture(
    env: &RustFSTestEnvironment,
    user: &str,
    policy: Option<&str>,
    issued_session: bool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if let Some(policy) = policy {
        let principal = format!("users/{user}");
        let expected = serde_json::json!([format!("policies/{policy}")]);
        let admin = env.management_url()?;
        let page = iam_request(
            AdminTransport::Awscurl,
            &admin,
            &env.access_key,
            &env.secret_key,
            http::Method::POST,
            "policyBindings:search",
            Some(serde_json::json!({"principals":[principal]})),
        )
        .await?;
        let etag = binding_revision(&page, &principal)?;
        if page["policyBindings"][0]["policies"] != expected {
            return Err("unexpected policy assignment during IAM fixture cleanup".into());
        }
        let binding = iam_request(
            AdminTransport::Awscurl,
            &admin,
            &env.access_key,
            &env.secret_key,
            http::Method::POST,
            "policyBindings:detach",
            Some(serde_json::json!({"principal":principal,"policies":expected,"etag":etag})),
        )
        .await?;
        if binding["principal"] != principal || binding["policies"] != serde_json::json!([]) {
            return Err("IAM fixture policy is still assigned".into());
        }
    }
    // A user with a live STS child cannot be deleted. The isolated server
    // owns that session and its parent until the fixture drops its disks.
    if !issued_session {
        delete_iam_resource(env, "users", user).await?;
    }
    if let Some(policy) = policy {
        delete_iam_resource(env, "policies", policy).await?;
    }
    Ok(())
}

async fn delete_iam_resource(
    env: &RustFSTestEnvironment,
    collection: &str,
    id: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if !matches!(collection, "users" | "policies") || id.is_empty() || id.contains('/') || matches!(id, "." | "..") {
        return Err("invalid IAM fixture resource".into());
    }
    let admin = env.management_url()?;
    let path = format!("{collection}/{}", urlencoding::encode(id));
    let current = iam_request(
        AdminTransport::Awscurl,
        &admin,
        &env.access_key,
        &env.secret_key,
        http::Method::GET,
        &path,
        None,
    )
    .await?;
    if current["name"] != format!("{collection}/{id}") || (collection == "policies" && current["builtIn"] != false) {
        return Err("unexpected IAM cleanup resource".into());
    }
    let etag = current["etag"]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or("missing IAM revision")?;
    iam_request(
        AdminTransport::Awscurl,
        &admin,
        &env.access_key,
        &env.secret_key,
        http::Method::DELETE,
        &format!("{path}?etag={}", urlencoding::encode(etag)),
        None,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binding_revision_requires_one_matching_complete_row() {
        use serde_json::json;
        let row = json!({"principal":"users/one", "etag":"rev"});
        let page = json!({"policyBindings":[row]});
        assert_eq!(binding_revision(&page, "users/one").unwrap(), "rev");
        assert!(binding_revision(&page, "users/two").is_err());
        for invalid in [
            json!({"policyBindings":[]}),
            json!({"policyBindings":[row, row]}),
            json!({"policyBindings":[row],"nextPageToken":"page"}),
            json!({"policyBindings":[{"principal":"users/one"}]}),
            json!({"policyBindings":[{"principal":"users/one","etag":""}]}),
        ] {
            assert!(binding_revision(&invalid, "users/one").is_err());
        }
    }

    #[test]
    fn normalizes_rustfs_build_features() {
        assert_eq!(
            normalize_rustfs_build_features(" SFTP, ftps ,, WebDAV "),
            Some("sftp,ftps,webdav".to_string())
        );
        assert_eq!(normalize_rustfs_build_features(" , "), None);
    }

    #[test]
    fn fixture_ssec_require_tls_is_scoped_to_plaintext_http() {
        assert_eq!(fixture_ssec_require_tls("http://127.0.0.1:9000"), Some("false"));
        assert_eq!(fixture_ssec_require_tls("https://127.0.0.1:9000"), None);
    }

    #[test]
    fn missing_awscurl_is_a_prerequisite_failure() {
        let missing = std::env::temp_dir().join(format!("missing-awscurl-{}", Uuid::new_v4()));

        let error = verify_awscurl_path(&missing).expect_err("a missing awscurl binary must fail the test prerequisite");

        assert_eq!(error.kind(), ErrorKind::NotFound);
    }

    #[test]
    fn available_awscurl_client_passes_prerequisite_check() {
        let executable = std::env::current_exe().expect("the test executable should have a path");

        verify_awscurl_path(&executable).expect("an available client with a working help command should pass");
    }

    #[test]
    fn readiness_error_reports_transport_without_sensitive_source_text() {
        use aws_sdk_s3::error::ConnectorError;

        let sensitive = "request credentials must not appear in diagnostics";
        for (connector, category) in [
            (
                ConnectorError::io(std::io::Error::new(ErrorKind::ConnectionReset, sensitive).into()),
                "io",
            ),
            (ConnectorError::timeout(sensitive.into()), "timeout"),
            (ConnectorError::user(sensitive.into()), "user"),
            (ConnectorError::other(sensitive.into(), None), "other"),
        ] {
            let diagnostic = list_buckets_readiness_error(&SdkError::dispatch_failure(connector));
            assert!(diagnostic.contains(&format!("transport=Some(\"{category}\")")), "{diagnostic}");
            assert!(diagnostic.contains("http_status=None"), "{diagnostic}");
            assert!(!diagnostic.contains(sensitive), "{diagnostic}");
            if category == "io" {
                assert!(diagnostic.contains("io_error=Some((ConnectionReset, None))"), "{diagnostic}");
            }
        }
        let os_error = std::io::Error::from_raw_os_error(13);
        let expected = format!("io_error=Some(({:?}, Some(13)))", os_error.kind());
        let diagnostic = list_buckets_readiness_error(&SdkError::dispatch_failure(ConnectorError::io(os_error.into())));
        assert!(diagnostic.contains(&expected), "{diagnostic}");
    }

    #[tokio::test]
    async fn capture_log_path_uses_temp_directory_basename() {
        let env = RustFSTestEnvironment::with_address("127.0.0.1:9000")
            .await
            .expect("test directory");
        let root = Path::new(&env.temp_dir);
        assert!(root.is_absolute() && root.is_dir());
        assert!(root.join("kms-keys").is_absolute());
        assert!(!env.temp_dir.contains(' '));
        assert_eq!(std::path::absolute(TEST_PORT_COUNTER_PATH).unwrap().parent(), root.parent());
        assert_eq!(std::path::absolute(TEST_PORT_LOCK_DIR).unwrap().parent(), root.parent());
        let log = capture_log_path(root.parent().expect("fixture root"), &env.temp_dir).expect("fixture log");
        assert_eq!(log.file_stem(), root.file_name());
        assert_eq!(
            capture_log_path(Path::new("/tmp/e2e-logs"), "/tmp/rustfs_e2e_test_abc"),
            Some(PathBuf::from("/tmp/e2e-logs/rustfs_e2e_test_abc.log"))
        );
    }

    #[test]
    fn e2e_port_allocator_uses_default_range() {
        assert_eq!(
            parse_test_port_allocator_config(None, None).expect("default port allocator config"),
            TestPortAllocatorConfig {
                min: TEST_PORT_MIN,
                range: TEST_PORT_RANGE
            }
        );
    }

    #[test]
    fn e2e_port_allocator_accepts_explicit_test_range() {
        let config = parse_test_port_allocator_config(Some("31000"), Some("128")).expect("explicit port range");

        assert_eq!(advance_test_port(31127, config), 31000);
        assert!(config.contains(&31000));
        assert!(config.contains(&31127));
        assert!(!config.contains(&31128));
        let last = config.allocation_end(31126, true, &[]).expect("last available pair");
        assert_eq!(advance_test_port(last, config), 31000);
        assert_eq!(config.allocation_end(31127, true, &[]), None);
        assert_eq!(config.allocation_end(31127, false, &[]), Some(31127));
        assert_eq!(config.allocation_end(31000, true, &[31001]), None);
        assert_eq!(config.allocation_end(31000, true, &[31000]), None);
        let high = parse_test_port_allocator_config(Some("65534"), Some("2")).unwrap();
        assert_eq!(high.allocation_end(u16::MAX, true, &[]), None);
    }

    #[test]
    fn e2e_port_allocator_rejects_invalid_override() {
        assert!(parse_test_port_allocator_config(Some("1023"), Some("1")).is_err());
        assert!(parse_test_port_allocator_config(Some("65000"), Some("1000")).is_err());
        assert!(parse_test_port_allocator_config(Some("31000"), Some("0")).is_err());
        assert!(parse_test_port_allocator_config(Some("not-a-port"), Some("128")).is_err());
    }

    #[test]
    fn e2e_port_allocator_reports_attempt_window_and_last_bind_error() {
        let config = TestPortAllocatorConfig { min: 41000, range: 3 };
        let error = std::io::Error::from(ErrorKind::PermissionDenied);

        let message = no_available_test_port_error(config, config.range, Some(&error));

        assert!(message.contains("41000..=41002"));
        assert!(message.contains("after 3 attempts"));
        assert!(message.contains("last bind error"));
        assert!(message.contains("permission denied"));
    }

    #[test]
    fn resolves_rustfs_binary_in_configured_cargo_target_directory() {
        let workspace = Path::new("workspace");
        let profile = if cfg!(debug_assertions) { "debug" } else { "release" };
        let binary = format!("rustfs{}", std::env::consts::EXE_SUFFIX);
        assert_eq!(
            resolve_rustfs_binary_path(workspace, None),
            workspace.join("target").join(profile).join(&binary)
        );
        assert_eq!(
            resolve_rustfs_binary_path(workspace, Some(Path::new("custom-target"))),
            workspace.join("custom-target").join(profile).join(&binary)
        );

        let absolute = std::env::temp_dir().join("rustfs-e2e-custom-target");
        assert_eq!(
            resolve_rustfs_binary_path(workspace, Some(&absolute)),
            absolute.join(profile).join(binary)
        );
    }

    #[test]
    fn full_feature_enables_any_required_feature() {
        assert!(rustfs_build_feature_enabled(Some("full"), "sftp"));
        assert!(rustfs_build_feature_enabled(Some("ftps, full"), "webdav"));
    }

    #[test]
    fn explicit_binary_without_run_receipt_is_rejected() {
        const CHILD_ENV: &str = "RUSTFS_E2E_RECEIPT_TEST_CHILD";
        if std::env::var_os(CHILD_ENV).is_some() {
            rustfs_binary_path_with_features(None);
            return;
        }
        let executable = std::env::current_exe().expect("locate isolated test process");
        let output = Command::new(&executable)
            .args([
                "--exact",
                "common::tests::explicit_binary_without_run_receipt_is_rejected",
                "--nocapture",
            ])
            .env(CHILD_ENV, "1")
            .env("CARGO_BIN_EXE_rustfs", &executable)
            .env_remove("RUSTFS_E2E_BINARY_RECEIPT")
            .output()
            .expect("run the missing-receipt scenario with isolated environment variables");
        assert!(!output.status.success(), "an explicit binary must not bypass run verification");
        assert!(String::from_utf8_lossy(&output.stderr).contains("missing E2E run receipt"));
    }

    #[test]
    fn e2e_run_receipt_rejects_replaced_binary_and_missing_features() {
        let directory = std::env::temp_dir().join(format!("rustfs-e2e-receipt-test-{}", Uuid::new_v4()));
        stdfs::create_dir(&directory).expect("create receipt fixture");
        let binary = directory.join("rustfs");
        let receipt = directory.join("receipt.json");
        stdfs::write(&binary, "server").expect("write fixture binary");
        let metadata = binary.metadata().expect("stat fixture binary");
        let modified_ns = metadata
            .modified()
            .expect("modified time")
            .duration_since(std::time::UNIX_EPOCH)
            .expect("positive timestamp")
            .as_nanos();
        let record = serde_json::json!({
            "schema": 1,
            "workspace": directory.canonicalize().expect("canonical workspace"),
            "binary": binary.canonicalize().expect("canonical binary"),
            "size": metadata.len(),
            "modified_ns": modified_ns,
            "features": ["default", "full", "ftps", "webdav", "sftp"]
        });
        stdfs::write(&receipt, serde_json::to_vec(&record).expect("serialize receipt")).expect("write receipt");
        verify_e2e_binary_receipt(&receipt, &directory, &binary, Some("sftp,webdav")).expect("resolved feature subset");
        verify_e2e_binary_receipt(&receipt, &directory, &binary, Some("full")).expect("full was actually requested");
        assert_eq!(
            verify_e2e_binary_receipt(&receipt, &directory, &binary, Some("m-compatible"))
                .expect_err("full does not enable m-compatible")
                .kind(),
            ErrorKind::InvalidInput
        );
        #[cfg(windows)]
        {
            let mut win32 = record.clone();
            for field in ["workspace", "binary"] {
                let canonical = record[field].as_str().expect("UTF-8 fixture path");
                let ordinary = if let Some(unc) = canonical.strip_prefix(r"\\?\UNC\") {
                    format!(r"\\{unc}")
                } else {
                    canonical
                        .strip_prefix(r"\\?\")
                        .expect("extended-length fixture path")
                        .to_owned()
                };
                assert_ne!(ordinary, canonical);
                win32[field] = serde_json::json!(ordinary);
            }
            stdfs::write(&receipt, serde_json::to_vec(&win32).expect("serialize Win32 receipt")).expect("write Win32 receipt");
            verify_e2e_binary_receipt(&receipt, &directory, &binary, Some("sftp"))
                .expect("accept the Win32 spellings in a Python receipt");
        }
        let other = directory.join("old-server");
        stdfs::write(&other, "server").expect("write alternate binary");
        assert!(verify_e2e_binary_receipt(&receipt, &directory, &other, None).is_err());
        for (field, value) in [
            ("schema", serde_json::json!(2)),
            ("workspace", serde_json::json!(std::env::temp_dir())),
            ("binary", serde_json::json!(&other)),
            ("binary", serde_json::json!("rustfs")),
            ("size", serde_json::json!(metadata.len() + 1)),
            ("modified_ns", serde_json::json!(modified_ns + 1)),
        ] {
            let mut invalid = record.clone();
            invalid[field] = value;
            stdfs::write(&receipt, serde_json::to_vec(&invalid).expect("serialize invalid receipt"))
                .expect("write invalid receipt");
            assert_eq!(
                verify_e2e_binary_receipt(&receipt, &directory, &binary, None)
                    .expect_err(field)
                    .kind(),
                ErrorKind::InvalidData
            );
        }
        stdfs::write(&receipt, serde_json::to_vec(&record).expect("serialize receipt")).expect("restore receipt");
        stdfs::write(&binary, "different server").expect("replace fixture binary");
        assert!(verify_e2e_binary_receipt(&receipt, &directory, &binary, None).is_err());
        stdfs::remove_file(&receipt).expect("remove expired receipt");
        assert_eq!(
            verify_e2e_binary_receipt(&receipt, &directory, &binary, None)
                .expect_err("expired receipt")
                .kind(),
            ErrorKind::NotFound
        );
        stdfs::remove_dir_all(directory).expect("remove receipt fixture");
    }

    const FAKE_VOLUME_ROOT: &str = if cfg!(windows) {
        "/R:/tmp/rustfs_cluster_test_FAKE"
    } else {
        "/tmp/rustfs_cluster_test_FAKE"
    };

    /// Build the volume list without allocating ports, directories, or processes.
    fn fake_cluster(topology: ClusterTopology) -> RustFSTestClusterEnvironment {
        let temp_dir = if cfg!(windows) {
            &FAKE_VOLUME_ROOT[1..]
        } else {
            FAKE_VOLUME_ROOT
        }
        .to_owned();
        let pools = topology.normalized_pools();
        let mut pool_of_node = vec![0usize; topology.node_count];
        for (pool_idx, nodes) in pools.iter().enumerate() {
            for &n in nodes {
                pool_of_node[n] = pool_idx;
            }
        }
        let multidrive = topology.drives_per_node > 1;

        let nodes: Vec<ClusterNode> = (0..topology.node_count)
            .map(|i| {
                let address = format!("127.0.0.1:{}", 9000 + i);
                let data_dirs: Vec<String> = if multidrive {
                    (0..topology.drives_per_node)
                        .map(|d| format!("{}/node{}/drive{}", temp_dir, i, d))
                        .collect()
                } else {
                    vec![format!("{}/node{}", temp_dir, i)]
                };
                ClusterNode {
                    url: format!("http://{}", address),
                    address,
                    management_address: None,
                    legacy_listener: false,
                    data_dir: data_dirs[0].clone(),
                    data_dirs,
                    pool_idx: pool_of_node[i],
                    process: None,
                }
            })
            .collect();

        let node_count = nodes.len();
        RustFSTestClusterEnvironment {
            nodes,
            temp_dir,
            access_key: fixture_access_key(DEFAULT_ACCESS_KEY),
            secret_key: DEFAULT_SECRET_KEY.to_string(),
            extra_env: Vec::new(),
            node_extra_env: vec![Vec::new(); topology.node_count],
            node_capture_log_paths: vec![None; topology.node_count],
            topology,
            volume_proxy_addresses: vec![None; node_count],
            tls_ca_pem: None,
            // No directories were allocated by this fixture.
            retain_data: true,
        }
    }

    #[test]
    fn volume_url_path_round_trips_a_native_drive() {
        let root = tempfile::Builder::new()
            .prefix("rustfs-drive #1 %20-")
            .tempdir()
            .expect("native test drive");
        let path = volume_url_path(root.path().to_str().expect("test drive path"));
        let url = format!("http://127.0.0.1:9000{path}");
        let endpoint = crate::storage_api::Endpoint::try_from(url.as_str()).expect("valid drive URL");
        assert_eq!(endpoint.host_port(), "127.0.0.1:9000");
        assert!(path.contains("%20%231%20%2520-"));
        assert_eq!(
            Path::new(&endpoint.get_file_path())
                .canonicalize()
                .expect("resolve endpoint drive"),
            root.path().canonicalize().expect("resolve test drive")
        );
    }

    #[cfg(windows)]
    #[test]
    fn upgrade_volume_url_path_round_trips_a_native_drive() {
        let root = tempfile::Builder::new()
            .prefix("rustfs-upgrade-drive #1 %20-")
            .tempdir()
            .expect("native test drive");
        let path = upgrade_volume_url_path(root.path().to_str().expect("test drive path"));
        assert!(path.starts_with("//.%5C"));
        assert!(path.contains("%20%231%20%2520-"));
        let url = format!("http://127.0.0.1:9000{path}");
        let endpoint = crate::storage_api::Endpoint::try_from(url.as_str()).expect("valid upgrade drive URL");
        assert_eq!(endpoint.to_string(), url);
        let decoded = endpoint.get_file_path();
        assert!(Path::new(&decoded).is_absolute());
        assert_eq!(
            Path::new(&decoded).canonicalize().expect("resolve upgrade drive"),
            root.path().canonicalize().expect("resolve test drive")
        );
    }

    #[test]
    fn volumes_single_pool_single_drive_is_backward_compatible() {
        // The historical layout: one explicit endpoint per node, space-joined,
        // no ellipses, no `drive` sub-directory.
        let env = fake_cluster(ClusterTopology::single_pool(4));
        assert_eq!(
            env.build_volumes_arg(),
            format!(
                "http://127.0.0.1:9000{FAKE_VOLUME_ROOT}/node0 \
                 http://127.0.0.1:9001{FAKE_VOLUME_ROOT}/node1 \
                 http://127.0.0.1:9002{FAKE_VOLUME_ROOT}/node2 \
                 http://127.0.0.1:9003{FAKE_VOLUME_ROOT}/node3"
            )
        );
    }

    #[tokio::test]
    async fn volumes_single_pool_multidrive_enumerates_every_drive() {
        // 4 nodes x 2 drives -> 8 explicit endpoints, one legacy pool. No
        // ellipses, so the server parser keeps this as a single DistErasure pool.
        let env = fake_cluster(ClusterTopology::single_pool_multidrive(4, 2));
        let expected = (0..4)
            .flat_map(|i| (0..2).map(move |d| format!("http://127.0.0.1:{}{FAKE_VOLUME_ROOT}/node{i}/drive{d}", 9000 + i)))
            .collect::<Vec<_>>()
            .join(" ");
        assert_eq!(env.build_volumes_arg(), expected);
        assert_eq!(env.build_volumes_arg().split(' ').count(), 8);

        let directory = tempfile::tempdir().expect("TLS fixture directory");
        crate::tls_gen::run(crate::tls_gen::Args {
            out_dir: directory.path().to_owned(),
            days: 1,
            force: false,
        })
        .expect("generate TLS bundle");
        for topology in [
            ClusterTopology::single_pool_multidrive(4, 4),
            ClusterTopology::per_node_pools(4, vec![vec![0], vec![1]]),
        ] {
            let mut cluster = fake_cluster(topology);
            let plaintext_volumes = cluster.build_volumes_arg();
            cluster.enable_tls(directory.path()).await.expect("configure TLS");
            assert_eq!(cluster.build_volumes_arg(), plaintext_volumes.replace("http://", "https://"));
            assert!(cluster.nodes.iter().all(|node| node.url.starts_with("https://")));
            assert!(cluster.create_s3_client(0).is_ok(), "trusted SDK client should build");
        }
    }

    #[test]
    fn volumes_two_pool_uses_one_ellipses_arg_per_pool() {
        // Two single-node pools, 2 drives each -> two ellipses arguments. The
        // server parser treats each space-separated ellipses arg as its own pool.
        let env = fake_cluster(ClusterTopology::per_node_pools(2, vec![vec![0], vec![1]]));
        assert_eq!(
            env.build_volumes_arg(),
            format!(
                "http://127.0.0.1:9000{FAKE_VOLUME_ROOT}/node0/drive{{0...1}} \
                 http://127.0.0.1:9001{FAKE_VOLUME_ROOT}/node1/drive{{0...1}}"
            )
        );
    }

    #[test]
    fn topology_rejects_multi_node_pool() {
        // A pool striped across two localhost nodes is not expressible.
        let err = ClusterTopology::per_node_pools(2, vec![vec![0, 1], vec![2, 3]])
            .validate()
            .unwrap_err()
            .to_string();
        assert!(err.contains("not expressible"), "unexpected error: {err}");
    }

    #[test]
    fn topology_rejects_single_drive_multi_pool() {
        // The server parser rejects a single-drive ellipses pool (`drive{0...0}`).
        let err = ClusterTopology::per_node_pools(1, vec![vec![0], vec![1]])
            .validate()
            .unwrap_err()
            .to_string();
        assert!(err.contains("drives_per_node >= 2"), "unexpected error: {err}");
    }

    #[test]
    fn topology_rejects_unassigned_and_duplicated_nodes() {
        // Node 2 is never assigned to a pool.
        let mut t = ClusterTopology::single_pool_multidrive(3, 2);
        t.pools = vec![vec![0], vec![1]];
        assert!(t.validate().unwrap_err().to_string().contains("not assigned"));

        // Node 0 assigned twice.
        let mut t = ClusterTopology::single_pool_multidrive(2, 2);
        t.pools = vec![vec![0], vec![0]];
        assert!(t.validate().unwrap_err().to_string().contains("more than one pool"));
    }

    #[test]
    fn topology_single_pool_accepts_any_drive_count() {
        assert!(ClusterTopology::single_pool(4).validate().is_ok());
        assert!(ClusterTopology::single_pool_multidrive(4, 4).validate().is_ok());
        assert!(ClusterTopology::single_pool_multidrive(1, 1).validate().is_ok());
    }

    #[tokio::test]
    async fn volume_proxy_rewrites_cluster_volume_endpoint() {
        let mut env = RustFSTestClusterEnvironment::new(1)
            .await
            .expect("cluster environment should allocate a node");
        let direct = env.nodes[0].address.clone();
        let proxy = env
            .start_volume_proxy_for_node(0)
            .await
            .expect("volume proxy should bind before the target server starts");
        let proxied = proxy.local_addr().to_string();
        let volumes = env.rustfs_volumes_arg();

        assert!(volumes.contains(&proxied), "volumes must use the proxy address: {volumes}");
        assert!(!volumes.contains(&direct), "volumes must not retain the direct address: {volumes}");
        assert_eq!(proxy.local_addr().port(), proxy.target_addr().port());
        assert_ne!(proxy.local_addr().ip(), proxy.target_addr().ip());
        assert_eq!(env.nodes[0].address, direct, "S3 clients must retain the direct address");
        let mut endpoint =
            crate::storage_api::Endpoint::try_from(volumes.as_str()).expect("proxied volume should be a valid endpoint");
        endpoint
            .update_is_local(proxy.target_addr().port())
            .expect("proxied endpoint locality should resolve");
        assert!(endpoint.is_local, "the proxied node must keep its local disk and first-disk authority");
        assert_eq!(
            endpoint.host_port(),
            proxied,
            "the local RPC audience must be the advertised proxy authority"
        );
        assert_eq!(
            Path::new(&endpoint.get_file_path())
                .canonicalize()
                .expect("resolve proxied drive"),
            Path::new(&env.nodes[0].data_dir)
                .canonicalize()
                .expect("resolve cluster drive")
        );

        proxy.shutdown().await;
    }

    #[tokio::test]
    async fn cluster_listener_allocation_preserves_the_other_nodes_on_rolling_upgrade()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut cluster = RustFSTestClusterEnvironment::new(4).await?;
        cluster.enable_management_listeners().await?;
        let original = cluster.nodes.iter().map(ClusterNode::admin_url).collect::<Vec<_>>();
        let ports = cluster.allocated_ports()?;
        assert_eq!(ports.into_iter().collect::<std::collections::HashSet<_>>().len(), 8);
        assert_eq!(cluster.nodes[1].admin_path("v5", "v3"), "v5");
        cluster.nodes[1].legacy_listener = true;
        assert_eq!(cluster.nodes[1].admin_path("v5", "v3"), "v3");
        assert_eq!(cluster.nodes[0].admin_path("v5", "v3"), "v5");
        assert_eq!(cluster.nodes[1].admin_url(), cluster.nodes[1].url);
        assert_eq!(cluster.nodes[0].admin_url(), original[0]);
        cluster.nodes[1].legacy_listener = false;
        cluster.nodes[2].management_address = None;
        assert_eq!(cluster.nodes[2].admin_path("v5", "v3"), "v5");
        cluster.enable_management_listeners().await?;
        for i in [0, 1, 3] {
            assert_eq!(cluster.nodes[i].admin_url(), original[i]);
        }
        assert_ne!(cluster.nodes[2].admin_url(), cluster.nodes[2].url);
        Ok(())
    }

    #[tokio::test]
    async fn cluster_data_dirs_use_os_temporary_directory() {
        let cluster = RustFSTestClusterEnvironment::new(1).await.expect("allocate isolated cluster");
        let root = PathBuf::from(&cluster.temp_dir);
        assert!(
            root.starts_with(std::env::temp_dir()),
            "cluster must honor the selected temporary filesystem"
        );
        for node in &cluster.nodes {
            assert!(Path::new(&node.data_dir).starts_with(&root));
            assert!(node.data_dirs.iter().all(|drive| Path::new(drive).starts_with(&root)));
        }
        drop(cluster);
        assert!(!root.exists(), "dropping the fixture must remove its owned directories");
    }

    #[test]
    fn cluster_node_env_supports_per_node_overrides() {
        let mut env = fake_cluster(ClusterTopology::single_pool(4));
        env.set_node_env(2, "RUSTFS_INTERNODE_RPC_MSGPACK_ONLY", "true").unwrap();
        assert_eq!(
            env.node_extra_env[2].as_slice(),
            [("RUSTFS_INTERNODE_RPC_MSGPACK_ONLY".to_string(), "true".to_string())]
        );
    }

    #[test]
    fn cluster_node_log_capture_supports_per_node_paths() {
        let mut env = fake_cluster(ClusterTopology::single_pool(3));
        env.set_node_capture_log_path(1, "/tmp/node1.log").unwrap();
        assert_eq!(env.node_capture_log_paths[0], None);
        assert_eq!(env.node_capture_log_paths[1], Some("/tmp/node1.log".to_string()));
        assert_eq!(env.node_capture_log_paths[2], None);
        assert!(env.set_node_capture_log_path(3, "/tmp/invalid.log").is_err());
    }

    #[test]
    fn cluster_node_env_rejects_invalid_index() {
        let mut env = fake_cluster(ClusterTopology::single_pool(4));
        let err = env
            .set_node_env(4, "RUSTFS_INTERNODE_RPC_MSGPACK_ONLY", "true")
            .unwrap_err()
            .to_string();
        assert!(err.contains("invalid"), "unexpected error: {err}");
    }
}
