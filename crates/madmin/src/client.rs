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

//! Admin API HTTP client for heal and scanner management (rustfs/backlog#1869).
//!
//! Management requests are signed for the dedicated RustFS Admin API v5 listener.
//! The standalone wire structs also decode stored administrative reports.

use crate::heal_commands::HealResultItem;
use http::Method;
use serde::{Deserialize, Serialize, de};
use std::time::Duration;

pub mod v5;

/// Default admin API path prefix on a RustFS endpoint.
pub const DEFAULT_ADMIN_API_PREFIX: &str = "/rustfs/admin";
/// Default SigV4 region when the server has no explicit region configured.
pub const DEFAULT_REGION: &str = "us-east-1";

/// Scan mode for a heal request, mirroring the server's numeric-or-name wire
/// encoding (`0` unknown/default, `1` normal, `2` deep).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum HealScanMode {
    /// Server default; behaves as [`HealScanMode::Normal`].
    #[default]
    Unknown,
    /// Metadata-level checks only.
    Normal,
    /// Full bitrot verification while healing.
    Deep,
}

impl HealScanMode {
    fn wire_number(self) -> u8 {
        match self {
            Self::Unknown => 0,
            Self::Normal => 1,
            Self::Deep => 2,
        }
    }

    fn from_wire_number(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Unknown),
            1 => Some(Self::Normal),
            2 => Some(Self::Deep),
            _ => None,
        }
    }

    fn from_wire_name(value: &str) -> Option<Self> {
        match value {
            "unknown" => Some(Self::Unknown),
            "normal" => Some(Self::Normal),
            "deep" => Some(Self::Deep),
            _ => None,
        }
    }
}

impl Serialize for HealScanMode {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u8(self.wire_number())
    }
}

impl<'de> Deserialize<'de> for HealScanMode {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct HealScanModeVisitor;

        impl de::Visitor<'_> for HealScanModeVisitor {
            type Value = HealScanMode;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a heal scan mode number or name")
            }

            fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
                u8::try_from(value)
                    .ok()
                    .and_then(HealScanMode::from_wire_number)
                    .ok_or_else(|| E::custom(format!("unknown heal scan mode number: {value}")))
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
                HealScanMode::from_wire_name(value).ok_or_else(|| E::custom(format!("unknown heal scan mode name: {value}")))
            }
        }

        deserializer.deserialize_any(HealScanModeVisitor)
    }
}

/// Heal options for an admin heal request (mirror of the server body type).
/// Fields default on decode: a client should tolerate a server response whose
/// settings object omits fields it never set.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HealOpts {
    #[serde(default)]
    pub recursive: bool,
    #[serde(rename = "dryRun", default)]
    pub dry_run: bool,
    #[serde(default)]
    pub remove: bool,
    #[serde(default)]
    pub recreate: bool,
    #[serde(rename = "scanMode", default)]
    pub scan_mode: HealScanMode,
    #[serde(rename = "updateParity", default)]
    pub update_parity: bool,
    #[serde(rename = "nolock", default)]
    pub no_lock: bool,
    #[serde(rename = "pool", default)]
    pub pool: Option<usize>,
    #[serde(rename = "set", default)]
    pub set: Option<usize>,
}

/// Successful heal start / path-scoped cancel response.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealStartSuccess {
    pub client_token: String,
    pub client_address: String,
    #[serde(default)]
    pub start_time: String,
}

/// Heal task status response (query, cancel-with-token, start-then-poll).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealTaskStatus {
    /// `running` | `finished` | `stopped` | `notFound`.
    pub summary: String,
    /// Failure detail for stopped tasks; empty otherwise.
    #[serde(rename = "detail", default)]
    pub failure_detail: String,
    #[serde(default)]
    pub start_time: String,
    #[serde(default)]
    pub settings: HealOpts,
    #[serde(default)]
    pub items: Vec<HealResultItem>,
    #[serde(default)]
    pub truncated: bool,
    /// Live progress snapshot; the exact shape is owned by the heal runtime.
    #[serde(default)]
    pub progress: Option<serde_json::Value>,
    /// Canonical heal-owner result. Missing or future states are not repair proof.
    #[serde(default)]
    pub outcome: Option<serde_json::Value>,
    #[serde(default, alias = "next_seq")]
    pub next_seq: Option<u64>,
    #[serde(default, alias = "min_seq")]
    pub min_seq: Option<u64>,
}

/// Background heal report. Known top-level fields are
/// typed; the flattened heal info and operations matrix pass through verbatim.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundHealStatus {
    /// `disabled` | `uninitialized` | `idle` | `active` | `degraded`.
    pub state: String,
    #[serde(default)]
    pub heal_queue_length: u64,
    #[serde(default)]
    pub heal_active_tasks: u64,
    #[serde(default)]
    pub cluster_status_complete: bool,
    /// Missing on older servers; absent coverage or counts mean unknown.
    #[serde(default)]
    pub coverage: Option<BackgroundHealCoverage>,
    #[serde(default)]
    pub progress: Option<serde_json::Value>,
    /// Remaining wire fields (flattened `BackgroundHealInfo` plus the
    /// priority-by-source operations matrix), carried verbatim.
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Node coverage of a background heal status snapshot. Counters describe only
/// nodes with usable snapshots; unknown peers may still be running heal work.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundHealCoverage {
    #[serde(default)]
    pub expected: Option<usize>,
    #[serde(default)]
    pub responded: Option<usize>,
    #[serde(default)]
    pub unknown: Option<usize>,
    /// Stable reason codes; unknown future codes are preserved verbatim.
    #[serde(default)]
    pub reasons: Vec<String>,
}

/// Archived scanner report, typed at the fields operators branch
/// on; everything else passes through verbatim.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScannerStatus {
    pub enabled: bool,
    /// `fresh` | `stale` | `unknown`; absent when the scanner never completed
    /// a cycle.
    #[serde(default)]
    pub freshness: Option<ScannerFreshness>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Archived response for the synchronous
/// full-rescan reset path.
#[derive(Debug, Clone, Deserialize)]
pub struct ScannerCycleResetResponse {
    pub status: String,
    pub mode: String,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Archived response for the synchronous
/// full-rebuild reset path.
#[derive(Debug, Clone, Deserialize)]
pub struct ScannerUsageStateResetResponse {
    pub status: String,
    pub mode: String,
    pub usage_state: String,
    pub leader_epoch: u64,
    pub next_cycle: u64,
    pub reset_paths: Vec<String>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Durable scanner usage-state recovery intent response.
#[derive(Debug, Clone, Deserialize)]
pub struct ScannerUsageRecoveryIntentResponse {
    /// `accepted`, `replayed`, or `found`.
    pub status: String,
    pub action: String,
    pub mode: String,
    pub intent_id: String,
    pub state: String,
    #[serde(default)]
    pub actor_sha256: Option<String>,
    #[serde(default)]
    pub idempotency_key_sha256: Option<String>,
    #[serde(default)]
    pub request_sha256: Option<String>,
    #[serde(default)]
    pub accepted_at_unix_secs: Option<u64>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Freshness block of the scanner status response.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScannerFreshness {
    /// `fresh` | `stale` | `unknown`.
    pub state: String,
}

impl ScannerStatus {
    /// Convenience accessor for the freshness state string.
    pub fn freshness(&self) -> &str {
        self.freshness
            .as_ref()
            .map(|freshness| freshness.state.as_str())
            .unwrap_or("unknown")
    }
}

/// Everything that can go wrong in an admin client call.
#[derive(Debug)]
pub enum AdminClientError {
    /// The endpoint URL could not be parsed.
    InvalidEndpoint(String),
    /// Request build/send failed (DNS, connect, timeout, body read).
    Transport(reqwest::Error),
    /// The server answered a non-2xx status.
    HttpStatus { status: u16, body: String },
    /// The response body did not decode into the expected shape.
    Decode { message: String },
}

impl std::fmt::Display for AdminClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidEndpoint(message) => write!(f, "invalid admin endpoint: {message}"),
            Self::Transport(err) => write!(f, "admin request transport failure: {err}"),
            Self::HttpStatus { status, body } => write!(f, "admin request failed with HTTP {status}: {body}"),
            Self::Decode { message } => write!(f, "admin response decode failure: {message}"),
        }
    }
}

impl std::error::Error for AdminClientError {}

impl From<reqwest::Error> for AdminClientError {
    fn from(err: reqwest::Error) -> Self {
        Self::Transport(err)
    }
}

/// A signed client for a RustFS admin API.
#[derive(Debug, Clone)]
pub struct AdminClient {
    endpoint: reqwest::Url,
    access_key: String,
    secret_key: String,
    session_token: String,
    region: String,
    api_prefix: String,
    http: reqwest::Client,
}

impl AdminClient {
    /// Build a client for the management origin (e.g. `http://127.0.0.1:9001`)
    /// using root or admin credentials. Configure a reverse proxy's full
    /// path prefix with [`Self::with_api_prefix`]. Requests are SigV4-signed
    /// for that origin and redirects are rejected.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use rustfs_madmin::{AdminClient, AdminClientError};
    ///
    /// async fn server_info(
    ///     management_origin: &str,
    ///     access_key: &str,
    ///     secret_key: &str,
    /// ) -> Result<serde_json::Value, AdminClientError> {
    ///     let client = AdminClient::new(management_origin, access_key, secret_key)?
    ///         .with_api_prefix("/proxy/rustfs/admin");
    ///     client.get_json("/v5/clusterSnapshot").await
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the endpoint is not an HTTP(S) origin or the HTTP
    /// client cannot be initialized.
    pub fn new(endpoint: &str, access_key: &str, secret_key: &str) -> Result<Self, AdminClientError> {
        let url = reqwest::Url::parse(endpoint).map_err(|err| AdminClientError::InvalidEndpoint(err.to_string()))?;
        let has_origin_shape = endpoint.split_once("://").is_some_and(|(_, authority)| {
            let authority = authority.strip_suffix('/').unwrap_or(authority);
            !authority.is_empty() && !authority.contains(['/', '\\', '@'])
        });
        if !has_origin_shape
            || !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(AdminClientError::InvalidEndpoint(
                "expected an HTTP(S) management origin; configure the API path separately".to_string(),
            ));
        }
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(AdminClientError::Transport)?;
        Ok(Self {
            endpoint: url,
            access_key: access_key.to_string(),
            secret_key: secret_key.to_string(),
            session_token: String::new(),
            region: DEFAULT_REGION.to_string(),
            api_prefix: DEFAULT_ADMIN_API_PREFIX.to_string(),
            http,
        })
    }

    /// Attach an STS session token (signed as `x-amz-security-token`).
    pub fn with_session_token(mut self, session_token: impl Into<String>) -> Self {
        self.session_token = session_token.into();
        self
    }

    /// Override the SigV4 region (defaults to `us-east-1`, matching a
    /// region-less RustFS deployment).
    pub fn with_region(mut self, region: impl Into<String>) -> Self {
        self.region = region.into();
        self
    }

    /// Configure a trusted reverse proxy prefix ending in `/rustfs/admin`.
    /// The proxy removes the outer path before authentication.
    pub fn with_api_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.api_prefix = prefix.into();
        self
    }

    /// Submit a heal and use its full resource name for subsequent reads.
    pub async fn heal_start(
        &self,
        bucket: Option<&str>,
        prefix: Option<&str>,
        opts: &HealOpts,
        force_start: bool,
    ) -> Result<v5::HealJob, AdminClientError> {
        self.create_heal_job_v5(bucket, prefix, opts, force_start, Some(&uuid::Uuid::new_v4().to_string()))
            .await
    }

    /// Read job progress and ensure it still refers to the selected target.
    pub async fn heal_status(
        &self,
        bucket: Option<&str>,
        prefix: Option<&str>,
        name: &str,
    ) -> Result<v5::HealJob, AdminClientError> {
        let job = self.get_heal_job_v5(name, None, None).await?;
        checked_target(job, bucket, prefix)
    }

    /// Read the first page or continue using the server's opaque page token.
    pub async fn heal_status_since(
        &self,
        bucket: Option<&str>,
        prefix: Option<&str>,
        name: &str,
        page_token: Option<&str>,
    ) -> Result<v5::HealJob, AdminClientError> {
        let job = self.get_heal_job_v5(name, Some(100), page_token).await?;
        checked_target(job, bucket, prefix)
    }

    /// Cancel only a named generation. A path alone cannot identify a job.
    pub async fn heal_stop(
        &self,
        bucket: Option<&str>,
        prefix: Option<&str>,
        name: Option<&str>,
    ) -> Result<v5::Receipt, AdminClientError> {
        let name = name.ok_or_else(|| AdminClientError::InvalidEndpoint("expected a healJobs resource name".into()))?;
        let job = self.heal_status(bucket, prefix, name).await?;
        self.cancel_heal_job_v5(name, &job.etag, Some(&uuid::Uuid::new_v4().to_string()))
            .await
    }

    pub async fn background_heal_status(&self) -> Result<v5::BackgroundHeal, AdminClientError> {
        self.get_background_heal_v5().await
    }

    pub async fn scanner_status(&self) -> Result<v5::Scanner, AdminClientError> {
        self.get_scanner_v5().await
    }

    /// Submit once. Poll the returned name with [`Self::get_scanner_reset_operation_v5`].
    pub async fn scanner_cycle_state_reset_full_rescan(&self) -> Result<v5::ScannerResetOperation, AdminClientError> {
        let observed = self.get_scanner_v5().await?;
        self.reset_scanner_cycle_v5(&observed.etag, "Requested full scanner rescan", Some(&uuid::Uuid::new_v4().to_string()))
            .await
    }

    /// Submit a usage rebuild and return its operation without waiting for completion.
    pub async fn scanner_usage_state_reset_full_rebuild(&self) -> Result<v5::ScannerResetOperation, AdminClientError> {
        self.scanner_usage_state_accept_full_rebuild_intent(&uuid::Uuid::new_v4().to_string())
            .await
    }

    /// Supply a canonical UUIDv4. A committed operation contains the recovery intent ID.
    pub async fn scanner_usage_state_accept_full_rebuild_intent(
        &self,
        request_id: &str,
    ) -> Result<v5::ScannerResetOperation, AdminClientError> {
        if !v5::uuid_v4(request_id) {
            return Err(AdminClientError::InvalidEndpoint("expected a UUIDv4 request ID".into()));
        }
        let observed = self.get_scanner_v5().await?;
        self.reset_scanner_usage_v5(&observed.etag, "Requested full usage rebuild", false, Some(request_id))
            .await
    }

    pub async fn scanner_usage_state_recovery_intent_status(
        &self,
        intent_id: &str,
    ) -> Result<v5::RecoveryIntent, AdminClientError> {
        self.get_usage_recovery_intent_v5(intent_id).await
    }

    pub async fn ilm_expiry_status(&self) -> Result<serde_json::Value, AdminClientError> {
        self.get_json("/v5/expiryStatus").await
    }

    pub async fn replacement_recovery_status(&self) -> Result<serde_json::Value, AdminClientError> {
        self.get_json("/v5/replacementRecovery").await
    }

    /// Signed GET returning a decoded JSON body; escape hatch for endpoints
    /// this client does not wrap yet. Pass a path under the configured API
    /// prefix, such as `/v5/scanner`.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid path, a transport failure, an HTTP
    /// error or redirect, or an invalid JSON response.
    pub async fn get_json<T: for<'de> Deserialize<'de>>(&self, path: &str) -> Result<T, AdminClientError> {
        let url = self.url_for(path, &[])?;
        let request = self.sign_and_build(Method::GET, url, Vec::new(), None).await?;
        self.execute(request).await
    }

    pub(crate) fn url_for(&self, path: &str, query: &[(&str, String)]) -> Result<reqwest::Url, AdminClientError> {
        let invalid_path = || AdminClientError::InvalidEndpoint("expected a path under the configured API prefix".to_string());
        let prefix = self.api_prefix.trim_end_matches('/');
        let route = path.split_once('?').map_or(path, |(route, _)| route);
        if !prefix.starts_with('/')
            || !prefix.ends_with(DEFAULT_ADMIN_API_PREFIX)
            || prefix.contains("//")
            || prefix.contains(['?', '#'])
            || !route
                .strip_prefix("/v5/")
                .is_some_and(|name| !name.is_empty() && !name.starts_with('/'))
            || path.contains('#')
        {
            return Err(invalid_path());
        }
        let mut url = self
            .endpoint
            .join(&format!("{prefix}{path}"))
            .map_err(|err| AdminClientError::InvalidEndpoint(err.to_string()))?;
        // Refuse paths that URL parsing would normalize before signing.
        if url.path() != format!("{prefix}{route}") {
            return Err(invalid_path());
        }
        if !query.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (key, value) in query {
                pairs.append_pair(key, value);
            }
        }
        Ok(url)
    }

    fn signing_uri(&self, url: &reqwest::Url) -> Result<String, AdminClientError> {
        let api_prefix = self.api_prefix.trim_end_matches('/');
        let route = url
            .path()
            .strip_prefix(api_prefix)
            .ok_or_else(|| AdminClientError::InvalidEndpoint("request is outside the configured API prefix".to_string()))?;
        let mut uri = url.origin().ascii_serialization();
        uri.push_str(DEFAULT_ADMIN_API_PREFIX);
        uri.push_str(route);
        if let Some(query) = url.query() {
            uri.push('?');
            uri.push_str(query);
        }
        Ok(uri)
    }

    /// Build a SigV4-signed request via the same signer the server trusts,
    /// then hand the signed headers to the HTTP client. The signature covers
    /// method, path, query, and an unsigned-payload marker — the same shape
    /// RustFS itself sends for peer admin calls.
    pub(crate) async fn sign_and_build(
        &self,
        method: Method,
        url: reqwest::Url,
        body: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<reqwest::Request, AdminClientError> {
        self.signed_request(method, url, body, content_type, rustfs_signer::constants::UNSIGNED_PAYLOAD)
    }

    fn signed_request(
        &self,
        method: Method,
        url: reqwest::Url,
        body: Vec<u8>,
        content_type: Option<&str>,
        payload_hash: &str,
    ) -> Result<reqwest::Request, AdminClientError> {
        let authority = match (url.host_str(), url.port()) {
            (Some(host), Some(port)) => format!("{host}:{port}"),
            (Some(host), None) => host.to_string(),
            _ => return Err(AdminClientError::InvalidEndpoint("endpoint has no authority".to_string())),
        };
        let mut builder = http::Request::builder()
            .method(method.clone())
            .uri(self.signing_uri(&url)?)
            .header(http::header::HOST, &authority)
            .header("x-amz-content-sha256", payload_hash);
        if let Some(content_type) = content_type {
            builder = builder.header(http::header::CONTENT_TYPE, content_type);
        }
        // Only the signed head is used: its headers are copied onto the reqwest
        // request below, which carries the real body, so no body is attached.
        let unsigned = builder
            .body(())
            .map_err(|err| AdminClientError::InvalidEndpoint(format!("build request failed: {err}")))?;
        let signed = rustfs_signer::try_sign_v4(
            unsigned,
            i64::try_from(body.len()).map_err(|_| AdminClientError::InvalidEndpoint("admin request too large".into()))?,
            &self.access_key,
            &self.secret_key,
            &self.session_token,
            &self.region,
        )
        .map_err(|_| AdminClientError::InvalidEndpoint("unable to sign admin request".into()))?;

        let mut request = self
            .http
            .request(method, url)
            .body(body)
            .build()
            .map_err(AdminClientError::Transport)?;
        let headers = request.headers_mut();
        for (name, value) in signed.headers().iter() {
            headers.insert(name, value.clone());
        }
        Ok(request)
    }

    pub(crate) async fn execute<T: for<'de> Deserialize<'de>>(&self, request: reqwest::Request) -> Result<T, AdminClientError> {
        let response = self.http.execute(request).await?;
        let status = response.status();
        let bytes = response.bytes().await?;
        if !status.is_success() {
            return Err(AdminClientError::HttpStatus {
                status: status.as_u16(),
                body: String::from_utf8_lossy(&bytes).into_owned(),
            });
        }
        serde_json::from_slice(&bytes).map_err(|err| AdminClientError::Decode {
            message: err.to_string(),
        })
    }
}

fn checked_target(job: v5::HealJob, bucket: Option<&str>, prefix: Option<&str>) -> Result<v5::HealJob, AdminClientError> {
    if job.bucket.as_deref() != bucket || job.prefix.as_deref() != prefix {
        return Err(v5::invalid_resource());
    }
    Ok(job)
}

/// Encode a single path segment (slashes are content, not separators, inside
/// bucket/prefix path params).
pub(crate) fn percent_encode_path_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(byte as char),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{
        AdminClient, AdminClientError, BackgroundHealStatus, HealOpts, HealScanMode, HealTaskStatus, ScannerCycleResetResponse,
        ScannerStatus, ScannerUsageRecoveryIntentResponse, ScannerUsageStateResetResponse, percent_encode_path_segment,
    };
    use crate::test_support::TestServer;
    use serde_json::json;

    #[test]
    fn path_segments_percent_encode_reserved_characters() {
        assert_eq!(percent_encode_path_segment("a b"), "a%20b");
        assert_eq!(percent_encode_path_segment("a/b"), "a%2Fb");
        assert_eq!(percent_encode_path_segment("ü"), "%C3%BC");
    }

    #[test]
    fn heal_opts_round_trip_through_the_server_wire_shape() {
        let opts = HealOpts {
            recursive: true,
            dry_run: false,
            remove: true,
            recreate: false,
            scan_mode: HealScanMode::Deep,
            update_parity: true,
            no_lock: false,
            pool: Some(1),
            set: Some(2),
        };
        let wire = serde_json::to_value(&opts).unwrap();
        assert_eq!(wire["scanMode"], json!(2), "the server body decodes scanMode as a number");
        let back: HealOpts = serde_json::from_value(wire).unwrap();
        assert_eq!(back.scan_mode, HealScanMode::Deep);
        assert_eq!(back.pool, Some(1));
    }

    #[test]
    fn heal_scan_mode_accepts_both_wire_encodings() {
        assert_eq!(serde_json::from_value::<HealScanMode>(json!(1)).unwrap(), HealScanMode::Normal);
        assert_eq!(serde_json::from_value::<HealScanMode>(json!("deep")).unwrap(), HealScanMode::Deep);
        assert!(serde_json::from_value::<HealScanMode>(json!(9)).is_err());
        assert!(serde_json::from_value::<HealScanMode>(json!("sideways")).is_err());
    }

    #[test]
    fn heal_task_status_decodes_the_server_response_shape() {
        let raw = json!({
            "summary": "finished",
            "detail": "",
            "startTime": "2026-08-17T00:00:00Z",
            "settings": {"recursive": false, "scanMode": 1},
            "items": [{
                "resultId": 1, "type": "object", "bucket": "b", "object": "o", "versionId": "", "detail": "",
                "parityBlocks": 2, "dataBlocks": 2, "diskCount": 4, "setCount": 1,
                "before": {"drives": []}, "after": {"drives": []}, "objectSize": 128
            }],
            "truncated": false
        });
        let status: HealTaskStatus = serde_json::from_value(raw).unwrap();
        assert_eq!(status.summary, "finished");
        assert_eq!(status.items.len(), 1);
        assert_eq!(status.settings.scan_mode, HealScanMode::Normal);
        assert!(status.progress.is_none());
    }

    #[test]
    fn outcome_v3_decoder_preserves_canonical_unknown_and_future_fields() {
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/heal-outcome-v3.json")).expect("shared fixtures");
        for case in cases.as_array().expect("cases") {
            let status: HealTaskStatus = serde_json::from_value(case["response"].clone()).expect("optional outcome response");
            assert_eq!(status.outcome.as_ref(), Some(&case["response"]["outcome"]));
            assert_eq!((status.next_seq, status.min_seq), (Some(9), Some(4)));
            assert!(status.truncated);
        }
        let old: HealTaskStatus = serde_json::from_value(json!({"summary":"finished"})).expect("legacy response");
        assert!(old.outcome.is_none() && old.next_seq.is_none() && old.min_seq.is_none());
        let future = json!({"execution":{"state":"future_state"},"newField":7});
        let status: HealTaskStatus =
            serde_json::from_value(json!({"summary":"running","outcome":future})).expect("future outcome remains opaque");
        assert_eq!(status.outcome, Some(future));
    }

    #[test]
    fn background_heal_status_types_known_fields_and_passes_the_rest_through() {
        let raw = json!({
            "state": "active",
            "bitrotStartTime": "t",
            "healQueueLength": 3,
            "healActiveTasks": 1,
            "healOperations": {"queueLength": 3},
            "clusterStatusComplete": true
        });
        let status: BackgroundHealStatus = serde_json::from_value(raw).unwrap();
        assert_eq!(status.state, "active");
        assert_eq!(status.heal_queue_length, 3);
        assert!(status.cluster_status_complete);
        assert!(status.coverage.is_none(), "legacy payloads have unknown coverage");
        assert!(status.extra.contains_key("healOperations"), "unknown nested payloads must pass through");
    }

    #[test]
    fn background_heal_status_missing_coverage_fields_remain_unknown() {
        for raw in [json!({"state": "degraded"}), json!({"state": "degraded", "coverage": {}})] {
            let status: BackgroundHealStatus = serde_json::from_value(raw).expect("partial legacy payload decodes");
            assert!(!status.cluster_status_complete);
            if let Some(coverage) = status.coverage {
                assert_eq!(coverage.expected, None);
                assert_eq!(coverage.responded, None);
                assert_eq!(coverage.unknown, None);
            }
        }
    }

    #[test]
    fn background_heal_status_preserves_future_fields_and_reasons() {
        let raw = json!({
            "state": "degraded", "clusterStatusComplete": false,
            "coverage": {"expected": 3, "responded": 1, "unknown": 2, "reasons": ["future_reason"], "futureCoverage": true},
            "futureStatus": {"value": 7}
        });
        let status: BackgroundHealStatus = serde_json::from_value(raw).expect("future additive fields decode");
        assert_eq!(status.extra["futureStatus"]["value"], 7);
        let coverage = status.coverage.expect("coverage supplied");
        assert_eq!(coverage.expected, Some(3));
        assert_eq!(coverage.responded, Some(1));
        assert_eq!(coverage.unknown, Some(2));
        assert_eq!(coverage.reasons, ["future_reason"]);
    }

    #[test]
    fn scanner_status_defaults_freshness_to_unknown() {
        let raw = json!({"enabled": true, "freshness": {"state": "stale"}, "metrics": {}});
        let status: ScannerStatus = serde_json::from_value(raw).unwrap();
        assert_eq!(status.freshness(), "stale");
        let bare: ScannerStatus = serde_json::from_value(json!({"enabled": false})).unwrap();
        assert_eq!(bare.freshness(), "unknown");
    }

    #[test]
    fn scanner_reset_responses_preserve_future_fields() {
        let cycle: ScannerCycleResetResponse =
            serde_json::from_value(json!({"status": "reset", "mode": "full-rescan", "future": true})).unwrap();
        assert_eq!(cycle.status, "reset");
        assert_eq!(cycle.mode, "full-rescan");
        assert_eq!(cycle.extra["future"], true);

        let usage: ScannerUsageStateResetResponse = serde_json::from_value(json!({
            "status": "reset",
            "mode": "full-rebuild",
            "usage_state": "bootstrap-pending",
            "leader_epoch": 11,
            "next_cycle": 42,
            "reset_paths": [".usage.json"],
            "future": {"accepted": false}
        }))
        .unwrap();
        assert_eq!(usage.status, "reset");
        assert_eq!(usage.mode, "full-rebuild");
        assert_eq!(usage.usage_state, "bootstrap-pending");
        assert_eq!(usage.leader_epoch, 11);
        assert_eq!(usage.next_cycle, 42);
        assert_eq!(usage.reset_paths, [".usage.json"]);
        assert_eq!(usage.extra["future"]["accepted"], false);

        let intent: ScannerUsageRecoveryIntentResponse = serde_json::from_value(json!({
            "status": "accepted",
            "action": "usage-full-rebuild",
            "mode": "full-rebuild",
            "intent_id": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            "state": "accepted",
            "actor_sha256": "1111111111111111111111111111111111111111111111111111111111111111",
            "idempotency_key_sha256": "2222222222222222222222222222222222222222222222222222222222222222",
            "request_sha256": "3333333333333333333333333333333333333333333333333333333333333333",
            "accepted_at_unix_secs": 7,
            "future": {"worker": "pending"}
        }))
        .unwrap();
        assert_eq!(intent.status, "accepted");
        assert_eq!(intent.action, "usage-full-rebuild");
        assert_eq!(intent.mode, "full-rebuild");
        assert_eq!(intent.intent_id, "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef");
        assert_eq!(intent.state, "accepted");
        assert_eq!(
            intent.actor_sha256.as_deref(),
            Some("1111111111111111111111111111111111111111111111111111111111111111")
        );
        assert_eq!(
            intent.idempotency_key_sha256.as_deref(),
            Some("2222222222222222222222222222222222222222222222222222222222222222")
        );
        assert_eq!(
            intent.request_sha256.as_deref(),
            Some("3333333333333333333333333333333333333333333333333333333333333333")
        );
        assert_eq!(intent.accepted_at_unix_secs, Some(7));
        assert_eq!(intent.extra["future"]["worker"], "pending");

        let legacy_intent: ScannerUsageRecoveryIntentResponse = serde_json::from_value(json!({
            "status": "accepted",
            "action": "usage-full-rebuild",
            "mode": "full-rebuild",
            "intent_id": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            "state": "accepted"
        }))
        .unwrap();
        assert!(legacy_intent.actor_sha256.is_none());
        assert!(legacy_intent.idempotency_key_sha256.is_none());
        assert!(legacy_intent.request_sha256.is_none());
        assert!(legacy_intent.accepted_at_unix_secs.is_none());
    }

    #[test]
    fn invalid_endpoint_is_rejected_without_io() {
        for endpoint in [
            "not a url",
            "ftp://localhost",
            "http://localhost/proxy",
            "http://localhost/proxy/..",
            "http://localhost/?query",
            "http://localhost/#fragment",
            "http://user@localhost",
        ] {
            assert!(
                matches!(AdminClient::new(endpoint, "ak", "sk"), Err(AdminClientError::InvalidEndpoint(_))),
                "{endpoint}"
            );
        }
    }

    #[test]
    fn invalid_admin_paths_are_rejected_before_request() {
        let client = AdminClient::new("http://localhost:9001", "ak", "sk").expect("valid origin");
        for prefix in [
            "https://other.example/admin",
            "//other.example",
            "/a/../admin",
            "/admin?x",
            "/admin#x",
        ] {
            let client = client.clone().with_api_prefix(prefix);
            assert!(
                matches!(client.url_for("/v5/clusterSnapshot", &[]), Err(AdminClientError::InvalidEndpoint(_))),
                "{prefix}"
            );
        }
        let client = client.with_api_prefix("/proxy/rustfs/admin/");
        for path in [
            "https://other.example/admin",
            "//other.example/admin",
            "/../../info",
            "/v3/info",
            "/v4/heal/replacement-recovery",
            "/v5/../v3/info",
            "/%2e%2e/info",
            "/rustfs/admin/v5/clusterSnapshot",
            "/proxy/rustfs/admin/v5/clusterSnapshot",
        ] {
            assert!(matches!(client.url_for(path, &[]), Err(AdminClientError::InvalidEndpoint(_))), "{path}");
        }
    }

    #[tokio::test]
    async fn signed_request_uses_canonical_host() {
        for (origin, host) in [
            ("https://example.com:443", "example.com"),
            ("http://[::1]:9001", "[::1]:9001"),
            ("http://[::1]:80", "[::1]"),
        ] {
            let client = AdminClient::new(origin, "ak", "sk").expect("valid origin");
            let url = client.url_for("/v5/clusterSnapshot", &[]).expect("valid route");
            let request = client
                .sign_and_build(http::Method::GET, url, Vec::new(), None)
                .await
                .expect("signed request");
            assert_eq!(request.headers()[http::header::HOST], host);
        }
    }

    #[tokio::test]
    async fn sends_signed_requests_to_the_configured_admin_prefix() {
        let server = TestServer::spawn("{}", 200).await;
        let client = AdminClient::new(&format!("http://{}", server.addr), "ak", "sk")
            .expect("valid management origin")
            .with_api_prefix("/proxy%20prefix/rustfs/admin/")
            .with_region("us-west-2")
            .with_session_token("test-token");

        let _: serde_json::Value = client
            .get_json("/v5/clusterSnapshot?limit=1")
            .await
            .expect("management response");
        let request = server.recorded();
        assert_eq!(request.path, "/proxy%20prefix/rustfs/admin/v5/clusterSnapshot");
        assert_eq!(request.query, "limit=1");
        assert_eq!(request.header("host"), Some(server.addr.to_string()));
        assert_eq!(request.header("x-amz-security-token").as_deref(), Some("test-token"));
        let authorization = request.header("authorization").expect("signed authorization");
        assert!(authorization.contains("/us-west-2/s3/aws4_request"));
        assert!(authorization.contains("x-amz-security-token"));
    }

    #[tokio::test]
    async fn does_not_follow_redirects_and_rejects_html_before_reset() {
        let target = TestServer::spawn("{}", 200).await;
        let redirect = TestServer::spawn_with_headers("", 307, &format!("location: http://{}/\r\n", target.addr)).await;
        let client = AdminClient::new(&format!("http://{}", redirect.addr), "ak", "sk").expect("valid management origin");
        assert!(matches!(
            client.get_json::<serde_json::Value>("/v5/clusterSnapshot").await,
            Err(AdminClientError::HttpStatus { status: 307, .. })
        ));
        assert_eq!(target.request_count(), 0);

        let static_site = TestServer::spawn("<html>Console</html>", 200).await;
        let client = AdminClient::new(&format!("http://{}", static_site.addr), "ak", "sk").expect("valid management origin");
        assert!(matches!(
            client.delete_on_demand_migration("bucket").await,
            Err(AdminClientError::Decode { .. })
        ));
    }

    #[tokio::test]
    async fn http_error_status_maps_to_a_typed_error_with_body() {
        let server = TestServer::spawn(r#"{"code":"AccessDenied","message":"denied"}"#, 403).await;
        let client = AdminClient::new(&format!("http://{}", server.addr), "ak", "sk").unwrap();
        let err = client.scanner_status().await.unwrap_err();
        match err {
            AdminClientError::HttpStatus { status, body } => {
                assert_eq!(status, 403);
                assert!(body.contains("AccessDenied"));
            }
            other => panic!("expected HttpStatus, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn malformed_success_body_maps_to_a_decode_error() {
        let server = TestServer::spawn("not json", 200).await;
        let client = AdminClient::new(&format!("http://{}", server.addr), "ak", "sk").unwrap();
        assert!(matches!(client.scanner_status().await.unwrap_err(), AdminClientError::Decode { .. }));
    }
}
