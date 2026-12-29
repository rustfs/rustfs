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

//! Explicit, signed v5 operations on the configured management endpoint.
//!
//! Select methods from the negotiated deployment intersection. Discovery is
//! separate from business requests. No operation retries a different API version,
//! and a legacy heal token is never interpreted as a v5 operation ID.
//! State and reason strings preserve future values. Unknown values must not
//! enable actions. A missing counter is distinct from an observed zero.

mod heal;
mod scanner_reset;

use super::{AdminClient, AdminClientError, DEFAULT_ADMIN_API_PREFIX};
pub use heal::{HealJob, Receipt};
pub use scanner_reset::{ScannerResetOperation, ScannerResetOutcome};
use serde::{Deserialize, Deserializer, de};
use std::collections::HashSet;
use time::OffsetDateTime;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiCapabilities {
    pub api_version: String,
    pub methods: Vec<String>,
    #[serde(default)]
    pub supported_views: Vec<SupportedViews>,
    #[serde(default)]
    pub features: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SupportedViews {
    pub method: String,
    pub views: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Scanner {
    pub state: String,
    pub etag: String,
    #[serde(default, deserialize_with = "optional_count")]
    pub cycle_id: Option<u64>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub sample_time: Option<OffsetDateTime>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExpiryStatus {
    #[serde(default, deserialize_with = "optional_count")]
    pub pending: Option<u64>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub sample_time: Option<OffsetDateTime>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecoveryIntent {
    pub state: String,
    pub reason: Option<String>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub update_time: Option<OffsetDateTime>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundHeal {
    pub state: String,
    pub partial: bool,
    pub coverage: BackgroundHealCoverage,
    #[serde(default, deserialize_with = "optional_count")]
    pub queue_length: Option<u64>,
    #[serde(default, deserialize_with = "optional_count")]
    pub active_tasks: Option<u64>,
    #[serde(default, deserialize_with = "optional_count")]
    pub retrying_tasks: Option<u64>,
    #[serde(default, deserialize_with = "optional_count")]
    pub read_repair_count: Option<u64>,
    #[serde(default, deserialize_with = "optional_count")]
    pub healed_items: Option<u64>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub bitrot_start_time: Option<OffsetDateTime>,
    #[serde(default, deserialize_with = "optional_count")]
    pub bitrot_start_cycle: Option<u64>,
    pub current_scan_mode: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BackgroundHealCoverage {
    #[serde(deserialize_with = "count")]
    pub expected: u64,
    #[serde(deserialize_with = "count")]
    pub responded: u64,
    #[serde(deserialize_with = "count")]
    pub unknown: u64,
    pub reasons: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HealSummary {
    #[serde(deserialize_with = "count")]
    pub pending: u64,
    #[serde(default)]
    pub unreachable: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ReplacementRecovery {
    pub progress: Progress,
    pub generation: Option<String>,
}

/// Counts are specific to the operation, such as replacement tasks or object scans.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Progress {
    pub state: String,
    #[serde(default, deserialize_with = "optional_count")]
    pub completed: Option<u64>,
    #[serde(default, deserialize_with = "optional_count")]
    pub total: Option<u64>,
    pub last_error: Option<Finding>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub update_time: Option<OffsetDateTime>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Finding {
    pub field: String,
    pub reason: String,
    pub message: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ObjectDataCache {
    pub node: String,
    #[serde(default, deserialize_with = "optional_count")]
    pub entries: Option<u64>,
    #[serde(default, deserialize_with = "optional_count")]
    pub bytes: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ProfilingStatus {
    pub state: String,
    pub profile: Option<ResourceRef>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ResourceRef {
    pub name: String,
    pub etag: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TlsDiagnostics {
    pub state: String,
    pub findings: Vec<Finding>,
}

fn stable_id(id: &str) -> bool {
    id.len() == 64 && id.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn valid_etag(value: &str) -> bool {
    let tag = value.strip_prefix('"').and_then(|tag| tag.strip_suffix('"'));
    tag.is_some_and(|tag| !tag.is_empty() && !tag.contains('"'))
}

pub(crate) fn valid_generation(id: &str) -> bool {
    id.len() == 36
        && id != "00000000-0000-0000-0000-000000000000"
        && id.bytes().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => matches!(byte, b'0'..=b'9' | b'a'..=b'f'),
        })
}

pub(crate) fn uuid_v4(value: &str) -> bool {
    valid_generation(value) && value.as_bytes()[14] == b'4' && matches!(value.as_bytes()[19], b'8' | b'9' | b'a' | b'b')
}

pub(crate) fn valid_digest_etag(value: &str) -> bool {
    value
        .strip_prefix('"')
        .and_then(|tag| tag.strip_suffix('"'))
        .is_some_and(|tag| tag.len() == 64 && tag.bytes().all(|b| b.is_ascii_hexdigit()))
}

pub(crate) fn count<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    let value = String::deserialize(deserializer)?;
    value
        .parse::<u64>()
        .ok()
        .filter(|number| number.to_string() == value)
        .ok_or_else(|| de::Error::custom("expected an unsigned decimal string"))
}

fn optional_count<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    count(deserializer).map(Some)
}

#[derive(Deserialize)]
struct Resource<T> {
    name: String,
    #[serde(flatten)]
    fields: T,
}

pub(crate) fn invalid_resource() -> AdminClientError {
    AdminClientError::Decode {
        message: "unexpected admin v5 resource".into(),
    }
}

impl AdminClient {
    async fn read_v5<T: de::DeserializeOwned>(&self, name: &str) -> Result<T, AdminClientError> {
        self.read_v5_query(name, &[]).await
    }

    pub(crate) fn v5_url(&self, name: &str, query: &[(&str, String)]) -> Result<reqwest::Url, AdminClientError> {
        if !self.api_prefix.trim_end_matches('/').ends_with(DEFAULT_ADMIN_API_PREFIX) {
            return Err(AdminClientError::InvalidEndpoint("v5 requires the RustFS admin API prefix".into()));
        }
        self.url_for(&format!("/v5/{name}"), query)
    }

    pub(crate) async fn post_v5<T: de::DeserializeOwned>(
        &self,
        name: &str,
        query: &[(&str, String)],
        input: &impl serde::Serialize,
    ) -> Result<T, AdminClientError> {
        self.write_v5(http::Method::POST, name, query, input).await
    }

    pub(crate) async fn write_v5<T: de::DeserializeOwned>(
        &self,
        method: http::Method,
        name: &str,
        query: &[(&str, String)],
        input: &impl serde::Serialize,
    ) -> Result<T, AdminClientError> {
        let url = self.v5_url(name, query)?;
        let body = serde_json::to_vec(input).map_err(|_| AdminClientError::InvalidEndpoint("invalid JSON input".into()))?;
        let hash = rustfs_signer::request_signature_v4::payload_sha256(&body);
        let request = self.signed_request(method, url, body, Some("application/json"), &hash)?;
        self.execute(request).await
    }

    async fn read_v5_query<T: de::DeserializeOwned>(&self, name: &str, query: &[(&str, String)]) -> Result<T, AdminClientError> {
        let url = self.v5_url(name, query)?;
        let request = self.sign_and_build(http::Method::GET, url, Vec::new(), None).await?;
        let resource: Resource<T> = self.execute(request).await?;
        if resource.name != name {
            return Err(invalid_resource());
        }
        Ok(resource.fields)
    }

    /// Discover the methods advertised by this management endpoint.
    pub async fn get_api_capabilities_v5(&self) -> Result<ApiCapabilities, AdminClientError> {
        let capabilities: ApiCapabilities = self.read_v5("apiCapabilities").await?;
        let mut methods = HashSet::new();
        if capabilities.api_version != "v5"
            || capabilities
                .methods
                .iter()
                .any(|method| method.is_empty() || !methods.insert(method))
        {
            return Err(invalid_resource());
        }
        Ok(capabilities)
    }

    /// Read the scanner observation without requesting a new cycle.
    pub async fn get_scanner_v5(&self) -> Result<Scanner, AdminClientError> {
        let scanner: Scanner = self.read_v5("scanner").await?;
        if !valid_etag(&scanner.etag) {
            return Err(invalid_resource());
        }
        Ok(scanner)
    }

    /// Read expiry work. An unknown queue has no pending count.
    pub async fn get_expiry_status_v5(&self) -> Result<ExpiryStatus, AdminClientError> {
        self.read_v5("expiryStatus").await
    }

    /// Look up an existing usage recovery intent, including one accepted by v3.
    pub async fn get_usage_recovery_intent_v5(&self, intent: &str) -> Result<RecoveryIntent, AdminClientError> {
        if !stable_id(intent) {
            return Err(AdminClientError::InvalidEndpoint(
                "expected a lowercase hexadecimal usage recovery intent ID".into(),
            ));
        }
        self.read_v5(&format!("usageRecoveryIntents/{intent}")).await
    }

    /// Inspect background healing without starting, resuming, or stopping a job.
    pub async fn get_background_heal_v5(&self) -> Result<BackgroundHeal, AdminClientError> {
        self.read_v5("backgroundHeal").await
    }

    /// Read the observed backlog and any opaque IDs missing from the report.
    pub async fn get_heal_summary_v5(&self) -> Result<HealSummary, AdminClientError> {
        let summary: HealSummary = self.read_v5("healSummary").await?;
        if summary.unreachable.iter().any(|id| !stable_id(id)) {
            return Err(invalid_resource());
        }
        Ok(summary)
    }

    /// Read replacement tasks for a stable `pools/{id}` name and/or a zero-based set.
    /// Without a pool, the set filter applies across all matching pools.
    pub async fn get_replacement_recovery_v5(
        &self,
        pool: Option<&str>,
        set: Option<usize>,
    ) -> Result<ReplacementRecovery, AdminClientError> {
        let mut query = Vec::new();
        if let Some(pool) = pool {
            if !pool.strip_prefix("pools/").is_some_and(stable_id) {
                return Err(AdminClientError::InvalidEndpoint("expected a stable pools/{id} resource name".into()));
            }
            query.push(("pool", pool.to_string()));
        }
        if let Some(set) = set {
            query.push(("set", set.to_string()));
        }
        let recovery: ReplacementRecovery = self.read_v5_query("replacementRecovery", &query).await?;
        if recovery.generation.as_deref().is_some_and(|id| !valid_generation(id)) {
            return Err(invalid_resource());
        }
        Ok(recovery)
    }

    /// Read the serving node's cache measurements, if available.
    pub async fn get_object_data_cache_v5(&self) -> Result<ObjectDataCache, AdminClientError> {
        let cache: ObjectDataCache = self.read_v5("objectDataCache").await?;
        if !cache.node.strip_prefix("nodes/").is_some_and(stable_id) {
            return Err(invalid_resource());
        }
        Ok(cache)
    }

    /// Inspect profiling support without starting or fetching a profile.
    pub async fn get_profiling_status_v5(&self) -> Result<ProfilingStatus, AdminClientError> {
        let status: ProfilingStatus = self.read_v5("profilingStatus").await?;
        if let Some(profile) = &status.profile
            && (profile.name.is_empty() || profile.etag.as_deref().is_some_and(|tag| !valid_etag(tag)))
        {
            return Err(invalid_resource());
        }
        Ok(status)
    }

    /// Read native listener state and outbound TLS findings.
    pub async fn get_tls_diagnostics_v5(&self) -> Result<TlsDiagnostics, AdminClientError> {
        self.read_v5("tlsDiagnostics").await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::TestServer;
    use proptest::prelude::*;
    use serde_json::json;

    fn client(server: &TestServer) -> AdminClient {
        AdminClient::new(&format!("http://{}", server.addr), "test-access", "test-secret")
            .expect("loopback management endpoint")
            .with_session_token("test-session")
            .with_api_prefix("/proxy/rustfs/admin/")
    }

    fn assert_signed_get(server: &TestServer, resource: &str) {
        assert_signed_query(server, resource, "");
    }

    fn assert_signed_query(server: &TestServer, resource: &str, query: &str) {
        assert_eq!(server.request_count(), 1);
        let request = server.recorded();
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, format!("/proxy/rustfs/admin/v5/{resource}"));
        assert_eq!(request.query, query);
        assert!(request.body.is_empty());
        assert!(
            request
                .header("authorization")
                .is_some_and(|value| value.starts_with("AWS4-HMAC-SHA256 "))
        );
        assert_eq!(request.header("x-amz-security-token").as_deref(), Some("test-session"));
    }

    #[tokio::test]
    async fn explicit_v5_reads_use_the_signed_management_route_and_server_goldens() {
        let server = TestServer::spawn(
            r#"{"name":"apiCapabilities","apiVersion":"v5","methods":["GetScanner"],"features":["FUTURE"]}"#,
            200,
        )
        .await;
        let info = client(&server).get_api_capabilities_v5().await.expect("method discovery");
        assert_eq!(info.methods, ["GetScanner"]);
        assert_eq!(info.features, ["FUTURE"]);
        assert_signed_get(&server, "apiCapabilities");

        let server = TestServer::spawn(include_str!("../../../../contracts/golden/v5/scanner_first_cycle.json"), 200).await;
        let scanner = client(&server).get_scanner_v5().await.expect("first cycle");
        assert_eq!((scanner.state.as_str(), scanner.cycle_id), ("RUNNING", Some(0)));
        assert!(scanner.sample_time.is_some());
        assert_signed_get(&server, "scanner");

        let server = TestServer::spawn(include_str!("../../../../contracts/golden/v5/expiry_empty_queue.json"), 200).await;
        assert_eq!(client(&server).get_expiry_status_v5().await.expect("idle queue").pending, Some(0));
        assert_signed_get(&server, "expiryStatus");

        let server = TestServer::spawn(include_str!("../../../../contracts/golden/v5/usage_recovery_failed.json"), 200).await;
        let id = "a".repeat(64);
        let intent = client(&server)
            .get_usage_recovery_intent_v5(&id)
            .await
            .expect("recovery status");
        assert_eq!(intent.state, "FAILED");
        assert_signed_get(&server, &format!("usageRecoveryIntents/{id}"));

        let server = TestServer::spawn(include_str!("../../../../contracts/golden/v5/background_heal_status.json"), 200).await;
        let heal = client(&server).get_background_heal_v5().await.expect("background heal");
        assert_eq!(heal.coverage.responded, 4);
        assert_eq!(heal.healed_items, Some(42));
        assert!(!heal.partial);
        assert_signed_get(&server, "backgroundHeal");
    }

    #[tokio::test]
    async fn diagnostic_reads_use_the_signed_management_route_and_server_goldens() {
        let server = TestServer::spawn(include_str!("../../../../contracts/golden/v5/heal_summary_empty.json"), 200).await;
        let heal = client(&server).get_heal_summary_v5().await.expect("empty heal backlog");
        assert_eq!(heal.pending, 0);
        assert!(heal.unreachable.is_empty());
        assert_signed_get(&server, "healSummary");

        let server = TestServer::spawn(include_str!("../../../../contracts/golden/v5/object_cache_empty.json"), 200).await;
        let cache = client(&server).get_object_data_cache_v5().await.expect("empty cache");
        assert_eq!(cache.node, format!("nodes/{:064x}", 1));
        assert_eq!((cache.entries, cache.bytes), (Some(0), None));
        assert_signed_get(&server, "objectDataCache");

        let server = TestServer::spawn(include_str!("../../../../contracts/golden/v5/profiling_unsupported.json"), 200).await;
        let profiling = client(&server).get_profiling_status_v5().await.expect("profiling status");
        assert_eq!(profiling.state, "NOT_SUPPORTED");
        assert!(profiling.profile.is_none());
        assert_signed_get(&server, "profilingStatus");

        let server = TestServer::spawn(include_str!("../../../../contracts/golden/v5/tls_diagnostics.json"), 200).await;
        let tls = client(&server).get_tls_diagnostics_v5().await.expect("TLS diagnostics");
        assert_eq!(tls.state, "TLS");
        assert_eq!(tls.findings.len(), 2);
        assert_eq!(tls.findings[0].field, "outbound");
        assert_eq!(tls.findings[1].reason, "MTLS_IDENTITY_CONFIGURED");
        assert_signed_get(&server, "tlsDiagnostics");
    }

    #[tokio::test]
    async fn replacement_recovery_signs_only_the_selected_pool_and_set() {
        let id = "af".repeat(32);
        let pool = format!("pools/{id}");
        for (name, set, query) in [
            (None, None, String::new()),
            (Some(pool.as_str()), None, format!("pool=pools%2F{id}")),
            (None, Some(0), "set=0".to_string()),
            (Some(pool.as_str()), Some(12), format!("pool=pools%2F{id}&set=12")),
        ] {
            let server =
                TestServer::spawn(include_str!("../../../../contracts/golden/v5/replacement_recovery_completed.json"), 200).await;
            let recovery = client(&server)
                .get_replacement_recovery_v5(name, set)
                .await
                .expect("completed replacement");
            assert_eq!(recovery.generation.as_deref(), Some("00000000-0000-0000-0000-000000000001"));
            assert_eq!(recovery.progress.state, "COMPLETED");
            assert_eq!((recovery.progress.completed, recovery.progress.total), (Some(1), Some(1)));
            assert!(recovery.progress.update_time.is_some());
            assert_signed_query(&server, "replacementRecovery", &query);
        }
    }

    #[tokio::test]
    async fn replacement_recovery_rejects_unstable_or_ambiguous_pool_names_before_sending() {
        let server = TestServer::spawn("{}", 200).await;
        let sdk = client(&server);
        let id = "a".repeat(64);
        for pool in [
            String::new(),
            "0".to_string(),
            id.clone(),
            format!("nodes/{id}"),
            format!("pools%2F{id}"),
            format!("pools/{}", "a".repeat(63)),
            format!("pools/{}", "A".repeat(64)),
            format!("pools/{id}a"),
            format!("pools/{id}/../other"),
            format!("pools/{id}&set=4"),
        ] {
            assert!(matches!(
                sdk.get_replacement_recovery_v5(Some(&pool), Some(0)).await,
                Err(AdminClientError::InvalidEndpoint(_))
            ));
        }
        assert!(matches!(
            sdk.with_api_prefix("/minio/admin")
                .get_replacement_recovery_v5(None, Some(0))
                .await,
            Err(AdminClientError::InvalidEndpoint(_))
        ));
        assert_eq!(server.request_count(), 0);
    }

    #[tokio::test]
    async fn diagnostic_reads_preserve_unknown_states_reasons_and_omitted_measurements() {
        let server = TestServer::spawn(
            r#"{"name":"replacementRecovery","progress":{"state":"FUTURE","lastError":{"field":"progress","reason":"NEW_REASON"}}}"#,
            200,
        ).await;
        let recovery = client(&server)
            .get_replacement_recovery_v5(None, None)
            .await
            .expect("future recovery");
        assert_eq!(recovery.progress.state, "FUTURE");
        assert_eq!((recovery.progress.completed, recovery.progress.total), (None, None));
        assert_eq!(recovery.progress.last_error.expect("finding").reason, "NEW_REASON");
        assert!(recovery.generation.is_none());

        let server = TestServer::spawn(
            r#"{"name":"objectDataCache","node":"nodes/0000000000000000000000000000000000000000000000000000000000000001"}"#,
            200,
        )
        .await;
        let cache = client(&server).get_object_data_cache_v5().await.expect("inactive cache");
        assert_eq!((cache.entries, cache.bytes), (None, None));

        let server = TestServer::spawn(
            r#"{"name":"profilingStatus","state":"FUTURE","profile":{"name":"profiles/current","etag":"\"opaque\""},"extra":true}"#,
            200,
        ).await;
        let status = client(&server)
            .get_profiling_status_v5()
            .await
            .expect("future profiling state");
        assert_eq!(status.state, "FUTURE");
        assert_eq!(status.profile.expect("profile reference").name, "profiles/current");

        let server = TestServer::spawn(
            r#"{"name":"tlsDiagnostics","state":"FUTURE","findings":[{"field":"outbound","reason":"NEW_REASON","message":"detail"}]}"#,
            200,
        ).await;
        let tls = client(&server).get_tls_diagnostics_v5().await.expect("future TLS state");
        assert_eq!(tls.state, "FUTURE");
        assert_eq!(tls.findings[0].reason, "NEW_REASON");
        assert_eq!(tls.findings[0].message.as_deref(), Some("detail"));
    }

    async fn read_diagnostic(sdk: &AdminClient, name: &str) -> Result<(), AdminClientError> {
        match name {
            "replacementRecovery" => sdk.get_replacement_recovery_v5(None, Some(0)).await.map(drop),
            "healSummary" => sdk.get_heal_summary_v5().await.map(drop),
            "objectDataCache" => sdk.get_object_data_cache_v5().await.map(drop),
            "profilingStatus" => sdk.get_profiling_status_v5().await.map(drop),
            "tlsDiagnostics" => sdk.get_tls_diagnostics_v5().await.map(drop),
            _ => panic!("unexpected diagnostic route {name}"),
        }
    }

    fn assert_diagnostic_request(server: &TestServer, name: &str) {
        assert_signed_query(server, name, if name == "replacementRecovery" { "set=0" } else { "" });
    }

    #[tokio::test]
    async fn diagnostic_reads_reject_wrong_resources_and_malformed_observations() {
        for (name, response) in [
            (
                "replacementRecovery",
                r#"{"name":"replacementRecovery?set=0","progress":{"state":"IDLE"}}"#,
            ),
            (
                "replacementRecovery",
                r#"{"name":"replacementRecovery","progress":{"state":"RUNNING","total":1}}"#,
            ),
            (
                "replacementRecovery",
                r#"{"name":"replacementRecovery","progress":{"state":"RUNNING"},"generation":"invalid"}"#,
            ),
            ("healSummary", r#"{"name":"healSummary","pending":"0","unreachable":["private.example"]}"#),
            ("healSummary", r#"{"name":"healSummary","pending":"01"}"#),
            ("objectDataCache", r#"{"name":"objectDataCache","node":"nodes/invalid","entries":"1"}"#),
            ("profilingStatus", r#"{"name":"profilingStatus","state":"FUTURE","profile":{"name":""}}"#),
            (
                "profilingStatus",
                r#"{"name":"profilingStatus","state":"FUTURE","profile":{"name":"profiles/current","etag":"weak"}}"#,
            ),
            ("tlsDiagnostics", r#"{"name":"tlsDiagnostics","state":"UNKNOWN"}"#),
        ] {
            let server = TestServer::spawn(response, 200).await;
            assert!(
                matches!(read_diagnostic(&client(&server), name).await, Err(AdminClientError::Decode { .. })),
                "{name}"
            );
            assert_diagnostic_request(&server, name);
        }
    }

    #[tokio::test]
    async fn failed_diagnostic_reads_never_follow_redirects_probe_or_fall_back() {
        for name in [
            "replacementRecovery",
            "healSummary",
            "objectDataCache",
            "profilingStatus",
            "tlsDiagnostics",
        ] {
            for status in [307, 401, 403, 404, 501, 503] {
                let server =
                    TestServer::spawn_with_headers("{}", status, "Location: /rustfs/admin/v4/heal/replacement-recovery\r\n")
                        .await;
                assert!(matches!(
                    read_diagnostic(&client(&server), name).await,
                    Err(AdminClientError::HttpStatus { status: actual, .. }) if actual == status
                ));
                assert_diagnostic_request(&server, name);
            }
        }
    }

    #[tokio::test]
    async fn rejects_a_different_intent_and_never_sends_unchecked_paths_or_legacy_aliases() {
        let server = TestServer::spawn(include_str!("../../../../contracts/golden/v5/usage_recovery_failed.json"), 200).await;
        let sdk = client(&server);
        for id in [
            "".into(),
            "abc/../def".into(),
            "a".repeat(63),
            "A".repeat(64),
            "0".repeat(65),
            format!("{}?", "f".repeat(63)),
        ] {
            assert!(matches!(
                sdk.get_usage_recovery_intent_v5(&id).await,
                Err(AdminClientError::InvalidEndpoint(_))
            ));
        }
        for prefix in ["/minio/admin", "/proxy/minio/admin", "/custom"] {
            assert!(matches!(
                client(&server).with_api_prefix(prefix).get_scanner_v5().await,
                Err(AdminClientError::InvalidEndpoint(_))
            ));
        }
        assert_eq!(server.request_count(), 0);
        let other = "b".repeat(64);
        assert!(matches!(
            sdk.get_usage_recovery_intent_v5(&other).await,
            Err(AdminClientError::Decode { .. })
        ));
        assert_signed_get(&server, &format!("usageRecoveryIntents/{other}"));
    }

    #[tokio::test]
    async fn failed_reads_do_not_probe_or_fall_back_to_a_legacy_route() {
        for status in [307, 401, 403, 404, 501, 503] {
            let server = TestServer::spawn_with_headers("{}", status, "Location: /rustfs/admin/v3/scanner/status\r\n").await;
            assert!(matches!(
                client(&server).get_scanner_v5().await,
                Err(AdminClientError::HttpStatus { status: actual, .. }) if actual == status
            ));
            assert_signed_get(&server, "scanner");
        }
    }

    #[tokio::test]
    async fn missing_values_and_future_states_are_not_idle_or_zero() {
        let server = TestServer::spawn(r#"{"name":"expiryStatus","newField":1}"#, 200).await;
        assert_eq!(client(&server).get_expiry_status_v5().await.expect("unknown queue").pending, None);
        let server = TestServer::spawn(r#"{"name":"scanner","state":"FUTURE","etag":"\"opaque\"","added":true}"#, 200).await;
        let status = client(&server).get_scanner_v5().await.expect("forward-compatible response");
        assert_eq!(status.state, "FUTURE");
        assert_eq!(status.cycle_id, None);
        let server = TestServer::spawn(r#"{"name":"scanner","state":"IDLE","etag":"unquoted"}"#, 200).await;
        assert!(matches!(client(&server).get_scanner_v5().await, Err(AdminClientError::Decode { .. })));
    }

    #[tokio::test]
    async fn malformed_discovery_cannot_select_a_method() {
        for body in [
            r#"{"name":"apiCapabilities","apiVersion":"v6","methods":[]}"#,
            r#"{"name":"apiCapabilities","apiVersion":"v5","methods":[""]}"#,
            r#"{"name":"apiCapabilities","apiVersion":"v5","methods":["GetScanner","GetScanner"]}"#,
        ] {
            let server = TestServer::spawn(body, 200).await;
            assert!(matches!(
                client(&server).get_api_capabilities_v5().await,
                Err(AdminClientError::Decode { .. })
            ));
            assert_signed_get(&server, "apiCapabilities");
        }
    }

    #[test]
    fn counters_reject_null_numbers_and_noncanonical_or_overflowing_strings() {
        for value in [
            json!(null),
            json!(0),
            json!("01"),
            json!("+1"),
            json!("-1"),
            json!("18446744073709551616"),
        ] {
            assert!(serde_json::from_value::<ExpiryStatus>(json!({"pending":value})).is_err());
        }
        let status: ExpiryStatus = serde_json::from_value(json!({"pending":u64::MAX.to_string()})).expect("maximum counter");
        assert_eq!(status.pending, Some(u64::MAX));
    }

    proptest! {
        #[test]
        fn diagnostic_ids_reject_noncanonical_bytes(id in "[0-9a-f]{64}", offset in 0usize..64, index in 0usize..36) {
            prop_assert!(stable_id(&id));
            let mut generation = format!("{}-{}-{}-{}-{}", &id[..8], &id[8..12], &id[12..16], &id[16..20], &id[20..32]);
            prop_assert_eq!(valid_generation(&generation), !id[..32].bytes().all(|b| b == b'0'));
            generation.replace_range(index..=index, "g");
            prop_assert!(!valid_generation(&generation));
            let mut malformed = id;
            malformed.replace_range(offset..=offset, "/");
            prop_assert!(!stable_id(&malformed));
        }

        #[test]
        fn decimal_counters_only_accept_exact_u64_strings(value in prop_oneof![any::<u64>().prop_map(|v| v.to_string()), ".{0,32}"]) {
            let decoded = serde_json::from_value::<ExpiryStatus>(json!({"pending":value}));
            match decoded {
                Ok(status) => prop_assert_eq!(status.pending.map(|v| v.to_string()), Some(value)),
                Err(_) => prop_assert!(!value.parse::<u64>().is_ok_and(|n| n.to_string() == value)),
            }
        }
    }
}
