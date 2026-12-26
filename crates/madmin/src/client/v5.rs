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

//! Explicit, signed v5 reads on the configured management endpoint.
//!
//! Select methods from the negotiated deployment intersection. Discovery is
//! separate from business requests. No read retries a different API version,
//! and a legacy heal token is never interpreted as a v5 operation ID.
//! State and reason strings preserve future values. Unknown values must not
//! enable actions. A missing counter is distinct from an observed zero.

use super::{AdminClient, AdminClientError, DEFAULT_ADMIN_API_PREFIX};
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

fn count<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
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

fn invalid_resource() -> AdminClientError {
    AdminClientError::Decode {
        message: "unexpected admin v5 resource".into(),
    }
}

impl AdminClient {
    async fn read_v5<T: de::DeserializeOwned>(&self, name: &str) -> Result<T, AdminClientError> {
        if !self.api_prefix.trim_end_matches('/').ends_with(DEFAULT_ADMIN_API_PREFIX) {
            return Err(AdminClientError::InvalidEndpoint("v5 requires the RustFS admin API prefix".into()));
        }
        let resource: Resource<T> = self.get_json(&format!("/v5/{name}")).await?;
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
        let tag = scanner.etag.strip_prefix('"').and_then(|tag| tag.strip_suffix('"'));
        if !tag.is_some_and(|tag| !tag.is_empty() && !tag.contains('"')) {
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
        if intent.len() != 64 || !intent.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')) {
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
        assert_eq!(server.request_count(), 1);
        let request = server.recorded();
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, format!("/proxy/rustfs/admin/v5/{resource}"));
        assert!(request.query.is_empty() && request.body.is_empty());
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
        fn decimal_counters_only_accept_exact_u64_strings(value in prop_oneof![any::<u64>().prop_map(|v| v.to_string()), ".{0,32}"]) {
            let decoded = serde_json::from_value::<ExpiryStatus>(json!({"pending":value}));
            match decoded {
                Ok(status) => prop_assert_eq!(status.pending.map(|v| v.to_string()), Some(value)),
                Err(_) => prop_assert!(!value.parse::<u64>().is_ok_and(|n| n.to_string() == value)),
            }
        }
    }
}
