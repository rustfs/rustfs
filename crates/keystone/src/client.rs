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

use crate::{EC2Credential, KeystoneError, KeystoneToken, KeystoneTokenScope, KeystoneVersion, Result};
use reqwest::{Client, StatusCode};
use rustfs_utils::egress::{OutboundDnsResolver, OutboundPolicy};
use serde_json::{Value, json};
use std::sync::Arc;
use time::OffsetDateTime;
use tokio::sync::RwLock;
use tracing::{debug, error, info, warn};
use url::Url;

/// Keystone client for API interactions
#[derive(Clone)]
pub struct KeystoneClient {
    client: Client,
    auth_url: String,
    version: KeystoneVersion,
    admin_token: Arc<RwLock<Option<AdminToken>>>,
    admin_user: Option<String>,
    admin_password: Option<String>,
    admin_project: Option<String>,
    admin_domain: String,
    #[allow(
        dead_code,
        reason = "TLS verification flag parsed from config; the reqwest client is built before it is consulted, so nothing reads it back (backlog#1823)"
    )]
    verify_ssl: bool,
    /// Request timeout applied to the underlying HTTP client.
    timeout: std::time::Duration,
}

#[derive(Clone)]
struct AdminToken {
    token: String,
    expires_at: OffsetDateTime,
}

impl AdminToken {
    fn is_expired(&self) -> bool {
        OffsetDateTime::now_utc() >= self.expires_at
    }
}

impl KeystoneClient {
    /// Create new Keystone client
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        auth_url: String,
        version: KeystoneVersion,
        admin_user: Option<String>,
        admin_password: Option<String>,
        admin_project: Option<String>,
        admin_domain: String,
        verify_ssl: bool,
        timeout: std::time::Duration,
    ) -> Self {
        if !verify_ssl {
            warn!(
                "Keystone client for '{}' is configured to skip TLS certificate verification. This permits MITM attacks and should not be used in production.",
                auth_url
            );
        }

        let client = Client::builder()
            .danger_accept_invalid_certs(!verify_ssl)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(timeout)
            .build()
            .expect("Keystone reqwest client builder should succeed");

        Self {
            client,
            auth_url,
            version,
            admin_token: Arc::new(RwLock::new(None)),
            admin_user,
            admin_password,
            admin_project,
            admin_domain,
            verify_ssl,
            timeout,
        }
    }

    /// Create a Keystone client bound to the process outbound DNS egress policy and
    /// disabling automatic HTTP redirects.
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        auth_url: String,
        version: KeystoneVersion,
        admin_user: Option<String>,
        admin_password: Option<String>,
        admin_project: Option<String>,
        admin_domain: String,
        verify_ssl: bool,
        timeout: std::time::Duration,
    ) -> Result<Self> {
        let outbound_policy = OutboundPolicy::from_env_cached()
            .map_err(|err| KeystoneError::ConfigError(format!("invalid outbound policy: {err}")))?;
        Self::try_new_with_policy(
            auth_url,
            version,
            admin_user,
            admin_password,
            admin_project,
            admin_domain,
            verify_ssl,
            timeout,
            outbound_policy,
        )
    }

    /// Create a Keystone client bound to an explicit [`OutboundPolicy`].
    #[allow(clippy::too_many_arguments)]
    pub fn try_new_with_policy(
        auth_url: String,
        version: KeystoneVersion,
        admin_user: Option<String>,
        admin_password: Option<String>,
        admin_project: Option<String>,
        admin_domain: String,
        verify_ssl: bool,
        timeout: std::time::Duration,
        outbound_policy: &OutboundPolicy,
    ) -> Result<Self> {
        let parsed = Url::parse(&auth_url).map_err(|err| KeystoneError::ConfigError(format!("invalid auth_url: {err}")))?;
        let dns_resolver = outbound_policy
            .resolver_for(&parsed)
            .map_err(|err| KeystoneError::ConfigError(format!("auth_url is not allowed: {err}")))?;
        Self::try_new_with_resolver(
            auth_url,
            version,
            admin_user,
            admin_password,
            admin_project,
            admin_domain,
            verify_ssl,
            timeout,
            dns_resolver,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn try_new_with_resolver(
        auth_url: String,
        version: KeystoneVersion,
        admin_user: Option<String>,
        admin_password: Option<String>,
        admin_project: Option<String>,
        admin_domain: String,
        verify_ssl: bool,
        timeout: std::time::Duration,
        dns_resolver: OutboundDnsResolver,
    ) -> Result<Self> {
        if !verify_ssl {
            warn!(
                "Keystone client for '{}' is configured to skip TLS certificate verification. This permits MITM attacks and should not be used in production.",
                auth_url
            );
        }

        let client = Client::builder()
            .danger_accept_invalid_certs(!verify_ssl)
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .dns_resolver(dns_resolver)
            .timeout(timeout)
            .build()
            .map_err(|err| KeystoneError::HttpError(format!("failed to build Keystone HTTP client: {err}")))?;

        Ok(Self {
            client,
            auth_url,
            version,
            admin_token: Arc::new(RwLock::new(None)),
            admin_user,
            admin_password,
            admin_project,
            admin_domain,
            verify_ssl,
            timeout,
        })
    }

    /// Request timeout applied to the underlying HTTP client.
    pub fn timeout(&self) -> std::time::Duration {
        self.timeout
    }

    /// Validate a Keystone token
    #[hotpath::measure]
    pub async fn validate_token(&self, token: &str) -> Result<KeystoneToken> {
        match self.version {
            KeystoneVersion::V3 => self.validate_token_v3(token).await,
            KeystoneVersion::V2_0 => self.validate_token_v2(token).await,
        }
    }

    /// Validate token using Keystone v3 API
    async fn validate_token_v3(&self, token: &str) -> Result<KeystoneToken> {
        let url = format!("{}/v3/auth/tokens", self.auth_url);

        debug!("Validating token with Keystone v3: {}", url);

        let response = self
            .client
            .get(&url)
            .header("X-Auth-Token", token)
            .header("X-Subject-Token", token)
            .send()
            .await
            .map_err(|e| {
                error!("Failed to send token validation request: {}", e);
                KeystoneError::HttpError(e.without_url().to_string())
            })?;

        let status = response.status();
        debug!("Token validation response status: {}", status);

        if status == StatusCode::NOT_FOUND || status == StatusCode::UNAUTHORIZED {
            return Err(KeystoneError::InvalidToken);
        }

        if !status.is_success() {
            return Err(KeystoneError::AuthenticationFailed(format!(
                "Token validation failed with status: {}",
                status
            )));
        }

        let body: serde_json::Value = response
            .json()
            .await
            .map_err(|e| KeystoneError::ParseError(e.without_url().to_string()))?;

        self.parse_token_v3(&body)
    }

    fn parse_token_v3(&self, body: &serde_json::Value) -> Result<KeystoneToken> {
        let token_data = body
            .get("token")
            .ok_or_else(|| KeystoneError::ParseError("Missing token field".to_string()))?;

        let user = token_data
            .get("user")
            .ok_or_else(|| KeystoneError::ParseError("Missing user field".to_string()))?;

        let user_id = user
            .get("id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| KeystoneError::ParseError("Missing user id".to_string()))?
            .to_string();

        let username = user.get("name").and_then(|v| v.as_str()).unwrap_or("unknown").to_string();

        let project = token_data.get("project");
        let (project_id, project_name) = if let Some(proj) = project {
            (
                proj.get("id").and_then(|v| v.as_str()).map(String::from),
                proj.get("name").and_then(|v| v.as_str()).map(String::from),
            )
        } else {
            (None, None)
        };

        let domain = user.get("domain");
        let (domain_id, domain_name) = if let Some(dom) = domain {
            (
                dom.get("id").and_then(|v| v.as_str()).map(String::from),
                dom.get("name").and_then(|v| v.as_str()).map(String::from),
            )
        } else {
            (None, None)
        };

        let roles = token_data
            .get("roles")
            .and_then(|v| v.as_array())
            .map(|roles| {
                roles
                    .iter()
                    .filter_map(|r| r.get("name").and_then(|n| n.as_str()).map(String::from))
                    .collect()
            })
            .unwrap_or_default();

        let scope = if token_data.get("project").is_some_and(scope_object_has_identity) {
            KeystoneTokenScope::Project
        } else if token_data.get("domain").is_some_and(scope_object_has_identity) {
            KeystoneTokenScope::Domain
        } else if token_data.get("system").is_some_and(scope_system_all) {
            KeystoneTokenScope::System
        } else {
            KeystoneTokenScope::Unscoped
        };

        let expires_at = token_data
            .get("expires_at")
            .and_then(|v| v.as_str())
            .and_then(|s| OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339).ok())
            .ok_or_else(|| KeystoneError::ParseError("Invalid expires_at".to_string()))?;

        let issued_at = token_data
            .get("issued_at")
            .and_then(|v| v.as_str())
            .and_then(|s| OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339).ok())
            .unwrap_or_else(OffsetDateTime::now_utc);

        Ok(KeystoneToken {
            token: String::new(),
            user_id,
            username,
            project_id,
            project_name,
            domain_id,
            domain_name,
            roles,
            scope,
            expires_at,
            issued_at,
        })
    }

    async fn validate_token_v2(&self, _token: &str) -> Result<KeystoneToken> {
        warn!("Keystone v2.0 support is deprecated");
        Err(KeystoneError::UnsupportedVersion)
    }

    /// Validate EC2 credentials
    ///
    /// This path is intentionally not implemented and fails closed. A correct
    /// implementation must derive the identity (user, project, roles, expiry)
    /// from the Keystone `/v3/ec2tokens` response, not from client-supplied
    /// input. The previous implementation discarded the response body and
    /// fabricated an identity by splitting the client access key on `:`, which
    /// let a caller shape their own user_id/project_id. Until the response
    /// schema is modeled against a live server, refuse to produce credentials.
    pub async fn validate_ec2_credentials(
        &self,
        _access_key: &str,
        _signature: &str,
        _string_to_sign: &str,
    ) -> Result<EC2Credential> {
        warn!("EC2/SigV4 credential authentication is not supported; refusing to fabricate identity from client input");
        Err(KeystoneError::Ec2AuthUnsupported)
    }

    /// Get EC2 credentials for a user
    #[hotpath::measure]
    pub async fn get_ec2_credentials(&self, user_id: &str, project_id: Option<&str>) -> Result<Vec<EC2Credential>> {
        let admin_token = self.get_admin_token().await?;

        let url = if let Some(proj_id) = project_id {
            format!("{}/v3/users/{}/credentials/OS-EC2?project_id={}", self.auth_url, user_id, proj_id)
        } else {
            format!("{}/v3/users/{}/credentials/OS-EC2", self.auth_url, user_id)
        };

        debug!("Fetching EC2 credentials for user: {}", user_id);

        let response = self
            .client
            .get(&url)
            .header("X-Auth-Token", admin_token)
            .send()
            .await
            .map_err(|e| KeystoneError::HttpError(e.without_url().to_string()))?;

        if !response.status().is_success() {
            return Ok(vec![]);
        }

        let body: serde_json::Value = response
            .json()
            .await
            .map_err(|e| KeystoneError::ParseError(e.without_url().to_string()))?;

        let credentials = body
            .get("credentials")
            .and_then(|v| v.as_array())
            .map(|arr| arr.iter().filter_map(|cred| self.parse_ec2_credential(cred).ok()).collect())
            .unwrap_or_default();

        Ok(credentials)
    }

    fn parse_ec2_credential(&self, cred: &serde_json::Value) -> Result<EC2Credential> {
        let access = cred
            .get("access")
            .and_then(|v| v.as_str())
            .ok_or_else(|| KeystoneError::ParseError("Missing access key".to_string()))?
            .to_string();

        let secret = cred
            .get("secret")
            .and_then(|v| v.as_str())
            .ok_or_else(|| KeystoneError::ParseError("Missing secret key".to_string()))?
            .to_string();

        let user_id = cred
            .get("user_id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| KeystoneError::ParseError("Missing user_id".to_string()))?
            .to_string();

        let project_id = cred.get("project_id").and_then(|v| v.as_str()).map(String::from);

        let trust_id = cred.get("trust_id").and_then(|v| v.as_str()).map(String::from);

        Ok(EC2Credential {
            access,
            secret,
            user_id,
            project_id,
            trust_id,
        })
    }

    /// Get admin token for privileged operations
    async fn get_admin_token(&self) -> Result<String> {
        // Check if we have a valid cached token
        {
            let guard = self.admin_token.read().await;
            if let Some(token) = guard.as_ref()
                && !token.is_expired()
            {
                return Ok(token.token.clone());
            }
        }

        // Need to authenticate as admin
        let admin_user = self
            .admin_user
            .as_ref()
            .ok_or_else(|| KeystoneError::ConfigError("Missing admin user".to_string()))?;
        let admin_password = self
            .admin_password
            .as_ref()
            .ok_or_else(|| KeystoneError::ConfigError("Missing admin password".to_string()))?;

        let url = format!("{}/v3/auth/tokens", self.auth_url);

        debug!("Authenticating as admin user: {}", admin_user);

        let mut auth_payload = json!({
            "auth": {
                "identity": {
                    "methods": ["password"],
                    "password": {
                        "user": {
                            "name": admin_user,
                            "password": admin_password,
                            "domain": {"name": self.admin_domain}
                        }
                    }
                }
            }
        });

        if let Some(proj) = &self.admin_project {
            auth_payload["auth"]["scope"] = json!({
                "project": {
                    "name": proj,
                    "domain": {"name": self.admin_domain}
                }
            });
        }

        let response = self
            .client
            .post(&url)
            .json(&auth_payload)
            .send()
            .await
            .map_err(|e| KeystoneError::HttpError(e.without_url().to_string()))?;

        if !response.status().is_success() {
            return Err(KeystoneError::AuthenticationFailed("Admin authentication failed".to_string()));
        }

        let token = response
            .headers()
            .get("X-Subject-Token")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| KeystoneError::ParseError("Missing X-Subject-Token header".to_string()))?
            .to_string();

        // Parse expiration from response body
        let body: serde_json::Value = response
            .json()
            .await
            .map_err(|e| KeystoneError::ParseError(e.without_url().to_string()))?;

        let expires_at = body
            .get("token")
            .and_then(|t| t.get("expires_at"))
            .and_then(|v| v.as_str())
            .and_then(|s| OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339).ok())
            .unwrap_or_else(|| OffsetDateTime::now_utc() + time::Duration::hours(1));

        // Cache the token
        let mut guard = self.admin_token.write().await;
        *guard = Some(AdminToken {
            token: token.clone(),
            expires_at,
        });

        info!("Admin token obtained successfully");
        Ok(token)
    }

    /// Clear cached admin token
    pub async fn clear_admin_token(&self) {
        let mut guard = self.admin_token.write().await;
        *guard = None;
    }
}

fn scope_object_has_identity(value: &Value) -> bool {
    value.as_object().is_some_and(|object| {
        ["id", "name"].iter().any(|field| {
            object
                .get(*field)
                .and_then(Value::as_str)
                .is_some_and(|text| !text.trim().is_empty())
        })
    })
}

fn scope_system_all(value: &Value) -> bool {
    value.get("all").and_then(Value::as_bool) == Some(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_token_v3_records_authorization_scope() {
        use time::format_description::well_known::Rfc3339;

        let client = KeystoneClient::new(
            "http://localhost:5000".to_string(),
            KeystoneVersion::V3,
            None,
            None,
            None,
            "Default".to_string(),
            true,
            std::time::Duration::from_secs(30),
        );
        let expires_at = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&Rfc3339)
            .expect("expiry should format");

        for (name, project, domain, system, expected) in [
            (
                "project",
                Some(json!({"id": "project-id", "name": "project-name"})),
                None,
                None,
                KeystoneTokenScope::Project,
            ),
            (
                "domain",
                None,
                Some(json!({"id": "scope-domain", "name": "ScopeDomain"})),
                None,
                KeystoneTokenScope::Domain,
            ),
            ("system", None, None, Some(json!({"all": true})), KeystoneTokenScope::System),
            ("unscoped", None, None, None, KeystoneTokenScope::Unscoped),
            ("malformed project false", Some(json!(false)), None, None, KeystoneTokenScope::Unscoped),
            ("malformed project empty", Some(json!({})), None, None, KeystoneTokenScope::Unscoped),
            (
                "malformed project blank id",
                Some(json!({"id": "  "})),
                None,
                None,
                KeystoneTokenScope::Unscoped,
            ),
            ("malformed domain empty", None, Some(json!({})), None, KeystoneTokenScope::Unscoped),
            ("malformed domain false", None, Some(json!(false)), None, KeystoneTokenScope::Unscoped),
            (
                "malformed system all false",
                None,
                None,
                Some(json!({"all": false})),
                KeystoneTokenScope::Unscoped,
            ),
            ("malformed system empty", None, None, Some(json!({})), KeystoneTokenScope::Unscoped),
            ("malformed system string", None, None, Some(json!("all")), KeystoneTokenScope::Unscoped),
        ] {
            let mut token = json!({
                "user": {
                    "id": "user-id",
                    "name": "alice",
                    "domain": {"id": "user-domain", "name": "UserDomain"}
                },
                "roles": [{"name": "admin"}],
                "expires_at": expires_at,
            });
            if let Some(project) = project {
                token["project"] = project;
            }
            if let Some(domain) = domain {
                token["domain"] = domain;
            }
            if let Some(system) = system {
                token["system"] = system;
            }
            let parsed = client.parse_token_v3(&json!({"token": token})).expect("token should parse");
            assert_eq!(parsed.scope, expected, "case {name}");
            assert_eq!(parsed.roles, vec!["admin".to_string()], "case {name}");
        }

        let null_scopes = json!({"token": {
            "user": {"id": "user-id", "name": "alice"},
            "roles": [{"name": "admin"}],
            "project": null,
            "domain": null,
            "system": null,
            "expires_at": expires_at,
        }});
        let parsed = client
            .parse_token_v3(&null_scopes)
            .expect("token with null scopes should parse");
        assert_eq!(parsed.scope, KeystoneTokenScope::Unscoped);
    }

    #[tokio::test]
    async fn subscription_token_refresh_bypasses_a_still_valid_login_cache() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("fake Keystone");
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let expires = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        let body = json!({"token":{"user":{"id":"listener","name":"listener"},
            "roles":[{"name":"Member"}],"expires_at":expires}})
        .to_string();
        let server = std::thread::spawn(move || {
            for response in [
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                ),
                "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string(),
            ] {
                let (mut socket, _) = listener.accept().expect("token validation request");
                socket.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
                let mut request = [0; 4096];
                let length = socket.read(&mut request).expect("request headers");
                assert!(String::from_utf8_lossy(&request[..length]).contains("subscription-token"));
                socket.write_all(response.as_bytes()).expect("validation response");
            }
        });
        let mut client = KeystoneClient::new(
            endpoint,
            KeystoneVersion::V3,
            None,
            None,
            None,
            "Default".into(),
            true,
            std::time::Duration::from_secs(5),
        );
        client.client = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .unwrap();
        let provider = crate::KeystoneAuthProvider::new(client, 10, std::time::Duration::from_secs(60), true);
        assert!(provider.authenticate_with_token("subscription-token").await.is_ok());
        assert!(
            provider.authenticate_with_token("subscription-token").await.is_ok(),
            "ordinary login still uses the valid cached token"
        );
        assert!(matches!(
            provider.revalidate_subscription_token("subscription-token").await,
            Err(KeystoneError::InvalidToken)
        ));
        server.join().expect("fake Keystone finished");
    }

    #[tokio::test]
    async fn middleware_keystone_failures_do_not_disclose_upstream_locations() {
        use http_body_util::{BodyExt, Full};
        use std::io::{Read, Write};
        use tower::{Layer, ServiceExt};

        for (response, details) in [
            (None, "Keystone token validation failed"),
            (
                Some("HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\nnot-json"),
                "Keystone token validation failed",
            ),
            (
                Some("HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
                "Invalid token",
            ),
        ] {
            for header in ["X-Auth-Token", "X-Storage-Token"] {
                let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind fake Keystone");
                let endpoint = format!("http://{}/private-deployment", listener.local_addr().unwrap());
                let server = response.map(|response| {
                    std::thread::spawn(move || {
                        let (mut stream, _) = listener.accept().expect("Keystone request");
                        stream.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
                        let mut request = [0; 4096];
                        assert!(stream.read(&mut request).expect("read token validation request") > 0);
                        stream.write_all(response.as_bytes()).expect("send fake response");
                    })
                });
                let mut client = KeystoneClient::new(
                    endpoint.clone(),
                    KeystoneVersion::V3,
                    None,
                    None,
                    None,
                    "Default".to_owned(),
                    true,
                    std::time::Duration::from_secs(5),
                );
                client.client = reqwest::Client::builder()
                    .no_proxy()
                    .timeout(std::time::Duration::from_secs(5))
                    .build()
                    .unwrap();
                let provider = crate::KeystoneAuthProvider::new(client, 1, std::time::Duration::from_secs(1), false);
                let inner = tower::service_fn(|_| async {
                    Ok::<_, std::convert::Infallible>(http::Response::new(Full::new(bytes::Bytes::new())))
                });
                let response = crate::middleware::KeystoneAuthLayer::new(Some(Arc::new(provider)))
                    .layer(inner)
                    .oneshot(
                        http::Request::builder()
                            .header(header, "private-token")
                            .body(Full::new(bytes::Bytes::new()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), http::StatusCode::UNAUTHORIZED);
                let body = response.into_body().collect().await.unwrap().to_bytes();
                let body = std::str::from_utf8(&body).unwrap();
                assert!(body.contains(&format!("<Details>{details}</Details>")));
                for secret in [&endpoint, "private-deployment", "private-token", "/v3/auth/tokens"] {
                    assert!(!body.contains(secret), "upstream diagnostics must not appear in the response");
                }
                if let Some(server) = server {
                    server.join().unwrap();
                }
            }
        }
    }

    #[test]
    fn test_client_creation() {
        let client = KeystoneClient::new(
            "http://keystone:5000".to_string(),
            KeystoneVersion::V3,
            Some("admin".to_string()),
            Some("secret".to_string()),
            Some("admin".to_string()),
            "Default".to_string(),
            true,
            std::time::Duration::from_secs(30),
        );

        assert_eq!(client.auth_url, "http://keystone:5000");
        assert_eq!(client.version, KeystoneVersion::V3);
    }

    #[tokio::test]
    async fn try_new_with_policy_rejects_dns_rebind_and_redirects() {
        use std::collections::VecDeque;
        use std::io::{Read, Write};
        use std::net::SocketAddr;
        use std::sync::Mutex;

        // 1. Literal loopback rejected by default policy.
        let err = match KeystoneClient::try_new_with_policy(
            "http://127.0.0.1:5000".to_string(),
            KeystoneVersion::V3,
            None,
            None,
            None,
            "Default".to_string(),
            true,
            std::time::Duration::from_secs(2),
            &OutboundPolicy::default(),
        ) {
            Ok(_) => panic!("loopback auth_url must fail closed"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("not allowed"), "unexpected error: {err}");

        // 2. Hostname DNS rebinding to metadata address fails closed at connection time.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind redirect listener");
        let addr = listener.local_addr().expect("listener addr");
        let endpoint = format!("http://keystone-rebind.test:{}", addr.port());
        let parsed = Url::parse(&endpoint).expect("endpoint URL");
        let policy = OutboundPolicy::from_allowed_origins(&parsed.origin().ascii_serialization())
            .expect("allowlisted test origin should parse");

        let answers = Arc::new(Mutex::new(VecDeque::from([
            vec![SocketAddr::new(addr.ip(), 0)],
            vec![SocketAddr::new("169.254.169.254".parse().expect("metadata ip"), 0)],
        ])));
        let resolver = policy
            .resolver_for(&parsed)
            .expect("resolver should construct")
            .with_resolve_override(move |host| {
                if host != "keystone-rebind.test" {
                    return None;
                }
                let mut guard = answers.lock().expect("override lock");
                if guard.len() > 1 {
                    guard.pop_front()
                } else {
                    guard.front().cloned()
                }
            });

        // First connection receives a 302 redirect to metadata endpoint; redirects must NOT be followed.
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept request");
            stream.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
            let mut req = [0_u8; 2048];
            let _ = stream.read(&mut req).expect("read request");
            stream
                .write_all(
                    b"HTTP/1.1 302 Found\r\nLocation: http://169.254.169.254/latest/meta-data/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .expect("write redirect");
        });

        let client = KeystoneClient::try_new_with_resolver(
            endpoint,
            KeystoneVersion::V3,
            None,
            None,
            None,
            "Default".to_string(),
            true,
            std::time::Duration::from_secs(2),
            resolver,
        )
        .expect("keystone client should build");

        // Redirect response must be treated as non-success auth failure, never followed.
        let redirect_err = client
            .validate_token("token-1")
            .await
            .expect_err("302 redirect must not be followed");
        assert!(
            matches!(redirect_err, KeystoneError::AuthenticationFailed(ref msg) if msg.contains("302")),
            "expected non-followed 302 failure, got: {redirect_err:?}"
        );
        server.join().expect("redirect server finished");

        // Second request rebinds DNS to 169.254.169.254 and must be blocked at DNS policy layer.
        let rebind_err = client
            .validate_token("token-2")
            .await
            .expect_err("rebound metadata DNS answer must fail closed");
        assert!(
            matches!(rebind_err, KeystoneError::HttpError(_)),
            "expected HTTP transport policy error, got: {rebind_err:?}"
        );
    }
}
