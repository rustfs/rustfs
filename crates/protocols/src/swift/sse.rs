// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Server-side encryption (SSE) and per-key KMS authorization for Swift operations.
//!
//! Enforces two invariants matching the S3 data path:
//! 1. Swift writes honor the mapped bucket's default SSE configuration (SSE-S3 or SSE-KMS)
//!    and fail closed when that configuration exists but cannot be read or encrypted.
//! 2. Swift reads authorize `kms:Decrypt` against the caller's principal before ECStore
//!    unwraps the stored DEK, so denied requests never trigger KMS decryption.

use super::storage_api::SwiftWriteEncryption;
use super::{SwiftError, SwiftResult, get_swift_bucket_sse_config};
use async_trait::async_trait;
use http::HeaderMap;
use rustfs_credentials::Credentials;
use rustfs_kms::KmsServiceManager;
use rustfs_kms::service::ObjectEncryptionService;
use rustfs_policy::policy::Args;
use rustfs_policy::policy::action::{Action, KmsAction};
use rustfs_policy::policy::is_server_derived_condition_key;
use rustfs_policy::policy::variables::multi_factor_auth_present;
use rustfs_s3_types::S3ErrorCode;
use rustfs_sse::{
    BucketDefaultEncryption, BucketEncryption, EncryptionKeyKind, EncryptionMaterial, EncryptionRequest,
    KMS_KEY_NOT_FOUND_ERROR_CODE, KmsKeyAuthorizer, SseError, SseHost, SseKmsPrincipal, authorize_sse_kms_object_read,
    contains_managed_encryption_metadata, encryption_material_to_metadata, normalize_encryption_metadata_case, sse_encryption,
    strip_managed_encryption_metadata,
};
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, LazyLock};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tracing::error;

const LOG_COMPONENT_PROTOCOLS: &str = "protocols";
const LOG_SUBSYSTEM_SWIFT_SSE: &str = "swift_sse";
const EVENT_SWIFT_SSE_STATE: &str = "swift_sse_state";

/// Swift's [`SseHost`] implementation backed by the process's bucket metadata,
/// KMS service manager, and IAM policy evaluator.
pub(crate) struct SwiftSseHost;

static SWIFT_SSE_HOST: SwiftSseHost = SwiftSseHost;

#[async_trait]
impl SseHost for SwiftSseHost {
    async fn encryption_service(&self) -> Option<Arc<ObjectEncryptionService>> {
        let manager = rustfs_kms::get_global_kms_service_manager()?;
        manager.get_encryption_service().await
    }

    fn kms_service_manager(&self) -> Option<Arc<KmsServiceManager>> {
        rustfs_kms::get_global_kms_service_manager()
    }

    async fn bucket_encryption(&self, bucket: &str) -> Result<Option<BucketEncryption>, SseError> {
        match get_swift_bucket_sse_config(bucket).await {
            Ok(Some(config)) => Ok(Some(BucketEncryption {
                bucket_key_enabled: false,
                default_rule: config
                    .rules
                    .first()
                    .and_then(|rule| rule.apply_server_side_encryption_by_default.as_ref())
                    .map(|sse| BucketDefaultEncryption {
                        sse_algorithm: sse.sse_algorithm.as_str().to_string(),
                        kms_master_key_id: sse.kms_master_key_id.clone(),
                    }),
            })),
            Ok(None) => Ok(None),
            Err(err) => Err(SseError {
                code: S3ErrorCode::ServiceUnavailable,
                message: format!("Failed to load bucket default encryption configuration: {err}"),
                source: None,
            }),
        }
    }

    fn kms_key_authorizer(&self) -> &dyn KmsKeyAuthorizer {
        &SwiftIamKmsKeyAuthorizer
    }
}

struct SwiftIamKmsKeyAuthorizer;

#[async_trait]
impl KmsKeyAuthorizer for SwiftIamKmsKeyAuthorizer {
    async fn is_allowed(&self, principal: &SseKmsPrincipal, action: KmsAction, key_id: &str) -> Result<bool, SseError> {
        let iam_store = rustfs_iam::get().map_err(|err| SseError {
            code: S3ErrorCode::ServiceUnavailable,
            message: format!("KMS key authorization requires IAM: {err}"),
            source: None,
        })?;

        Ok(iam_store
            .is_allowed(&Args {
                account: principal.account(),
                groups: principal.groups(),
                action: Action::KmsAction(action),
                // Call-site contract of `Statement::kms_key_scope_matches`: the requested key
                // identifier travels in `object` with `bucket` left empty.
                bucket: "",
                object: key_id,
                conditions: principal.conditions(),
                is_owner: principal.is_owner(),
                claims: principal.claims(),
                deny_only: false,
            })
            .await)
    }
}

const SECRET_HEADERS: [&str; 8] = [
    "authorization",
    "x-auth-token",
    "x-subject-token",
    "x-storage-token",
    "x-service-token",
    "x-amz-security-token",
    "x-amz-server-side-encryption-customer-key",
    "x-amz-copy-source-server-side-encryption-customer-key",
];

const RESERVED_NON_HEADER_S3_KEYS: [&str; 5] = ["x-amz-signature-age", "x-amz-tagging", "prefix", "delimiter", "max-keys"];

/// Request facts a Swift KMS key-policy decision evaluates, matching the S3
/// resource-free condition map (`SecureTransport`, `SourceIp`, user agent,
/// referer, safe non-reserved request headers, and identity facts).
#[derive(Clone, Default)]
pub(crate) struct SwiftKmsRequestFacts {
    pub(crate) headers: HeaderMap,
    pub(crate) source_ip: Option<IpAddr>,
    pub(crate) secure_transport: bool,
}

impl SwiftKmsRequestFacts {
    pub(crate) fn from_headers(headers: &HeaderMap, source_ip: Option<IpAddr>, secure_transport: bool) -> Self {
        let mut headers = headers.clone();
        for secret in SECRET_HEADERS {
            headers.remove(secret);
        }
        Self {
            headers,
            source_ip,
            secure_transport,
        }
    }
}

impl std::fmt::Debug for SwiftKmsRequestFacts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let header_names: Vec<&str> = self.headers.keys().map(http::HeaderName::as_str).collect();
        f.debug_struct("SwiftKmsRequestFacts")
            .field("source_ip", &self.source_ip)
            .field("secure_transport", &self.secure_transport)
            .field("header_count", &self.headers.len())
            .field("header_names", &header_names)
            .finish()
    }
}

tokio::task_local! {
    static SWIFT_KMS_REQUEST_FACTS: Arc<SwiftKmsRequestFacts>;
}

/// Runs a Swift request future with its derived KMS conditions available to
/// nested object/SSE calls and lazy streaming response bodies.
pub(crate) async fn scope_request_facts<F>(facts: Arc<SwiftKmsRequestFacts>, future: F) -> F::Output
where
    F: std::future::Future,
{
    SWIFT_KMS_REQUEST_FACTS.scope(facts, future).await
}

pub(crate) fn current_request_facts() -> Arc<SwiftKmsRequestFacts> {
    static DEFAULT_FACTS: LazyLock<Arc<SwiftKmsRequestFacts>> = LazyLock::new(|| Arc::new(SwiftKmsRequestFacts::default()));
    SWIFT_KMS_REQUEST_FACTS
        .try_with(Arc::clone)
        .unwrap_or_else(|_| Arc::clone(&DEFAULT_FACTS))
}

fn signed_credentials(credentials: Option<&Credentials>) -> Option<&Credentials> {
    credentials.filter(|creds| !creds.access_key.is_empty() && !super::account::is_signed_account_credentials(creds))
}

fn extract_string_list_claim(claims: &HashMap<String, serde_json::Value>, claim_name: &str) -> Vec<String> {
    let Some(value) = claims
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(claim_name))
        .map(|(_, value)| value)
    else {
        return Vec::new();
    };
    match value {
        serde_json::Value::Array(values) => values
            .iter()
            .filter_map(|value| value.as_str().map(ToOwned::to_owned))
            .collect(),
        serde_json::Value::String(value) => value
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned)
            .collect(),
        _ => Vec::new(),
    }
}

fn header_values(headers: &HeaderMap, name: &str) -> Vec<String> {
    headers
        .get_all(name)
        .iter()
        .map(|value| value.to_str().unwrap_or("").to_owned())
        .collect()
}

/// Builds the KMS key-policy condition map for a Swift request from the
/// server-verified connection and identity facts plus the request headers.
fn swift_kms_conditions(credentials: Option<&Credentials>, facts: &SwiftKmsRequestFacts) -> HashMap<String, Vec<String>> {
    let now = OffsetDateTime::now_utc();
    let signed = signed_credentials(credentials);
    let is_temp = signed.is_some_and(|creds| creds.is_temp() && !creds.is_expired());
    let is_service_account = signed.is_some_and(Credentials::is_service_account);
    let username = signed
        .map(|creds| {
            if (is_temp || is_service_account) && !creds.parent_user.is_empty() {
                creds.parent_user.as_str()
            } else {
                creds.access_key.as_str()
            }
        })
        .unwrap_or_default();

    let mut conditions = HashMap::with_capacity(facts.headers.keys_len() + 10);
    conditions.insert("CurrentTime".to_owned(), vec![now.format(&Rfc3339).unwrap_or_default()]);
    conditions.insert("EpochTime".to_owned(), vec![now.unix_timestamp().to_string()]);
    conditions.insert("SecureTransport".to_owned(), vec![facts.secure_transport.to_string()]);
    conditions.insert(
        "SourceIp".to_owned(),
        vec![facts.source_ip.map(|ip| ip.to_canonical().to_string()).unwrap_or_default()],
    );
    conditions.insert(
        "MultiFactorAuthPresent".to_owned(),
        vec![
            (is_temp
                && !is_service_account
                && signed
                    .and_then(|creds| creds.claims.as_ref())
                    .is_some_and(multi_factor_auth_present))
            .to_string(),
        ],
    );
    if let Some(user_agent) = facts.headers.get(http::header::USER_AGENT) {
        conditions.insert("UserAgent".to_owned(), vec![user_agent.to_str().unwrap_or("").to_owned()]);
    }
    if let Some(referer) = facts.headers.get(http::header::REFERER) {
        conditions.insert("Referer".to_owned(), vec![referer.to_str().unwrap_or("").to_owned()]);
    }
    if !username.is_empty() {
        conditions.insert("userid".to_owned(), vec![username.to_owned()]);
        conditions.insert("username".to_owned(), vec![username.to_owned()]);
    }
    let principal_type = if username.is_empty() {
        "Anonymous"
    } else if signed.and_then(|creds| creds.claims.as_ref()).is_some() {
        "AssumedRole"
    } else if rustfs_iam::is_root_access_key(username) {
        "Account"
    } else {
        "User"
    };
    conditions.insert("principaltype".to_owned(), vec![principal_type.to_owned()]);

    if let Some(claims) = signed.and_then(|creds| creds.claims.as_ref()) {
        for (name, value) in claims {
            if let Some(value) = value.as_str() {
                let name = name.trim_start_matches("ldap");
                if name.eq_ignore_ascii_case("ObjectCreationOperation")
                    || name.eq_ignore_ascii_case(http::header::IF_MATCH.as_str())
                    || name.eq_ignore_ascii_case(http::header::IF_NONE_MATCH.as_str())
                {
                    continue;
                }
                conditions.insert(name.to_lowercase(), vec![value.to_owned()]);
            }
        }
        if rustfs_iam::sys::is_rustfs_oidc_claims(claims) {
            conditions.remove("iss");
            if let Some(issuer) = claims
                .get(rustfs_iam::sys::OIDC_ISSUER_CLAIM)
                .and_then(serde_json::Value::as_str)
                .filter(|issuer| !issuer.is_empty())
            {
                conditions.insert("iss".to_owned(), vec![issuer.to_owned()]);
            }
        }
        for (claim, key) in [("groups", "groups"), ("roles", "roles")] {
            let values = extract_string_list_claim(claims, claim);
            if !values.is_empty() {
                conditions.insert(key.to_owned(), values);
            }
        }
    }
    if let Some(signed) = signed {
        let effective_user = if username.is_empty() {
            signed.access_key.as_str()
        } else {
            username
        };
        let live_groups = rustfs_iam::get()
            .map(|iam| iam.user_group_memberships(effective_user))
            .unwrap_or_default();
        for group in signed.groups.iter().flatten().chain(live_groups.iter()) {
            let groups = conditions.entry("groups".to_owned()).or_default();
            if !groups.contains(group) {
                groups.push(group.clone());
            }
        }
    }

    for name in facts.headers.keys() {
        let name = name.as_str();
        if name == http::header::IF_MATCH.as_str() || name == http::header::IF_NONE_MATCH.as_str() {
            if let Some(value) = facts
                .headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::trim)
                .filter(|value| !value.is_empty() && !(name == http::header::IF_MATCH.as_str() && *value == "*"))
            {
                conditions.insert(name.to_owned(), vec![value.to_owned()]);
            }
            continue;
        }
        if SECRET_HEADERS.iter().any(|secret| name.eq_ignore_ascii_case(secret))
            || RESERVED_NON_HEADER_S3_KEYS
                .iter()
                .any(|reserved| name.eq_ignore_ascii_case(reserved))
            || name.starts_with("object-lock-")
            || name.starts_with("x-amz-object-lock-")
            || is_server_derived_condition_key(name)
            || conditions.contains_key(name)
        {
            continue;
        }
        conditions.insert(name.to_owned(), header_values(&facts.headers, name));
    }
    conditions
}

/// Build an [`SseKmsPrincipal`] for a Swift request using explicit request facts.
pub(crate) fn swift_sse_principal_with_facts(credentials: Option<&Credentials>, facts: &SwiftKmsRequestFacts) -> SseKmsPrincipal {
    let conditions = swift_kms_conditions(credentials, facts);
    match signed_credentials(credentials) {
        Some(creds) => {
            let is_owner = rustfs_iam::is_root_access_key(&creds.access_key);
            let mut claims = creds.claims.clone().unwrap_or_default();
            claims.insert("principal".to_string(), serde_json::Value::String(creds.access_key.clone()));
            SseKmsPrincipal::new(creds.access_key.clone(), creds.groups.clone(), is_owner, claims, conditions)
        }
        // TempURL and anonymous FormPost identities scope storage access to
        // one project. Neither authenticates a KMS principal.
        None => SseKmsPrincipal::new(String::new(), None, false, HashMap::new(), conditions),
    }
}

/// Build an [`SseKmsPrincipal`] for a Swift request.
///
/// Always returns a client principal (never `None`, which `rustfs-sse` reserves for
/// internal system tasks). Uncredentialed requests (e.g., TempURL) map to an empty
/// account so enforced KMS key policies fail closed with 403 Forbidden.
pub(crate) fn swift_sse_principal(credentials: Option<&Credentials>) -> SseKmsPrincipal {
    let facts = current_request_facts();
    swift_sse_principal_with_facts(credentials, &facts)
}

/// Resolved encryption plan and storage metadata for a Swift object write.
pub(crate) struct PreparedSwiftWriteEncryption {
    pub(crate) write_encryption: SwiftWriteEncryption,
    pub(crate) metadata: HashMap<String, String>,
}

fn material_to_write_encryption(material: &EncryptionMaterial) -> SwiftWriteEncryption {
    match material.key_kind {
        EncryptionKeyKind::Object => SwiftWriteEncryption::singlepart_object_key(material.key_bytes),
        EncryptionKeyKind::Direct => SwiftWriteEncryption::singlepart(material.key_bytes, material.base_nonce),
    }
    .for_sse_type(material.sse_type)
}

/// Map an [`SseError`] into a sanitized [`SwiftError`].
pub(crate) fn map_sse_error(operation: &str, err: SseError) -> SwiftError {
    match &err.code {
        S3ErrorCode::AccessDenied => SwiftError::Forbidden("Access denied".to_string()),
        S3ErrorCode::ServiceUnavailable => {
            error!(
                event = EVENT_SWIFT_SSE_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_SWIFT_SSE,
                operation = %operation,
                code = ?err.code,
                error = %err,
                result = "unavailable",
                "swift sse state changed"
            );
            SwiftError::ServiceUnavailable("Encryption service unavailable".to_string())
        }
        S3ErrorCode::InvalidRequest | S3ErrorCode::InvalidArgument => {
            error!(
                event = EVENT_SWIFT_SSE_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_SWIFT_SSE,
                operation = %operation,
                code = ?err.code,
                error = %err,
                result = "invalid_request",
                "swift sse state changed"
            );
            SwiftError::BadRequest("Server-side encryption configuration invalid".to_string())
        }
        S3ErrorCode::Custom(code) if &**code == KMS_KEY_NOT_FOUND_ERROR_CODE => {
            error!(
                event = EVENT_SWIFT_SSE_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_SWIFT_SSE,
                operation = %operation,
                code = ?err.code,
                error = %err,
                result = "key_not_found",
                "swift sse state changed"
            );
            SwiftError::BadRequest("Configured KMS key not found".to_string())
        }
        S3ErrorCode::NotImplemented => SwiftError::NotImplemented("Requested encryption mode not implemented".to_string()),
        _ => {
            error!(
                event = EVENT_SWIFT_SSE_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_SWIFT_SSE,
                operation = %operation,
                code = ?err.code,
                error = %err,
                result = "failed",
                "swift sse state changed"
            );
            SwiftError::InternalServerError(format!("{operation} encryption operation failed"))
        }
    }
}

async fn bucket_has_default_sse_with_host(host: &dyn SseHost, bucket: &str) -> SwiftResult<bool> {
    let encryption = host
        .bucket_encryption(bucket)
        .await
        .map_err(|err| map_sse_error("Bucket encryption lookup", err))?;
    Ok(encryption.and_then(|cfg| cfg.default_rule).is_some())
}

/// Strip source encryption metadata before writing a copied destination object.
pub(crate) fn strip_source_encryption_metadata(metadata: &mut HashMap<String, String>) {
    strip_managed_encryption_metadata(metadata);
}

/// Resolve bucket default SSE for a Swift write.
///
/// When default encryption applies and `content_size` is unknown (`None`), rejects
/// with `411 Length Required` so `x-rustfs-encryption-original-size` is never stored
/// with an unknown or ciphertext length.
pub(crate) async fn prepare_write_encryption(
    bucket: &str,
    key: &str,
    content_size: Option<u64>,
    credentials: Option<&Credentials>,
) -> SwiftResult<Option<PreparedSwiftWriteEncryption>> {
    if !bucket_has_default_sse_with_host(&SWIFT_SSE_HOST, bucket).await? {
        return Ok(None);
    }
    let principal = swift_sse_principal(credentials);
    prepare_default_write_encryption_with_host(&SWIFT_SSE_HOST, bucket, key, content_size, &principal).await
}

#[cfg(test)]
async fn prepare_write_encryption_with_host(
    host: &dyn SseHost,
    bucket: &str,
    key: &str,
    content_size: Option<u64>,
    principal: &SseKmsPrincipal,
) -> SwiftResult<Option<PreparedSwiftWriteEncryption>> {
    if !bucket_has_default_sse_with_host(host, bucket).await? {
        return Ok(None);
    }
    prepare_default_write_encryption_with_host(host, bucket, key, content_size, principal).await
}

async fn prepare_default_write_encryption_with_host(
    host: &dyn SseHost,
    bucket: &str,
    key: &str,
    content_size: Option<u64>,
    principal: &SseKmsPrincipal,
) -> SwiftResult<Option<PreparedSwiftWriteEncryption>> {
    let known_size = content_size.ok_or_else(|| {
        SwiftError::LengthRequired("Content-Length is required when uploading to a bucket with default encryption".to_string())
    })?;
    let size_i64 =
        i64::try_from(known_size).map_err(|_| SwiftError::RequestEntityTooLarge("Object size exceeds maximum".to_string()))?;

    let request = EncryptionRequest {
        bucket,
        key,
        server_side_encryption: None,
        ssekms_key_id: None,
        ssekms_context: None,
        sse_customer_algorithm: None,
        sse_customer_key: None,
        sse_customer_key_md5: None,
        content_size: size_i64,
        principal: Some(principal),
    };

    let Some(material) = sse_encryption(host, request)
        .await
        .map_err(|err| map_sse_error("Object write", err))?
    else {
        return Ok(None);
    };

    let metadata = encryption_material_to_metadata(&material).map_err(|err| map_sse_error("Object write metadata", err))?;
    Ok(Some(PreparedSwiftWriteEncryption {
        write_encryption: material_to_write_encryption(&material),
        metadata,
    }))
}

/// Authorize `kms:Decrypt` for a Swift object read before opening the decrypting reader.
pub(crate) async fn authorize_object_read(
    credentials: Option<&Credentials>,
    metadata: &HashMap<String, String>,
) -> SwiftResult<()> {
    if metadata.is_empty() {
        return Ok(());
    }
    let normalized =
        normalize_encryption_metadata_case(metadata).map_err(|conflict| SwiftError::InternalServerError(conflict.to_string()))?;
    if !contains_managed_encryption_metadata(&normalized) {
        return Ok(());
    }
    let principal = swift_sse_principal(credentials);
    authorize_object_read_with_host(&SWIFT_SSE_HOST, &principal, &normalized).await
}

async fn authorize_object_read_with_host(
    host: &dyn SseHost,
    principal: &SseKmsPrincipal,
    metadata: &HashMap<String, String>,
) -> SwiftResult<()> {
    authorize_sse_kms_object_read(host, Some(principal), metadata)
        .await
        .map_err(|err| map_sse_error("Object read", err))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct MockAuthorizer {
        allow: bool,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl KmsKeyAuthorizer for MockAuthorizer {
        async fn is_allowed(&self, _principal: &SseKmsPrincipal, _action: KmsAction, _key_id: &str) -> Result<bool, SseError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(self.allow)
        }
    }

    struct MockHost {
        bucket_encryption: Result<Option<BucketEncryption>, S3ErrorCode>,
        authorizer: MockAuthorizer,
    }

    #[async_trait]
    impl SseHost for MockHost {
        async fn encryption_service(&self) -> Option<Arc<ObjectEncryptionService>> {
            None
        }

        fn kms_service_manager(&self) -> Option<Arc<KmsServiceManager>> {
            None
        }

        async fn bucket_encryption(&self, _bucket: &str) -> Result<Option<BucketEncryption>, SseError> {
            match &self.bucket_encryption {
                Ok(cfg) => Ok(cfg.clone()),
                Err(code) => Err(SseError {
                    code: code.clone(),
                    message: "simulated bucket encryption lookup failure".to_string(),
                    source: None,
                }),
            }
        }

        fn kms_key_authorizer(&self) -> &dyn KmsKeyAuthorizer {
            &self.authorizer
        }
    }

    fn kms_default_bucket_encryption(key_id: &str) -> BucketEncryption {
        BucketEncryption {
            bucket_key_enabled: false,
            default_rule: Some(BucketDefaultEncryption {
                sse_algorithm: "aws:kms".to_string(),
                kms_master_key_id: Some(key_id.to_string()),
            }),
        }
    }

    #[tokio::test]
    async fn prepare_write_encryption_returns_none_without_bucket_default() {
        let host = MockHost {
            bucket_encryption: Ok(None),
            authorizer: MockAuthorizer {
                allow: true,
                calls: Arc::new(AtomicUsize::new(0)),
            },
        };
        let principal = swift_sse_principal(None);
        let prepared = prepare_write_encryption_with_host(&host, "bucket", "key", None, &principal)
            .await
            .expect("plaintext bucket should succeed without content-length");
        assert!(prepared.is_none());
    }

    #[tokio::test]
    async fn prepare_write_encryption_fails_closed_when_bucket_config_is_unreadable() {
        let host = MockHost {
            bucket_encryption: Err(S3ErrorCode::ServiceUnavailable),
            authorizer: MockAuthorizer {
                allow: true,
                calls: Arc::new(AtomicUsize::new(0)),
            },
        };
        let principal = swift_sse_principal(None);
        let err = prepare_write_encryption_with_host(&host, "bucket", "key", Some(16), &principal)
            .await
            .err()
            .expect("unreadable bucket encryption must fail closed");
        assert!(matches!(err, SwiftError::ServiceUnavailable(_)));
    }

    #[tokio::test]
    async fn prepare_write_encryption_requires_content_length_when_default_sse_enabled() {
        let host = MockHost {
            bucket_encryption: Ok(Some(kms_default_bucket_encryption("key-1"))),
            authorizer: MockAuthorizer {
                allow: true,
                calls: Arc::new(AtomicUsize::new(0)),
            },
        };
        let principal = swift_sse_principal(None);
        let err = prepare_write_encryption_with_host(&host, "bucket", "key", None, &principal)
            .await
            .err()
            .expect("missing content-length on encrypted bucket must fail closed");
        assert!(matches!(err, SwiftError::LengthRequired(_)));
    }

    #[tokio::test]
    async fn prepare_write_encryption_fails_closed_when_kms_default_has_no_kms_service() {
        let host = MockHost {
            bucket_encryption: Ok(Some(kms_default_bucket_encryption("key-1"))),
            authorizer: MockAuthorizer {
                allow: true,
                calls: Arc::new(AtomicUsize::new(0)),
            },
        };
        let principal = swift_sse_principal(None);
        let err = prepare_write_encryption_with_host(&host, "bucket", "key", Some(32), &principal)
            .await
            .err()
            .expect("SSE-KMS without KMS service must fail closed instead of storing plaintext");
        assert!(matches!(err, SwiftError::BadRequest(_) | SwiftError::ServiceUnavailable(_)));
    }

    #[test]
    fn swift_sse_principal_never_returns_system_exempt_identity() {
        let anon = swift_sse_principal(None);
        assert_eq!(anon.account(), "");
        assert!(!anon.is_owner());

        let creds = Credentials {
            access_key: "keystone:alice".to_string(),
            ..Default::default()
        };
        let user = swift_sse_principal(Some(&creds));
        assert_eq!(user.account(), "keystone:alice");
        assert_eq!(user.claims().get("principal").and_then(|v| v.as_str()), Some("keystone:alice"));

        let tempurl = super::super::account::tempurl_account_credentials("AUTH_project").expect("tempurl creds");
        let formpost = super::super::account::account_scoped_credentials("AUTH_project").expect("formpost creds");
        assert_eq!(formpost.access_key, "swift-formpost:project");
        for credentials in [tempurl, formpost] {
            let principal = swift_sse_principal(Some(&credentials));
            assert_eq!(principal.account(), "");
            assert!(!principal.is_owner());
            assert!(principal.claims().is_empty());
        }
    }

    fn signed_swift_credentials() -> Credentials {
        let mut claims = HashMap::new();
        claims.insert("keystone_project_id".to_string(), serde_json::json!("proj1"));
        claims.insert("groups".to_string(), serde_json::json!(["readers"]));
        Credentials {
            access_key: "keystone:proj1:alice".to_string(),
            groups: Some(vec!["readers".to_string()]),
            claims: Some(claims),
            ..Default::default()
        }
    }

    async fn kms_action_allowed(policy: &str, action: KmsAction, principal: &SseKmsPrincipal) -> bool {
        let policy = rustfs_policy::policy::Policy::parse_config(policy.as_bytes()).expect("KMS policy parses");
        policy
            .is_allowed(&Args {
                account: principal.account(),
                groups: principal.groups(),
                action: Action::KmsAction(action),
                bucket: "",
                object: "key-1",
                conditions: principal.conditions(),
                is_owner: principal.is_owner(),
                claims: principal.claims(),
                deny_only: false,
            })
            .await
    }

    async fn kms_decrypt_allowed(policy: &str, principal: &SseKmsPrincipal) -> bool {
        kms_action_allowed(policy, KmsAction::DecryptAction, principal).await
    }

    fn kms_policy(deny_condition: &str) -> String {
        format!(
            r#"{{"Version":"2012-10-17","Statement":[
                {{"Effect":"Allow","Action":["kms:Decrypt","kms:GenerateDataKey"],"Resource":["*"]}},
                {{"Effect":"Deny","Action":["kms:Decrypt","kms:GenerateDataKey"],"Resource":["*"],"Condition":{deny_condition}}}
            ]}}"#
        )
    }

    #[tokio::test]
    async fn ghsa_43v2_kms_conditions_enforce_secure_transport_source_ip_and_headers() {
        let creds = signed_swift_credentials();
        let mut headers = HeaderMap::new();
        headers.insert(http::header::USER_AGENT, http::HeaderValue::from_static("blocked-agent/1.0"));
        headers.insert(http::header::REFERER, http::HeaderValue::from_static("https://blocked.example/"));
        headers.insert("x-amz-server-side-encryption", http::HeaderValue::from_static("AES256"));
        let plaintext = SwiftKmsRequestFacts {
            headers: headers.clone(),
            source_ip: Some("203.0.113.7".parse().expect("client IP")),
            secure_transport: false,
        };
        let secure = SwiftKmsRequestFacts {
            secure_transport: true,
            ..plaintext.clone()
        };

        let transport_policy = kms_policy(r#"{"Bool":{"aws:SecureTransport":"false"}}"#);
        for action in [KmsAction::DecryptAction, KmsAction::GenerateDataKeyAction] {
            assert!(
                !kms_action_allowed(&transport_policy, action, &swift_sse_principal_with_facts(Some(&creds), &plaintext)).await,
                "plaintext Swift requests must hit the SecureTransport=false Deny for {action:?}"
            );
            assert!(
                kms_action_allowed(&transport_policy, action, &swift_sse_principal_with_facts(Some(&creds), &secure)).await,
                "TLS Swift requests must pass a plaintext-only Deny for {action:?}"
            );
        }

        let not_ip_policy = kms_policy(r#"{"NotIpAddress":{"aws:SourceIp":"198.51.100.0/24"}}"#);
        for action in [KmsAction::DecryptAction, KmsAction::GenerateDataKeyAction] {
            assert!(
                !kms_action_allowed(&not_ip_policy, action, &swift_sse_principal_with_facts(Some(&creds), &secure)).await,
                "Swift requests outside the allowed CIDR must hit NotIpAddress Deny for {action:?}"
            );
        }
        let allowed_network = SwiftKmsRequestFacts {
            source_ip: Some("198.51.100.7".parse().expect("client IP")),
            ..secure.clone()
        };
        for action in [KmsAction::DecryptAction, KmsAction::GenerateDataKeyAction] {
            assert!(
                kms_action_allowed(&not_ip_policy, action, &swift_sse_principal_with_facts(Some(&creds), &allowed_network)).await
            );
        }

        let ip_policy = kms_policy(r#"{"IpAddress":{"aws:SourceIp":"203.0.113.0/24"}}"#);
        assert!(
            !kms_decrypt_allowed(&ip_policy, &swift_sse_principal_with_facts(Some(&creds), &secure)).await,
            "Swift requests from the denied source network must be refused"
        );
        assert!(kms_decrypt_allowed(&ip_policy, &swift_sse_principal_with_facts(Some(&creds), &allowed_network)).await);

        let user_agent_policy = kms_policy(r#"{"StringEquals":{"aws:UserAgent":"blocked-agent/1.0"}}"#);
        assert!(
            !kms_decrypt_allowed(&user_agent_policy, &swift_sse_principal_with_facts(Some(&creds), &secure)).await,
            "Swift User-Agent conditions must match the request header"
        );
        let other_agent = SwiftKmsRequestFacts {
            headers: {
                let mut headers = headers.clone();
                headers.insert(http::header::USER_AGENT, http::HeaderValue::from_static("allowed-agent/1.0"));
                headers
            },
            ..secure.clone()
        };
        assert!(kms_decrypt_allowed(&user_agent_policy, &swift_sse_principal_with_facts(Some(&creds), &other_agent)).await);

        let referer_policy = kms_policy(r#"{"StringEquals":{"aws:Referer":"https://blocked.example/"}}"#);
        assert!(
            !kms_decrypt_allowed(&referer_policy, &swift_sse_principal_with_facts(Some(&creds), &secure)).await,
            "Swift Referer conditions must match the request header"
        );

        let header_policy = kms_policy(r#"{"StringEquals":{"s3:x-amz-server-side-encryption":"AES256"}}"#);
        assert!(
            !kms_decrypt_allowed(&header_policy, &swift_sse_principal_with_facts(Some(&creds), &secure)).await,
            "Swift request headers must feed header-based KMS key policy conditions"
        );

        // Signed identities without groups must leave `groups` absent so Null / IfExists match S3.
        let ungrouped = Credentials {
            access_key: "keystone:proj1:bob".to_string(),
            ..Default::default()
        };
        let ungrouped_principal = swift_sse_principal_with_facts(Some(&ungrouped), &secure);
        assert!(!ungrouped_principal.conditions().contains_key("groups"));
    }

    #[tokio::test]
    async fn ghsa_43v2_kms_conditions_fail_closed_and_apply_to_anonymous_requests() {
        let creds = signed_swift_credentials();
        let transport_policy = kms_policy(r#"{"Bool":{"aws:SecureTransport":"false"}}"#);
        let not_ip_policy = kms_policy(r#"{"NotIpAddress":{"aws:SourceIp":"198.51.100.0/24"}}"#);

        // Missing request facts default to plaintext and an unknown source address.
        let default_principal = swift_sse_principal(Some(&creds));
        assert_eq!(default_principal.conditions().get("SecureTransport"), Some(&vec!["false".to_owned()]));
        assert_eq!(default_principal.conditions().get("SourceIp"), Some(&vec![String::new()]));
        assert!(
            !kms_decrypt_allowed(&transport_policy, &default_principal).await,
            "missing transport facts must fail closed against a plaintext Deny"
        );
        assert!(
            !kms_decrypt_allowed(&not_ip_policy, &default_principal).await,
            "missing source IP must fail closed against a NotIpAddress Deny"
        );

        // TempURL and anonymous FormPost principals are anonymous for KMS yet still carry request conditions.
        let tempurl = super::super::account::tempurl_account_credentials("AUTH_proj1").expect("tempurl creds");
        let formpost = super::super::account::account_scoped_credentials("AUTH_proj1").expect("formpost creds");
        for anon_creds in [tempurl, formpost] {
            let anonymous = swift_sse_principal_with_facts(
                Some(&anon_creds),
                &SwiftKmsRequestFacts {
                    headers: HeaderMap::new(),
                    source_ip: Some("203.0.113.7".parse().expect("client IP")),
                    secure_transport: false,
                },
            );
            assert_eq!(anonymous.account(), "");
            assert_eq!(anonymous.conditions().get("principaltype"), Some(&vec!["Anonymous".to_owned()]));
            assert!(!anonymous.conditions().contains_key("userid"));
            assert_eq!(anonymous.conditions().get("SecureTransport"), Some(&vec!["false".to_owned()]));
            assert_eq!(anonymous.conditions().get("SourceIp"), Some(&vec!["203.0.113.7".to_owned()]));
            for action in [KmsAction::DecryptAction, KmsAction::GenerateDataKeyAction] {
                assert!(!kms_action_allowed(&transport_policy, action, &anonymous).await);
                assert!(!kms_action_allowed(&not_ip_policy, action, &anonymous).await);
            }

            let anonymous_allowed = swift_sse_principal_with_facts(
                Some(&anon_creds),
                &SwiftKmsRequestFacts {
                    headers: HeaderMap::new(),
                    source_ip: Some("198.51.100.7".parse().expect("client IP")),
                    secure_transport: true,
                },
            );
            assert!(kms_decrypt_allowed(&transport_policy, &anonymous_allowed).await);
            assert!(kms_decrypt_allowed(&not_ip_policy, &anonymous_allowed).await);
        }

        // Request headers cannot forge server-derived keys or leak auth tokens into conditions.
        let mut spoofed_headers = HeaderMap::new();
        spoofed_headers.insert("SecureTransport", http::HeaderValue::from_static("true"));
        spoofed_headers.insert("SourceIp", http::HeaderValue::from_static("198.51.100.7"));
        spoofed_headers.insert("userid", http::HeaderValue::from_static("admin"));
        spoofed_headers.insert("groups", http::HeaderValue::from_static("admins"));
        spoofed_headers.insert("prefix", http::HeaderValue::from_static("allowed/"));
        spoofed_headers.insert("object-lock-mode", http::HeaderValue::from_static("COMPLIANCE"));
        spoofed_headers.insert("x-amz-object-lock-mode", http::HeaderValue::from_static("COMPLIANCE"));
        spoofed_headers.insert(
            "x-amz-object-lock-retain-until-date",
            http::HeaderValue::from_static("2099-01-01T00:00:00Z"),
        );
        spoofed_headers.insert("x-auth-token", http::HeaderValue::from_static("secret-keystone-token"));
        let spoofed_facts =
            SwiftKmsRequestFacts::from_headers(&spoofed_headers, Some("203.0.113.7".parse().expect("client IP")), false);
        assert!(!format!("{spoofed_facts:?}").contains("secret-keystone-token"));
        let spoofed = swift_sse_principal_with_facts(Some(&creds), &spoofed_facts);
        assert_eq!(spoofed.conditions().get("SecureTransport"), Some(&vec!["false".to_owned()]));
        assert_eq!(spoofed.conditions().get("SourceIp"), Some(&vec!["203.0.113.7".to_owned()]));
        assert_eq!(spoofed.conditions().get("userid"), Some(&vec!["keystone:proj1:alice".to_owned()]));
        assert_eq!(spoofed.conditions().get("groups"), Some(&vec!["readers".to_owned()]));
        assert!(!spoofed.conditions().contains_key("prefix"));
        assert!(!spoofed.conditions().contains_key("object-lock-mode"));
        assert!(!spoofed.conditions().contains_key("x-amz-object-lock-mode"));
        assert!(!spoofed.conditions().contains_key("x-amz-object-lock-retain-until-date"));
        assert!(!spoofed.conditions().contains_key("x-auth-token"));
        assert!(!kms_decrypt_allowed(&transport_policy, &spoofed).await);
        assert!(!kms_decrypt_allowed(&not_ip_policy, &spoofed).await);
    }

    #[test]
    fn map_sse_error_maps_access_denied_to_forbidden() {
        let err = map_sse_error(
            "Object read",
            SseError {
                code: S3ErrorCode::AccessDenied,
                message: "Access Denied".to_string(),
                source: None,
            },
        );
        assert!(matches!(err, SwiftError::Forbidden(_)));
    }
}
