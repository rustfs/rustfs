// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Standard Apache Iceberg REST Catalog v1 wire protocol contracts, DTOs, `%1F` namespace codec,
//! `pageToken`/`pageSize` pagination codec, `x-iceberg-access-delegation` / `vended-credentials`
//! constants, idempotency header helpers, and standard Iceberg JSON error envelopes.

use http::{HeaderMap, StatusCode};
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;

pub const TABLE_CATALOG_PREFIX: &str = "/iceberg/v1";
pub const TABLE_CATALOG_COMPAT_PREFIX: &str = "/_iceberg/v1";
pub const TABLE_CATALOG_PREFIXES: &[&str] = &[TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX];

pub const JSON_CONTENT_TYPE: &str = "application/json";
pub const ENV_TABLE_CATALOG_CREDENTIAL_VENDING: &str = "RUSTFS_TABLE_CATALOG_CREDENTIAL_VENDING";
pub const ENV_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS: &str = "RUSTFS_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS";
pub const ICEBERG_ACCESS_DELEGATION_HEADER: &str = "x-iceberg-access-delegation";
pub const ICEBERG_VENDED_CREDENTIALS_DELEGATION: &[u8] = b"vended-credentials";
pub const ICEBERG_IDEMPOTENCY_KEY_HEADER: &str = "idempotency-key";

pub const DEFAULT_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS: i64 = 15 * 60;
pub const MIN_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS: i64 = 60;
pub const MAX_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS: i64 = 60 * 60;

pub const TABLE_CATALOG_COMMIT_REQUIREMENT_MAX_COUNT: usize = 1_024;
pub const TABLE_CATALOG_COMMIT_UPDATE_MAX_COUNT: usize = 1_024;

pub const WAREHOUSE_PROPERTY: &str = "warehouse";
pub const PREFIX_PROPERTY: &str = "prefix";
pub const NAMESPACE_SEPARATOR_PROPERTY: &str = "namespace-separator";

pub const ICEBERG_ERROR_ALREADY_EXISTS: &str = "AlreadyExistsException";
pub const ICEBERG_ERROR_BAD_REQUEST: &str = "BadRequestException";
pub const ICEBERG_ERROR_COMMIT_FAILED: &str = "CommitFailedException";
pub const ICEBERG_ERROR_NAMESPACE_NOT_EMPTY: &str = "NamespaceNotEmptyException";
pub const ICEBERG_ERROR_NO_SUCH_NAMESPACE: &str = "NoSuchNamespaceException";
pub const ICEBERG_ERROR_NO_SUCH_RESOURCE: &str = "NoSuchResourceException";
pub const ICEBERG_ERROR_NO_SUCH_TABLE: &str = "NoSuchTableException";
pub const ICEBERG_ERROR_NO_SUCH_VIEW: &str = "NoSuchViewException";
pub const ICEBERG_ERROR_REST: &str = "RESTException";
pub const ICEBERG_ERROR_UNPROCESSABLE_ENTITY: &str = "UnprocessableEntityException";
pub const ICEBERG_ERROR_UNSUPPORTED_OPERATION: &str = "UnsupportedOperationException";

pub const ICEBERG_VIEW_FORMAT_VERSION: i64 = 1;
pub const REST_PAGE_TOKEN_VERSION: u8 = 1;
pub const REST_PAGE_TOKEN_MAX_LENGTH: usize = 16 * 1024;
pub const REST_DEFAULT_PAGE_SIZE: usize = 1000;
pub const REST_MAX_PAGE_SIZE: usize = 1000;
pub const REST_PAGE_TOKEN_QUERY_PARAMETER: &str = "pageToken";
pub const REST_PAGE_SIZE_QUERY_PARAMETER: &str = "pageSize";
pub const REST_NAMESPACE_SEPARATOR: char = '\u{1f}';
pub const REST_NAMESPACE_SEPARATOR_URL_ENCODED: &str = "%1F";

pub const CATALOG_ENDPOINT_PREFIX_CONFIG_KEY: &str = "rustfs.catalog-endpoint-prefix";
pub const CATALOG_COMPAT_ENDPOINT_PREFIX_CONFIG_KEY: &str = "rustfs.catalog-compat-endpoint-prefix";
pub const CATALOG_BACKING_CONFIG_KEY: &str = "rustfs.catalog-backing";
pub const CREDENTIAL_VENDING_CONFIG_KEY: &str = "rustfs.credential-vending";
pub const CREDENTIAL_VENDING_REASON_CONFIG_KEY: &str = "rustfs.credential-vending-reason";
pub const CREDENTIAL_SCOPE_CONFIG_KEY: &str = "rustfs.credential-scope";
pub const CREDENTIAL_SCOPE_PREFIX_CONFIG_KEY: &str = "rustfs.credential-scope-prefix";
pub const CREDENTIAL_MODE_CONFIG_KEY: &str = "rustfs.credential-mode";
pub const CREDENTIAL_EXPIRATION_CONFIG_KEY: &str = "rustfs.credential-expiration-unix-seconds";
pub const CREDENTIAL_VENDING_UNSUPPORTED: &str = "unsupported";
pub const CREDENTIAL_VENDING_SUPPORTED: &str = "supported";
pub const CREDENTIAL_VENDING_UNSUPPORTED_REASON: &str = "temporary-credentials-not-implemented";
pub const CREDENTIAL_VENDING_DISABLED_REASON: &str = "credential-vending-disabled";
pub const CREDENTIAL_VENDING_NOT_AUTHORIZED_REASON: &str = "credential-vending-not-authorized";
pub const CREDENTIAL_SCOPE_WAREHOUSE_PREFIX: &str = "warehouse-prefix";
pub const CREDENTIAL_SCOPE_TABLE_PREFIX: &str = "table-prefix";
pub const CREDENTIAL_MODE_CLIENT_PROVIDED: &str = "client-provided-s3-credentials-required";
pub const CREDENTIAL_MODE_CATALOG_VENDED: &str = "catalog-vended-temporary-credentials";
pub const S3_ACCESS_KEY_ID_CONFIG_KEY: &str = "s3.access-key-id";
pub const S3_SECRET_ACCESS_KEY_CONFIG_KEY: &str = "s3.secret-access-key";
pub const S3_SESSION_TOKEN_CONFIG_KEY: &str = "s3.session-token";
pub const TABLE_CATALOG_NAMESPACE_RESOURCE_ROOT: &str = "namespaces";
pub const TABLE_CATALOG_TABLE_RESOURCE_ROOT: &str = "tables";
pub const TABLE_CATALOG_VIEW_RESOURCE_ROOT: &str = "views";

pub const TABLE_CATALOG_ENDPOINTS: &[&str] = &[
    "GET /v1/{prefix}/namespaces",
    "POST /v1/{prefix}/namespaces",
    "GET /v1/{prefix}/namespaces/{namespace}",
    "HEAD /v1/{prefix}/namespaces/{namespace}",
    "DELETE /v1/{prefix}/namespaces/{namespace}",
    "POST /v1/{prefix}/namespaces/{namespace}/properties",
    "GET /v1/{prefix}/namespaces/{namespace}/tables",
    "POST /v1/{prefix}/namespaces/{namespace}/tables",
    "POST /v1/{prefix}/namespaces/{namespace}/register",
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials",
    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "POST /v1/{prefix}/tables/rename",
    "GET /v1/{prefix}/namespaces/{namespace}/views",
    "POST /v1/{prefix}/namespaces/{namespace}/views",
    "GET /v1/{prefix}/namespaces/{namespace}/views/{view}",
    "HEAD /v1/{prefix}/namespaces/{namespace}/views/{view}",
    "POST /v1/{prefix}/namespaces/{namespace}/views/{view}",
    "DELETE /v1/{prefix}/namespaces/{namespace}/views/{view}",
];

/// Standard Apache Iceberg REST JSON error payload (`{ "error": { "message", "type", "code" } }`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergErrorEnvelope {
    pub error: IcebergErrorDetail,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergErrorDetail {
    pub message: String,
    #[serde(rename = "type")]
    pub error_type: String,
    pub code: u16,
}

/// Typed Iceberg REST protocol error carrying the exception code, HTTP status, and wire message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{error_type} ({status}): {message}")]
pub struct IcebergProtocolError {
    pub error_type: &'static str,
    pub status: StatusCode,
    pub message: String,
}

impl IcebergProtocolError {
    pub fn new(error_type: &'static str, status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            error_type,
            status,
            message: message.into(),
        }
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(ICEBERG_ERROR_BAD_REQUEST, StatusCode::BAD_REQUEST, message)
    }

    pub fn rest_internal(message: impl Into<String>) -> Self {
        Self::new(ICEBERG_ERROR_REST, StatusCode::INTERNAL_SERVER_ERROR, message)
    }

    pub fn to_envelope(&self) -> IcebergErrorEnvelope {
        IcebergErrorEnvelope {
            error: IcebergErrorDetail {
                message: self.message.clone(),
                error_type: self.error_type.to_owned(),
                code: self.status.as_u16(),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CatalogConfigResponse {
    pub defaults: BTreeMap<String, String>,
    pub overrides: BTreeMap<String, String>,
    pub endpoints: Vec<&'static str>,
    #[serde(rename = "idempotency-key-lifetime")]
    pub idempotency_key_lifetime: &'static str,
    pub admin_discovery: CatalogAdminDiscovery,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CatalogAdminDiscovery {
    #[serde(rename = "runtimeCapabilities")]
    pub runtime_capabilities: &'static str,
    #[serde(rename = "clusterSnapshot")]
    pub cluster_snapshot: &'static str,
    #[serde(rename = "extensionsCatalog")]
    pub extensions_catalog: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateNamespaceRequest {
    pub namespace: Vec<String>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateNamespacePropertiesRequest {
    #[serde(default)]
    pub removals: Vec<String>,
    #[serde(default)]
    pub updates: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RestNamespaceResponse {
    pub namespace: Vec<String>,
    pub properties: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RestListNamespacesResponse {
    pub namespaces: Vec<Vec<String>>,
    #[serde(rename = "next-page-token")]
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestTableIdentifier {
    pub namespace: Vec<String>,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RenameTableRequest {
    pub source: RestTableIdentifier,
    pub destination: RestTableIdentifier,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RestListTablesResponse {
    pub identifiers: Vec<RestTableIdentifier>,
    #[serde(rename = "next-page-token")]
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegisterTableRequest {
    pub name: String,
    #[serde(rename = "metadata-location")]
    pub metadata_location: String,
    #[serde(default)]
    pub overwrite: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateTableRequest {
    pub name: String,
    #[serde(default)]
    pub location: Option<String>,
    pub schema: serde_json::Value,
    #[serde(default, rename = "partition-spec")]
    pub partition_spec: Option<serde_json::Value>,
    #[serde(default, rename = "write-order")]
    pub write_order: Option<serde_json::Value>,
    #[serde(default, rename = "stage-create")]
    pub stage_create: bool,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateViewRequest {
    pub name: String,
    #[serde(default)]
    pub location: Option<String>,
    pub schema: serde_json::Value,
    #[serde(rename = "view-version")]
    pub view_version: serde_json::Value,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestCommitTableRequest {
    #[serde(default, rename = "identifier")]
    pub identifier: Option<RestTableIdentifier>,
    #[serde(default, rename = "commit-id")]
    pub commit_id: Option<String>,
    #[serde(default, rename = "idempotency-key")]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub operation: Option<String>,
    #[serde(default, rename = "expected-version-token")]
    pub expected_version_token: Option<String>,
    #[serde(default, rename = "expected-metadata-location")]
    pub expected_metadata_location: Option<String>,
    #[serde(default, rename = "new-metadata-location")]
    pub new_metadata_location: Option<String>,
    #[serde(default)]
    pub requirements: Vec<serde_json::Value>,
    #[serde(default)]
    pub updates: Vec<serde_json::Value>,
    #[serde(default)]
    pub writer: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestCommitViewRequest {
    #[serde(default, rename = "identifier")]
    pub identifier: Option<RestTableIdentifier>,
    #[serde(default, rename = "commit-id")]
    pub _commit_id: Option<String>,
    #[serde(default, rename = "expected-version-token")]
    pub expected_version_token: Option<String>,
    #[serde(default, rename = "expected-metadata-location")]
    pub expected_metadata_location: Option<String>,
    #[serde(default, rename = "new-metadata-location")]
    pub new_metadata_location: Option<String>,
    #[serde(default)]
    pub requirements: Vec<serde_json::Value>,
    #[serde(default)]
    pub updates: Vec<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RestListViewsResponse {
    pub identifiers: Vec<RestTableIdentifier>,
    #[serde(rename = "next-page-token")]
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RestLoadViewResponse {
    #[serde(rename = "metadata-location")]
    pub metadata_location: String,
    pub metadata: serde_json::Value,
    pub config: BTreeMap<String, String>,
}

#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct RestStorageCredential {
    pub prefix: String,
    pub config: BTreeMap<String, String>,
}

impl std::fmt::Debug for RestStorageCredential {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RestStorageCredential")
            .field("prefix", &self.prefix)
            .field("config", &"[REDACTED]")
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RestLoadTableResponse {
    #[serde(rename = "metadata-location")]
    pub metadata_location: String,
    pub metadata: serde_json::Value,
    pub config: BTreeMap<String, String>,
    #[serde(rename = "storage-credentials")]
    pub storage_credentials: Vec<RestStorageCredential>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RestCreateTableResponse {
    #[serde(rename = "metadata-location")]
    pub metadata_location: Option<String>,
    pub metadata: serde_json::Value,
    pub config: BTreeMap<String, String>,
    #[serde(rename = "storage-credentials")]
    pub storage_credentials: Vec<RestStorageCredential>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RestLoadCredentialsResponse {
    pub config: BTreeMap<String, String>,
    #[serde(rename = "storage-credentials")]
    pub storage_credentials: Vec<RestStorageCredential>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RestCommitTableResponse {
    #[serde(rename = "metadata-location")]
    pub metadata_location: String,
    pub metadata: serde_json::Value,
    #[serde(rename = "version-token")]
    pub version_token: String,
    pub generation: u64,
    #[serde(rename = "commit-id")]
    pub commit_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestPageToken {
    pub version: u8,
    pub context: String,
    pub cursor: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestPagination {
    Unpaginated,
    Paginated {
        cursor: Option<String>,
        limit: NonZeroUsize,
        context: String,
    },
}

impl RestPagination {
    pub fn page_request(&self) -> Option<(Option<&str>, NonZeroUsize)> {
        match self {
            Self::Unpaginated => None,
            Self::Paginated { cursor, limit, .. } => Some((cursor.as_deref(), *limit)),
        }
    }

    pub fn next_page_token(&self, cursor: Option<String>) -> Result<Option<String>, IcebergProtocolError> {
        match (self, cursor) {
            (Self::Unpaginated, _) | (_, None) => Ok(None),
            (Self::Paginated { context, .. }, Some(cursor)) => encode_rest_page_token(&cursor, context).map(Some),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestPageContext<'a> {
    pub resource: &'static str,
    pub warehouse: &'a str,
    pub namespace: Option<&'a str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestTableSnapshotSelection {
    All,
    Refs,
}

pub fn exists_status(exists: bool) -> StatusCode {
    if exists {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

pub fn requests_vended_credentials(headers: &HeaderMap) -> bool {
    headers
        .get_all(ICEBERG_ACCESS_DELEGATION_HEADER)
        .iter()
        .flat_map(|value| value.as_bytes().split(|byte| *byte == b','))
        .map(|token| token.trim_ascii())
        .any(|token| token == ICEBERG_VENDED_CREDENTIALS_DELEGATION)
}

pub fn table_credential_vending_enabled() -> bool {
    std::env::var(ENV_TABLE_CATALOG_CREDENTIAL_VENDING)
        .ok()
        .map(|value| matches!(value.to_ascii_lowercase().as_str(), "1" | "true" | "on" | "enabled"))
        .unwrap_or(false)
}

pub fn table_credential_ttl_seconds() -> i64 {
    std::env::var(ENV_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS)
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
        .map(|seconds| seconds.clamp(MIN_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS, MAX_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS))
        .unwrap_or(DEFAULT_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS)
}

pub fn payload_contains_sensitive_storage_credentials(body: &serde_json::Value) -> bool {
    body.get("storage-credentials")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|items| !items.is_empty())
}

pub fn reconcile_header_and_body_idempotency_key(
    header_key: Option<&str>,
    body_key: &mut Option<String>,
    raw_body: Option<&mut serde_json::Value>,
) -> Result<(), IcebergProtocolError> {
    let Some(header_key) = header_key else {
        return Ok(());
    };
    if let Some(existing_body_key) = body_key.as_deref()
        && !existing_body_key.eq_ignore_ascii_case(header_key)
    {
        return Err(IcebergProtocolError::bad_request(
            "Idempotency-Key header does not match request body idempotency-key",
        ));
    }
    *body_key = Some(header_key.to_string());
    if let Some(serde_json::Value::Object(object)) = raw_body {
        object.remove("idempotency-key");
        object.remove("idempotencyKey");
    }
    Ok(())
}

pub fn validate_rest_commit_request_shape(
    value: &serde_json::Value,
    require_requirements: bool,
    require_updates: bool,
) -> Result<(), String> {
    let object = value
        .as_object()
        .ok_or_else(|| "commit request must be a JSON object".to_owned())?;
    if object.get("new-metadata-location").is_some_and(serde_json::Value::is_string) {
        for field in ["requirements", "updates"] {
            if object
                .get(field)
                .and_then(serde_json::Value::as_array)
                .is_some_and(|values| !values.is_empty())
            {
                return Err(format!("legacy metadata pointer commit must not include standard {field}"));
            }
        }
        return Ok(());
    }
    if require_requirements && !object.contains_key("requirements") {
        return Err("commit request requires requirements".to_owned());
    }
    if require_updates && !object.contains_key("updates") {
        return Err("commit request requires updates".to_owned());
    }
    Ok(())
}

/// Decodes a REST `{namespace}` path segment into its ordered namespace segments, supporting
/// standard `%1F` unit-separator encoding as well as the legacy dotted fallback.
pub fn decode_namespace_path_segments(value: &str) -> Result<Vec<String>, &'static str> {
    let legacy_dotted = value.contains('.')
        && !value.contains(REST_NAMESPACE_SEPARATOR)
        && !value.contains(REST_NAMESPACE_SEPARATOR_URL_ENCODED)
        && !value.contains("%1f");
    // RUSTFS_COMPAT_TODO(table-catalog-dotted-namespace): Remove after the minimum supported release
    // advertises %1F; until then, keep dotted paths for clients using the legacy namespace contract.
    if legacy_dotted {
        value
            .split('.')
            .map(|segment| {
                percent_decode_str(segment)
                    .decode_utf8()
                    .map(|decoded| decoded.into_owned())
                    .map_err(|_| "namespace path must be valid UTF-8")
            })
            .collect()
    } else {
        let decoded = percent_decode_str(value)
            .decode_utf8()
            .map_err(|_| "namespace path must be valid UTF-8")?;
        Ok(decoded.split(REST_NAMESPACE_SEPARATOR).map(str::to_string).collect())
    }
}

/// Parses the optional `parent` namespace filter query parameter (`?parent=a%1Fb`).
pub fn parse_parent_namespace_query(uri: &http::Uri) -> Result<Option<Vec<String>>, IcebergProtocolError> {
    let mut parent = None;
    let mut parent_seen = false;
    if let Some(query) = uri.query() {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            if key != "parent" {
                continue;
            }
            if parent_seen {
                return Err(IcebergProtocolError::bad_request("parent query parameter must not be repeated"));
            }
            parent_seen = true;
            if !value.is_empty() {
                parent = Some(value.split(REST_NAMESPACE_SEPARATOR).map(str::to_string).collect());
            }
        }
    }
    Ok(parent)
}

pub fn parse_boolean_query(uri: &http::Uri, parameter: &str) -> Result<bool, IcebergProtocolError> {
    let mut requested = None;
    if let Some(query) = uri.query() {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            if key != parameter {
                continue;
            }
            if requested.is_some() {
                return Err(IcebergProtocolError::bad_request(format!(
                    "{parameter} query parameter must not be repeated"
                )));
            }
            let parsed = if value.eq_ignore_ascii_case("true") {
                true
            } else if value.eq_ignore_ascii_case("false") {
                false
            } else {
                return Err(IcebergProtocolError::bad_request(format!(
                    "{parameter} query parameter must be true or false"
                )));
            };
            requested = Some(parsed);
        }
    }
    Ok(requested.unwrap_or(false))
}

pub fn parse_purge_requested_query(uri: &http::Uri) -> Result<bool, IcebergProtocolError> {
    parse_boolean_query(uri, "purgeRequested")
}

pub fn parse_snapshot_selection_query(uri: &http::Uri) -> Result<RestTableSnapshotSelection, IcebergProtocolError> {
    let mut selection = None;
    if let Some(query) = uri.query() {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            if key != "snapshots" {
                continue;
            }
            if selection.is_some() {
                return Err(IcebergProtocolError::bad_request(
                    "snapshots query parameter must not be repeated",
                ));
            }
            selection = Some(match value.as_ref() {
                "all" => RestTableSnapshotSelection::All,
                "refs" => RestTableSnapshotSelection::Refs,
                _ => {
                    return Err(IcebergProtocolError::bad_request(
                        "snapshots query parameter must be all or refs",
                    ));
                }
            });
        }
    }
    Ok(selection.unwrap_or(RestTableSnapshotSelection::All))
}

pub fn apply_rest_table_snapshot_selection(metadata: &mut serde_json::Value, selection: RestTableSnapshotSelection) {
    if selection == RestTableSnapshotSelection::All {
        return;
    }
    let mut referenced_snapshot_ids = metadata
        .get("refs")
        .and_then(serde_json::Value::as_object)
        .into_iter()
        .flat_map(|refs| refs.values())
        .filter_map(|reference| reference.get("snapshot-id").and_then(serde_json::Value::as_i64))
        .collect::<BTreeSet<_>>();
    if let Some(current_snapshot_id) = metadata
        .get("current-snapshot-id")
        .and_then(serde_json::Value::as_i64)
        .filter(|snapshot_id| *snapshot_id != -1)
    {
        referenced_snapshot_ids.insert(current_snapshot_id);
    }
    if let Some(snapshots) = metadata.get_mut("snapshots").and_then(serde_json::Value::as_array_mut) {
        snapshots.retain(|snapshot| {
            snapshot
                .get("snapshot-id")
                .and_then(serde_json::Value::as_i64)
                .is_some_and(|snapshot_id| referenced_snapshot_ids.contains(&snapshot_id))
        });
    }
}

pub fn rest_pagination_from_query(uri: &http::Uri, context: RestPageContext<'_>) -> Result<RestPagination, IcebergProtocolError> {
    let mut page_token = None;
    let mut page_token_seen = false;
    let mut page_size = None;

    if let Some(query) = uri.query() {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            match key.as_ref() {
                REST_PAGE_TOKEN_QUERY_PARAMETER => {
                    if page_token_seen {
                        return Err(IcebergProtocolError::bad_request(
                            "pageToken query parameter must not be repeated",
                        ));
                    }
                    page_token_seen = true;
                    page_token = Some(value.into_owned());
                }
                REST_PAGE_SIZE_QUERY_PARAMETER => {
                    if page_size.is_some() {
                        return Err(IcebergProtocolError::bad_request(
                            "pageSize query parameter must not be repeated",
                        ));
                    }
                    let value = value
                        .parse::<usize>()
                        .map_err(|_| IcebergProtocolError::bad_request("pageSize query parameter must be a positive integer"))?;
                    if value == 0 {
                        return Err(IcebergProtocolError::bad_request(
                            "pageSize query parameter must be greater than zero",
                        ));
                    }
                    page_size = Some(value.min(REST_MAX_PAGE_SIZE));
                }
                _ => {}
            }
        }
    }

    if !page_token_seen && page_size.is_none() {
        return Ok(RestPagination::Unpaginated);
    }

    let context = rest_page_context_fingerprint(context);
    let cursor = match page_token.as_deref() {
        None | Some("") => None,
        Some(encoded) => Some(decode_rest_page_token(encoded, &context)?),
    };
    let limit = NonZeroUsize::new(page_size.unwrap_or(REST_DEFAULT_PAGE_SIZE))
        .ok_or_else(|| IcebergProtocolError::rest_internal("REST page size must be greater than zero"))?;
    Ok(RestPagination::Paginated { cursor, limit, context })
}

pub fn rest_page_context_fingerprint(context: RestPageContext<'_>) -> String {
    let mut data =
        Vec::with_capacity(context.resource.len() + context.warehouse.len() + context.namespace.map_or(0, str::len) + 2);
    data.extend_from_slice(context.resource.as_bytes());
    data.push(0);
    data.extend_from_slice(context.warehouse.as_bytes());
    data.push(0);
    if let Some(namespace) = context.namespace {
        data.extend_from_slice(namespace.as_bytes());
    }
    let digest = Sha256::digest(&data);
    hex_simd::encode_to_string(digest, hex_simd::AsciiCase::Lower)
}

pub fn decode_rest_page_token(encoded: &str, expected_context: &str) -> Result<String, IcebergProtocolError> {
    if encoded.len() > REST_PAGE_TOKEN_MAX_LENGTH {
        return Err(IcebergProtocolError::bad_request("pageToken query parameter is too large"));
    }
    let data = base64_simd::URL_SAFE_NO_PAD
        .decode_to_vec(encoded.as_bytes())
        .map_err(|_| IcebergProtocolError::bad_request("pageToken query parameter is malformed"))?;
    let token = serde_json::from_slice::<RestPageToken>(&data)
        .map_err(|_| IcebergProtocolError::bad_request("pageToken query parameter is malformed"))?;
    if token.version != REST_PAGE_TOKEN_VERSION || token.context != expected_context || token.cursor.is_empty() {
        return Err(IcebergProtocolError::bad_request(
            "pageToken query parameter does not match this list operation",
        ));
    }
    Ok(token.cursor)
}

pub fn encode_rest_page_token(cursor: &str, context: &str) -> Result<String, IcebergProtocolError> {
    let token = RestPageToken {
        version: REST_PAGE_TOKEN_VERSION,
        context: context.to_string(),
        cursor: cursor.to_string(),
    };
    let data = serde_json::to_vec(&token)
        .map_err(|err| IcebergProtocolError::rest_internal(format!("failed to serialize REST page token: {err}")))?;
    let encoded = base64_simd::URL_SAFE_NO_PAD.encode_to_string(&data);
    if encoded.len() > REST_PAGE_TOKEN_MAX_LENGTH {
        return Err(IcebergProtocolError::rest_internal("REST page token exceeds the supported size"));
    }
    Ok(encoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn namespace_path_codec_decodes_percent_1f_and_legacy_dotted_forms() {
        assert_eq!(
            decode_namespace_path_segments("sales%1Fap-east%1Fq1").expect("valid %1F"),
            vec!["sales", "ap-east", "q1"]
        );
        assert_eq!(
            decode_namespace_path_segments("sales%1fdept.one").expect("%1f wins over literal dot"),
            vec!["sales", "dept.one"]
        );
        assert_eq!(
            decode_namespace_path_segments("sales.q1").expect("legacy dotted"),
            vec!["sales", "q1"]
        );
    }

    #[test]
    fn page_token_round_trips_and_rejects_mismatched_context() {
        let ctx = RestPageContext {
            resource: TABLE_CATALOG_TABLE_RESOURCE_ROOT,
            warehouse: "warehouse",
            namespace: Some("analytics"),
        };
        let uri: http::Uri = "/iceberg/v1/warehouse/namespaces/analytics/tables?pageSize=25"
            .parse()
            .expect("uri");
        let pagination = rest_pagination_from_query(&uri, ctx).expect("pagination");
        assert_eq!(pagination.page_request(), Some((None, NonZeroUsize::new(25).unwrap())));
        let next = pagination
            .next_page_token(Some("events".to_owned()))
            .expect("encode")
            .expect("token");

        let next_uri: http::Uri = format!("/iceberg/v1/warehouse/namespaces/analytics/tables?pageToken={next}")
            .parse()
            .expect("next uri");
        let resumed = rest_pagination_from_query(&next_uri, ctx).expect("resume");
        assert_eq!(
            resumed.page_request(),
            Some((Some("events"), NonZeroUsize::new(REST_DEFAULT_PAGE_SIZE).unwrap()))
        );

        let wrong_ctx = RestPageContext {
            resource: TABLE_CATALOG_VIEW_RESOURCE_ROOT,
            warehouse: "warehouse",
            namespace: Some("analytics"),
        };
        let err = rest_pagination_from_query(&next_uri, wrong_ctx).expect_err("wrong context must fail");
        assert_eq!(err.error_type, ICEBERG_ERROR_BAD_REQUEST);
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn access_delegation_header_recognises_vended_credentials_in_csv() {
        let mut headers = HeaderMap::new();
        assert!(!requests_vended_credentials(&headers));
        headers.append(
            ICEBERG_ACCESS_DELEGATION_HEADER,
            "remote-signing, vended-credentials".parse().unwrap(),
        );
        assert!(requests_vended_credentials(&headers));
    }

    #[test]
    fn storage_credential_debug_redacts_secrets() {
        let cred = RestStorageCredential {
            prefix: "s3://warehouse/tables/t1/".to_owned(),
            config: BTreeMap::from([(S3_SECRET_ACCESS_KEY_CONFIG_KEY.to_owned(), "super-secret-value".to_owned())]),
        };
        let formatted = format!("{cred:?}");
        assert!(!formatted.contains("super-secret-value"), "{formatted}");
        assert!(formatted.contains("[REDACTED]"), "{formatted}");
    }

    #[test]
    fn snapshot_selection_filters_unreferenced_snapshots_when_refs_selected() {
        let mut metadata = serde_json::json!({
            "current-snapshot-id": 20,
            "refs": {
                "main": { "snapshot-id": 20, "type": "branch" },
                "tag1": { "snapshot-id": 10, "type": "tag" }
            },
            "snapshots": [
                { "snapshot-id": 10 },
                { "snapshot-id": 15 },
                { "snapshot-id": 20 }
            ]
        });
        apply_rest_table_snapshot_selection(&mut metadata, RestTableSnapshotSelection::Refs);
        let ids: Vec<i64> = metadata["snapshots"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["snapshot-id"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, vec![10, 20]);
    }

    #[test]
    fn error_envelope_renders_standard_iceberg_json() {
        let err = IcebergProtocolError::new(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found");
        let json = serde_json::to_value(err.to_envelope()).expect("json");
        assert_eq!(
            json,
            serde_json::json!({
                "error": {
                    "message": "table not found",
                    "type": "NoSuchTableException",
                    "code": 404
                }
            })
        );
    }
}
