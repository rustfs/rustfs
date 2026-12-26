// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! STS temporary storage credential minting and scoped IAM session-policy generation for Iceberg tables.

use super::*;
use rustfs_s3_types::s3_error;

#[derive(Debug, Clone)]
pub(crate) struct TableCredentialScope {
    pub(crate) warehouse_scope_prefix: String,
    pub(crate) warehouse_object_prefix: String,
    pub(crate) metadata_scope_prefix: String,
    pub(crate) metadata_object: String,
}

#[derive(Debug, Clone)]
pub(crate) struct TableCredentialIssueRequest<'a> {
    pub(crate) entry: &'a crate::table_catalog::TableEntry,
    pub(crate) principal: Option<&'a rustfs_credentials::Credentials>,
    pub(crate) scope_prefix: String,
    pub(crate) object_prefix: String,
    pub(crate) metadata_object: String,
}

#[derive(Clone)]
pub(crate) struct IssuedTableCredentials {
    pub(crate) access_key_id: String,
    pub(crate) secret_access_key: String,
    pub(crate) session_token: String,
    pub(crate) expiration: OffsetDateTime,
}

impl std::fmt::Debug for IssuedTableCredentials {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IssuedTableCredentials")
            .field("access_key_id", &"[REDACTED]")
            .field("secret_access_key", &"[REDACTED]")
            .field("session_token", &"[REDACTED]")
            .field("expiration", &self.expiration)
            .finish()
    }
}

#[async_trait::async_trait]
pub(crate) trait TableCredentialIssuer: Sync {
    fn enabled(&self) -> bool {
        true
    }

    async fn issue_table_credentials(&self, request: TableCredentialIssueRequest<'_>)
    -> S3Result<Option<IssuedTableCredentials>>;
}

#[cfg(test)]
pub(crate) struct DisabledTableCredentialIssuer;

#[cfg(test)]
#[async_trait::async_trait]
impl TableCredentialIssuer for DisabledTableCredentialIssuer {
    fn enabled(&self) -> bool {
        false
    }

    async fn issue_table_credentials(
        &self,
        _request: TableCredentialIssueRequest<'_>,
    ) -> S3Result<Option<IssuedTableCredentials>> {
        Ok(None)
    }
}

pub(crate) struct IamTableCredentialIssuer {
    pub(crate) enabled: bool,
    pub(crate) ttl_seconds: i64,
    pub(crate) iam_store: Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>,
    pub(crate) token_signing_key: Option<String>,
}

impl IamTableCredentialIssuer {
    pub(crate) fn from_envelope(envelope: &RequestEnvelope) -> S3Result<Self> {
        let context = runtime_sources::app_context_from_envelope(envelope)
            .ok_or_else(|| table_catalog_internal_error("request application context is not initialized"))?;
        let iam = context.iam();
        if !iam.is_ready() {
            return Err(table_catalog_internal_error("iam not init"));
        }
        let token_signing_key = context.action_credentials().get().map(|credentials| credentials.secret_key);
        Ok(Self {
            enabled: table_credential_vending_enabled(),
            ttl_seconds: table_credential_ttl_seconds(),
            iam_store: iam.handle(),
            token_signing_key,
        })
    }
}

#[async_trait::async_trait]
impl TableCredentialIssuer for IamTableCredentialIssuer {
    fn enabled(&self) -> bool {
        self.enabled
    }

    async fn issue_table_credentials(
        &self,
        request: TableCredentialIssueRequest<'_>,
    ) -> S3Result<Option<IssuedTableCredentials>> {
        if !self.enabled {
            return Ok(None);
        }

        let Some(principal) = request.principal else {
            return Err(s3_error!(InvalidRequest, "authentication required for table credentials"));
        };
        if principal.is_temp() || principal.is_service_account() {
            return Err(s3_error!(
                AccessDenied,
                "table credential vending does not allow chained temporary credentials"
            ));
        }

        let policy = table_credential_session_policy(request.entry, &request.object_prefix, &request.metadata_object)?;
        let policy_buf = serde_json::to_vec(&policy)
            .map_err(|err| s3_error!(InternalError, "failed to serialize table credential session policy: {}", err))?;
        let expiration = OffsetDateTime::now_utc().saturating_add(Duration::seconds(self.ttl_seconds));
        let mut claims: HashMap<String, serde_json::Value> = principal.claims.clone().unwrap_or_default();
        claims.insert(
            "exp".to_string(),
            serde_json::Value::Number(serde_json::Number::from(expiration.unix_timestamp())),
        );
        claims.insert("parent".to_string(), serde_json::Value::String(principal.access_key.clone()));
        claims.insert(
            SESSION_POLICY_NAME.to_string(),
            serde_json::Value::String(base64_simd::URL_SAFE_NO_PAD.encode_to_string(&policy_buf)),
        );
        claims.insert(
            "rustfs:table-bucket".to_string(),
            serde_json::Value::String(request.entry.table_bucket.clone()),
        );
        claims.insert("rustfs:table-id".to_string(), serde_json::Value::String(request.entry.table_id.clone()));
        claims.insert(
            "rustfs:credential-scope-prefix".to_string(),
            serde_json::Value::String(request.scope_prefix.clone()),
        );

        let secret = self
            .token_signing_key
            .as_deref()
            .ok_or_else(|| table_catalog_internal_error("token signing key not initialized"))?;
        let mut credential = get_new_credentials_with_metadata(&claims, secret)
            .map_err(|err| s3_error!(InternalError, "failed to generate table credentials: {}", err))?;
        bind_table_credential_parent(&mut credential, principal);

        self.iam_store
            .set_temp_user_from_parent(&credential, principal)
            .await
            .map_err(|_| s3_error!(InternalError, "failed to store table credentials"))?;

        Ok(Some(IssuedTableCredentials {
            access_key_id: credential.access_key,
            secret_access_key: credential.secret_key,
            session_token: credential.session_token,
            expiration,
        }))
    }
}

pub(crate) fn bind_table_credential_parent(
    credential: &mut rustfs_credentials::Credentials,
    principal: &rustfs_credentials::Credentials,
) {
    credential.parent_user = principal.access_key.clone();
}

pub(crate) fn table_credential_scope(
    entry: &crate::table_catalog::TableEntry,
    metadata: &serde_json::Value,
) -> S3Result<TableCredentialScope> {
    let location = entry
        .warehouse_location
        .strip_prefix("s3://")
        .ok_or_else(|| s3_error!(InvalidRequest, "table warehouse location must be an s3 URI"))?;
    let (bucket, object_prefix) = location
        .split_once('/')
        .ok_or_else(|| s3_error!(InvalidRequest, "table warehouse location must include an object prefix"))?;
    if bucket != entry.table_bucket {
        return Err(s3_error!(InvalidRequest, "table warehouse location must be inside the table bucket"));
    }
    let object_prefix = normalize_table_credential_object_prefix(object_prefix)?;
    validate_persisted_table_metadata_location(entry, &entry.metadata_location)?;
    // Rename preserves the metadata pointer; ownership follows its UUID and warehouse, not its old path identifier.
    validate_persisted_table_metadata(entry, metadata, true)?;
    let metadata_object =
        crate::table_catalog::table_catalog_object_key_from_location(&entry.table_bucket, &entry.metadata_location)
            .ok_or_else(|| persisted_metadata_error("table"))?;
    crate::table_catalog::Namespace::parse(&entry.namespace).map_err(|_| persisted_metadata_error("table"))?;
    crate::table_catalog::IdentifierSegment::parse(entry.table.clone()).map_err(|_| persisted_metadata_error("table"))?;
    let metadata_scope_prefix = table_metadata_location_for_client(&entry.table_bucket, &entry.metadata_location);
    Ok(TableCredentialScope {
        warehouse_scope_prefix: format!("s3://{bucket}/{object_prefix}"),
        warehouse_object_prefix: object_prefix,
        metadata_scope_prefix,
        metadata_object,
    })
}

pub(crate) fn normalize_table_credential_object_prefix(object_prefix: &str) -> S3Result<String> {
    let object_prefix = object_prefix.strip_suffix('/').unwrap_or(object_prefix);
    if object_prefix.is_empty() {
        return Err(s3_error!(InvalidRequest, "table credential scope prefix is empty"));
    }
    if crate::table_catalog::is_reserved_table_object_key(object_prefix) {
        return Err(S3Error::from(ApiError::invalid_request(
            "table credential scope overlaps the reserved table catalog prefix",
        )));
    }
    if object_prefix.contains('\\') {
        return Err(s3_error!(
            InvalidRequest,
            "table credential scope prefix contains an invalid path separator"
        ));
    }
    if object_prefix.contains(['*', '?', '[', ']']) {
        return Err(s3_error!(
            InvalidRequest,
            "table credential scope prefix cannot contain wildcard characters"
        ));
    }
    if object_prefix
        .split('/')
        .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return Err(s3_error!(
            InvalidRequest,
            "table credential scope prefix contains an invalid path segment"
        ));
    }

    let mut normalized = object_prefix.to_string();
    normalized.push('/');
    Ok(normalized)
}

pub(crate) fn table_credential_catalog_resource(entry: &crate::table_catalog::TableEntry) -> S3Result<String> {
    let namespace = crate::table_catalog::Namespace::parse(&entry.namespace)
        .map_err(|err| s3_error!(InvalidRequest, "invalid table credential namespace: {}", err))?;
    let table = crate::table_catalog::IdentifierSegment::parse(&entry.table)
        .map_err(|err| s3_error!(InvalidRequest, "invalid table credential table name: {}", err))?;
    Ok(format!("namespaces/{}/tables/{}", namespace.storage_id(), table.as_str()))
}

pub(crate) fn table_credential_session_policy(
    entry: &crate::table_catalog::TableEntry,
    object_prefix: &str,
    metadata_object: &str,
) -> S3Result<Policy> {
    let bucket = &entry.table_bucket;
    let object_prefix = normalize_table_credential_object_prefix(object_prefix)?;
    validate_persisted_table_metadata_location(entry, metadata_object)?;
    let metadata_object = crate::table_catalog::table_catalog_object_key_from_location(bucket, metadata_object)
        .ok_or_else(|| persisted_metadata_error("table"))?;
    let catalog_resource = table_credential_catalog_resource(entry)?;
    let policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": [
                    "s3:GetObject",
                    "s3:PutObject",
                    "s3:DeleteObject",
                    "s3:AbortMultipartUpload",
                    "s3:ListMultipartUploadParts"
                ],
                "Resource": [
                    format!("arn:aws:s3:::{bucket}/{object_prefix}*")
                ]
            },
            {
                "Effect": "Allow",
                "Action": [
                    "s3:GetObject"
                ],
                "Resource": [
                    format!("arn:aws:s3:::{bucket}/{metadata_object}")
                ]
            },
            {
                "Effect": "Allow",
                "Action": [
                    "s3:GetBucketLocation"
                ],
                "Resource": [
                    format!("arn:aws:s3:::{bucket}")
                ]
            },
            {
                "Effect": "Allow",
                "Action": [
                    "admin:GetTableMetadata",
                    "admin:SetTableMetadata"
                ],
                "Resource": [
                    format!("arn:aws:s3:::{bucket}/{catalog_resource}")
                ]
            }
        ]
    });
    let data = serde_json::to_vec(&policy)
        .map_err(|err| s3_error!(InternalError, "failed to serialize table credential policy: {}", err))?;
    Policy::parse_config(&data).map_err(|err| s3_error!(InvalidRequest, "invalid table credential policy: {}", err))
}

pub(crate) fn storage_credential_config(scope_prefix: &str, issued: &IssuedTableCredentials) -> BTreeMap<String, String> {
    let mut config = BTreeMap::new();
    config.insert(S3_ACCESS_KEY_ID_CONFIG_KEY.to_string(), issued.access_key_id.clone());
    config.insert(S3_SECRET_ACCESS_KEY_CONFIG_KEY.to_string(), issued.secret_access_key.clone());
    config.insert(S3_SESSION_TOKEN_CONFIG_KEY.to_string(), issued.session_token.clone());
    config.insert(CREDENTIAL_VENDING_CONFIG_KEY.to_string(), CREDENTIAL_VENDING_SUPPORTED.to_string());
    config.insert(CREDENTIAL_MODE_CONFIG_KEY.to_string(), CREDENTIAL_MODE_CATALOG_VENDED.to_string());
    config.insert(CREDENTIAL_SCOPE_CONFIG_KEY.to_string(), CREDENTIAL_SCOPE_TABLE_PREFIX.to_string());
    config.insert(CREDENTIAL_SCOPE_PREFIX_CONFIG_KEY.to_string(), scope_prefix.to_string());
    config.insert(
        CREDENTIAL_EXPIRATION_CONFIG_KEY.to_string(),
        issued.expiration.unix_timestamp().to_string(),
    );
    config
}

pub(crate) fn storage_credentials_from_issued(
    scope: TableCredentialScope,
    issued: IssuedTableCredentials,
) -> Vec<RestStorageCredential> {
    let warehouse_config = storage_credential_config(&scope.warehouse_scope_prefix, &issued);
    let metadata_config = storage_credential_config(&scope.metadata_scope_prefix, &issued);
    vec![
        RestStorageCredential {
            prefix: scope.warehouse_scope_prefix,
            config: warehouse_config,
        },
        RestStorageCredential {
            prefix: scope.metadata_scope_prefix,
            config: metadata_config,
        },
    ]
}

pub(crate) fn table_metadata_location_for_client(table_bucket: &str, metadata_location: &str) -> String {
    if crate::table_catalog::is_reserved_table_object_key(metadata_location) {
        format!("s3://{table_bucket}/{metadata_location}")
    } else {
        metadata_location.to_string()
    }
}

pub(crate) fn table_metadata_location_for_catalog(table_bucket: &str, metadata_location: &str) -> S3Result<String> {
    crate::table_catalog::table_catalog_object_key_from_location(table_bucket, metadata_location)
        .ok_or_else(|| s3_error!(InvalidRequest, "metadata location must be inside the table bucket"))
}

pub(crate) fn table_metadata_for_client(table_bucket: &str, mut metadata: serde_json::Value) -> serde_json::Value {
    if let Some(metadata_log) = metadata.get_mut("metadata-log").and_then(serde_json::Value::as_array_mut) {
        for entry in metadata_log {
            let Some(metadata_file) = entry.get_mut("metadata-file") else {
                continue;
            };
            let Some(metadata_location) = metadata_file.as_str() else {
                continue;
            };
            if crate::table_catalog::is_reserved_table_object_key(metadata_location) {
                *metadata_file = serde_json::Value::String(table_metadata_location_for_client(table_bucket, metadata_location));
            }
        }
    }

    metadata
}

pub(crate) fn load_table_response_from_entry(
    entry: crate::table_catalog::TableEntry,
    metadata: serde_json::Value,
) -> RestLoadTableResponse {
    let mut config = BTreeMap::new();
    let warehouse_location = entry.warehouse_location.clone();
    let metadata_location = table_metadata_location_for_client(&entry.table_bucket, &entry.metadata_location);
    let metadata = table_metadata_for_client(&entry.table_bucket, metadata);
    config.insert("warehouse-location".to_string(), warehouse_location.clone());
    config.insert(CREDENTIAL_VENDING_CONFIG_KEY.to_string(), CREDENTIAL_VENDING_UNSUPPORTED.to_string());
    config.insert(
        CREDENTIAL_VENDING_REASON_CONFIG_KEY.to_string(),
        CREDENTIAL_VENDING_UNSUPPORTED_REASON.to_string(),
    );
    config.insert(CREDENTIAL_SCOPE_CONFIG_KEY.to_string(), CREDENTIAL_SCOPE_TABLE_PREFIX.to_string());
    config.insert(CREDENTIAL_SCOPE_PREFIX_CONFIG_KEY.to_string(), warehouse_location);
    config.insert(CREDENTIAL_MODE_CONFIG_KEY.to_string(), CREDENTIAL_MODE_CLIENT_PROVIDED.to_string());

    RestLoadTableResponse {
        metadata_location,
        metadata,
        config,
        storage_credentials: Vec::new(),
    }
}

pub(crate) fn create_table_response_from_entry(
    entry: crate::table_catalog::TableEntry,
    metadata: serde_json::Value,
    staged: bool,
) -> RestCreateTableResponse {
    let RestLoadTableResponse {
        metadata_location,
        metadata,
        config,
        storage_credentials,
    } = load_table_response_from_entry(entry, metadata);
    RestCreateTableResponse {
        metadata_location: (!staged).then_some(metadata_location),
        metadata,
        config,
        storage_credentials,
    }
}

pub(crate) fn load_view_response_from_entry(
    entry: crate::table_catalog::ViewEntry,
    metadata: serde_json::Value,
) -> RestLoadViewResponse {
    let mut config = BTreeMap::new();
    let warehouse_location = entry.warehouse_location.clone();
    let metadata_location = table_metadata_location_for_client(&entry.table_bucket, &entry.metadata_location);
    let metadata = table_metadata_for_client(&entry.table_bucket, metadata);
    config.insert("warehouse-location".to_string(), warehouse_location.clone());
    config.insert(CREDENTIAL_SCOPE_CONFIG_KEY.to_string(), CREDENTIAL_SCOPE_TABLE_PREFIX.to_string());
    config.insert(CREDENTIAL_SCOPE_PREFIX_CONFIG_KEY.to_string(), warehouse_location);
    config.insert(CREDENTIAL_MODE_CONFIG_KEY.to_string(), CREDENTIAL_MODE_CLIENT_PROVIDED.to_string());

    RestLoadViewResponse {
        metadata_location,
        metadata,
        config,
    }
}

pub(crate) fn load_credentials_response_config(vending: &str, mode: &str, reason: Option<&str>) -> BTreeMap<String, String> {
    let mut config = BTreeMap::new();
    config.insert(CREDENTIAL_VENDING_CONFIG_KEY.to_string(), vending.to_string());
    config.insert(CREDENTIAL_MODE_CONFIG_KEY.to_string(), mode.to_string());
    if let Some(reason) = reason {
        config.insert(CREDENTIAL_VENDING_REASON_CONFIG_KEY.to_string(), reason.to_string());
    }
    config
}

pub(crate) fn client_provided_credentials_response(reason: &str) -> RestLoadCredentialsResponse {
    RestLoadCredentialsResponse {
        config: load_credentials_response_config(CREDENTIAL_VENDING_UNSUPPORTED, CREDENTIAL_MODE_CLIENT_PROVIDED, Some(reason)),
        storage_credentials: Vec::new(),
    }
}

pub(crate) fn add_table_credential_scope_config(config: &mut BTreeMap<String, String>, scope_prefix: &str) {
    config.insert(CREDENTIAL_SCOPE_CONFIG_KEY.to_string(), CREDENTIAL_SCOPE_TABLE_PREFIX.to_string());
    config.insert(CREDENTIAL_SCOPE_PREFIX_CONFIG_KEY.to_string(), scope_prefix.to_string());
}

pub(crate) fn load_credentials_response_from_entry<'a>(
    entry: &'a crate::table_catalog::TableEntry,
    metadata: &'a serde_json::Value,
    issuer: &'a dyn TableCredentialIssuer,
    principal: Option<&'a rustfs_credentials::Credentials>,
) -> BoxFuture<'a, S3Result<RestLoadCredentialsResponse>> {
    Box::pin(async move {
        if !issuer.enabled() {
            return Ok(client_provided_credentials_response(CREDENTIAL_VENDING_DISABLED_REASON));
        }
        let scope = table_credential_scope(entry, metadata)?;
        let request = TableCredentialIssueRequest {
            entry,
            principal,
            scope_prefix: scope.warehouse_scope_prefix.clone(),
            object_prefix: scope.warehouse_object_prefix.clone(),
            metadata_object: scope.metadata_object.clone(),
        };
        let scope_prefix = scope.warehouse_scope_prefix.clone();
        let storage_credentials = match issuer.issue_table_credentials(request).await? {
            Some(issued) => storage_credentials_from_issued(scope, issued),
            None => {
                let mut config = load_credentials_response_config(
                    CREDENTIAL_VENDING_UNSUPPORTED,
                    CREDENTIAL_MODE_CLIENT_PROVIDED,
                    Some(CREDENTIAL_VENDING_UNSUPPORTED_REASON),
                );
                add_table_credential_scope_config(&mut config, &scope_prefix);
                return Ok(RestLoadCredentialsResponse {
                    config,
                    storage_credentials: Vec::new(),
                });
            }
        };
        let mut config = load_credentials_response_config(CREDENTIAL_VENDING_SUPPORTED, CREDENTIAL_MODE_CATALOG_VENDED, None);
        add_table_credential_scope_config(&mut config, &scope_prefix);
        Ok(RestLoadCredentialsResponse {
            config,
            storage_credentials,
        })
    })
}

pub(crate) fn apply_credentials_to_load_table_response(
    mut response: RestLoadTableResponse,
    credential_response: RestLoadCredentialsResponse,
) -> RestLoadTableResponse {
    response.config.remove(CREDENTIAL_VENDING_CONFIG_KEY);
    response.config.remove(CREDENTIAL_VENDING_REASON_CONFIG_KEY);
    response.config.remove(CREDENTIAL_MODE_CONFIG_KEY);
    response.config.extend(credential_response.config);
    response.storage_credentials = credential_response.storage_credentials;
    response
}

pub(crate) fn enrich_load_table_response_with_credentials<'a>(
    response: RestLoadTableResponse,
    entry: &'a crate::table_catalog::TableEntry,
    issuer: &'a dyn TableCredentialIssuer,
    principal: Option<&'a rustfs_credentials::Credentials>,
) -> BoxFuture<'a, S3Result<RestLoadTableResponse>> {
    Box::pin(async move {
        let credential_response = load_credentials_response_from_entry(entry, &response.metadata, issuer, principal).await?;
        Ok(apply_credentials_to_load_table_response(response, credential_response))
    })
}

pub(crate) fn commit_table_response_from_result(
    result: crate::table_catalog::TableCommitResult,
    metadata: serde_json::Value,
) -> RestCommitTableResponse {
    let metadata_location = table_metadata_location_for_client(&result.table.table_bucket, &result.table.metadata_location);
    let metadata = table_metadata_for_client(&result.table.table_bucket, metadata);
    RestCommitTableResponse {
        metadata_location,
        metadata,
        version_token: result.table.version_token,
        generation: result.table.generation,
        commit_id: result.commit_log.commit_id,
    }
}

pub(crate) fn table_metadata_location_response_from_entry(
    entry: crate::table_catalog::TableEntry,
) -> TableMetadataLocationResponse {
    let metadata_location = table_metadata_location_for_client(&entry.table_bucket, &entry.metadata_location);
    TableMetadataLocationResponse {
        metadata_location,
        version_token: entry.version_token,
        generation: entry.generation,
        warehouse_location: entry.warehouse_location,
    }
}

pub(crate) fn table_commit_request_from_rest_request(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    table: &str,
    request: RestCommitTableRequest,
) -> S3Result<crate::table_catalog::TableCommitRequest> {
    let expected_metadata_location = request
        .expected_metadata_location
        .ok_or_else(|| s3_error!(InvalidRequest, "legacy commit requires expected-metadata-location"))?;
    let new_metadata_location = request
        .new_metadata_location
        .ok_or_else(|| s3_error!(InvalidRequest, "legacy commit requires new-metadata-location"))?;
    Ok(crate::table_catalog::TableCommitRequest {
        request_fingerprint: None,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.to_string(),
        commit_id: request
            .commit_id
            .or_else(|| request.idempotency_key.clone())
            .unwrap_or_else(|| Uuid::new_v4().to_string()),
        idempotency_key: request.idempotency_key,
        operation: request.operation.unwrap_or_else(|| "commit".to_string()),
        expected_version_token: request
            .expected_version_token
            .ok_or_else(|| s3_error!(InvalidRequest, "legacy commit requires expected-version-token"))?,
        expected_metadata_location: table_metadata_location_for_catalog(bucket, &expected_metadata_location)?,
        new_metadata_location: table_metadata_location_for_catalog(bucket, &new_metadata_location)?,
        requirements: request.requirements,
        writer: request.writer,
    })
}

pub(crate) fn explicit_commit_request_fingerprint(request: &crate::table_catalog::TableCommitRequest) -> S3Result<String> {
    crate::table_catalog::canonical_json_sha256(&serde_json::json!({
        "kind": "explicit",
        "version": 1,
        "expected_version_token": request.expected_version_token,
        "expected_metadata_location": request.expected_metadata_location,
        "new_metadata_location": request.new_metadata_location,
        "operation": request.operation,
        "writer": request.writer,
        "requirements": request.requirements,
    }))
    .map_err(catalog_store_error)
}
