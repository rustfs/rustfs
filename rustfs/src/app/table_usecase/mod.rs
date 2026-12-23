// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Application-layer use cases, Iceberg metadata update engine, STS credential vending,
//! and commit publication fencing for S3 Tables and Apache Iceberg REST Catalog.

pub(crate) mod bucket_config;
pub(crate) mod control_plane;
pub(crate) mod credentials;
pub(crate) mod idempotency;
pub(crate) mod metadata_updates;
pub(crate) mod namespace;
pub(crate) mod publication;
pub(crate) mod table_ops;

#[cfg(test)]
pub(crate) mod tests;

pub(crate) use self::bucket_config::*;
pub(crate) use self::credentials::*;
pub(crate) use self::idempotency::*;
pub(crate) use self::metadata_updates::*;
pub(crate) use self::namespace::*;
pub(crate) use self::publication::*;
pub(crate) use self::table_ops::*;

pub(crate) use rustfs_s3tables_protocol::admin_ext::*;
pub(crate) use rustfs_s3tables_protocol::iceberg_rest::*;
// The S3Result-returning wrapper shadows the protocol crate's IcebergProtocolError form.
pub(crate) use self::idempotency::reconcile_header_and_body_idempotency_key;

use crate::app::runtime_sources;
use crate::app::storage_api::table_usecase::{ECStore, ReqInfo, check_valid_bucket_name_strict, table_catalog_path_hash};
use crate::app::{RequestEnvelope, authorize_owned_internal_object_request};
use crate::error::ApiError;
use crate::table_catalog::{
    CatalogBodyRevision, CatalogContentSha256, DEFAULT_WAREHOUSE_ID, IcebergGraphObjectIdentity, IcebergGraphObjectObservation,
    IcebergGraphObserverId, IcebergGraphPublication, IcebergGraphReadSet, IcebergTableCleanupExt, IcebergTableCompactionExt,
    IcebergTableMaintenanceExt, TableCatalogStore,
};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, future::BoxFuture, stream};
use http::{HeaderMap, StatusCode};
use metrics::{counter, histogram};
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_iam::sys::SESSION_POLICY_NAME;
use rustfs_policy::{
    auth::get_new_credentials_with_metadata,
    policy::{
        Policy,
        action::{Action, AdminAction, S3Action},
    },
};
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration as StdDuration, Instant};
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

pub(crate) const TABLE_CATALOG_REQUEST_BODY_TIMEOUT: StdDuration = StdDuration::from_secs(30);
pub(crate) const NAMESPACE_REQUEST_BODY_MAX_SIZE: usize = MAX_ADMIN_REQUEST_BODY_SIZE;
pub(crate) const NAMESPACE_REQUEST_BODY_TIMEOUT: StdDuration = StdDuration::from_secs(10);
pub(crate) const RENAME_TABLE_BODY_MAX_SIZE: usize = 16 * 1024;
pub(crate) const RENAME_TABLE_BODY_TIMEOUT: StdDuration = StdDuration::from_secs(10);
pub(crate) const TABLE_CATALOG_ADMIN_OPERATION_SLOW_LOG_THRESHOLD: StdDuration = StdDuration::from_secs(2);

pub(crate) fn table_catalog_internal_error(message: &'static str) -> S3Error {
    S3Error::with_message(S3ErrorCode::InternalError, message)
}

pub(crate) fn iceberg_protocol_to_s3_error(err: IcebergProtocolError) -> S3Error {
    iceberg_rest_error(err.error_type, err.status, err.message)
}

pub(crate) trait TableMaintenanceWorkerRunRequestExt {
    fn condition(&self) -> S3Result<Option<crate::table_catalog::TableMaintenanceWorkerCondition>>;
}

impl TableMaintenanceWorkerRunRequestExt for TableMaintenanceWorkerRunRequest {
    fn condition(&self) -> S3Result<Option<crate::table_catalog::TableMaintenanceWorkerCondition>> {
        match self.raw_condition() {
            Ok(None) => Ok(None),
            Ok(Some((expected_job_id, expected_attempt))) => Ok(Some(crate::table_catalog::TableMaintenanceWorkerCondition {
                expected_job_id,
                expected_attempt,
            })),
            Err(message) => Err(s3_error!(InvalidRequest, "{}", message)),
        }
    }
}

pub(crate) fn duration_millis_u64(duration: StdDuration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn table_catalog_admin_operation_result_label<T, E>(result: &Result<T, E>) -> &'static str {
    if result.is_ok() { "success" } else { "failure" }
}

pub(crate) fn record_table_catalog_admin_operation_result<T, E>(
    operation: &str,
    warehouse: &str,
    namespace: &str,
    table: &str,
    started: Instant,
    result: &Result<T, E>,
) {
    let elapsed = started.elapsed();
    let result_label = table_catalog_admin_operation_result_label(result);
    counter!(
        "rustfs_table_catalog_admin_operations_total",
        "operation" => operation.to_string(),
        "result" => result_label.to_string()
    )
    .increment(1);
    histogram!(
        "rustfs_table_catalog_admin_operation_duration_seconds",
        "operation" => operation.to_string(),
        "result" => result_label.to_string()
    )
    .record(elapsed.as_secs_f64());

    if result.is_err() {
        tracing::warn!(
            operation,
            warehouse,
            namespace,
            table,
            result = result_label,
            duration_ms = duration_millis_u64(elapsed),
            "table catalog admin operation failed"
        );
    } else if elapsed >= TABLE_CATALOG_ADMIN_OPERATION_SLOW_LOG_THRESHOLD {
        tracing::warn!(
            operation,
            warehouse,
            namespace,
            table,
            duration_ms = duration_millis_u64(elapsed),
            "slow table catalog admin operation"
        );
    }
}

#[derive(Debug, Clone)]
pub(crate) struct TableCatalogResource<'a> {
    pub(crate) warehouse: &'a str,
    pub(crate) namespace: Option<String>,
    pub(crate) table: Option<String>,
    pub(crate) view: Option<String>,
}

impl<'a> TableCatalogResource<'a> {
    pub(crate) fn warehouse(warehouse: &'a str) -> Self {
        Self {
            warehouse,
            namespace: None,
            table: None,
            view: None,
        }
    }

    pub(crate) fn namespace(warehouse: &'a str, namespace: &crate::table_catalog::Namespace) -> Self {
        Self {
            warehouse,
            namespace: Some(namespace.storage_id()),
            table: None,
            view: None,
        }
    }

    pub(crate) fn table(warehouse: &'a str, namespace: &crate::table_catalog::Namespace, table: &str) -> Self {
        Self {
            warehouse,
            namespace: Some(namespace.storage_id()),
            table: Some(table.to_string()),
            view: None,
        }
    }

    pub(crate) fn view(warehouse: &'a str, namespace: &crate::table_catalog::Namespace, view: &str) -> Self {
        Self {
            warehouse,
            namespace: Some(namespace.storage_id()),
            table: None,
            view: Some(view.to_string()),
        }
    }

    pub(crate) fn object_path(&self) -> Option<String> {
        match (&self.namespace, &self.table, &self.view) {
            (Some(namespace), Some(table), None) => Some(format!(
                "{TABLE_CATALOG_NAMESPACE_RESOURCE_ROOT}/{namespace}/{TABLE_CATALOG_TABLE_RESOURCE_ROOT}/{table}"
            )),
            (Some(namespace), None, Some(view)) => Some(format!(
                "{TABLE_CATALOG_NAMESPACE_RESOURCE_ROOT}/{namespace}/{TABLE_CATALOG_VIEW_RESOURCE_ROOT}/{view}"
            )),
            (Some(namespace), None, None) => Some(format!("{TABLE_CATALOG_NAMESPACE_RESOURCE_ROOT}/{namespace}")),
            _ => None,
        }
    }
}

pub(crate) fn compute_principal_idempotency_scope(credentials: &rustfs_credentials::Credentials, owner: bool) -> String {
    let mut sorted_groups = credentials
        .groups
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    sorted_groups.sort_unstable();
    sorted_groups.dedup();
    let claims_value = credentials.claims.as_ref().map(|claims| {
        let map = claims
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<serde_json::Map<String, serde_json::Value>>();
        serde_json::Value::Object(map)
    });
    crate::table_catalog::compute_rest_idempotency_principal_scope(
        owner,
        &credentials.access_key,
        &credentials.parent_user,
        &sorted_groups,
        claims_value.as_ref(),
    )
}

pub(crate) fn install_s3_request_info_on_envelope(
    envelope: &mut RequestEnvelope,
    credentials: &rustfs_credentials::Credentials,
    owner: bool,
) -> S3Result<()> {
    if envelope.req_info().is_none() {
        let _ = envelope.install_req_info(ReqInfo {
            region: envelope
                .region()
                .map(str::parse)
                .transpose()
                .map_err(|_| table_catalog_internal_error("invalid table catalog request region"))?,
            ..Default::default()
        });
    }
    let req_info = envelope
        .req_info_mut()
        .ok_or_else(|| s3_error!(InternalError, "failed to install table catalog authorization context"))?;
    req_info.cred = Some(credentials.clone());
    req_info.is_owner = owner;
    Ok(())
}

pub(crate) fn authorize_s3_actions_on_envelope<'a>(
    envelope: &'a mut RequestEnvelope,
    bucket: &'a str,
    object: &'a str,
    actions: &'a [S3Action],
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let original = {
            let req_info = envelope
                .req_info_mut()
                .ok_or_else(|| s3_error!(AccessDenied, "authentication required"))?;
            (
                req_info.bucket.replace(bucket.to_string()),
                req_info.object.replace(object.to_string()),
                req_info.version_id.take(),
            )
        };

        let mut result = Ok(());
        for action in actions {
            if let Err(err) = authorize_owned_internal_object_request(envelope, Action::S3Action(*action)).await {
                result = Err(err);
                break;
            }
        }
        if let Some(req_info) = envelope.req_info_mut() {
            (req_info.bucket, req_info.object, req_info.version_id) = original;
        }
        result
    })
}

pub(crate) fn read_limited_body(
    mut input: Body,
    max_size: usize,
    timeout: StdDuration,
    operation: Option<&str>,
) -> BoxFuture<'_, S3Result<Bytes>> {
    Box::pin(async move {
        tokio::time::timeout(timeout, input.store_all_limited(max_size))
            .await
            .map_err(|_| {
                operation.map_or_else(
                    || S3Error::from(ApiError::invalid_request("timed out reading request body")),
                    |operation| S3Error::from(ApiError::invalid_request(format!("timed out reading {operation} request body"))),
                )
            })?
            .map_err(|err| {
                if err.is::<rustfs_s3_types::BodyTooLarge>() {
                    S3Error::from(ApiError::invalid_request("failed to read request body: length limit exceeded"))
                } else {
                    S3Error::from(ApiError::invalid_request(format!("failed to read request body: {err}")))
                }
            })
    })
}

pub(crate) fn read_json_body<T: DeserializeOwned + 'static>(input: Body) -> BoxFuture<'static, S3Result<T>> {
    Box::pin(async move { read_json_body_with_value(input).await.map(|(parsed, _)| parsed) })
}

pub(crate) fn read_json_body_with_value<T: DeserializeOwned + 'static>(
    input: Body,
) -> BoxFuture<'static, S3Result<(T, serde_json::Value)>> {
    Box::pin(async move {
        let body = read_limited_body(input, MAX_ADMIN_REQUEST_BODY_SIZE, TABLE_CATALOG_REQUEST_BODY_TIMEOUT, None).await?;
        if body.is_empty() {
            return Err(S3Error::from(ApiError::invalid_request("request body is required")));
        }
        let value = serde_json::from_slice::<serde_json::Value>(&body)
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))?;
        let parsed = serde_json::from_value::<T>(value.clone())
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))?;
        Ok((parsed, value))
    })
}

pub(crate) fn validate_rest_commit_request_shape(
    value: &serde_json::Value,
    require_requirements: bool,
    require_updates: bool,
) -> S3Result<()> {
    rustfs_s3tables_protocol::iceberg_rest::validate_rest_commit_request_shape(value, require_requirements, require_updates)
        .map_err(|msg| S3Error::from(ApiError::invalid_request(msg)))
}

#[cfg(test)]
pub(crate) fn read_rest_commit_table_request(input: Body) -> BoxFuture<'static, S3Result<RestCommitTableRequest>> {
    Box::pin(async move {
        read_rest_commit_table_request_with_value(input)
            .await
            .map(|(parsed, _)| parsed)
    })
}

pub(crate) fn read_rest_commit_table_request_with_value(
    input: Body,
) -> BoxFuture<'static, S3Result<(RestCommitTableRequest, serde_json::Value)>> {
    Box::pin(async move {
        let value = read_json_body::<serde_json::Value>(input).await?;
        validate_rest_commit_request_shape(&value, true, true)?;
        let parsed = serde_json::from_value(value.clone())
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))?;
        Ok((parsed, value))
    })
}

#[cfg(test)]
pub(crate) fn read_rest_commit_view_request(input: Body) -> BoxFuture<'static, S3Result<RestCommitViewRequest>> {
    Box::pin(async move {
        read_rest_commit_view_request_with_value(input)
            .await
            .map(|(parsed, _)| parsed)
    })
}

pub(crate) fn read_rest_commit_view_request_with_value(
    input: Body,
) -> BoxFuture<'static, S3Result<(RestCommitViewRequest, serde_json::Value)>> {
    Box::pin(async move {
        let value = read_json_body::<serde_json::Value>(input).await?;
        validate_rest_commit_request_shape(&value, false, true)?;
        let parsed = serde_json::from_value(value.clone())
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))?;
        Ok((parsed, value))
    })
}

pub(crate) fn read_bounded_json_body<'a, T: DeserializeOwned + 'a>(
    headers: &'a HeaderMap,
    input: Body,
    max_size: usize,
    timeout: StdDuration,
    operation: &'a str,
) -> BoxFuture<'a, S3Result<T>> {
    Box::pin(async move {
        if let Some(content_length) = headers.get(http::header::CONTENT_LENGTH) {
            let content_length = content_length
                .to_str()
                .map_err(|_| S3Error::from(ApiError::invalid_request("Content-Length must be valid ASCII")))?
                .parse::<usize>()
                .map_err(|_| S3Error::from(ApiError::invalid_request("Content-Length must be a non-negative integer")))?;
            if content_length > max_size {
                return Err(S3Error::from(ApiError::invalid_request(format!("{operation} request body is too large"))));
            }
        }
        let body = read_limited_body(input, max_size, timeout, Some(operation)).await?;
        if body.is_empty() {
            return Err(S3Error::from(ApiError::invalid_request("request body is required")));
        }
        serde_json::from_slice(&body).map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))
    })
}

pub(crate) fn read_json_body_or_default<T>(input: Body) -> BoxFuture<'static, S3Result<T>>
where
    T: Default + DeserializeOwned + 'static,
{
    Box::pin(async move { read_json_body_or_default_with_value(input).await.map(|(parsed, _)| parsed) })
}

pub(crate) fn read_json_body_or_default_with_value<T>(input: Body) -> BoxFuture<'static, S3Result<(T, Option<serde_json::Value>)>>
where
    T: Default + DeserializeOwned + 'static,
{
    Box::pin(async move {
        let body = read_limited_body(input, MAX_ADMIN_REQUEST_BODY_SIZE, TABLE_CATALOG_REQUEST_BODY_TIMEOUT, None).await?;
        if body.is_empty() {
            return Ok((T::default(), None));
        }
        let value = serde_json::from_slice::<serde_json::Value>(&body)
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))?;
        let parsed = serde_json::from_value::<T>(value.clone())
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))?;
        Ok((parsed, Some(value)))
    })
}

pub(crate) fn validate_warehouse_bucket_name(warehouse: &str) -> S3Result<String> {
    if warehouse.is_empty() {
        return Err(S3Error::from(ApiError::invalid_request("warehouse is required")));
    }
    check_valid_bucket_name_strict(warehouse).map_err(|_| s3_error!(InvalidArgument, "invalid warehouse bucket name"))?;
    Ok(warehouse.to_string())
}

pub(crate) fn warehouse_from_config_query(uri: &http::Uri) -> S3Result<Option<String>> {
    let Some(query) = uri.query() else {
        return Ok(None);
    };
    let mut warehouse = None;
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        if key != WAREHOUSE_PROPERTY {
            continue;
        }
        if warehouse.is_some() {
            return Err(s3_error!(InvalidRequest, "warehouse query parameter must not be repeated"));
        }
        if value.is_empty() {
            return Err(s3_error!(InvalidRequest, "warehouse query parameter must not be empty"));
        }
        warehouse = Some(value.into_owned());
    }
    if let Some(name) = warehouse.as_deref() {
        check_valid_bucket_name_strict(name).map_err(|_| s3_error!(InvalidArgument, "invalid warehouse bucket name"))?;
    }
    Ok(warehouse)
}

pub(crate) fn rest_purge_requested_from_query(uri: &http::Uri) -> S3Result<bool> {
    rustfs_s3tables_protocol::iceberg_rest::parse_purge_requested_query(uri).map_err(iceberg_protocol_to_s3_error)
}

pub(crate) fn table_bucket_cleanup_requested_from_query(uri: &http::Uri) -> S3Result<bool> {
    rustfs_s3tables_protocol::admin_ext::parse_cleanup_requested_query(uri).map_err(iceberg_protocol_to_s3_error)
}

pub(crate) fn rest_table_snapshot_selection_from_query(uri: &http::Uri) -> S3Result<RestTableSnapshotSelection> {
    rustfs_s3tables_protocol::iceberg_rest::parse_snapshot_selection_query(uri).map_err(iceberg_protocol_to_s3_error)
}

pub(crate) fn rest_pagination_from_query(uri: &http::Uri, context: RestPageContext<'_>) -> S3Result<RestPagination> {
    rustfs_s3tables_protocol::iceberg_rest::rest_pagination_from_query(uri, context).map_err(iceberg_protocol_to_s3_error)
}

#[cfg(test)]
pub(crate) fn decode_rest_page_token(encoded: &str, expected_context: &str) -> S3Result<String> {
    rustfs_s3tables_protocol::iceberg_rest::decode_rest_page_token(encoded, expected_context)
        .map_err(iceberg_protocol_to_s3_error)
}

pub(crate) fn namespace_from_path_value(value: &str) -> S3Result<crate::table_catalog::Namespace> {
    let segments = rustfs_s3tables_protocol::iceberg_rest::decode_namespace_path_segments(value)
        .map_err(|msg| s3_error!(InvalidRequest, "{}", msg))?;
    crate::table_catalog::Namespace::from_segments(segments)
        .map_err(|err| s3_error!(InvalidRequest, "invalid namespace: {}", err))
}

pub(crate) fn rest_namespace_parent_from_query(uri: &http::Uri) -> S3Result<Option<crate::table_catalog::Namespace>> {
    match rustfs_s3tables_protocol::iceberg_rest::parse_parent_namespace_query(uri).map_err(iceberg_protocol_to_s3_error)? {
        None => Ok(None),
        Some(segments) => crate::table_catalog::Namespace::from_segments(segments)
            .map(Some)
            .map_err(|err| {
                iceberg_rest_error(
                    ICEBERG_ERROR_BAD_REQUEST,
                    StatusCode::BAD_REQUEST,
                    format!("invalid parent namespace: {err}"),
                )
            }),
    }
}

pub(crate) type EcStoreObjectTableCatalogStore =
    crate::table_catalog::ObjectTableCatalogStore<crate::table_catalog::EcStoreTableCatalogObjectBackend<ECStore>>;

pub(crate) fn table_catalog_store_from_backend(
    backend: crate::table_catalog::EcStoreTableCatalogObjectBackend<ECStore>,
) -> S3Result<crate::table_catalog::EcStoreTableCatalogStore<ECStore>> {
    crate::table_catalog::ConfiguredTableCatalogStore::from_env(backend).map_err(catalog_store_error)
}

pub(crate) fn table_catalog_backend_from_envelope(
    envelope: &RequestEnvelope,
) -> S3Result<crate::table_catalog::EcStoreTableCatalogObjectBackend<ECStore>> {
    let context = runtime_sources::app_context_from_envelope(envelope)
        .ok_or_else(|| table_catalog_internal_error("request application context is not initialized"))?;
    Ok(crate::table_catalog::EcStoreTableCatalogObjectBackend::new_with_registration_cache(
        context.object_store(),
        context.table_catalog_registration_cache(),
    )
    .with_owner(context))
}

pub(crate) fn table_catalog_store_from_envelope(
    envelope: &RequestEnvelope,
) -> S3Result<crate::table_catalog::EcStoreTableCatalogStore<ECStore>> {
    table_catalog_store_from_backend(table_catalog_backend_from_envelope(envelope)?)
}

pub(crate) fn table_catalog_object_store_from_envelope(envelope: &RequestEnvelope) -> S3Result<EcStoreObjectTableCatalogStore> {
    crate::table_catalog::TableCatalogBackingMode::from_env().map_err(catalog_store_error)?;
    Ok(crate::table_catalog::ObjectTableCatalogStore::new(table_catalog_backend_from_envelope(
        envelope,
    )?))
}

pub(crate) fn table_bucket_enabled_from_envelope<'a>(
    envelope: &'a RequestEnvelope,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<bool>> {
    Box::pin(async move {
        let store = runtime_sources::object_store_from_envelope(envelope)
            .ok_or_else(|| table_catalog_internal_error("request object store is not initialized"))?;
        store
            .table_bucket_enabled(bucket)
            .await
            .map_err(|err| s3_error!(InvalidRequest, "failed to load table bucket metadata for {bucket}: {}", err))
    })
}

pub(crate) fn ensure_table_bucket_enabled_from_envelope<'a>(
    envelope: &'a RequestEnvelope,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        if table_bucket_enabled_from_envelope(envelope, bucket).await? {
            return Ok(());
        }
        Err(s3_error!(InvalidRequest, "bucket {bucket} is not table-enabled"))
    })
}

pub(crate) fn iceberg_rest_error(error_type: &'static str, status: StatusCode, message: impl Into<String>) -> S3Error {
    let mut err = S3Error::with_message(S3ErrorCode::Custom(error_type.into()), message.into());
    err.set_status_code(status);
    err
}

pub(crate) fn commit_requirement_failed(message: impl Into<String>) -> S3Error {
    iceberg_rest_error(ICEBERG_ERROR_COMMIT_FAILED, StatusCode::CONFLICT, message)
}

pub(crate) fn persisted_metadata_error(entity: &str) -> S3Error {
    iceberg_rest_error(
        ICEBERG_ERROR_REST,
        StatusCode::INTERNAL_SERVER_ERROR,
        format!("persisted {entity} metadata is invalid"),
    )
}

pub(crate) fn catalog_store_error(err: crate::table_catalog::TableCatalogStoreError) -> S3Error {
    match err {
        err @ crate::table_catalog::TableCatalogStoreError::Io { classification, .. } => {
            use crate::table_catalog::CatalogIoErrorKind;
            let (error_type, status, message) = match classification {
                CatalogIoErrorKind::Denied => (ICEBERG_ERROR_REST, StatusCode::FORBIDDEN, "catalog object access denied"),
                CatalogIoErrorKind::Conflict => (ICEBERG_ERROR_COMMIT_FAILED, StatusCode::CONFLICT, "catalog object changed"),
                CatalogIoErrorKind::Unavailable => (
                    ICEBERG_ERROR_REST,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "catalog storage is temporarily unavailable",
                ),
                CatalogIoErrorKind::Internal => {
                    (ICEBERG_ERROR_REST, StatusCode::INTERNAL_SERVER_ERROR, "catalog storage operation failed")
                }
            };
            let mut response = iceberg_rest_error(error_type, status, message);
            response.set_source(Box::new(err));
            response
        }
        crate::table_catalog::TableCatalogStoreError::NotFound(message) => {
            iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_RESOURCE, StatusCode::NOT_FOUND, message)
        }
        crate::table_catalog::TableCatalogStoreError::NamespaceNotFound(message) => {
            iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_NAMESPACE, StatusCode::NOT_FOUND, message)
        }
        crate::table_catalog::TableCatalogStoreError::TableNotFound(message) => {
            iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, message)
        }
        crate::table_catalog::TableCatalogStoreError::AlreadyExists(message) => {
            iceberg_rest_error(ICEBERG_ERROR_ALREADY_EXISTS, StatusCode::CONFLICT, message)
        }
        crate::table_catalog::TableCatalogStoreError::Conflict(message) => {
            iceberg_rest_error(ICEBERG_ERROR_COMMIT_FAILED, StatusCode::CONFLICT, message)
        }
        crate::table_catalog::TableCatalogStoreError::Invalid(message) => {
            iceberg_rest_error(ICEBERG_ERROR_BAD_REQUEST, StatusCode::BAD_REQUEST, message)
        }
        crate::table_catalog::TableCatalogStoreError::Unsupported(message) => {
            iceberg_rest_error(ICEBERG_ERROR_UNSUPPORTED_OPERATION, StatusCode::NOT_ACCEPTABLE, message)
        }
        crate::table_catalog::TableCatalogStoreError::Unavailable(_)
        | crate::table_catalog::TableCatalogStoreError::LockUnavailable { .. } => iceberg_rest_error(
            ICEBERG_ERROR_REST,
            StatusCode::SERVICE_UNAVAILABLE,
            "table catalog is temporarily unavailable",
        ),
        crate::table_catalog::TableCatalogStoreError::Internal(message) => {
            iceberg_rest_error(ICEBERG_ERROR_REST, StatusCode::INTERNAL_SERVER_ERROR, message)
        }
    }
}
