// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Iceberg REST mutation supervision and `Idempotency-Key` lease / receipt orchestration.

use super::*;
use rustfs_s3_types::s3_error;

fn supervise_catalog_mutation_erased(
    operation: &'static str,
    mutation: BoxFuture<'static, S3Result<Box<dyn std::any::Any + Send>>>,
) -> BoxFuture<'static, S3Result<Box<dyn std::any::Any + Send>>> {
    Box::pin(async move {
        tokio::spawn(mutation).await.map_err(|err| {
            let outcome = if err.is_cancelled() { "cancelled" } else { "panicked" };
            s3_error!(InternalError, "{} task {}", operation, outcome)
        })?
    })
}

pub(crate) fn supervise_catalog_mutation<T>(
    operation: &'static str,
    mutation: impl std::future::Future<Output = S3Result<T>> + Send + 'static,
) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
{
    use futures::FutureExt as _;

    let erased = async move {
        let value = mutation.await?;
        Ok(Box::new(value) as Box<dyn std::any::Any + Send>)
    }
    .boxed();
    async move {
        let boxed = supervise_catalog_mutation_erased(operation, erased).await?;
        boxed
            .downcast::<T>()
            .map(|value| *value)
            .map_err(|_| s3_error!(InternalError, "{} task type mismatch", operation))
    }
    .boxed()
}

pub(crate) fn extract_rest_idempotency_key(headers: &HeaderMap) -> S3Result<Option<String>> {
    let mut values = headers.get_all(ICEBERG_IDEMPOTENCY_KEY_HEADER).iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_BAD_REQUEST,
            StatusCode::BAD_REQUEST,
            "Idempotency-Key header must not be specified multiple times",
        ));
    }
    let raw = first.to_str().map_err(|_| {
        iceberg_rest_error(
            ICEBERG_ERROR_BAD_REQUEST,
            StatusCode::BAD_REQUEST,
            "Idempotency-Key header must be valid ASCII",
        )
    })?;
    crate::table_catalog::parse_iceberg_rest_idempotency_key(raw)
        .map(Some)
        .map_err(catalog_store_error)
}

pub(crate) fn reconcile_header_and_body_idempotency_key(
    header_key: Option<&str>,
    body_key: &mut Option<String>,
    raw_body: Option<&mut serde_json::Value>,
) -> S3Result<()> {
    let Some(header_key) = header_key else {
        return Ok(());
    };
    if let Some(existing_body_key) = body_key.as_deref()
        && !existing_body_key.eq_ignore_ascii_case(header_key)
    {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_BAD_REQUEST,
            StatusCode::BAD_REQUEST,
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

pub(crate) struct RestMutationRequestDescriptor {
    pub operation_label: &'static str,
    pub idempotency_key: Option<String>,
    pub warehouse: String,
    pub principal_scope: String,
    pub method: &'static str,
    pub canonical_operation_path: String,
    pub canonical_query: String,
    pub body_for_fingerprint: Option<serde_json::Value>,
    pub supervise_without_idempotency: bool,
}

pub(crate) enum RestMutationResponsePayload {
    Json(serde_json::Value),
    EmptyNoContent,
}

impl RestMutationResponsePayload {
    pub(crate) fn from_serializable<T: Serialize>(value: &T) -> S3Result<Self> {
        let json =
            serde_json::to_value(value).map_err(|err| s3_error!(InternalError, "failed to serialize response: {}", err))?;
        Ok(Self::Json(json))
    }
}

pub(crate) fn rest_rejection_to_s3_error(rejection: crate::table_catalog::RestMutationRejectionKind, message: String) -> S3Error {
    use crate::table_catalog::RestMutationRejectionKind;
    let (error_type, status) = match rejection {
        RestMutationRejectionKind::BadRequest => (ICEBERG_ERROR_BAD_REQUEST, StatusCode::BAD_REQUEST),
        RestMutationRejectionKind::NoSuchResource => (ICEBERG_ERROR_NO_SUCH_RESOURCE, StatusCode::NOT_FOUND),
        RestMutationRejectionKind::NoSuchNamespace => (ICEBERG_ERROR_NO_SUCH_NAMESPACE, StatusCode::NOT_FOUND),
        RestMutationRejectionKind::NoSuchTable => (ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND),
        RestMutationRejectionKind::NoSuchView => (ICEBERG_ERROR_NO_SUCH_VIEW, StatusCode::NOT_FOUND),
        RestMutationRejectionKind::AlreadyExists => (ICEBERG_ERROR_ALREADY_EXISTS, StatusCode::CONFLICT),
        RestMutationRejectionKind::NamespaceNotEmpty => (ICEBERG_ERROR_NAMESPACE_NOT_EMPTY, StatusCode::CONFLICT),
        RestMutationRejectionKind::CommitFailed => (ICEBERG_ERROR_COMMIT_FAILED, StatusCode::CONFLICT),
        RestMutationRejectionKind::UnsupportedOperation => (ICEBERG_ERROR_UNSUPPORTED_OPERATION, StatusCode::NOT_ACCEPTABLE),
        RestMutationRejectionKind::UnprocessableEntity => (ICEBERG_ERROR_UNPROCESSABLE_ENTITY, StatusCode::UNPROCESSABLE_ENTITY),
    };
    iceberg_rest_error(error_type, status, message)
}

pub(crate) fn classify_rest_idempotency_rejection(
    err: &S3Error,
) -> Option<(crate::table_catalog::RestMutationRejectionKind, String)> {
    use crate::table_catalog::RestMutationRejectionKind;
    let status = err.status_code().unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    if status.is_server_error()
        || matches!(
            status,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS
        )
    {
        return None;
    }
    let rejection = match err.code() {
        S3ErrorCode::Custom(code) => match code.as_ref() {
            ICEBERG_ERROR_BAD_REQUEST => RestMutationRejectionKind::BadRequest,
            ICEBERG_ERROR_NO_SUCH_RESOURCE => RestMutationRejectionKind::NoSuchResource,
            ICEBERG_ERROR_NO_SUCH_NAMESPACE => RestMutationRejectionKind::NoSuchNamespace,
            ICEBERG_ERROR_NO_SUCH_TABLE => RestMutationRejectionKind::NoSuchTable,
            ICEBERG_ERROR_NO_SUCH_VIEW => RestMutationRejectionKind::NoSuchView,
            ICEBERG_ERROR_ALREADY_EXISTS => RestMutationRejectionKind::AlreadyExists,
            ICEBERG_ERROR_NAMESPACE_NOT_EMPTY => RestMutationRejectionKind::NamespaceNotEmpty,
            ICEBERG_ERROR_COMMIT_FAILED => RestMutationRejectionKind::CommitFailed,
            ICEBERG_ERROR_UNSUPPORTED_OPERATION => RestMutationRejectionKind::UnsupportedOperation,
            ICEBERG_ERROR_UNPROCESSABLE_ENTITY => RestMutationRejectionKind::UnprocessableEntity,
            _ => return None,
        },
        S3ErrorCode::InvalidRequest | S3ErrorCode::InvalidArgument => RestMutationRejectionKind::BadRequest,
        S3ErrorCode::PreconditionFailed => RestMutationRejectionKind::CommitFailed,
        _ => match status {
            StatusCode::BAD_REQUEST => RestMutationRejectionKind::BadRequest,
            StatusCode::NOT_ACCEPTABLE => RestMutationRejectionKind::UnsupportedOperation,
            StatusCode::UNPROCESSABLE_ENTITY => RestMutationRejectionKind::UnprocessableEntity,
            _ => return None,
        },
    };
    let message = err.message().unwrap_or("catalog mutation failed").to_string();
    Some((rejection, message))
}

pub(crate) async fn execute_rest_catalog_mutation_payload<S, F, Fut>(
    store: S,
    descriptor: RestMutationRequestDescriptor,
    mutate: F,
) -> S3Result<RestMutationResponsePayload>
where
    S: crate::table_catalog::TableCatalogStore + Clone + Send + Sync + 'static,
    F: FnOnce(S) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<RestMutationResponsePayload>> + Send + 'static,
{
    execute_catalog_mutation_with_purge_target(store, descriptor, None, move |store, _| mutate(store)).await
}

pub(crate) async fn execute_catalog_mutation_with_purge_target<S, F, Fut>(
    store: S,
    descriptor: RestMutationRequestDescriptor,
    purge: Option<(String, String)>,
    mutate: F,
) -> S3Result<RestMutationResponsePayload>
where
    S: crate::table_catalog::TableCatalogStore + Clone + Send + Sync + 'static,
    F: FnOnce(S, Option<String>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<RestMutationResponsePayload>> + Send + 'static,
{
    let Some(idempotency_key) = descriptor.idempotency_key else {
        let payload = if descriptor.supervise_without_idempotency {
            supervise_catalog_mutation(descriptor.operation_label, async move { mutate(store, None).await }).await?
        } else {
            mutate(store, None).await?
        };
        return Ok(payload);
    };

    let request_fingerprint = crate::table_catalog::compute_rest_idempotency_fingerprint(
        &descriptor.warehouse,
        &descriptor.principal_scope,
        descriptor.method,
        &descriptor.canonical_operation_path,
        &descriptor.canonical_query,
        descriptor.body_for_fingerprint.as_ref(),
    );

    let payload = supervise_catalog_mutation(descriptor.operation_label, async move {
        use crate::table_catalog::{RestMutationIdempotencyReceipt, RestMutationReceiptOutcome, RestMutationRejectionKind};
        let mut prepared = false;
        let (lease, target) = loop {
            let now = OffsetDateTime::now_utc();
            let lease = store
                .acquire_rest_idempotency_lease(
                    &descriptor.warehouse,
                    &descriptor.principal_scope,
                    &idempotency_key,
                    now.unix_timestamp(),
                )
                .await
                .map_err(catalog_store_error)?;
            if let Some(existing) = lease.active_receipt() {
                if existing.request_fingerprint != request_fingerprint {
                    return Err(iceberg_rest_error(
                        ICEBERG_ERROR_UNPROCESSABLE_ENTITY,
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "Idempotency-Key has already been used for a different request",
                    ));
                }
                return match existing.outcome.clone() {
                    RestMutationReceiptOutcome::Purging { table_id } if purge.is_some() => break (lease, Some(table_id)),
                    RestMutationReceiptOutcome::Purging { .. } => Err(s3_error!(InternalError, "unexpected purge receipt")),
                    RestMutationReceiptOutcome::Payload { body } => Ok(RestMutationResponsePayload::Json(body)),
                    RestMutationReceiptOutcome::Completed => Ok(RestMutationResponsePayload::EmptyNoContent),
                    RestMutationReceiptOutcome::Rejected { rejection, message } => {
                        Err(rest_rejection_to_s3_error(rejection, message))
                    }
                };
            }

            let Some((namespace, table)) = purge.as_ref() else {
                break (lease, None);
            };
            // Persist the table ID before touching data. Reacquire the lease after
            // writing so another request that finished in between wins normally.
            if prepared {
                return Err(s3_error!(InternalError, "purge receipt disappeared"));
            }
            let outcome = match store
                .purge_target_table_id(&descriptor.warehouse, namespace, table)
                .await
                .map_err(catalog_store_error)?
            {
                Some(table_id) => RestMutationReceiptOutcome::Purging { table_id },
                None => RestMutationReceiptOutcome::Rejected {
                    rejection: RestMutationRejectionKind::NoSuchTable,
                    message: "table not found".to_string(),
                },
            };
            let receipt = RestMutationIdempotencyReceipt::new_at(
                descriptor.warehouse.clone(),
                descriptor.principal_scope.clone(),
                idempotency_key.clone(),
                request_fingerprint.clone(),
                now,
                outcome,
            )
            .map_err(catalog_store_error)?;
            store
                .finalize_rest_idempotency_receipt(lease, receipt)
                .await
                .map_err(catalog_store_error)?;
            prepared = true;
        };
        let bound_purge = target.is_some();
        let result = mutate(store.clone(), target).await;
        let outcome = match &result {
            Ok(RestMutationResponsePayload::Json(body)) if payload_contains_sensitive_storage_credentials(body) => None,
            Ok(RestMutationResponsePayload::Json(body)) => {
                Some(crate::table_catalog::RestMutationReceiptOutcome::Payload { body: body.clone() })
            }
            Ok(RestMutationResponsePayload::EmptyNoContent) => Some(crate::table_catalog::RestMutationReceiptOutcome::Completed),
            // A replaced object can be moved aside before retrying. Preserve
            // the original table binding until cleanup succeeds or expires.
            Err(err) if bound_purge && err.status_code() == Some(StatusCode::CONFLICT) => None,
            Err(err) => classify_rest_idempotency_rejection(err)
                .map(|(rejection, message)| crate::table_catalog::RestMutationReceiptOutcome::Rejected { rejection, message }),
        };
        if let Some(outcome) = outcome {
            let receipt = crate::table_catalog::RestMutationIdempotencyReceipt::new_at(
                descriptor.warehouse,
                descriptor.principal_scope,
                idempotency_key,
                request_fingerprint,
                OffsetDateTime::now_utc(),
                outcome,
            )
            .map_err(catalog_store_error)?;
            if let Err(err) = store.finalize_rest_idempotency_receipt(lease, receipt).await {
                tracing::warn!(
                    operation = descriptor.operation_label,
                    error = %err,
                    "failed to persist Iceberg REST idempotency receipt"
                );
            }
        }
        result
    })
    .await?;
    Ok(payload)
}

pub(crate) fn best_effort_purge_rest_idempotency_receipts<'a, S>(store: &'a S, table_bucket: &'a str) -> BoxFuture<'a, ()>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        if let Err(err) = store.purge_rest_idempotency_receipts(table_bucket).await {
            tracing::warn!(
                table_bucket = %table_bucket,
                error = %err,
                "failed to purge REST idempotency receipts after table bucket retirement"
            );
        }
    })
}
