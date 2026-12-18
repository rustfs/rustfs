// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Iceberg REST namespace creation, listing, lookup, property update, and deletion use cases.

use super::*;
use rustfs_s3_types::s3_error;

pub(crate) fn namespace_entry_from_create_request(
    bucket: &str,
    request: CreateNamespaceRequest,
) -> S3Result<crate::table_catalog::NamespaceEntry> {
    let namespace = namespace_from_segments(&request.namespace)?;
    crate::table_catalog::validate_namespace_properties(&request.properties).map_err(catalog_store_error)?;
    Ok(crate::table_catalog::NamespaceEntry {
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        namespace_id: namespace.storage_id(),
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties: request.properties,
        created_at: None,
        updated_at: None,
    })
}

pub(crate) fn table_identifier_from_request(
    identifier: RestTableIdentifier,
) -> S3Result<(crate::table_catalog::Namespace, crate::table_catalog::IdentifierSegment)> {
    let namespace = namespace_from_segments(&identifier.namespace)?;
    let table = crate::table_catalog::IdentifierSegment::parse(identifier.name)
        .map_err(|err| s3_error!(InvalidRequest, "invalid table name: {}", err))?;
    Ok((namespace, table))
}

pub(crate) fn catalog_store_conflict_error(
    err: crate::table_catalog::TableCatalogStoreError,
    conflict_type: &'static str,
) -> S3Error {
    match err {
        crate::table_catalog::TableCatalogStoreError::Conflict(message) => {
            iceberg_rest_error(conflict_type, StatusCode::CONFLICT, message)
        }
        err => catalog_store_error(err),
    }
}

pub(crate) fn catalog_store_already_exists_error(err: crate::table_catalog::TableCatalogStoreError) -> S3Error {
    catalog_store_conflict_error(err, ICEBERG_ERROR_ALREADY_EXISTS)
}

pub(crate) fn catalog_store_namespace_drop_error(err: crate::table_catalog::TableCatalogStoreError) -> S3Error {
    match err {
        crate::table_catalog::TableCatalogStoreError::NotFound(message) => {
            iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_NAMESPACE, StatusCode::NOT_FOUND, message)
        }
        err => catalog_store_conflict_error(err, ICEBERG_ERROR_NAMESPACE_NOT_EMPTY),
    }
}

pub(crate) fn create_namespace_response<'a, S>(
    store: &'a S,
    bucket: &'a str,
    request: CreateNamespaceRequest,
    table_bucket_enabled: bool,
) -> BoxFuture<'a, S3Result<RestNamespaceResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let entry = namespace_entry_from_create_request(bucket, request)?;
        ensure_table_bucket_entry(store, bucket, table_bucket_enabled).await?;
        store
            .create_namespace(entry.clone())
            .await
            .map_err(catalog_store_already_exists_error)?;
        namespace_response_from_entry(entry)
    })
}

pub(crate) fn list_namespaces_response<'a, S>(
    store: &'a S,
    bucket: &'a str,
    parent: Option<&'a crate::table_catalog::Namespace>,
    uri: &'a http::Uri,
) -> BoxFuture<'a, S3Result<RestListNamespacesResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let parent_name = parent.map(crate::table_catalog::Namespace::public_name);
        let context = RestPageContext {
            resource: TABLE_CATALOG_NAMESPACE_RESOURCE_ROOT,
            warehouse: bucket,
            namespace: parent_name.as_deref(),
        };
        let pagination = rest_pagination_from_query(uri, context)?;
        let map_list_error = |err| match err {
            crate::table_catalog::TableCatalogStoreError::NotFound(message) => {
                iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_NAMESPACE, StatusCode::NOT_FOUND, message)
            }
            err => catalog_store_error(err),
        };
        let page = match pagination.page_request() {
            Some((cursor, limit)) => store
                .list_namespace_children_page(bucket, parent_name.as_deref(), cursor, limit)
                .await
                .map_err(map_list_error)?,
            None => crate::table_catalog::TableCatalogListPage {
                entries: store
                    .list_namespace_children(bucket, parent_name.as_deref())
                    .await
                    .map_err(map_list_error)?,
                next_cursor: None,
            },
        };
        let next_page_token = pagination
            .next_page_token(page.next_cursor)
            .map_err(iceberg_protocol_to_s3_error)?;
        let namespaces = page
            .entries
            .into_iter()
            .map(|entry| {
                crate::table_catalog::Namespace::parse(&entry.namespace)
                    .map(|namespace| namespace_segments(&namespace))
                    .map_err(|err| {
                        iceberg_rest_error(
                            ICEBERG_ERROR_REST,
                            StatusCode::INTERNAL_SERVER_ERROR,
                            format!("catalog namespace is invalid: {err}"),
                        )
                    })
            })
            .collect::<S3Result<Vec<_>>>()?;
        Ok(RestListNamespacesResponse {
            namespaces,
            next_page_token,
        })
    })
}

pub(crate) fn get_namespace_response<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
) -> BoxFuture<'a, S3Result<RestNamespaceResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let Some(entry) = store
            .get_namespace(bucket, &namespace.public_name())
            .await
            .map_err(catalog_store_error)?
            .filter(|entry| entry.state == crate::table_catalog::TableCatalogEntryState::Active)
        else {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_NO_SUCH_NAMESPACE,
                StatusCode::NOT_FOUND,
                "namespace not found",
            ));
        };
        namespace_response_from_entry(entry)
    })
}

pub(crate) fn namespace_properties_update_from_request(
    request: UpdateNamespacePropertiesRequest,
) -> S3Result<crate::table_catalog::NamespacePropertiesUpdate> {
    crate::table_catalog::NamespacePropertiesUpdate::try_new(request.removals, request.updates).map_err(|err| match err {
        crate::table_catalog::NamespacePropertiesUpdateError::DuplicateRemoval(key) => iceberg_rest_error(
            ICEBERG_ERROR_BAD_REQUEST,
            StatusCode::BAD_REQUEST,
            format!("namespace property removal is repeated: {key}"),
        ),
        crate::table_catalog::NamespacePropertiesUpdateError::Overlap(key) => iceberg_rest_error(
            ICEBERG_ERROR_UNPROCESSABLE_ENTITY,
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("namespace property cannot be removed and updated in the same request: {key}"),
        ),
    })
}

pub(crate) fn update_namespace_properties_response<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    request: UpdateNamespacePropertiesRequest,
) -> BoxFuture<'a, S3Result<crate::table_catalog::NamespacePropertiesUpdateResult>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let update = namespace_properties_update_from_request(request)?;
        store
            .update_namespace_properties(bucket, &namespace.public_name(), update)
            .await
            .map_err(|err| match err {
                crate::table_catalog::TableCatalogStoreError::NotFound(message) => {
                    iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_NAMESPACE, StatusCode::NOT_FOUND, message)
                }
                err => catalog_store_error(err),
            })
    })
}

pub(crate) fn namespace_exists_status<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
) -> BoxFuture<'a, S3Result<StatusCode>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let exists = store
            .get_namespace(bucket, &namespace.public_name())
            .await
            .map_err(catalog_store_error)?
            .is_some_and(|entry| entry.state == crate::table_catalog::TableCatalogEntryState::Active);
        Ok(exists_status(exists))
    })
}

pub(crate) fn drop_namespace_in_store<'a, S>(store: &'a S, bucket: &'a str, namespace: &'a str) -> BoxFuture<'a, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        store
            .drop_namespace(bucket, namespace)
            .await
            .map_err(catalog_store_namespace_drop_error)
    })
}
