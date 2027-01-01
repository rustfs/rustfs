// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Table, view, ref, metadata-location, maintenance, external-catalog bridge, import, and rollback use cases.

use super::*;
use rustfs_s3_types::s3_error;

const LOG_COMPONENT_TABLE_CATALOG: &str = "table_catalog";
const LOG_SUBSYSTEM_PUBLICATION: &str = "publication";
const EVENT_TABLE_METADATA_DELETE: &str = "table_metadata_delete";

mod purge;
pub(crate) use purge::purge_table_in_store;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TableMetadataMaintenanceRequest {
    #[serde(default, rename = "retain-recent-metadata-files")]
    pub(crate) retain_recent_metadata_files: usize,
    #[serde(default)]
    pub(crate) delete: bool,
    #[serde(default, rename = "snapshot-expiration")]
    pub(crate) snapshot_expiration: Option<crate::table_catalog::TableSnapshotExpirationConfig>,
    #[serde(default, rename = "commit-snapshot-expiration")]
    pub(crate) commit_snapshot_expiration: bool,
    #[serde(default)]
    pub(crate) compaction: Option<crate::table_catalog::TableCompactionPlanningConfig>,
    #[serde(default, rename = "commit-compaction")]
    pub(crate) commit_compaction: bool,
}

pub(crate) fn configured_table_metadata_maintenance_response<'a, B>(
    store: &'a crate::table_catalog::ConfiguredTableCatalogStore<B>,
    metadata_backend: &'a B,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: TableMetadataMaintenanceRequest,
) -> BoxFuture<'a, S3Result<crate::table_catalog::TableMetadataMaintenanceReport>>
where
    B: crate::table_catalog::TableCatalogObjectBackend + Clone,
{
    let crate::table_catalog::ConfiguredTableCatalogStore::ObjectBacked(store) = store;
    table_metadata_maintenance_response(store, metadata_backend, bucket, namespace, table, request)
}

// Authorization has completed before ownership moves to the mutation task. A
// disconnected request must not strand the persisted bucket-wide rename fence.
pub(crate) fn rename_table_response<S>(
    store: S,
    warehouse: String,
    source_namespace: crate::table_catalog::Namespace,
    source_table: crate::table_catalog::IdentifierSegment,
    destination_namespace: crate::table_catalog::Namespace,
    destination_table: crate::table_catalog::IdentifierSegment,
) -> BoxFuture<'static, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + Send + 'static,
{
    Box::pin(async move {
        supervise_catalog_mutation("table rename", async move {
            store
                .rename_table(
                    &warehouse,
                    &source_namespace.public_name(),
                    source_table.as_str(),
                    &destination_namespace.public_name(),
                    destination_table.as_str(),
                )
                .await
                .map_err(catalog_store_error)
        })
        .await
    })
}

pub(crate) fn register_table_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    request: RegisterTableRequest,
    table_bucket_enabled: bool,
) -> BoxFuture<'a, S3Result<RestLoadTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let mut entry = table_entry_from_register_request(bucket, namespace, request)?;
        ensure_table_bucket_entry(store, bucket, table_bucket_enabled).await?;
        let metadata = read_table_metadata_json(metadata_backend, bucket, &entry.metadata_location).await?;
        validate_metadata_table_location_in_bucket(bucket, &metadata)?;
        adopt_registered_metadata_identity(&mut entry, &metadata)?;
        metadata_backend
            .authorize_table_warehouse_location(bucket, &entry.warehouse_location)
            .await
            .map_err(catalog_store_error)?;
        validate_table_metadata_snapshot_graph(metadata_backend, bucket, &entry, None, &metadata).await?;
        store
            .register_table_with_publication(entry.clone(), metadata_backend)
            .await
            .map_err(catalog_store_already_exists_error)?;
        Ok(load_table_response_from_entry(entry, metadata))
    })
}

pub(crate) fn create_table_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    request: CreateTableRequest,
    table_bucket_enabled: bool,
) -> BoxFuture<'a, S3Result<RestCreateTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let staged = request.stage_create;
        let (entry, metadata) = table_entry_from_create_table_request(bucket, namespace, request)?;
        if staged {
            if !table_bucket_enabled {
                return Err(S3Error::from(ApiError::invalid_request(format!("bucket {bucket} is not table-enabled"))));
            }
            get_namespace_response(store, bucket, namespace).await?;
            if store
                .load_table(bucket, &namespace.public_name(), &entry.table)
                .await
                .map_err(catalog_store_error)?
                .is_some()
                || store
                    .load_view(bucket, &namespace.public_name(), &entry.table)
                    .await
                    .map_err(catalog_store_error)?
                    .is_some()
            {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_ALREADY_EXISTS,
                    StatusCode::CONFLICT,
                    format!("catalog object already exists: {}/{}/{}", bucket, namespace.public_name(), entry.table),
                ));
            }
            store
                .ensure_table_warehouse_location_available(&entry)
                .await
                .map_err(catalog_store_already_exists_error)?;
            return Ok(create_table_response_from_entry(entry, metadata, true));
        }
        ensure_table_bucket_entry(store, bucket, table_bucket_enabled).await?;
        crate::table_catalog::TableCommitPublication::begin_table_bucket(metadata_backend, bucket)
            .await
            .map_err(catalog_store_error)?;
        if !crate::table_catalog::TableCommitPublication::holds_table_bucket(metadata_backend, bucket) {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Internal(
                "table creation requires a table-bucket publication fence".to_string(),
            )));
        }
        let _publication_completion = crate::table_catalog::TableCommitPublicationCompletion::new(metadata_backend);
        require_table_bucket_for_publication(store, bucket, metadata_backend).await?;
        let metadata_data = serde_json::to_vec(&metadata)
            .map_err(|err| s3_error!(InternalError, "failed to serialize initial table metadata: {}", err))?;
        metadata_backend
            .put_object_before_publication(
                bucket,
                &entry.metadata_location,
                metadata_data,
                crate::table_catalog::TableCatalogPutPrecondition::IfAbsent,
            )
            .await
            .map_err(catalog_store_already_exists_error)?;
        if let Err(err) = store.register_table_with_publication(entry.clone(), metadata_backend).await {
            remove_unpublished_initial_metadata(metadata_backend, bucket, &entry.metadata_location).await;
            return Err(catalog_store_already_exists_error(err));
        }
        Ok(create_table_response_from_entry(entry, metadata, false))
    })
}

pub(crate) fn create_view_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    request: CreateViewRequest,
    table_bucket_enabled: bool,
) -> BoxFuture<'a, S3Result<RestLoadViewResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let (entry, metadata) = view_entry_from_create_view_request(bucket, namespace, request)?;
        ensure_table_bucket_entry(store, bucket, table_bucket_enabled).await?;
        crate::table_catalog::TableCommitPublication::begin_table_bucket(metadata_backend, bucket)
            .await
            .map_err(catalog_store_error)?;
        if !crate::table_catalog::TableCommitPublication::holds_table_bucket(metadata_backend, bucket) {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Internal(
                "view creation requires a table-bucket publication fence".to_string(),
            )));
        }
        let _publication_completion = crate::table_catalog::TableCommitPublicationCompletion::new(metadata_backend);
        require_table_bucket_for_publication(store, bucket, metadata_backend).await?;
        let metadata_data = serde_json::to_vec(&metadata)
            .map_err(|err| s3_error!(InternalError, "failed to serialize initial view metadata: {}", err))?;
        metadata_backend
            .put_object_before_publication(
                bucket,
                &entry.metadata_location,
                metadata_data,
                crate::table_catalog::TableCatalogPutPrecondition::IfAbsent,
            )
            .await
            .map_err(catalog_store_already_exists_error)?;
        if let Err(err) = store.create_view_with_publication(entry.clone(), metadata_backend).await {
            remove_unpublished_initial_metadata(metadata_backend, bucket, &entry.metadata_location).await;
            return Err(catalog_store_already_exists_error(err));
        }
        Ok(load_view_response_from_entry(entry, metadata))
    })
}

pub(crate) fn read_table_metadata_json<'a>(
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    metadata_location: &'a str,
) -> BoxFuture<'a, S3Result<serde_json::Value>> {
    Box::pin(async move {
        let Some(metadata) = crate::table_catalog::read_table_metadata_value(metadata_backend, bucket, metadata_location)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(s3_error!(InvalidRequest, "table metadata object not found: {metadata_location}"));
        };
        Ok(metadata)
    })
}

pub(crate) fn read_persisted_metadata_json<'a>(
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    metadata_location: &'a str,
    entity: &'a str,
) -> BoxFuture<'a, S3Result<serde_json::Value>> {
    Box::pin(async move {
        read_table_metadata_json(metadata_backend, bucket, metadata_location)
            .await
            .map_err(|_| persisted_metadata_error(entity))
    })
}

pub(crate) fn read_generated_table_metadata_json<'a>(
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    metadata_location: &'a str,
) -> BoxFuture<'a, S3Result<serde_json::Value>> {
    Box::pin(async move {
        let Some(metadata) = crate::table_catalog::read_table_metadata_value(metadata_backend, bucket, metadata_location)
            .await
            .map_err(generated_metadata_error)?
        else {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_REST,
                StatusCode::INTERNAL_SERVER_ERROR,
                "generated metadata object is missing",
            ));
        };
        Ok(metadata)
    })
}

pub(crate) fn validate_table_metadata_snapshot_graph<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    current_metadata: Option<&'a serde_json::Value>,
    metadata: &'a serde_json::Value,
) -> BoxFuture<'a, S3Result<()>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        validate_table_metadata_snapshot_graph_result(metadata_backend, bucket, entry, current_metadata, metadata)
            .await
            .map_err(catalog_store_error)
    })
}

pub(crate) fn validate_table_metadata_snapshot_graph_result<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    current_metadata: Option<&'a serde_json::Value>,
    metadata: &'a serde_json::Value,
) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<()>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let mut target_entry = entry.clone();
        target_entry.warehouse_location = crate::table_catalog::table_metadata_location(metadata)?.to_string();
        if crate::table_catalog::table_warehouse_object_prefix(&target_entry)?
            != crate::table_catalog::table_warehouse_object_prefix(entry)?
        {
            metadata_backend
                .authorize_table_warehouse_location(bucket, &target_entry.warehouse_location)
                .await?;
        }
        let context = crate::table_catalog::TableSnapshotGraphValidationContext::new(metadata_backend, bucket, &target_entry);
        crate::table_catalog::validate_table_snapshot_changes(&context, current_metadata, metadata).await
    })
}

pub(crate) fn validate_table_metadata_snapshot_graph_proof<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    current_metadata: Option<&'a serde_json::Value>,
    metadata: &'a serde_json::Value,
) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::ValidatedIcebergSnapshotGraph>>
where
    B: crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication,
{
    Box::pin(async move {
        let mut target_entry = entry.clone();
        target_entry.warehouse_location = crate::table_catalog::table_metadata_location(metadata)?.to_owned();
        if crate::table_catalog::table_warehouse_object_prefix(&target_entry)?
            != crate::table_catalog::table_warehouse_object_prefix(entry)?
        {
            metadata_backend
                .authorize_table_warehouse_location(bucket, &target_entry.warehouse_location)
                .await?;
        }
        let context = crate::table_catalog::TableSnapshotGraphValidationContext::new(metadata_backend, bucket, &target_entry);
        crate::table_catalog::validate_table_snapshot_changes_with_publication(&context, current_metadata, metadata).await
    })
}

pub(crate) fn list_tables_response<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    uri: &'a http::Uri,
) -> BoxFuture<'a, S3Result<RestListTablesResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let namespace = namespace.public_name();
        let context = RestPageContext {
            resource: TABLE_CATALOG_TABLE_RESOURCE_ROOT,
            warehouse: bucket,
            namespace: Some(&namespace),
        };
        let pagination = rest_pagination_from_query(uri, context)?;
        let page = match pagination.page_request() {
            Some((cursor, limit)) => store
                .list_tables_page(bucket, &namespace, cursor, limit)
                .await
                .map_err(catalog_store_error)?,
            None => crate::table_catalog::TableCatalogListPage {
                entries: store.list_tables(bucket, &namespace).await.map_err(catalog_store_error)?,
                next_cursor: None,
            },
        };
        let next_page_token = pagination
            .next_page_token(page.next_cursor)
            .map_err(iceberg_protocol_to_s3_error)?;
        list_tables_response_from_entries(page.entries, next_page_token)
    })
}

pub(crate) fn load_table_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
) -> BoxFuture<'a, S3Result<RestLoadTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let (entry, metadata) = load_table_entry_and_metadata(store, metadata_backend, bucket, namespace, table).await?;
        Ok(load_table_response_from_entry(entry, metadata))
    })
}

pub(crate) fn load_table_response_with_credentials<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    issuer: &'a dyn TableCredentialIssuer,
    principal: Option<&'a rustfs_credentials::Credentials>,
) -> BoxFuture<'a, S3Result<RestLoadTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let (entry, metadata) = load_table_entry_and_metadata(store, metadata_backend, bucket, namespace, table).await?;
        let response = load_table_response_from_entry(entry.clone(), metadata);
        enrich_load_table_response_with_credentials(response, &entry, issuer, principal).await
    })
}

pub(crate) fn load_table_entry_and_metadata<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
) -> BoxFuture<'a, S3Result<(crate::table_catalog::TableEntry, serde_json::Value)>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let Some(entry) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        let metadata = read_persisted_table_metadata_for_entry(metadata_backend, &entry, &entry.metadata_location, true).await?;
        Ok((entry, metadata))
    })
}

pub(crate) fn list_views_response<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    uri: &'a http::Uri,
) -> BoxFuture<'a, S3Result<RestListViewsResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let namespace = namespace.public_name();
        let context = RestPageContext {
            resource: TABLE_CATALOG_VIEW_RESOURCE_ROOT,
            warehouse: bucket,
            namespace: Some(&namespace),
        };
        let pagination = rest_pagination_from_query(uri, context)?;
        let page = match pagination.page_request() {
            Some((cursor, limit)) => store
                .list_views_page(bucket, &namespace, cursor, limit)
                .await
                .map_err(catalog_store_error)?,
            None => crate::table_catalog::TableCatalogListPage {
                entries: store.list_views(bucket, &namespace).await.map_err(catalog_store_error)?,
                next_cursor: None,
            },
        };
        let next_page_token = pagination
            .next_page_token(page.next_cursor)
            .map_err(iceberg_protocol_to_s3_error)?;
        list_views_response_from_entries(page.entries, next_page_token)
    })
}

pub(crate) fn load_view_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    view: &'a str,
) -> BoxFuture<'a, S3Result<RestLoadViewResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let Some(entry) = store
            .load_view(bucket, &namespace.public_name(), view)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_VIEW, StatusCode::NOT_FOUND, "view not found"));
        };
        let view_name =
            crate::table_catalog::IdentifierSegment::parse(view.to_string()).map_err(|_| persisted_metadata_error("view"))?;
        if !crate::table_catalog::is_valid_view_metadata_location(namespace, &view_name, &entry.metadata_location) {
            return Err(persisted_metadata_error("view"));
        }
        let metadata = read_persisted_metadata_json(metadata_backend, bucket, &entry.metadata_location, "view").await?;
        validate_persisted_view_metadata(&entry, &metadata)?;
        Ok(load_view_response_from_entry(entry, metadata))
    })
}

pub(crate) fn view_exists_status<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    view: &'a str,
) -> BoxFuture<'a, S3Result<StatusCode>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let exists = store
            .load_view(bucket, &namespace.public_name(), view)
            .await
            .map_err(catalog_store_error)?
            .is_some();
        Ok(exists_status(exists))
    })
}

pub(crate) fn replace_view_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    view: &'a str,
    request: RestCommitViewRequest,
) -> BoxFuture<'a, S3Result<RestLoadViewResponse>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        validate_rest_commit_item_counts(&request.requirements, &request.updates)?;
        validate_rest_commit_identifier(request.identifier.as_ref(), namespace, view)?;
        let Some(current) = store
            .load_view(bucket, &namespace.public_name(), view)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_VIEW, StatusCode::NOT_FOUND, "view not found"));
        };
        let view_name = crate::table_catalog::IdentifierSegment::parse(view.to_string())
            .map_err(|err| s3_error!(InvalidRequest, "invalid view name: {}", err))?;
        if !crate::table_catalog::is_valid_view_metadata_location(namespace, &view_name, &current.metadata_location) {
            return Err(persisted_metadata_error("view"));
        }
        let current_metadata = read_persisted_metadata_json(metadata_backend, bucket, &current.metadata_location, "view").await?;
        if request.new_metadata_location.is_some() {
            validate_persisted_view_metadata_identity(&current, &current_metadata)?;
        } else {
            validate_persisted_view_metadata(&current, &current_metadata)?;
        }
        validate_view_commit_requirements(&current_metadata, &request.requirements)?;
        let (next_metadata_location, next_metadata, pending_metadata) = if let Some(new_metadata_location) =
            request.new_metadata_location
        {
            let new_metadata_location = table_metadata_location_for_catalog(bucket, &new_metadata_location)?;
            if !crate::table_catalog::is_valid_view_metadata_location(namespace, &view_name, &new_metadata_location) {
                return Err(s3_error!(InvalidRequest, "metadata location must be inside the view metadata directory"));
            }
            let target_metadata = read_table_metadata_json(metadata_backend, bucket, &new_metadata_location).await?;
            validate_supported_view_metadata(&target_metadata)?;
            validate_metadata_view_location_in_bucket(bucket, &target_metadata)?;
            validate_metadata_matches_current_view_metadata(&current_metadata, &target_metadata)?;
            (new_metadata_location, target_metadata, None)
        } else {
            let next_metadata = apply_view_commit_updates_at(current_metadata.clone(), &request.updates, current_time_millis())?;
            validate_metadata_view_location_in_bucket(bucket, &next_metadata)?;
            validate_metadata_matches_current_view_metadata(&current_metadata, &next_metadata)?;
            let (_, metadata_file_token) = standard_commit_ids(None);
            let next_generation = current.generation.saturating_add(1);
            let next_metadata_location = crate::table_catalog::default_view_metadata_file_path(
                namespace,
                &view_name,
                &next_metadata_file_name(next_generation, &metadata_file_token),
            );
            let next_metadata_data = serde_json::to_vec(&next_metadata)
                .map_err(|err| s3_error!(InternalError, "failed to serialize view metadata update: {}", err))?;
            (next_metadata_location, next_metadata, Some(next_metadata_data))
        };

        let target_warehouse_location = metadata_table_location(&next_metadata)?;
        if target_warehouse_location != current.warehouse_location {
            metadata_backend
                .authorize_view_warehouse_location(bucket, target_warehouse_location)
                .await
                .map_err(catalog_store_error)?;
        }
        if let Some(next_metadata_data) = pending_metadata {
            metadata_backend
                .put_object(
                    bucket,
                    &next_metadata_location,
                    next_metadata_data,
                    crate::table_catalog::TableCatalogPutPrecondition::IfAbsent,
                )
                .await
                .map_err(catalog_store_error)?;
        }
        let expected_metadata_location = request
            .expected_metadata_location
            .as_deref()
            .map(|location| table_metadata_location_for_catalog(bucket, location))
            .transpose()?
            .unwrap_or_else(|| current.metadata_location.clone());
        let table_bucket_fence_required = target_warehouse_location != current.warehouse_location;

        let result = store
            .replace_view_with_publication(
                crate::table_catalog::ViewCommitRequest {
                    table_bucket: bucket.to_string(),
                    namespace: namespace.public_name(),
                    view: view.to_string(),
                    expected_version_token: request
                        .expected_version_token
                        .unwrap_or_else(|| current.version_token.clone()),
                    expected_metadata_location,
                    new_metadata_location: next_metadata_location,
                },
                table_bucket_fence_required,
                metadata_backend,
            )
            .await
            .map_err(catalog_store_error)?;
        Ok(load_view_response_from_entry(result.view, next_metadata))
    })
}

pub(crate) fn table_exists_status<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
) -> BoxFuture<'a, S3Result<StatusCode>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let exists = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
            .is_some();
        Ok(exists_status(exists))
    })
}

pub(crate) fn load_credentials_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    issuer: &'a dyn TableCredentialIssuer,
    principal: Option<&'a rustfs_credentials::Credentials>,
) -> BoxFuture<'a, S3Result<RestLoadCredentialsResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let Some(entry) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        let metadata = if issuer.enabled() {
            read_persisted_table_metadata_for_entry(metadata_backend, &entry, &entry.metadata_location, true).await?
        } else {
            serde_json::Value::Null
        };
        load_credentials_response_from_entry(&entry, &metadata, issuer, principal).await
    })
}

pub(crate) fn get_table_metadata_location_response<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
) -> BoxFuture<'a, S3Result<TableMetadataLocationResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let Some(entry) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        Ok(table_metadata_location_response_from_entry(entry))
    })
}

pub(crate) fn publish_table_commit<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication),
    table_bucket_fence_required: bool,
    request: crate::table_catalog::TableCommitRequest,
    graph: Option<crate::table_catalog::ValidatedIcebergSnapshotGraph>,
) -> BoxFuture<'a, S3Result<crate::table_catalog::TableCommitResult>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        // Real request backends acquire the migration permit here, before the store chooses its
        // inline/child route. Nested publication reuses that same permit and preparation budget.
        let _bucket_publication_completion =
            if table_bucket_fence_required || metadata_backend.acquires_catalog_migration_read_permit() {
                metadata_backend
                    .begin_table_bucket_commit_publication(&request.table_bucket)
                    .await
                    .map_err(catalog_store_error)?;
                Some(crate::table_catalog::TableCommitPublicationCompletion::new(metadata_backend))
            } else {
                None
            };
        match graph {
            Some(graph) => {
                store
                    .commit_table_with_validated_graph(request, graph, metadata_backend)
                    .await
            }
            None => store.commit_table_with_publication(request, metadata_backend).await,
        }
        .map_err(catalog_store_error)
    })
}

async fn table_still_matches_staged_base<S>(
    store: &S,
    current: &crate::table_catalog::TableEntry,
    commit: &crate::table_catalog::CommitLogEntry,
) -> S3Result<bool>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    if !crate::table_catalog::table_matches_staged_base(current, commit) {
        return Ok(false);
    }
    let Some(fresh) = store
        .load_table(&current.table_bucket, &current.namespace, &current.table)
        .await
        .map_err(catalog_store_error)?
    else {
        return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
    };
    Ok(crate::table_catalog::table_matches_staged_base(&fresh, commit))
}

async fn commit_will_publish<S>(
    store: &S,
    current: &crate::table_catalog::TableEntry,
    commit: &crate::table_catalog::CommitLogEntry,
) -> S3Result<bool>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Ok(matches!(commit.status, crate::table_catalog::CommitLogStatus::Staged)
        && table_still_matches_staged_base(store, current, commit).await?)
}

fn external_catalog_bridge_matches_target(
    existing: &crate::table_catalog::ExternalCatalogBridgeEntry,
    target: &crate::table_catalog::ExternalCatalogBridgeEntry,
) -> bool {
    let mut normalized_existing = existing.clone();
    normalized_existing.created_at = target.created_at.clone();
    normalized_existing.updated_at = target.updated_at.clone();
    normalized_existing == *target
}

async fn prepare_explicit_commit_retry<S>(
    store: &S,
    current: &crate::table_catalog::TableEntry,
    existing_commit: Option<&crate::table_catalog::CommitLogEntry>,
    request: &mut crate::table_catalog::TableCommitRequest,
    fingerprint: String,
) -> S3Result<bool>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    let Some(commit) = existing_commit else {
        request.request_fingerprint = Some(fingerprint);
        return Ok(false);
    };
    if commit
        .request_fingerprint
        .as_deref()
        .is_some_and(|stored| stored != fingerprint)
    {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_COMMIT_FAILED,
            StatusCode::CONFLICT,
            "commit retry does not match the original request",
        ));
    }
    request.request_fingerprint.clone_from(&commit.request_fingerprint);
    if commit.version != crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION
        || commit.commit_id != request.commit_id
        || commit.idempotency_key != request.idempotency_key
        || commit.table_id != current.table_id
        || commit.operation != request.operation
        || commit.expected_version_token != request.expected_version_token
        || commit.previous_metadata_location != request.expected_metadata_location
        || commit.new_metadata_location != request.new_metadata_location
        || commit.writer != request.writer
    {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_COMMIT_FAILED,
            StatusCode::CONFLICT,
            "commit retry does not match the original request",
        ));
    }
    if matches!(commit.status, crate::table_catalog::CommitLogStatus::Failed) {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_COMMIT_FAILED,
            StatusCode::CONFLICT,
            "failed commit record cannot be replayed",
        ));
    }
    if commit.request_fingerprint.as_deref() != Some(fingerprint.as_str())
        || !crate::table_catalog::commit_log_matches_request(commit, request, &current.table_id)
    {
        return Ok(false);
    }
    Ok(!commit_will_publish(store, current, commit).await?)
}

pub(crate) fn update_table_metadata_location_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication),
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: UpdateTableMetadataLocationRequest,
) -> BoxFuture<'a, S3Result<TableMetadataLocationResponse>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        let Some(current) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        let metadata_location = table_metadata_location_for_catalog(bucket, &request.metadata_location)?;
        if !crate::table_catalog::is_valid_table_metadata_location_for_entry(&current, &metadata_location) {
            return Err(s3_error!(InvalidRequest, "metadata location must be inside the table metadata directory"));
        }
        let existing_commit = table_commit_for_retry_ids(
            store,
            bucket,
            &current.table_id,
            request.commit_id.as_deref(),
            request.idempotency_key.as_deref(),
        )
        .await?;
        let previous_metadata_location = existing_commit
            .as_ref()
            .map_or_else(|| current.metadata_location.clone(), |commit| commit.previous_metadata_location.clone());
        let commit_id = request
            .commit_id
            .or_else(|| existing_commit.as_ref().map(|commit| commit.commit_id.clone()))
            .or_else(|| request.idempotency_key.clone())
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let mut commit_request = crate::table_catalog::TableCommitRequest {
            request_fingerprint: None,
            table_bucket: bucket.to_string(),
            namespace: namespace.public_name(),
            table: table.to_string(),
            commit_id,
            idempotency_key: request.idempotency_key,
            operation: "update-metadata-location".to_string(),
            expected_version_token: request.version_token,
            expected_metadata_location: previous_metadata_location,
            new_metadata_location: metadata_location,
            requirements: Vec::new(),
            writer: Some("rustfs-metadata-location-api".to_string()),
        };
        let explicit_fp = explicit_commit_request_fingerprint(&commit_request)?;
        if prepare_explicit_commit_retry(store, &current, existing_commit.as_ref(), &mut commit_request, explicit_fp).await? {
            let result = publish_table_commit(store, metadata_backend, false, commit_request, None).await?;
            return Ok(table_metadata_location_response_from_entry(result.table));
        }
        let previous_metadata = read_persisted_table_metadata_for_entry(
            metadata_backend,
            &current,
            &commit_request.expected_metadata_location,
            existing_commit.is_none(),
        )
        .await?;
        let target_metadata = read_table_metadata_json(metadata_backend, bucket, &commit_request.new_metadata_location).await?;
        if let Some(commit) = &existing_commit {
            commit_request.requirements = replay_commit_requirements(commit, &[], &target_metadata)?;
            if !crate::table_catalog::commit_log_matches_request(commit, &commit_request, &current.table_id) {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_COMMIT_FAILED,
                    StatusCode::CONFLICT,
                    "commit retry does not match the original request",
                ));
            }
        }
        validate_metadata_table_location_in_bucket(bucket, &target_metadata)?;
        let table_bucket_fence_required = table_warehouse_location_changes(&current, &target_metadata)?;
        validate_metadata_matches_current_metadata(&previous_metadata, &target_metadata)?;
        let will_publish = match existing_commit.as_ref() {
            Some(commit) => commit_will_publish(store, &current, commit).await?,
            None => true,
        };
        let graph = if will_publish {
            observe_target_metadata_history(
                metadata_backend,
                &current,
                Some((&previous_metadata, &commit_request.expected_metadata_location)),
                &commit_request.new_metadata_location,
                &target_metadata,
            )
            .await?;
            Some(
                validate_table_metadata_snapshot_graph_proof(
                    metadata_backend,
                    bucket,
                    &current,
                    Some(&previous_metadata),
                    &target_metadata,
                )
                .await
                .map_err(catalog_store_error)?,
            )
        } else {
            None
        };
        let result = publish_table_commit(
            store,
            metadata_backend,
            will_publish && table_bucket_fence_required,
            commit_request,
            graph,
        )
        .await?;
        Ok(table_metadata_location_response_from_entry(result.table))
    })
}

pub(crate) fn commit_table_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + TableCommitGraphPublication),
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    mut request: RestCommitTableRequest,
) -> BoxFuture<'a, S3Result<RestCommitTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        validate_rest_commit_item_counts(&request.requirements, &request.updates)?;
        validate_rest_commit_identifier(request.identifier.as_ref(), namespace, table)?;
        if request.new_metadata_location.is_none() {
            return standard_commit_table_response(store, metadata_backend, bucket, namespace, table, request).await;
        }

        let Some(current) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        let existing_commit = table_commit_for_retry(store, bucket, &current.table_id, &request).await?;
        if request.commit_id.is_none()
            && let Some(existing_commit) = existing_commit.as_ref()
        {
            request.commit_id = Some(existing_commit.commit_id.clone());
        }
        let client_requirements = request.requirements.clone();
        let mut request = table_commit_request_from_rest_request(bucket, namespace, table, request)?;
        let explicit_fp = explicit_commit_request_fingerprint(&request)?;
        let can_replay =
            prepare_explicit_commit_retry(store, &current, existing_commit.as_ref(), &mut request, explicit_fp).await?;
        if !crate::table_catalog::is_valid_table_metadata_location_for_entry(&current, &request.new_metadata_location) {
            return Err(s3_error!(InvalidRequest, "metadata location must be inside the table metadata directory"));
        }
        if can_replay {
            let result = publish_table_commit(store, metadata_backend, false, request, None).await?;
            let metadata =
                read_persisted_table_metadata_for_entry(metadata_backend, &result.table, &result.table.metadata_location, true)
                    .await?;
            return Ok(commit_table_response_from_result(result, metadata));
        }
        let target_metadata = read_table_metadata_json(metadata_backend, bucket, &request.new_metadata_location).await?;
        validate_metadata_table_location_in_bucket(bucket, &target_metadata)?;
        let table_bucket_fence_required = table_warehouse_location_changes(&current, &target_metadata)?;
        if let Some(existing_commit) = existing_commit {
            request.requirements = replay_commit_requirements(&existing_commit, &client_requirements, &target_metadata)?;
            if !crate::table_catalog::commit_log_matches_request(&existing_commit, &request, &current.table_id) {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_COMMIT_FAILED,
                    StatusCode::CONFLICT,
                    "commit retry does not match the original request",
                ));
            }
            let previous_metadata = read_persisted_table_metadata_for_entry(
                metadata_backend,
                &current,
                &existing_commit.previous_metadata_location,
                false,
            )
            .await?;
            validate_table_commit_requirements(&previous_metadata, &client_requirements)?;
            validate_metadata_matches_current_metadata(&previous_metadata, &target_metadata)?;
            let will_publish = commit_will_publish(store, &current, &existing_commit).await?;
            let graph = if will_publish {
                observe_target_metadata_history(
                    metadata_backend,
                    &current,
                    Some((&previous_metadata, &existing_commit.previous_metadata_location)),
                    &request.new_metadata_location,
                    &target_metadata,
                )
                .await?;
                Some(
                    validate_table_metadata_snapshot_graph_proof(
                        metadata_backend,
                        bucket,
                        &current,
                        Some(&previous_metadata),
                        &target_metadata,
                    )
                    .await
                    .map_err(catalog_store_error)?,
                )
            } else {
                None
            };
            let committed_metadata_location = request.new_metadata_location.clone();
            let result =
                publish_table_commit(store, metadata_backend, will_publish && table_bucket_fence_required, request, graph)
                    .await?;
            return commit_table_replay_response(metadata_backend, bucket, result, &committed_metadata_location, target_metadata)
                .await;
        }
        let current_metadata =
            read_persisted_table_metadata_for_entry(metadata_backend, &current, &current.metadata_location, true).await?;
        validate_metadata_matches_current_metadata(&current_metadata, &target_metadata)?;
        observe_target_metadata_history(
            metadata_backend,
            &current,
            Some((&current_metadata, &current.metadata_location)),
            &request.new_metadata_location,
            &target_metadata,
        )
        .await?;
        validate_table_commit_requirements(&current_metadata, &client_requirements)?;
        let graph = validate_table_metadata_snapshot_graph_proof(
            metadata_backend,
            bucket,
            &current,
            Some(&current_metadata),
            &target_metadata,
        )
        .await
        .map_err(catalog_store_error)?;
        let result = publish_table_commit(store, metadata_backend, table_bucket_fence_required, request, Some(graph)).await?;
        Ok(commit_table_response_from_result(result, target_metadata))
    })
}

pub(crate) fn standard_commit_table_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + TableCommitGraphPublication),
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: RestCommitTableRequest,
) -> BoxFuture<'a, S3Result<RestCommitTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        let current = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?;
        let Some(current) = current else {
            if request_has_assert_create_requirement(&request) {
                return commit_staged_table_create_response(store, metadata_backend, bucket, namespace, table, request).await;
            }
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        if let Some(response) =
            replay_standard_table_commit(store, metadata_backend, bucket, namespace, table, &current, &request).await?
        {
            return Ok(response);
        }
        let current_metadata =
            read_persisted_table_metadata_for_entry(metadata_backend, &current, &current.metadata_location, true).await?;
        validate_table_commit_requirements(&current_metadata, &request.requirements)?;
        let expected_metadata = current_metadata.clone();
        let previous_metadata_location = table_metadata_location_for_client(bucket, &current.metadata_location);
        let commit_timestamp_ms = current_time_millis();
        let retention_enabled = metadata_backend.metadata_log_retention_fleet_confirmed();
        let mut next_metadata = apply_table_commit_updates_at_with_trim(
            current_metadata,
            &request.updates,
            &previous_metadata_location,
            commit_timestamp_ms,
            retention_enabled,
        )?;
        validate_metadata_table_location_in_bucket(bucket, &next_metadata)?;
        validate_metadata_identity_matches_current_metadata(&expected_metadata, &next_metadata)?;
        let mut graph = validate_table_metadata_snapshot_graph_proof(
            metadata_backend,
            bucket,
            &current,
            Some(&expected_metadata),
            &next_metadata,
        )
        .await
        .map_err(|err| match err {
            crate::table_catalog::TableCatalogStoreError::Invalid(message) => s3_error!(InvalidRequest, "{}", message),
            err => catalog_store_error(err),
        })?;
        validate_table_snapshot_commit_conflicts(metadata_backend, bucket, &current, &expected_metadata, &request.updates)
            .await?;
        validate_metadata_matches_current_metadata(&expected_metadata, &next_metadata)?;
        let request_fingerprint = Some(standard_commit_request_fingerprint(&request)?);
        let (commit_id, metadata_file_token) = standard_commit_ids(request.commit_id.or_else(|| request.idempotency_key.clone()));
        let next_generation = current.generation.saturating_add(1);
        let mut next_metadata_location = crate::table_catalog::table_metadata_file_path_for_entry(
            &current,
            &next_metadata_file_name(next_generation, &metadata_file_token),
        )
        .map_err(catalog_store_error)?;
        let mut using_table_scoped_location = false;
        loop {
            let metadata_data = serde_json::to_vec(&next_metadata)
                .map_err(|err| s3_error!(InternalError, "failed to serialize table metadata update: {}", err))?;
            match metadata_backend
                .put_object(
                    bucket,
                    &next_metadata_location,
                    metadata_data,
                    crate::table_catalog::TableCatalogPutPrecondition::IfAbsent,
                )
                .await
            {
                Ok(()) => {
                    let persisted_metadata =
                        read_generated_table_metadata_json(metadata_backend, bucket, &next_metadata_location).await?;
                    if persisted_metadata != next_metadata {
                        return Err(iceberg_rest_error(
                            ICEBERG_ERROR_COMMIT_FAILED,
                            StatusCode::CONFLICT,
                            "generated metadata changed before catalog publication",
                        ));
                    }
                    break;
                }
                Err(crate::table_catalog::TableCatalogStoreError::Conflict(_)) => {
                    let persisted_metadata =
                        read_generated_table_metadata_json(metadata_backend, bucket, &next_metadata_location).await?;
                    match compare_generated_metadata_with_standard_commit(
                        &persisted_metadata,
                        &expected_metadata,
                        &request.updates,
                        &previous_metadata_location,
                    )? {
                        GeneratedMetadataComparison::MatchingCommit => {
                            graph = if persisted_metadata.get("metadata-log") == next_metadata.get("metadata-log") {
                                graph
                                    .rebind_after_matching_commit(&persisted_metadata)
                                    .map_err(catalog_store_error)?
                            } else {
                                // The legacy metadata log changes the content bound to the graph proof.
                                validate_table_metadata_snapshot_graph_proof(
                                    metadata_backend,
                                    bucket,
                                    &current,
                                    Some(&expected_metadata),
                                    &persisted_metadata,
                                )
                                .await
                                .map_err(catalog_store_error)?
                            };
                            next_metadata = persisted_metadata;
                            break;
                        }
                        GeneratedMetadataComparison::DifferentTable if using_table_scoped_location => {
                            return Err(iceberg_rest_error(
                                ICEBERG_ERROR_REST,
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "table-scoped metadata location contains another table",
                            ));
                        }
                        GeneratedMetadataComparison::DifferentTable => {
                            next_metadata_location = crate::table_catalog::table_metadata_file_path_for_entry(
                                &current,
                                &table_scoped_metadata_file_name(next_generation, &current.table_id, &metadata_file_token),
                            )
                            .map_err(catalog_store_error)?;
                            using_table_scoped_location = true;
                        }
                    }
                }
                Err(err) => return Err(catalog_store_error(err)),
            }
        }
        let operation = request.operation.unwrap_or_else(|| table_commit_operation(&next_metadata));
        let table_bucket_fence_required = table_warehouse_location_changes(&current, &next_metadata)?;

        let commit_request = crate::table_catalog::TableCommitRequest {
            request_fingerprint,
            table_bucket: bucket.to_string(),
            namespace: namespace.public_name(),
            table: table.to_string(),
            commit_id,
            idempotency_key: request.idempotency_key,
            operation,
            expected_version_token: current.version_token,
            expected_metadata_location: current.metadata_location,
            new_metadata_location: next_metadata_location.clone(),
            requirements: request.requirements,
            writer: request.writer,
        };
        let result =
            publish_table_commit(store, metadata_backend, table_bucket_fence_required, commit_request, Some(graph)).await?;
        // A concurrent gate-off winner may have published the metadata without a fingerprint.
        if retention_enabled && result.commit_log.request_fingerprint.is_some() {
            cleanup_dropped_metadata_after_commit(
                store,
                metadata_backend,
                &result.table,
                &expected_metadata,
                &previous_metadata_location,
                &next_metadata,
                &next_metadata_location,
            )
            .await;
        }
        Ok(commit_table_response_from_result(result, next_metadata))
    })
}

async fn cleanup_dropped_metadata_after_commit(
    store: &(impl crate::table_catalog::IcebergCatalogCommit + ?Sized),
    authorizer: &dyn crate::table_catalog::PostCommitMetadataCleanupAuthorizer,
    entry: &crate::table_catalog::TableEntry,
    previous_metadata: &serde_json::Value,
    previous_metadata_location: &str,
    committed_metadata: &serde_json::Value,
    committed_metadata_location: &str,
) {
    if entry.metadata_location != committed_metadata_location {
        return;
    }

    let dropped = crate::table_catalog::metadata_files_dropped_after_commit(
        entry,
        previous_metadata,
        previous_metadata_location,
        committed_metadata,
        committed_metadata_location,
    );
    if store
        .cleanup_dropped_metadata_after_commit(entry, dropped, authorizer)
        .await
        .is_err()
    {
        tracing::warn!(
            event = EVENT_TABLE_METADATA_DELETE,
            component = LOG_COMPONENT_TABLE_CATALOG,
            subsystem = LOG_SUBSYSTEM_PUBLICATION,
            result = "batch_failed",
            warehouse = %entry.table_bucket,
            "Post-commit metadata cleanup"
        );
    }
}

pub(crate) fn commit_staged_table_create_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: RestCommitTableRequest,
) -> BoxFuture<'a, S3Result<RestCommitTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        validate_create_table_commit_requirements(&request.requirements)?;
        get_namespace_response(store, bucket, namespace).await?;
        if store
            .load_view(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
            .is_some()
        {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_ALREADY_EXISTS,
                StatusCode::CONFLICT,
                format!("catalog object already exists: {}/{}/{}", bucket, namespace.public_name(), table),
            ));
        }
        let commit_timestamp_ms = current_time_millis();
        let metadata = apply_table_create_updates_at(&request.updates, commit_timestamp_ms)?;
        validate_metadata_table_location_in_bucket(bucket, &metadata)?;

        let table = crate::table_catalog::IdentifierSegment::parse(table.to_string())
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid table name: {err}"))))?;
        let (commit_id, _) = standard_commit_ids(request.commit_id.or(request.idempotency_key));
        let table_id = Uuid::new_v4().to_string();
        let metadata_location =
            crate::table_catalog::default_table_metadata_file_path(namespace, &table, &next_metadata_file_name(1, &table_id));
        let properties = serde_json::from_value::<BTreeMap<String, String>>(
            metadata
                .get("properties")
                .cloned()
                .unwrap_or_else(|| serde_json::Value::Object(serde_json::Map::new())),
        )
        .map_err(|_| S3Error::from(ApiError::invalid_request("table property values must be strings")))?;
        let mut entry = crate::table_catalog::TableEntry {
            purge: None,
            vector_head_binding: None,
            vector_index_definition: None,
            vector_maintenance_binding: None,
            version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
            table_bucket: bucket.to_string(),
            namespace: namespace.public_name(),
            table: table.as_str().to_string(),
            table_id,
            table_uuid: Uuid::new_v4().to_string(),
            format: "ICEBERG".to_string(),
            format_version: 1,
            warehouse_location: metadata_table_location(&metadata)?.to_string(),
            metadata_location,
            version_token: format!("token-{}", Uuid::new_v4()),
            generation: 1,
            state: crate::table_catalog::TableCatalogEntryState::Active,
            properties,
            created_at: None,
            updated_at: None,
        };
        adopt_registered_metadata_identity(&mut entry, &metadata)?;
        metadata_backend
            .authorize_table_warehouse_location(bucket, &entry.warehouse_location)
            .await
            .map_err(catalog_store_error)?;
        validate_table_metadata_snapshot_graph(metadata_backend, bucket, &entry, None, &metadata).await?;

        ensure_table_bucket_entry(store, bucket, true).await?;
        crate::table_catalog::TableCommitPublication::begin_table_bucket(metadata_backend, bucket)
            .await
            .map_err(catalog_store_error)?;
        if !crate::table_catalog::TableCommitPublication::holds_table_bucket(metadata_backend, bucket) {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Internal(
                "staged table creation requires a table-bucket publication fence".to_string(),
            )));
        }
        let _publication_completion = crate::table_catalog::TableCommitPublicationCompletion::new(metadata_backend);
        require_table_bucket_for_publication(store, bucket, metadata_backend).await?;
        let metadata_data = serde_json::to_vec(&metadata).map_err(|err| {
            S3Error::with_message(S3ErrorCode::InternalError, format!("failed to serialize initial table metadata: {err}"))
        })?;
        metadata_backend
            .put_object_before_publication(
                bucket,
                &entry.metadata_location,
                metadata_data,
                crate::table_catalog::TableCatalogPutPrecondition::IfAbsent,
            )
            .await
            .map_err(catalog_store_already_exists_error)?;
        if let Err(err) = store.register_table_with_publication(entry.clone(), metadata_backend).await {
            remove_unpublished_initial_metadata(metadata_backend, bucket, &entry.metadata_location).await;
            return Err(catalog_store_already_exists_error(err));
        }

        Ok(RestCommitTableResponse {
            metadata_location: table_metadata_location_for_client(bucket, &entry.metadata_location),
            metadata: table_metadata_for_client(bucket, metadata),
            version_token: entry.version_token,
            generation: entry.generation,
            commit_id,
        })
    })
}

pub(crate) fn table_commit_for_retry<'a, S>(
    store: &'a S,
    bucket: &'a str,
    table_id: &'a str,
    request: &'a RestCommitTableRequest,
) -> BoxFuture<'a, S3Result<Option<crate::table_catalog::CommitLogEntry>>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        table_commit_for_retry_ids(store, bucket, table_id, request.commit_id.as_deref(), request.idempotency_key.as_deref())
            .await
    })
}

pub(crate) fn table_commit_for_retry_ids<'a, S>(
    store: &'a S,
    bucket: &'a str,
    table_id: &'a str,
    commit_id: Option<&'a str>,
    idempotency_key: Option<&'a str>,
) -> BoxFuture<'a, S3Result<Option<crate::table_catalog::CommitLogEntry>>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let by_commit_id = match commit_id {
            Some(commit_id) => store
                .get_commit_by_id(bucket, table_id, commit_id)
                .await
                .map_err(catalog_store_error)?,
            None => None,
        };
        let by_idempotency_key = match idempotency_key {
            Some(idempotency_key) => store
                .get_commit_by_idempotency_key(bucket, table_id, idempotency_key)
                .await
                .map_err(catalog_store_error)?,
            None => None,
        };
        if let (Some(by_commit_id), Some(by_idempotency_key)) = (&by_commit_id, &by_idempotency_key)
            && !crate::table_catalog::commit_logs_share_recovery_payload(by_commit_id, by_idempotency_key)
        {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_COMMIT_FAILED,
                StatusCode::CONFLICT,
                "commit id and idempotency key identify different commit payloads",
            ));
        }
        Ok(by_commit_id.or(by_idempotency_key))
    })
}

pub(crate) fn replay_commit_requirements(
    commit: &crate::table_catalog::CommitLogEntry,
    client_requirements: &[serde_json::Value],
    target_metadata: &serde_json::Value,
) -> S3Result<Vec<serde_json::Value>> {
    if commit.requirements == client_requirements {
        return Ok(client_requirements.to_vec());
    }
    let mut requirements = client_requirements.to_vec();
    requirements.push(metadata_digest_requirement(target_metadata)?);
    if commit.requirements != requirements {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_COMMIT_FAILED,
            StatusCode::CONFLICT,
            "commit retry requirements do not match the original commit",
        ));
    }
    Ok(requirements)
}

pub(crate) fn commit_table_replay_response<'a>(
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    result: crate::table_catalog::TableCommitResult,
    committed_metadata_location: &'a str,
    committed_metadata: serde_json::Value,
) -> BoxFuture<'a, S3Result<RestCommitTableResponse>> {
    Box::pin(async move {
        let metadata = if result.table.metadata_location == committed_metadata_location {
            committed_metadata
        } else {
            if !crate::table_catalog::is_valid_table_metadata_location_for_entry(&result.table, &result.table.metadata_location) {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_REST,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "persisted table metadata location is outside the protected table metadata directory",
                ));
            }
            read_table_metadata_json(metadata_backend, bucket, &result.table.metadata_location).await?
        };
        validate_persisted_table_metadata(&result.table, &metadata, true)?;
        Ok(commit_table_response_from_result(result, metadata))
    })
}

pub(super) fn standard_commit_request_fingerprint(request: &RestCommitTableRequest) -> S3Result<String> {
    crate::table_catalog::canonical_json_sha256(&serde_json::json!({
        "version": 1,
        "expected_version_token": request.expected_version_token,
        "expected_metadata_location": request.expected_metadata_location,
        "operation": request.operation,
        "writer": request.writer,
        "requirements": request.requirements,
        "updates": request.updates,
    }))
    .map_err(catalog_store_error)
}

pub(crate) fn replay_standard_table_commit<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication),
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    current: &'a crate::table_catalog::TableEntry,
    request: &'a RestCommitTableRequest,
) -> BoxFuture<'a, S3Result<Option<RestCommitTableResponse>>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        let Some(commit) = table_commit_for_retry(store, bucket, &current.table_id, request).await? else {
            return Ok(None);
        };
        if request
            .commit_id
            .as_deref()
            .is_some_and(|commit_id| commit_id != commit.commit_id)
            || request.idempotency_key != commit.idempotency_key
            || request.writer != commit.writer
        {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_COMMIT_FAILED,
                StatusCode::CONFLICT,
                "commit retry does not match the original request",
            ));
        }

        if matches!(commit.status, crate::table_catalog::CommitLogStatus::Failed) {
            return Err(iceberg_rest_error(ICEBERG_ERROR_COMMIT_FAILED, StatusCode::CONFLICT, "commit has failed"));
        }

        let request_fingerprint = standard_commit_request_fingerprint(request)?;
        if let Some(expected_fingerprint) = commit.request_fingerprint.as_deref() {
            if request_fingerprint != expected_fingerprint
                || request
                    .operation
                    .as_deref()
                    .is_some_and(|operation| operation != commit.operation)
            {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_COMMIT_FAILED,
                    StatusCode::CONFLICT,
                    "commit retry does not match the original request",
                ));
            }
            if !commit_will_publish(store, current, &commit).await? {
                let result = publish_table_commit(
                    store,
                    metadata_backend,
                    false,
                    crate::table_catalog::TableCommitRequest {
                        table_bucket: bucket.to_string(),
                        namespace: namespace.public_name(),
                        table: table.to_string(),
                        commit_id: commit.commit_id,
                        idempotency_key: commit.idempotency_key,
                        operation: commit.operation,
                        expected_version_token: commit.expected_version_token,
                        expected_metadata_location: commit.previous_metadata_location,
                        new_metadata_location: commit.new_metadata_location,
                        requirements: commit.requirements,
                        writer: commit.writer,
                        request_fingerprint: commit.request_fingerprint,
                    },
                    None,
                )
                .await?;
                let metadata = read_persisted_table_metadata_for_entry(
                    metadata_backend,
                    &result.table,
                    &result.table.metadata_location,
                    true,
                )
                .await?;
                return Ok(Some(commit_table_response_from_result(result, metadata)));
            }
        }

        let previous_metadata =
            read_persisted_table_metadata_for_entry(metadata_backend, current, &commit.previous_metadata_location, false).await?;
        validate_table_commit_requirements(&previous_metadata, &request.requirements)?;
        let target_metadata = read_table_metadata_json(metadata_backend, bucket, &commit.new_metadata_location).await?;
        validate_metadata_table_location_in_bucket(bucket, &target_metadata)?;
        let commit_timestamp_ms = target_metadata
            .get("last-updated-ms")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| s3_error!(InvalidRequest, "committed metadata is missing last-updated-ms"))?;
        let previous_metadata_location = table_metadata_location_for_client(bucket, &commit.previous_metadata_location);
        if !standard_commit_metadata_matches(
            &previous_metadata,
            &request.updates,
            &previous_metadata_location,
            commit_timestamp_ms,
            &target_metadata,
        )? {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_COMMIT_FAILED,
                StatusCode::CONFLICT,
                "commit retry updates do not match the original commit",
            ));
        }
        let operation = request
            .operation
            .clone()
            .unwrap_or_else(|| table_commit_operation(&target_metadata));
        if operation != commit.operation {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_COMMIT_FAILED,
                StatusCode::CONFLICT,
                "commit retry operation does not match the original commit",
            ));
        }
        let will_publish = commit_will_publish(store, current, &commit).await?;
        let graph = if will_publish {
            let graph = validate_table_metadata_snapshot_graph_proof(
                metadata_backend,
                bucket,
                current,
                Some(&previous_metadata),
                &target_metadata,
            )
            .await
            .map_err(|err| match err {
                crate::table_catalog::TableCatalogStoreError::Invalid(message) => s3_error!(InvalidRequest, "{}", message),
                err => catalog_store_error(err),
            })?;
            validate_table_snapshot_commit_conflicts(metadata_backend, bucket, current, &previous_metadata, &request.updates)
                .await?;
            Some(graph)
        } else {
            None
        };
        let requirements = replay_commit_requirements(&commit, &request.requirements, &target_metadata)?;
        let committed_metadata_location = commit.new_metadata_location.clone();
        let table_bucket_fence_required = will_publish && table_warehouse_location_changes(current, &target_metadata)?;
        let result = publish_table_commit(
            store,
            metadata_backend,
            table_bucket_fence_required,
            crate::table_catalog::TableCommitRequest {
                request_fingerprint: commit.request_fingerprint,
                table_bucket: bucket.to_string(),
                namespace: namespace.public_name(),
                table: table.to_string(),
                commit_id: commit.commit_id,
                idempotency_key: request.idempotency_key.clone(),
                operation,
                expected_version_token: commit.expected_version_token,
                expected_metadata_location: commit.previous_metadata_location,
                new_metadata_location: commit.new_metadata_location,
                requirements,
                writer: request.writer.clone(),
            },
            graph,
        )
        .await?;
        Ok(Some(
            commit_table_replay_response(metadata_backend, bucket, result, &committed_metadata_location, target_metadata).await?,
        ))
    })
}

pub(crate) fn drop_table_in_store<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
) -> BoxFuture<'a, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        store
            .drop_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)
    })
}

pub(crate) fn drop_view_in_store<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    view: &'a str,
) -> BoxFuture<'a, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        store
            .drop_view(bucket, &namespace.public_name(), view)
            .await
            .map_err(catalog_store_error)
    })
}

pub(crate) fn table_metadata_maintenance_response<'a, B>(
    store: &'a crate::table_catalog::ObjectTableCatalogStore<B>,
    metadata_backend: &'a B,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: TableMetadataMaintenanceRequest,
) -> BoxFuture<'a, S3Result<crate::table_catalog::TableMetadataMaintenanceReport>>
where
    B: crate::table_catalog::TableCatalogObjectBackend + Clone,
{
    Box::pin(async move {
        if request.delete && request.commit_snapshot_expiration {
            return Err(s3_error!(
                InvalidRequest,
                "snapshot expiration commit cannot be combined with metadata deletion"
            ));
        }
        if request.delete && request.commit_compaction {
            return Err(s3_error!(InvalidRequest, "compaction commit cannot be combined with metadata deletion"));
        }
        if request.commit_snapshot_expiration && request.commit_compaction {
            return Err(s3_error!(
                InvalidRequest,
                "compaction commit cannot be combined with snapshot expiration commit"
            ));
        }
        if request.commit_compaction && request.compaction.is_none() {
            return Err(s3_error!(InvalidRequest, "commit-compaction requires a compaction request"));
        }

        let snapshot_expiration_request = request.snapshot_expiration;
        let commit_snapshot_expiration = request.commit_snapshot_expiration;
        let compaction_request = request.compaction;
        let commit_compaction = request.commit_compaction;
        let compaction = match compaction_request {
            Some(config) if commit_compaction => {
                let publication_backend = TableCommitObjectBackend::preauthorized(metadata_backend.clone());
                Some(
                    store
                        .commit_table_compaction_with_publication_and_retention_gate(
                            (&publication_backend, &publication_backend),
                            bucket,
                            &namespace.public_name(),
                            table,
                            config,
                            publication_backend.metadata_log_retention_fleet_confirmed(),
                        )
                        .await
                        .map_err(catalog_store_error)?,
                )
            }
            Some(config) => Some(
                store
                    .plan_table_compaction(bucket, &namespace.public_name(), table, config)
                    .await
                    .map_err(catalog_store_error)?,
            ),
            None => None,
        };
        let (snapshot_expiration_plan, snapshot_publication_backend) = match snapshot_expiration_request {
            Some(config) if commit_snapshot_expiration => {
                let publication_backend = TableCommitObjectBackend::preauthorized(metadata_backend.clone());
                let plan = store
                    .plan_table_snapshot_expiration_with_backend(
                        &publication_backend,
                        bucket,
                        &namespace.public_name(),
                        table,
                        config,
                    )
                    .await
                    .map_err(catalog_store_error)?;
                (Some(plan), Some(publication_backend))
            }
            Some(config) => (
                Some(
                    store
                        .plan_table_snapshot_expiration(bucket, &namespace.public_name(), table, config)
                        .await
                        .map_err(catalog_store_error)?,
                ),
                None,
            ),
            None => (None, None),
        };
        let mut report = store
            .run_table_metadata_maintenance_with_retention(
                bucket,
                &namespace.public_name(),
                table,
                request.delete,
                Some("rustfs-admin".to_string()),
                request.retain_recent_metadata_files,
            )
            .await
            .map_err(catalog_store_error)?;
        let snapshot_expiration = match (snapshot_expiration_plan, snapshot_publication_backend) {
            (Some(plan), Some(publication_backend)) => Some(
                commit_table_snapshot_expiration_response(store, &publication_backend, bucket, namespace, table, plan).await?,
            ),
            (Some(plan), None) => Some(plan),
            (None, None) => None,
            (None, Some(_)) => {
                return Err(s3_error!(InternalError, "snapshot expiration publication state is missing its plan"));
            }
        };
        report.snapshot_expiration = snapshot_expiration;
        report.compaction = compaction;
        if report.snapshot_expiration.is_some() || report.compaction.is_some() {
            let committed_snapshot_expiration = report
                .snapshot_expiration
                .as_ref()
                .is_some_and(|snapshot_expiration| snapshot_expiration.committed_metadata_location.is_some());
            let committed_compaction = report
                .compaction
                .as_ref()
                .is_some_and(|compaction| compaction.committed_metadata_location.is_some());
            match store.put_table_metadata_maintenance_report(&report).await {
                Ok(()) => {}
                Err(err) if committed_snapshot_expiration || committed_compaction => {
                    tracing::warn!(
                        error = %err,
                        warehouse = bucket,
                        namespace = namespace.public_name(),
                        table,
                        "failed to persist table maintenance report after catalog maintenance commit"
                    );
                }
                Err(err) => return Err(catalog_store_error(err)),
            }
        }
        Ok(report)
    })
}

pub(crate) fn commit_table_snapshot_expiration_response<'a, B, M>(
    store: &'a crate::table_catalog::ObjectTableCatalogStore<B>,
    metadata_backend: &'a M,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    mut report: crate::table_catalog::TableSnapshotExpirationReport,
) -> BoxFuture<'a, S3Result<crate::table_catalog::TableSnapshotExpirationReport>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
    M: crate::table_catalog::TableCatalogObjectBackend + TableCommitGraphPublication,
{
    Box::pin(async move {
        let Some(current) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        if report.table_id != current.table_id || report.current_metadata_location != current.metadata_location {
            return Err(s3_error!(PreconditionFailed, "snapshot expiration plan is stale"));
        }
        if report.manual_review_count > 0 {
            return Err(s3_error!(InvalidRequest, "snapshot expiration plan requires manual review before commit"));
        }
        let expired_snapshot_ids = report
            .snapshot_reports
            .iter()
            .filter(|snapshot| snapshot.state == crate::table_catalog::TableSnapshotExpirationSnapshotState::ExpirationCandidate)
            .filter_map(|snapshot| snapshot.snapshot_id)
            .collect::<Vec<_>>();
        if expired_snapshot_ids.is_empty() {
            return Ok(report);
        }

        let current_metadata =
            read_persisted_table_metadata_for_entry(metadata_backend, &current, &current.metadata_location, true).await?;
        let updates = [serde_json::json!({
            "action": "remove-snapshots",
            "snapshot-ids": expired_snapshot_ids.clone()
        })];
        let previous_metadata_location = table_metadata_location_for_client(bucket, &current.metadata_location);
        let retention_enabled = metadata_backend.metadata_log_retention_fleet_confirmed();
        let next_metadata = apply_table_commit_updates_at_with_trim(
            current_metadata.clone(),
            &updates,
            &previous_metadata_location,
            current_time_millis(),
            retention_enabled,
        )?;
        validate_metadata_matches_current_metadata(&current_metadata, &next_metadata)?;
        validate_metadata_table_location_in_bucket(bucket, &next_metadata)?;
        let graph = validate_table_metadata_snapshot_graph_proof(
            metadata_backend,
            bucket,
            &current,
            Some(&current_metadata),
            &next_metadata,
        )
        .await
        .map_err(catalog_store_error)?;
        let (commit_id, metadata_file_token) = standard_commit_ids(None);
        let next_generation = current.generation.saturating_add(1);
        let next_metadata_location = crate::table_catalog::table_metadata_file_path_for_entry(
            &current,
            &next_metadata_file_name(next_generation, &metadata_file_token),
        )
        .map_err(catalog_store_error)?;
        let next_metadata_data = serde_json::to_vec(&next_metadata)
            .map_err(|err| s3_error!(InternalError, "failed to serialize snapshot expiration metadata: {}", err))?;
        metadata_backend
            .put_object(
                bucket,
                &next_metadata_location,
                next_metadata_data,
                crate::table_catalog::TableCatalogPutPrecondition::IfAbsent,
            )
            .await
            .map_err(catalog_store_error)?;
        let table_bucket_fence_required = table_warehouse_location_changes(&current, &next_metadata)?;

        let commit_request = crate::table_catalog::TableCommitRequest {
            request_fingerprint: None,
            table_bucket: bucket.to_string(),
            namespace: namespace.public_name(),
            table: table.to_string(),
            commit_id,
            idempotency_key: None,
            operation: "expire-snapshots".to_string(),
            expected_version_token: current.version_token,
            expected_metadata_location: current.metadata_location,
            new_metadata_location: next_metadata_location.clone(),
            requirements: Vec::new(),
            writer: Some("rustfs-maintenance".to_string()),
        }
        .with_maintenance_fingerprint(retention_enabled)
        .map_err(catalog_store_error)?;
        let result =
            publish_table_commit(store, metadata_backend, table_bucket_fence_required, commit_request, Some(graph)).await?;
        if retention_enabled {
            cleanup_dropped_metadata_after_commit(
                store,
                metadata_backend,
                &result.table,
                &current_metadata,
                &previous_metadata_location,
                &next_metadata,
                &next_metadata_location,
            )
            .await;
        }
        report.expired_snapshot_ids = expired_snapshot_ids;
        report.committed_metadata_location = Some(result.table.metadata_location);
        Ok(report)
    })
}

pub(crate) fn table_refs_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
) -> BoxFuture<'a, S3Result<TableRefsResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let Some(entry) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        let metadata = read_persisted_table_metadata_for_entry(metadata_backend, &entry, &entry.metadata_location, true).await?;
        let current_snapshot_id = metadata.get("current-snapshot-id").and_then(serde_json::Value::as_i64);
        let refs = metadata
            .get("refs")
            .and_then(serde_json::Value::as_object)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .collect::<BTreeMap<_, _>>();
        let protected_ref_count = refs
            .values()
            .filter(|reference| {
                reference
                    .get("snapshot-id")
                    .and_then(serde_json::Value::as_i64)
                    .is_some_and(|snapshot_id| Some(snapshot_id) != current_snapshot_id)
            })
            .count();
        let user_defined_ref_count = refs.keys().filter(|name| name.as_str() != "main").count();

        Ok(TableRefsResponse {
            table_bucket: bucket.to_string(),
            namespace: namespace.public_name(),
            table: table.to_string(),
            current_metadata_location: entry.metadata_location,
            current_snapshot_id,
            protected_ref_count,
            user_defined_ref_count,
            refs,
        })
    })
}

pub(crate) fn put_table_ref_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + TableCommitGraphPublication),
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    ref_name: &'a str,
    request: PutTableRefRequest,
) -> BoxFuture<'a, S3Result<RestCommitTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        if !matches!(request.ref_type.as_str(), "branch" | "tag") {
            return Err(s3_error!(InvalidRequest, "snapshot ref type must be branch or tag"));
        }
        let mut update = serde_json::json!({
            "action": "set-snapshot-ref",
            "ref-name": ref_name,
            "type": request.ref_type,
            "snapshot-id": request.snapshot_id
        });
        if let Some(value) = request.min_snapshots_to_keep {
            update["min-snapshots-to-keep"] = serde_json::Value::from(value);
        }
        if let Some(value) = request.max_snapshot_age_ms {
            update["max-snapshot-age-ms"] = serde_json::Value::from(value);
        }
        if let Some(value) = request.max_ref_age_ms {
            update["max-ref-age-ms"] = serde_json::Value::from(value);
        }
        let mut requirements = Vec::new();
        if let Some(expected_snapshot_id) = request.expected_snapshot_id {
            requirements.push(serde_json::json!({
                "type": "assert-ref-snapshot-id",
                "ref": ref_name,
                "snapshot-id": expected_snapshot_id
            }));
        }
        standard_commit_table_response(
            store,
            metadata_backend,
            bucket,
            namespace,
            table,
            RestCommitTableRequest {
                identifier: None,
                commit_id: request.commit_id,
                idempotency_key: request.idempotency_key,
                operation: Some("set-snapshot-ref".to_string()),
                expected_version_token: None,
                expected_metadata_location: None,
                new_metadata_location: None,
                requirements,
                updates: vec![update],
                writer: request.writer.or_else(|| Some("rustfs-ref-api".to_string())),
            },
        )
        .await
    })
}

pub(crate) fn delete_table_ref_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + TableCommitGraphPublication),
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    ref_name: &'a str,
    request: DeleteTableRefRequest,
) -> BoxFuture<'a, S3Result<RestCommitTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        if ref_name == "main" {
            return Err(s3_error!(InvalidRequest, "main snapshot ref cannot be deleted"));
        }
        let Some(entry) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        let metadata = read_persisted_table_metadata_for_entry(metadata_backend, &entry, &entry.metadata_location, true).await?;
        let reference = metadata
            .get("refs")
            .and_then(serde_json::Value::as_object)
            .and_then(|refs| refs.get(ref_name));
        if reference.is_some_and(snapshot_ref_has_explicit_retention) && !request.force {
            return Err(s3_error!(InvalidRequest, "snapshot ref has retention policy; force is required"));
        }
        let mut requirements = Vec::new();
        if let Some(expected_snapshot_id) = request.expected_snapshot_id {
            requirements.push(serde_json::json!({
                "type": "assert-ref-snapshot-id",
                "ref": ref_name,
                "snapshot-id": expected_snapshot_id
            }));
        }
        standard_commit_table_response(
            store,
            metadata_backend,
            bucket,
            namespace,
            table,
            RestCommitTableRequest {
                identifier: None,
                commit_id: request.commit_id,
                idempotency_key: request.idempotency_key,
                operation: Some("remove-snapshot-ref".to_string()),
                expected_version_token: None,
                expected_metadata_location: None,
                new_metadata_location: None,
                requirements,
                updates: vec![serde_json::json!({
                    "action": "remove-snapshot-ref",
                    "ref-name": ref_name
                })],
                writer: request.writer.or_else(|| Some("rustfs-ref-api".to_string())),
            },
        )
        .await
    })
}

pub(crate) fn snapshot_ref_has_explicit_retention(reference: &serde_json::Value) -> bool {
    reference.get("min-snapshots-to-keep").is_some()
        || reference.get("max-snapshot-age-ms").is_some()
        || reference.get("max-ref-age-ms").is_some()
}

pub(crate) fn external_catalog_bridge_response<'a, B>(
    store: &'a crate::table_catalog::ObjectTableCatalogStore<B>,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
) -> BoxFuture<'a, S3Result<ExternalCatalogBridgeResponse>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let bridge = store
            .get_external_catalog_bridge(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?;
        Ok(external_catalog_bridge_response_from_entry(bucket, namespace, table, bridge))
    })
}

pub(crate) fn external_catalog_bridge_response_from_entry(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    table: &str,
    bridge: Option<crate::table_catalog::ExternalCatalogBridgeEntry>,
) -> ExternalCatalogBridgeResponse {
    let status = if bridge.is_some() {
        EXTERNAL_CATALOG_BRIDGE_STATUS_CONFIGURED
    } else {
        EXTERNAL_CATALOG_BRIDGE_STATUS_UNCONFIGURED
    };
    ExternalCatalogBridgeResponse {
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.to_string(),
        status: status.to_string(),
        supported_import:
            "register/import an existing Iceberg metadata location into the RustFS catalog; operator-supplied external metadata sync is supported"
                .to_string(),
        capabilities: external_catalog_bridge_capabilities(),
        unsupported_bridges: Vec::new(),
        bridge: bridge.map(external_catalog_bridge_state_response),
    }
}

pub(crate) fn read_persisted_table_metadata_for_entry<'a>(
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    entry: &'a crate::table_catalog::TableEntry,
    metadata_location: &'a str,
    require_current_warehouse: bool,
) -> BoxFuture<'a, S3Result<serde_json::Value>> {
    Box::pin(async move {
        validate_persisted_table_metadata_location(entry, metadata_location)?;
        let metadata = read_persisted_metadata_json(metadata_backend, &entry.table_bucket, metadata_location, "table").await?;
        validate_persisted_table_metadata(entry, &metadata, require_current_warehouse)?;
        Ok(metadata)
    })
}

pub(crate) fn external_catalog_bridge_capabilities() -> Vec<ExternalCatalogBridgeCapability> {
    EXTERNAL_CATALOG_BRIDGE_CAPABILITIES
        .iter()
        .map(|catalog| ExternalCatalogBridgeCapability {
            catalog: (*catalog).to_string(),
            status: EXTERNAL_CATALOG_BRIDGE_SUPPORTED_STATUS.to_string(),
            reason: EXTERNAL_CATALOG_BRIDGE_SUPPORTED_REASON.to_string(),
        })
        .collect()
}

pub(crate) fn external_catalog_bridge_state_response(
    entry: crate::table_catalog::ExternalCatalogBridgeEntry,
) -> ExternalCatalogBridgeStateResponse {
    ExternalCatalogBridgeStateResponse {
        catalog: entry.catalog,
        external_catalog_id: entry.external_catalog_id,
        external_namespace: entry.external_namespace,
        external_table: entry.external_table,
        external_table_uuid: entry.external_table_uuid,
        metadata_location: entry.metadata_location,
        external_version_token: entry.external_version_token,
        policy_mode: entry.policy_mode,
        credential_mode: entry.credential_mode,
        sync_mode: entry.sync_mode,
        rollback_strategy: entry.rollback_strategy,
        last_sync_status: entry.last_sync_status,
        last_synced_metadata_location: entry.last_synced_metadata_location,
        properties: entry.properties,
    }
}

pub(crate) fn validate_external_catalog_name(catalog: String) -> S3Result<String> {
    let catalog = catalog.trim().to_ascii_lowercase();
    if EXTERNAL_CATALOG_BRIDGE_CAPABILITIES.contains(&catalog.as_str()) {
        return Ok(catalog);
    }
    Err(s3_error!(InvalidRequest, "unsupported external catalog bridge: {catalog}"))
}

pub(crate) fn validate_external_catalog_field(field_name: &str, value: String) -> S3Result<String> {
    let value = value.trim().to_string();
    if value.is_empty() {
        return Err(s3_error!(InvalidRequest, "{} must not be empty", field_name));
    }
    if value.len() > 512 || value.chars().any(|ch| ch.is_control() || ch == '/' || ch == '\\') {
        return Err(s3_error!(InvalidRequest, "{} contains unsupported characters", field_name));
    }
    Ok(value)
}

pub(crate) fn validate_external_catalog_optional_field(field_name: &str, value: Option<String>) -> S3Result<Option<String>> {
    value
        .map(|value| validate_external_catalog_field(field_name, value))
        .transpose()
}

pub(crate) fn validate_external_catalog_mode(field_name: &str, value: Option<String>, default_value: &str) -> S3Result<String> {
    match value {
        Some(value) if value == default_value => Ok(value),
        Some(_) => Err(s3_error!(
            InvalidRequest,
            "{} must be {} until additional external catalog modes are implemented",
            field_name,
            default_value
        )),
        None => Ok(default_value.to_string()),
    }
}

pub(crate) fn validate_external_catalog_metadata_location(
    namespace: &crate::table_catalog::Namespace,
    table: &str,
    metadata_location: &str,
) -> S3Result<()> {
    let table = crate::table_catalog::IdentifierSegment::parse(table.to_string())
        .map_err(|err| s3_error!(InvalidRequest, "invalid table name: {}", err))?;
    if !crate::table_catalog::is_valid_table_metadata_location(namespace, &table, metadata_location) {
        return Err(s3_error!(InvalidRequest, "metadata location must be inside the table metadata directory"));
    }
    Ok(())
}

pub(crate) fn validate_external_catalog_metadata_uuid(
    request_table_uuid: Option<&str>,
    metadata: &serde_json::Value,
) -> S3Result<Option<String>> {
    let metadata_table_uuid = metadata_table_uuid(metadata)?;
    if let Some(request_table_uuid) = request_table_uuid
        && request_table_uuid != metadata_table_uuid
    {
        return Err(s3_error!(InvalidRequest, "external table uuid does not match table metadata table-uuid"));
    }
    Ok(Some(metadata_table_uuid.to_string()))
}

pub(crate) fn external_catalog_bridge_entry_from_request(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    table: &str,
    request: ExternalCatalogBridgeRequest,
) -> S3Result<crate::table_catalog::ExternalCatalogBridgeEntry> {
    let catalog = validate_external_catalog_name(request.catalog)?;
    let external_catalog_id = validate_external_catalog_optional_field("external catalog id", request.external_catalog_id)?;
    let external_namespace = validate_external_catalog_field("external namespace", request.external_namespace)?;
    let external_table = validate_external_catalog_field("external table", request.external_table)?;
    let external_table_uuid = validate_external_catalog_optional_field("external table uuid", request.external_table_uuid)?;
    let metadata_location = request
        .metadata_location
        .map(|metadata_location| table_metadata_location_for_catalog(bucket, &metadata_location))
        .transpose()?;
    if let Some(metadata_location) = metadata_location.as_deref() {
        validate_external_catalog_metadata_location(namespace, table, metadata_location)?;
    }
    Ok(crate::table_catalog::ExternalCatalogBridgeEntry {
        version: crate::table_catalog::TABLE_EXTERNAL_CATALOG_BRIDGE_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.to_string(),
        catalog,
        external_catalog_id,
        external_namespace,
        external_table,
        external_table_uuid,
        metadata_location,
        external_version_token: validate_external_catalog_optional_field(
            "external version token",
            request.external_version_token,
        )?,
        policy_mode: validate_external_catalog_mode("policy mode", request.policy_mode, EXTERNAL_CATALOG_POLICY_MODE_RUSTFS)?,
        credential_mode: validate_external_catalog_mode(
            "credential mode",
            request.credential_mode,
            EXTERNAL_CATALOG_CREDENTIAL_MODE_RUSTFS,
        )?,
        sync_mode: validate_external_catalog_mode("sync mode", request.sync_mode, EXTERNAL_CATALOG_SYNC_MODE_MANUAL)?,
        rollback_strategy: EXTERNAL_CATALOG_ROLLBACK_RETAIN_CURRENT.to_string(),
        last_sync_status: None,
        last_synced_metadata_location: None,
        properties: request.properties,
        created_at: None,
        updated_at: None,
    })
}

pub(crate) fn external_catalog_bridge_entry_from_sync_request(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    table: &str,
    request: &ExternalCatalogBridgeSyncRequest,
    external_table_uuid: Option<String>,
) -> S3Result<crate::table_catalog::ExternalCatalogBridgeEntry> {
    let catalog = validate_external_catalog_name(request.catalog.clone())?;
    let external_catalog_id =
        validate_external_catalog_optional_field("external catalog id", request.external_catalog_id.clone())?;
    let external_namespace = validate_external_catalog_field("external namespace", request.external_namespace.clone())?;
    let external_table = validate_external_catalog_field("external table", request.external_table.clone())?;
    let external_version_token =
        validate_external_catalog_optional_field("external version token", request.external_version_token.clone())?;
    let rollback_strategy = validate_external_catalog_mode(
        "rollback strategy",
        request.rollback_strategy.clone(),
        EXTERNAL_CATALOG_ROLLBACK_RETAIN_CURRENT,
    )?;
    Ok(crate::table_catalog::ExternalCatalogBridgeEntry {
        version: crate::table_catalog::TABLE_EXTERNAL_CATALOG_BRIDGE_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.to_string(),
        catalog,
        external_catalog_id,
        external_namespace,
        external_table,
        external_table_uuid,
        metadata_location: Some(request.metadata_location.clone()),
        external_version_token,
        policy_mode: validate_external_catalog_mode(
            "policy mode",
            request.policy_mode.clone(),
            EXTERNAL_CATALOG_POLICY_MODE_RUSTFS,
        )?,
        credential_mode: validate_external_catalog_mode(
            "credential mode",
            request.credential_mode.clone(),
            EXTERNAL_CATALOG_CREDENTIAL_MODE_RUSTFS,
        )?,
        sync_mode: EXTERNAL_CATALOG_SYNC_MODE_MANUAL.to_string(),
        rollback_strategy,
        last_sync_status: Some(EXTERNAL_CATALOG_BRIDGE_SYNC_STATUS.to_string()),
        last_synced_metadata_location: Some(request.metadata_location.clone()),
        properties: request.properties.clone(),
        created_at: None,
        updated_at: None,
    })
}

pub(crate) fn put_external_catalog_bridge_response<'a, B>(
    store: &'a crate::table_catalog::ObjectTableCatalogStore<B>,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: ExternalCatalogBridgeRequest,
) -> BoxFuture<'a, S3Result<ExternalCatalogBridgeResponse>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let entry = external_catalog_bridge_entry_from_request(bucket, namespace, table, request)?;
        let entry = store.put_external_catalog_bridge(entry).await.map_err(catalog_store_error)?;
        Ok(external_catalog_bridge_response_from_entry(bucket, namespace, table, Some(entry)))
    })
}

fn external_catalog_sync_request_fingerprint(
    commit_request: &crate::table_catalog::TableCommitRequest,
    request: &ExternalCatalogBridgeSyncRequest,
) -> S3Result<String> {
    crate::table_catalog::canonical_json_sha256(&serde_json::json!({
        "kind": EXTERNAL_CATALOG_SYNC_OPERATION,
        "version": 1,
        "commit": explicit_commit_request_fingerprint(commit_request)?,
        "catalog": request.catalog,
        "external_catalog_id": request.external_catalog_id,
        "external_namespace": request.external_namespace,
        "external_table": request.external_table,
        "external_table_uuid": request.external_table_uuid,
        "external_version_token": request.external_version_token,
        "policy_mode": request.policy_mode,
        "credential_mode": request.credential_mode,
        "rollback_strategy": request.rollback_strategy,
        "properties": request.properties,
    }))
    .map_err(catalog_store_error)
}

pub(crate) fn sync_external_catalog_bridge_response<'a, B, M>(
    store: &'a crate::table_catalog::ObjectTableCatalogStore<B>,
    metadata_backend: &'a M,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: ExternalCatalogBridgeSyncRequest,
    table_bucket_enabled: bool,
) -> BoxFuture<'a, S3Result<ExternalCatalogBridgeSyncResponse>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
    M: crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication,
{
    Box::pin(async move {
        let mut request = request;
        request.metadata_location = table_metadata_location_for_catalog(bucket, &request.metadata_location)?;
        request.expected_metadata_location = request
            .expected_metadata_location
            .map(|metadata_location| table_metadata_location_for_catalog(bucket, &metadata_location))
            .transpose()?;
        ensure_table_bucket_entry(store, bucket, table_bucket_enabled).await?;
        validate_external_catalog_metadata_location(namespace, table, &request.metadata_location)?;
        let mut bridge_entry = external_catalog_bridge_entry_from_sync_request(bucket, namespace, table, &request, None)?;
        // Capture the bridge before even checking for a commit. An identical
        // sync may publish while this request reads the target metadata.
        let prior_bridge_etag = store
            .get_external_catalog_bridge_with_etag(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
            .map(|(_, etag)| etag);
        let (action, table_response, external_table_uuid, replayed_commit, head_moved_past_commit, committed_table_updated_at) =
            if let Some(current) = store
                .load_table(bucket, &namespace.public_name(), table)
                .await
                .map_err(catalog_store_error)?
            {
                let expected_version_token = request
                    .expected_version_token
                    .clone()
                    .ok_or_else(|| s3_error!(InvalidRequest, "external catalog sync requires expected-version-token"))?;
                let expected_metadata_location = request
                    .expected_metadata_location
                    .clone()
                    .ok_or_else(|| s3_error!(InvalidRequest, "external catalog sync requires expected-metadata-location"))?;
                let existing_commit = table_commit_for_retry_ids(
                    store,
                    bucket,
                    &current.table_id,
                    request.commit_id.as_deref(),
                    request.idempotency_key.as_deref(),
                )
                .await?;
                let commit_id = request
                    .commit_id
                    .clone()
                    .or_else(|| existing_commit.as_ref().map(|commit| commit.commit_id.clone()))
                    .or_else(|| request.idempotency_key.clone())
                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                let mut commit_request = crate::table_catalog::TableCommitRequest {
                    request_fingerprint: None,
                    table_bucket: bucket.to_string(),
                    namespace: namespace.public_name(),
                    table: table.to_string(),
                    commit_id,
                    idempotency_key: request.idempotency_key.clone(),
                    operation: EXTERNAL_CATALOG_SYNC_OPERATION.to_string(),
                    expected_version_token,
                    expected_metadata_location,
                    new_metadata_location: request.metadata_location.clone(),
                    requirements: Vec::new(),
                    writer: Some(EXTERNAL_CATALOG_SYNC_WRITER.to_string()),
                };
                let sync_fp = external_catalog_sync_request_fingerprint(&commit_request, &request)?;
                let (result, metadata, external_table_uuid, replayed_commit) =
                    if prepare_explicit_commit_retry(store, &current, existing_commit.as_ref(), &mut commit_request, sync_fp)
                        .await?
                    {
                        if let Some(request_table_uuid) = request.external_table_uuid.as_deref()
                            && request_table_uuid != current.table_uuid
                        {
                            return Err(s3_error!(
                                InvalidRequest,
                                "external table uuid does not match table metadata table-uuid"
                            ));
                        }
                        let result = publish_table_commit(store, metadata_backend, false, commit_request, None).await?;
                        let metadata = read_persisted_table_metadata_for_entry(
                            metadata_backend,
                            &result.table,
                            &result.table.metadata_location,
                            true,
                        )
                        .await?;
                        (result, metadata, Some(current.table_uuid.clone()), true)
                    } else {
                        let target_metadata =
                            read_table_metadata_json(metadata_backend, bucket, &request.metadata_location).await?;
                        validate_metadata_table_location_in_bucket(bucket, &target_metadata)?;
                        let external_table_uuid =
                            validate_external_catalog_metadata_uuid(request.external_table_uuid.as_deref(), &target_metadata)?;
                        if let Some(commit) = &existing_commit {
                            commit_request.requirements = replay_commit_requirements(commit, &[], &target_metadata)?;
                            if !crate::table_catalog::commit_log_matches_request(commit, &commit_request, &current.table_id) {
                                return Err(iceberg_rest_error(
                                    ICEBERG_ERROR_COMMIT_FAILED,
                                    StatusCode::CONFLICT,
                                    "commit retry does not match the original request",
                                ));
                            }
                        }
                        let previous_metadata = read_persisted_table_metadata_for_entry(
                            metadata_backend,
                            &current,
                            existing_commit
                                .as_ref()
                                .map_or(&current.metadata_location, |commit| &commit.previous_metadata_location),
                            existing_commit.is_none(),
                        )
                        .await?;
                        validate_metadata_matches_current_metadata(&previous_metadata, &target_metadata)?;
                        let will_publish = match existing_commit.as_ref() {
                            Some(commit) => commit_will_publish(store, &current, commit).await?,
                            None => {
                                current.version_token == commit_request.expected_version_token
                                    && current.metadata_location == commit_request.expected_metadata_location
                            }
                        };
                        if will_publish {
                            observe_target_metadata_history(
                                metadata_backend,
                                &current,
                                Some((&previous_metadata, &commit_request.expected_metadata_location)),
                                &request.metadata_location,
                                &target_metadata,
                            )
                            .await?;
                        }
                        let graph = if will_publish || existing_commit.is_none() {
                            Some(
                                validate_table_metadata_snapshot_graph_proof(
                                    metadata_backend,
                                    bucket,
                                    &current,
                                    Some(&previous_metadata),
                                    &target_metadata,
                                )
                                .await
                                .map_err(catalog_store_error)?,
                            )
                        } else {
                            None
                        };
                        let table_bucket_fence_required = (will_publish || existing_commit.is_none())
                            && table_warehouse_location_changes(&current, &target_metadata)?;
                        let result =
                            publish_table_commit(store, metadata_backend, table_bucket_fence_required, commit_request, graph)
                                .await?;
                        let metadata = if result.table.metadata_location == request.metadata_location {
                            target_metadata
                        } else {
                            read_persisted_table_metadata_for_entry(
                                metadata_backend,
                                &result.table,
                                &result.table.metadata_location,
                                true,
                            )
                            .await?
                        };
                        (result, metadata, external_table_uuid, existing_commit.is_some() && !will_publish)
                    };
                let head_moved_past_commit = result.table.version_token != result.commit_log.new_version_token;
                let committed_table_updated_at = result.commit_log.updated_at.clone();
                (
                    EXTERNAL_CATALOG_ACTION_COMMITTED.to_string(),
                    load_table_response_from_entry(result.table, metadata),
                    external_table_uuid,
                    replayed_commit,
                    head_moved_past_commit,
                    committed_table_updated_at,
                )
            } else {
                let target_metadata = read_table_metadata_json(metadata_backend, bucket, &request.metadata_location).await?;
                validate_metadata_table_location_in_bucket(bucket, &target_metadata)?;
                let external_table_uuid =
                    validate_external_catalog_metadata_uuid(request.external_table_uuid.as_deref(), &target_metadata)?;
                if request.expected_version_token.is_some() || request.expected_metadata_location.is_some() {
                    return Err(s3_error!(
                        InvalidRequest,
                        "external catalog sync cannot use expected table state when registering a missing table"
                    ));
                }
                let mut entry = table_entry_from_import_request(
                    bucket,
                    namespace,
                    table,
                    CatalogImportRequest {
                        metadata_location: request.metadata_location.clone(),
                        properties: request.properties.clone(),
                    },
                )?;
                adopt_registered_metadata_identity(&mut entry, &target_metadata)?;
                metadata_backend
                    .authorize_table_warehouse_location(bucket, &entry.warehouse_location)
                    .await
                    .map_err(catalog_store_error)?;
                validate_table_metadata_snapshot_graph(metadata_backend, bucket, &entry, None, &target_metadata).await?;
                store
                    .register_table_with_publication(entry.clone(), metadata_backend)
                    .await
                    .map_err(catalog_store_error)?;
                (
                    EXTERNAL_CATALOG_ACTION_REGISTERED.to_string(),
                    load_table_response_from_entry(entry, target_metadata),
                    external_table_uuid,
                    false,
                    false,
                    None,
                )
            };

        bridge_entry.external_table_uuid = external_table_uuid;
        use crate::table_catalog::TableCatalogPutPrecondition;
        // A replay may first observe the winning commit after another writer
        // also updated the bridge. Return that live configuration when current.
        // Any repair must still match the version captured before the lookup.
        if (replayed_commit || head_moved_past_commit)
            && let Some(existing_bridge) = store
                .get_external_catalog_bridge(bucket, &namespace.public_name(), table)
                .await
                .map_err(catalog_store_error)?
        {
            let bridge_is_stale_prior_state = if existing_bridge.last_synced_metadata_location.is_some() {
                !external_catalog_bridge_matches_target(&existing_bridge, &bridge_entry)
            } else {
                match (
                    crate::table_catalog::parse_table_catalog_update_time(existing_bridge.updated_at.as_deref()),
                    crate::table_catalog::parse_table_catalog_update_time(committed_table_updated_at.as_deref()),
                ) {
                    (Some(bridge_updated_at), Some(table_updated_at)) => bridge_updated_at < table_updated_at,
                    (None, Some(_)) => true,
                    (Some(_), None) => false,
                    (None, None) => request.expected_metadata_location.as_deref().is_some_and(|expected| {
                        expected != request.metadata_location && existing_bridge.metadata_location.as_deref() == Some(expected)
                    }),
                }
            };
            if head_moved_past_commit || !bridge_is_stale_prior_state {
                return Ok(ExternalCatalogBridgeSyncResponse {
                    action,
                    table: table_response,
                    bridge: external_catalog_bridge_response_from_entry(bucket, namespace, table, Some(existing_bridge)),
                });
            }
        }
        let precondition = if let Some(etag) = prior_bridge_etag {
            TableCatalogPutPrecondition::IfMatch(etag.filter(|value| !value.is_empty()).ok_or_else(|| {
                catalog_store_error(crate::table_catalog::TableCatalogStoreError::Conflict(
                    "cannot sync an unversioned external catalog bridge".into(),
                ))
            })?)
        } else {
            TableCatalogPutPrecondition::IfAbsent
        };
        let bridge_entry = store
            .put_external_catalog_bridge_conditionally(bridge_entry, precondition)
            .await
            .map_err(catalog_store_error)?;
        Ok(ExternalCatalogBridgeSyncResponse {
            action,
            table: table_response,
            bridge: external_catalog_bridge_response_from_entry(bucket, namespace, table, Some(bridge_entry)),
        })
    })
}

pub(crate) fn catalog_import_response<'a, S, B>(
    store: &'a S,
    metadata_backend: &'a B,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: CatalogImportRequest,
    table_bucket_enabled: bool,
) -> BoxFuture<'a, S3Result<RestLoadTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let started = Instant::now();
        let result = async {
            ensure_table_bucket_entry(store, bucket, table_bucket_enabled).await?;
            let mut entry = table_entry_from_import_request(bucket, namespace, table, request)?;
            let metadata = read_table_metadata_json(metadata_backend, bucket, &entry.metadata_location).await?;
            validate_metadata_table_location_in_bucket(bucket, &metadata)?;
            adopt_registered_metadata_identity(&mut entry, &metadata)?;
            metadata_backend
                .authorize_table_warehouse_location(bucket, &entry.warehouse_location)
                .await
                .map_err(catalog_store_error)?;
            validate_table_metadata_snapshot_graph(metadata_backend, bucket, &entry, None, &metadata).await?;
            if let Some(existing) = store
                .load_table(bucket, &namespace.public_name(), table)
                .await
                .map_err(catalog_store_error)?
            {
                if existing.table_uuid == entry.table_uuid
                    && existing.metadata_location == entry.metadata_location
                    && existing.warehouse_location == entry.warehouse_location
                {
                    return Ok(load_table_response_from_entry(existing, metadata));
                }
                return Err(s3_error!(
                    PreconditionFailed,
                    "catalog import target already exists with different table identity or metadata pointer"
                ));
            }
            store
                .register_table_with_publication(entry.clone(), metadata_backend)
                .await
                .map_err(catalog_store_error)?;
            Ok(load_table_response_from_entry(entry, metadata))
        }
        .await;
        record_table_catalog_admin_operation_result("import", bucket, &namespace.public_name(), table, started, &result);
        result
    })
}

async fn observe_target_metadata_history(
    metadata_backend: &impl crate::table_catalog::TableCatalogObjectBackend,
    current: &crate::table_catalog::TableEntry,
    base: Option<(&serde_json::Value, &str)>,
    metadata_location: &str,
    target_metadata: &serde_json::Value,
) -> S3Result<()> {
    let mut target_entry = current.clone();
    target_entry.warehouse_location = crate::table_catalog::table_metadata_location(target_metadata)
        .map_err(catalog_store_error)?
        .to_owned();
    target_entry.format_version =
        crate::table_catalog::table_metadata_format_version(target_metadata).map_err(catalog_store_error)?;
    let history_conflict = |err: crate::table_catalog::TableCatalogStoreError| {
        iceberg_rest_error(ICEBERG_ERROR_COMMIT_FAILED, StatusCode::CONFLICT, err.to_string())
    };
    crate::table_catalog::validate_backup_reference_table_metadata(&target_entry, metadata_location, target_metadata, true)
        .map_err(history_conflict)?;
    let direct_history = crate::table_catalog::metadata_history_locations_to_revalidate(
        target_metadata,
        &target_entry,
        base.map(|(base_meta, expected_location)| (base_meta, current, expected_location)),
        metadata_location,
    )
    .map_err(history_conflict)?;
    for history_object in direct_history {
        let historical = metadata_backend
            .read_object_limited(&current.table_bucket, &history_object, crate::table_catalog::TABLE_METADATA_JSON_MAX_SIZE)
            .await
            .or_else(|err| match err {
                crate::table_catalog::TableCatalogStoreError::NotFound(_) => Ok(None),
                crate::table_catalog::TableCatalogStoreError::Invalid(_) => Err(history_conflict(err)),
                err => Err(catalog_store_error(err)),
            })?
            .ok_or_else(|| {
                iceberg_rest_error(
                    ICEBERG_ERROR_COMMIT_FAILED,
                    StatusCode::CONFLICT,
                    format!("target required metadata history object is missing: {history_object}"),
                )
            })?;
        let historical =
            crate::table_catalog::decode_table_metadata_json(&history_object, &historical.data).map_err(history_conflict)?;
        crate::table_catalog::validate_backup_reference_table_metadata(&target_entry, &history_object, &historical, false)
            .map_err(history_conflict)?;
    }
    Ok(())
}

pub(crate) fn rollback_table_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication),
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: RollbackTableRequest,
) -> BoxFuture<'a, S3Result<RestCommitTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        let started = Instant::now();
        let result = async {
            let Some(current) = store
                .load_table(bucket, &namespace.public_name(), table)
                .await
                .map_err(catalog_store_error)?
            else {
                return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
            };
            let metadata_location = table_metadata_location_for_catalog(bucket, &request.metadata_location)?;
            if !crate::table_catalog::is_valid_table_metadata_location_for_entry(&current, &metadata_location) {
                return Err(s3_error!(InvalidRequest, "metadata location must be inside the table metadata directory"));
            }
            let existing_commit = table_commit_for_retry_ids(
                store,
                bucket,
                &current.table_id,
                request.commit_id.as_deref(),
                request.idempotency_key.as_deref(),
            )
            .await?;
            let previous_metadata_location = existing_commit
                .as_ref()
                .map_or_else(|| current.metadata_location.clone(), |commit| commit.previous_metadata_location.clone());
            let commit_id = request
                .commit_id
                .or_else(|| existing_commit.as_ref().map(|commit| commit.commit_id.clone()))
                .or_else(|| request.idempotency_key.clone())
                .unwrap_or_else(|| Uuid::new_v4().to_string());
            let mut commit_request = crate::table_catalog::TableCommitRequest {
                request_fingerprint: None,
                table_bucket: bucket.to_string(),
                namespace: namespace.public_name(),
                table: table.to_string(),
                commit_id,
                idempotency_key: request.idempotency_key,
                operation: "rollback".to_string(),
                expected_version_token: request.version_token,
                expected_metadata_location: previous_metadata_location,
                new_metadata_location: metadata_location.clone(),
                requirements: Vec::new(),
                writer: Some("rustfs-catalog-rollback-api".to_string()),
            };
            let explicit_fp = explicit_commit_request_fingerprint(&commit_request)?;
            if prepare_explicit_commit_retry(store, &current, existing_commit.as_ref(), &mut commit_request, explicit_fp).await? {
                let result = publish_table_commit(store, metadata_backend, false, commit_request, None).await?;
                let metadata = read_persisted_table_metadata_for_entry(
                    metadata_backend,
                    &result.table,
                    &result.table.metadata_location,
                    true,
                )
                .await?;
                return Ok(commit_table_response_from_result(result, metadata));
            }
            let will_publish = match existing_commit.as_ref() {
                Some(commit) => commit_will_publish(store, &current, commit).await?,
                None => true,
            };
            let previous_metadata = read_persisted_table_metadata_for_entry(
                metadata_backend,
                &current,
                &commit_request.expected_metadata_location,
                existing_commit.is_none(),
            )
            .await?;
            let target_metadata = read_table_metadata_json(metadata_backend, bucket, &metadata_location).await?;
            if let Some(commit) = &existing_commit {
                commit_request.requirements = replay_commit_requirements(commit, &[], &target_metadata)?;
                if !crate::table_catalog::commit_log_matches_request(commit, &commit_request, &current.table_id) {
                    return Err(iceberg_rest_error(
                        ICEBERG_ERROR_COMMIT_FAILED,
                        StatusCode::CONFLICT,
                        "commit retry does not match the original request",
                    ));
                }
            }
            validate_metadata_table_location_in_bucket(bucket, &target_metadata)?;
            validate_metadata_matches_current_metadata(&previous_metadata, &target_metadata)?;
            let graph = if will_publish {
                observe_target_metadata_history(metadata_backend, &current, None, &metadata_location, &target_metadata).await?;
                Some(
                    validate_table_metadata_snapshot_graph_proof(metadata_backend, bucket, &current, None, &target_metadata)
                        .await
                        .map_err(catalog_store_error)?,
                )
            } else {
                None
            };
            let table_bucket_fence_required = table_warehouse_location_changes(&current, &target_metadata)?;
            let result = publish_table_commit(
                store,
                metadata_backend,
                will_publish && table_bucket_fence_required,
                commit_request,
                graph,
            )
            .await?;
            commit_table_replay_response(metadata_backend, bucket, result, &metadata_location, target_metadata).await
        }
        .await;
        record_table_catalog_admin_operation_result("rollback", bucket, &namespace.public_name(), table, started, &result);
        result
    })
}
