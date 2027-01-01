// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Iceberg table & view metadata JSON builders, commit requirement checks, update engine, and snapshot conflict validation.

use super::*;
use rustfs_s3_types::s3_error;

pub(crate) fn namespace_segments(namespace: &crate::table_catalog::Namespace) -> Vec<String> {
    namespace
        .segments()
        .iter()
        .map(|segment| segment.as_str().to_string())
        .collect()
}

pub(crate) fn validate_rest_commit_identifier(
    identifier: Option<&RestTableIdentifier>,
    namespace: &crate::table_catalog::Namespace,
    name: &str,
) -> S3Result<()> {
    if let Some(identifier) = identifier
        && (identifier.namespace != namespace_segments(namespace) || identifier.name != name)
    {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_BAD_REQUEST,
            StatusCode::BAD_REQUEST,
            "request identifier must match the resource URL",
        ));
    }
    Ok(())
}

pub(crate) fn namespace_from_segments(segments: &[String]) -> S3Result<crate::table_catalog::Namespace> {
    crate::table_catalog::Namespace::from_segments(segments.to_vec())
        .map_err(|err| s3_error!(InvalidRequest, "invalid namespace: {}", err))
}

pub(crate) fn namespace_response_from_entry(entry: crate::table_catalog::NamespaceEntry) -> S3Result<RestNamespaceResponse> {
    let namespace = crate::table_catalog::Namespace::parse(&entry.namespace)
        .map_err(|err| s3_error!(InternalError, "persisted namespace entry is invalid: {}", err))?;
    Ok(RestNamespaceResponse {
        namespace: namespace_segments(&namespace),
        properties: entry.properties,
    })
}

pub(crate) fn list_tables_response_from_entries(
    entries: Vec<crate::table_catalog::TableEntry>,
    next_page_token: Option<String>,
) -> S3Result<RestListTablesResponse> {
    let identifiers = entries
        .into_iter()
        .map(|entry| {
            let namespace = crate::table_catalog::Namespace::parse(&entry.namespace)
                .map_err(|err| s3_error!(InternalError, "persisted table entry namespace is invalid: {}", err))?;
            Ok(RestTableIdentifier {
                namespace: namespace_segments(&namespace),
                name: entry.table,
            })
        })
        .collect::<S3Result<Vec<_>>>()?;
    Ok(RestListTablesResponse {
        identifiers,
        next_page_token,
    })
}

pub(crate) fn list_views_response_from_entries(
    entries: Vec<crate::table_catalog::ViewEntry>,
    next_page_token: Option<String>,
) -> S3Result<RestListViewsResponse> {
    let identifiers = entries
        .into_iter()
        .map(|entry| {
            let namespace = crate::table_catalog::Namespace::parse(&entry.namespace)
                .map_err(|err| s3_error!(InternalError, "persisted view entry namespace is invalid: {}", err))?;
            Ok(RestTableIdentifier {
                namespace: namespace_segments(&namespace),
                name: entry.view,
            })
        })
        .collect::<S3Result<Vec<_>>>()?;
    Ok(RestListViewsResponse {
        identifiers,
        next_page_token,
    })
}

pub(crate) fn validate_table_location_in_bucket(bucket: &str, location: &str) -> S3Result<()> {
    crate::table_catalog::validate_table_warehouse_location(bucket, location).map_err(catalog_store_error)
}

pub(crate) fn validate_view_location_in_bucket(bucket: &str, location: &str) -> S3Result<()> {
    crate::table_catalog::validate_view_warehouse_location(bucket, location).map_err(catalog_store_error)
}

pub(crate) fn metadata_table_uuid(metadata: &serde_json::Value) -> S3Result<&str> {
    crate::table_catalog::table_metadata_uuid(metadata).map_err(catalog_store_error)
}

pub(crate) fn metadata_format_version(metadata: &serde_json::Value) -> S3Result<u16> {
    crate::table_catalog::table_metadata_format_version(metadata).map_err(catalog_store_error)
}

pub(crate) fn metadata_table_location(metadata: &serde_json::Value) -> S3Result<&str> {
    crate::table_catalog::table_metadata_location(metadata).map_err(catalog_store_error)
}

pub(crate) fn validate_metadata_table_location_in_bucket(bucket: &str, metadata: &serde_json::Value) -> S3Result<()> {
    let location = metadata_table_location(metadata)?;
    validate_table_location_in_bucket(bucket, location)
}

pub(crate) fn table_warehouse_location_changes(
    current: &crate::table_catalog::TableEntry,
    target_metadata: &serde_json::Value,
) -> S3Result<bool> {
    Ok(current.warehouse_location != metadata_table_location(target_metadata)?)
}

pub(crate) fn metadata_digest_requirement(metadata: &serde_json::Value) -> S3Result<serde_json::Value> {
    let sha256 = crate::table_catalog::canonical_json_sha256(metadata).map_err(catalog_store_error)?;
    Ok(serde_json::json!({
        "type": crate::table_catalog::TABLE_METADATA_DIGEST_REQUIREMENT_TYPE,
        "sha256": sha256
    }))
}

pub(crate) fn validate_metadata_view_location_in_bucket(bucket: &str, metadata: &serde_json::Value) -> S3Result<()> {
    let location = metadata_table_location(metadata)?;
    validate_view_location_in_bucket(bucket, location)
}

pub(crate) fn validate_persisted_table_metadata(
    entry: &crate::table_catalog::TableEntry,
    metadata: &serde_json::Value,
    require_current_warehouse: bool,
) -> S3Result<()> {
    crate::table_catalog::validate_supported_table_metadata(metadata).map_err(|_| persisted_metadata_error("table"))?;
    validate_metadata_table_location_in_bucket(&entry.table_bucket, metadata).map_err(|_| persisted_metadata_error("table"))?;
    let metadata_uuid = metadata_table_uuid(metadata).map_err(|_| persisted_metadata_error("table"))?;
    let metadata_location = metadata_table_location(metadata).map_err(|_| persisted_metadata_error("table"))?;
    let format_version = metadata_format_version(metadata).map_err(|_| persisted_metadata_error("table"))?;
    if metadata_uuid != entry.table_uuid
        || (require_current_warehouse && format_version < entry.format_version)
        || (require_current_warehouse && metadata_location != entry.warehouse_location)
    {
        return Err(persisted_metadata_error("table"));
    }
    Ok(())
}

pub(crate) fn validate_persisted_table_metadata_location(
    entry: &crate::table_catalog::TableEntry,
    metadata_location: &str,
) -> S3Result<()> {
    if !crate::table_catalog::is_valid_table_metadata_location_for_entry(entry, metadata_location) {
        return Err(persisted_metadata_error("table"));
    }
    Ok(())
}

pub(crate) fn validate_persisted_view_metadata(
    entry: &crate::table_catalog::ViewEntry,
    metadata: &serde_json::Value,
) -> S3Result<()> {
    validate_persisted_view_metadata_identity(entry, metadata)?;
    crate::table_catalog::validate_supported_view_metadata(metadata).map_err(|_| persisted_metadata_error("view"))
}

pub(crate) fn validate_persisted_view_metadata_identity(
    entry: &crate::table_catalog::ViewEntry,
    metadata: &serde_json::Value,
) -> S3Result<()> {
    validate_metadata_view_location_in_bucket(&entry.table_bucket, metadata).map_err(|_| persisted_metadata_error("view"))?;
    let metadata_uuid = metadata_view_uuid(metadata).map_err(|_| persisted_metadata_error("view"))?;
    let metadata_location = metadata_table_location(metadata).map_err(|_| persisted_metadata_error("view"))?;
    let format_version = metadata_format_version(metadata).map_err(|_| persisted_metadata_error("view"))?;
    if metadata_uuid != entry.view_uuid || metadata_location != entry.warehouse_location || format_version != entry.format_version
    {
        return Err(persisted_metadata_error("view"));
    }
    Ok(())
}

pub(crate) fn validate_metadata_matches_current_metadata(
    current_metadata: &serde_json::Value,
    target_metadata: &serde_json::Value,
) -> S3Result<()> {
    crate::table_catalog::validate_supported_table_metadata(target_metadata).map_err(catalog_store_error)?;
    validate_metadata_identity_matches_current_metadata(current_metadata, target_metadata)?;
    crate::table_catalog::validate_table_metadata_transition(current_metadata, target_metadata).map_err(catalog_store_error)
}

pub(crate) fn validate_metadata_identity_matches_current_metadata(
    current_metadata: &serde_json::Value,
    target_metadata: &serde_json::Value,
) -> S3Result<()> {
    let expected_table_uuid = metadata_table_uuid(current_metadata)?;
    let expected_format_version = metadata_format_version(current_metadata)?;
    let target_table_uuid = metadata_table_uuid(target_metadata)?;
    let target_format_version = metadata_format_version(target_metadata)?;
    if target_table_uuid != expected_table_uuid {
        return Err(s3_error!(
            InvalidRequest,
            "table metadata table-uuid does not match current table metadata"
        ));
    }
    if target_format_version < expected_format_version {
        return Err(S3Error::from(ApiError::invalid_request(
            "table metadata format-version cannot be downgraded",
        )));
    }
    Ok(())
}

pub(crate) fn metadata_view_uuid(metadata: &serde_json::Value) -> S3Result<&str> {
    metadata
        .get("view-uuid")
        .and_then(serde_json::Value::as_str)
        .filter(|uuid| !uuid.is_empty())
        .ok_or_else(|| s3_error!(InvalidRequest, "view metadata is missing view-uuid"))
}

pub(crate) fn validate_metadata_matches_current_view_metadata(
    current_metadata: &serde_json::Value,
    target_metadata: &serde_json::Value,
) -> S3Result<()> {
    let expected_view_uuid = metadata_view_uuid(current_metadata)?;
    metadata_format_version(current_metadata)?;
    let target_view_uuid = metadata_view_uuid(target_metadata)?;
    metadata_format_version(target_metadata)?;
    if target_view_uuid != expected_view_uuid {
        return Err(s3_error!(InvalidRequest, "view metadata view-uuid does not match current view metadata"));
    }
    Ok(())
}

pub(crate) fn adopt_registered_metadata_identity(
    entry: &mut crate::table_catalog::TableEntry,
    metadata: &serde_json::Value,
) -> S3Result<()> {
    crate::table_catalog::validate_supported_table_metadata(metadata).map_err(catalog_store_error)?;
    entry.table_uuid = metadata_table_uuid(metadata)?.to_string();
    entry.format_version = metadata_format_version(metadata)?;
    entry.warehouse_location = metadata_table_location(metadata)?.to_string();
    Ok(())
}

pub(crate) fn table_entry_from_register_request(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    request: RegisterTableRequest,
) -> S3Result<crate::table_catalog::TableEntry> {
    if request.overwrite {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_UNSUPPORTED_OPERATION,
            StatusCode::NOT_ACCEPTABLE,
            "register table overwrite is not supported",
        ));
    }
    let table = crate::table_catalog::IdentifierSegment::parse(request.name)
        .map_err(|err| s3_error!(InvalidRequest, "invalid table name: {}", err))?;
    let metadata_location = table_metadata_location_for_catalog(bucket, &request.metadata_location)?;
    if !crate::table_catalog::is_valid_table_metadata_location(namespace, &table, &metadata_location) {
        return Err(s3_error!(InvalidRequest, "metadata location must be inside the table metadata directory"));
    }

    let table_id = Uuid::new_v4().to_string();
    Ok(crate::table_catalog::TableEntry {
        purge: None,
        vector_head_binding: None,
        vector_index_definition: None,
        vector_maintenance_binding: None,
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.as_str().to_string(),
        table_id: table_id.clone(),
        table_uuid: Uuid::new_v4().to_string(),
        format: "ICEBERG".to_string(),
        format_version: 2,
        warehouse_location: format!("s3://{bucket}/tables/{table_id}"),
        metadata_location,
        version_token: format!("token-{}", Uuid::new_v4()),
        generation: 1,
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties: BTreeMap::new(),
        created_at: None,
        updated_at: None,
    })
}

pub(crate) fn table_entry_from_import_request(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    table: &str,
    request: CatalogImportRequest,
) -> S3Result<crate::table_catalog::TableEntry> {
    let table = crate::table_catalog::IdentifierSegment::parse(table.to_string())
        .map_err(|err| s3_error!(InvalidRequest, "invalid table name: {}", err))?;
    let metadata_location = table_metadata_location_for_catalog(bucket, &request.metadata_location)?;
    if !crate::table_catalog::is_valid_table_metadata_location(namespace, &table, &metadata_location) {
        return Err(s3_error!(InvalidRequest, "metadata location must be inside the table metadata directory"));
    }

    let table_id = Uuid::new_v4().to_string();
    Ok(crate::table_catalog::TableEntry {
        purge: None,
        vector_head_binding: None,
        vector_index_definition: None,
        vector_maintenance_binding: None,
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.as_str().to_string(),
        table_id: table_id.clone(),
        table_uuid: Uuid::new_v4().to_string(),
        format: "ICEBERG".to_string(),
        format_version: 2,
        warehouse_location: format!("s3://{bucket}/tables/{table_id}"),
        metadata_location,
        version_token: format!("token-{}", Uuid::new_v4()),
        generation: 1,
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties: request.properties,
        created_at: None,
        updated_at: None,
    })
}

pub(crate) fn table_entry_from_create_table_request(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    request: CreateTableRequest,
) -> S3Result<(crate::table_catalog::TableEntry, serde_json::Value)> {
    let CreateTableRequest {
        name,
        location,
        mut schema,
        mut partition_spec,
        mut write_order,
        stage_create: _,
        mut properties,
    } = request;

    let table = crate::table_catalog::IdentifierSegment::parse(name)
        .map_err(|err| s3_error!(InvalidRequest, "invalid table name: {}", err))?;
    let table_id = Uuid::new_v4().to_string();
    let table_uuid = Uuid::new_v4().to_string();
    let format_version = match properties.remove("format-version") {
        Some(version) => version
            .parse::<u16>()
            .map_err(|_| s3_error!(InvalidRequest, "format-version property must be an integer"))?,
        None => 2,
    };
    if !(1..=2).contains(&format_version) {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_UNSUPPORTED_OPERATION,
            StatusCode::NOT_ACCEPTABLE,
            format!("unsupported Iceberg table format-version: {format_version}"),
        ));
    }
    let warehouse_location = location.unwrap_or_else(|| format!("s3://{bucket}/tables/{table_id}"));
    validate_table_location_in_bucket(bucket, &warehouse_location)?;
    let metadata_location =
        crate::table_catalog::default_table_metadata_file_path(namespace, &table, &next_metadata_file_name(1, &table_id));

    crate::table_catalog::assign_fresh_create_schema_ids(&mut schema, partition_spec.as_mut(), write_order.as_mut())
        .map_err(catalog_store_error)?;

    let entry = crate::table_catalog::TableEntry {
        purge: None,
        vector_head_binding: None,
        vector_index_definition: None,
        vector_maintenance_binding: None,
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.as_str().to_string(),
        table_id,
        table_uuid,
        format: "ICEBERG".to_string(),
        format_version,
        warehouse_location,
        metadata_location,
        version_token: format!("token-{}", Uuid::new_v4()),
        generation: 1,
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties,
        created_at: None,
        updated_at: None,
    };
    let metadata = initial_table_metadata_json(&entry, schema, partition_spec, write_order, entry.properties.clone())?;
    Ok((entry, metadata))
}

pub(crate) fn view_entry_from_create_view_request(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    request: CreateViewRequest,
) -> S3Result<(crate::table_catalog::ViewEntry, serde_json::Value)> {
    let view = crate::table_catalog::IdentifierSegment::parse(request.name)
        .map_err(|err| s3_error!(InvalidRequest, "invalid view name: {}", err))?;
    let view_id = Uuid::new_v4().to_string();
    let view_uuid = Uuid::new_v4().to_string();
    let warehouse_location = request.location.unwrap_or_else(|| format!("s3://{bucket}/views/{view_id}"));
    validate_view_location_in_bucket(bucket, &warehouse_location)?;
    let metadata_location =
        crate::table_catalog::default_view_metadata_file_path(namespace, &view, &next_metadata_file_name(1, &view_id));

    let entry = crate::table_catalog::ViewEntry {
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        view: view.as_str().to_string(),
        view_id,
        view_uuid,
        format: "ICEBERG_VIEW".to_string(),
        format_version: 1,
        warehouse_location,
        metadata_location,
        version_token: format!("token-{}", Uuid::new_v4()),
        generation: 1,
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties: request.properties,
        created_at: None,
        updated_at: None,
    };
    let metadata = initial_view_metadata_json(&entry, request.schema, request.view_version, entry.properties.clone())?;
    Ok((entry, metadata))
}

pub(crate) fn initial_table_metadata_json(
    entry: &crate::table_catalog::TableEntry,
    mut schema: serde_json::Value,
    partition_spec: Option<serde_json::Value>,
    write_order: Option<serde_json::Value>,
    properties: BTreeMap<String, String>,
) -> S3Result<serde_json::Value> {
    let schema_object = schema
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "schema must be a JSON object"))?;
    schema_object.insert("schema-id".to_string(), serde_json::Value::from(0));
    let last_column_id = max_field_id(&schema);

    let mut spec = partition_spec.unwrap_or_else(|| {
        serde_json::json!({
            "spec-id": 0,
            "fields": []
        })
    });
    let spec_object = spec
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "partition-spec must be a JSON object"))?;
    spec_object.insert("spec-id".to_string(), serde_json::Value::from(0));
    spec_object
        .entry("fields".to_string())
        .or_insert_with(|| serde_json::Value::Array(Vec::new()));
    let last_partition_id = assign_partition_field_ids(&mut spec, 999, &BTreeMap::new())?;

    let mut sort_order = write_order.unwrap_or_else(|| {
        serde_json::json!({
            "order-id": 0,
            "fields": []
        })
    });
    let sort_order_object = sort_order
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "write-order must be a JSON object"))?;
    let sort_order_fields = sort_order_object
        .entry("fields".to_string())
        .or_insert_with(|| serde_json::Value::Array(Vec::new()));
    let sort_order_id = if sort_order_fields
        .as_array()
        .ok_or_else(|| S3Error::from(ApiError::invalid_request("write-order fields must be an array")))?
        .is_empty()
    {
        0
    } else {
        1
    };
    sort_order_object.insert("order-id".to_string(), serde_json::Value::from(sort_order_id));
    let mut metadata = serde_json::json!({
        "format-version": entry.format_version,
        "table-uuid": entry.table_uuid,
        "location": entry.warehouse_location,
        "last-updated-ms": current_time_millis(),
        "last-column-id": last_column_id,
        "schemas": [schema],
        "current-schema-id": 0,
        "partition-specs": [spec],
        "default-spec-id": 0,
        "last-partition-id": last_partition_id,
        "sort-orders": [sort_order],
        "default-sort-order-id": sort_order_id,
        "properties": properties,
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
        "refs": {}
    });
    if entry.format_version == 2 {
        metadata_object_mut(&mut metadata)?.insert("last-sequence-number".to_string(), serde_json::Value::from(0));
    }
    crate::table_catalog::synchronize_table_metadata_version_fields(&mut metadata).map_err(catalog_store_error)?;
    crate::table_catalog::validate_supported_table_metadata(&metadata).map_err(catalog_store_error)?;
    Ok(metadata)
}

pub(crate) fn initial_view_metadata_json(
    entry: &crate::table_catalog::ViewEntry,
    mut schema: serde_json::Value,
    mut view_version: serde_json::Value,
    properties: BTreeMap<String, String>,
) -> S3Result<serde_json::Value> {
    let schema_object = schema
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "schema must be a JSON object"))?;
    schema_object.insert("schema-id".to_string(), serde_json::Value::from(0));

    let view_version_object = view_version
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "view-version must be a JSON object"))?;
    view_version_object.insert("schema-id".to_string(), serde_json::Value::from(0));
    let version_id = view_version_object
        .get("version-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "view-version version-id must be an integer"))?;
    let timestamp_ms = view_version_object
        .get("timestamp-ms")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| S3Error::from(ApiError::invalid_request("view-version timestamp-ms must be an integer")))?;

    let metadata = serde_json::json!({
        "format-version": entry.format_version,
        "view-uuid": entry.view_uuid,
        "location": entry.warehouse_location,
        "current-version-id": version_id,
        "schemas": [schema],
        "versions": [view_version],
        "version-log": [{
            "timestamp-ms": timestamp_ms,
            "version-id": version_id
        }],
        "properties": properties
    });
    validate_supported_view_metadata(&metadata)?;
    Ok(metadata)
}

pub(crate) fn current_time_millis() -> i64 {
    let now = OffsetDateTime::now_utc();
    now.unix_timestamp()
        .saturating_mul(1000)
        .saturating_add(i64::from(now.millisecond()))
}

pub(crate) fn max_field_id(value: &serde_json::Value) -> i64 {
    let mut max_id = 0;
    collect_max_field_id(value, &mut max_id);
    max_id
}

pub(crate) fn collect_max_field_id(value: &serde_json::Value, max_id: &mut i64) {
    match value {
        serde_json::Value::Object(object) => {
            for field in ["id", "element-id", "key-id", "value-id"] {
                if let Some(id) = object.get(field).and_then(serde_json::Value::as_i64) {
                    *max_id = (*max_id).max(id);
                }
            }
            for child in object.values() {
                collect_max_field_id(child, max_id);
            }
        }
        serde_json::Value::Array(values) => {
            for child in values {
                collect_max_field_id(child, max_id);
            }
        }
        _ => {}
    }
}

pub(crate) fn standard_commit_ids(commit_id: Option<String>) -> (String, String) {
    match commit_id {
        Some(commit_id) => match Uuid::parse_str(&commit_id) {
            Ok(uuid) => {
                let commit_id = uuid.to_string();
                (commit_id.clone(), commit_id)
            }
            Err(_) => {
                let metadata_file_token = table_catalog_path_hash(&commit_id);
                (commit_id, metadata_file_token)
            }
        },
        None => {
            let commit_id = Uuid::new_v4().to_string();
            (commit_id.clone(), commit_id)
        }
    }
}

pub(crate) fn next_metadata_file_name(generation: u64, metadata_file_token: &str) -> String {
    format!("{generation:05}-{metadata_file_token}.metadata.json")
}

pub(crate) fn table_scoped_metadata_file_name(generation: u64, table_id: &str, metadata_file_token: &str) -> String {
    let scoped_token = table_catalog_path_hash(&format!("table-metadata:{}:{table_id}{metadata_file_token}", table_id.len()));
    format!("{generation:05}-table-{scoped_token}.metadata.json")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GeneratedMetadataComparison {
    MatchingCommit,
    DifferentTable,
}

pub(crate) fn generated_metadata_error(err: crate::table_catalog::TableCatalogStoreError) -> S3Error {
    match err {
        err @ crate::table_catalog::TableCatalogStoreError::Conflict(_) => catalog_store_error(err),
        _ => iceberg_rest_error(
            ICEBERG_ERROR_REST,
            StatusCode::INTERNAL_SERVER_ERROR,
            "existing generated metadata is invalid",
        ),
    }
}

pub(crate) fn compare_generated_metadata_with_standard_commit(
    metadata: &serde_json::Value,
    expected_metadata: &serde_json::Value,
    updates: &[serde_json::Value],
    previous_metadata_location: &str,
) -> S3Result<GeneratedMetadataComparison> {
    let table_uuid = crate::table_catalog::table_metadata_uuid(metadata).map_err(generated_metadata_error)?;
    if metadata_table_uuid(expected_metadata)? != table_uuid {
        crate::table_catalog::validate_supported_table_metadata(metadata).map_err(generated_metadata_error)?;
        return Ok(GeneratedMetadataComparison::DifferentTable);
    }
    let timestamp_ms = metadata
        .get("last-updated-ms")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| {
            iceberg_rest_error(
                ICEBERG_ERROR_REST,
                StatusCode::INTERNAL_SERVER_ERROR,
                "existing generated metadata is invalid",
            )
        })?;
    if standard_commit_metadata_matches(expected_metadata, updates, previous_metadata_location, timestamp_ms, metadata)? {
        return Ok(GeneratedMetadataComparison::MatchingCommit);
    }
    crate::table_catalog::validate_supported_table_metadata(metadata).map_err(generated_metadata_error)?;
    Err(iceberg_rest_error(
        ICEBERG_ERROR_COMMIT_FAILED,
        StatusCode::CONFLICT,
        "generated metadata location already contains a different commit",
    ))
}

pub(crate) fn validate_table_commit_requirements(
    metadata: &serde_json::Value,
    requirements: &[serde_json::Value],
) -> S3Result<()> {
    crate::table_catalog::validate_table_commit_requirements(metadata, requirements).map_err(|error| match error {
        crate::table_catalog::TableCatalogStoreError::Invalid(message) => s3_error!(InvalidRequest, "{message}"),
        crate::table_catalog::TableCatalogStoreError::Conflict(message) => commit_requirement_failed(message),
        other => catalog_store_error(other),
    })
}

pub(crate) fn request_has_assert_create_requirement(request: &RestCommitTableRequest) -> bool {
    request
        .requirements
        .iter()
        .any(|requirement| requirement.get("type").and_then(serde_json::Value::as_str) == Some("assert-create"))
}

pub(crate) fn validate_create_table_commit_requirements(requirements: &[serde_json::Value]) -> S3Result<()> {
    if requirements.is_empty()
        || requirements
            .iter()
            .any(|requirement| requirement.get("type").and_then(serde_json::Value::as_str) != Some("assert-create"))
    {
        return Err(S3Error::from(ApiError::invalid_request(
            "create table commit requires only assert-create requirements",
        )));
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn apply_table_commit_updates(
    metadata: serde_json::Value,
    updates: &[serde_json::Value],
    previous_metadata_location: &str,
) -> S3Result<serde_json::Value> {
    apply_table_commit_updates_at(metadata, updates, previous_metadata_location, current_time_millis())
}

pub(crate) fn apply_table_commit_updates_at(
    metadata: serde_json::Value,
    updates: &[serde_json::Value],
    previous_metadata_location: &str,
    commit_timestamp_ms: i64,
) -> S3Result<serde_json::Value> {
    apply_table_commit_updates_at_with_trim(metadata, updates, previous_metadata_location, commit_timestamp_ms, true)
}

pub(crate) fn apply_table_commit_updates_at_with_trim(
    metadata: serde_json::Value,
    updates: &[serde_json::Value],
    previous_metadata_location: &str,
    commit_timestamp_ms: i64,
    trim_metadata_log: bool,
) -> S3Result<serde_json::Value> {
    apply_table_updates_at_with_trim(
        metadata,
        updates,
        TableMetadataUpdateMode::Existing {
            previous_metadata_location,
        },
        commit_timestamp_ms,
        trim_metadata_log,
    )
}

pub(crate) fn standard_commit_metadata_matches(
    expected_metadata: &serde_json::Value,
    updates: &[serde_json::Value],
    previous_metadata_location: &str,
    commit_timestamp_ms: i64,
    persisted_metadata: &serde_json::Value,
) -> S3Result<bool> {
    let rebuilt =
        apply_table_commit_updates_at(expected_metadata.clone(), updates, previous_metadata_location, commit_timestamp_ms)?;
    if &rebuilt == persisted_metadata {
        return Ok(true);
    }

    let log_len = |metadata: &serde_json::Value| {
        metadata
            .get("metadata-log")
            .and_then(serde_json::Value::as_array)
            .map(Vec::len)
    };
    if log_len(persisted_metadata) > log_len(&rebuilt) {
        let legacy_rebuilt = apply_table_commit_updates_at_with_trim(
            expected_metadata.clone(),
            updates,
            previous_metadata_location,
            commit_timestamp_ms,
            false,
        )?;
        return Ok(&legacy_rebuilt == persisted_metadata);
    }
    Ok(false)
}

pub(crate) fn apply_table_create_updates_at(
    updates: &[serde_json::Value],
    commit_timestamp_ms: i64,
) -> S3Result<serde_json::Value> {
    let format_version = updates
        .iter()
        .find(|update| update.get("action").and_then(serde_json::Value::as_str) == Some("upgrade-format-version"))
        .and_then(|update| update.get("format-version"))
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(2);
    let mut metadata = serde_json::json!({
        "format-version": format_version,
        "last-updated-ms": commit_timestamp_ms,
        "last-column-id": 0,
        "schemas": [],
        "current-schema-id": -1,
        "partition-specs": [],
        "default-spec-id": -1,
        "last-partition-id": 999,
        "sort-orders": [],
        "default-sort-order-id": -1,
        "properties": {},
        "current-snapshot-id": -1,
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
        "refs": {}
    });
    if format_version == 2 {
        metadata_object_mut(&mut metadata)?.insert("last-sequence-number".to_string(), serde_json::Value::from(0));
    }
    apply_table_updates_at(metadata, updates, TableMetadataUpdateMode::Create, commit_timestamp_ms)
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum TableMetadataUpdateMode<'a> {
    Create,
    Existing { previous_metadata_location: &'a str },
}

impl TableMetadataUpdateMode<'_> {
    fn initial_catalog_id(self, array_key: &str) -> Option<i64> {
        match (self, array_key) {
            (Self::Create, "schemas" | "partition-specs") => Some(0),
            (Self::Create, "sort-orders") => Some(1),
            (Self::Create, _) | (Self::Existing { .. }, _) => None,
        }
    }
}

pub(crate) fn apply_table_updates_at(
    metadata: serde_json::Value,
    updates: &[serde_json::Value],
    mode: TableMetadataUpdateMode<'_>,
    commit_timestamp_ms: i64,
) -> S3Result<serde_json::Value> {
    apply_table_updates_at_with_trim(metadata, updates, mode, commit_timestamp_ms, true)
}

fn apply_table_updates_at_with_trim(
    mut metadata: serde_json::Value,
    updates: &[serde_json::Value],
    mode: TableMetadataUpdateMode<'_>,
    commit_timestamp_ms: i64,
    trim_metadata_log: bool,
) -> S3Result<serde_json::Value> {
    if !metadata.is_object() {
        return Err(s3_error!(InvalidRequest, "current table metadata must be a JSON object"));
    }
    if matches!(mode, TableMetadataUpdateMode::Existing { .. }) && metadata.get("format-version").is_some() {
        crate::table_catalog::synchronize_table_metadata_version_fields(&mut metadata).map_err(catalog_store_error)?;
    }
    let mut next_schema_id = next_catalog_id_for_updates(
        &metadata,
        updates,
        "add-schema",
        "schemas",
        "schema-id",
        mode.initial_catalog_id("schemas"),
    )?;
    let mut next_spec_id = next_catalog_id_for_updates(
        &metadata,
        updates,
        "add-spec",
        "partition-specs",
        "spec-id",
        mode.initial_catalog_id("partition-specs"),
    )?;
    let mut next_sort_order_id = next_catalog_id_for_updates(
        &metadata,
        updates,
        "add-sort-order",
        "sort-orders",
        "order-id",
        mode.initial_catalog_id("sort-orders"),
    )?;
    let mut last_added_schema_id = None;
    let mut last_added_spec_id = None;
    let mut last_added_sort_order_id = None;
    let mut snapshot_roots = if updates.iter().any(|update| update["action"] == "set-snapshot-ref") {
        SnapshotCommitRoots::new(&metadata)
    } else {
        SnapshotCommitRoots::default()
    };

    for update in updates {
        let action = update
            .get("action")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| s3_error!(InvalidRequest, "table update action is required"))?;
        match action {
            "assign-uuid" => apply_assign_uuid_update(&mut metadata, update, "table-uuid", "table")?,
            "upgrade-format-version" => apply_upgrade_format_version_update(&mut metadata, update)?,
            "add-schema" => {
                let candidate_schema = update
                    .get("schema")
                    .ok_or_else(|| s3_error!(InvalidRequest, "add-schema requires schema"))?;
                if !candidate_schema.is_object() {
                    return Err(s3_error!(InvalidRequest, "add-schema schema must be a JSON object"));
                }
                let existing_schema_id = metadata
                    .get("schemas")
                    .and_then(serde_json::Value::as_array)
                    .and_then(|schemas| crate::table_catalog::find_equivalent_table_schema_id(schemas, candidate_schema));
                let schema_id = if let Some(existing_id) = existing_schema_id {
                    apply_reuse_table_schema_update(&mut metadata, candidate_schema)?;
                    existing_id
                } else {
                    let assigned_id = take_catalog_assigned_id(&mut next_schema_id, "schema-id")?;
                    apply_add_table_schema_update(&mut metadata, update, assigned_id)?;
                    assigned_id
                };
                last_added_schema_id = Some(schema_id);
            }
            "set-current-schema" => {
                apply_set_current_schema_update(&mut metadata, update, last_added_schema_id)?;
            }
            "add-spec" => {
                let spec_id = take_catalog_assigned_id(&mut next_spec_id, "spec-id")?;
                let create_fallback_schema_id = matches!(mode, TableMetadataUpdateMode::Create)
                    .then_some(last_added_schema_id)
                    .flatten();
                apply_add_spec_update(&mut metadata, update, spec_id, create_fallback_schema_id)?;
                last_added_spec_id = Some(spec_id);
            }
            "set-default-spec" => {
                apply_set_default_spec_update(&mut metadata, update, last_added_spec_id)?;
            }
            "add-sort-order" => {
                let sort_order_id = take_catalog_assigned_id(&mut next_sort_order_id, "sort order-id")?;
                let create_fallback_schema_id = matches!(mode, TableMetadataUpdateMode::Create)
                    .then_some(last_added_schema_id)
                    .flatten();
                last_added_sort_order_id = Some(apply_add_sort_order_update(
                    &mut metadata,
                    update,
                    sort_order_id,
                    create_fallback_schema_id,
                )?);
            }
            "set-default-sort-order" => {
                apply_set_default_sort_order_update(&mut metadata, update, last_added_sort_order_id)?;
            }
            "add-snapshot" => {
                let id = apply_add_snapshot_update(&mut metadata, update)?;
                snapshot_roots.add(id, &update["snapshot"]);
            }
            "set-snapshot-ref" => {
                apply_set_snapshot_ref_update(&mut metadata, update, &mut snapshot_roots, commit_timestamp_ms)?;
            }
            "remove-snapshots" => apply_remove_snapshots_update(&mut metadata, update)?,
            "remove-snapshot-ref" => apply_remove_snapshot_ref_update(&mut metadata, update, &mut snapshot_roots)?,
            "set-location" => apply_set_location_update(&mut metadata, update)?,
            "set-properties" => apply_set_properties_update(&mut metadata, update)?,
            "remove-properties" => apply_remove_properties_update(&mut metadata, update)?,
            "set-statistics" => apply_set_snapshot_file_update(
                &mut metadata,
                update,
                "statistics",
                "statistics",
                crate::table_catalog::IcebergStatisticsFileKind::Table,
            )?,
            "remove-statistics" => apply_remove_snapshot_file_update(&mut metadata, update, "statistics")?,
            "set-partition-statistics" => {
                apply_set_snapshot_file_update(
                    &mut metadata,
                    update,
                    "partition-statistics",
                    "partition-statistics",
                    crate::table_catalog::IcebergStatisticsFileKind::Partition,
                )?;
            }
            "remove-partition-statistics" => {
                apply_remove_snapshot_file_update(&mut metadata, update, "partition-statistics")?;
            }
            "remove-partition-specs" => {
                apply_remove_metadata_ids_update(&mut metadata, update, "partition-specs", "spec-id", "spec-ids")?;
            }
            "remove-schemas" => {
                apply_remove_metadata_ids_update(&mut metadata, update, "schemas", "schema-id", "schema-ids")?;
            }
            "add-encryption-key" | "remove-encryption-key" => {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_UNSUPPORTED_OPERATION,
                    StatusCode::NOT_ACCEPTABLE,
                    "table encryption keys require Iceberg format-version 3",
                ));
            }
            _ => return Err(S3Error::from(ApiError::invalid_request(format!("unsupported table update: {action}")))),
        }
    }

    snapshot_roots.validate_publication(&metadata)?;
    prune_intermediate_snapshot_log_entries(&mut metadata, &snapshot_roots.added)?;

    if metadata.get("format-version").is_some() {
        crate::table_catalog::synchronize_table_metadata_version_fields(&mut metadata).map_err(catalog_store_error)?;
    }
    if let TableMetadataUpdateMode::Existing {
        previous_metadata_location,
    } = mode
    {
        append_previous_metadata_log(&mut metadata, previous_metadata_location)?;
        if trim_metadata_log {
            crate::table_catalog::trim_metadata_log(&mut metadata).map_err(catalog_store_error)?;
        }
    }
    metadata_object_mut(&mut metadata)?.insert("last-updated-ms".to_string(), serde_json::Value::from(commit_timestamp_ms));
    if matches!(mode, TableMetadataUpdateMode::Create) {
        crate::table_catalog::validate_supported_table_metadata(&metadata).map_err(catalog_store_error)?;
    }
    Ok(metadata)
}

pub(crate) fn prune_intermediate_snapshot_log_entries(metadata: &mut serde_json::Value, added: &BTreeSet<i64>) -> S3Result<()> {
    if added.is_empty() {
        return Ok(());
    }
    let current_snapshot_id = metadata.get("current-snapshot-id").and_then(serde_json::Value::as_i64);
    let snapshot_log = ensure_array_field(metadata, "snapshot-log")?;
    for entry in snapshot_log.iter() {
        entry
            .get("snapshot-id")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| S3Error::from(ApiError::invalid_request("snapshot-log snapshot-id must be an integer")))?;
    }
    snapshot_log.retain(|entry| {
        entry
            .get("snapshot-id")
            .and_then(serde_json::Value::as_i64)
            .is_none_or(|snapshot_id| !added.contains(&snapshot_id) || Some(snapshot_id) == current_snapshot_id)
    });
    Ok(())
}

pub(crate) fn validate_view_commit_requirements(
    metadata: &serde_json::Value,
    requirements: &[serde_json::Value],
) -> S3Result<()> {
    for requirement in requirements {
        let requirement_type = requirement
            .get("type")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| s3_error!(InvalidRequest, "commit requirement type is required"))?;
        match requirement_type {
            "assert-view-uuid" => {
                let expected = requirement
                    .get("uuid")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| s3_error!(InvalidRequest, "assert-view-uuid requires uuid"))?;
                let actual = metadata
                    .get("view-uuid")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| s3_error!(InvalidRequest, "current view metadata is missing view-uuid"))?;
                if actual != expected {
                    return Err(commit_requirement_failed("commit requirement failed: view uuid changed"));
                }
            }
            _ => {
                return Err(S3Error::from(ApiError::invalid_request(format!(
                    "unsupported view commit requirement: {requirement_type}"
                ))));
            }
        }
    }
    Ok(())
}

pub(crate) fn validate_supported_view_metadata(metadata: &serde_json::Value) -> S3Result<()> {
    crate::table_catalog::validate_supported_view_metadata(metadata).map_err(catalog_store_error)
}

pub(crate) fn apply_view_commit_updates_at(
    mut metadata: serde_json::Value,
    updates: &[serde_json::Value],
    commit_timestamp_ms: i64,
) -> S3Result<serde_json::Value> {
    if !metadata.is_object() {
        return Err(s3_error!(InvalidRequest, "current view metadata must be a JSON object"));
    }
    let mut next_schema_id = next_catalog_id_for_updates(&metadata, updates, "add-schema", "schemas", "schema-id", None)?;
    let mut last_added_schema_id = None;
    let mut last_added_view_version_id = None;
    let mut added_view_version_timestamps = BTreeMap::new();

    for update in updates {
        let action = update
            .get("action")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| s3_error!(InvalidRequest, "view update action is required"))?;
        match action {
            "assign-uuid" => apply_assign_uuid_update(&mut metadata, update, "view-uuid", "view")?,
            "upgrade-format-version" => apply_upgrade_view_format_version_update(update)?,
            "add-schema" => {
                let schema_id = take_catalog_assigned_id(&mut next_schema_id, "schema-id")?;
                apply_add_view_schema_update(&mut metadata, update, schema_id)?;
                last_added_schema_id = Some(schema_id);
            }
            "add-view-version" => {
                let (version_id, timestamp_ms) = apply_add_view_version_update(&mut metadata, update, last_added_schema_id)?;
                last_added_view_version_id = Some(version_id);
                added_view_version_timestamps.insert(version_id, timestamp_ms);
            }
            "set-current-view-version" => {
                apply_set_current_view_version_update(
                    &mut metadata,
                    update,
                    last_added_view_version_id,
                    &added_view_version_timestamps,
                    commit_timestamp_ms,
                )?;
            }
            "set-location" => apply_set_location_update(&mut metadata, update)?,
            "set-properties" => apply_set_properties_update(&mut metadata, update)?,
            "remove-properties" => apply_remove_properties_update(&mut metadata, update)?,
            _ => return Err(S3Error::from(ApiError::invalid_request(format!("unsupported view update: {action}")))),
        }
    }

    validate_supported_view_metadata(&metadata)?;
    Ok(metadata)
}

pub(crate) fn apply_set_snapshot_file_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    metadata_field: &str,
    update_field: &str,
    kind: crate::table_catalog::IcebergStatisticsFileKind,
) -> S3Result<()> {
    let value = update
        .get(update_field)
        .cloned()
        .ok_or_else(|| S3Error::from(ApiError::invalid_request(format!("{update_field} is required"))))?;
    let snapshot_id =
        crate::table_catalog::validate_iceberg_statistics_file(&value, update_field, kind).map_err(catalog_store_error)?;
    if let Some(deprecated_snapshot_id) = update.get("snapshot-id") {
        let deprecated_snapshot_id = deprecated_snapshot_id.as_i64().ok_or_else(|| {
            iceberg_rest_error(ICEBERG_ERROR_BAD_REQUEST, StatusCode::BAD_REQUEST, "snapshot-id must be an integer")
        })?;
        if deprecated_snapshot_id != snapshot_id {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_BAD_REQUEST,
                StatusCode::BAD_REQUEST,
                format!("{update_field}.snapshot-id does not match snapshot-id"),
            ));
        }
    }
    let values = ensure_array_field(metadata, metadata_field)?;
    values.retain(|value| value.get("snapshot-id").and_then(serde_json::Value::as_i64) != Some(snapshot_id));
    values.push(value);
    Ok(())
}

pub(crate) fn apply_remove_snapshot_file_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    metadata_field: &str,
) -> S3Result<()> {
    let snapshot_id = update
        .get("snapshot-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| S3Error::from(ApiError::invalid_request("remove update requires snapshot-id")))?;
    if let Some(values) = metadata.get_mut(metadata_field).and_then(serde_json::Value::as_array_mut) {
        values.retain(|value| value.get("snapshot-id").and_then(serde_json::Value::as_i64) != Some(snapshot_id));
    }
    Ok(())
}

pub(crate) fn apply_remove_metadata_ids_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    metadata_field: &str,
    id_field: &str,
    update_field: &str,
) -> S3Result<()> {
    let ids = update
        .get(update_field)
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| S3Error::from(ApiError::invalid_request(format!("{update_field} must be an array"))))?
        .iter()
        .map(|value| {
            value
                .as_i64()
                .ok_or_else(|| S3Error::from(ApiError::invalid_request(format!("{update_field} must contain integers"))))
        })
        .collect::<S3Result<BTreeSet<_>>>()?;
    if let Some(values) = metadata.get_mut(metadata_field).and_then(serde_json::Value::as_array_mut) {
        values.retain(|value| {
            value
                .get(id_field)
                .and_then(serde_json::Value::as_i64)
                .is_none_or(|id| !ids.contains(&id))
        });
    }
    Ok(())
}

pub(crate) fn apply_assign_uuid_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    uuid_field: &str,
    entity: &str,
) -> S3Result<()> {
    let uuid = update
        .get("uuid")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| s3_error!(InvalidRequest, "assign-uuid requires uuid"))?;
    let object = metadata_object_mut(metadata)?;
    if let Some(existing) = object.get(uuid_field).and_then(serde_json::Value::as_str)
        && existing != uuid
    {
        return Err(commit_requirement_failed(format!("cannot reassign {entity} uuid")));
    }
    object.insert(uuid_field.to_string(), serde_json::Value::String(uuid.to_string()));
    Ok(())
}

pub(crate) fn apply_add_view_version_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    last_added_schema_id: Option<i64>,
) -> S3Result<(i64, i64)> {
    let mut view_version = update
        .get("view-version")
        .cloned()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-view-version requires view-version"))?;
    if !view_version.is_object() {
        return Err(s3_error!(InvalidRequest, "view-version must be a JSON object"));
    }
    let version_id = view_version
        .get("version-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "view-version version-id must be an integer"))?;
    if view_version.get("schema-id").and_then(serde_json::Value::as_i64) == Some(-1) {
        let schema_id = resolve_last_added_update_id(-1, last_added_schema_id, "add-view-version", "add-schema")?;
        view_version
            .as_object_mut()
            .ok_or_else(|| s3_error!(InvalidRequest, "view-version must be a JSON object"))?
            .insert("schema-id".to_string(), serde_json::Value::from(schema_id));
    }
    let timestamp_ms = view_version
        .get("timestamp-ms")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "view-version timestamp-ms must be an integer"))?;
    ensure_array_field(metadata, "versions")?.push(view_version);
    Ok((version_id, timestamp_ms))
}

pub(crate) fn apply_set_current_view_version_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    last_added_view_version_id: Option<i64>,
    added_view_version_timestamps: &BTreeMap<i64, i64>,
    commit_timestamp_ms: i64,
) -> S3Result<()> {
    let requested_id = update
        .get("view-version-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-current-view-version requires view-version-id"))?;
    let version_id =
        resolve_last_added_update_id(requested_id, last_added_view_version_id, "set-current-view-version", "add-view-version")?;
    if metadata.get("current-version-id").and_then(serde_json::Value::as_i64) == Some(version_id) {
        return Ok(());
    }
    let history_timestamp_ms = added_view_version_timestamps
        .get(&version_id)
        .copied()
        .unwrap_or(commit_timestamp_ms);
    metadata_object_mut(metadata)?.insert("current-version-id".to_string(), serde_json::Value::from(version_id));
    ensure_array_field(metadata, "version-log")?.push(serde_json::json!({
        "timestamp-ms": history_timestamp_ms,
        "version-id": version_id
    }));
    Ok(())
}

pub(crate) fn apply_upgrade_format_version_update(metadata: &mut serde_json::Value, update: &serde_json::Value) -> S3Result<()> {
    let version = update
        .get("format-version")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "upgrade-format-version requires format-version"))?;
    let current = metadata
        .get("format-version")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "current table metadata is missing format-version"))?;
    if !(1..=2).contains(&version) {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_UNSUPPORTED_OPERATION,
            StatusCode::NOT_ACCEPTABLE,
            format!("unsupported Iceberg table format-version: {version}"),
        ));
    }
    if version < current {
        return Err(s3_error!(InvalidRequest, "format-version cannot be downgraded"));
    }
    if current == 1 && version == 2 {
        // Upgrading a v1 table establishes sequence number 0 for its existing
        // snapshots. Later updates in the same commit, such as add-snapshot,
        // validate against this watermark, so it must exist before they run.
        metadata_object_mut(metadata)?
            .entry("last-sequence-number".to_string())
            .or_insert_with(|| serde_json::Value::from(0));
        if let Some(snapshots) = metadata.get_mut("snapshots").and_then(serde_json::Value::as_array_mut) {
            for snapshot in snapshots {
                snapshot
                    .as_object_mut()
                    .ok_or_else(|| s3_error!(InvalidRequest, "snapshot must be an object"))?
                    .entry("sequence-number".to_string())
                    .or_insert_with(|| serde_json::Value::from(0));
            }
        }
    }
    metadata_object_mut(metadata)?.insert("format-version".to_string(), serde_json::Value::from(version));
    Ok(())
}

pub(crate) fn apply_upgrade_view_format_version_update(update: &serde_json::Value) -> S3Result<()> {
    let version = update
        .get("format-version")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "upgrade-format-version requires format-version"))?;
    if version != ICEBERG_VIEW_FORMAT_VERSION {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_UNSUPPORTED_OPERATION,
            StatusCode::NOT_ACCEPTABLE,
            format!("unsupported Iceberg view format-version: {version}"),
        ));
    }
    Ok(())
}

pub(crate) fn catalog_assigned_schema(update: &serde_json::Value, schema_id: i64) -> S3Result<serde_json::Value> {
    let mut schema = update
        .get("schema")
        .cloned()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-schema requires schema"))?;
    let schema_object = schema
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-schema schema must be a JSON object"))?;
    schema_object.insert("schema-id".to_string(), serde_json::Value::from(schema_id));
    Ok(schema)
}

pub(crate) fn update_table_last_column_id(metadata: &mut serde_json::Value, last_column_id: i64) -> S3Result<()> {
    let object = metadata_object_mut(metadata)?;
    let current_last = object
        .get("last-column-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "current table metadata is missing last-column-id"))?;
    object.insert("last-column-id".to_string(), serde_json::Value::from(current_last.max(last_column_id)));
    Ok(())
}

pub(crate) fn apply_reuse_table_schema_update(metadata: &mut serde_json::Value, schema: &serde_json::Value) -> S3Result<()> {
    update_table_last_column_id(metadata, max_field_id(schema))
}

pub(crate) fn apply_add_table_schema_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    schema_id: i64,
) -> S3Result<()> {
    let schema = catalog_assigned_schema(update, schema_id)?;
    let last_column_id = max_field_id(&schema);
    ensure_array_field(metadata, "schemas")?.push(schema);
    update_table_last_column_id(metadata, last_column_id)
}

pub(crate) fn apply_add_view_schema_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    schema_id: i64,
) -> S3Result<()> {
    let schema = catalog_assigned_schema(update, schema_id)?;
    ensure_array_field(metadata, "schemas")?.push(schema);
    Ok(())
}

pub(crate) fn apply_set_current_schema_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    last_added_schema_id: Option<i64>,
) -> S3Result<()> {
    let requested_id = update
        .get("schema-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-current-schema requires schema-id"))?;
    let schema_id = resolve_last_added_update_id(requested_id, last_added_schema_id, "set-current-schema", "add-schema")?;
    metadata_object_mut(metadata)?.insert("current-schema-id".to_string(), serde_json::Value::from(schema_id));
    Ok(())
}

pub(crate) fn apply_add_spec_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    spec_id: i64,
    create_fallback_schema_id: Option<i64>,
) -> S3Result<()> {
    let mut spec = update
        .get("spec")
        .cloned()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-spec requires spec"))?;
    let spec_object = spec
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-spec spec must be a JSON object"))?;
    spec_object.insert("spec-id".to_string(), serde_json::Value::from(spec_id));
    let current_last = metadata
        .get("last-partition-id")
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(999);
    let existing_fields = existing_partition_field_ids(metadata)?;
    let last_partition_id = assign_partition_field_ids(&mut spec, current_last, &existing_fields)?;
    crate::table_catalog::validate_partition_spec_sources_against_target_schema(metadata, &spec, create_fallback_schema_id)
        .map_err(catalog_store_error)?;
    ensure_array_field(metadata, "partition-specs")?.push(spec);
    let object = metadata_object_mut(metadata)?;
    object.insert("last-partition-id".to_string(), serde_json::Value::from(last_partition_id));
    Ok(())
}

pub(crate) fn existing_partition_field_ids(metadata: &serde_json::Value) -> S3Result<BTreeMap<(i64, String), i64>> {
    let mut existing = BTreeMap::new();
    for spec in metadata
        .get("partition-specs")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
    {
        for field in spec.get("fields").and_then(serde_json::Value::as_array).into_iter().flatten() {
            let source_id = field
                .get("source-id")
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| s3_error!(InvalidRequest, "partition source-id must be an integer"))?;
            let transform = field
                .get("transform")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| s3_error!(InvalidRequest, "partition transform must be a string"))?;
            let field_id = field
                .get("field-id")
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| s3_error!(InvalidRequest, "partition field-id must be an integer"))?;
            match existing.insert((source_id, transform.to_string()), field_id) {
                Some(previous) if previous != field_id => {
                    return Err(s3_error!(InvalidRequest, "equivalent partition fields must reuse the same field-id"));
                }
                _ => {}
            }
        }
    }
    Ok(existing)
}

pub(crate) fn assign_partition_field_ids(
    spec: &mut serde_json::Value,
    current_last: i64,
    existing_fields: &BTreeMap<(i64, String), i64>,
) -> S3Result<i64> {
    let fields = spec
        .get_mut("fields")
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| s3_error!(InvalidRequest, "partition spec fields must be an array"))?;
    let mut assigned_ids = BTreeSet::new();
    let mut last_partition_id = current_last;
    for field in fields.iter() {
        let field = field
            .as_object()
            .ok_or_else(|| s3_error!(InvalidRequest, "partition spec fields must be JSON objects"))?;
        let Some(field_id) = field.get("field-id") else {
            continue;
        };
        let field_id = field_id
            .as_i64()
            .ok_or_else(|| s3_error!(InvalidRequest, "partition field-id must be an integer"))?;
        if i32::try_from(field_id).is_err() || !assigned_ids.insert(field_id) {
            return Err(s3_error!(InvalidRequest, "partition field-id must be a unique signed 32-bit integer"));
        }
        let source_id = field
            .get("source-id")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| s3_error!(InvalidRequest, "partition source-id must be an integer"))?;
        let transform = field
            .get("transform")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| s3_error!(InvalidRequest, "partition transform must be a string"))?;
        if existing_fields
            .get(&(source_id, transform.to_string()))
            .is_some_and(|existing_id| *existing_id != field_id)
        {
            return Err(s3_error!(InvalidRequest, "equivalent partition fields must reuse the same field-id"));
        }
        last_partition_id = last_partition_id.max(field_id);
    }
    for field in fields.iter_mut().filter(|field| field.get("field-id").is_none()) {
        let source_id = field
            .get("source-id")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| s3_error!(InvalidRequest, "partition source-id must be an integer"))?;
        let transform = field
            .get("transform")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| s3_error!(InvalidRequest, "partition transform must be a string"))?;
        let field_id = match existing_fields.get(&(source_id, transform.to_string())) {
            Some(field_id) => *field_id,
            None => {
                last_partition_id = last_partition_id
                    .checked_add(1)
                    .filter(|field_id| i32::try_from(*field_id).is_ok())
                    .ok_or_else(|| s3_error!(InvalidRequest, "partition field-id exceeds the signed 32-bit range"))?;
                last_partition_id
            }
        };
        if !assigned_ids.insert(field_id) {
            return Err(s3_error!(InvalidRequest, "partition field-id must be unique within a partition spec"));
        }
        field
            .as_object_mut()
            .ok_or_else(|| s3_error!(InvalidRequest, "partition spec fields must be JSON objects"))?
            .insert("field-id".to_string(), serde_json::Value::from(field_id));
    }
    Ok(last_partition_id)
}

pub(crate) fn apply_set_default_spec_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    last_added_spec_id: Option<i64>,
) -> S3Result<()> {
    let requested_id = update
        .get("spec-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-default-spec requires spec-id"))?;
    let spec_id = resolve_last_added_update_id(requested_id, last_added_spec_id, "set-default-spec", "add-spec")?;
    metadata_object_mut(metadata)?.insert("default-spec-id".to_string(), serde_json::Value::from(spec_id));
    Ok(())
}

pub(crate) fn apply_add_sort_order_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    sort_order_id: i64,
    create_fallback_schema_id: Option<i64>,
) -> S3Result<i64> {
    let mut sort_order = update
        .get("sort-order")
        .cloned()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-sort-order requires sort-order"))?;
    let sort_order_object = sort_order
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-sort-order sort-order must be a JSON object"))?;
    let fields_are_empty = sort_order_object
        .get("fields")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| s3_error!(InvalidRequest, "sort-order fields must be an array"))?
        .is_empty();
    let assigned_id = if fields_are_empty { 0 } else { sort_order_id };
    sort_order_object.insert("order-id".to_string(), serde_json::Value::from(assigned_id));
    crate::table_catalog::validate_sort_order_sources_against_target_schema(metadata, &sort_order, create_fallback_schema_id)
        .map_err(catalog_store_error)?;
    let sort_orders = ensure_array_field(metadata, "sort-orders")?;
    if assigned_id == 0 {
        sort_orders.retain(|order| order.get("order-id").and_then(serde_json::Value::as_i64) != Some(0));
    }
    sort_orders.push(sort_order);
    Ok(assigned_id)
}

pub(crate) fn apply_set_default_sort_order_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    last_added_sort_order_id: Option<i64>,
) -> S3Result<()> {
    let requested_id = update
        .get("sort-order-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-default-sort-order requires sort-order-id"))?;
    let sort_order_id =
        resolve_last_added_update_id(requested_id, last_added_sort_order_id, "set-default-sort-order", "add-sort-order")?;
    metadata_object_mut(metadata)?.insert("default-sort-order-id".to_string(), serde_json::Value::from(sort_order_id));
    Ok(())
}

pub(crate) fn apply_add_snapshot_update(metadata: &mut serde_json::Value, update: &serde_json::Value) -> S3Result<i64> {
    let snapshot = update
        .get("snapshot")
        .cloned()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-snapshot requires snapshot"))?;
    let format_version = metadata
        .get("format-version")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "current table metadata is missing format-version"))?;
    if format_version == 2 && snapshot.get("manifests").is_some() {
        return Err(s3_error!(InvalidRequest, "Iceberg v2 snapshots require manifest-list"));
    }
    let snapshot_id = snapshot
        .get("snapshot-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "snapshot-id must be an integer"))?;
    let sequence_number = snapshot_sequence_number(&snapshot, format_version)?;
    snapshot
        .get("timestamp-ms")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "snapshot timestamp-ms must be an integer"))?;
    validate_added_snapshot(metadata, &snapshot, snapshot_id, sequence_number, format_version)?;
    ensure_array_field(metadata, "snapshots")?.push(snapshot);
    if format_version > 1 {
        metadata_object_mut(metadata)?.insert("last-sequence-number".to_string(), serde_json::Value::from(sequence_number));
    }
    Ok(snapshot_id)
}

pub(crate) fn snapshot_sequence_number(snapshot: &serde_json::Value, format_version: i64) -> S3Result<i64> {
    let sequence_number = match snapshot.get("sequence-number") {
        Some(sequence_number) => sequence_number
            .as_i64()
            .ok_or_else(|| s3_error!(InvalidRequest, "snapshot sequence-number must be an integer")),
        None if format_version == 1 => Ok(0),
        None => Err(s3_error!(InvalidRequest, "Iceberg v2 snapshot sequence-number is required")),
    }?;
    if format_version == 1 && sequence_number != 0 {
        return Err(s3_error!(InvalidRequest, "Iceberg v1 snapshot sequence-number must be zero"));
    }
    Ok(sequence_number)
}

pub(crate) fn snapshot_parent_id(snapshot: &serde_json::Value) -> S3Result<Option<i64>> {
    snapshot
        .get("parent-snapshot-id")
        .map(|parent_snapshot_id| {
            parent_snapshot_id
                .as_i64()
                .ok_or_else(|| s3_error!(InvalidRequest, "snapshot parent-snapshot-id must be an integer"))
        })
        .transpose()
}

pub(crate) fn validate_added_snapshot(
    metadata: &serde_json::Value,
    snapshot: &serde_json::Value,
    snapshot_id: i64,
    sequence_number: i64,
    format_version: i64,
) -> S3Result<()> {
    if metadata
        .get("snapshots")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|snapshots| {
            snapshots
                .iter()
                .any(|snapshot| snapshot.get("snapshot-id").and_then(serde_json::Value::as_i64) == Some(snapshot_id))
        })
    {
        return Err(commit_requirement_failed("snapshot id already exists"));
    }

    let parent_snapshot_id = snapshot_parent_id(snapshot)?;
    if let Some(parent_snapshot_id) = parent_snapshot_id
        && !metadata
            .get("snapshots")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|snapshots| {
                snapshots
                    .iter()
                    .any(|snapshot| snapshot.get("snapshot-id").and_then(serde_json::Value::as_i64) == Some(parent_snapshot_id))
            })
    {
        return Err(commit_requirement_failed("snapshot parent does not exist"));
    }

    if format_version > 1 {
        let current_sequence_number = metadata
            .get("last-sequence-number")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| s3_error!(InvalidRequest, "current Iceberg v2 metadata is missing last-sequence-number"))?;
        if sequence_number <= current_sequence_number {
            return Err(commit_requirement_failed("snapshot sequence number must advance"));
        }
    }

    if !snapshot_has_manifest_references(snapshot) {
        return Err(s3_error!(InvalidRequest, "snapshot manifest-list or manifests are required"));
    }

    let operation = snapshot
        .get("summary")
        .and_then(|summary| summary.get("operation"))
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| s3_error!(InvalidRequest, "snapshot summary.operation is required"))?;
    if !matches!(operation, "append" | "overwrite" | "delete" | "replace") {
        return Err(s3_error!(InvalidRequest, "unsupported snapshot operation: {operation}"));
    }

    Ok(())
}

pub(crate) fn snapshot_has_manifest_references(snapshot: &serde_json::Value) -> bool {
    if snapshot
        .get("manifest-list")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|manifest_list| !manifest_list.is_empty())
    {
        return true;
    }
    snapshot
        .get("manifests")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|manifests| {
            manifests
                .iter()
                .all(|manifest| manifest.as_str().is_some_and(|manifest| !manifest.is_empty()))
        })
}

#[derive(Default)]
pub(crate) struct SnapshotLiveFiles {
    pub(crate) data_files: BTreeMap<String, SnapshotFileIdentity>,
    pub(crate) delete_files: BTreeMap<String, SnapshotFileIdentity>,
    manifest_files: BTreeMap<String, SnapshotManifestIdentity>,
}

impl SnapshotLiveFiles {
    fn contains(&self, location: &str) -> bool {
        self.data_files.contains_key(location) || self.delete_files.contains_key(location)
    }

    pub(crate) fn live_file_count(&self) -> usize {
        self.data_files.len() + self.delete_files.len()
    }

    fn live_identity(&self, location: &str) -> Option<&SnapshotFileIdentity> {
        self.data_files.get(location).or_else(|| self.delete_files.get(location))
    }

    pub(crate) fn identity(
        &self,
        location: &str,
        object_kind: &crate::table_catalog::TableMetadataMaintenanceObjectKind,
    ) -> Option<&SnapshotFileIdentity> {
        match object_kind {
            crate::table_catalog::TableMetadataMaintenanceObjectKind::DataFile => self.data_files.get(location),
            crate::table_catalog::TableMetadataMaintenanceObjectKind::DeleteFile => self.delete_files.get(location),
            _ => None,
        }
    }
}

#[derive(Default)]
pub(crate) struct SnapshotFileChanges {
    added_data_files: BTreeSet<String>,
    added_delete_files: BTreeSet<String>,
    deleted_data_files: BTreeSet<String>,
    deleted_delete_files: BTreeSet<String>,
    existing_files: BTreeSet<String>,
    invalid_existing_files: bool,
    min_live_data_sequence_number: Option<i64>,
}

impl SnapshotFileChanges {
    fn record_existing_file(
        &mut self,
        reference: crate::table_catalog::ManifestDataFileReference,
        current_live_files: &SnapshotLiveFiles,
        partition_spec_id: i32,
    ) {
        if reference.object_kind == crate::table_catalog::TableMetadataMaintenanceObjectKind::DataFile {
            self.record_live_data_sequence(reference.sequence_number.unwrap_or(0));
        }
        self.invalid_existing_files |= !current_live_files
            .identity(&reference.location, &reference.object_kind)
            .is_some_and(|identity| identity.matches_existing_reference(&reference, partition_spec_id));
        self.invalid_existing_files |= !self.existing_files.insert(reference.location);
    }

    fn record_live_data_sequence(&mut self, sequence_number: i64) {
        self.min_live_data_sequence_number = Some(
            self.min_live_data_sequence_number
                .map_or(sequence_number, |current| current.min(sequence_number)),
        );
    }

    fn accounts_for_parent_files(&self, parent: &SnapshotLiveFiles) -> bool {
        // Existing and deleted entries are unique, disjoint, and checked against the parent.
        self.existing_files.len() + self.deleted_data_files.len() + self.deleted_delete_files.len() == parent.live_file_count()
    }

    fn has_any_change(&self) -> bool {
        !self.added_data_files.is_empty() || !self.added_delete_files.is_empty() || self.has_deleted_files()
    }

    fn has_deleted_files(&self) -> bool {
        !self.deleted_data_files.is_empty() || !self.deleted_delete_files.is_empty()
    }
}

pub(crate) struct SnapshotChangeContext<'a> {
    current_live_files: &'a SnapshotLiveFiles,
    snapshot_id: i64,
    sequence_number: i64,
}

#[derive(PartialEq, Eq)]
pub(crate) struct SnapshotManifestIdentity {
    sequence_number: Option<i64>,
    added_snapshot_id: Option<i64>,
}

pub(crate) struct SnapshotFileIdentity {
    content: crate::table_catalog::ManifestDataFileContent,
    snapshot_id: Option<i64>,
    partition_spec_id: i32,
    data_file_metadata: crate::table_catalog::ManifestDataFileMetadata,
    pub(crate) sequence_number: Option<i64>,
    pub(crate) file_sequence_number: Option<i64>,
}

impl SnapshotFileIdentity {
    fn matches_existing_reference(
        &self,
        reference: &crate::table_catalog::ManifestDataFileReference,
        partition_spec_id: i32,
    ) -> bool {
        // Iceberg v1 files have implicit sequence zero when carried into v2 manifests.
        self.content == reference.content
            && self.snapshot_id == reference.snapshot_id
            && self.partition_spec_id == partition_spec_id
            && self.data_file_metadata == reference.data_file_metadata
            && self.sequence_number.unwrap_or(0) == reference.sequence_number.unwrap_or(0)
            && self.file_sequence_number.unwrap_or(0) == reference.file_sequence_number.unwrap_or(0)
    }
}

pub(crate) fn validate_table_snapshot_commit_conflicts<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    current_metadata: &'a serde_json::Value,
    updates: &'a [serde_json::Value],
) -> BoxFuture<'a, S3Result<()>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let mut snapshot_state = current_metadata.clone();
        for update in updates {
            match update.get("action").and_then(serde_json::Value::as_str) {
                Some("upgrade-format-version") => apply_upgrade_format_version_update(&mut snapshot_state, update)?,
                Some("add-snapshot") => {
                    let snapshot = update
                        .get("snapshot")
                        .ok_or_else(|| s3_error!(InvalidRequest, "add-snapshot requires snapshot"))?;
                    validate_snapshot_file_conflicts(metadata_backend, bucket, entry, &snapshot_state, snapshot).await?;
                    apply_add_snapshot_update(&mut snapshot_state, update)?;
                }
                Some("remove-snapshots") => apply_remove_snapshots_update(&mut snapshot_state, update)?,
                _ => {}
            }
        }
        Ok(())
    })
}

pub(crate) fn validate_snapshot_file_conflicts<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    snapshot_state: &'a serde_json::Value,
    snapshot: &'a serde_json::Value,
) -> BoxFuture<'a, S3Result<()>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let snapshot_id = snapshot
            .get("snapshot-id")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| s3_error!(InvalidRequest, "snapshot-id must be an integer"))?;
        let format_version = snapshot_state
            .get("format-version")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| s3_error!(InvalidRequest, "current table metadata is missing format-version"))?;
        let sequence_number = snapshot_sequence_number(snapshot, format_version)?;
        let operation = snapshot
            .get("summary")
            .and_then(|summary| summary.get("operation"))
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| s3_error!(InvalidRequest, "snapshot summary.operation is required"))?;
        let parent_snapshot_id = snapshot_parent_id(snapshot)?;
        let parent_live_files =
            load_snapshot_live_files(metadata_backend, bucket, entry, snapshot_state, parent_snapshot_id).await?;
        let changes = load_snapshot_file_changes(
            metadata_backend,
            bucket,
            entry,
            snapshot,
            SnapshotChangeContext {
                current_live_files: &parent_live_files,
                snapshot_id,
                sequence_number,
            },
        )
        .await?;

        for location in changes.added_data_files.iter().chain(changes.added_delete_files.iter()) {
            if parent_live_files.contains(location) {
                return Err(commit_requirement_failed(
                    "commit requirement failed: added file already exists in parent snapshot",
                ));
            }
        }
        match operation {
            "append" if !changes.deleted_data_files.is_empty() || !changes.added_delete_files.is_empty() => {
                return Err(s3_error!(InvalidRequest, "append snapshot cannot delete data files or add delete files"));
            }
            "replace" if changes.has_any_change() && !changes.has_deleted_files() => {
                return Err(s3_error!(InvalidRequest, "replace snapshot operation requires deleted files"));
            }
            "delete" if !changes.added_data_files.is_empty() => {
                return Err(s3_error!(InvalidRequest, "delete snapshot cannot add data files"));
            }
            "append" | "overwrite" | "delete" | "replace" => {}
            _ => return Err(s3_error!(InvalidRequest, "unsupported snapshot operation: {operation}")),
        }

        for location in changes.deleted_data_files.iter().chain(changes.deleted_delete_files.iter()) {
            if changes.existing_files.contains(location) {
                return Err(s3_error!(InvalidRequest, "snapshot cannot mark the same file as existing and deleted"));
            }
            let Some(identity) = parent_live_files.live_identity(location) else {
                return Err(commit_requirement_failed(
                    "commit requirement failed: deleted file is not in the parent snapshot",
                ));
            };
            if operation == "append"
                && changes
                    .min_live_data_sequence_number
                    .is_some_and(|min_data_seq| identity.sequence_number.unwrap_or(0) >= min_data_seq)
            {
                return Err(s3_error!(InvalidRequest, "append snapshot cannot delete active delete files"));
            }
        }

        if changes.invalid_existing_files || !changes.accounts_for_parent_files(&parent_live_files) {
            let message = match operation {
                "append" => "append snapshot must preserve the parent snapshot's live files",
                "replace" if !changes.has_any_change() => "manifest rewrite must preserve the parent snapshot's live files",
                _ if !changes.has_any_change() => "no-op snapshot must preserve the parent snapshot's live files",
                _ if changes.invalid_existing_files => "existing manifest entry must match a live file in the parent snapshot",
                _ => "snapshot must retain or explicitly delete each live file in the parent snapshot",
            };
            return Err(s3_error!(InvalidRequest, "{message}"));
        }
        Ok(())
    })
}

pub(crate) fn load_snapshot_live_files<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    current_metadata: &'a serde_json::Value,
    snapshot_id: Option<i64>,
) -> BoxFuture<'a, S3Result<SnapshotLiveFiles>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let Some(snapshot_id) = snapshot_id else {
            return Ok(SnapshotLiveFiles::default());
        };
        let snapshot = current_metadata
            .get("snapshots")
            .and_then(serde_json::Value::as_array)
            .and_then(|snapshots| {
                snapshots
                    .iter()
                    .find(|snapshot| snapshot.get("snapshot-id").and_then(serde_json::Value::as_i64) == Some(snapshot_id))
            })
            .ok_or_else(|| commit_requirement_failed("commit requirement failed: parent snapshot no longer exists"))?;

        let mut live_files = SnapshotLiveFiles::default();
        for manifest in read_snapshot_manifest_references(metadata_backend, bucket, entry, snapshot).await? {
            let SnapshotManifestLocation {
                manifest_path,
                sequence_number,
                added_snapshot_id,
                partition_spec_id,
            } = manifest.location;
            live_files.manifest_files.insert(
                manifest_path,
                SnapshotManifestIdentity {
                    sequence_number,
                    added_snapshot_id,
                },
            );
            for reference in manifest.references {
                let status = reference
                    .entry_status
                    .ok_or_else(|| s3_error!(InvalidRequest, "manifest entry status is required"))?;
                match status {
                    0 | 1 => {
                        let identity = SnapshotFileIdentity {
                            content: reference.content,
                            snapshot_id: reference.snapshot_id,
                            partition_spec_id: partition_spec_id.unwrap_or(0),
                            data_file_metadata: reference.data_file_metadata,
                            sequence_number: reference.sequence_number,
                            file_sequence_number: reference.file_sequence_number,
                        };
                        match reference.object_kind {
                            crate::table_catalog::TableMetadataMaintenanceObjectKind::DataFile => {
                                live_files.data_files.insert(reference.location, identity);
                            }
                            crate::table_catalog::TableMetadataMaintenanceObjectKind::DeleteFile => {
                                live_files.delete_files.insert(reference.location, identity);
                            }
                            _ => {}
                        }
                    }
                    2 => {}
                    _ => return Err(s3_error!(InvalidRequest, "manifest entry status is unsupported")),
                }
            }
        }
        Ok(live_files)
    })
}

pub(crate) fn load_snapshot_file_changes<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    snapshot: &'a serde_json::Value,
    context: SnapshotChangeContext<'a>,
) -> BoxFuture<'a, S3Result<SnapshotFileChanges>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let mut changes = SnapshotFileChanges::default();
        for manifest in read_snapshot_manifest_references(metadata_backend, bucket, entry, snapshot).await? {
            let inherited_identity = context
                .current_live_files
                .manifest_files
                .get(&manifest.location.manifest_path);
            if let Some(inherited_identity) = inherited_identity {
                let candidate_identity = SnapshotManifestIdentity {
                    sequence_number: manifest.location.sequence_number,
                    added_snapshot_id: manifest.location.added_snapshot_id,
                };
                if inherited_identity
                    .sequence_number
                    .is_some_and(|sequence_number| candidate_identity.sequence_number != Some(sequence_number))
                    || inherited_identity
                        .added_snapshot_id
                        .is_some_and(|snapshot_id| candidate_identity.added_snapshot_id != Some(snapshot_id))
                {
                    return Err(s3_error!(InvalidRequest, "inherited manifest must preserve its manifest-list identity"));
                }
                for reference in manifest
                    .references
                    .into_iter()
                    .filter(|reference| matches!(reference.entry_status, Some(0 | 1)))
                {
                    changes.record_existing_file(
                        reference,
                        context.current_live_files,
                        manifest.location.partition_spec_id.unwrap_or(0),
                    );
                }
                continue;
            }
            if manifest
                .location
                .added_snapshot_id
                .is_some_and(|added_snapshot_id| added_snapshot_id != context.snapshot_id)
            {
                return Err(s3_error!(InvalidRequest, "new manifest must belong to the committed snapshot"));
            }
            if manifest
                .location
                .sequence_number
                .is_some_and(|sequence_number| sequence_number != context.sequence_number)
            {
                return Err(s3_error!(InvalidRequest, "new manifest sequence must match the committed snapshot"));
            }

            for reference in manifest.references {
                let status = reference
                    .entry_status
                    .ok_or_else(|| s3_error!(InvalidRequest, "manifest entry status is required"))?;
                if matches!(status, 1 | 2) && reference.snapshot_id != Some(context.snapshot_id) {
                    return Err(s3_error!(
                        InvalidRequest,
                        "manifest changed entries must belong to the committed snapshot"
                    ));
                }
                // Rewritten files may preserve an older data sequence number.
                if status == 1
                    && manifest
                        .location
                        .sequence_number
                        .is_some_and(|sequence_number| reference.file_sequence_number != Some(sequence_number))
                {
                    return Err(s3_error!(InvalidRequest, "added manifest entry file sequence must match its manifest"));
                }
                if status == 2
                    && let Some(current_identity) = context.current_live_files.live_identity(&reference.location)
                {
                    if current_identity.content != reference.content {
                        return Err(s3_error!(InvalidRequest, "deleted manifest entry content must match the parent snapshot"));
                    }
                    if current_identity.sequence_number.unwrap_or(0) != reference.sequence_number.unwrap_or(0)
                        || current_identity.file_sequence_number.unwrap_or(0) != reference.file_sequence_number.unwrap_or(0)
                    {
                        return Err(s3_error!(
                            InvalidRequest,
                            "deleted manifest entry must preserve the current file sequence"
                        ));
                    }
                }

                match (status, &reference.object_kind) {
                    (0, _) => {
                        changes.record_existing_file(
                            reference,
                            context.current_live_files,
                            manifest.location.partition_spec_id.unwrap_or(0),
                        );
                    }
                    (1, crate::table_catalog::TableMetadataMaintenanceObjectKind::DataFile) => {
                        changes.record_live_data_sequence(reference.sequence_number.unwrap_or(context.sequence_number));
                        if changes.added_delete_files.contains(&reference.location)
                            || !changes.added_data_files.insert(reference.location)
                        {
                            return Err(s3_error!(InvalidRequest, "snapshot contains a duplicate file reference"));
                        }
                    }
                    (1, crate::table_catalog::TableMetadataMaintenanceObjectKind::DeleteFile) => {
                        if changes.added_data_files.contains(&reference.location)
                            || !changes.added_delete_files.insert(reference.location)
                        {
                            return Err(s3_error!(InvalidRequest, "snapshot contains a duplicate file reference"));
                        }
                    }
                    (2, crate::table_catalog::TableMetadataMaintenanceObjectKind::DataFile) => {
                        if changes.deleted_delete_files.contains(&reference.location)
                            || !changes.deleted_data_files.insert(reference.location)
                        {
                            return Err(s3_error!(InvalidRequest, "snapshot contains a duplicate file reference"));
                        }
                    }
                    (2, crate::table_catalog::TableMetadataMaintenanceObjectKind::DeleteFile) => {
                        if changes.deleted_data_files.contains(&reference.location)
                            || !changes.deleted_delete_files.insert(reference.location)
                        {
                            return Err(s3_error!(InvalidRequest, "snapshot contains a duplicate file reference"));
                        }
                    }
                    _ => return Err(s3_error!(InvalidRequest, "manifest entry status is unsupported")),
                }
            }
        }
        Ok(changes)
    })
}

pub(crate) struct SnapshotManifestReferences {
    location: SnapshotManifestLocation,
    references: Vec<crate::table_catalog::ManifestDataFileReference>,
}

pub(crate) fn read_snapshot_manifest_references<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    snapshot: &'a serde_json::Value,
) -> BoxFuture<'a, S3Result<Vec<SnapshotManifestReferences>>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let manifest_locations = snapshot_manifest_locations(metadata_backend, bucket, entry, snapshot).await?;
        let mut manifests = Vec::new();
        for mut manifest_location in manifest_locations {
            let manifest_key = table_commit_object_key(
                bucket,
                entry,
                &manifest_location.manifest_path,
                crate::table_catalog::TableMetadataMaintenanceObjectKind::ManifestFile,
            )?;
            let manifest_object = metadata_backend
                .read_object_limited(bucket, &manifest_key, crate::table_catalog::TABLE_MANIFEST_AVRO_MAX_SIZE)
                .await
                .map_err(catalog_store_error)?
                .ok_or_else(|| s3_error!(InvalidRequest, "snapshot manifest object is missing"))?;
            let decoded_manifest = crate::table_catalog::decode_manifest_avro_async(manifest_object.data)
                .await
                .map_err(catalog_store_error)?;
            manifest_location.partition_spec_id = manifest_location.partition_spec_id.or(decoded_manifest.partition_spec_id);
            let file_references = decoded_manifest.references;
            let mut references = Vec::with_capacity(file_references.len());
            for mut reference in file_references {
                if reference.snapshot_id.is_none() {
                    reference.snapshot_id = manifest_location.added_snapshot_id;
                }
                if reference.sequence_number.is_none() {
                    reference.sequence_number = manifest_location.sequence_number;
                }
                if reference.file_sequence_number.is_none() {
                    reference.file_sequence_number = manifest_location.sequence_number;
                }
                validate_manifest_data_file_reference(metadata_backend, bucket, entry, &reference).await?;
                references.push(reference);
            }
            manifests.push(SnapshotManifestReferences {
                location: manifest_location,
                references,
            });
        }
        Ok(manifests)
    })
}

#[derive(Debug)]
pub(crate) struct SnapshotManifestLocation {
    manifest_path: String,
    partition_spec_id: Option<i32>,
    sequence_number: Option<i64>,
    added_snapshot_id: Option<i64>,
}

pub(crate) fn snapshot_manifest_locations<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    snapshot: &'a serde_json::Value,
) -> BoxFuture<'a, S3Result<Vec<SnapshotManifestLocation>>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        if let Some(manifest_list_location) = snapshot.get("manifest-list").and_then(serde_json::Value::as_str) {
            let manifest_list_key = table_commit_object_key(
                bucket,
                entry,
                manifest_list_location,
                crate::table_catalog::TableMetadataMaintenanceObjectKind::ManifestList,
            )?;
            let manifest_list_object = metadata_backend
                .read_object_limited(bucket, &manifest_list_key, crate::table_catalog::TABLE_MANIFEST_AVRO_MAX_SIZE)
                .await
                .map_err(catalog_store_error)?
                .ok_or_else(|| s3_error!(InvalidRequest, "snapshot manifest-list object is missing"))?;
            let references = crate::table_catalog::decode_manifest_list_avro_async(manifest_list_object.data)
                .await
                .map_err(catalog_store_error)?
                .references;
            return Ok(references
                .into_iter()
                .map(|reference| SnapshotManifestLocation {
                    manifest_path: reference.manifest_path,
                    partition_spec_id: reference.partition_spec_id,
                    sequence_number: reference.sequence_number,
                    added_snapshot_id: reference.added_snapshot_id,
                })
                .collect());
        }

        let Some(manifests) = snapshot.get("manifests").and_then(serde_json::Value::as_array) else {
            return Err(s3_error!(InvalidRequest, "snapshot manifest-list is required"));
        };
        manifests
            .iter()
            .map(|manifest| {
                manifest
                    .as_str()
                    .filter(|manifest| !manifest.is_empty())
                    .map(|manifest| SnapshotManifestLocation {
                        manifest_path: manifest.to_string(),
                        partition_spec_id: None,
                        sequence_number: None,
                        added_snapshot_id: None,
                    })
                    .ok_or_else(|| s3_error!(InvalidRequest, "snapshot manifest location must be a string"))
            })
            .collect()
    })
}

pub(crate) fn validate_manifest_data_file_reference<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    reference: &'a crate::table_catalog::ManifestDataFileReference,
) -> BoxFuture<'a, S3Result<()>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let object_key = table_commit_object_key(bucket, entry, &reference.location, reference.object_kind.clone())?;
        match reference.entry_status {
            Some(0 | 1) => {}
            Some(2) => return Ok(()),
            Some(_) => return Err(s3_error!(InvalidRequest, "manifest entry status is unsupported")),
            None => return Err(s3_error!(InvalidRequest, "manifest entry status is required")),
        }
        if !metadata_backend
            .object_exists(bucket, &object_key)
            .await
            .map_err(catalog_store_error)?
        {
            return Err(s3_error!(InvalidRequest, "manifest referenced data file is missing"));
        }
        Ok(())
    })
}

pub(crate) fn table_commit_object_key(
    bucket: &str,
    entry: &crate::table_catalog::TableEntry,
    location: &str,
    expected_kind: crate::table_catalog::TableMetadataMaintenanceObjectKind,
) -> S3Result<String> {
    let object_key = crate::table_catalog::table_catalog_object_key_from_location(bucket, location)
        .ok_or_else(|| s3_error!(InvalidRequest, "snapshot object location is invalid"))?;
    let warehouse_object_prefix = crate::table_catalog::table_warehouse_object_prefix(entry).map_err(catalog_store_error)?;
    let object_kind =
        crate::table_catalog::table_maintenance_object_kind_for_entry(entry, Some(&warehouse_object_prefix), &object_key)
            .ok_or_else(|| s3_error!(InvalidRequest, "snapshot object is outside the table warehouse"))?;
    if !crate::table_catalog::table_maintenance_object_kind_matches_reference(&object_kind, &expected_kind) {
        return Err(s3_error!(InvalidRequest, "snapshot object kind does not match manifest metadata"));
    }
    Ok(object_key)
}

#[derive(Clone, Copy, Default)]
pub(crate) struct SnapshotHistory {
    root: Option<i64>,
    // Sequence of the root or the oldest retained snapshot before an expired parent.
    first_sequence: i64,
}

impl SnapshotHistory {
    fn is_separate_from(self, other: Self, added: &BTreeSet<i64>) -> bool {
        let (root, root_sequence, oldest_retained) = match (self.root, other.root) {
            (Some(left), Some(right)) => return left != right,
            (Some(root), None) => (root, self.first_sequence, other.first_sequence),
            (None, Some(root)) => (root, other.first_sequence, self.first_sequence),
            (None, None) => return false,
        };
        // An expired ancestor predates its retained child. V1 has no sequence numbers.
        added.contains(&root) || (oldest_retained > 0 && root_sequence >= oldest_retained)
    }
}

#[derive(Default)]
pub(crate) struct SnapshotCommitRoots {
    by_snapshot: BTreeMap<i64, SnapshotHistory>,
    by_branch: BTreeMap<String, i64>,
    added: BTreeSet<i64>,
    // Branch targets assigned in this commit. A parentless snapshot may be staged with no ref.
    // Once a branch points at that new history, or a tag names it, the final metadata must still
    // have a branch on the same history. Removing or retargeting the only branch would leave the
    // root detached on a populated table.
    published_branch_snapshots: BTreeSet<i64>,
}

impl SnapshotCommitRoots {
    pub(crate) fn new(metadata: &serde_json::Value) -> Self {
        let mut roots = Self::default();
        let mut parents: BTreeMap<_, _> = metadata["snapshots"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|snapshot| {
                Some((
                    snapshot["snapshot-id"].as_i64()?,
                    (snapshot["parent-snapshot-id"].as_i64(), snapshot["sequence-number"].as_i64().unwrap_or(0)),
                ))
            })
            .collect();
        // Imported snapshots can appear in any order. Resolve each retained parent link once.
        let mut path = Vec::new();
        while let Some((&start, _)) = parents.first_key_value() {
            let mut id = start;
            let mut history = SnapshotHistory::default();
            while let Some((parent, sequence)) = parents.remove(&id) {
                path.push(id);
                history.first_sequence = sequence;
                let Some(parent) = parent else {
                    history.root = Some(id);
                    break;
                };
                id = parent;
            }
            let history = roots.by_snapshot.get(&id).copied().unwrap_or(history);
            roots.by_snapshot.extend(path.drain(..).map(|id| (id, history)));
        }

        roots.by_branch = metadata["refs"]
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(_, reference)| reference["type"] == "branch")
            .filter_map(|(name, reference)| Some((name.clone(), reference["snapshot-id"].as_i64()?)))
            .collect();
        if let Some(id) = crate::table_catalog::table_snapshot_ref_id(metadata, "main") {
            roots.by_branch.insert("main".to_owned(), id);
        }
        roots
    }

    fn add(&mut self, id: i64, snapshot: &serde_json::Value) {
        let history = match snapshot["parent-snapshot-id"].as_i64() {
            Some(parent) => self.by_snapshot.get(&parent).copied().unwrap_or_default(),
            None => SnapshotHistory {
                root: Some(id),
                first_sequence: snapshot["sequence-number"].as_i64().unwrap_or(0),
            },
        };
        self.by_snapshot.insert(id, history);
        self.added.insert(id);
    }

    pub(crate) fn set_ref(&mut self, metadata: &serde_json::Value, name: &str, is_branch: bool, id: i64) -> S3Result<()> {
        let current = self.by_branch.get(name).copied().or_else(|| {
            // Setting a branch can also replace an existing tag.
            crate::table_catalog::table_snapshot_ref_id(metadata, name).filter(|_| is_branch)
        });
        if let Some(previous) = current
            && let (Some(target), Some(source)) = (self.by_snapshot.get(&id), self.by_snapshot.get(&previous))
            && target.is_separate_from(*source, &self.added)
        {
            return Err(s3_error!(InvalidRequest, "cannot publish a new snapshot history over an existing branch"));
        }
        if is_branch || current.is_some() {
            self.by_branch.insert(name.to_owned(), id);
        }
        if is_branch {
            self.published_branch_snapshots.insert(id);
        }
        Ok(())
    }

    fn added_history_root(&self, snapshot_id: i64) -> Option<i64> {
        let root = self.by_snapshot.get(&snapshot_id)?.root?;
        self.added.contains(&root).then_some(root)
    }

    fn validate_publication(&self, metadata: &serde_json::Value) -> S3Result<()> {
        let retained = metadata
            .get("snapshots")
            .and_then(serde_json::Value::as_array)
            .map(|snapshots| {
                snapshots
                    .iter()
                    .filter_map(|snapshot| snapshot.get("snapshot-id").and_then(serde_json::Value::as_i64))
                    .collect::<BTreeSet<_>>()
            })
            .unwrap_or_default();
        let history_retained = |root: i64| {
            self.by_snapshot
                .iter()
                .any(|(id, history)| history.root == Some(root) && self.added.contains(id) && retained.contains(id))
        };
        let mut surviving_branch_roots = BTreeSet::new();
        let mut required_roots = BTreeSet::new();
        if let Some(refs) = metadata.get("refs").and_then(serde_json::Value::as_object) {
            for reference in refs.values() {
                let Some(snapshot_id) = reference.get("snapshot-id").and_then(serde_json::Value::as_i64) else {
                    continue;
                };
                let Some(root) = self.added_history_root(snapshot_id) else {
                    continue;
                };
                match reference.get("type").and_then(serde_json::Value::as_str) {
                    Some("branch") => {
                        surviving_branch_roots.insert(root);
                    }
                    Some("tag") => {
                        required_roots.insert(root);
                    }
                    _ => {}
                }
            }
        }
        for snapshot_id in &self.published_branch_snapshots {
            let Some(root) = self.added_history_root(*snapshot_id) else {
                continue;
            };
            if history_retained(root) {
                required_roots.insert(root);
            }
        }
        if required_roots.iter().any(|root| !surviving_branch_roots.contains(root)) {
            return Err(s3_error!(InvalidRequest, "cannot publish a snapshot history without a surviving branch"));
        }
        Ok(())
    }
}

pub(crate) fn apply_set_snapshot_ref_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    roots: &mut SnapshotCommitRoots,
    commit_timestamp_ms: i64,
) -> S3Result<()> {
    let ref_name = update
        .get("ref-name")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-snapshot-ref requires ref-name"))?;
    let snapshot_id = update
        .get("snapshot-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-snapshot-ref requires snapshot-id"))?;
    let reference = update
        .as_object()
        .ok_or_else(|| s3_error!(InvalidRequest, "set-snapshot-ref must be a JSON object"))?
        .iter()
        .filter(|(key, _)| key.as_str() != "action" && key.as_str() != "ref-name")
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<serde_json::Map<_, _>>();
    let snapshot = metadata
        .get("snapshots")
        .and_then(serde_json::Value::as_array)
        .and_then(|snapshots| {
            snapshots
                .iter()
                .find(|snapshot| snapshot.get("snapshot-id").and_then(serde_json::Value::as_i64) == Some(snapshot_id))
        })
        .ok_or_else(|| s3_error!(InvalidRequest, "set-snapshot-ref targets an unknown snapshot"))?;
    let new_snapshot = roots.added.contains(&snapshot_id);
    roots.set_ref(
        metadata,
        ref_name,
        reference.get("type").and_then(serde_json::Value::as_str) == Some("branch"),
        snapshot_id,
    )?;
    let next_reference = serde_json::Value::Object(reference);
    let unchanged = metadata
        .get("refs")
        .and_then(serde_json::Value::as_object)
        .and_then(|refs| refs.get(ref_name))
        == Some(&next_reference);
    let timestamp_ms = if ref_name == "main" && !unchanged && new_snapshot {
        snapshot
            .get("timestamp-ms")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| s3_error!(InvalidRequest, "snapshot timestamp-ms must be an integer"))?
    } else {
        commit_timestamp_ms
    };
    ensure_object_field(metadata, "refs")?.insert(ref_name.to_string(), next_reference);
    if ref_name == "main" {
        metadata_object_mut(metadata)?.insert("current-snapshot-id".to_string(), serde_json::Value::from(snapshot_id));
        if !unchanged {
            ensure_array_field(metadata, "snapshot-log")?.push(serde_json::json!({
                "timestamp-ms": timestamp_ms,
                "snapshot-id": snapshot_id
            }));
        }
    }
    Ok(())
}

pub(crate) fn apply_remove_snapshots_update(metadata: &mut serde_json::Value, update: &serde_json::Value) -> S3Result<()> {
    let ids = update
        .get("snapshot-ids")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| s3_error!(InvalidRequest, "remove-snapshots requires snapshot-ids"))?
        .iter()
        .map(|snapshot_id| {
            snapshot_id
                .as_i64()
                .ok_or_else(|| s3_error!(InvalidRequest, "snapshot-ids must contain integers"))
        })
        .collect::<S3Result<BTreeSet<_>>>()?;
    let snapshots = ensure_array_field(metadata, "snapshots")?;
    let snapshot_count = snapshots.len();
    snapshots.retain(|snapshot| {
        snapshot
            .get("snapshot-id")
            .and_then(serde_json::Value::as_i64)
            .is_none_or(|snapshot_id| !ids.contains(&snapshot_id))
    });
    let removed_snapshot = snapshots.len() != snapshot_count;
    if removed_snapshot {
        let remaining_snapshot_ids = snapshots
            .iter()
            .filter_map(|snapshot| snapshot.get("snapshot-id").and_then(serde_json::Value::as_i64))
            .collect::<BTreeSet<_>>();
        let snapshot_log = ensure_array_field(metadata, "snapshot-log")?;
        let previous_log = std::mem::take(snapshot_log);
        for log in previous_log {
            let snapshot_id = log
                .get("snapshot-id")
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| s3_error!(InvalidRequest, "snapshot-log snapshot-id must be an integer"))?;
            if remaining_snapshot_ids.contains(&snapshot_id) {
                snapshot_log.push(log);
            } else {
                snapshot_log.clear();
            }
        }
    }
    let dangling_refs = metadata
        .get("refs")
        .and_then(serde_json::Value::as_object)
        .into_iter()
        .flat_map(|refs| refs.iter())
        .filter_map(|(name, reference)| {
            reference
                .get("snapshot-id")
                .and_then(serde_json::Value::as_i64)
                .filter(|snapshot_id| ids.contains(snapshot_id))
                .map(|_| name.clone())
        })
        .collect::<Vec<_>>();
    let removed_main = dangling_refs.iter().any(|name| name == "main")
        || metadata
            .get("current-snapshot-id")
            .and_then(serde_json::Value::as_i64)
            .is_some_and(|snapshot_id| ids.contains(&snapshot_id));
    let refs = ensure_object_field(metadata, "refs")?;
    for name in dangling_refs {
        refs.remove(&name);
    }
    if removed_main {
        metadata_object_mut(metadata)?.insert("current-snapshot-id".to_string(), serde_json::Value::from(-1));
    }
    for field in ["statistics", "partition-statistics"] {
        if let Some(values) = metadata.get_mut(field).and_then(serde_json::Value::as_array_mut) {
            values.retain(|value| {
                value
                    .get("snapshot-id")
                    .and_then(serde_json::Value::as_i64)
                    .is_none_or(|snapshot_id| !ids.contains(&snapshot_id))
            });
        }
    }
    Ok(())
}

pub(crate) fn apply_remove_snapshot_ref_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    roots: &mut SnapshotCommitRoots,
) -> S3Result<()> {
    let ref_name = update
        .get("ref-name")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| s3_error!(InvalidRequest, "remove-snapshot-ref requires ref-name"))?;
    let clears_current = ref_name == "main" && crate::table_catalog::table_snapshot_ref_id(metadata, ref_name).is_some();
    ensure_object_field(metadata, "refs")?.remove(ref_name);
    // Only explicit ref removal permits a new history. Snapshot expiration may also remove a ref from metadata.
    roots.by_branch.remove(ref_name);
    if clears_current {
        metadata_object_mut(metadata)?.insert("current-snapshot-id".to_string(), serde_json::Value::from(-1));
    }
    Ok(())
}

pub(crate) fn apply_set_location_update(metadata: &mut serde_json::Value, update: &serde_json::Value) -> S3Result<()> {
    let location = update
        .get("location")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-location requires location"))?;
    metadata_object_mut(metadata)?.insert("location".to_string(), serde_json::Value::String(location.to_string()));
    Ok(())
}

pub(crate) fn apply_set_properties_update(metadata: &mut serde_json::Value, update: &serde_json::Value) -> S3Result<()> {
    let updates = update
        .get("updates")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-properties requires updates"))?;
    let properties = ensure_object_field(metadata, "properties")?;
    for (key, value) in updates {
        let value = value
            .as_str()
            .ok_or_else(|| s3_error!(InvalidRequest, "table property values must be strings"))?;
        properties.insert(key.clone(), serde_json::Value::String(value.to_string()));
    }
    Ok(())
}

pub(crate) fn apply_remove_properties_update(metadata: &mut serde_json::Value, update: &serde_json::Value) -> S3Result<()> {
    let removals = update
        .get("removals")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| s3_error!(InvalidRequest, "remove-properties requires removals"))?;
    let properties = ensure_object_field(metadata, "properties")?;
    for removal in removals {
        let key = removal
            .as_str()
            .ok_or_else(|| s3_error!(InvalidRequest, "property removals must be strings"))?;
        properties.remove(key);
    }
    Ok(())
}

pub(crate) fn append_previous_metadata_log(metadata: &mut serde_json::Value, previous_metadata_location: &str) -> S3Result<()> {
    let previous_metadata_timestamp = metadata
        .get("last-updated-ms")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "current table metadata is missing last-updated-ms"))?;
    ensure_array_field(metadata, "metadata-log")?.push(serde_json::json!({
        "timestamp-ms": previous_metadata_timestamp,
        "metadata-file": previous_metadata_location
    }));
    Ok(())
}

pub(crate) fn metadata_object_mut(metadata: &mut serde_json::Value) -> S3Result<&mut serde_json::Map<String, serde_json::Value>> {
    metadata
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "table metadata must be a JSON object"))
}

pub(crate) fn ensure_array_field<'a>(metadata: &'a mut serde_json::Value, key: &str) -> S3Result<&'a mut Vec<serde_json::Value>> {
    let object = metadata_object_mut(metadata)?;
    object
        .entry(key.to_string())
        .or_insert_with(|| serde_json::Value::Array(Vec::new()));
    object
        .get_mut(key)
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| s3_error!(InvalidRequest, "metadata field {key} must be an array"))
}

pub(crate) fn ensure_object_field<'a>(
    metadata: &'a mut serde_json::Value,
    key: &str,
) -> S3Result<&'a mut serde_json::Map<String, serde_json::Value>> {
    let object = metadata_object_mut(metadata)?;
    object
        .entry(key.to_string())
        .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
    object
        .get_mut(key)
        .and_then(serde_json::Value::as_object_mut)
        .ok_or_else(|| s3_error!(InvalidRequest, "metadata field {key} must be an object"))
}

pub(crate) fn validate_commit_item_count(label: &str, count: usize, max_count: usize) -> S3Result<()> {
    if count > max_count {
        return Err(s3_error!(InvalidRequest, "{label} exceeds the maximum count of {max_count}"));
    }
    Ok(())
}

pub(crate) fn validate_rest_commit_item_counts(
    requirements: &[serde_json::Value],
    updates: &[serde_json::Value],
) -> S3Result<()> {
    validate_commit_item_count("commit requirements", requirements.len(), TABLE_CATALOG_COMMIT_REQUIREMENT_MAX_COUNT)?;
    validate_commit_item_count("commit updates", updates.len(), TABLE_CATALOG_COMMIT_UPDATE_MAX_COUNT)
}

pub(crate) fn next_catalog_id_for_updates(
    metadata: &serde_json::Value,
    updates: &[serde_json::Value],
    action: &str,
    array_key: &str,
    id_key: &str,
    initial_id: Option<i64>,
) -> S3Result<Option<i64>> {
    updates
        .iter()
        .any(|update| update.get("action").and_then(serde_json::Value::as_str) == Some(action))
        .then(|| next_array_object_i64(metadata, array_key, id_key, initial_id))
        .transpose()
}

pub(crate) fn take_catalog_assigned_id(next_id: &mut Option<i64>, label: &str) -> S3Result<i64> {
    let next_id = next_id
        .as_mut()
        .ok_or_else(|| s3_error!(InternalError, "catalog-assigned {label} state is missing"))?;
    let assigned_id = *next_id;
    *next_id = next_id
        .checked_add(1)
        .ok_or_else(|| s3_error!(InvalidRequest, "catalog-assigned {label} exceeds the signed 64-bit range"))?;
    Ok(assigned_id)
}

pub(crate) fn next_array_object_i64(
    metadata: &serde_json::Value,
    array_key: &str,
    id_key: &str,
    initial_id: Option<i64>,
) -> S3Result<i64> {
    match last_array_object_i64(metadata, array_key, id_key) {
        Ok(last_id) => last_id
            .checked_add(1)
            .ok_or_else(|| s3_error!(InvalidRequest, "metadata field {array_key} {id_key} exceeds the signed 64-bit range")),
        Err(_)
            if metadata
                .get(array_key)
                .and_then(serde_json::Value::as_array)
                .is_some_and(Vec::is_empty) =>
        {
            initial_id
                .ok_or_else(|| S3Error::from(ApiError::invalid_request(format!("metadata field {array_key} has no {id_key}"))))
        }
        Err(err) => Err(err),
    }
}

pub(crate) fn last_array_object_i64(metadata: &serde_json::Value, array_key: &str, id_key: &str) -> S3Result<i64> {
    let values = metadata
        .get(array_key)
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| s3_error!(InvalidRequest, "metadata field {array_key} must be an array"))?;
    values
        .iter()
        .filter_map(|value| value.get(id_key).and_then(serde_json::Value::as_i64))
        .max()
        .ok_or_else(|| s3_error!(InvalidRequest, "metadata field {array_key} has no {id_key}"))
}

pub(crate) fn resolve_last_added_update_id(
    requested_id: i64,
    last_added_id: Option<i64>,
    update_action: &str,
    required_action: &str,
) -> S3Result<i64> {
    if requested_id != -1 {
        return Ok(requested_id);
    }
    last_added_id.ok_or_else(|| s3_error!(InvalidRequest, "{update_action} id -1 requires a preceding {required_action} update"))
}

pub(crate) fn table_commit_operation(metadata: &serde_json::Value) -> String {
    metadata
        .get("snapshots")
        .and_then(serde_json::Value::as_array)
        .and_then(|snapshots| snapshots.last())
        .and_then(|snapshot| snapshot.get("summary"))
        .and_then(|summary| summary.get("operation"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("commit")
        .to_string()
}
