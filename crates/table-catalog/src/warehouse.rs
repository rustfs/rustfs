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

use futures::future::BoxFuture;

use super::*;

fn normalize_warehouse_object_prefix(object_prefix: &str, max_prefix_depth: Option<usize>) -> TableCatalogStoreResult<String> {
    let object_prefix = object_prefix.strip_suffix('/').unwrap_or(object_prefix);
    if object_prefix.is_empty() {
        return Err(TableCatalogStoreError::Invalid(
            "table warehouse location must include an object prefix".to_string(),
        ));
    }
    if object_prefix.contains('\\') {
        return Err(TableCatalogStoreError::Invalid(
            "table warehouse location contains an invalid path separator".to_string(),
        ));
    }
    if object_prefix.contains(['*', '?', '[', ']']) {
        return Err(TableCatalogStoreError::Invalid(
            "table warehouse location cannot contain wildcard characters".to_string(),
        ));
    }
    let mut segment_count = 0;
    for segment in object_prefix.split('/') {
        segment_count += 1;
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(TableCatalogStoreError::Invalid(
                "table warehouse location contains an invalid path segment".to_string(),
            ));
        }
    }
    if max_prefix_depth.is_some_and(|max_prefix_depth| segment_count > max_prefix_depth) {
        return Err(TableCatalogStoreError::Invalid(
            "table warehouse location exceeds the maximum prefix depth".to_string(),
        ));
    }

    let mut normalized = object_prefix.to_string();
    normalized.push('/');
    Ok(normalized)
}

fn warehouse_object_prefix_from_location(
    table_bucket: &str,
    warehouse_location: &str,
    max_prefix_depth: Option<usize>,
) -> TableCatalogStoreResult<String> {
    let location = warehouse_location
        .strip_prefix("s3://")
        .ok_or_else(|| TableCatalogStoreError::Invalid("table warehouse location must be an s3 URI".to_string()))?;
    let (bucket, object_prefix) = location
        .split_once('/')
        .ok_or_else(|| TableCatalogStoreError::Invalid("table warehouse location must include an object prefix".to_string()))?;
    if bucket != table_bucket {
        return Err(TableCatalogStoreError::Invalid(
            "table warehouse location must be inside the table bucket".to_string(),
        ));
    }
    if is_reserved_table_object_key(object_prefix.strip_suffix('/').unwrap_or(object_prefix)) {
        return Err(TableCatalogStoreError::Invalid(
            "table warehouse location overlaps the reserved table catalog prefix".to_string(),
        ));
    }
    normalize_warehouse_object_prefix(object_prefix, max_prefix_depth)
}

pub fn table_warehouse_object_prefix_from_location(
    table_bucket: &str,
    warehouse_location: &str,
) -> TableCatalogStoreResult<String> {
    warehouse_object_prefix_from_location(table_bucket, warehouse_location, Some(WAREHOUSE_INDEX_MAX_PREFIX_DEPTH))
}

pub fn view_warehouse_object_prefix_from_location(
    table_bucket: &str,
    warehouse_location: &str,
) -> TableCatalogStoreResult<String> {
    warehouse_object_prefix_from_location(table_bucket, warehouse_location, None)
}

pub fn validate_table_warehouse_location(table_bucket: &str, warehouse_location: &str) -> TableCatalogStoreResult<()> {
    table_warehouse_object_prefix_from_location(table_bucket, warehouse_location).map(|_| ())
}

pub fn validate_view_warehouse_location(table_bucket: &str, warehouse_location: &str) -> TableCatalogStoreResult<()> {
    view_warehouse_object_prefix_from_location(table_bucket, warehouse_location).map(|_| ())
}

pub fn table_warehouse_object_prefix(entry: &TableEntry) -> TableCatalogStoreResult<String> {
    table_warehouse_object_prefix_from_location(&entry.table_bucket, &entry.warehouse_location)
}

impl TableEntry {
    /// A purge hides the table immediately, but keeps the warehouse reserved
    /// for authorization and retries until the final catalog deletion.
    pub(crate) fn reserves_warehouse(&self) -> bool {
        self.state == TableCatalogEntryState::Active || (self.state == TableCatalogEntryState::Deleting && self.purge.is_some())
    }
}

pub fn table_warehouse_index_entry(entry: &TableEntry) -> TableCatalogStoreResult<TableWarehouseIndexEntry> {
    Ok(TableWarehouseIndexEntry {
        version: TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: entry.table_bucket.clone(),
        namespace: entry.namespace.clone(),
        table: entry.table.clone(),
        table_id: entry.table_id.clone(),
        warehouse_object_prefix: table_warehouse_object_prefix(entry)?,
        state: if entry.reserves_warehouse() {
            TableCatalogEntryState::Active
        } else {
            entry.state.clone()
        },
    })
}

pub fn table_object_s3_location(table_bucket: &str, object_key: &str) -> String {
    format!("s3://{table_bucket}/{object_key}")
}

pub fn warehouse_index_candidate_prefixes(object: &str) -> Vec<&str> {
    let mut prefixes = Vec::new();
    for (index, byte) in object.as_bytes().iter().enumerate() {
        if *byte == b'/' {
            prefixes.push(&object[..=index]);
            if prefixes.len() >= WAREHOUSE_INDEX_MAX_PREFIX_DEPTH {
                break;
            }
        }
    }
    prefixes.reverse();
    prefixes
}

pub fn warehouse_object_prefixes_overlap(left: &str, right: &str) -> bool {
    left.starts_with(right) || right.starts_with(left)
}

pub fn table_data_plane_resource_from_entry(table: TableEntry, warehouse_object_prefix: String) -> TableDataPlaneResource {
    TableDataPlaneResource {
        table_bucket: table.table_bucket,
        namespace: table.namespace,
        table: table.table,
        table_id: table.table_id,
        warehouse_object_prefix,
    }
}

pub fn table_data_plane_resource_from_warehouse_index(
    index: &TableWarehouseIndexEntry,
) -> TableCatalogStoreResult<TableDataPlaneResource> {
    if index.table_bucket.is_empty() || index.table_id.is_empty() {
        return Err(TableCatalogStoreError::Invalid(
            "warehouse index has an empty table bucket or table id".to_string(),
        ));
    }
    parse_namespace_for_store(&index.namespace)?;
    parse_table_for_store(&index.table)?;
    let normalized = normalize_warehouse_object_prefix(&index.warehouse_object_prefix, Some(WAREHOUSE_INDEX_MAX_PREFIX_DEPTH))?;
    if normalized != index.warehouse_object_prefix {
        return Err(TableCatalogStoreError::Invalid("warehouse index prefix is not canonical".to_string()));
    }
    Ok(TableDataPlaneResource {
        table_bucket: index.table_bucket.clone(),
        namespace: index.namespace.clone(),
        table: index.table.clone(),
        table_id: index.table_id.clone(),
        warehouse_object_prefix: index.warehouse_object_prefix.clone(),
    })
}

pub fn table_data_plane_resource_for_object<'a, S>(
    store: &'a S,
    bucket: &'a str,
    object: &'a str,
) -> BoxFuture<'a, TableCatalogStoreResult<Option<TableDataPlaneResource>>>
where
    S: TableCatalogStore + ?Sized,
{
    store.resolve_table_data_plane_resource(bucket, object)
}

fn table_entry_owns_current_metadata_object(entry: &TableEntry, object: &str) -> bool {
    entry.state == TableCatalogEntryState::Active
        && table_catalog_object_key_from_location(&entry.table_bucket, &entry.metadata_location).as_deref() == Some(object)
}

pub fn table_metadata_data_plane_resource_from_entries<'a>(
    entries: impl IntoIterator<Item = &'a TableEntry>,
    bucket: &str,
    object: &str,
) -> TableCatalogStoreResult<Option<TableDataPlaneResource>> {
    if bucket.is_empty() || table_identity_from_metadata_object_key(object).is_none() {
        return Ok(None);
    }

    let mut matched = None;
    for entry in entries {
        if entry.table_bucket != bucket {
            return Err(TableCatalogStoreError::Invalid(format!(
                "metadata ownership scan for {bucket} returned a table from {}",
                entry.table_bucket
            )));
        }
        if !table_entry_owns_current_metadata_object(entry, object) {
            continue;
        }
        let warehouse_object_prefix = table_warehouse_object_prefix(entry)?;
        let resource = table_data_plane_resource_from_entry(entry.clone(), warehouse_object_prefix);
        if matched.is_some() {
            return Err(TableCatalogStoreError::Invalid(format!(
                "reserved metadata object {object} is owned by multiple active tables"
            )));
        }
        matched = Some(resource);
    }
    Ok(matched)
}

pub fn table_metadata_data_plane_resource_for_object<'a, S>(
    store: &'a S,
    bucket: &'a str,
    object: &'a str,
) -> BoxFuture<'a, TableCatalogStoreResult<Option<TableDataPlaneResource>>>
where
    S: TableCatalogStore + ?Sized,
{
    store.resolve_table_metadata_data_plane_resource(bucket, object)
}

pub fn scan_table_data_plane_resource_for_object<'a, S>(
    store: &'a S,
    bucket: &'a str,
    object: &'a str,
) -> BoxFuture<'a, TableCatalogStoreResult<Option<TableDataPlaneResource>>>
where
    S: TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        if bucket.is_empty() || object.is_empty() {
            return Ok(None);
        }

        let Some(table_bucket) = store.get_table_bucket(bucket).await? else {
            return Ok(None);
        };
        if table_bucket.state != TableCatalogEntryState::Active {
            return Ok(None);
        }

        let mut matched: Option<TableDataPlaneResource> = None;
        for table in store.list_all_tables(bucket).await? {
            if table.state != TableCatalogEntryState::Active {
                continue;
            }
            let warehouse_object_prefix = table_warehouse_object_prefix(&table)?;
            if !object.starts_with(&warehouse_object_prefix) {
                continue;
            }
            if let Some(current) = matched.as_ref() {
                return Err(TableCatalogStoreError::Invalid(format!(
                    "object {object} matches overlapping active table warehouse prefixes {} and {warehouse_object_prefix}",
                    current.warehouse_object_prefix
                )));
            }
            matched = Some(table_data_plane_resource_from_entry(table, warehouse_object_prefix));
        }

        Ok(matched)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn view_warehouse_location_accepts_deep_prefixes_rejected_by_the_table_index() {
        let deep_prefix = (0..70).map(|index| format!("p{index}")).collect::<Vec<_>>().join("/");
        let location = format!("s3://warehouse/{deep_prefix}");
        assert!(
            table_warehouse_object_prefix_from_location("warehouse", &location).is_err(),
            "table warehouse index limits prefix depth"
        );
        assert_eq!(
            view_warehouse_object_prefix_from_location("warehouse", &location).expect("view location accepts deep prefix"),
            format!("{deep_prefix}/")
        );
    }
}
