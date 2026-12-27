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

use super::*;
use futures::future::BoxFuture;

/// Returns the maximum number of previous metadata versions to retain.
pub fn metadata_previous_versions_max(metadata: &serde_json::Value) -> usize {
    let value = &metadata["properties"][ICEBERG_METADATA_PREVIOUS_VERSIONS_MAX_PROPERTY];
    value
        .as_i64()
        .or_else(|| value.as_str()?.trim().parse().ok())
        .map_or(ICEBERG_METADATA_PREVIOUS_VERSIONS_MAX_DEFAULT, |limit| {
            usize::try_from(limit.max(1)).unwrap_or(usize::MAX)
        })
}

/// Returns whether a commit should attempt to delete dropped metadata files.
pub fn metadata_delete_after_commit_enabled(metadata: &serde_json::Value) -> bool {
    let value = &metadata["properties"][ICEBERG_METADATA_DELETE_AFTER_COMMIT_ENABLED_PROPERTY];
    value
        .as_bool()
        .or_else(|| value.as_str().map(|value| value.trim().eq_ignore_ascii_case("true")))
        .unwrap_or(ICEBERG_METADATA_DELETE_AFTER_COMMIT_ENABLED_DEFAULT)
}

/// Ensures the metadata log exists and retains only its newest configured entries.
///
/// # Errors
/// Returns [`TableCatalogStoreError::Invalid`] if the metadata is not an object or its log is not an array.
pub fn trim_metadata_log(metadata: &mut serde_json::Value) -> TableCatalogStoreResult<()> {
    let max = metadata_previous_versions_max(metadata);
    let metadata = metadata
        .as_object_mut()
        .ok_or_else(|| TableCatalogStoreError::Invalid("table metadata must be a JSON object".to_string()))?;
    let log = metadata
        .entry("metadata-log")
        .or_insert_with(|| serde_json::Value::Array(Vec::new()))
        .as_array_mut()
        .ok_or_else(|| TableCatalogStoreError::Invalid("metadata log must be an array".to_string()))?;
    log.drain(..log.len().saturating_sub(max));
    Ok(())
}

/// Returns sorted, deduplicated keys eligible for cleanup after publishing the new metadata.
/// Only valid keys within the table's metadata directory are eligible for deletion.
pub fn metadata_files_dropped_after_commit(
    entry: &TableEntry,
    previous_metadata: &serde_json::Value,
    previous_metadata_location: &str,
    committed_metadata: &serde_json::Value,
    committed_metadata_location: &str,
) -> Vec<String> {
    if !metadata_delete_after_commit_enabled(committed_metadata) {
        return Vec::new();
    }

    let bucket = &entry.table_bucket;
    let is_valid = |location: &str| is_valid_table_metadata_location_for_entry(entry, location);
    let mut retained = metadata_log_locations_matching(committed_metadata, bucket, is_valid);
    retained.extend(table_catalog_object_key_from_location(bucket, committed_metadata_location));

    let mut candidates = metadata_log_locations_matching(previous_metadata, bucket, is_valid);
    candidates.extend(table_catalog_object_key_from_location(bucket, previous_metadata_location).filter(|key| is_valid(key)));
    candidates.difference(&retained).cloned().collect()
}

/// Returns the current metadata object and valid objects in its direct history.
pub fn table_metadata_direct_retained_locations(entry: &TableEntry, current_metadata: &serde_json::Value) -> BTreeSet<String> {
    let mut retained = metadata_log_locations_matching(current_metadata, &entry.table_bucket, |location| {
        is_valid_table_metadata_location_for_entry(entry, location)
    });
    retained.extend(
        table_catalog_object_key_from_location(&entry.table_bucket, &entry.metadata_location)
            .filter(|key| is_valid_table_metadata_location_for_entry(entry, key)),
    );
    retained
}

/// Checks scope, ownership, and the direct and snapshot-ref retention policies.
pub fn metadata_candidate_is_eligible_for_delete(
    entry: &TableEntry,
    candidate_location: &str,
    candidate_metadata: &serde_json::Value,
    direct_retained: &BTreeSet<String>,
    protected_snapshot_ids: &BTreeSet<i64>,
) -> bool {
    is_valid_table_metadata_location_for_entry(entry, candidate_location)
        && table_catalog_object_key_from_location(&entry.table_bucket, candidate_location)
            .is_some_and(|key| !direct_retained.contains(&key))
        && table_metadata_uuid(candidate_metadata).ok() == Some(entry.table_uuid.as_str())
        && !metadata_contains_protected_snapshot_ref(candidate_metadata, protected_snapshot_ids)
}

pub fn read_table_metadata_value<'a, B>(
    backend: &'a B,
    table_bucket: &'a str,
    metadata_location: &'a str,
) -> BoxFuture<'a, TableCatalogStoreResult<Option<serde_json::Value>>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let Some(object) = backend
            .read_object_limited(table_bucket, metadata_location, TABLE_METADATA_JSON_MAX_SIZE)
            .await?
        else {
            return Ok(None);
        };
        let metadata_location = metadata_location.to_string();
        tokio::task::spawn_blocking(move || decode_table_metadata_json(&metadata_location, &object.data))
            .await
            .map_err(|err| TableCatalogStoreError::Internal(format!("table metadata parser task failed: {err}")))?
            .map(Some)
    })
}

/// Deletes a metadata object owned by the expected table, only when it has an ETag.
/// Returns `false` for missing objects, invalid metadata, or a different table UUID.
///
/// # Errors
/// Propagates read, parser task, and delete errors, including a failed ETag precondition.
#[cfg(test)]
pub(crate) fn delete_owned_table_metadata_object<'a, B>(
    backend: &'a B,
    table_bucket: &'a str,
    object: &'a str,
    expected_table_uuid: &'a str,
) -> BoxFuture<'a, TableCatalogStoreResult<bool>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let Some(TableCatalogObject { data, etag, .. }) = backend
            .read_object_limited(table_bucket, object, TABLE_METADATA_JSON_MAX_SIZE)
            .await?
        else {
            return Ok(false);
        };
        let Some(etag) = etag else {
            return Ok(false);
        };
        let location = object.to_string();
        let metadata = match tokio::task::spawn_blocking(move || decode_table_metadata_json(&location, &data))
            .await
            .map_err(|err| TableCatalogStoreError::Internal(format!("table metadata parser task failed: {err}")))?
        {
            Ok(metadata) => metadata,
            Err(TableCatalogStoreError::Invalid(_)) => return Ok(false),
            Err(err) => return Err(err),
        };
        if table_metadata_uuid(&metadata).ok() != Some(expected_table_uuid) {
            return Ok(false);
        }

        match backend.delete_object_if_match(table_bucket, object, &etag).await {
            Ok(()) => Ok(true),
            Err(TableCatalogStoreError::NotFound(_)) => Ok(false),
            Err(err) => Err(err),
        }
    })
}

pub fn metadata_log_locations_matching(
    current_metadata: &serde_json::Value,
    table_bucket: &str,
    is_valid_location: impl Fn(&str) -> bool,
) -> BTreeSet<String> {
    let mut locations = BTreeSet::new();
    let Some(metadata_log) = current_metadata.get("metadata-log").and_then(serde_json::Value::as_array) else {
        return locations;
    };

    for entry in metadata_log {
        let Some(metadata_location) = entry
            .get("metadata-file")
            .and_then(serde_json::Value::as_str)
            .and_then(|location| table_catalog_object_key_from_location(table_bucket, location))
        else {
            continue;
        };
        if is_valid_location(&metadata_location) {
            locations.insert(metadata_location);
        }
    }

    locations
}

pub fn metadata_locations_for_protected_snapshot_refs_matching<'a, B>(
    backend: &'a B,
    table_bucket: &'a str,
    current_metadata: &'a serde_json::Value,
    metadata_locations: &'a [String],
    is_valid_location: impl Fn(&str) -> bool + Send + 'a,
) -> BoxFuture<'a, TableCatalogStoreResult<BTreeSet<String>>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let protected_snapshot_ids = protected_ref_snapshot_ids(current_metadata);
        if protected_snapshot_ids.is_empty() {
            return Ok(BTreeSet::new());
        }

        let mut retained = BTreeSet::new();
        for metadata_location in metadata_locations {
            if !is_valid_location(metadata_location) {
                continue;
            }
            match read_table_metadata_value(backend, table_bucket, metadata_location).await {
                Ok(Some(metadata)) if metadata_contains_protected_snapshot_ref(&metadata, &protected_snapshot_ids) => {
                    retained.insert(metadata_location.clone());
                }
                Ok(Some(_)) | Ok(None) => {}
                Err(TableCatalogStoreError::Invalid(_)) => {
                    retained.insert(metadata_location.clone());
                }
                Err(err) => return Err(err),
            }
        }
        Ok(retained)
    })
}

pub fn protected_ref_snapshot_ids(current_metadata: &serde_json::Value) -> BTreeSet<i64> {
    let mut snapshot_ids = BTreeSet::new();
    let current_snapshot_id = current_metadata
        .get("current-snapshot-id")
        .and_then(serde_json::Value::as_i64);
    let Some(refs) = current_metadata.get("refs").and_then(serde_json::Value::as_object) else {
        return snapshot_ids;
    };

    for reference in refs.values() {
        if let Some(snapshot_id) = reference.get("snapshot-id").and_then(serde_json::Value::as_i64)
            && Some(snapshot_id) != current_snapshot_id
        {
            snapshot_ids.insert(snapshot_id);
        }
    }
    snapshot_ids
}

pub fn metadata_contains_protected_snapshot_ref(metadata: &serde_json::Value, protected_snapshot_ids: &BTreeSet<i64>) -> bool {
    let current_snapshot_matches = metadata
        .get("current-snapshot-id")
        .and_then(serde_json::Value::as_i64)
        .is_some_and(|snapshot_id| protected_snapshot_ids.contains(&snapshot_id));
    if current_snapshot_matches {
        return true;
    }

    let Some(refs) = metadata.get("refs").and_then(serde_json::Value::as_object) else {
        return false;
    };
    refs.values().any(|reference| {
        reference
            .get("snapshot-id")
            .and_then(serde_json::Value::as_i64)
            .is_some_and(|snapshot_id| protected_snapshot_ids.contains(&snapshot_id))
    })
}

pub fn metadata_candidate_is_past_safety_window(mod_time: Option<OffsetDateTime>, now: OffsetDateTime) -> bool {
    let Some(mod_time) = mod_time else {
        return false;
    };
    mod_time <= now - Duration::seconds(TABLE_METADATA_CLEANUP_SAFETY_WINDOW_SECONDS)
}
