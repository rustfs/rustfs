// Copyright 2026 RustFS Team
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

use super::backup_types::TableCatalogRestoreStatus;
use super::object::{
    ObjectTableCatalogStore, table_warehouse_index_state_ready, validate_external_catalog_bridge_entry_object,
    validate_namespace_entry_object, validate_table_bucket_entry_object, validate_table_entry_object,
    validate_table_rename_intent_object, validate_table_warehouse_index_entry_object, validate_view_entry_object,
};
use super::*;
use futures::future::BoxFuture;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

#[path = "object_backup_commit_recovery.rs"]
mod commit_recovery;
#[path = "object_backup_inventory.rs"]
mod inventory;
#[path = "object_backup_maintenance.rs"]
mod maintenance;
#[path = "object_backup_prepare.rs"]
mod prepare;

pub use inventory::validate_object_catalog_backup_reference_shape;
pub use inventory::{
    OBJECT_CATALOG_BACKUP_REFERENCE_HASH_MAX_SIZE, OBJECT_CATALOG_BACKUP_REFERENCE_MAX_OBJECTS, ObjectCatalogBackupReference,
    ObjectCatalogBackupReferenceKind,
};

const OBJECT_CATALOG_BACKUP_VERSION: u16 = 1;
pub const OBJECT_CATALOG_BACKUP_INVENTORY_VERSION: u16 = 2;
pub const OBJECT_CATALOG_BACKUP_MAX_SIZE: usize = 64 * 1024 * 1024;
const OBJECT_CATALOG_BACKUP_MAX_OBJECTS: usize = 1_000_000;
pub const OBJECT_CATALOG_BACKUP_OBJECT_MAX_SIZE: usize = 16 * 1024 * 1024;
pub const OBJECT_CATALOG_RESTORE_STATE_VERSION: u16 = 2;
const OBJECT_CATALOG_RESTORE_STATE_MAX_SIZE: usize = 16 * 1024;
const OBJECT_CATALOG_RESTORE_INTENT_MAX_SIZE: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectCatalogBackup {
    pub version: u16,
    pub backup_id: String,
    pub table_bucket: String,
    pub created_at: String,
    pub source_catalog_etag: String,
    pub objects: Vec<ObjectCatalogBackupObject>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_backup_references"
    )]
    pub references: Option<Vec<ObjectCatalogBackupReference>>,
}

fn deserialize_backup_references<'de, D>(deserializer: D) -> Result<Option<Vec<ObjectCatalogBackupReference>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    // Missing is the historical v1 shape; an explicitly null inventory is invalid.
    Vec::<ObjectCatalogBackupReference>::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectCatalogBackupObject {
    pub bucket: String,
    pub object: String,
    pub size_bytes: u64,
    pub etag: Option<String>,
    pub sha256: String,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ObjectCatalogRestoreStateKind {
    Prepared,
    Applying,
    CatalogApplied,
    Completed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectCatalogRestoreWrite {
    pub bucket: String,
    pub object: String,
    pub expected_etag: Option<String>,
    pub already_present: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectCatalogRestoreDelete {
    pub object: String,
    pub expected_etag: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectCatalogRestoreState {
    pub version: u16,
    pub table_bucket: String,
    pub restore_epoch: String,
    pub restore_id: String,
    pub backup_id: String,
    pub request_fingerprint: String,
    pub state: ObjectCatalogRestoreStateKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_intent_etag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backup_etag: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectCatalogRestoreIntent {
    pub version: u16,
    pub table_bucket: String,
    pub restore_epoch: String,
    pub restore_id: String,
    pub backup_id: String,
    pub request_fingerprint: String,
    pub expected_catalog_etag: Option<String>,
    pub allow_replace: bool,
    pub source_catalog_etag: String,
    pub state: ObjectCatalogRestoreStateKind,
    pub previous_snapshot_etag: Option<String>,
    pub restored_snapshot_etag: String,
    pub object_count: usize,
    pub maintenance_object_count: usize,
    pub writes: Vec<ObjectCatalogRestoreWrite>,
    pub deletes: Vec<ObjectCatalogRestoreDelete>,
    pub created_at: String,
    pub updated_at: String,
}

pub fn backup_sha256(data: &[u8]) -> String {
    hex_simd::encode_to_string(Sha256::digest(data), hex_simd::AsciiCase::Lower)
}

pub fn safe_object_key(object: &str) -> bool {
    !object.is_empty()
        && !object.starts_with('/')
        && !object.contains("..")
        && !object.contains('\\')
        && !object.bytes().any(|byte| byte.is_ascii_control())
}

pub fn catalog_backup_fingerprint(objects: &[ObjectCatalogBackupObject]) -> TableCatalogStoreResult<String> {
    let identity = serde_json::to_vec(
        &objects
            .iter()
            .map(|object| (&object.bucket, &object.object, &object.sha256))
            .collect::<Vec<_>>(),
    )
    .map_err(|error| TableCatalogStoreError::Internal(format!("failed to encode catalog backup identity: {error}")))?;
    Ok(backup_sha256(&identity))
}

fn catalog_backup_identity(
    table_bucket: &str,
    fingerprint: &str,
    objects: &[ObjectCatalogBackupObject],
) -> TableCatalogStoreResult<String> {
    let data = serde_json::to_vec(&(OBJECT_CATALOG_BACKUP_VERSION, table_bucket, fingerprint, objects))
        .map_err(|error| TableCatalogStoreError::Internal(format!("failed to encode catalog backup: {error}")))?;
    Ok(backup_sha256(&data))
}

pub fn catalog_backup_inventory_identity(
    table_bucket: &str,
    fingerprint: &str,
    objects: &[ObjectCatalogBackupObject],
    references: &[ObjectCatalogBackupReference],
) -> TableCatalogStoreResult<String> {
    let data = serde_json::to_vec(&(OBJECT_CATALOG_BACKUP_INVENTORY_VERSION, table_bucket, fingerprint, objects, references))
        .map_err(|error| TableCatalogStoreError::Internal(format!("failed to encode catalog backup inventory: {error}")))?;
    Ok(backup_sha256(&data))
}

pub fn catalog_backup_verification_totals(backup: &ObjectCatalogBackup) -> TableCatalogStoreResult<(usize, u64)> {
    let add_size = |total: u64, size: u64| {
        total
            .checked_add(size)
            .ok_or_else(|| TableCatalogStoreError::Invalid("catalog backup byte total overflows u64".to_string()))
    };
    let (count, bytes) = if let Some(references) = &backup.references {
        (
            references.len(),
            references
                .iter()
                .map(|reference| reference.size_bytes)
                .try_fold(0u64, add_size),
        )
    } else {
        (
            backup.objects.len(),
            backup.objects.iter().map(|object| object.size_bytes).try_fold(0u64, add_size),
        )
    };
    Ok((count, bytes?))
}

pub fn append_backup_object(
    objects: &mut Vec<ObjectCatalogBackupObject>,
    encoded_bytes: &mut usize,
    object: ObjectCatalogBackupObject,
) -> TableCatalogStoreResult<()> {
    if objects.len() == OBJECT_CATALOG_BACKUP_MAX_OBJECTS {
        return Err(TableCatalogStoreError::Invalid(
            "catalog backup object count exceeds its limit".to_string(),
        ));
    }
    let size = serde_json::to_vec(&object)
        .map_err(|error| TableCatalogStoreError::Internal(format!("failed to measure catalog backup payload: {error}")))?
        .len();
    let total = encoded_bytes
        .checked_add(size)
        .and_then(|total| total.checked_add(1))
        .filter(|total| *total <= OBJECT_CATALOG_BACKUP_MAX_SIZE)
        .ok_or_else(|| TableCatalogStoreError::Invalid("catalog backup payload exceeds its encoded byte budget".to_string()))?;
    *encoded_bytes = total;
    objects.push(object);
    Ok(())
}

pub fn restore_request_fingerprint(
    table_bucket: &str,
    restore_id: &str,
    backup_id: &str,
    expected_catalog_etag: Option<&str>,
    allow_replace: bool,
) -> TableCatalogStoreResult<String> {
    let encoded = serde_json::to_vec(&(table_bucket, restore_id, backup_id, expected_catalog_etag, allow_replace))
        .map_err(|error| TableCatalogStoreError::Internal(format!("failed to encode catalog restore request: {error}")))?;
    Ok(backup_sha256(&encoded))
}

impl<B> ObjectTableCatalogStore<B>
where
    B: TableCatalogObjectBackend,
{
    pub fn decode_object_catalog_backup(&self, table_bucket: &str, data: &[u8]) -> TableCatalogStoreResult<ObjectCatalogBackup> {
        if data.len() > OBJECT_CATALOG_BACKUP_MAX_SIZE {
            return Err(TableCatalogStoreError::Invalid(
                "catalog backup exceeds the encoded size limit".to_string(),
            ));
        }
        let backup: ObjectCatalogBackup = serde_json::from_slice(data).map_err(|error| {
            TableCatalogStoreError::Invalid(format!("invalid catalog backup at line {} column {}", error.line(), error.column()))
        })?;
        if !matches!(backup.version, OBJECT_CATALOG_BACKUP_VERSION | OBJECT_CATALOG_BACKUP_INVENTORY_VERSION)
            || backup.table_bucket != table_bucket
            || (backup.version == OBJECT_CATALOG_BACKUP_VERSION) != backup.references.is_none()
        {
            return Err(TableCatalogStoreError::Invalid(
                "catalog backup identity or version does not match its request".to_string(),
            ));
        }
        self.validate_object_catalog_backup_objects(table_bucket, &backup.objects)?;
        let expected_identity = if let Some(references) = &backup.references {
            validate_object_catalog_backup_reference_shape(table_bucket, references)?;
            for object in backup.objects.iter().filter(|object| object.bucket == table_bucket) {
                let reference = references
                    .binary_search_by(|reference| reference.object.cmp(&object.object))
                    .ok()
                    .map(|index| &references[index])
                    .ok_or_else(|| {
                        TableCatalogStoreError::Invalid(
                            "catalog backup current metadata is missing from its inventory".to_string(),
                        )
                    })?;
                if reference.kind != ObjectCatalogBackupReferenceKind::TableMetadata
                    || reference.size_bytes != object.size_bytes
                    || reference.sha256.as_deref() != Some(object.sha256.as_str())
                {
                    return Err(TableCatalogStoreError::Invalid(
                        "catalog backup embedded metadata does not match its inventory".to_string(),
                    ));
                }
            }
            catalog_backup_inventory_identity(table_bucket, &backup.source_catalog_etag, &backup.objects, references)?
        } else {
            catalog_backup_identity(table_bucket, &backup.source_catalog_etag, &backup.objects)?
        };
        // Reject malformed declared sizes before raw import can persist a candidate.
        catalog_backup_verification_totals(&backup)?;
        if catalog_backup_fingerprint(&backup.objects)? != backup.source_catalog_etag || expected_identity != backup.backup_id {
            return Err(TableCatalogStoreError::Invalid(
                "catalog backup content does not match its identity".to_string(),
            ));
        }
        Ok(backup)
    }

    pub fn is_catalog_directory_sidecar(&self, table_bucket: &str, object: &str) -> bool {
        object == self.paths.backing_migration_fence_path(table_bucket)
            || object.starts_with(&self.paths.table_directory_prefix(table_bucket))
    }

    pub fn validate_object_catalog_backup_objects(
        &self,
        table_bucket: &str,
        objects: &[ObjectCatalogBackupObject],
    ) -> TableCatalogStoreResult<()> {
        if objects.is_empty()
            || objects
                .windows(2)
                .any(|pair| (&pair[0].bucket, &pair[0].object) >= (&pair[1].bucket, &pair[1].object))
        {
            return Err(TableCatalogStoreError::Invalid(
                "catalog backup objects must be sorted, unique, and nonempty".to_string(),
            ));
        }
        let prefix = self.paths.table_bucket_root_prefix(table_bucket);
        let bucket_path = self.paths.table_bucket_entry_path(table_bucket);
        let mut has_bucket = false;
        let mut metadata_paths = BTreeSet::new();
        // Validate every byte and destination before any restore mutation. A late
        // corrupt object must not leave earlier catalog objects installed.
        for object in objects {
            if !safe_object_key(&object.object)
                || object.data.len() > OBJECT_CATALOG_BACKUP_OBJECT_MAX_SIZE
                || u64::try_from(object.data.len()).ok() != Some(object.size_bytes)
                || backup_sha256(&object.data) != object.sha256
            {
                return Err(TableCatalogStoreError::Invalid("catalog backup object verification failed".to_string()));
            }
            if object.bucket != self.catalog_bucket() {
                if object.bucket != table_bucket {
                    return Err(TableCatalogStoreError::Invalid(
                        "catalog backup object belongs to another bucket".to_string(),
                    ));
                }
                continue;
            }
            let Some(relative) = object
                .object
                .strip_prefix(&prefix)
                .filter(|_| !self.is_catalog_directory_sidecar(table_bucket, &object.object))
            else {
                return Err(TableCatalogStoreError::Invalid(
                    "catalog backup object is outside its catalog prefix".to_string(),
                ));
            };
            if object.object == bucket_path {
                let entry: TableBucketEntry = serde_json::from_slice(&object.data)
                    .map_err(|_| TableCatalogStoreError::Invalid("invalid table bucket in catalog backup".to_string()))?;
                validate_table_bucket_entry_object(&self.paths, &object.object, &entry)?;
                if entry.state != TableCatalogEntryState::Active || entry.active_rename_id.is_some() {
                    return Err(TableCatalogStoreError::Conflict(
                        "catalog backup requires a stable active table bucket".to_string(),
                    ));
                }
                has_bucket = true;
            } else if object.object.ends_with(NAMESPACE_ENTRY_FILE) {
                let entry: NamespaceEntry = serde_json::from_slice(&object.data)
                    .map_err(|_| TableCatalogStoreError::Invalid("invalid namespace in catalog backup".to_string()))?;
                validate_namespace_entry_object(&self.paths, &object.object, &entry)?;
            } else if object.object.ends_with(TABLE_ENTRY_FILE) {
                let entry: TableEntry = serde_json::from_slice(&object.data)
                    .map_err(|_| TableCatalogStoreError::Invalid("invalid table in catalog backup".to_string()))?;
                validate_table_entry_object(&self.paths, &object.object, &entry)?;
                if matches!(entry.state, TableCatalogEntryState::Renaming | TableCatalogEntryState::Deleting) {
                    return Err(TableCatalogStoreError::Conflict(
                        "catalog backup contains a pending table operation".to_string(),
                    ));
                }
                if entry.state == TableCatalogEntryState::Active {
                    let path =
                        table_catalog_object_key_from_location(table_bucket, &entry.metadata_location).ok_or_else(|| {
                            TableCatalogStoreError::Invalid("invalid table metadata location in catalog backup".to_string())
                        })?;
                    metadata_paths.insert(path);
                }
            } else if object.object.ends_with(VIEW_ENTRY_FILE) {
                let entry: ViewEntry = serde_json::from_slice(&object.data)
                    .map_err(|_| TableCatalogStoreError::Invalid("invalid view in catalog backup".to_string()))?;
                validate_view_entry_object(&self.paths, &object.object, &entry)?;
                if matches!(entry.state, TableCatalogEntryState::Renaming | TableCatalogEntryState::Deleting) {
                    return Err(TableCatalogStoreError::Conflict(
                        "catalog backup contains a pending view operation".to_string(),
                    ));
                }
            } else {
                self.validate_backup_sidecar(table_bucket, relative, object)?;
            }
        }
        if !has_bucket {
            return Err(TableCatalogStoreError::Invalid(
                "catalog backup is missing its table bucket entry".to_string(),
            ));
        }
        for object in objects.iter().filter(|object| object.bucket != self.catalog_bucket()) {
            if !metadata_paths.contains(&object.object) {
                return Err(TableCatalogStoreError::Invalid(
                    "catalog backup payload is not current table metadata".to_string(),
                ));
            }
        }
        Ok(())
    }

    fn validate_backup_sidecar(
        &self,
        table_bucket: &str,
        relative: &str,
        object: &ObjectCatalogBackupObject,
    ) -> TableCatalogStoreResult<()> {
        // Raw transfers may carry pending commit and maintenance records. Restore
        // validates their contents and recovery state before publishing any data.
        match relative.split_once('/') {
            Some((COMMIT_LOG_ROOT | COMMIT_IDEMPOTENCY_ROOT, path))
                if path.split_once('/').is_some_and(|(table, record)| {
                    is_sha256_lowercase_hex(table) && record.strip_suffix(".json").is_some_and(is_sha256_lowercase_hex)
                }) =>
            {
                Ok(())
            }
            Some((MAINTENANCE_ROOT, MAINTENANCE_CONFIG_FILE)) => Ok(()),
            Some((NAMESPACE_ROOT, _))
                if self
                    .paths
                    .historical_table_maintenance_path(table_bucket, &object.object)
                    .is_some() =>
            {
                Ok(())
            }
            Some((WAREHOUSE_INDEX_ROOT, WAREHOUSE_INDEX_STATE_FILE)) => {
                let state: TableWarehouseIndexStateEntry = serde_json::from_slice(&object.data).map_err(|_| {
                    TableCatalogStoreError::Invalid("invalid warehouse index state in catalog backup".to_string())
                })?;
                table_warehouse_index_state_ready(&state, table_bucket)?;
                Ok(())
            }
            Some((WAREHOUSE_INDEX_ROOT, _)) => {
                let index: TableWarehouseIndexEntry = serde_json::from_slice(&object.data)
                    .map_err(|_| TableCatalogStoreError::Invalid("invalid warehouse index in catalog backup".to_string()))?;
                validate_table_warehouse_index_entry_object(&self.paths, &object.object, &index)
            }
            Some((TABLE_RENAME_ROOT, _)) => {
                let intent: TableRenameIntent = serde_json::from_slice(&object.data)
                    .map_err(|_| TableCatalogStoreError::Invalid("invalid rename intent in catalog backup".to_string()))?;
                validate_table_rename_intent_object(&self.paths, &object.object, &intent)
            }
            Some((NAMESPACE_ROOT, path)) if path.ends_with(EXTERNAL_CATALOG_BRIDGE_FILE) => {
                let bridge: ExternalCatalogBridgeEntry = serde_json::from_slice(&object.data).map_err(|_| {
                    TableCatalogStoreError::Invalid("invalid external catalog bridge in catalog backup".to_string())
                })?;
                validate_external_catalog_bridge_entry_object(&self.paths, &object.object, &bridge)
            }
            _ => Err(TableCatalogStoreError::Invalid("unrecognized catalog backup object".to_string())),
        }
    }

    fn decode_object_catalog_restore_state(
        &self,
        table_bucket: &str,
        data: &[u8],
    ) -> TableCatalogStoreResult<ObjectCatalogRestoreState> {
        if data.len() > OBJECT_CATALOG_RESTORE_STATE_MAX_SIZE {
            return Err(TableCatalogStoreError::Invalid(
                "catalog restore state exceeds the encoded size limit".to_string(),
            ));
        }
        let state: ObjectCatalogRestoreState = serde_json::from_slice(data).map_err(|error| {
            TableCatalogStoreError::Invalid(format!(
                "invalid catalog restore state at line {} column {}",
                error.line(),
                error.column()
            ))
        })?;
        if !matches!(state.version, 1 | OBJECT_CATALOG_RESTORE_STATE_VERSION)
            || state.table_bucket != table_bucket
            || Uuid::parse_str(&state.restore_epoch).is_err()
            || state.restore_id.is_empty()
            || state.restore_id.len() > 256
            || state.backup_id.is_empty()
            || state.request_fingerprint.len() != 64
            || state.completed_intent_etag.as_deref().is_some_and(str::is_empty)
            || state.backup_etag.as_deref().is_some_and(str::is_empty)
            || state.completed_intent_etag.is_some() != state.backup_etag.is_some()
        {
            return Err(TableCatalogStoreError::Invalid(
                "catalog restore state identity or version is invalid".to_string(),
            ));
        }
        Ok(state)
    }

    pub fn read_object_catalog_restore_intent<'a>(
        &'a self,
        table_bucket: &'a str,
        restore_id: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<Option<(ObjectCatalogRestoreIntent, String)>>> {
        Box::pin(async move {
            let path = self.paths.catalog_restore_intent_path(table_bucket, restore_id);
            let Some(stored) = self
                .backend
                .read_object_limited(self.catalog_bucket(), &path, OBJECT_CATALOG_RESTORE_INTENT_MAX_SIZE)
                .await?
            else {
                return Ok(None);
            };
            let intent: ObjectCatalogRestoreIntent = serde_json::from_slice(&stored.data)
                .map_err(|_| TableCatalogStoreError::Invalid("invalid catalog restore intent".to_string()))?;
            if !matches!(intent.version, 1 | OBJECT_CATALOG_RESTORE_STATE_VERSION)
                || intent.table_bucket != table_bucket
                || intent.restore_id != restore_id
                || Uuid::parse_str(&intent.restore_epoch).is_err()
                || intent.backup_id.is_empty()
                || intent.source_catalog_etag.is_empty()
                || intent.restored_snapshot_etag != intent.source_catalog_etag
                || intent.request_fingerprint
                    != restore_request_fingerprint(
                        table_bucket,
                        restore_id,
                        &intent.backup_id,
                        intent.expected_catalog_etag.as_deref(),
                        intent.allow_replace,
                    )?
            {
                return Err(TableCatalogStoreError::Invalid("catalog restore intent identity is invalid".to_string()));
            }
            let etag = stored
                .etag
                .filter(|value| !value.is_empty())
                .ok_or_else(|| TableCatalogStoreError::Unavailable("catalog restore intent has no usable ETag".to_string()))?;
            Ok(Some((intent, etag)))
        })
    }

    pub(super) fn reject_legacy_catalog_global_state(&self) -> BoxFuture<'_, TableCatalogStoreResult<()>> {
        Box::pin(async move {
            let paths = &self.paths;
            for (label, object) in [
                ("legacy global catalog fence", paths.legacy_backing_migration_global_fence_path()),
                ("legacy catalog snapshot", paths.legacy_catalog_snapshot_path()),
            ] {
                if self.backend.object_exists(self.catalog_bucket(), &object).await? {
                    return Err(TableCatalogStoreError::Unavailable(format!(
                        "{label} is present; explicit catalog recovery is required"
                    )));
                }
            }
            Ok(())
        })
    }

    pub fn reject_legacy_catalog_control_state<'a>(
        &'a self,
        table_bucket: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<()>> {
        Box::pin(async move {
            self.reject_legacy_catalog_global_state().await?;
            let path = self.paths.legacy_backing_migration_fence_path(table_bucket);
            if self.backend.object_exists(self.catalog_bucket(), &path).await?
                && let Some(object) = self
                    .backend
                    .read_object_limited(self.catalog_bucket(), &path, super::directory_index::DIRECTORY_STATE_MAX_SIZE)
                    .await?
                && !matches!(self.table_directory_state_from_object(table_bucket, &object), Ok(Some(_)))
            {
                return Err(TableCatalogStoreError::Unavailable(format!(
                    "legacy per-bucket catalog fence is present for table bucket {table_bucket}; explicit catalog recovery is required"
                )));
            }
            let path = self.paths.legacy_catalog_restore_intent_path(table_bucket);
            if self.backend.object_exists(self.catalog_bucket(), &path).await? {
                return Err(TableCatalogStoreError::Unavailable(format!(
                    "legacy catalog restore intent is present for table bucket {table_bucket}; explicit catalog recovery is required"
                )));
            }
            Ok(())
        })
    }

    pub fn read_object_catalog_restore_state<'a>(
        &'a self,
        table_bucket: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<Option<(ObjectCatalogRestoreState, String)>>> {
        Box::pin(async move {
            let path = self.paths.catalog_restore_state_path(table_bucket);
            if !self.backend.object_exists(self.catalog_bucket(), &path).await? {
                return Ok(None);
            }
            let Some(stored) = self
                .backend
                .read_object_limited(self.catalog_bucket(), &path, OBJECT_CATALOG_RESTORE_STATE_MAX_SIZE)
                .await?
            else {
                return Err(TableCatalogStoreError::Unavailable(
                    "catalog restore state disappeared during observation".to_string(),
                ));
            };
            let etag = stored
                .etag
                .filter(|value| !value.is_empty())
                .ok_or_else(|| TableCatalogStoreError::Unavailable("catalog restore state has no usable ETag".to_string()))?;
            Ok(Some((self.decode_object_catalog_restore_state(table_bucket, &stored.data)?, etag)))
        })
    }

    pub fn write_object_catalog_restore_state<'a>(
        &'a self,
        table_bucket: &'a str,
        state: &'a ObjectCatalogRestoreState,
        precondition: TableCatalogPutPrecondition,
        fence: &'a TableCatalogObjectMutationFence,
    ) -> BoxFuture<'a, TableCatalogStoreResult<String>> {
        Box::pin(async move {
            let path = self.paths.catalog_restore_state_path(table_bucket);
            let encoded = serde_json::to_vec(state)
                .map_err(|error| TableCatalogStoreError::Internal(format!("failed to encode catalog restore state: {error}")))?;
            if encoded.len() > OBJECT_CATALOG_RESTORE_STATE_MAX_SIZE {
                return Err(TableCatalogStoreError::Invalid(
                    "catalog restore state exceeds the encoded size limit".to_string(),
                ));
            }
            self.write_restore_record(&path, encoded, precondition, fence).await
        })
    }

    pub fn write_object_catalog_restore_intent<'a>(
        &'a self,
        intent: &'a ObjectCatalogRestoreIntent,
        precondition: TableCatalogPutPrecondition,
        fence: &'a TableCatalogObjectMutationFence,
    ) -> BoxFuture<'a, TableCatalogStoreResult<String>> {
        Box::pin(async move {
            let path = self
                .paths
                .catalog_restore_intent_path(&intent.table_bucket, &intent.restore_id);
            let encoded = serde_json::to_vec(intent)
                .map_err(|error| TableCatalogStoreError::Internal(format!("failed to encode catalog restore intent: {error}")))?;
            if encoded.len() > OBJECT_CATALOG_RESTORE_INTENT_MAX_SIZE {
                return Err(TableCatalogStoreError::Invalid(
                    "catalog restore intent exceeds the encoded size limit".to_string(),
                ));
            }
            self.write_restore_record(&path, encoded, precondition, fence).await
        })
    }

    fn write_restore_record<'a>(
        &'a self,
        path: &'a str,
        encoded: Vec<u8>,
        precondition: TableCatalogPutPrecondition,
        fence: &'a TableCatalogObjectMutationFence,
    ) -> BoxFuture<'a, TableCatalogStoreResult<String>> {
        Box::pin(async move {
            self.backend
                .put_object_fenced(self.catalog_bucket(), path, encoded.clone(), precondition, fence)
                .await?;
            let stored = self
                .backend
                .read_object_limited(self.catalog_bucket(), path, OBJECT_CATALOG_RESTORE_INTENT_MAX_SIZE)
                .await?
                .ok_or_else(|| {
                    TableCatalogStoreError::Unavailable("catalog restore record disappeared after write".to_string())
                })?;
            if stored.data != encoded {
                return Err(TableCatalogStoreError::Conflict("catalog restore record changed after write".to_string()));
            }
            stored
                .etag
                .filter(|value| !value.is_empty())
                .ok_or_else(|| TableCatalogStoreError::Unavailable("catalog restore record has no usable ETag".to_string()))
        })
    }

    pub fn ensure_no_active_restore<'a>(&'a self, table_bucket: &'a str) -> BoxFuture<'a, TableCatalogStoreResult<()>> {
        Box::pin(async move { self.catalog_restore_read_version(table_bucket).await.map(|_| ()) })
    }

    pub(super) fn catalog_restore_read_version<'a>(
        &'a self,
        table_bucket: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<Option<String>>> {
        Box::pin(async move {
            // Keep the restore epoch as a separate, ordered observation on each
            // side of the read. A directory marker needs the original body checks.
            let controls = [
                self.paths.legacy_backing_migration_global_fence_path(),
                self.paths.legacy_catalog_snapshot_path(),
                self.paths.legacy_backing_migration_fence_path(table_bucket),
                self.paths.legacy_catalog_restore_intent_path(table_bucket),
            ];
            if !self
                .backend
                .try_confirm_objects_absent(self.catalog_bucket(), &controls.each_ref().map(String::as_str))
                .await
            {
                self.reject_legacy_catalog_control_state(table_bucket).await?;
            }
            match self.read_object_catalog_restore_state(table_bucket).await? {
                None => Ok(None),
                Some((state, etag)) if state.state == ObjectCatalogRestoreStateKind::Completed => {
                    // These immutable object versions were fully validated before
                    // publication. Avoid decoding a large backup on every table read.
                    if let (Some(intent_etag), Some(backup_etag)) =
                        (state.completed_intent_etag.as_deref(), state.backup_etag.as_deref())
                    {
                        for (path, expected) in [
                            (self.paths.catalog_restore_intent_path(table_bucket, &state.restore_id), intent_etag),
                            (self.paths.catalog_backup_path(table_bucket, &state.backup_id), backup_etag),
                        ] {
                            let metadata = self.backend.object_metadata(self.catalog_bucket(), &path).await?;
                            if metadata.as_ref().and_then(|metadata| metadata.etag.as_deref()) != Some(expected) {
                                return Err(TableCatalogStoreError::Unavailable(
                                    "completed catalog restore control object changed or disappeared".to_string(),
                                ));
                            }
                        }
                        return Ok(Some(etag));
                    }
                    // Earlier restore barriers have no sealed object versions; keep
                    // their full validation path so no state migration is required.
                    let Some((intent, _)) = self
                        .read_object_catalog_restore_intent(table_bucket, &state.restore_id)
                        .await?
                    else {
                        return Err(TableCatalogStoreError::Unavailable(
                            "completed catalog restore barrier is missing its durable intent".to_string(),
                        ));
                    };
                    if intent.state != ObjectCatalogRestoreStateKind::Completed
                        || intent.restore_epoch != state.restore_epoch
                        || intent.restore_id != state.restore_id
                        || intent.backup_id != state.backup_id
                        || intent.request_fingerprint != state.request_fingerprint
                    {
                        return Err(TableCatalogStoreError::Unavailable(
                            "completed catalog restore barrier does not match its durable intent".to_string(),
                        ));
                    }
                    let backup_path = self.paths.catalog_backup_path(table_bucket, &state.backup_id);
                    let backup = self
                        .backend
                        .read_object_limited(self.catalog_bucket(), &backup_path, OBJECT_CATALOG_BACKUP_MAX_SIZE)
                        .await?
                        .ok_or_else(|| {
                            TableCatalogStoreError::Unavailable("completed catalog restore backup is missing".to_string())
                        })?;
                    let backup = self.decode_object_catalog_backup(table_bucket, &backup.data)?;
                    self.validate_restore_plan(&backup, &intent)?;
                    Ok(Some(etag))
                }
                Some((state, _)) => Err(TableCatalogStoreError::Unavailable(format!(
                    "table bucket {table_bucket} has an interrupted catalog restore epoch {}; retry restore-id {} with backup-id {}",
                    state.restore_epoch, state.restore_id, state.backup_id
                ))),
            }
        })
    }

    pub(super) fn finish_catalog_restore_read<'a>(
        &'a self,
        table_bucket: &'a str,
        expected_version: Option<&'a str>,
    ) -> BoxFuture<'a, TableCatalogStoreResult<()>> {
        Box::pin(async move {
            if self.catalog_restore_read_version(table_bucket).await?.as_deref() != expected_version {
                return Err(TableCatalogStoreError::Unavailable(format!(
                    "table bucket {table_bucket} completed a catalog restore while reading"
                )));
            }
            Ok(())
        })
    }

    pub fn restore_report_from_state(
        &self,
        state: &ObjectCatalogRestoreIntent,
        status: TableCatalogRestoreStatus,
    ) -> TableCatalogRestoreReport {
        TableCatalogRestoreReport {
            table_bucket: state.table_bucket.clone(),
            backup_id: state.backup_id.clone(),
            status,
            previous_snapshot_etag: state.previous_snapshot_etag.clone(),
            restored_snapshot_etag: state.restored_snapshot_etag.clone(),
            object_count: state.object_count,
            maintenance_object_count: state.maintenance_object_count,
        }
    }

    /// Reject a backup transfer into a catalog in transition. A new target may
    /// stage artifacts before it has a catalog. Read only the bucket entry so
    /// the owner of an interrupted restore can still resume its own epoch.
    /// Callers must repeat this check under the backup fence before mutation.
    /// Only restore may repair opaque target bytes, subject to its existing
    /// allow-replace policy and conditional writes.
    pub async fn ensure_backup_target_ready(&self, table_bucket: &str, restoring: bool) -> TableCatalogStoreResult<()> {
        self.require_table_scope()?;
        let object = self.paths.table_bucket_entry_path(table_bucket);
        let Some(target) = self
            .backend
            .read_object_limited(self.catalog_bucket(), &object, OBJECT_CATALOG_BACKUP_OBJECT_MAX_SIZE)
            .await?
        else {
            return Ok(());
        };
        let entry = match serde_json::from_slice::<TableBucketEntry>(&target.data) {
            Ok(entry) => entry,
            Err(_) if restoring => return Ok(()),
            Err(_) => return Err(TableCatalogStoreError::Invalid("invalid backup target bucket entry".to_string())),
        };
        validate_table_bucket_entry_object(&self.paths, &object, &entry)?;
        if entry.state != TableCatalogEntryState::Active {
            return Err(TableCatalogStoreError::Conflict(format!("table bucket {table_bucket} is not active")));
        }
        Ok(())
    }

    pub fn acquire_object_backup_fence<'a>(
        &'a self,
        table_bucket: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<Vec<TableCatalogLockGuard>>> {
        Box::pin(async move {
            let paths = TableCatalogObjectPaths::default();
            let global = self
                .backend
                .acquire_write_lock(RUSTFS_META_BUCKET, &paths.catalog_backup_global_fence_lock_path())
                .await?;
            let bucket = self
                .backend
                .acquire_write_lock(RUSTFS_META_BUCKET, &paths.catalog_backup_fence_lock_path(table_bucket))
                .await?;
            let publication = self
                .backend
                .acquire_write_lock(table_bucket, &default_table_bucket_publication_lock_path())
                .await?;
            Ok(vec![global, bucket, publication])
        })
    }

    pub fn object_backup_mutation_fence(guards: &[TableCatalogLockGuard]) -> TableCatalogObjectMutationFence {
        TableCatalogObjectMutationFence::from_signals(guards.iter().map(TableCatalogLockGuard::lock_lost_signal))
    }

    pub fn capture_backup_object<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<ObjectCatalogBackupObject>> {
        Box::pin(async move {
            if !safe_object_key(object) {
                return Err(TableCatalogStoreError::Invalid(format!(
                    "catalog backup object key is invalid: {bucket}/{object}"
                )));
            }
            let value = self
                .backend
                .read_object_limited(bucket, object, OBJECT_CATALOG_BACKUP_OBJECT_MAX_SIZE)
                .await?
                .ok_or_else(|| {
                    TableCatalogStoreError::NotFound(format!("catalog backup object disappeared: {bucket}/{object}"))
                })?;
            Ok(ObjectCatalogBackupObject {
                bucket: bucket.to_string(),
                object: object.to_string(),
                size_bytes: value
                    .data
                    .len()
                    .try_into()
                    .map_err(|_| TableCatalogStoreError::Invalid("catalog backup object size exceeds u64".to_string()))?,
                etag: value.etag,
                sha256: backup_sha256(&value.data),
                data: value.data,
            })
        })
    }

    pub fn validate_restore_plan(
        &self,
        backup: &ObjectCatalogBackup,
        intent: &ObjectCatalogRestoreIntent,
    ) -> TableCatalogStoreResult<()> {
        let prefix = self.paths.table_bucket_root_prefix(&intent.table_bucket);
        // Version 1 receipts predate maintenance counting. Preserve their
        // recorded result; version 2 binds the actual sidecars in the plan.
        let maintenance_object_count = if intent.version == 1 {
            0
        } else {
            self.backup_maintenance_object_count(&intent.table_bucket, &backup.objects)
        };
        if intent.object_count != backup.objects.len()
            || intent.maintenance_object_count != maintenance_object_count
            || intent.source_catalog_etag != backup.source_catalog_etag
            || intent.backup_id != backup.backup_id
            || intent.writes.len() != backup.objects.len()
            || intent.writes.iter().zip(&backup.objects).any(|(write, object)| {
                write.bucket != object.bucket
                    || write.object != object.object
                    || write.expected_etag.as_deref().is_some_and(str::is_empty)
                    || (!write.already_present
                        && write.expected_etag.is_some()
                        && (!intent.allow_replace || write.bucket != self.catalog_bucket()))
            })
            || intent.deletes.windows(2).any(|pair| pair[0].object >= pair[1].object)
            || intent.deletes.iter().any(|delete| {
                !intent.allow_replace
                    || !delete.object.starts_with(&prefix)
                    || !safe_object_key(&delete.object)
                    || self.is_catalog_directory_sidecar(&intent.table_bucket, &delete.object)
                    || delete.expected_etag.is_empty()
                    || backup
                        .objects
                        .iter()
                        .any(|object| object.bucket == self.catalog_bucket() && object.object == delete.object)
            })
        {
            return Err(TableCatalogStoreError::Invalid("catalog restore intent plan is invalid".to_string()));
        }
        Ok(())
    }

    pub fn apply_object_catalog_restore_plan<'a>(
        &'a self,
        backup: &'a ObjectCatalogBackup,
        state: &'a ObjectCatalogRestoreIntent,
        fence: &'a TableCatalogObjectMutationFence,
    ) -> BoxFuture<'a, TableCatalogStoreResult<()>> {
        Box::pin(async move {
            let backup_objects = backup
                .objects
                .iter()
                .map(|object| ((object.bucket.clone(), object.object.clone()), object))
                .collect::<BTreeMap<_, _>>();
            for write in &state.writes {
                let object = backup_objects
                    .get(&(write.bucket.clone(), write.object.clone()))
                    .ok_or_else(|| {
                        TableCatalogStoreError::Invalid("catalog restore state references an unknown object".to_string())
                    })?;
                let precondition = match self
                    .backend
                    .read_object_limited(&write.bucket, &write.object, OBJECT_CATALOG_BACKUP_OBJECT_MAX_SIZE)
                    .await?
                {
                    None if write.expected_etag.is_none() && !write.already_present => TableCatalogPutPrecondition::IfAbsent,
                    None => {
                        return Err(TableCatalogStoreError::Conflict(format!(
                            "catalog restore target disappeared: {}/{}",
                            write.bucket, write.object
                        )));
                    }
                    Some(existing) if existing.data == object.data => continue,
                    Some(_) if write.already_present => {
                        return Err(TableCatalogStoreError::Conflict(format!(
                            "catalog restore previously identical target changed: {}/{}",
                            write.bucket, write.object
                        )));
                    }
                    Some(existing) => match write.expected_etag.as_deref() {
                        Some(expected) if existing.etag.as_deref() == Some(expected) => {
                            TableCatalogPutPrecondition::IfMatch(expected.to_string())
                        }
                        Some(_) => {
                            return Err(TableCatalogStoreError::Conflict(format!(
                                "catalog restore target object changed: {}/{}",
                                write.bucket, write.object
                            )));
                        }
                        None => {
                            return Err(TableCatalogStoreError::Conflict(format!(
                                "catalog restore target object appeared: {}/{}",
                                write.bucket, write.object
                            )));
                        }
                    },
                };
                fence.ensure_held()?;
                self.backend
                    .put_object_fenced(&write.bucket, &write.object, object.data.clone(), precondition, fence)
                    .await?;
            }
            for delete in &state.deletes {
                let Some(metadata) = self.backend.object_metadata(self.catalog_bucket(), &delete.object).await? else {
                    continue;
                };
                let Some(etag) = metadata.etag.filter(|value| !value.is_empty()) else {
                    return Err(TableCatalogStoreError::Unavailable(
                        "catalog restore deletion target has no usable ETag".to_string(),
                    ));
                };
                if etag != delete.expected_etag {
                    return Err(TableCatalogStoreError::Conflict(format!(
                        "catalog restore deletion target changed: {}",
                        delete.object
                    )));
                }
                fence.ensure_held()?;
                self.backend
                    .delete_object_if_match_fenced(self.catalog_bucket(), &delete.object, &etag, fence)
                    .await?;
            }
            fence.ensure_held()
        })
    }
}
