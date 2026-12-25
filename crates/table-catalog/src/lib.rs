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

//! Internal table catalog primitives for the Iceberg REST Catalog framework.
//!
//! This module intentionally does not expose HTTP handlers or mutate existing
//! S3 object behavior. It defines the stable internal boundary that later
//! catalog routes and object guards can share.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    sync::Arc,
    time::{Duration as StdDuration, Instant},
};

use crate::storage_api::table::contract::http::HTTPPreconditions;
use crate::storage_api::table::contract::list::{
    AuthoritativeListOperations as StorageAuthoritativeListOperations, ListObjectVersionsInfo as StorageListObjectVersionsInfo,
    ListObjectsV2Info as StorageListObjectsV2Info, ListOperations as StorageListOperations,
    ObjectInfoOrErr as StorageObjectInfoOrErr, WalkOptions as StorageWalkOptions,
};
use crate::storage_api::table::contract::multipart::MultipartUploadInspection as StorageMultipartUploadInspection;
use crate::storage_api::table::contract::namespace::NamespaceLocking as StorageNamespaceLocking;
use crate::storage_api::table::contract::object::{ObjectIO as StorageObjectIO, ObjectOperations as StorageObjectOperations};
use crate::storage_api::table::contract::range::HTTPRangeSpec;
use crate::storage_api::table::managed::{BucketHandle, BucketIncarnationFenceGuard, BucketKind};
use crate::storage_api::table::{
    BUCKET_TABLE_CATALOG_META_PREFIX, BUCKET_TABLE_CATALOG_TABLE_BUCKETS_PREFIX, BUCKET_TABLE_CONFIG,
    BUCKET_TABLE_RESERVED_PREFIX, Error as EcstoreError, RUSTFS_META_BUCKET, StorageError, get_bucket_metadata,
    get_lock_acquire_timeout, table_catalog_path_hash,
};
use http::HeaderMap;
use metrics::{counter, histogram};
use rustfs_filemeta::FileInfo;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use time::{Duration, OffsetDateTime};
use tokio::io::AsyncReadExt;
use uuid::Uuid;

use crate::storage_api::table::{
    StorageDeletedObject as DeletedObject, StorageGetObjectReader as GetObjectReader, StorageObjectInfo as ObjectInfo,
    StorageObjectOptions as ObjectOptions, StorageObjectToDelete as ObjectToDelete, StoragePutObjReader as PutObjReader,
};

mod background;
mod commit;
mod error;
pub mod idempotency;
pub mod identifier;
mod maintenance;
mod model;
pub mod rename_recovery;
pub(crate) mod storage_api;
pub mod store;
mod vector_bucket_retirement_model;
mod vector_maintenance_model;
pub mod vector_observability;
pub mod warehouse;

pub use background::{CatalogBackgroundTask, CatalogBackgroundTaskError};
pub use storage_api::{CatalogServerContext, ManagedBucketStorage, UninstalledCatalogServerContext};

pub use commit::*;
pub use error::CatalogIoErrorKind;
pub use error::{CatalogIdentifierError, TableObjectMutationError};
pub use error::{TableCatalogStoreError, TableCatalogStoreResult};
pub use idempotency::*;
pub use identifier::metadata_location_from_metadata_file_path;
pub use identifier::{
    CatalogName, default_table_bucket_publication_lock_path, default_table_data_dir_path, default_table_delete_dir_path,
    default_table_metadata_dir_path, default_table_metadata_file_path, default_table_publication_lock_path,
    default_view_metadata_file_path, is_valid_table_metadata_file_name, is_valid_table_metadata_location,
    is_valid_table_metadata_location_for_entry, is_valid_view_metadata_location, table_catalog_object_key_from_location,
    table_identity_from_metadata_object_key, table_metadata_dir_path_for_entry, table_metadata_file_path_for_entry,
    validate_bucket_object_mutation,
};
pub use identifier::{IdentifierSegment, Namespace, VectorIndexListPrefix, VectorIndexNamePrefix, is_reserved_table_object_key};
pub use maintenance::*;
pub use model::*;
pub use rename_recovery::spawn_table_rename_recovery;
pub use store::*;
pub use vector_bucket_retirement_model::*;
pub use vector_maintenance_model::*;
pub use vector_observability::*;
pub use warehouse::*;

pub const CATALOG_META_BUCKET: &str = RUSTFS_META_BUCKET;
pub const TABLE_METADATA_FILE_NAME_MAX_LEN: usize = 128;
pub const TABLE_METADATA_JSON_MAX_SIZE: usize = 50 * 1024 * 1024;
pub const TABLE_BUCKET_MARKER_CONFIG: &str = BUCKET_TABLE_CONFIG;
pub const RESERVED_CATALOG_OBJECT_MESSAGE: &str = "Object key is reserved for the table catalog";
pub const TABLE_BUCKET_CATALOG_TYPE: &str = "iceberg-rest";
pub const TABLE_BUCKET_CONFIG_VERSION: u16 = 1;
pub const DEFAULT_WAREHOUSE_ID: &str = "default";
#[cfg(any(test, feature = "test-support"))]
pub const TABLE_NAMESPACE_MARKER_VERSION: u16 = 1;
#[cfg(any(test, feature = "test-support"))]
pub const TABLE_RESOURCE_MARKER_VERSION: u16 = 1;
#[cfg(any(test, feature = "test-support"))]
pub const TABLE_METADATA_POINTER_VERSION: u16 = 1;
pub const TABLE_CATALOG_ENTRY_VERSION: u16 = 1;
pub const TABLE_RENAME_INTENT_VERSION: u16 = 1;
pub const TABLE_WAREHOUSE_INDEX_STATE_VERSION: u16 = 2;
pub const TABLE_MAINTENANCE_CONFIG_VERSION: u16 = 1;
pub const TABLE_EXTERNAL_CATALOG_BRIDGE_VERSION: u16 = 1;
pub const TABLE_CATALOG_BACKING_MANIFEST_VERSION: u16 = 1;
pub const ENV_TABLE_CATALOG_BACKING: &str = "RUSTFS_TABLE_CATALOG_BACKING";
/// Seconds a create, register, or commit may spend preparing (queueing for the
/// bucket publication fence, validating references, inventories) before it is
/// refused with 503 so object writes in the bucket are admitted. Never below
/// the object lock-acquire timeout and never above one day, so the deadline
/// instant cannot overflow.
pub const ENV_TABLE_CATALOG_PUBLICATION_PREPARATION_TIMEOUT_SECS: &str =
    "RUSTFS_TABLE_CATALOG_PUBLICATION_PREPARATION_TIMEOUT_SECS";
pub const DEFAULT_TABLE_CATALOG_PUBLICATION_PREPARATION_TIMEOUT_SECS: u64 = 30;
pub const MAX_TABLE_CATALOG_PUBLICATION_PREPARATION_TIMEOUT_SECS: u64 = 86_400;
pub const ENV_TABLE_CATALOG_PUBLICATION_FENCE_FLEET_CONFIRMED: &str = "RUSTFS_TABLE_CATALOG_PUBLICATION_FENCE_FLEET_CONFIRMED";
pub const ENV_TABLE_CATALOG_METADATA_LOG_RETENTION_FLEET_CONFIRMED: &str =
    "RUSTFS_TABLE_CATALOG_METADATA_LOG_RETENTION_FLEET_CONFIRMED";
/// Whether all nodes support metadata log retention writes and cleanup.
pub fn table_catalog_metadata_log_retention_fleet_confirmed() -> bool {
    // RUSTFS_COMPAT_TODO(table-metadata-log-retention-v1): Remove after every supported direct-upgrade and rollback release supports persisted fingerprints, trimmed metadata-log replay, and metadata cleanup backlog sidecars, and the default has been flipped on.
    rustfs_utils::get_env_bool(ENV_TABLE_CATALOG_METADATA_LOG_RETENTION_FLEET_CONFIRMED, false)
}

pub const TABLE_CATALOG_BACKING_OBJECT: &str = "object";
pub const TABLE_RESERVED_PREFIX: &str = BUCKET_TABLE_RESERVED_PREFIX;
const WAREHOUSE_ROOT: &str = "warehouses";
const NAMESPACE_ROOT: &str = "namespaces";
const TABLE_ROOT: &str = "tables";
const VIEW_ROOT: &str = "views";
#[cfg(any(test, feature = "test-support"))]
const NAMESPACE_MARKER_FILE: &str = "namespace.json";
#[cfg(any(test, feature = "test-support"))]
const TABLE_MARKER_FILE: &str = "table.json";
#[cfg(any(test, feature = "test-support"))]
const CURRENT_POINTER_FILE: &str = "current.json";
#[cfg(any(test, feature = "test-support"))]
const LIFECYCLE_FILE: &str = "lifecycle.json";
pub const METADATA_DIR: &str = "metadata";
pub const DATA_DIR: &str = "data";
pub const DELETE_DIR: &str = "delete";
pub const TABLE_BUCKET_ENTRY_FILE: &str = "table-bucket.json";
pub const NAMESPACE_ENTRY_FILE: &str = "namespace-entry.json";
pub const TABLE_ENTRY_FILE: &str = "table-entry.json";
pub const VIEW_ENTRY_FILE: &str = "view-entry.json";
const INTERNAL_CATALOG_ROOT: &str = BUCKET_TABLE_CATALOG_META_PREFIX;
const TABLE_BUCKET_ROOT: &str = BUCKET_TABLE_CATALOG_TABLE_BUCKETS_PREFIX;
pub const COMMIT_LOG_ROOT: &str = "commits";
pub const COMMIT_IDEMPOTENCY_ROOT: &str = "commit-idempotency";
const REST_IDEMPOTENCY_ROOT: &str = "rest-idempotency";
const WAREHOUSE_INDEX_ROOT: &str = "warehouse-index";
const WAREHOUSE_INDEX_STATE_FILE: &str = "state.json";
const TABLE_RENAME_ROOT: &str = "renames";
pub const WAREHOUSE_INDEX_MAX_PREFIX_DEPTH: usize = 64;
pub const TABLE_DATA_PLANE_INDEX_MISS_SCAN_MAX_CATALOG_OBJECTS: usize = 4096;
const EXTERNAL_CATALOG_ROOT: &str = "external-catalog";
const EXTERNAL_CATALOG_BRIDGE_FILE: &str = "bridge.json";
const MAINTENANCE_ROOT: &str = "maintenance";
pub const MAINTENANCE_CONFIG_FILE: &str = "config.json";
pub const MAINTENANCE_METADATA_CLEANUP_BACKLOG_FILE: &str = "metadata-cleanup-backlog.json";
pub const BACKLOG_MAX_EXPLICIT_CANDIDATES: usize = 256;
pub const MAINTENANCE_BACKLOG_PAGE_ROOT: &str = "backlog-pages";
pub const BACKLOG_PAGE_MAX_CANDIDATES: usize = 4_096;
pub const BACKLOG_MAX_PAGES: usize = 1024;
pub const BACKLOG_MAX_RETRY_ATTEMPTS: u16 = 3;
pub const BACKLOG_RETRY_INITIAL_BACKOFF_SECONDS: i64 = 5;
pub const BACKLOG_RETRY_MAX_BACKOFF_SECONDS: i64 = 300;
const MAINTENANCE_JOB_ROOT: &str = "jobs";
const MAINTENANCE_LATEST_JOB_FILE: &str = "latest.json";
const MAINTENANCE_CURRENT_JOB_FILE: &str = "current.json";
pub const MAINTENANCE_JOB_ALIAS_LATEST: &str = "latest";
pub const MAINTENANCE_JOB_ALIAS_CURRENT: &str = "current";
pub const TABLE_CATALOG_LIST_MAX_KEYS: usize = 1000;
pub const OBJECT_CATALOG_LIST_CURSOR_PREFIX: &str = "object:";
pub const TABLE_METADATA_CLEANUP_SAFETY_WINDOW_SECONDS: i64 = 15 * 60;
pub const TABLE_MAINTENANCE_RETRY_BACKOFF_MAX_SECONDS: u64 = 24 * 60 * 60;
const TABLE_MAINTENANCE_WORKER_LEASE_TIMEOUT_DEFAULT_SECONDS: u64 = 15 * 60;
const TABLE_MAINTENANCE_WORKER_LEASE_TIMEOUT_MAX_SECONDS: u64 = 24 * 60 * 60;
const TABLE_MAINTENANCE_SCHEDULER_AUDIT_LIMIT: usize = 10;
pub const TABLE_MAINTENANCE_DELETE_DISABLED_REASON: &str = "metadata delete is disabled by maintenance config";
const TABLE_COMMIT_SLOW_LOG_THRESHOLD: StdDuration = StdDuration::from_secs(2);
const TABLE_CATALOG_BACKUP_ROOT: &str = "backups";
pub const TABLE_CATALOG_BACKUP_MAX_SIZE: usize = 64 * 1024 * 1024;
pub const TABLE_CATALOG_BACKUP_MAX_MAINTENANCE_OBJECT_SIZE: usize = 4 * 1024 * 1024;
pub const TABLE_CATALOG_BACKUP_MAX_MAINTENANCE_BYTES: usize = 32 * 1024 * 1024;

type CatalogListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>;
type CatalogListObjectVersionsInfo = StorageListObjectVersionsInfo<ObjectInfo>;
type CatalogObjectInfoOrErr = StorageObjectInfoOrErr<ObjectInfo, EcstoreError>;
type CatalogWalkOptions = StorageWalkOptions<fn(&FileInfo) -> bool>;

pub trait TableCatalogStorage:
    StorageObjectIO<
        Error = EcstoreError,
        RangeSpec = HTTPRangeSpec,
        HeaderMap = HeaderMap,
        ObjectOptions = ObjectOptions,
        ObjectInfo = ObjectInfo,
        GetObjectReader = GetObjectReader,
        PutObjectReader = PutObjReader,
    > + StorageObjectOperations<
        Error = EcstoreError,
        ObjectInfo = ObjectInfo,
        ObjectOptions = ObjectOptions,
        FileInfo = FileInfo,
        ObjectToDelete = ObjectToDelete,
        DeletedObject = DeletedObject,
    > + StorageListOperations<
        Error = EcstoreError,
        ListObjectsV2Info = CatalogListObjectsV2Info,
        ListObjectVersionsInfo = CatalogListObjectVersionsInfo,
        ObjectInfoOrErr = CatalogObjectInfoOrErr,
        WalkOptions = CatalogWalkOptions,
        WalkCancellation = tokio_util::sync::CancellationToken,
        WalkResultSender = tokio::sync::mpsc::Sender<CatalogObjectInfoOrErr>,
    > + StorageAuthoritativeListOperations
    + StorageNamespaceLocking<Error = EcstoreError, NamespaceLock = rustfs_lock::NamespaceLockWrapper>
    + StorageMultipartUploadInspection<Error = EcstoreError>
    + ManagedBucketStorage
{
}

impl<T> TableCatalogStorage for T where
    T: StorageObjectIO<
            Error = EcstoreError,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        > + StorageObjectOperations<
            Error = EcstoreError,
            ObjectInfo = ObjectInfo,
            ObjectOptions = ObjectOptions,
            FileInfo = FileInfo,
            ObjectToDelete = ObjectToDelete,
            DeletedObject = DeletedObject,
        > + StorageListOperations<
            Error = EcstoreError,
            ListObjectsV2Info = CatalogListObjectsV2Info,
            ListObjectVersionsInfo = CatalogListObjectVersionsInfo,
            ObjectInfoOrErr = CatalogObjectInfoOrErr,
            WalkOptions = CatalogWalkOptions,
            WalkCancellation = tokio_util::sync::CancellationToken,
            WalkResultSender = tokio::sync::mpsc::Sender<CatalogObjectInfoOrErr>,
        > + StorageAuthoritativeListOperations
        + StorageNamespaceLocking<Error = EcstoreError, NamespaceLock = rustfs_lock::NamespaceLockWrapper>
        + StorageMultipartUploadInspection<Error = EcstoreError>
        + ManagedBucketStorage
{
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableCatalogBackingMode {
    ObjectBacked,
}

impl TableCatalogBackingMode {
    pub fn from_env() -> TableCatalogStoreResult<Self> {
        match std::env::var(ENV_TABLE_CATALOG_BACKING) {
            Ok(value) => Self::parse(&value),
            Err(std::env::VarError::NotPresent) => Ok(Self::ObjectBacked),
            Err(std::env::VarError::NotUnicode(_)) => Err(TableCatalogStoreError::Invalid(format!(
                "{ENV_TABLE_CATALOG_BACKING} must be valid UTF-8"
            ))),
        }
    }

    pub fn parse(value: &str) -> TableCatalogStoreResult<Self> {
        match value.trim() {
            "" | TABLE_CATALOG_BACKING_OBJECT => Ok(Self::ObjectBacked),
            value => Err(TableCatalogStoreError::Invalid(format!(
                "unsupported table catalog backing {value}; expected {TABLE_CATALOG_BACKING_OBJECT}"
            ))),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::ObjectBacked => TABLE_CATALOG_BACKING_OBJECT,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableCatalogListPage<T> {
    pub entries: Vec<T>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorIndexCatalogListPage {
    pub entries: Vec<TableEntry>,
    pub next_cursor: Option<String>,
    pub raw_objects_listed: usize,
    pub skipped_objects: usize,
    pub backend_list_calls: usize,
}

fn finish_catalog_list_page<T, F>(
    mut entries: Vec<T>,
    limit: NonZeroUsize,
    cursor_prefix: &str,
    key: F,
) -> TableCatalogListPage<T>
where
    F: Fn(&T) -> &str,
{
    let next_cursor = if entries.len() > limit.get() {
        entries.truncate(limit.get());
        entries.last().map(|entry| format!("{cursor_prefix}{}", key(entry)))
    } else {
        None
    };
    TableCatalogListPage { entries, next_cursor }
}

pub fn catalog_list_page_from_entries<T, F>(
    mut entries: Vec<T>,
    cursor: Option<&str>,
    limit: NonZeroUsize,
    key: F,
) -> TableCatalogListPage<T>
where
    F: Fn(&T) -> &str,
{
    entries.sort_by(|left, right| key(left).cmp(key(right)));
    let start = cursor.map_or(0, |cursor| entries.partition_point(|entry| key(entry) <= cursor));
    let entries = entries.into_iter().skip(start).take(limit.get().saturating_add(1)).collect();
    finish_catalog_list_page(entries, limit, "", key)
}

fn catalog_list_cursor<'a>(cursor: Option<&'a str>, prefix: &str) -> TableCatalogStoreResult<Option<&'a str>> {
    cursor
        .map(|cursor| {
            cursor
                .strip_prefix(prefix)
                .filter(|cursor| !cursor.is_empty())
                .ok_or_else(|| {
                    TableCatalogStoreError::Invalid("page cursor does not match the active table catalog backing".to_string())
                })
        })
        .transpose()
}

pub fn parse_namespace_for_store(namespace: &str) -> TableCatalogStoreResult<Namespace> {
    Namespace::parse(namespace).map_err(|err| TableCatalogStoreError::Invalid(format!("invalid namespace: {err}")))
}

pub fn parse_table_for_store(table: &str) -> TableCatalogStoreResult<IdentifierSegment> {
    IdentifierSegment::parse(table).map_err(|err| TableCatalogStoreError::Invalid(format!("invalid table name: {err}")))
}

pub fn validate_catalog_bucket_name(bucket: &str) -> TableCatalogStoreResult<()> {
    crate::storage_api::table::check_valid_bucket_name_strict(bucket)
        .map_err(|err| TableCatalogStoreError::Invalid(format!("invalid bucket name: {err}")))
}

fn http_preconditions_for_catalog_put(precondition: TableCatalogPutPrecondition) -> Option<HTTPPreconditions> {
    match precondition {
        TableCatalogPutPrecondition::Any => None,
        TableCatalogPutPrecondition::IfAbsent => Some(HTTPPreconditions {
            if_none_match: Some("*".to_string()),
            ..Default::default()
        }),
        TableCatalogPutPrecondition::IfMatch(etag) => Some(HTTPPreconditions {
            if_match: Some(etag),
            ..Default::default()
        }),
    }
}

fn is_missing_storage_error(err: &StorageError) -> bool {
    matches!(
        err,
        StorageError::ObjectNotFound(_, _) | StorageError::FileNotFound | StorageError::ConfigNotFound
    )
}

fn storage_error_to_catalog(action: &str, err: StorageError) -> TableCatalogStoreError {
    if err.is_quorum_error() {
        return TableCatalogStoreError::Unavailable(format!("{action}: {err}"));
    }
    match err {
        StorageError::Lock(lock_err) => store::catalog_lock_acquisition_error(action, lock_err),
        StorageError::ObjectNotFound(bucket, object) => TableCatalogStoreError::NotFound(format!("{action}: {bucket}/{object}")),
        StorageError::BucketNotFound(bucket) => TableCatalogStoreError::NotFound(format!("{action}: bucket {bucket}")),
        StorageError::ConfigNotFound | StorageError::VolumeNotFound => {
            TableCatalogStoreError::NotFound(format!("{action}: {err}"))
        }
        StorageError::PreconditionFailed => TableCatalogStoreError::Conflict(format!("{action}: precondition failed")),
        other => TableCatalogStoreError::Internal(format!("{action}: {other}")),
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

#[cfg(test)]
mod tests;
