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

//! Shared table-catalog test fixtures (backlog#1837).
//!
//! Pure data constructors for Iceberg metadata JSON and avro
//! manifest-list/manifest bytes, shared by the store-level tests
//! (`table_catalog/tests.rs`) and the admin handler tests
//! (`admin/handlers/table_catalog/tests.rs`). The parameterized admin
//! variants are canonical; the store tests wrap them with their historical
//! fixed values (sequence 7 / snapshot 20), which keeps every produced byte
//! identical to the pre-extraction fixtures.

#[cfg(test)]
pub(crate) mod real_maintenance;

pub(crate) mod real_catalog_backend;

#[cfg(test)]
pub(crate) mod catalog_write_faults;

#[cfg(unix)]
pub(crate) fn vector_catalog_paths() -> TableCatalogObjectPaths {
    TableCatalogObjectPaths::for_vector()
}

#[cfg(unix)]
pub(crate) fn vector_publication_lock_resources(
    bucket: &str,
    namespace: &Namespace,
    name: &CatalogName,
) -> Vec<(String, String)> {
    let paths = TableCatalogObjectPaths::for_vector();
    vec![
        (
            RUSTFS_META_BUCKET.into(),
            format!("{}publication.lock", paths.table_bucket_root_prefix(bucket)),
        ),
        (
            RUSTFS_META_BUCKET.into(),
            format!("{}.publication.lock", paths.table_entry_path(bucket, namespace, name)),
        ),
        (RUSTFS_META_BUCKET.into(), paths.table_entry_path(bucket, namespace, name)),
    ]
}

use rustfs_lock::{LockClient, LockId, LockInfo, LockRequest, LockResponse, LockStats};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use time::OffsetDateTime;

use super::*;

#[derive(Debug)]
pub(crate) struct RecordingLeaseClient {
    pub(crate) inner: rustfs_lock::LocalClient,
    pub(crate) acquired: Mutex<Option<LockId>>,
}

#[async_trait::async_trait]
impl LockClient for RecordingLeaseClient {
    async fn acquire_lock(&self, request: &LockRequest) -> rustfs_lock::Result<LockResponse> {
        let response = self.inner.acquire_lock(request).await?;
        if let Some(info) = response.lock_info.as_ref() {
            *self.acquired.lock().expect("record lease") = Some(info.id.clone());
        }
        Ok(response)
    }
    async fn release(&self, id: &LockId) -> rustfs_lock::Result<bool> {
        self.inner.release(id).await
    }
    async fn refresh(&self, id: &LockId) -> rustfs_lock::Result<bool> {
        self.inner.refresh(id).await
    }
    async fn force_release(&self, id: &LockId) -> rustfs_lock::Result<bool> {
        self.inner.force_release(id).await
    }
    async fn check_status(&self, id: &LockId) -> rustfs_lock::Result<Option<LockInfo>> {
        self.inner.check_status(id).await
    }
    async fn get_stats(&self) -> rustfs_lock::Result<LockStats> {
        self.inner.get_stats().await
    }
    async fn close(&self) -> rustfs_lock::Result<()> {
        self.inner.close().await
    }
    async fn is_online(&self) -> bool {
        self.inner.is_online().await
    }
    async fn is_local(&self) -> bool {
        self.inner.is_local().await
    }
}

pub(crate) fn table_metadata_json(table_uuid: &str, location: &str) -> serde_json::Value {
    serde_json::json!({
        "format-version": 2,
        "table-uuid": table_uuid,
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 1,
        "last-column-id": 1,
        "schemas": [{
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
        }],
        "current-schema-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-spec-id": 0,
        "last-partition-id": 999,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0,
        "properties": {},
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
        "refs": {}
    })
}

pub(crate) fn manifest_list_avro_bytes(manifests: &[(&str, usize)], sequence_number: i64, snapshot_id: i64) -> Vec<u8> {
    let manifests = manifests
        .iter()
        .map(|(manifest_path, manifest_length)| (*manifest_path, *manifest_length, 0, sequence_number, snapshot_id))
        .collect::<Vec<_>>();
    manifest_list_avro_entries_with_partition_specs(&manifests)
}

pub(crate) fn manifest_list_avro_entries(manifests: &[(&str, usize, i64, i64)]) -> Vec<u8> {
    let manifests = manifests
        .iter()
        .map(|(manifest_path, manifest_length, sequence_number, snapshot_id)| {
            (*manifest_path, *manifest_length, 0, *sequence_number, *snapshot_id)
        })
        .collect::<Vec<_>>();
    manifest_list_avro_entries_with_partition_specs(&manifests)
}

pub(crate) fn manifest_list_avro_entries_with_partition_specs(manifests: &[(&str, usize, i32, i64, i64)]) -> Vec<u8> {
    let manifests = manifests
        .iter()
        .map(|(path, length, spec_id, sequence_number, snapshot_id)| {
            (*path, *length, *spec_id, 0, *sequence_number, *snapshot_id)
        })
        .collect::<Vec<_>>();
    manifest_list_avro_entries_with_content(&manifests)
}

pub(crate) fn manifest_list_avro_entries_with_content(manifests: &[(&str, usize, i32, i32, i64, i64)]) -> Vec<u8> {
    let manifests = manifests
        .iter()
        .map(|(path, length, spec_id, content, sequence_number, snapshot_id)| {
            (*path, *length, *spec_id, *content, *sequence_number, *sequence_number, *snapshot_id)
        })
        .collect::<Vec<_>>();
    manifest_list_avro_entries_with_min_sequences(&manifests)
}

pub(crate) fn manifest_list_avro_entries_with_min_sequences(manifests: &[(&str, usize, i32, i32, i64, i64, i64)]) -> Vec<u8> {
    let schema = apache_avro::Schema::parse_str(
        r#"
            {
              "type": "record",
              "name": "manifest_file",
              "fields": [
                {"name": "manifest_path", "type": "string"},
                {"name": "manifest_length", "type": "long"},
                {"name": "partition_spec_id", "type": "int"},
                {"name": "content", "type": "int"},
                {"name": "sequence_number", "type": "long"},
                {"name": "min_sequence_number", "type": "long"},
                {"name": "added_snapshot_id", "type": "long"},
                {"name": "added_files_count", "type": "int"},
                {"name": "existing_files_count", "type": "int"},
                {"name": "deleted_files_count", "type": "int"},
                {"name": "added_rows_count", "type": "long"},
                {"name": "existing_rows_count", "type": "long"},
                {"name": "deleted_rows_count", "type": "long"}
              ]
            }
            "#,
    )
    .expect("manifest list avro schema should parse");
    let mut writer = apache_avro::Writer::new(&schema, Vec::new()).expect("manifest list writer should initialize");
    for (manifest_path, manifest_length, partition_spec_id, content, sequence_number, min_sequence_number, snapshot_id) in
        manifests
    {
        writer
            .append_value(apache_avro::types::Value::Record(vec![
                (
                    "manifest_path".to_string(),
                    apache_avro::types::Value::String((*manifest_path).to_string()),
                ),
                (
                    "manifest_length".to_string(),
                    apache_avro::types::Value::Long(i64::try_from(*manifest_length).expect("test manifest length should fit")),
                ),
                ("partition_spec_id".to_string(), apache_avro::types::Value::Int(*partition_spec_id)),
                ("content".to_string(), apache_avro::types::Value::Int(*content)),
                ("sequence_number".to_string(), apache_avro::types::Value::Long(*sequence_number)),
                ("min_sequence_number".to_string(), apache_avro::types::Value::Long(*min_sequence_number)),
                ("added_snapshot_id".to_string(), apache_avro::types::Value::Long(*snapshot_id)),
                ("added_files_count".to_string(), apache_avro::types::Value::Int(1)),
                ("existing_files_count".to_string(), apache_avro::types::Value::Int(0)),
                ("deleted_files_count".to_string(), apache_avro::types::Value::Int(0)),
                ("added_rows_count".to_string(), apache_avro::types::Value::Long(1)),
                ("existing_rows_count".to_string(), apache_avro::types::Value::Long(0)),
                ("deleted_rows_count".to_string(), apache_avro::types::Value::Long(0)),
            ]))
            .expect("manifest list record should append");
    }
    writer.into_inner().expect("manifest list avro bytes should flush")
}

pub(crate) fn manifest_list_avro_entries_with_nullable_counts(manifests: &[(&str, usize, i32, i64, i64)]) -> Vec<u8> {
    let schema = apache_avro::Schema::parse_str(
        r#"
            {
              "type": "record",
              "name": "manifest_file",
              "fields": [
                {"name": "manifest_path", "type": "string"},
                {"name": "manifest_length", "type": "long"},
                {"name": "partition_spec_id", "type": "int"},
                {"name": "content", "type": "int"},
                {"name": "sequence_number", "type": "long"},
                {"name": "min_sequence_number", "type": "long"},
                {"name": "added_snapshot_id", "type": "long"},
                {"name": "added_files_count", "type": ["null", "int"], "default": null},
                {"name": "existing_files_count", "type": ["null", "int"], "default": null},
                {"name": "deleted_files_count", "type": ["null", "int"], "default": null},
                {"name": "added_rows_count", "type": ["null", "long"], "default": null},
                {"name": "existing_rows_count", "type": ["null", "long"], "default": null},
                {"name": "deleted_rows_count", "type": ["null", "long"], "default": null}
              ]
            }
            "#,
    )
    .expect("manifest list avro schema should parse");
    let mut writer = apache_avro::Writer::new(&schema, Vec::new()).expect("manifest list writer should initialize");
    for (manifest_path, manifest_length, partition_spec_id, sequence_number, snapshot_id) in manifests {
        writer
            .append_value(apache_avro::types::Value::Record(vec![
                (
                    "manifest_path".to_string(),
                    apache_avro::types::Value::String((*manifest_path).to_string()),
                ),
                (
                    "manifest_length".to_string(),
                    apache_avro::types::Value::Long(i64::try_from(*manifest_length).expect("test manifest length should fit")),
                ),
                ("partition_spec_id".to_string(), apache_avro::types::Value::Int(*partition_spec_id)),
                ("content".to_string(), apache_avro::types::Value::Int(0)),
                ("sequence_number".to_string(), apache_avro::types::Value::Long(*sequence_number)),
                ("min_sequence_number".to_string(), apache_avro::types::Value::Long(*sequence_number)),
                ("added_snapshot_id".to_string(), apache_avro::types::Value::Long(*snapshot_id)),
                (
                    "added_files_count".to_string(),
                    apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
                ),
                (
                    "existing_files_count".to_string(),
                    apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
                ),
                (
                    "deleted_files_count".to_string(),
                    apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
                ),
                (
                    "added_rows_count".to_string(),
                    apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
                ),
                (
                    "existing_rows_count".to_string(),
                    apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
                ),
                (
                    "deleted_rows_count".to_string(),
                    apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
                ),
            ]))
            .expect("manifest list record should append");
    }
    writer.into_inner().expect("manifest list avro bytes should flush")
}

pub(crate) fn manifest_avro_bytes(files: &[(&str, i32, i32, i64, i64)]) -> Vec<u8> {
    manifest_avro_bytes_with_partition_spec(files, None)
}

pub(crate) fn manifest_avro_bytes_with_partition_spec(
    files: &[(&str, i32, i32, i64, i64)],
    partition_spec_id: Option<i32>,
) -> Vec<u8> {
    let schema = apache_avro::Schema::parse_str(
        r#"
            {
              "type": "record",
              "name": "manifest_entry",
              "fields": [
                {"name": "status", "type": "int"},
                {"name": "snapshot_id", "type": "long"},
                {"name": "sequence_number", "type": "long"},
                {"name": "file_sequence_number", "type": "long"},
                {
                  "name": "data_file",
                  "type": {
                    "type": "record",
                    "name": "data_file",
                    "fields": [
                      {"name": "content", "type": "int"},
                      {"name": "file_path", "type": "string"},
                      {"name": "partition", "type": {"type": "record", "name": "partition", "fields": []}},
                      {"name": "record_count", "type": "long"},
                      {"name": "file_size_in_bytes", "type": "long"}
                    ]
                  }
                }
              ]
            }
            "#,
    )
    .expect("manifest avro schema should parse");
    let mut writer = apache_avro::Writer::new(&schema, Vec::new()).expect("manifest writer should initialize");
    if let Some(partition_spec_id) = partition_spec_id {
        writer
            .add_user_metadata("partition-spec-id".to_string(), partition_spec_id.to_string())
            .expect("manifest partition spec metadata should write");
    }
    for (file_path, content, status, snapshot_id, sequence_number) in files {
        writer
            .append_value(apache_avro::types::Value::Record(vec![
                ("status".to_string(), apache_avro::types::Value::Int(*status)),
                ("snapshot_id".to_string(), apache_avro::types::Value::Long(*snapshot_id)),
                ("sequence_number".to_string(), apache_avro::types::Value::Long(*sequence_number)),
                ("file_sequence_number".to_string(), apache_avro::types::Value::Long(*sequence_number)),
                (
                    "data_file".to_string(),
                    apache_avro::types::Value::Record(vec![
                        ("content".to_string(), apache_avro::types::Value::Int(*content)),
                        ("file_path".to_string(), apache_avro::types::Value::String((*file_path).to_string())),
                        ("partition".to_string(), apache_avro::types::Value::Record(Vec::new())),
                        ("record_count".to_string(), apache_avro::types::Value::Long(1)),
                        ("file_size_in_bytes".to_string(), apache_avro::types::Value::Long(1)),
                    ]),
                ),
            ]))
            .expect("manifest record should append");
    }
    writer.into_inner().expect("manifest avro bytes should flush")
}

pub(crate) fn nullable_long(value: Option<i64>) -> apache_avro::types::Value {
    match value {
        Some(value) => apache_avro::types::Value::Union(1, Box::new(apache_avro::types::Value::Long(value))),
        None => apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
    }
}

pub(crate) fn manifest_avro_bytes_with_nullable_sequences(files: &[(&str, i32, i32, i64, Option<i64>)]) -> Vec<u8> {
    let files = files
        .iter()
        .map(|(path, content, status, snapshot_id, sequence_number)| {
            (*path, *content, *status, *snapshot_id, *sequence_number, *sequence_number)
        })
        .collect::<Vec<_>>();
    manifest_avro_bytes_with_entry_sequences(&files)
}

pub(crate) type ManifestEntryWithSequences<'a> = (&'a str, i32, i32, i64, Option<i64>, Option<i64>);

pub(crate) fn manifest_avro_bytes_with_entry_sequences(files: &[ManifestEntryWithSequences<'_>]) -> Vec<u8> {
    let schema = apache_avro::Schema::parse_str(
        r#"
            {
              "type": "record",
              "name": "manifest_entry",
              "fields": [
                {"name": "status", "type": "int"},
                {"name": "snapshot_id", "type": "long"},
                {"name": "sequence_number", "type": ["null", "long"], "default": null},
                {"name": "file_sequence_number", "type": ["null", "long"], "default": null},
                {
                  "name": "data_file",
                  "type": {
                    "type": "record",
                    "name": "data_file",
                    "fields": [
                      {"name": "content", "type": "int"},
                      {"name": "file_path", "type": "string"},
                      {"name": "partition", "type": {"type": "record", "name": "partition", "fields": []}},
                      {"name": "record_count", "type": "long"},
                      {"name": "file_size_in_bytes", "type": "long"}
                    ]
                  }
                }
              ]
            }
            "#,
    )
    .expect("manifest avro schema should parse");
    let mut writer = apache_avro::Writer::new(&schema, Vec::new()).expect("manifest writer should initialize");
    for (file_path, content, status, snapshot_id, sequence_number, file_sequence_number) in files {
        writer
            .append_value(apache_avro::types::Value::Record(vec![
                ("status".to_string(), apache_avro::types::Value::Int(*status)),
                ("snapshot_id".to_string(), apache_avro::types::Value::Long(*snapshot_id)),
                ("sequence_number".to_string(), nullable_long(*sequence_number)),
                ("file_sequence_number".to_string(), nullable_long(*file_sequence_number)),
                (
                    "data_file".to_string(),
                    apache_avro::types::Value::Record(vec![
                        ("content".to_string(), apache_avro::types::Value::Int(*content)),
                        ("file_path".to_string(), apache_avro::types::Value::String((*file_path).to_string())),
                        ("partition".to_string(), apache_avro::types::Value::Record(Vec::new())),
                        ("record_count".to_string(), apache_avro::types::Value::Long(1)),
                        ("file_size_in_bytes".to_string(), apache_avro::types::Value::Long(1)),
                    ]),
                ),
            ]))
            .expect("manifest record should append");
    }
    writer.into_inner().expect("manifest avro bytes should flush")
}

// --- Stateful object backend shared by the store and admin handler tests
// (backlog#1837 PR2). Superset instrumentation lands here incrementally;
// this is the store-side fake moved verbatim.

#[derive(Clone, Default)]
pub(crate) struct TestCatalogObjectBackend {
    pub(crate) state: Arc<tokio::sync::Mutex<TestCatalogObjectState>>,
    pub(crate) locks: TestCatalogObjectLocks,
    pub(crate) registration_cache: TableCatalogRegistrationCache,
    pub(crate) cleanup_publication: Option<Arc<TestCatalogCleanupPublication>>,
    // One-shot, path-keyed injection knobs from the admin handler tests'
    // former TestTableCatalogObjectBackend (backlog#1837 PR2): each fires
    // once for the named object and clears itself, mirroring the original
    // semantics exactly. They compose with (and run before) the store tests'
    // attempt-indexed injection maps above.
    pub(crate) put_object_barrier: Option<Arc<tokio::sync::Barrier>>,
    pub(crate) fail_put_object_path: Arc<tokio::sync::Mutex<Option<String>>>,
    pub(crate) corrupt_put_object_path: Arc<tokio::sync::Mutex<Option<String>>>,
    pub(crate) missing_read_object_path: Arc<tokio::sync::Mutex<Option<String>>>,
    pub(crate) fail_read_object_path: Arc<tokio::sync::Mutex<Option<String>>>,
    pub(crate) fail_write_lock_path: Arc<tokio::sync::Mutex<Option<(String, TableCatalogStoreError)>>>,
    pub(crate) lock_attempts: Arc<tokio::sync::Mutex<Vec<(String, String)>>>,
    pub(crate) reject_reads_while_write_locked: bool,
    pub(crate) serialize_object_reads: bool,
    /// Content-addressed (sha256) etags instead of the store fake's counter.
    /// The admin handler tests observe an object's etag and expect rewriting
    /// identical bytes to reproduce it, so their fixtures set this.
    pub(crate) content_addressed_etags: bool,
}

pub(crate) type TestCatalogObjectLockKey = (String, String);
pub(crate) type TestCatalogObjectLock = Arc<tokio::sync::RwLock<()>>;
pub(crate) type TestCatalogObjectLocks = Arc<tokio::sync::Mutex<BTreeMap<TestCatalogObjectLockKey, TestCatalogObjectLock>>>;

#[derive(Clone, Default)]
pub(crate) struct TestCatalogObjectPause {
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

impl TestCatalogObjectPause {
    pub(crate) async fn wait_started(&self) {
        self.started.notified().await;
    }

    pub(crate) fn release(&self) {
        self.release.notify_one();
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct TestCatalogWorkerContext {
    pub(crate) access_key: Option<String>,
    pub(crate) operation: Option<&'static str>,
    pub(crate) span_name: Option<&'static str>,
}

#[derive(Default)]
pub(crate) struct TestCatalogObjectState {
    pub(crate) bucket_handles: BTreeMap<String, BucketHandle>,
    pub(crate) observed_worker_contexts: Option<Vec<TestCatalogWorkerContext>>,
    pub(crate) objects: BTreeMap<(String, String), TestCatalogObjectRecord>,
    pub(crate) etagless_objects: BTreeSet<(String, String)>,
    pub(crate) fail_read_attempts: BTreeMap<(String, String), BTreeSet<usize>>,
    pub(crate) pause_before_read_attempts: BTreeMap<(String, String), BTreeMap<usize, TestCatalogObjectPause>>,
    pub(crate) pause_read_attempts: BTreeMap<(String, String), BTreeMap<usize, TestCatalogObjectPause>>,
    pub(crate) read_attempts: BTreeMap<(String, String), usize>,
    pub(crate) read_limits: Vec<((String, String), usize)>,
    pub(crate) list_page_overrides: BTreeMap<(String, String), std::collections::VecDeque<TableCatalogObjectListPage>>,
    pub(crate) list_page_pauses: BTreeMap<(String, String), std::collections::VecDeque<TestCatalogObjectPause>>,
    pub(crate) fail_put_attempts: BTreeMap<(String, String), BTreeSet<usize>>,
    pub(crate) fail_after_put_attempts: BTreeMap<(String, String), BTreeSet<usize>>,
    pub(crate) pause_put_attempts: BTreeMap<(String, String), BTreeMap<usize, TestCatalogObjectPause>>,
    pub(crate) fail_delete_attempts: BTreeMap<(String, String), BTreeSet<usize>>,
    pub(crate) fail_after_delete_attempts: BTreeMap<(String, String), BTreeSet<usize>>,
    pub(crate) pause_delete_attempts: BTreeMap<(String, String), BTreeMap<usize, TestCatalogObjectPause>>,
    pub(crate) put_attempts: BTreeMap<(String, String), usize>,
    pub(crate) delete_attempts: BTreeMap<(String, String), usize>,
    pub(crate) write_lock_acquisitions: BTreeMap<(String, String), usize>,
    pub(crate) read_lock_acquisitions: BTreeMap<(String, String), usize>,
    pub(crate) read_calls: usize,
    pub(crate) read_bytes: usize,
    pub(crate) metadata_calls: usize,
    pub(crate) pause_metadata: BTreeMap<(String, String), TestCatalogObjectPause>,
    pub(crate) list_calls: usize,
    pub(crate) failed_inventory_prefixes: BTreeSet<String>,
    pub(crate) inventory_overrides: BTreeMap<String, Vec<TableCatalogCleanupObject>>,
    pub(crate) next_etag: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TestCatalogObjectRecord {
    pub(crate) body_revision: Option<Uuid>,
    pub(crate) data: Vec<u8>,
    pub(crate) etag: String,
    pub(crate) mod_time: Option<OffsetDateTime>,
}

pub(crate) struct TestCatalogCleanupPublication {
    table_bucket: String,
    guards: Mutex<Vec<TableCatalogLockGuard>>,
}

impl TestCatalogCleanupPublication {
    fn is_held(&self) -> bool {
        let guards = self.guards.lock().expect("cleanup publication guards");
        !guards.is_empty() && guards.iter().all(|guard| !guard.is_lock_lost())
    }
}

impl TestCatalogObjectBackend {
    pub(crate) async fn with_held_cleanup_publication(&self, table_bucket: &str) -> TableCatalogStoreResult<Self> {
        let paths = TableCatalogObjectPaths::default();
        let guards = vec![
            self.acquire_read_lock(RUSTFS_META_BUCKET, &paths.catalog_backup_global_fence_lock_path())
                .await?,
            self.acquire_read_lock(RUSTFS_META_BUCKET, &paths.catalog_backup_fence_lock_path(table_bucket))
                .await?,
            self.acquire_write_lock(table_bucket, &default_table_bucket_publication_lock_path())
                .await?,
        ];
        Ok(Self {
            cleanup_publication: Some(Arc::new(TestCatalogCleanupPublication {
                table_bucket: table_bucket.to_string(),
                guards: Mutex::new(guards),
            })),
            ..self.clone()
        })
    }

    pub(crate) async fn seed_table_metadata(&self, entry: &TableEntry, locations: &[&str]) {
        let mut metadata = table_metadata_json(&entry.table_uuid, &entry.warehouse_location);
        metadata["format-version"] = serde_json::json!(entry.format_version);
        if entry.format_version == 1 {
            metadata["schema"] = metadata["schemas"][0].clone();
            metadata["partition-spec"] = serde_json::json!([]);
        }
        let bytes = serde_json::to_vec(&metadata).expect("test metadata should serialize");
        for location in locations {
            self.seed_object(&entry.table_bucket, location, bytes.clone()).await;
        }
    }

    pub(crate) async fn seed_object(&self, bucket: &str, object: &str, data: Vec<u8>) {
        self.seed_object_with_mod_time(bucket, object, data, Some(OffsetDateTime::UNIX_EPOCH))
            .await;
    }

    pub(crate) async fn seed_object_with_mod_time(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        mod_time: Option<OffsetDateTime>,
    ) {
        let mut state = self.state.lock().await;
        let etag = state.next_etag();
        state.objects.insert(
            (bucket.to_string(), object.to_string()),
            TestCatalogObjectRecord {
                body_revision: Some(Uuid::new_v4()),
                data,
                etag,
                mod_time,
            },
        );
    }

    pub(crate) async fn fail_put_attempt(&self, bucket: &str, object: &str, attempt: usize) {
        let mut state = self.state.lock().await;
        state
            .fail_put_attempts
            .entry((bucket.to_string(), object.to_string()))
            .or_default()
            .insert(attempt);
    }

    pub(crate) async fn fail_delete_attempt(&self, bucket: &str, object: &str, attempt: usize) {
        let mut state = self.state.lock().await;
        state
            .fail_delete_attempts
            .entry((bucket.to_string(), object.to_string()))
            .or_default()
            .insert(attempt);
    }

    pub(crate) async fn list_call_count(&self) -> usize {
        self.state.lock().await.list_calls
    }

    pub(crate) async fn read_call_count(&self) -> usize {
        self.state.lock().await.read_calls
    }

    pub(crate) async fn metadata_call_count(&self) -> usize {
        self.state.lock().await.metadata_calls
    }

    pub(crate) async fn reset_call_counts(&self) {
        let mut state = self.state.lock().await;
        state.read_calls = 0;
        state.read_bytes = 0;
        state.metadata_calls = 0;
        state.list_calls = 0;
    }

    async fn overridden_list_page(&self, bucket: &str, prefix: &str) -> Option<TableCatalogObjectListPage> {
        let pause = self
            .state
            .lock()
            .await
            .list_page_pauses
            .get_mut(&(bucket.to_string(), prefix.to_string()))
            .and_then(std::collections::VecDeque::pop_front);
        if let Some(pause) = pause {
            pause.started.notify_one();
            pause.release.notified().await;
        }
        let mut state = self.state.lock().await;
        let page = state
            .list_page_overrides
            .get_mut(&(bucket.to_string(), prefix.to_string()))
            .and_then(std::collections::VecDeque::pop_front);
        if page.is_some() {
            state.list_calls += 1;
        }
        page
    }

    pub(crate) async fn write_lock_acquisition_count(&self, bucket: &str, object: &str) -> usize {
        self.state
            .lock()
            .await
            .write_lock_acquisitions
            .get(&(bucket.to_string(), object.to_string()))
            .copied()
            .unwrap_or_default()
    }

    pub(crate) async fn read_lock_acquisition_count(&self, bucket: &str, object: &str) -> usize {
        self.state
            .lock()
            .await
            .read_lock_acquisitions
            .get(&(bucket.to_string(), object.to_string()))
            .copied()
            .unwrap_or_default()
    }

    pub(crate) async fn currently_held_locks(&self) -> Vec<(String, String)> {
        let locks = self.locks.lock().await;
        locks
            .iter()
            .filter(|(_, rwlock)| rwlock.try_write().is_err())
            .map(|(key, _)| key.clone())
            .collect()
    }

    pub(crate) async fn fail_next_read(&self, bucket: &str, object: &str) {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.read_attempts.get(&key).copied().unwrap_or_default() + 1;
        state.fail_read_attempts.entry(key).or_default().insert(next_attempt);
    }

    pub(crate) async fn pause_next_list_page(&self, bucket: &str, prefix: &str) -> TestCatalogObjectPause {
        let pause = TestCatalogObjectPause::default();
        self.state
            .lock()
            .await
            .list_page_pauses
            .entry((bucket.to_string(), prefix.to_string()))
            .or_default()
            .push_back(pause.clone());
        pause
    }

    pub(crate) async fn pause_next_read(&self, bucket: &str, object: &str) -> TestCatalogObjectPause {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.read_attempts.get(&key).copied().unwrap_or_default() + 1;
        let pause = TestCatalogObjectPause::default();
        state
            .pause_read_attempts
            .entry(key)
            .or_default()
            .insert(next_attempt, pause.clone());
        pause
    }

    pub(crate) async fn pause_before_next_read(&self, bucket: &str, object: &str) -> TestCatalogObjectPause {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.read_attempts.get(&key).copied().unwrap_or_default() + 1;
        let pause = TestCatalogObjectPause::default();
        state
            .pause_before_read_attempts
            .entry(key)
            .or_default()
            .insert(next_attempt, pause.clone());
        pause
    }

    pub(crate) async fn omit_etag_for_object(&self, bucket: &str, object: &str) {
        self.state
            .lock()
            .await
            .etagless_objects
            .insert((bucket.to_string(), object.to_string()));
    }

    pub(crate) async fn last_read_limit(&self, bucket: &str, object: &str) -> Option<usize> {
        let key = (bucket.to_string(), object.to_string());
        self.state
            .lock()
            .await
            .read_limits
            .iter()
            .rev()
            .find_map(|(read_key, limit)| (read_key == &key).then_some(*limit))
    }

    pub(crate) async fn fail_next_put(&self, bucket: &str, object: &str) {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.put_attempts.get(&key).copied().unwrap_or_default() + 1;
        state.fail_put_attempts.entry(key).or_default().insert(next_attempt);
    }

    pub(crate) async fn fail_after_next_put(&self, bucket: &str, object: &str) {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.put_attempts.get(&key).copied().unwrap_or_default() + 1;
        state.fail_after_put_attempts.entry(key).or_default().insert(next_attempt);
    }

    pub(crate) async fn fail_after_next_delete(&self, bucket: &str, object: &str) {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.delete_attempts.get(&key).copied().unwrap_or_default() + 1;
        state.fail_after_delete_attempts.entry(key).or_default().insert(next_attempt);
    }

    pub(crate) async fn pause_next_put(&self, bucket: &str, object: &str) -> TestCatalogObjectPause {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.put_attempts.get(&key).copied().unwrap_or_default() + 1;
        Self::pause_put_attempt_unlocked(&mut state, key, next_attempt)
    }

    pub(crate) async fn pause_put_attempt(&self, bucket: &str, object: &str, attempt: usize) -> TestCatalogObjectPause {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        Self::pause_put_attempt_unlocked(&mut state, key, attempt)
    }

    fn pause_put_attempt_unlocked(
        state: &mut TestCatalogObjectState,
        key: (String, String),
        attempt: usize,
    ) -> TestCatalogObjectPause {
        let pause = TestCatalogObjectPause::default();
        state
            .pause_put_attempts
            .entry(key)
            .or_default()
            .insert(attempt, pause.clone());
        pause
    }

    pub(crate) async fn pause_next_delete(&self, bucket: &str, object: &str) -> TestCatalogObjectPause {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.delete_attempts.get(&key).copied().unwrap_or_default() + 1;
        Self::pause_delete_attempt_unlocked(&mut state, key, next_attempt)
    }

    fn pause_delete_attempt_unlocked(
        state: &mut TestCatalogObjectState,
        key: (String, String),
        attempt: usize,
    ) -> TestCatalogObjectPause {
        let pause = TestCatalogObjectPause::default();
        state
            .pause_delete_attempts
            .entry(key)
            .or_default()
            .insert(attempt, pause.clone());
        pause
    }

    pub(crate) async fn put_attempt_count(&self, bucket: &str, object: &str) -> usize {
        self.state
            .lock()
            .await
            .put_attempts
            .get(&(bucket.to_string(), object.to_string()))
            .copied()
            .unwrap_or_default()
    }
}

impl TestCatalogObjectBackend {
    async fn put_object_with_fence(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: TableCatalogPutPrecondition,
        fence: Option<&TableCatalogObjectMutationFence>,
    ) -> TableCatalogStoreResult<()> {
        if let Some(fence) = fence {
            fence.ensure_held()?;
        }
        let mut fail_put_object_path = self.fail_put_object_path.lock().await;
        if fail_put_object_path.as_deref() == Some(object) {
            fail_put_object_path.take();
            return Err(TableCatalogStoreError::Internal("injected metadata write failure".to_string()));
        }
        drop(fail_put_object_path);

        let mut corrupt_put_object_path = self.corrupt_put_object_path.lock().await;
        let data = if corrupt_put_object_path.as_deref() == Some(object) {
            corrupt_put_object_path.take();
            b"{}".to_vec()
        } else {
            data
        };
        drop(corrupt_put_object_path);

        let key = (bucket.to_string(), object.to_string());
        let (attempt, pause) = {
            let mut state = self.state.lock().await;
            let attempt = {
                let attempts = state.put_attempts.entry(key.clone()).or_default();
                *attempts += 1;
                *attempts
            };
            if state
                .fail_put_attempts
                .get(&key)
                .is_some_and(|attempts| attempts.contains(&attempt))
            {
                return Err(TableCatalogStoreError::Internal(format!(
                    "injected put failure for {object} attempt {attempt}"
                )));
            }
            let pause = state
                .pause_put_attempts
                .get_mut(&key)
                .and_then(|attempts| attempts.remove(&attempt));
            (attempt, pause)
        };
        if let Some(pause) = pause {
            pause.started.notify_one();
            pause.release.notified().await;
        }

        let result = {
            let mut state = self.state.lock().await;
            let precondition_failure = match &precondition {
                TableCatalogPutPrecondition::IfAbsent if state.objects.contains_key(&key) => {
                    Some(TableCatalogStoreError::Conflict(format!("object already exists: {object}")))
                }
                TableCatalogPutPrecondition::IfMatch(expected) => match state.objects.get(&key) {
                    None => Some(TableCatalogStoreError::Conflict(format!("object is missing: {object}"))),
                    Some(current) if &current.etag != expected => {
                        Some(TableCatalogStoreError::Conflict(format!("object changed: {object}")))
                    }
                    Some(_) => None,
                },
                _ => None,
            };
            if let Some(err) = precondition_failure {
                Err(err)
            } else {
                if let Some(fence) = fence {
                    fence.ensure_held()?;
                }
                let etag = if self.content_addressed_etags {
                    content_etag(&data)
                } else {
                    state.next_etag()
                };
                state.objects.insert(
                    key.clone(),
                    TestCatalogObjectRecord {
                        body_revision: Some(Uuid::new_v4()),
                        data,
                        etag,
                        mod_time: Some(OffsetDateTime::now_utc()),
                    },
                );
                if state
                    .fail_after_put_attempts
                    .get(&key)
                    .is_some_and(|attempts| attempts.contains(&attempt))
                {
                    Err(TableCatalogStoreError::Internal(format!(
                        "injected post-commit put failure for {object} attempt {attempt}"
                    )))
                } else {
                    Ok(())
                }
            }
        };
        if let Some(barrier) = &self.put_object_barrier {
            barrier.wait().await;
        }
        result?;
        if let Some(fence) = fence {
            fence.ensure_held()?;
        }
        Ok(())
    }

    async fn delete_object_if_match_with_fence(
        &self,
        bucket: &str,
        object: &str,
        expected_etag: &str,
        fence: Option<&TableCatalogObjectMutationFence>,
    ) -> TableCatalogStoreResult<()> {
        if let Some(fence) = fence {
            fence.ensure_held()?;
        }
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let attempt = {
            let attempts = state.delete_attempts.entry(key.clone()).or_default();
            *attempts += 1;
            *attempts
        };
        if state
            .fail_delete_attempts
            .get(&key)
            .is_some_and(|attempts| attempts.contains(&attempt))
        {
            return Err(TableCatalogStoreError::Internal(format!(
                "injected delete failure for {object} attempt {attempt}"
            )));
        }
        let pause = state
            .pause_delete_attempts
            .get_mut(&key)
            .and_then(|attempts| attempts.remove(&attempt));
        if let Some(pause) = pause {
            drop(state);
            pause.started.notify_one();
            pause.release.notified().await;
            state = self.state.lock().await;
        }
        match state.objects.get(&key) {
            None => {
                return Err(TableCatalogStoreError::Conflict(format!(
                    "conditionally delete catalog object: {bucket}/{object} disappeared before cleanup"
                )));
            }
            Some(record) if record.etag != expected_etag => {
                return Err(TableCatalogStoreError::Conflict(format!(
                    "conditionally delete catalog object: {bucket}/{object} changed before cleanup"
                )));
            }
            Some(_) => {}
        }
        if let Some(fence) = fence {
            fence.ensure_held()?;
        }
        state.objects.remove(&key);
        if state
            .fail_after_delete_attempts
            .get(&key)
            .is_some_and(|attempts| attempts.contains(&attempt))
        {
            return Err(TableCatalogStoreError::Internal(format!(
                "injected post-commit delete failure for {object} attempt {attempt}"
            )));
        }
        if let Some(fence) = fence {
            fence.ensure_held()?;
        }
        Ok(())
    }
}

impl TestCatalogObjectState {
    pub(crate) fn next_etag(&mut self) -> String {
        self.next_etag += 1;
        format!("etag-{}", self.next_etag)
    }
}

#[async_trait::async_trait]
impl TableCatalogObjectBackend for TestCatalogObjectBackend {
    async fn revalidate_bucket_handle(&self, expected: &BucketHandle) -> TableCatalogStoreResult<()> {
        if self
            .state
            .lock()
            .await
            .bucket_handles
            .get(expected.storage_bucket_id().as_str())
            != Some(expected)
        {
            return Err(TableCatalogStoreError::Conflict("test bucket identity changed".to_string()));
        }
        Ok(())
    }

    async fn acquire_bucket_lifecycle_read(&self, expected: &BucketHandle) -> TableCatalogStoreResult<TableCatalogLockGuard> {
        let guard = self.acquire_read_lock(expected.storage_bucket_id().as_str(), "").await?;
        self.revalidate_bucket_handle(expected).await?;
        Ok(guard)
    }

    async fn read_managed_candidate(
        &self,
        bucket: &BucketHandle,
        metadata: &CatalogMetadataRef,
        max_size: usize,
        lifecycle: &mut TableCatalogLockGuard,
    ) -> TableCatalogStoreResult<Option<TableCatalogObject>> {
        self.revalidate_bucket_handle(bucket).await?;
        if lifecycle.is_lock_lost() {
            return Err(TableCatalogStoreError::Unavailable("test lifecycle guard was lost".to_string()));
        }
        self.read_object_limited(bucket.storage_bucket_id().as_str(), metadata.object_key().as_str(), max_size)
            .await
    }

    async fn read_table_bucket_incarnation(&self, _bucket: &str) -> TableCatalogStoreResult<Uuid> {
        Ok(Uuid::from_u128(0x8b35cb4c5b7640babb83112be429b79c))
    }
    fn registration_cache(&self) -> Option<TableCatalogRegistrationCache> {
        Some(self.registration_cache.clone())
    }

    fn table_bucket_commit_publication_is_held(&self, table_bucket: &str) -> bool {
        self.cleanup_publication
            .as_ref()
            .is_some_and(|publication| publication.table_bucket == table_bucket && publication.is_held())
    }

    fn catalog_migration_read_permit_status(&self) -> Option<bool> {
        self.cleanup_publication.as_ref().map(|publication| publication.is_held())
    }

    fn table_commit_object_mutation_fence(&self) -> Option<TableCatalogObjectMutationFence> {
        self.cleanup_publication.as_ref().and_then(|publication| {
            let guards = publication.guards.lock().expect("cleanup publication guards");
            (!guards.is_empty()).then(|| {
                TableCatalogObjectMutationFence::from_signals(guards.iter().map(TableCatalogLockGuard::lock_lost_signal))
            })
        })
    }

    fn complete_table_commit_publication(&self) {
        if let Some(publication) = &self.cleanup_publication {
            publication.guards.lock().expect("cleanup publication guards").clear();
        }
    }

    async fn read_object(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<Option<TableCatalogObject>> {
        let _read_guard = if self.serialize_object_reads {
            Some(self.acquire_read_lock(bucket, object).await?)
        } else {
            None
        };
        let mut missing_read_object_path = self.missing_read_object_path.lock().await;
        if missing_read_object_path.as_deref() == Some(object) {
            missing_read_object_path.take();
            return Ok(None);
        }
        drop(missing_read_object_path);

        let mut fail_read_object_path = self.fail_read_object_path.lock().await;
        if fail_read_object_path.as_deref() == Some(object) {
            fail_read_object_path.take();
            return Err(TableCatalogStoreError::Internal("private generated metadata read failure".to_string()));
        }
        drop(fail_read_object_path);

        let key = (bucket.to_string(), object.to_string());
        if self.reject_reads_while_write_locked {
            let lock = self.locks.lock().await.get(&key).cloned();
            if lock.as_ref().is_some_and(|lock| lock.try_read().is_err()) {
                return Err(TableCatalogStoreError::Internal(format!(
                    "catalog read attempted while its write lock is held: {object}"
                )));
            }
        }
        let (attempt, pause_before) = {
            let mut state = self.state.lock().await;
            state.read_calls += 1;
            if let Some(observations) = state.observed_worker_contexts.as_mut() {
                observations.push(TestCatalogWorkerContext {
                    access_key: rustfs_keystone::KEYSTONE_CREDENTIALS
                        .try_with(|credentials| credentials.as_ref().map(|credentials| credentials.access_key.clone()))
                        .ok()
                        .flatten(),
                    operation: rustfs_io_metrics::s3_http_metrics::current_s3_http_operation_name(),
                    span_name: tracing::Span::current().metadata().map(|metadata| metadata.name()),
                });
            }
            let attempt = {
                let attempts = state.read_attempts.entry(key.clone()).or_default();
                *attempts += 1;
                *attempts
            };
            if state
                .fail_read_attempts
                .get(&key)
                .is_some_and(|attempts| attempts.contains(&attempt))
            {
                return Err(TableCatalogStoreError::Internal(format!(
                    "injected read failure for {object} attempt {attempt}"
                )));
            }
            let pause = state
                .pause_before_read_attempts
                .get_mut(&key)
                .and_then(|attempts| attempts.remove(&attempt));
            (attempt, pause)
        };
        if let Some(pause) = pause_before {
            pause.started.notify_one();
            pause.release.notified().await;
        }
        let (result, pause) = {
            let mut state = self.state.lock().await;
            let etagless = state.etagless_objects.contains(&key);
            let result = state.objects.get(&key).map(|record| TableCatalogObject {
                body_revision: record.body_revision,
                data: record.data.clone(),
                etag: (!etagless).then(|| record.etag.clone()),
                mod_time: record.mod_time,
            });
            state.read_bytes += result.as_ref().map_or(0, |object| object.data.len());
            let pause = state
                .pause_read_attempts
                .get_mut(&key)
                .and_then(|attempts| attempts.remove(&attempt));
            (result, pause)
        };
        if let Some(pause) = pause {
            pause.started.notify_one();
            pause.release.notified().await;
        }
        Ok(result)
    }

    async fn read_object_unlocked(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<Option<TableCatalogObject>> {
        let mut backend = self.clone();
        backend.reject_reads_while_write_locked = false;
        backend.serialize_object_reads = false;
        backend.read_object(bucket, object).await
    }

    async fn read_object_limited(
        &self,
        bucket: &str,
        object: &str,
        max_size: usize,
    ) -> TableCatalogStoreResult<Option<TableCatalogObject>> {
        self.state
            .lock()
            .await
            .read_limits
            .push(((bucket.to_string(), object.to_string()), max_size));
        let result = self.read_object(bucket, object).await?;
        if result.as_ref().is_some_and(|object| object.data.len() > max_size) {
            return Err(TableCatalogStoreError::Invalid(format!(
                "catalog object {bucket}/{object} exceeds the maximum size of {max_size} bytes"
            )));
        }
        Ok(result)
    }

    async fn object_metadata(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<Option<TableCatalogObjectMetadata>> {
        let pause = self
            .state
            .lock()
            .await
            .pause_metadata
            .remove(&(bucket.to_string(), object.to_string()));
        if let Some(pause) = pause {
            pause.started.notify_one();
            pause.release.notified().await;
        }
        let mut state = self.state.lock().await;
        state.metadata_calls += 1;
        let key = (bucket.to_string(), object.to_string());
        let etagless = state.etagless_objects.contains(&key);
        let metadata = state.objects.get(&key).map(|record| TableCatalogObjectMetadata {
            body_revision: record.body_revision,
            etag: (!etagless).then(|| record.etag.clone()),
            mod_time: record.mod_time,
            size: record.data.len() as u64,
        });
        drop(state);
        Ok(metadata)
    }

    async fn object_metadata_unlocked(
        &self,
        bucket: &str,
        object: &str,
    ) -> TableCatalogStoreResult<Option<TableCatalogObjectMetadata>> {
        // Match the ECStore stat path while publication already holds the object lock.
        self.object_metadata(bucket, object).await
    }

    async fn object_exists(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<bool> {
        let state = self.state.lock().await;
        Ok(state.objects.contains_key(&(bucket.to_string(), object.to_string())))
    }

    async fn put_object(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: TableCatalogPutPrecondition,
    ) -> TableCatalogStoreResult<()> {
        self.put_object_with_fence(bucket, object, data, precondition, None).await
    }

    async fn put_object_fenced(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: TableCatalogPutPrecondition,
        fence: &TableCatalogObjectMutationFence,
    ) -> TableCatalogStoreResult<()> {
        self.put_object_with_fence(bucket, object, data, precondition, Some(fence))
            .await
    }

    async fn delete_object(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<()> {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let attempt = {
            let attempts = state.delete_attempts.entry(key.clone()).or_default();
            *attempts += 1;
            *attempts
        };
        if state
            .fail_delete_attempts
            .get(&key)
            .is_some_and(|attempts| attempts.contains(&attempt))
        {
            return Err(TableCatalogStoreError::Internal(format!(
                "injected delete failure for {object} attempt {attempt}"
            )));
        }
        state.objects.remove(&key);
        if state
            .fail_after_delete_attempts
            .get(&key)
            .is_some_and(|attempts| attempts.contains(&attempt))
        {
            return Err(TableCatalogStoreError::Internal(format!(
                "injected post-commit delete failure for {object} attempt {attempt}"
            )));
        }
        Ok(())
    }

    async fn delete_object_if_match(&self, bucket: &str, object: &str, expected_etag: &str) -> TableCatalogStoreResult<()> {
        self.delete_object_if_match_with_fence(bucket, object, expected_etag, None)
            .await
    }

    async fn delete_object_if_match_fenced(
        &self,
        bucket: &str,
        object: &str,
        expected_etag: &str,
        fence: &TableCatalogObjectMutationFence,
    ) -> TableCatalogStoreResult<()> {
        self.delete_object_if_match_with_fence(bucket, object, expected_etag, Some(fence))
            .await
    }

    async fn delete_object_if_match_fenced_for_incarnation(
        &self,
        bucket: &str,
        object: &str,
        expected_etag: &str,
        _expected_incarnation_id: Uuid,
        fence: &TableCatalogObjectMutationFence,
    ) -> TableCatalogStoreResult<()> {
        self.delete_object_if_match_fenced(bucket, object, expected_etag, fence).await
    }

    async fn list_objects(&self, bucket: &str, prefix: &str) -> TableCatalogStoreResult<Vec<String>> {
        let mut state = self.state.lock().await;
        state.list_calls += 1;
        Ok(state
            .objects
            .keys()
            .filter(|(entry_bucket, object)| entry_bucket == bucket && object.starts_with(prefix))
            .map(|(_, object)| object.clone())
            .collect())
    }

    async fn list_objects_page(
        &self,
        bucket: &str,
        prefix: &str,
        start_after: Option<&str>,
        limit: NonZeroUsize,
    ) -> TableCatalogStoreResult<TableCatalogObjectListPage> {
        if let Some(page) = self.overridden_list_page(bucket, prefix).await {
            return Ok(page);
        }
        let mut objects = self.list_objects(bucket, prefix).await?;
        objects.sort();
        if let Some(start_after) = start_after {
            objects.retain(|object| object.as_str() > start_after);
        }
        let is_truncated = objects.len() > limit.get();
        objects.truncate(limit.get());
        Ok(TableCatalogObjectListPage { objects, is_truncated })
    }

    async fn list_table_entry_objects_page(
        &self,
        bucket: &str,
        prefix: &str,
        start_after: Option<&str>,
        limit: NonZeroUsize,
    ) -> TableCatalogStoreResult<TableCatalogObjectListPage> {
        if let Some(page) = self.overridden_list_page(bucket, prefix).await {
            return Ok(page);
        }
        // This in-memory backend has no erasure replicas. Production selects
        // candidates before metadata I/O and then proves each key at read quorum.
        let mut inventory = self.list_objects_for_cleanup(bucket, prefix).await?;
        inventory.retain(|object| object.key.rsplit('/').next() == Some(TABLE_ENTRY_FILE));
        if inventory
            .iter()
            .any(|object| object.version_id.is_some() || object.delete_marker)
        {
            return Err(TableCatalogStoreError::Unavailable("versioned table ownership entry".to_string()));
        }
        let mut objects = inventory.into_iter().map(|object| object.key).collect::<Vec<_>>();
        objects.sort();
        objects.retain(|object| start_after.is_none_or(|after| object.as_str() > after));
        let is_truncated = objects.len() >= limit.get();
        objects.truncate(limit.get());
        Ok(TableCatalogObjectListPage { objects, is_truncated })
    }

    async fn list_objects_for_cleanup(
        &self,
        bucket: &str,
        prefix: &str,
    ) -> TableCatalogStoreResult<Vec<TableCatalogCleanupObject>> {
        let mut state = self.state.lock().await;
        state.list_calls += 1;
        if state.failed_inventory_prefixes.contains(prefix) {
            return Err(TableCatalogStoreError::Unavailable(
                "injected authoritative inventory failure".to_string(),
            ));
        }
        if let Some(objects) = state.inventory_overrides.get(prefix) {
            return Ok(objects.clone());
        }
        Ok(state
            .objects
            .iter()
            .filter(|((entry_bucket, object), _)| entry_bucket == bucket && object.starts_with(prefix))
            .map(|(key, record)| TableCatalogCleanupObject {
                key: key.1.clone(),
                version_id: None,
                etag: (!state.etagless_objects.contains(key)).then(|| record.etag.clone()),
                delete_marker: false,
            })
            .collect())
    }

    async fn list_catalog_objects_page(
        &self,
        bucket: &str,
        prefix: &str,
        start_after: Option<&str>,
        limit: NonZeroUsize,
    ) -> TableCatalogStoreResult<TableCatalogCleanupPage> {
        // Only this in-memory fixture materializes the complete inventory.
        // The production adapter uses a bounded authoritative storage page.
        let mut objects = self.list_objects_for_cleanup(bucket, prefix).await?;
        objects.sort_by(|left, right| left.key.cmp(&right.key));
        objects.retain(|object| start_after.is_none_or(|after| object.key.as_str() > after));
        // Production stops on a full page without consuming lookahead. Only
        // a subsequent shorter (possibly empty) page proves EOF.
        let is_truncated = objects.len() >= limit.get();
        objects.truncate(limit.get());
        Ok(TableCatalogCleanupPage { objects, is_truncated })
    }

    async fn ensure_no_multipart_uploads(&self, _bucket: &str) -> TableCatalogStoreResult<()> {
        Ok(())
    }

    async fn acquire_write_lock(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<TableCatalogLockGuard> {
        self.lock_attempts.lock().await.push((bucket.to_string(), object.to_string()));
        {
            let mut state = self.state.lock().await;
            *state
                .write_lock_acquisitions
                .entry((bucket.to_string(), object.to_string()))
                .or_default() += 1;
        }
        let injected_error = {
            let mut failure = self.fail_write_lock_path.lock().await;
            if failure.as_ref().is_some_and(|(path, _)| path == object) {
                failure.take().map(|(_, error)| error)
            } else {
                None
            }
        };
        if let Some(error) = injected_error {
            return Err(error);
        }
        let lock = {
            let mut locks = self.locks.lock().await;
            locks
                .entry((bucket.to_string(), object.to_string()))
                .or_insert_with(|| std::sync::Arc::new(tokio::sync::RwLock::new(())))
                .clone()
        };
        Ok(TableCatalogLockGuard::stable(lock.write_owned().await))
    }

    async fn acquire_read_lock(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<TableCatalogLockGuard> {
        // The admin fake implemented only acquire_write_lock, so the trait's
        // default read->write delegation made read acquisitions observable in
        // lock_attempts as well; keep that (backlog#1837 PR2).
        self.lock_attempts.lock().await.push((bucket.to_string(), object.to_string()));
        {
            let mut state = self.state.lock().await;
            *state
                .read_lock_acquisitions
                .entry((bucket.to_string(), object.to_string()))
                .or_default() += 1;
        }
        let lock = {
            let mut locks = self.locks.lock().await;
            locks
                .entry((bucket.to_string(), object.to_string()))
                .or_insert_with(|| std::sync::Arc::new(tokio::sync::RwLock::new(())))
                .clone()
        };
        Ok(TableCatalogLockGuard::stable(lock.read_owned().await))
    }
}

fn content_etag(data: &[u8]) -> String {
    use sha2::Digest;
    hex_simd::encode_to_string(sha2::Sha256::digest(data), hex_simd::AsciiCase::Lower)
}

/// Admin-handler-test conveniences carried over from the former
/// TestTableCatalogObjectBackend (backlog#1837 PR2): content-addressed etags
/// (sha256), direct record insertion, and lock observability.
impl TestCatalogObjectBackend {
    /// Fake with the admin fixtures' content-addressed etag semantics.
    pub(crate) fn content_addressed() -> Self {
        Self {
            content_addressed_etags: true,
            ..Self::default()
        }
    }

    pub(crate) async fn put_bytes(&self, bucket: &str, object: &str, data: Vec<u8>) {
        let etag = content_etag(&data);
        self.state.lock().await.objects.insert(
            (bucket.to_string(), object.to_string()),
            TestCatalogObjectRecord {
                body_revision: Some(Uuid::new_v4()),
                data,
                etag,
                mod_time: None,
            },
        );
    }

    pub(crate) async fn put_json(&self, bucket: &str, object: &str, value: serde_json::Value) {
        self.put_json_with_mod_time(bucket, object, value, None).await;
    }

    pub(crate) async fn put_gzip_json(&self, bucket: &str, object: &str, value: serde_json::Value) {
        use std::io::Write;

        let data = serde_json::to_vec(&value).expect("metadata JSON should serialize");
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(&data).expect("metadata JSON should compress");
        self.put_bytes(bucket, object, encoder.finish().expect("metadata gzip stream should finish"))
            .await;
    }

    pub(crate) async fn put_json_with_mod_time(
        &self,
        bucket: &str,
        object: &str,
        value: serde_json::Value,
        mod_time: Option<OffsetDateTime>,
    ) {
        let data = serde_json::to_vec(&value).expect("metadata JSON should serialize");
        let etag = content_etag(&data);
        self.state.lock().await.objects.insert(
            (bucket.to_string(), object.to_string()),
            TestCatalogObjectRecord {
                body_revision: Some(Uuid::new_v4()),
                data,
                etag,
                mod_time,
            },
        );
    }

    pub(crate) async fn write_lock_is_held(&self, bucket: &str, object: &str) -> bool {
        let lock = self
            .locks
            .lock()
            .await
            .get(&(bucket.to_string(), object.to_string()))
            .cloned();
        lock.is_some_and(|lock| lock.try_write_owned().is_err())
    }

    pub(crate) async fn wait_for_lock_attempts(&self, count: usize) {
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if self.lock_attempts.lock().await.len() >= count {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("lock acquisition attempts should be observable");
    }

    pub(crate) async fn fail_next_write_lock(&self, object: impl Into<String>, error: TableCatalogStoreError) {
        *self.fail_write_lock_path.lock().await = Some((object.into(), error));
    }
}

#[derive(Clone, Default)]
pub(crate) struct TestCatalogPublishPause {
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

impl TestCatalogPublishPause {
    pub(crate) async fn wait_started(&self) {
        self.started.notified().await;
    }

    pub(crate) fn release(&self) {
        self.release.notify_one();
    }
}

// --- TableCatalogStore test doubles (backlog#1837 PR3) ---
//
// Two deliberately different shapes, per the issue's ruling: NoopTableCatalogStore
// is a pure stub whose methods answer "nothing here", used where a store must
// exist but never matter; TestTableCatalogStore is a stateful fake with commit
// pauses and failure injection. Both live here so a TableCatalogStore trait
// change is one file to update instead of two.

pub(crate) struct NoopTableCatalogStore;

#[async_trait::async_trait]
impl TableCatalogStore for NoopTableCatalogStore {
    async fn commit_prepared(&self, prepared: PreparedCatalogCommit) -> TableCatalogStoreResult<TableCommitResult> {
        self.commit_table(prepared.legacy_request()?).await
    }
    async fn commit_prepared_with_publication(
        &self,
        prepared: PreparedCatalogCommit,
        publication: &(dyn TableCommitPublication + Sync),
    ) -> TableCatalogStoreResult<TableCommitResult> {
        self.commit_table_with_publication(prepared.legacy_request()?, publication)
            .await
    }

    async fn get_table_bucket(&self, _table_bucket: &str) -> TableCatalogStoreResult<Option<TableBucketEntry>> {
        Ok(None)
    }

    async fn put_table_bucket(&self, _entry: TableBucketEntry) -> TableCatalogStoreResult<()> {
        Ok(())
    }

    async fn create_namespace(&self, _entry: NamespaceEntry) -> TableCatalogStoreResult<()> {
        Ok(())
    }

    async fn list_namespaces(&self, _table_bucket: &str) -> TableCatalogStoreResult<Vec<NamespaceEntry>> {
        Ok(Vec::new())
    }

    async fn get_namespace(&self, _table_bucket: &str, _namespace: &str) -> TableCatalogStoreResult<Option<NamespaceEntry>> {
        Ok(None)
    }

    async fn drop_namespace(&self, _table_bucket: &str, _namespace: &str) -> TableCatalogStoreResult<()> {
        Ok(())
    }

    async fn create_table(&self, _entry: TableEntry) -> TableCatalogStoreResult<()> {
        Ok(())
    }

    async fn register_table(&self, _entry: TableEntry) -> TableCatalogStoreResult<()> {
        Ok(())
    }

    async fn register_table_with_publication(
        &self,
        entry: TableEntry,
        publication: &(dyn TableCommitPublication + Sync),
    ) -> TableCatalogStoreResult<()> {
        publication.begin_table_bucket(&entry.table_bucket).await?;
        if !publication.holds_table_bucket(&entry.table_bucket) {
            return Err(TableCatalogStoreError::Internal(
                "table registration requires a table-bucket publication fence".to_string(),
            ));
        }
        let _publication_completion = TableCommitPublicationCompletion::new(publication);
        publication
            .prepare(&entry.table_bucket, &entry.namespace, &entry.table)
            .await?;
        if !publication.holds_table(&entry.table_bucket, &entry.namespace, &entry.table) {
            return Err(TableCatalogStoreError::Internal(
                "table registration requires a table publication fence".to_string(),
            ));
        }
        self.register_table(entry).await
    }

    async fn list_tables(&self, _table_bucket: &str, _namespace: &str) -> TableCatalogStoreResult<Vec<TableEntry>> {
        Ok(Vec::new())
    }

    async fn list_all_tables(&self, _table_bucket: &str) -> TableCatalogStoreResult<Vec<TableEntry>> {
        Ok(Vec::new())
    }

    async fn load_table(
        &self,
        _table_bucket: &str,
        _namespace: &str,
        _table: &str,
    ) -> TableCatalogStoreResult<Option<TableEntry>> {
        Ok(None)
    }

    async fn drop_table(&self, _table_bucket: &str, _namespace: &str, _table: &str) -> TableCatalogStoreResult<()> {
        Ok(())
    }

    async fn create_view(&self, _entry: ViewEntry) -> TableCatalogStoreResult<()> {
        Ok(())
    }

    async fn list_views(&self, _table_bucket: &str, _namespace: &str) -> TableCatalogStoreResult<Vec<ViewEntry>> {
        Ok(Vec::new())
    }

    async fn load_view(&self, _table_bucket: &str, _namespace: &str, _view: &str) -> TableCatalogStoreResult<Option<ViewEntry>> {
        Ok(None)
    }

    async fn drop_view(&self, _table_bucket: &str, _namespace: &str, _view: &str) -> TableCatalogStoreResult<()> {
        Ok(())
    }

    async fn get_commit_by_id(
        &self,
        _table_bucket: &str,
        _table_id: &str,
        _commit_id: &str,
    ) -> TableCatalogStoreResult<Option<CommitLogEntry>> {
        Ok(None)
    }

    async fn get_commit_by_idempotency_key(
        &self,
        _table_bucket: &str,
        _table_id: &str,
        _idempotency_key: &str,
    ) -> TableCatalogStoreResult<Option<CommitLogEntry>> {
        Ok(None)
    }

    async fn acquire_rest_idempotency_lease(
        &self,
        table_bucket: &str,
        principal_scope: &str,
        idempotency_key: &str,
        _now_unix_secs: i64,
    ) -> TableCatalogStoreResult<RestIdempotencyLease> {
        if table_bucket.is_empty() {
            return Err(TableCatalogStoreError::Invalid(
                "REST idempotency table_bucket must not be empty".to_string(),
            ));
        }
        crate::table_catalog::validate_rest_idempotency_principal_scope(principal_scope)?;
        let idempotency_key = parse_iceberg_rest_idempotency_key(idempotency_key)?;
        Ok(RestIdempotencyLease {
            table_bucket: table_bucket.to_string(),
            principal_scope: principal_scope.to_string(),
            idempotency_key,
            existing_receipt: None,
            write_precondition: RestIdempotencyWritePrecondition::IfAbsent,
            lock_guard: TableCatalogLockGuard::stable(()),
        })
    }

    async fn finalize_rest_idempotency_receipt(
        &self,
        lease: RestIdempotencyLease,
        receipt: RestMutationIdempotencyReceipt,
    ) -> TableCatalogStoreResult<()> {
        if receipt.table_bucket != lease.table_bucket
            || receipt.principal_scope != lease.principal_scope
            || receipt.idempotency_key != lease.idempotency_key
        {
            return Err(TableCatalogStoreError::Invalid(
                "REST idempotency receipt identity does not match acquired lease".to_string(),
            ));
        }
        receipt.validate()
    }
}

type TestRestIdempotencyKey = (String, String, String);
type TestRestIdempotencyLockMap = BTreeMap<TestRestIdempotencyKey, Arc<tokio::sync::Mutex<()>>>;
type TestRestIdempotencyReceiptMap = BTreeMap<TestRestIdempotencyKey, crate::table_catalog::RestMutationIdempotencyReceipt>;

#[derive(Default)]
pub(crate) struct TestTableCatalogStore {
    pub(crate) table_buckets: tokio::sync::Mutex<Vec<crate::table_catalog::TableBucketEntry>>,
    pub(crate) namespaces: tokio::sync::Mutex<Vec<crate::table_catalog::NamespaceEntry>>,
    pub(crate) tables: tokio::sync::Mutex<Vec<crate::table_catalog::TableEntry>>,
    pub(crate) views: tokio::sync::Mutex<Vec<crate::table_catalog::ViewEntry>>,
    pub(crate) commits: tokio::sync::Mutex<Vec<crate::table_catalog::CommitLogEntry>>,
    pub(crate) rest_idempotency_locks: tokio::sync::Mutex<TestRestIdempotencyLockMap>,
    pub(crate) rest_idempotency_receipts: tokio::sync::Mutex<TestRestIdempotencyReceiptMap>,
    pub(crate) fail_put_table_bucket: tokio::sync::Mutex<bool>,
    pub(crate) register_table_pause: Option<TestCatalogPublishPause>,
    pub(crate) commit_table_pause: Option<TestCatalogPublishPause>,
    pub(crate) create_view_pause: Option<TestCatalogPublishPause>,
    pub(crate) replace_view_pause: Option<TestCatalogPublishPause>,
}

#[async_trait::async_trait]
impl crate::table_catalog::TableCatalogStore for TestTableCatalogStore {
    async fn commit_prepared(&self, prepared: PreparedCatalogCommit) -> TableCatalogStoreResult<TableCommitResult> {
        self.commit_table(prepared.legacy_request()?).await
    }
    async fn commit_prepared_with_publication(
        &self,
        prepared: PreparedCatalogCommit,
        publication: &(dyn TableCommitPublication + Sync),
    ) -> TableCatalogStoreResult<TableCommitResult> {
        self.commit_table_with_publication(prepared.legacy_request()?, publication)
            .await
    }

    async fn ensure_table_bucket(&self, entry: TableBucketEntry) -> TableCatalogStoreResult<()> {
        if self.get_table_bucket(&entry.table_bucket).await?.is_some() {
            return Ok(());
        }
        self.put_table_bucket(entry).await
    }

    async fn get_table_bucket(
        &self,
        table_bucket: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableBucketEntry>> {
        Ok(self
            .table_buckets
            .lock()
            .await
            .iter()
            .find(|entry| entry.table_bucket == table_bucket)
            .cloned())
    }

    async fn put_table_bucket(
        &self,
        entry: crate::table_catalog::TableBucketEntry,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let mut fail_put_table_bucket = self.fail_put_table_bucket.lock().await;
        if *fail_put_table_bucket {
            *fail_put_table_bucket = false;
            return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                "injected table bucket write failure".to_string(),
            ));
        }
        drop(fail_put_table_bucket);

        let mut table_buckets = self.table_buckets.lock().await;
        table_buckets.retain(|existing| existing.table_bucket != entry.table_bucket);
        table_buckets.push(entry);
        Ok(())
    }

    async fn create_namespace(
        &self,
        entry: crate::table_catalog::NamespaceEntry,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        if self.get_table_bucket(&entry.table_bucket).await?.is_none() {
            return Err(crate::table_catalog::TableCatalogStoreError::NotFound(format!(
                "table bucket {}",
                entry.table_bucket
            )));
        }
        self.namespaces.lock().await.push(entry);
        Ok(())
    }

    async fn list_namespaces(
        &self,
        table_bucket: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Vec<crate::table_catalog::NamespaceEntry>> {
        Ok(self
            .namespaces
            .lock()
            .await
            .iter()
            .filter(|entry| entry.table_bucket == table_bucket)
            .cloned()
            .collect())
    }

    async fn get_namespace(
        &self,
        table_bucket: &str,
        namespace: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::NamespaceEntry>> {
        Ok(self
            .namespaces
            .lock()
            .await
            .iter()
            .find(|entry| entry.table_bucket == table_bucket && entry.namespace == namespace)
            .cloned())
    }

    async fn update_namespace_properties(
        &self,
        table_bucket: &str,
        namespace: &str,
        update: crate::table_catalog::NamespacePropertiesUpdate,
    ) -> crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::NamespacePropertiesUpdateResult> {
        let mut namespaces = self.namespaces.lock().await;
        let entry = namespaces
            .iter_mut()
            .find(|entry| entry.table_bucket == table_bucket && entry.namespace == namespace)
            .ok_or_else(|| {
                crate::table_catalog::TableCatalogStoreError::NotFound(format!("namespace {table_bucket}/{namespace}"))
            })?;
        Ok(update.apply_to(entry))
    }

    async fn drop_namespace(&self, table_bucket: &str, namespace: &str) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.namespaces
            .lock()
            .await
            .retain(|entry| !(entry.table_bucket == table_bucket && entry.namespace == namespace));
        Ok(())
    }

    async fn create_table(&self, entry: crate::table_catalog::TableEntry) -> crate::table_catalog::TableCatalogStoreResult<()> {
        if self.get_table_bucket(&entry.table_bucket).await?.is_none() {
            return Err(crate::table_catalog::TableCatalogStoreError::NotFound(format!(
                "table bucket {}",
                entry.table_bucket
            )));
        }
        if self.get_namespace(&entry.table_bucket, &entry.namespace).await?.is_none() {
            return Err(crate::table_catalog::TableCatalogStoreError::NotFound(format!(
                "namespace {}/{}",
                entry.table_bucket, entry.namespace
            )));
        }
        self.tables.lock().await.push(entry);
        Ok(())
    }

    async fn register_table(&self, entry: crate::table_catalog::TableEntry) -> crate::table_catalog::TableCatalogStoreResult<()> {
        if self.get_table_bucket(&entry.table_bucket).await?.is_none() {
            return Err(crate::table_catalog::TableCatalogStoreError::NotFound(format!(
                "table bucket {}",
                entry.table_bucket
            )));
        }
        if self.get_namespace(&entry.table_bucket, &entry.namespace).await?.is_none() {
            return Err(crate::table_catalog::TableCatalogStoreError::NotFound(format!(
                "namespace {}/{}",
                entry.table_bucket, entry.namespace
            )));
        }
        if let Some(pause) = &self.register_table_pause {
            pause.started.notify_one();
            pause.release.notified().await;
        }
        self.tables.lock().await.push(entry);
        Ok(())
    }

    async fn register_table_with_publication(
        &self,
        entry: crate::table_catalog::TableEntry,
        publication: &(dyn crate::table_catalog::TableCommitPublication + Sync),
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        publication.begin_table_bucket(&entry.table_bucket).await?;
        if !publication.holds_table_bucket(&entry.table_bucket) {
            return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                "table registration requires a table-bucket publication fence".to_string(),
            ));
        }
        let _publication_completion = crate::table_catalog::TableCommitPublicationCompletion::new(publication);
        publication
            .prepare(&entry.table_bucket, &entry.namespace, &entry.table)
            .await?;
        if !publication.holds_table(&entry.table_bucket, &entry.namespace, &entry.table) {
            return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                "table registration requires a table publication fence".to_string(),
            ));
        }
        self.register_table(entry).await
    }

    async fn list_tables(
        &self,
        table_bucket: &str,
        namespace: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Vec<crate::table_catalog::TableEntry>> {
        Ok(self
            .tables
            .lock()
            .await
            .iter()
            .filter(|entry| entry.table_bucket == table_bucket && entry.namespace == namespace)
            .cloned()
            .collect())
    }

    async fn list_all_tables(
        &self,
        table_bucket: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Vec<crate::table_catalog::TableEntry>> {
        Ok(self
            .tables
            .lock()
            .await
            .iter()
            .filter(|entry| entry.table_bucket == table_bucket)
            .cloned()
            .collect())
    }

    async fn load_table(
        &self,
        table_bucket: &str,
        namespace: &str,
        table: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableEntry>> {
        Ok(self
            .tables
            .lock()
            .await
            .iter()
            .find(|entry| entry.table_bucket == table_bucket && entry.namespace == namespace && entry.table == table)
            .cloned())
    }

    async fn drop_table(
        &self,
        table_bucket: &str,
        namespace: &str,
        table: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.tables
            .lock()
            .await
            .retain(|entry| !(entry.table_bucket == table_bucket && entry.namespace == namespace && entry.table == table));
        Ok(())
    }

    async fn create_view(&self, entry: crate::table_catalog::ViewEntry) -> crate::table_catalog::TableCatalogStoreResult<()> {
        if self.get_table_bucket(&entry.table_bucket).await?.is_none() {
            return Err(crate::table_catalog::TableCatalogStoreError::NotFound(format!(
                "table bucket {}",
                entry.table_bucket
            )));
        }
        if self.get_namespace(&entry.table_bucket, &entry.namespace).await?.is_none() {
            return Err(crate::table_catalog::TableCatalogStoreError::NotFound(format!(
                "namespace {}/{}",
                entry.table_bucket, entry.namespace
            )));
        }
        if let Some(pause) = &self.create_view_pause {
            pause.started.notify_one();
            pause.release.notified().await;
        }
        self.views.lock().await.push(entry);
        Ok(())
    }

    async fn list_views(
        &self,
        table_bucket: &str,
        namespace: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Vec<crate::table_catalog::ViewEntry>> {
        Ok(self
            .views
            .lock()
            .await
            .iter()
            .filter(|entry| entry.table_bucket == table_bucket && entry.namespace == namespace)
            .cloned()
            .collect())
    }

    async fn load_view(
        &self,
        table_bucket: &str,
        namespace: &str,
        view: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::ViewEntry>> {
        Ok(self
            .views
            .lock()
            .await
            .iter()
            .find(|entry| entry.table_bucket == table_bucket && entry.namespace == namespace && entry.view == view)
            .cloned())
    }

    async fn drop_view(
        &self,
        table_bucket: &str,
        namespace: &str,
        view: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.views
            .lock()
            .await
            .retain(|entry| !(entry.table_bucket == table_bucket && entry.namespace == namespace && entry.view == view));
        Ok(())
    }

    async fn get_commit_by_id(
        &self,
        _table_bucket: &str,
        _table_id: &str,
        _commit_id: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::CommitLogEntry>> {
        Ok(None)
    }

    async fn get_commit_by_idempotency_key(
        &self,
        _table_bucket: &str,
        _table_id: &str,
        _idempotency_key: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::CommitLogEntry>> {
        Ok(None)
    }

    async fn acquire_rest_idempotency_lease(
        &self,
        table_bucket: &str,
        principal_scope: &str,
        idempotency_key: &str,
        now_unix_secs: i64,
    ) -> crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::RestIdempotencyLease> {
        if table_bucket.is_empty() {
            return Err(crate::table_catalog::TableCatalogStoreError::Invalid(
                "REST idempotency table_bucket must not be empty".to_string(),
            ));
        }
        crate::table_catalog::validate_rest_idempotency_principal_scope(principal_scope)?;
        let idempotency_key = crate::table_catalog::parse_iceberg_rest_idempotency_key(idempotency_key)?;
        let slot_key = (table_bucket.to_string(), principal_scope.to_string(), idempotency_key.clone());
        let per_key_mutex = {
            let mut locks = self.rest_idempotency_locks.lock().await;
            Arc::clone(
                locks
                    .entry(slot_key.clone())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
            )
        };
        let key_guard = per_key_mutex.lock_owned().await;
        let receipts = self.rest_idempotency_receipts.lock().await;
        match receipts.get(&slot_key) {
            None => Ok(crate::table_catalog::RestIdempotencyLease {
                table_bucket: table_bucket.to_string(),
                principal_scope: principal_scope.to_string(),
                idempotency_key,
                existing_receipt: None,
                write_precondition: crate::table_catalog::RestIdempotencyWritePrecondition::IfAbsent,
                lock_guard: crate::table_catalog::TableCatalogLockGuard::stable(key_guard),
            }),
            Some(receipt) => {
                receipt.validate()?;
                let existing_receipt = receipt.is_active_at(now_unix_secs).then(|| receipt.clone());
                Ok(crate::table_catalog::RestIdempotencyLease {
                    table_bucket: table_bucket.to_string(),
                    principal_scope: principal_scope.to_string(),
                    idempotency_key,
                    existing_receipt,
                    write_precondition: crate::table_catalog::RestIdempotencyWritePrecondition::Overwrite { etag: None },
                    lock_guard: crate::table_catalog::TableCatalogLockGuard::stable(key_guard),
                })
            }
        }
    }

    async fn finalize_rest_idempotency_receipt(
        &self,
        lease: crate::table_catalog::RestIdempotencyLease,
        receipt: crate::table_catalog::RestMutationIdempotencyReceipt,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        if receipt.table_bucket != lease.table_bucket
            || receipt.principal_scope != lease.principal_scope
            || receipt.idempotency_key != lease.idempotency_key
        {
            return Err(crate::table_catalog::TableCatalogStoreError::Invalid(
                "REST idempotency receipt identity does not match acquired lease".to_string(),
            ));
        }
        receipt.validate()?;
        self.rest_idempotency_receipts.lock().await.insert(
            (
                receipt.table_bucket.clone(),
                receipt.principal_scope.clone(),
                receipt.idempotency_key.clone(),
            ),
            receipt,
        );
        drop(lease);
        Ok(())
    }

    async fn reap_expired_rest_idempotency_receipts(
        &self,
        table_bucket: &str,
        now_unix_secs: i64,
        max_delete: usize,
    ) -> crate::table_catalog::TableCatalogStoreResult<usize> {
        if max_delete == 0 {
            return Ok(0);
        }
        let mut receipts = self.rest_idempotency_receipts.lock().await;
        let expired_keys = receipts
            .iter()
            .filter(|((bucket, _, _), receipt)| bucket == table_bucket && !receipt.is_active_at(now_unix_secs))
            .take(max_delete)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        for key in &expired_keys {
            receipts.remove(key);
        }
        Ok(expired_keys.len())
    }

    async fn purge_rest_idempotency_receipts(&self, table_bucket: &str) -> crate::table_catalog::TableCatalogStoreResult<usize> {
        let mut receipts = self.rest_idempotency_receipts.lock().await;
        let matching_keys = receipts
            .keys()
            .filter(|(bucket, _, _)| bucket == table_bucket)
            .cloned()
            .collect::<Vec<_>>();
        for key in &matching_keys {
            receipts.remove(key);
        }
        Ok(matching_keys.len())
    }
}

#[async_trait::async_trait]
impl IcebergCatalogCommit for NoopTableCatalogStore {
    async fn commit_table(&self, request: TableCommitRequest) -> TableCatalogStoreResult<TableCommitResult> {
        let table = TableEntry {
            vector_maintenance_binding: None,
            vector_index_definition: None,
            vector_head_binding: None,
            version: TABLE_CATALOG_ENTRY_VERSION,
            table_bucket: request.table_bucket,
            namespace: request.namespace,
            table: request.table,
            table_id: "table-id".to_string(),
            table_uuid: "table-uuid".to_string(),
            format: "ICEBERG".to_string(),
            format_version: 2,
            warehouse_location: "s3://analytics/tables/table-id".to_string(),
            metadata_location: request.new_metadata_location.clone(),
            version_token: "token-v2".to_string(),
            generation: 2,
            state: TableCatalogEntryState::Active,
            properties: BTreeMap::new(),
            created_at: None,
            updated_at: None,
        };
        let commit_log = CommitLogEntry {
            vector_resource_mutation: None,
            vector_commit_binding: None,
            version: TABLE_CATALOG_ENTRY_VERSION,
            commit_id: request.commit_id,
            idempotency_key: request.idempotency_key,
            table_id: table.table_id.clone(),
            operation: request.operation,
            expected_version_token: request.expected_version_token,
            new_version_token: table.version_token.clone(),
            previous_metadata_location: request.expected_metadata_location,
            new_metadata_location: table.metadata_location.clone(),
            requirements: request.requirements,
            status: CommitLogStatus::Committed,
            writer: request.writer,
            created_at: None,
            updated_at: None,
        };

        Ok(TableCommitResult { table, commit_log })
    }
    async fn commit_table_with_publication(
        &self,
        request: TableCommitRequest,
        publication: &(dyn TableCommitPublication + Sync),
    ) -> TableCatalogStoreResult<TableCommitResult> {
        publication
            .prepare(&request.table_bucket, &request.namespace, &request.table)
            .await?;
        if !publication.holds_table(&request.table_bucket, &request.namespace, &request.table) {
            return Err(TableCatalogStoreError::Internal(
                "table commit requires a table publication fence".to_string(),
            ));
        }
        let _publication_completion = TableCommitPublicationCompletion::new(publication);
        self.commit_table(request).await
    }
    async fn commit_table_with_validated_graph(
        &self,
        _request: TableCommitRequest,
        _graph: ValidatedIcebergSnapshotGraph,
        _publication: &(dyn IcebergGraphPublication + Sync),
    ) -> TableCatalogStoreResult<TableCommitResult> {
        Err(TableCatalogStoreError::Unsupported(
            "noop catalog does not publish validated graphs".into(),
        ))
    }
    async fn replace_view(&self, request: ViewCommitRequest) -> TableCatalogStoreResult<ViewCommitResult> {
        Ok(ViewCommitResult {
            view: ViewEntry {
                version: TABLE_CATALOG_ENTRY_VERSION,
                table_bucket: request.table_bucket,
                namespace: request.namespace,
                view: request.view,
                view_id: "view-id".to_string(),
                view_uuid: "view-uuid".to_string(),
                format: "ICEBERG_VIEW".to_string(),
                format_version: 1,
                warehouse_location: "s3://analytics/views/view-id".to_string(),
                metadata_location: request.new_metadata_location,
                version_token: "token-v2".to_string(),
                generation: 2,
                state: TableCatalogEntryState::Active,
                properties: BTreeMap::new(),
                created_at: None,
                updated_at: None,
            },
        })
    }
}

#[async_trait::async_trait]
impl IcebergCatalogCommit for TestTableCatalogStore {
    async fn commit_table(
        &self,
        request: crate::table_catalog::TableCommitRequest,
    ) -> crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::TableCommitResult> {
        let mut tables = self.tables.lock().await;
        let Some(index) = tables.iter().position(|entry| {
            entry.table_bucket == request.table_bucket && entry.namespace == request.namespace && entry.table == request.table
        }) else {
            return Err(crate::table_catalog::TableCatalogStoreError::NotFound(format!(
                "table {}/{}/{}",
                request.table_bucket, request.namespace, request.table
            )));
        };

        let current = tables[index].clone();
        if current.version_token != request.expected_version_token {
            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(
                "current table version token does not match expected token".to_string(),
            ));
        }
        if current.metadata_location != request.expected_metadata_location {
            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(
                "current table metadata location does not match expected location".to_string(),
            ));
        }
        if let Some(pause) = &self.commit_table_pause {
            pause.started.notify_one();
            pause.release.notified().await;
        }

        let mut next = current.clone();
        next.metadata_location = request.new_metadata_location.clone();
        next.version_token = "token-committed".to_string();
        next.generation = next.generation.saturating_add(1);
        tables[index] = next.clone();
        drop(tables);

        let commit_log = crate::table_catalog::CommitLogEntry {
            vector_resource_mutation: None,
            vector_commit_binding: None,
            version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
            commit_id: request.commit_id,
            idempotency_key: request.idempotency_key,
            table_id: current.table_id,
            operation: request.operation,
            expected_version_token: request.expected_version_token,
            new_version_token: next.version_token.clone(),
            previous_metadata_location: request.expected_metadata_location,
            new_metadata_location: request.new_metadata_location,
            requirements: request.requirements,
            status: crate::table_catalog::CommitLogStatus::Committed,
            writer: request.writer,
            created_at: None,
            updated_at: None,
        };
        self.commits.lock().await.push(commit_log.clone());

        Ok(crate::table_catalog::TableCommitResult { table: next, commit_log })
    }
    async fn commit_table_with_publication(
        &self,
        request: crate::table_catalog::TableCommitRequest,
        publication: &(dyn crate::table_catalog::TableCommitPublication + Sync),
    ) -> crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::TableCommitResult> {
        publication
            .prepare(&request.table_bucket, &request.namespace, &request.table)
            .await?;
        if !publication.holds_table(&request.table_bucket, &request.namespace, &request.table) {
            return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                "table commit requires a table publication fence".to_string(),
            ));
        }
        let _publication_completion = crate::table_catalog::TableCommitPublicationCompletion::new(publication);
        self.commit_table(request).await
    }
    async fn commit_table_with_validated_graph(
        &self,
        request: TableCommitRequest,
        graph: ValidatedIcebergSnapshotGraph,
        publication: &(dyn IcebergGraphPublication + Sync),
    ) -> TableCatalogStoreResult<TableCommitResult> {
        let _completion = TableCommitPublicationCompletion::new(publication);
        publication.begin_table_bucket(&request.table_bucket).await?;
        if !publication.holds_table_bucket(&request.table_bucket) {
            return Err(TableCatalogStoreError::Internal(
                "table commit requires a table-bucket publication fence".into(),
            ));
        }
        publication
            .prepare(&request.table_bucket, &request.namespace, &request.table)
            .await?;
        if !publication.holds_table(&request.table_bucket, &request.namespace, &request.table) {
            return Err(TableCatalogStoreError::Internal("table commit requires a table publication fence".into()));
        }
        let reader = publication.prepared_object_reader()?;
        let object = reader
            .read_object_limited(&request.table_bucket, &request.new_metadata_location, TABLE_METADATA_JSON_MAX_SIZE)
            .await?
            .ok_or_else(|| TableCatalogStoreError::NotFound("candidate metadata".into()))?;
        let candidate = decode_table_metadata_json(&request.new_metadata_location, &object.data)?;
        let base = if request.expected_metadata_location.is_empty() {
            None
        } else {
            let object = reader
                .read_object_limited(&request.table_bucket, &request.expected_metadata_location, TABLE_METADATA_JSON_MAX_SIZE)
                .await?
                .ok_or_else(|| TableCatalogStoreError::NotFound("base metadata".into()))?;
            Some(decode_table_metadata_json(&request.expected_metadata_location, &object.data)?)
        };
        let mut target = self
            .load_table(&request.table_bucket, &request.namespace, &request.table)
            .await?
            .ok_or_else(|| TableCatalogStoreError::NotFound("table".into()))?;
        if let Some(location) = candidate.get("location").and_then(serde_json::Value::as_str) {
            target.warehouse_location = location.to_owned();
        }
        graph.validate_test_commit(&target, base.as_ref(), &candidate, publication)?;
        self.commit_table(request).await
    }
    async fn replace_view(
        &self,
        request: crate::table_catalog::ViewCommitRequest,
    ) -> crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::ViewCommitResult> {
        let mut views = self.views.lock().await;
        let Some(index) = views.iter().position(|entry| {
            entry.table_bucket == request.table_bucket && entry.namespace == request.namespace && entry.view == request.view
        }) else {
            return Err(crate::table_catalog::TableCatalogStoreError::NotFound(format!(
                "view {}/{}/{}",
                request.table_bucket, request.namespace, request.view
            )));
        };
        let current = views[index].clone();
        if current.version_token != request.expected_version_token {
            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(
                "current view version token does not match expected token".to_string(),
            ));
        }
        if current.metadata_location != request.expected_metadata_location {
            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(
                "current view metadata location does not match expected location".to_string(),
            ));
        }
        if let Some(pause) = &self.replace_view_pause {
            pause.started.notify_one();
            pause.release.notified().await;
        }
        let mut next = current;
        next.metadata_location = request.new_metadata_location;
        next.version_token = "token-view-committed".to_string();
        next.generation = next.generation.saturating_add(1);
        views[index] = next.clone();
        Ok(crate::table_catalog::ViewCommitResult { view: next })
    }
}
