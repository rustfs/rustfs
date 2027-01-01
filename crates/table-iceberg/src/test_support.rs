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

#[path = "real_maintenance.rs"]
pub mod real_maintenance;

use crate::*;
use rustfs_table_catalog::test_support::{TestCatalogObjectBackend, TestCatalogPublishPause};
use std::collections::BTreeMap;
use std::sync::Arc;

#[async_trait::async_trait]
pub trait IcebergTestCatalogObjectBackendExt {
    async fn put_gzip_json(&self, bucket: &str, object: &str, value: serde_json::Value);
}

#[async_trait::async_trait]
impl IcebergTestCatalogObjectBackendExt for TestCatalogObjectBackend {
    async fn put_gzip_json(&self, bucket: &str, object: &str, value: serde_json::Value) {
        use std::io::Write;

        let data = serde_json::to_vec(&value).expect("metadata JSON should serialize");
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(&data).expect("metadata JSON should compress");
        self.put_bytes(bucket, object, encoder.finish().expect("metadata gzip stream should finish"))
            .await;
    }
}

pub fn manifest_list_avro_bytes(manifests: &[(&str, usize)], sequence_number: i64, snapshot_id: i64) -> Vec<u8> {
    let manifests = manifests
        .iter()
        .map(|(manifest_path, manifest_length)| (*manifest_path, *manifest_length, 0, sequence_number, snapshot_id))
        .collect::<Vec<_>>();
    manifest_list_avro_entries_with_partition_specs(&manifests)
}

pub fn manifest_list_avro_entries(manifests: &[(&str, usize, i64, i64)]) -> Vec<u8> {
    let manifests = manifests
        .iter()
        .map(|(manifest_path, manifest_length, sequence_number, snapshot_id)| {
            (*manifest_path, *manifest_length, 0, *sequence_number, *snapshot_id)
        })
        .collect::<Vec<_>>();
    manifest_list_avro_entries_with_partition_specs(&manifests)
}

pub fn manifest_list_avro_entries_with_partition_specs(manifests: &[(&str, usize, i32, i64, i64)]) -> Vec<u8> {
    let manifests = manifests
        .iter()
        .map(|(path, length, spec_id, sequence_number, snapshot_id)| {
            (*path, *length, *spec_id, 0, *sequence_number, *snapshot_id)
        })
        .collect::<Vec<_>>();
    manifest_list_avro_entries_with_content(&manifests)
}

pub fn manifest_list_avro_entries_with_content(manifests: &[(&str, usize, i32, i32, i64, i64)]) -> Vec<u8> {
    let manifests = manifests
        .iter()
        .map(|(path, length, spec_id, content, sequence_number, snapshot_id)| {
            (*path, *length, *spec_id, *content, *sequence_number, *sequence_number, *snapshot_id)
        })
        .collect::<Vec<_>>();
    manifest_list_avro_entries_with_min_sequences(&manifests)
}

pub fn manifest_list_avro_entries_with_min_sequences(manifests: &[(&str, usize, i32, i32, i64, i64, i64)]) -> Vec<u8> {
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

pub fn manifest_list_avro_entries_with_nullable_counts(manifests: &[(&str, usize, i32, i64, i64)]) -> Vec<u8> {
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

pub fn manifest_avro_bytes(files: &[(&str, i32, i32, i64, i64)]) -> Vec<u8> {
    manifest_avro_bytes_with_partition_spec(files, None)
}

pub fn manifest_avro_bytes_with_partition_spec(files: &[(&str, i32, i32, i64, i64)], partition_spec_id: Option<i32>) -> Vec<u8> {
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

pub fn nullable_long(value: Option<i64>) -> apache_avro::types::Value {
    match value {
        Some(value) => apache_avro::types::Value::Union(1, Box::new(apache_avro::types::Value::Long(value))),
        None => apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
    }
}

pub fn manifest_avro_bytes_with_nullable_sequences(files: &[(&str, i32, i32, i64, Option<i64>)]) -> Vec<u8> {
    let files = files
        .iter()
        .map(|(path, content, status, snapshot_id, sequence_number)| {
            (*path, *content, *status, *snapshot_id, *sequence_number, *sequence_number)
        })
        .collect::<Vec<_>>();
    manifest_avro_bytes_with_entry_sequences(&files)
}

pub type ManifestEntryWithSequences<'a> = (&'a str, i32, i32, i64, Option<i64>, Option<i64>);

pub fn manifest_avro_bytes_with_entry_sequences(files: &[ManifestEntryWithSequences<'_>]) -> Vec<u8> {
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

// --- TableCatalogStore test doubles (backlog#1837 PR3) ---
//
// Two deliberately different shapes, per the issue's ruling: NoopTableCatalogStore
// is a pure stub whose methods answer "nothing here", used where a store must
// exist but never matter; TestTableCatalogStore is a stateful fake with commit
// pauses and failure injection. Both live here so a TableCatalogStore trait
// change is one file to update instead of two.

pub struct NoopTableCatalogStore;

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
        validate_rest_idempotency_principal_scope(principal_scope)?;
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
type TestRestIdempotencyReceiptMap = BTreeMap<TestRestIdempotencyKey, RestMutationIdempotencyReceipt>;

#[derive(Default)]
pub struct TestTableCatalogStore {
    pub table_buckets: tokio::sync::Mutex<Vec<TableBucketEntry>>,
    pub namespaces: tokio::sync::Mutex<Vec<NamespaceEntry>>,
    pub tables: tokio::sync::Mutex<Vec<TableEntry>>,
    pub views: tokio::sync::Mutex<Vec<ViewEntry>>,
    pub commits: tokio::sync::Mutex<Vec<CommitLogEntry>>,
    pub rest_idempotency_locks: tokio::sync::Mutex<TestRestIdempotencyLockMap>,
    pub rest_idempotency_receipts: tokio::sync::Mutex<TestRestIdempotencyReceiptMap>,
    pub fail_put_table_bucket: tokio::sync::Mutex<bool>,
    pub register_table_pause: Option<TestCatalogPublishPause>,
    pub commit_table_pause: Option<TestCatalogPublishPause>,
    pub create_view_pause: Option<TestCatalogPublishPause>,
    pub replace_view_pause: Option<TestCatalogPublishPause>,
}

#[async_trait::async_trait]
impl TableCatalogStore for TestTableCatalogStore {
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

    /// The entry's serialized bytes stand in for an object ETag.
    async fn get_table_bucket_versioned(
        &self,
        table_bucket: &str,
    ) -> TableCatalogStoreResult<Option<(TableBucketEntry, Option<String>)>> {
        Ok(self.get_table_bucket(table_bucket).await?.map(|entry| {
            let version = serde_json::to_string(&entry).ok();
            (entry, version)
        }))
    }

    async fn activate_enabling_table_bucket(
        &self,
        table_bucket: &str,
        expected_version: Option<&str>,
        _publication: Option<&dyn TableCommitPublication>,
    ) -> TableCatalogStoreResult<bool> {
        let mut table_buckets = self.table_buckets.lock().await;
        let Some(entry) = table_buckets.iter_mut().find(|entry| entry.table_bucket == table_bucket) else {
            return Ok(false);
        };
        if entry.state != TableCatalogEntryState::Enabling || serde_json::to_string(&*entry).ok().as_deref() != expected_version {
            return Ok(false);
        }
        entry.state = TableCatalogEntryState::Active;
        Ok(true)
    }

    async fn get_table_bucket(&self, table_bucket: &str) -> TableCatalogStoreResult<Option<TableBucketEntry>> {
        Ok(self
            .table_buckets
            .lock()
            .await
            .iter()
            .find(|entry| entry.table_bucket == table_bucket)
            .cloned())
    }

    async fn put_table_bucket(&self, entry: TableBucketEntry) -> TableCatalogStoreResult<()> {
        let mut fail_put_table_bucket = self.fail_put_table_bucket.lock().await;
        if *fail_put_table_bucket {
            *fail_put_table_bucket = false;
            return Err(TableCatalogStoreError::Internal("injected table bucket write failure".to_string()));
        }
        drop(fail_put_table_bucket);

        let mut table_buckets = self.table_buckets.lock().await;
        table_buckets.retain(|existing| existing.table_bucket != entry.table_bucket);
        table_buckets.push(entry);
        Ok(())
    }

    async fn create_namespace(&self, entry: NamespaceEntry) -> TableCatalogStoreResult<()> {
        if self.get_table_bucket(&entry.table_bucket).await?.is_none() {
            return Err(TableCatalogStoreError::NotFound(format!("table bucket {}", entry.table_bucket)));
        }
        self.namespaces.lock().await.push(entry);
        Ok(())
    }

    async fn list_namespaces(&self, table_bucket: &str) -> TableCatalogStoreResult<Vec<NamespaceEntry>> {
        Ok(self
            .namespaces
            .lock()
            .await
            .iter()
            .filter(|entry| entry.table_bucket == table_bucket)
            .cloned()
            .collect())
    }

    async fn get_namespace(&self, table_bucket: &str, namespace: &str) -> TableCatalogStoreResult<Option<NamespaceEntry>> {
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
        update: NamespacePropertiesUpdate,
    ) -> TableCatalogStoreResult<NamespacePropertiesUpdateResult> {
        let mut namespaces = self.namespaces.lock().await;
        let entry = namespaces
            .iter_mut()
            .find(|entry| entry.table_bucket == table_bucket && entry.namespace == namespace)
            .ok_or_else(|| TableCatalogStoreError::NotFound(format!("namespace {table_bucket}/{namespace}")))?;
        Ok(update.apply_to(entry))
    }

    async fn drop_namespace(&self, table_bucket: &str, namespace: &str) -> TableCatalogStoreResult<()> {
        self.namespaces
            .lock()
            .await
            .retain(|entry| !(entry.table_bucket == table_bucket && entry.namespace == namespace));
        Ok(())
    }

    async fn create_table(&self, entry: TableEntry) -> TableCatalogStoreResult<()> {
        if self.get_table_bucket(&entry.table_bucket).await?.is_none() {
            return Err(TableCatalogStoreError::NotFound(format!("table bucket {}", entry.table_bucket)));
        }
        if self.get_namespace(&entry.table_bucket, &entry.namespace).await?.is_none() {
            return Err(TableCatalogStoreError::NotFound(format!(
                "namespace {}/{}",
                entry.table_bucket, entry.namespace
            )));
        }
        self.tables.lock().await.push(entry);
        Ok(())
    }

    async fn register_table(&self, entry: TableEntry) -> TableCatalogStoreResult<()> {
        if self.get_table_bucket(&entry.table_bucket).await?.is_none() {
            return Err(TableCatalogStoreError::NotFound(format!("table bucket {}", entry.table_bucket)));
        }
        if self.get_namespace(&entry.table_bucket, &entry.namespace).await?.is_none() {
            return Err(TableCatalogStoreError::NotFound(format!(
                "namespace {}/{}",
                entry.table_bucket, entry.namespace
            )));
        }
        if let Some(pause) = &self.register_table_pause {
            pause.enter_and_wait().await;
        }
        self.tables.lock().await.push(entry);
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

    async fn list_tables(&self, table_bucket: &str, namespace: &str) -> TableCatalogStoreResult<Vec<TableEntry>> {
        Ok(self
            .tables
            .lock()
            .await
            .iter()
            .filter(|entry| entry.table_bucket == table_bucket && entry.namespace == namespace)
            .cloned()
            .collect())
    }

    async fn list_all_tables(&self, table_bucket: &str) -> TableCatalogStoreResult<Vec<TableEntry>> {
        Ok(self
            .tables
            .lock()
            .await
            .iter()
            .filter(|entry| entry.table_bucket == table_bucket)
            .cloned()
            .collect())
    }

    async fn load_table(&self, table_bucket: &str, namespace: &str, table: &str) -> TableCatalogStoreResult<Option<TableEntry>> {
        Ok(self
            .tables
            .lock()
            .await
            .iter()
            .find(|entry| entry.table_bucket == table_bucket && entry.namespace == namespace && entry.table == table)
            .cloned())
    }

    async fn drop_table(&self, table_bucket: &str, namespace: &str, table: &str) -> TableCatalogStoreResult<()> {
        self.tables
            .lock()
            .await
            .retain(|entry| !(entry.table_bucket == table_bucket && entry.namespace == namespace && entry.table == table));
        Ok(())
    }

    async fn create_view(&self, entry: ViewEntry) -> TableCatalogStoreResult<()> {
        if self.get_table_bucket(&entry.table_bucket).await?.is_none() {
            return Err(TableCatalogStoreError::NotFound(format!("table bucket {}", entry.table_bucket)));
        }
        if self.get_namespace(&entry.table_bucket, &entry.namespace).await?.is_none() {
            return Err(TableCatalogStoreError::NotFound(format!(
                "namespace {}/{}",
                entry.table_bucket, entry.namespace
            )));
        }
        if let Some(pause) = &self.create_view_pause {
            pause.enter_and_wait().await;
        }
        self.views.lock().await.push(entry);
        Ok(())
    }

    async fn list_views(&self, table_bucket: &str, namespace: &str) -> TableCatalogStoreResult<Vec<ViewEntry>> {
        Ok(self
            .views
            .lock()
            .await
            .iter()
            .filter(|entry| entry.table_bucket == table_bucket && entry.namespace == namespace)
            .cloned()
            .collect())
    }

    async fn load_view(&self, table_bucket: &str, namespace: &str, view: &str) -> TableCatalogStoreResult<Option<ViewEntry>> {
        Ok(self
            .views
            .lock()
            .await
            .iter()
            .find(|entry| entry.table_bucket == table_bucket && entry.namespace == namespace && entry.view == view)
            .cloned())
    }

    async fn drop_view(&self, table_bucket: &str, namespace: &str, view: &str) -> TableCatalogStoreResult<()> {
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
        now_unix_secs: i64,
    ) -> TableCatalogStoreResult<RestIdempotencyLease> {
        if table_bucket.is_empty() {
            return Err(TableCatalogStoreError::Invalid(
                "REST idempotency table_bucket must not be empty".to_string(),
            ));
        }
        validate_rest_idempotency_principal_scope(principal_scope)?;
        let idempotency_key = parse_iceberg_rest_idempotency_key(idempotency_key)?;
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
            None => Ok(RestIdempotencyLease {
                table_bucket: table_bucket.to_string(),
                principal_scope: principal_scope.to_string(),
                idempotency_key,
                existing_receipt: None,
                write_precondition: RestIdempotencyWritePrecondition::IfAbsent,
                lock_guard: TableCatalogLockGuard::stable(key_guard),
            }),
            Some(receipt) => {
                receipt.validate()?;
                let existing_receipt = receipt.is_active_at(now_unix_secs).then(|| receipt.clone());
                Ok(RestIdempotencyLease {
                    table_bucket: table_bucket.to_string(),
                    principal_scope: principal_scope.to_string(),
                    idempotency_key,
                    existing_receipt,
                    write_precondition: RestIdempotencyWritePrecondition::Overwrite { etag: None },
                    lock_guard: TableCatalogLockGuard::stable(key_guard),
                })
            }
        }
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
    ) -> TableCatalogStoreResult<usize> {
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

    async fn purge_rest_idempotency_receipts(&self, table_bucket: &str) -> TableCatalogStoreResult<usize> {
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
            purge: None,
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
            request_fingerprint: None,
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
    async fn commit_table(&self, request: TableCommitRequest) -> TableCatalogStoreResult<TableCommitResult> {
        let mut tables = self.tables.lock().await;
        let Some(index) = tables.iter().position(|entry| {
            entry.table_bucket == request.table_bucket && entry.namespace == request.namespace && entry.table == request.table
        }) else {
            return Err(TableCatalogStoreError::NotFound(format!(
                "table {}/{}/{}",
                request.table_bucket, request.namespace, request.table
            )));
        };

        let current = tables[index].clone();
        if current.version_token != request.expected_version_token {
            return Err(TableCatalogStoreError::Conflict(
                "current table version token does not match expected token".to_string(),
            ));
        }
        if current.metadata_location != request.expected_metadata_location {
            return Err(TableCatalogStoreError::Conflict(
                "current table metadata location does not match expected location".to_string(),
            ));
        }
        if let Some(pause) = &self.commit_table_pause {
            pause.enter_and_wait().await;
        }

        let mut next = current.clone();
        next.metadata_location = request.new_metadata_location.clone();
        next.version_token = "token-committed".to_string();
        next.generation = next.generation.saturating_add(1);
        tables[index] = next.clone();
        drop(tables);

        let commit_log = CommitLogEntry {
            request_fingerprint: None,
            vector_resource_mutation: None,
            vector_commit_binding: None,
            version: TABLE_CATALOG_ENTRY_VERSION,
            commit_id: request.commit_id,
            idempotency_key: request.idempotency_key,
            table_id: current.table_id,
            operation: request.operation,
            expected_version_token: request.expected_version_token,
            new_version_token: next.version_token.clone(),
            previous_metadata_location: request.expected_metadata_location,
            new_metadata_location: request.new_metadata_location,
            requirements: request.requirements,
            status: CommitLogStatus::Committed,
            writer: request.writer,
            created_at: None,
            updated_at: None,
        };
        self.commits.lock().await.push(commit_log.clone());

        Ok(TableCommitResult { table: next, commit_log })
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
    async fn replace_view(&self, request: ViewCommitRequest) -> TableCatalogStoreResult<ViewCommitResult> {
        let mut views = self.views.lock().await;
        let Some(index) = views.iter().position(|entry| {
            entry.table_bucket == request.table_bucket && entry.namespace == request.namespace && entry.view == request.view
        }) else {
            return Err(TableCatalogStoreError::NotFound(format!(
                "view {}/{}/{}",
                request.table_bucket, request.namespace, request.view
            )));
        };
        let current = views[index].clone();
        if current.version_token != request.expected_version_token {
            return Err(TableCatalogStoreError::Conflict(
                "current view version token does not match expected token".to_string(),
            ));
        }
        if current.metadata_location != request.expected_metadata_location {
            return Err(TableCatalogStoreError::Conflict(
                "current view metadata location does not match expected location".to_string(),
            ));
        }
        if let Some(pause) = &self.replace_view_pause {
            pause.enter_and_wait().await;
        }
        let mut next = current;
        next.metadata_location = request.new_metadata_location;
        next.version_token = "token-view-committed".to_string();
        next.generation = next.generation.saturating_add(1);
        views[index] = next.clone();
        Ok(ViewCommitResult { view: next })
    }
}
