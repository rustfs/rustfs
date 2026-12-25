// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use serde_json::{Value, json};

#[test]
fn reads_previous_versions_max() {
    assert_eq!(metadata_previous_versions_max(&json!({})), 100);
    for (value, expected) in [
        (json!(7), 7),
        (json!("12"), 12),
        (json!("  5\t"), 5),
        (json!("0"), 1),
        (json!(-2), 1),
        (json!("-3"), 1),
        (json!("invalid"), 100),
        (json!("9223372036854775808"), 100),
        (json!(1.5), 100),
        (json!(true), 100),
    ] {
        let metadata = json!({"properties": {ICEBERG_METADATA_PREVIOUS_VERSIONS_MAX_PROPERTY: value}});
        assert_eq!(metadata_previous_versions_max(&metadata), expected, "property value {value}");
    }
}

#[test]
fn reads_delete_after_commit_enabled() {
    assert!(!metadata_delete_after_commit_enabled(&json!({})));
    for (value, expected) in [
        (json!("true"), true),
        (json!("TRUE"), true),
        (json!(" \tTrue "), true),
        (json!("false"), false),
        (json!(true), true),
        (json!(false), false),
        (json!("invalid"), false),
        (json!(1), false),
    ] {
        let metadata = json!({"properties": {ICEBERG_METADATA_DELETE_AFTER_COMMIT_ENABLED_PROPERTY: value}});
        assert_eq!(metadata_delete_after_commit_enabled(&metadata), expected, "property value {value}");
    }
}

#[test]
fn trim_initializes_missing_log_and_rejects_malformed_metadata() {
    let mut metadata = json!({});
    trim_metadata_log(&mut metadata).expect("missing log should be initialized");
    assert_eq!(metadata["metadata-log"], json!([]));
    for mut metadata in [json!(null), json!({"metadata-log": {}})] {
        assert_matches!(trim_metadata_log(&mut metadata), Err(TableCatalogStoreError::Invalid(_)));
    }
}

#[test]
fn dropped_files_are_sorted_deduplicated_and_confined_to_table_metadata() {
    let bucket = "warehouse";
    let namespace = Namespace::parse("sales").expect("valid namespace");
    let table = IdentifierSegment::parse("orders").expect("valid table name");
    let file = |name| default_table_metadata_file_path(&namespace, &table, name);
    let older = file("00001.metadata.json");
    let dropped = file("00002.metadata.json");
    let retained = file("00003.metadata.json");
    let previous = file("00004.metadata.json");
    let current = file("00005.metadata.json");
    let metadata_dir = default_table_metadata_dir_path(&namespace, &table);
    let entry = test_table_entry(bucket, &namespace, &table, current.clone());
    let previous_metadata = json!({"metadata-log": [
        {"metadata-file": dropped},
        {"metadata-file": older},
        {"metadata-file": format!("s3://{bucket}/{dropped}")},
        {"metadata-file": retained},
        {"metadata-file": current},
        {"metadata-file": format!("s3://other/{older}")},
        {"metadata-file": format!("{metadata_dir}/../data/private.json")},
        {"metadata-file": format!("{metadata_dir}/nested/private.json")},
        {"metadata-file": "tables/sibling/metadata/private.json"},
        {"metadata-file": format!("{metadata_dir}/manifest.avro")},
        {"metadata-file": false}
    ]});
    let mut committed_metadata = json!({"metadata-log": [
        {"metadata-file": format!("s3://{bucket}/{retained}")},
        {"metadata-file": previous}
    ]});
    let previous_location = format!("s3://{bucket}/{previous}");
    let current_location = format!("s3://{bucket}/{current}");
    let dropped_files = |metadata: &Value| {
        metadata_files_dropped_after_commit(&entry, &previous_metadata, &previous_location, metadata, &current_location)
    };

    assert!(dropped_files(&committed_metadata).is_empty());
    committed_metadata["properties"] = json!({ICEBERG_METADATA_DELETE_AFTER_COMMIT_ENABLED_PROPERTY: "true"});
    assert_eq!(dropped_files(&committed_metadata), vec![older.clone(), dropped.clone()]);

    committed_metadata["properties"][ICEBERG_METADATA_PREVIOUS_VERSIONS_MAX_PROPERTY] = json!("0");
    trim_metadata_log(&mut committed_metadata).expect("zero retention should keep the latest entry");
    assert_eq!(committed_metadata["metadata-log"], json!([{"metadata-file": previous}]));
    assert_eq!(dropped_files(&committed_metadata), vec![older, dropped, retained]);
    assert!(
        metadata_files_dropped_after_commit(
            &entry,
            &json!({}),
            "tables/sibling/metadata/previous.json",
            &committed_metadata,
            &current_location,
        )
        .is_empty()
    );
}

#[tokio::test]
#[serial_test::serial(table_compaction)]
async fn compaction_trims_metadata_log_and_only_deletes_owned_files_when_enabled() {
    let bucket = "analytics";
    for (retention_enabled, delete_enabled, history_count) in
        [(false, true, 40), (true, true, 3), (true, false, 3), (true, true, 40)]
    {
        let backend = TestCatalogObjectBackend::default();
        let store = ObjectTableCatalogStore::new(backend.clone());
        let SmallFileCompaction { current, config, .. } = seed_small_file_compaction(&store, bucket).await;
        let (metadata_dir, _) = current.rsplit_once('/').expect("current metadata should have a directory");
        let history = (0..history_count)
            .map(|version| format!("{metadata_dir}/history-{version:05}.metadata.json"))
            .collect::<Vec<_>>();
        let entry = store
            .load_table(bucket, "sales", "orders")
            .await
            .expect("table lookup should succeed")
            .expect("table should exist");
        let mut metadata = read_table_metadata_value(&backend, bucket, &current)
            .await
            .expect("base metadata should be readable")
            .expect("base metadata should exist");
        metadata["properties"] = json!({
            ICEBERG_METADATA_PREVIOUS_VERSIONS_MAX_PROPERTY: "2",
            ICEBERG_METADATA_DELETE_AFTER_COMMIT_ENABLED_PROPERTY: delete_enabled.to_string()
        });
        metadata["metadata-log"] = json!(
            history
                .iter()
                .map(|key| json!({
                    "timestamp-ms": 1000,
                    "metadata-file": key,
                }))
                .collect::<Vec<_>>()
        );
        let data = serde_json::to_vec(&metadata).expect("base metadata should serialize");
        backend.seed_object(bucket, &current, data).await;
        for (index, key) in history.iter().enumerate() {
            let table_uuid = if index == 1 { "foreign-table-uuid" } else { &entry.table_uuid };
            backend.put_json(bucket, key, json!({"table-uuid": table_uuid})).await;
        }

        let publication = crate::store::TableCommitLockPublication::new(&backend, &store.paths);
        let report = store
            .commit_table_compaction_with_publication_and_retention_gate(
                (&backend, &publication),
                bucket,
                "sales",
                "orders",
                config,
                retention_enabled,
            )
            .await
            .expect("compaction should commit with bounded metadata history");
        assert_eq!(report.status, TableCompactionPlanningStatus::Committed);
        let head = report
            .committed_metadata_location
            .expect("compaction should report the committed head");
        let entry = store
            .load_table(bucket, "sales", "orders")
            .await
            .expect("table lookup should succeed")
            .expect("table should exist");
        assert_eq!(entry.metadata_location, head);
        let committed = read_table_metadata_value(&backend, bucket, &head)
            .await
            .expect("head should be readable")
            .expect("head should exist");
        let log = committed["metadata-log"].as_array().expect("committed log must be an array");
        if retention_enabled {
            assert_eq!(log.len(), 2);
            assert_eq!(log[0]["metadata-file"].as_str(), Some(history[history_count - 1].as_str()));
        } else {
            assert_eq!(log.len(), history_count + 1);
            assert_eq!(&log[..history_count], metadata["metadata-log"].as_array().expect("seeded history"));
        }
        assert_eq!(log.last().expect("previous metadata")["metadata-file"].as_str(), Some(current.as_str()));

        for (index, key) in history.iter().chain([&current, &head]).enumerate() {
            assert_eq!(
                backend
                    .object_exists(bucket, key)
                    .await
                    .expect("metadata lookup should succeed"),
                !retention_enabled || !delete_enabled || index == 1 || index >= (history_count - 1).min(16),
                "unexpected retention of {key}"
            );
        }
        let backlog = store
            .get_table_metadata_cleanup_backlog(bucket, "sales", "orders")
            .await
            .expect("read compaction backlog");
        if retention_enabled && history_count > 16 {
            let backlog = backlog.expect("compaction hands off candidates outside the inline budget");
            assert_eq!(backlog.pending_candidates, history[16..history_count - 1]);
            let drained = store
                .drain_table_metadata_cleanup_backlog_batch(bucket, "sales", "orders")
                .await
                .expect("drain compaction backlog");
            assert_eq!(drained.deleted, history_count - 1 - 16);
            assert!(!drained.remaining);
        } else {
            assert!(backlog.is_none());
        }
        if !retention_enabled {
            assert!(
                backend
                    .state
                    .lock()
                    .await
                    .put_attempts
                    .keys()
                    .all(|(_, key)| !key.ends_with("/metadata-cleanup-backlog.json") && !key.contains("/backlog-pages/"))
            );
        }
    }
}

#[tokio::test]
async fn owned_metadata_cleanup_rejects_an_object_replaced_before_delete() {
    let backend = TestCatalogObjectBackend::default();
    let bucket = "analytics";
    let object = "tables/table-id/metadata/00001.metadata.json";
    backend.put_json(bucket, object, json!({"table-uuid": "table-uuid"})).await;
    let pause = backend.pause_next_delete(bucket, object).await;
    let deleting_backend = backend.clone();
    let deleting =
        tokio::spawn(async move { delete_owned_table_metadata_object(&deleting_backend, bucket, object, "table-uuid").await });
    tokio::time::timeout(TABLE_CATALOG_TEST_TIMEOUT, pause.wait_started())
        .await
        .expect("conditional delete should be attempted");
    backend
        .put_json(bucket, object, json!({"table-uuid": "foreign-table-uuid"}))
        .await;
    pause.release();

    let result = tokio::time::timeout(TABLE_CATALOG_TEST_TIMEOUT, deleting)
        .await
        .expect("conditional delete should finish")
        .expect("cleanup task should finish");
    assert_matches!(result, Err(TableCatalogStoreError::Conflict(_)));
    let metadata = read_table_metadata_value(&backend, bucket, object)
        .await
        .expect("replacement metadata should be readable")
        .expect("replacement metadata should survive");
    assert_eq!(metadata["table-uuid"], "foreign-table-uuid");
}

const CLEANUP_BUCKET: &str = "analytics";

struct CleanupTable {
    backend: TestCatalogObjectBackend,
    store: ObjectTableCatalogStore<TestCatalogObjectBackend>,
    entry: TableEntry,
    metadata: Value,
}

impl CleanupTable {
    async fn new() -> Self {
        let backend = TestCatalogObjectBackend::default();
        let store = ObjectTableCatalogStore::new(backend.clone());
        let namespace = Namespace::parse("sales").expect("namespace");
        let table = IdentifierSegment::parse("orders").expect("table");
        let head = default_table_metadata_file_path(&namespace, &table, "live.metadata.json");
        let mut entry = test_table_entry(CLEANUP_BUCKET, &namespace, &table, head);
        let identity = Uuid::new_v4().to_string();
        entry.table_id.clone_from(&identity);
        entry.table_uuid = identity;
        entry.warehouse_location = format!("s3://{CLEANUP_BUCKET}/tables/{}", entry.table_id);
        let mut metadata = crate::catalog_test_support::table_metadata_json(&entry.table_uuid, &entry.warehouse_location);
        metadata["last-updated-ms"] = json!(1000);
        metadata["properties"] = json!({ICEBERG_METADATA_DELETE_AFTER_COMMIT_ENABLED_PROPERTY: "true"});
        store
            .put_table_bucket(test_bucket_entry(CLEANUP_BUCKET))
            .await
            .expect("bucket");
        store
            .create_namespace(test_namespace_entry(CLEANUP_BUCKET, &namespace))
            .await
            .expect("create namespace");
        backend
            .put_json(CLEANUP_BUCKET, &entry.metadata_location, metadata.clone())
            .await;
        store.register_table(entry.clone()).await.expect("register table");
        Self {
            backend,
            store,
            entry,
            metadata,
        }
    }

    fn key(&self, name: &str) -> String {
        table_metadata_file_path_for_entry(&self.entry, name).expect("metadata key")
    }

    async fn seed_candidates(&self, count: usize) -> Vec<String> {
        let keys = (0..count)
            .map(|i| self.key(&format!("old-{i:04}.metadata.json")))
            .collect::<Vec<_>>();
        for key in &keys {
            self.backend
                .put_json(CLEANUP_BUCKET, key, json!({"table-uuid": self.entry.table_uuid, "last-updated-ms": 1}))
                .await;
        }
        keys
    }

    async fn inline(&self, candidates: Vec<String>) -> PostCommitMetadataCleanupOutcome {
        self.store
            .cleanup_dropped_metadata_after_commit(&self.entry, candidates, &PreauthorizedMetadataCleanupAuthorizer)
            .await
            .expect("inline cleanup")
    }

    async fn backlog(&self) -> Option<TableMetadataCleanupBacklog> {
        self.store
            .get_table_metadata_cleanup_backlog(CLEANUP_BUCKET, "sales", "orders")
            .await
            .expect("get backlog")
    }

    async fn drain_at(
        &self,
        budget: PostCommitMetadataCleanupBudget,
        now: OffsetDateTime,
    ) -> TableMetadataCleanupBacklogDrainResult {
        self.store
            .drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer_at(
                CLEANUP_BUCKET,
                "sales",
                "orders",
                budget,
                &PreauthorizedMetadataCleanupAuthorizer,
                now,
            )
            .await
            .expect("drain backlog")
    }

    async fn seed_backlog(&self, pending_candidates: Vec<String>, pages: Vec<Vec<String>>) -> TableMetadataCleanupBacklog {
        let namespace = Namespace::parse("sales").expect("namespace");
        let name = IdentifierSegment::parse("orders").expect("table");
        let mut backlog = TableMetadataCleanupBacklog {
            version: TABLE_CATALOG_ENTRY_VERSION,
            table_bucket: CLEANUP_BUCKET.to_string(),
            namespace: self.entry.namespace.clone(),
            table: self.entry.table.clone(),
            table_id: self.entry.table_id.clone(),
            table_uuid: self.entry.table_uuid.clone(),
            authorization: TableMetadataCleanupAuthorization::Authorized,
            pending_candidates,
            pending_pages: Vec::new(),
            deferred_retries: Vec::new(),
        };
        for candidates in pages {
            let page_id = Uuid::new_v4().to_string();
            let path = self.store.paths.table_maintenance_metadata_cleanup_backlog_page_path(
                CLEANUP_BUCKET,
                &namespace,
                &name,
                &self.entry.table_id,
                &page_id,
            );
            let page = TableMetadataCleanupBacklogPage {
                version: TABLE_CATALOG_ENTRY_VERSION,
                page_id: page_id.clone(),
                table_bucket: backlog.table_bucket.clone(),
                namespace: backlog.namespace.clone(),
                table: backlog.table.clone(),
                table_id: backlog.table_id.clone(),
                table_uuid: backlog.table_uuid.clone(),
                candidates,
            };
            self.backend
                .put_json(self.store.catalog_bucket(), &path, serde_json::to_value(page).expect("serialize page"))
                .await;
            backlog.pending_pages.push(page_id);
        }
        let path = self.store.paths.table_maintenance_metadata_cleanup_backlog_path(
            CLEANUP_BUCKET,
            &namespace,
            &name,
            &self.entry.table_id,
        );
        self.backend
            .put_json(
                self.store.catalog_bucket(),
                &path,
                serde_json::to_value(&backlog).expect("serialize backlog"),
            )
            .await;
        backlog
    }

    async fn exists(&self, key: &str) -> bool {
        self.backend.object_exists(CLEANUP_BUCKET, key).await.expect("object lookup")
    }
}

#[tokio::test]
async fn fenced_cleanup_skips_missing_etags_and_protected_snapshot_refs() {
    let mut table = CleanupTable::new().await;
    let keys = table.seed_candidates(3).await;
    table.metadata["current-snapshot-id"] = json!(11);
    table.metadata["refs"] = json!({"main": {"snapshot-id": 11}, "audit": {"snapshot-id": 10}});
    table
        .backend
        .put_json(CLEANUP_BUCKET, &table.entry.metadata_location, table.metadata.clone())
        .await;
    table.backend.omit_etag_for_object(CLEANUP_BUCKET, &keys[0]).await;
    table
        .backend
        .put_json(
            CLEANUP_BUCKET,
            &keys[1],
            json!({"table-uuid": table.entry.table_uuid, "current-snapshot-id": 10}),
        )
        .await;

    let result = table.inline(keys.clone()).await;
    assert_eq!(result.inspected, 2);
    assert_eq!(result.deleted, 1);
    assert!(table.exists(&keys[0]).await);
    assert!(table.exists(&keys[1]).await);
    assert!(!table.exists(&keys[2]).await);
    assert!(table.backlog().await.is_none());
}

struct DenyCleanupCandidate<'a>(&'a str);

#[async_trait::async_trait]
impl PostCommitMetadataCleanupAuthorizer for DenyCleanupCandidate<'_> {
    async fn authorize_candidate_read(&self, _bucket: &str, _object: &str) -> TableCatalogStoreResult<()> {
        Ok(())
    }

    async fn authorize_candidate_delete(&self, _bucket: &str, object: &str) -> TableCatalogStoreResult<()> {
        if object == self.0 {
            return Err(TableCatalogStoreError::Conflict("test cleanup authorization denied".into()));
        }
        Ok(())
    }
}

#[tokio::test]
async fn backlog_drain_admits_one_oversized_file_and_revalidates_disabled_cleanup() {
    let table = CleanupTable::new().await;
    let keys = table.seed_candidates(280).await;
    table.backend.fail_delete_attempt(CLEANUP_BUCKET, &keys[0], 1).await;
    assert_eq!(table.inline(keys.clone()).await.deleted, 15);
    let backlog = table.backlog().await.expect("deferred batch");
    assert_eq!(backlog.pending_candidates, keys[16..272]);
    assert_eq!(backlog.pending_pages.len(), 1);
    assert_eq!(backlog.deferred_retries[0].key, keys[0]);
    let page_path = table.store.paths.table_maintenance_metadata_cleanup_backlog_page_path(
        CLEANUP_BUCKET,
        &Namespace::parse("sales").expect("namespace"),
        &IdentifierSegment::parse("orders").expect("table"),
        &table.entry.table_id,
        &backlog.pending_pages[0],
    );
    let budget = PostCommitMetadataCleanupBudget {
        batch_size: 5,
        max_read_bytes: 1,
        concurrency: 3,
        ..PostCommitMetadataCleanupBudget::MAINTENANCE
    };
    let deny = DenyCleanupCandidate(&keys[16]);
    let drained = table
        .store
        .drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer(CLEANUP_BUCKET, "sales", "orders", budget, &deny)
        .await
        .expect("bounded drain should succeed");
    assert!(drained.remaining);
    assert_eq!((drained.inspected, drained.deleted), (1, 1));
    assert!(drained.read_bytes > budget.max_read_bytes);
    assert!(table.exists(&keys[16]).await);
    assert!(!table.exists(&keys[17]).await);
    assert_eq!(
        table
            .backlog()
            .await
            .expect("uninspected objects must remain")
            .pending_candidates,
        keys[18..272]
    );

    let next = table.key("next.metadata.json");
    let mut metadata = table.metadata.clone();
    metadata["properties"][ICEBERG_METADATA_DELETE_AFTER_COMMIT_ENABLED_PROPERTY] = json!("false");
    table.backend.put_json(CLEANUP_BUCKET, &next, metadata).await;
    table
        .store
        .commit_table(TableCommitRequest {
            table_bucket: CLEANUP_BUCKET.to_string(),
            namespace: "sales".to_string(),
            table: "orders".to_string(),
            commit_id: "disable-cleanup".to_string(),
            idempotency_key: None,
            operation: "set-properties".to_string(),
            expected_version_token: table.entry.version_token.clone(),
            expected_metadata_location: table.entry.metadata_location.clone(),
            new_metadata_location: next,
            requirements: vec![],
            writer: None,
            request_fingerprint: None,
        })
        .await
        .expect("publish disabled cleanup");
    let drained = table
        .store
        .drain_table_metadata_cleanup_backlog_batch(CLEANUP_BUCKET, "sales", "orders")
        .await
        .expect("disabled cleanup should clear its backlog");
    assert_eq!(drained, TableMetadataCleanupBacklogDrainResult::default());
    assert!(table.backlog().await.is_none());
    assert!(
        !table
            .backend
            .object_exists(table.store.catalog_bucket(), &page_path)
            .await
            .expect("page lookup")
    );
    for key in &keys[18..] {
        assert!(table.exists(key).await);
    }
}

#[tokio::test]
async fn backlog_drain_admits_only_bodies_that_fit_in_the_read_budget() {
    let table = CleanupTable::new().await;
    let keys = table.seed_candidates(20).await;
    let candidate = json!({"table-uuid": table.entry.table_uuid, "padding": "x".repeat(135)});
    let size = serde_json::to_vec(&candidate).expect("candidate bytes").len();
    let budget = PostCommitMetadataCleanupBudget {
        batch_size: 4,
        max_read_bytes: 450,
        concurrency: 4,
        ..PostCommitMetadataCleanupBudget::MAINTENANCE
    };
    assert!(2 * size <= budget.max_read_bytes && 3 * size > budget.max_read_bytes);
    for key in &keys[16..] {
        table.backend.put_json(CLEANUP_BUCKET, key, candidate.clone()).await;
    }
    assert_eq!(table.inline(keys.clone()).await.deleted, 16);
    for batch in 0..2 {
        let drained = table
            .store
            .drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer(
                CLEANUP_BUCKET,
                "sales",
                "orders",
                budget,
                &PreauthorizedMetadataCleanupAuthorizer,
            )
            .await
            .expect("drain within the byte budget");
        assert_eq!(drained.inspected, 2);
        assert_eq!(drained.deleted, 2);
        assert_eq!(drained.read_bytes, 2 * size);
        assert!(drained.read_bytes <= budget.max_read_bytes);
        assert_eq!(drained.remaining, batch == 0);
        let state = table.backend.state.lock().await;
        for (index, key) in keys[16..].iter().enumerate() {
            assert_eq!(
                state
                    .read_attempts
                    .get(&(CLEANUP_BUCKET.to_string(), key.clone()))
                    .copied()
                    .unwrap_or(0),
                if index < 2 * (batch + 1) { 1 } else { 0 }
            );
        }
        drop(state);
        if batch == 0 {
            assert_eq!(table.backlog().await.expect("two candidates deferred").pending_candidates, keys[18..]);
        }
    }
    assert!(table.backlog().await.is_none());
    for key in &keys {
        assert!(!table.exists(key).await, "{key} should be deleted");
    }
}

#[tokio::test]
async fn inline_cleanup_defers_an_oversized_single_candidate_without_reading_it() {
    let table = CleanupTable::new().await;
    let key = table.key("oversized.metadata.json");
    table
        .backend
        .put_json(
            CLEANUP_BUCKET,
            &key,
            json!({"table-uuid": table.entry.table_uuid, "padding": "x".repeat(PostCommitMetadataCleanupBudget::INLINE.max_read_bytes)}),
        )
        .await;
    let inline = table.inline(vec![key.clone()]).await;
    assert_eq!(inline.inspected, 0);
    assert_eq!(inline.read_bytes, 0);
    assert_eq!(inline.deleted, 0);
    assert!(inline.remaining);
    assert!(
        !table
            .backend
            .state
            .lock()
            .await
            .read_attempts
            .contains_key(&(CLEANUP_BUCKET.to_string(), key.clone()))
    );
    assert_eq!(
        table.backlog().await.expect("oversized file was deferred").pending_candidates,
        vec![key.clone()]
    );
    assert!(table.exists(&key).await);
}

#[tokio::test]
async fn exact_paged_drain_preserves_unlisted_uploads_on_a_generation_one_table() {
    let table = CleanupTable::new().await;
    assert_eq!(table.entry.generation, 1);
    let keys = (1..=500)
        .map(|version| table.key(&format!("{version:05}.metadata.json")))
        .collect::<Vec<_>>();
    for key in &keys {
        table
            .backend
            .put_json(CLEANUP_BUCKET, key, json!({"table-uuid": table.entry.table_uuid, "last-updated-ms": 1}))
            .await;
    }
    let inline = table.inline(keys.clone()).await;
    assert_eq!(inline.deleted, 16);
    assert!(inline.remaining);
    let backlog = table.backlog().await.expect("registered table has deferred history");
    assert_eq!(backlog.pending_candidates, keys[16..272]);
    assert_eq!(backlog.pending_pages.len(), 1);

    let explicit = table.key("explicit.metadata.json");
    let bytes = serde_json::to_vec(&json!({"table-uuid": table.entry.table_uuid, "last-updated-ms": 2})).expect("metadata bytes");
    table
        .backend
        .seed_object_with_mod_time(CLEANUP_BUCKET, &explicit, bytes.clone(), Some(OffsetDateTime::now_utc()))
        .await;
    let mut deleted = 0;
    for _ in 0..8 {
        let drained = table
            .store
            .drain_table_metadata_cleanup_backlog_batch(CLEANUP_BUCKET, "sales", "orders")
            .await
            .expect("drain an exact batch");
        assert!(drained.inspected <= 64);
        deleted += drained.deleted;
        if !drained.remaining {
            break;
        }
    }
    assert_eq!(deleted + inline.deleted, keys.len());
    assert!(table.backlog().await.is_none());
    for key in &keys {
        assert!(!table.exists(key).await, "{key} must be deleted");
    }
    assert!(
        !table
            .backend
            .state
            .lock()
            .await
            .read_attempts
            .contains_key(&(CLEANUP_BUCKET.to_string(), explicit.clone()))
    );
    let uploaded = table
        .backend
        .read_object(CLEANUP_BUCKET, &explicit)
        .await
        .expect("read upload")
        .expect("upload survives");
    assert_eq!(uploaded.data, bytes);
    assert!(table.exists(&table.entry.metadata_location).await);
}

#[tokio::test]
async fn rollback_commit_revalidates_direct_history_during_publication() {
    let table = CleanupTable::new().await;
    let target = table.key("rollback.metadata.json");
    let missing = table.key("missing.metadata.json");
    let mut metadata = table.metadata.clone();
    metadata["metadata-log"] = json!([{"timestamp-ms": 10, "metadata-file": missing}]);
    table.backend.put_json(CLEANUP_BUCKET, &target, metadata).await;
    let result = table
        .store
        .commit_table(TableCommitRequest {
            table_bucket: CLEANUP_BUCKET.to_string(),
            namespace: table.entry.namespace.clone(),
            table: table.entry.table.clone(),
            commit_id: "rollback-missing-history".to_string(),
            idempotency_key: None,
            operation: "rollback".to_string(),
            expected_version_token: table.entry.version_token.clone(),
            expected_metadata_location: table.entry.metadata_location.clone(),
            new_metadata_location: target,
            requirements: vec![],
            writer: None,
            request_fingerprint: None,
        })
        .await;
    assert_matches!(result, Err(TableCatalogStoreError::Conflict(message)) if message.contains(&missing));
    let live = table
        .store
        .load_table(CLEANUP_BUCKET, "sales", "orders")
        .await
        .expect("load table")
        .expect("table exists");
    assert_eq!(live.version_token, table.entry.version_token);
}

#[tokio::test]
async fn backlog_follows_rename_backup_restore_and_drop() {
    let table = CleanupTable::new().await;
    let keys = table.seed_candidates(280).await;
    table.backend.fail_delete_attempt(CLEANUP_BUCKET, &keys[0], 1).await;
    assert!(table.inline(keys.clone()).await.remaining);
    let original = table.backlog().await.expect("original backlog");
    assert_eq!(original.deferred_retries.len(), 1);
    assert_eq!(original.deferred_retries[0].key, keys[0]);
    assert_eq!(original.pending_pages.len(), 1);
    let page_id = &original.pending_pages[0];
    let archive = Namespace::parse("archive").expect("destination namespace");
    table
        .store
        .create_namespace(test_namespace_entry(CLEANUP_BUCKET, &archive))
        .await
        .expect("create destination namespace");
    table
        .store
        .rename_table(CLEANUP_BUCKET, "sales", "orders", "archive", "renamed")
        .await
        .expect("rename should move the backlog");
    let renamed = table
        .store
        .get_table_metadata_cleanup_backlog(CLEANUP_BUCKET, "archive", "renamed")
        .await
        .expect("read renamed backlog")
        .expect("renamed backlog exists");
    assert_eq!(renamed.table, "renamed");
    assert_eq!(renamed.namespace, "archive");
    assert_eq!(renamed.table_id, table.entry.table_id);
    assert_eq!(renamed.deferred_retries, original.deferred_retries);
    let namespace = Namespace::parse("sales").expect("namespace");
    let source = IdentifierSegment::parse("orders").expect("source table");
    let destination = IdentifierSegment::parse("renamed").expect("destination table");
    let from =
        table
            .store
            .paths
            .table_maintenance_metadata_cleanup_backlog_path(CLEANUP_BUCKET, &namespace, &source, &renamed.table_id);
    let to = table.store.paths.table_maintenance_metadata_cleanup_backlog_path(
        CLEANUP_BUCKET,
        &archive,
        &destination,
        &renamed.table_id,
    );
    let from_page = table.store.paths.table_maintenance_metadata_cleanup_backlog_page_path(
        CLEANUP_BUCKET,
        &namespace,
        &source,
        &renamed.table_id,
        page_id,
    );
    let to_page = table.store.paths.table_maintenance_metadata_cleanup_backlog_page_path(
        CLEANUP_BUCKET,
        &archive,
        &destination,
        &renamed.table_id,
        page_id,
    );
    for path in [&from, &from_page] {
        assert!(
            !table
                .backend
                .object_exists(table.store.catalog_bucket(), path)
                .await
                .expect("old path lookup")
        );
    }
    let read_page = || async {
        let object = table
            .backend
            .read_object(table.store.catalog_bucket(), &to_page)
            .await
            .expect("read renamed page")
            .expect("page exists");
        serde_json::from_slice::<TableMetadataCleanupBacklogPage>(&object.data).expect("read page record")
    };
    let renamed_page = read_page().await;
    assert_eq!(renamed_page.namespace, "archive");
    assert_eq!(renamed_page.table, "renamed");
    assert_eq!(renamed_page.page_id, *page_id);
    assert_eq!(renamed_page.candidates, keys[272..]);
    let backup = table
        .store
        .create_object_catalog_backup(CLEANUP_BUCKET, None)
        .await
        .expect("backup should carry renamed backlog");
    for path in [&to, &to_page] {
        table
            .backend
            .delete_object(table.store.catalog_bucket(), path)
            .await
            .expect("remove records to exercise restore");
    }
    table
        .store
        .restore_object_catalog_backup(CLEANUP_BUCKET, &backup.backup_id, None, true)
        .await
        .expect("restore backlog");
    assert_eq!(
        table
            .store
            .get_table_metadata_cleanup_backlog(CLEANUP_BUCKET, "archive", "renamed")
            .await
            .expect("read restored backlog"),
        Some(renamed)
    );
    assert_eq!(read_page().await, renamed_page);
    table
        .store
        .drop_table(CLEANUP_BUCKET, "archive", "renamed")
        .await
        .expect("drop renamed table");
    for path in [&to, &to_page] {
        assert!(
            !table
                .backend
                .object_exists(table.store.catalog_bucket(), path)
                .await
                .expect("record lookup after drop")
        );
    }
}

#[tokio::test]
async fn empty_bucket_retirement_accepts_a_historical_cleanup_backlog() {
    let table = CleanupTable::new().await;
    table
        .store
        .drop_table(CLEANUP_BUCKET, "sales", "orders")
        .await
        .expect("drop table");
    table
        .store
        .drop_namespace(CLEANUP_BUCKET, "sales")
        .await
        .expect("drop namespace");
    let namespace = Namespace::parse("sales").expect("namespace");
    let name = IdentifierSegment::parse("orders").expect("table");
    let path = table.store.paths.table_maintenance_metadata_cleanup_backlog_path(
        CLEANUP_BUCKET,
        &namespace,
        &name,
        &table.entry.table_id,
    );
    let page_id = "historical-page".to_string();
    let page_path = table.store.paths.table_maintenance_metadata_cleanup_backlog_page_path(
        CLEANUP_BUCKET,
        &namespace,
        &name,
        &table.entry.table_id,
        &page_id,
    );
    let page = TableMetadataCleanupBacklogPage {
        version: TABLE_CATALOG_ENTRY_VERSION,
        page_id: page_id.clone(),
        table_bucket: CLEANUP_BUCKET.to_string(),
        namespace: table.entry.namespace.clone(),
        table: table.entry.table.clone(),
        table_id: table.entry.table_id.clone(),
        table_uuid: table.entry.table_uuid.clone(),
        candidates: vec![table.key("old.metadata.json")],
    };
    table
        .backend
        .put_json(
            table.store.catalog_bucket(),
            &page_path,
            serde_json::to_value(&page).expect("serialize page"),
        )
        .await;
    let retry_key = table.key("retry.metadata.json");
    let backlog = TableMetadataCleanupBacklog {
        version: TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: CLEANUP_BUCKET.to_string(),
        namespace: table.entry.namespace,
        table: table.entry.table,
        table_id: table.entry.table_id,
        table_uuid: table.entry.table_uuid,
        pending_candidates: vec![],
        authorization: TableMetadataCleanupAuthorization::Authorized,
        pending_pages: vec![page_id],
        deferred_retries: vec![TableMetadataCleanupRetry {
            key: retry_key,
            attempts: 2,
            next_retry_after_unix_seconds: 42,
        }],
    };
    table
        .backend
        .put_json(
            table.store.catalog_bucket(),
            &path,
            serde_json::to_value(backlog).expect("backlog serialization"),
        )
        .await;
    let publication = table
        .backend
        .with_held_cleanup_publication(CLEANUP_BUCKET)
        .await
        .expect("bucket fence");
    let mut cleanup = table
        .store
        .prepare_empty_table_bucket_cleanup(test_bucket_entry(CLEANUP_BUCKET), &publication)
        .await
        .expect("historical backlog should be included in cleanup");
    let incarnation = table
        .backend
        .read_table_bucket_incarnation(CLEANUP_BUCKET)
        .await
        .expect("read bucket incarnation");
    let catalog_bucket = table.store.catalog_bucket();
    let store = ConfiguredTableCatalogStore::ObjectBacked(table.store);
    store
        .execute_empty_table_bucket_cleanup(&mut cleanup, incarnation)
        .await
        .expect("retire bucket");
    for path in [&path, &page_path] {
        assert!(
            !table
                .backend
                .object_exists(catalog_bucket, path)
                .await
                .expect("historical cleanup record lookup")
        );
    }
    TableCommitPublication::complete(&publication);
}

#[tokio::test]
async fn enabled_background_worker_drains_one_backlog_batch() {
    let table = CleanupTable::new().await;
    let keys = table.seed_candidates(100).await;
    assert_eq!(table.inline(keys).await.deleted, 16);
    table
        .store
        .put_table_maintenance_config(
            CLEANUP_BUCKET,
            "sales",
            "orders",
            TableMaintenanceConfig {
                background_enabled: true,
                delete_enabled: true,
                ..TableMaintenanceConfig::default()
            },
        )
        .await
        .expect("enable background deletion");
    let report = table
        .store
        .run_table_metadata_maintenance_worker_once(CLEANUP_BUCKET, "sales", "orders", "backlog-worker".into())
        .await
        .expect("run one worker pass");
    assert_eq!(report.job.status, TableMetadataMaintenanceJobStatus::Successful);
    assert_eq!(
        table
            .backlog()
            .await
            .expect("one batch leaves more work")
            .pending_candidates
            .len(),
        20
    );
}

#[tokio::test]
async fn durable_drain_retains_transient_failures_and_retries_them_on_the_next_batch() {
    let table = CleanupTable::new().await;
    let keys = table.seed_candidates(20).await;
    assert_eq!(table.inline(keys.clone()).await.deleted, 16);
    assert_eq!(table.backlog().await.expect("pending backlog").pending_candidates, keys[16..]);

    // Fail the first delete on keys[16] and the first read on keys[17] during durable drain.
    table.backend.fail_delete_attempt(CLEANUP_BUCKET, &keys[16], 1).await;
    table.backend.fail_next_read(CLEANUP_BUCKET, &keys[17]).await;

    let now = OffsetDateTime::UNIX_EPOCH;
    let first = table.drain_at(PostCommitMetadataCleanupBudget::MAINTENANCE, now).await;
    assert_eq!(first.deleted, 2);
    assert!(first.remaining);
    assert!(table.exists(&keys[16]).await);
    assert!(table.exists(&keys[17]).await);
    assert!(!table.exists(&keys[18]).await);
    assert!(!table.exists(&keys[19]).await);
    let retained = table.backlog().await.expect("transient failures must stay in the backlog");
    assert!(retained.pending_candidates.is_empty());
    assert_eq!(
        retained.deferred_retries,
        [17, 16].map(|index| TableMetadataCleanupRetry {
            key: keys[index].clone(),
            attempts: 1,
            next_retry_after_unix_seconds: BACKLOG_RETRY_INITIAL_BACKOFF_SECONDS,
        })
    );

    let retry = table
        .drain_at(
            PostCommitMetadataCleanupBudget::MAINTENANCE,
            now + Duration::seconds(BACKLOG_RETRY_INITIAL_BACKOFF_SECONDS),
        )
        .await;
    assert_eq!(retry.deleted, 2);
    assert!(!retry.remaining);
    assert!(table.backlog().await.is_none());
    for key in &keys[16..] {
        assert!(!table.exists(key).await, "{key} should be deleted after retry");
    }
}

#[tokio::test]
async fn paged_drain_defers_transient_delete_failure_and_inline_failure_hands_off() {
    // 1. Transient inline delete failure hands off to durable backlog and succeeds on drain.
    let inline_table = CleanupTable::new().await;
    let inline_keys = inline_table.seed_candidates(2).await;
    inline_table
        .backend
        .fail_delete_attempt(CLEANUP_BUCKET, &inline_keys[0], 1)
        .await;
    let inline_result = inline_table.inline(inline_keys.clone()).await;
    assert_eq!(inline_result.deleted, 1);
    assert!(inline_result.remaining);
    assert!(inline_table.exists(&inline_keys[0]).await);
    assert!(!inline_table.exists(&inline_keys[1]).await);
    let backlog = inline_table
        .backlog()
        .await
        .expect("inline transient failure should enqueue for retry");
    assert!(backlog.pending_candidates.is_empty());
    assert!(backlog.pending_pages.is_empty());
    assert_eq!(backlog.deferred_retries.len(), 1);
    let retry = &backlog.deferred_retries[0];
    assert_eq!(retry.key, inline_keys[0]);
    assert_eq!(retry.attempts, 1);
    let due = OffsetDateTime::from_unix_timestamp(retry.next_retry_after_unix_seconds).expect("retry time");
    let retried = inline_table.drain_at(PostCommitMetadataCleanupBudget::MAINTENANCE, due).await;
    assert_eq!(retried.deleted, 1);
    assert!(!retried.remaining);
    assert!(!inline_table.exists(&inline_keys[0]).await);
    assert!(inline_table.backlog().await.is_none());

    // 2. Paged backlog defers transient delete failure without blocking remaining page items.
    let paged = CleanupTable::new().await;
    let keys = paged.seed_candidates(276).await;
    assert_eq!(paged.inline(keys.clone()).await.deleted, 16);
    // Drain the 256 inline pending_candidates (4 batches of 64) so only the 4-item page remains.
    for _ in 0..4 {
        let batch = paged
            .store
            .drain_table_metadata_cleanup_backlog_batch(CLEANUP_BUCKET, "sales", "orders")
            .await
            .expect("drain inline pending candidates");
        assert!(batch.remaining);
    }
    let backlog = paged.backlog().await.expect("page should remain");
    assert!(backlog.pending_candidates.is_empty());
    assert_eq!(backlog.pending_pages.len(), 1);

    let failed_key = &keys[272];
    paged.backend.fail_delete_attempt(CLEANUP_BUCKET, failed_key, 1).await;
    let small_budget = PostCommitMetadataCleanupBudget {
        batch_size: 2,
        ..PostCommitMetadataCleanupBudget::MAINTENANCE
    };
    let now = OffsetDateTime::UNIX_EPOCH;
    let batch1 = paged.drain_at(small_budget, now).await;
    assert_eq!(batch1.deleted, 1);
    assert!(batch1.remaining);
    assert!(paged.exists(failed_key).await);
    assert!(!paged.exists(&keys[273]).await);

    // Next batch processes keys[274..276] ahead of the deferred retry (no head-of-line blocking).
    let batch2 = paged.drain_at(small_budget, now).await;
    assert_eq!(batch2.deleted, 2);
    assert!(batch2.remaining);
    assert!(paged.exists(failed_key).await);

    let backlog = paged.backlog().await.expect("only retry remains");
    assert!(backlog.pending_pages.is_empty());
    assert_eq!(backlog.deferred_retries.len(), 1);
    assert_eq!(&backlog.deferred_retries[0].key, failed_key);

    // Final batch retries failed_key and cleans up the backlog index.
    let batch3 = paged
        .drain_at(small_budget, now + Duration::seconds(BACKLOG_RETRY_INITIAL_BACKOFF_SECONDS))
        .await;
    assert_eq!(batch3.deleted, 1);
    assert!(!batch3.remaining);
    assert!(!paged.exists(failed_key).await);
    assert!(paged.backlog().await.is_none());
}

#[tokio::test]
async fn full_deferred_retry_queue_preserves_fresh_and_inline_candidates() {
    let table = CleanupTable::new().await;
    let cap = BACKLOG_MAX_EXPLICIT_CANDIDATES;
    let keys = table.seed_candidates(cap + 20).await;
    let pending_count = cap - 6;
    let fresh = &keys[cap..cap + 10];
    let inline = &keys[cap + 10..];
    let original = table
        .seed_backlog(keys[..pending_count].to_vec(), vec![keys[pending_count..cap + 10].to_vec()])
        .await;
    for key in keys[..cap].iter().chain(inline) {
        table.backend.fail_delete_attempt(CLEANUP_BUCKET, key, 1).await;
    }

    let now = OffsetDateTime::UNIX_EPOCH;
    let budget = PostCommitMetadataCleanupBudget::MAINTENANCE;
    for chunk in keys[..pending_count].chunks(budget.batch_size) {
        let result = table.drain_at(budget, now).await;
        assert_eq!((result.inspected, result.deleted), (chunk.len(), 0));
        assert!(result.remaining);
    }
    // Only six retry slots remain, so the other ten page candidates must stay pending.
    let result = table.drain_at(budget, now).await;
    assert_eq!((result.inspected, result.deleted), (cap - pending_count, 0));
    assert!(result.remaining);
    let full = table.backlog().await.expect("full retry queue");
    assert_eq!(
        full.deferred_retries,
        keys[..cap]
            .iter()
            .map(|key| TableMetadataCleanupRetry {
                key: key.clone(),
                attempts: 1,
                next_retry_after_unix_seconds: BACKLOG_RETRY_INITIAL_BACKOFF_SECONDS,
            })
            .collect::<Vec<_>>()
    );
    assert!(full.pending_candidates.is_empty());
    assert_eq!(full.pending_pages, original.pending_pages);
    let page_path = table.store.paths.table_maintenance_metadata_cleanup_backlog_page_path(
        CLEANUP_BUCKET,
        &Namespace::parse("sales").expect("namespace"),
        &IdentifierSegment::parse("orders").expect("table"),
        &table.entry.table_id,
        &full.pending_pages[0],
    );
    let page = table
        .backend
        .read_object(table.store.catalog_bucket(), &page_path)
        .await
        .expect("read pending page")
        .expect("page remains");
    let page: TableMetadataCleanupBacklogPage = serde_json::from_slice(&page.data).expect("decode pending page");
    assert_eq!(page.candidates, fresh);

    // A full cooling queue must not even read the pending page.
    let (puts, deletes, write_locks, read_locks) = {
        let state = table.backend.state.lock().await;
        (
            state.put_attempts.clone(),
            state.delete_attempts.clone(),
            state.write_lock_acquisitions.clone(),
            state.read_lock_acquisitions.clone(),
        )
    };
    table.backend.reset_call_counts().await;
    let cooling = table.drain_at(budget, now + Duration::seconds(4)).await;
    assert_eq!(
        cooling,
        TableMetadataCleanupBacklogDrainResult {
            remaining: true,
            ..Default::default()
        }
    );
    {
        let state = table.backend.state.lock().await;
        assert_eq!(state.read_calls, 2); // Table entry and backlog index only.
        assert_eq!(state.metadata_calls, 0);
        assert_eq!(state.put_attempts, puts);
        assert_eq!(state.delete_attempts, deletes);
        assert_eq!(state.write_lock_acquisitions, write_locks);
        assert_eq!(state.read_lock_acquisitions, read_locks);
    }

    // Further inline failures must survive saturation as pending candidates.
    let result = table.inline(inline.to_vec()).await;
    assert_eq!((result.inspected, result.deleted), (inline.len(), 0));
    assert!(result.remaining);
    let backlog = table.backlog().await.expect("inline overflow retained");
    assert_eq!(backlog.deferred_retries, full.deferred_retries);
    assert_eq!(backlog.pending_pages, full.pending_pages);
    assert_eq!(backlog.pending_candidates, inline);

    // Recover storage and drain due retries before the pending work can resume.
    let due = now + Duration::seconds(BACKLOG_RETRY_INITIAL_BACKOFF_SECONDS);
    let first = table.drain_at(budget, due).await;
    assert_eq!(first.deleted, budget.batch_size);
    assert!(first.remaining);
    let backlog = table.backlog().await.expect("remaining work after freeing retry slots");
    assert_eq!(backlog.deferred_retries.len(), cap - budget.batch_size);
    assert_eq!(backlog.pending_candidates, inline);
    assert_eq!(backlog.pending_pages, full.pending_pages);
    let mut deleted = first.deleted;
    for expected in [inline.len(), fresh.len()] {
        let result = table.drain_at(budget, due).await;
        assert_eq!(result.deleted, expected);
        assert!(result.remaining);
        deleted += result.deleted;
    }
    for chunk in keys[budget.batch_size..cap].chunks(budget.batch_size) {
        let result = table.drain_at(budget, due).await;
        assert_eq!(result.deleted, chunk.len());
        deleted += result.deleted;
        assert_eq!(result.remaining, deleted < keys.len());
    }
    assert_eq!(deleted, keys.len());
    assert!(table.backlog().await.is_none());
    for key in &keys {
        assert!(!table.exists(key).await, "{key} should be deleted after storage recovers");
    }
}

#[tokio::test]
async fn persistent_failure_defers_behind_healthy_pages_without_starving_them() {
    let table = CleanupTable::new().await;
    let keys = table.seed_candidates(3).await;
    let original = table
        .seed_backlog(vec![keys[0].clone()], vec![vec![keys[1].clone()], vec![keys[2].clone()]])
        .await;
    for key in &keys[..2] {
        table.backend.fail_delete_attempt(CLEANUP_BUCKET, key, 1).await;
    }
    let now = OffsetDateTime::UNIX_EPOCH;
    let budget = PostCommitMetadataCleanupBudget::MAINTENANCE;
    let step1 = table.drain_at(budget, now).await;
    assert_eq!(step1.deleted, 0);
    assert!(step1.remaining);
    let after1 = table.backlog().await.expect("backlog after step1");
    assert!(after1.pending_candidates.is_empty());
    assert_eq!(after1.pending_pages, original.pending_pages);
    assert_eq!(after1.deferred_retries[0].key, keys[0]);

    let step2 = table.drain_at(budget, now).await;
    assert_eq!(step2.deleted, 0);
    assert!(step2.remaining);
    let after2 = table.backlog().await.expect("backlog after step2");
    assert_eq!(after2.pending_pages, original.pending_pages[1..]);
    assert_eq!(after2.deferred_retries.len(), 2);
    assert_eq!(after2.deferred_retries[1].key, keys[1]);

    let step3 = table.drain_at(budget, now).await;
    assert_eq!(step3.deleted, 1);
    assert!(step3.remaining);
    assert!(!table.exists(&keys[2]).await);
    let after3 = table.backlog().await.expect("only retries remain");
    assert!(after3.pending_pages.is_empty());
    assert_eq!(after3.deferred_retries, after2.deferred_retries);

    let step4 = table.drain_at(budget, now + Duration::seconds(5)).await;
    assert_eq!(step4.deleted, 2);
    assert!(!step4.remaining);
    assert!(table.backlog().await.is_none());
}

#[tokio::test]
async fn retry_handoff_survives_an_interrupted_last_page_index_update() {
    let table = CleanupTable::new().await;
    let keys = table.seed_candidates(1).await;
    let original = table.seed_backlog(vec![], vec![keys.clone()]).await;
    let namespace = Namespace::parse("sales").expect("namespace");
    let name = IdentifierSegment::parse("orders").expect("table");
    let path = table.store.paths.table_maintenance_metadata_cleanup_backlog_path(
        CLEANUP_BUCKET,
        &namespace,
        &name,
        &table.entry.table_id,
    );
    let page_path = table.store.paths.table_maintenance_metadata_cleanup_backlog_page_path(
        CLEANUP_BUCKET,
        &namespace,
        &name,
        &table.entry.table_id,
        &original.pending_pages[0],
    );
    table.backend.fail_delete_attempt(CLEANUP_BUCKET, &keys[0], 1).await;
    // The first backlog write must persist the retry before the page is deleted.
    // Interrupt the second write, which removes the deleted page from the index.
    table.backend.fail_put_attempt(table.store.catalog_bucket(), &path, 2).await;
    let budget = PostCommitMetadataCleanupBudget::MAINTENANCE;
    let now = OffsetDateTime::UNIX_EPOCH;
    table
        .store
        .drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer_at(
            CLEANUP_BUCKET,
            "sales",
            "orders",
            budget,
            &PreauthorizedMetadataCleanupAuthorizer,
            now,
        )
        .await
        .expect_err("interrupt the page index update");
    assert!(
        !table
            .backend
            .object_exists(table.store.catalog_bucket(), &page_path)
            .await
            .expect("page lookup")
    );
    let interrupted = table.backlog().await.expect("retry handoff must be durable");
    assert_eq!(interrupted.pending_pages, original.pending_pages);
    assert_eq!(interrupted.deferred_retries[0].key, keys[0]);

    let recovered = table.drain_at(budget, now).await;
    assert_eq!(
        recovered,
        TableMetadataCleanupBacklogDrainResult {
            remaining: true,
            ..Default::default()
        }
    );
    let backlog = table.backlog().await.expect("recover index without discarding the retry");
    assert!(backlog.pending_pages.is_empty());
    assert_eq!(backlog.deferred_retries, interrupted.deferred_retries);

    let retry = table.drain_at(budget, now + Duration::seconds(5)).await;
    assert_eq!(retry.deleted, 1);
    assert!(!retry.remaining);
    assert!(table.backlog().await.is_none());
    assert!(!table.exists(&keys[0]).await);
}

#[tokio::test]
async fn byte_limited_failures_drain_fresh_candidates_even_at_the_page_cap() {
    for page_count in [1, BACKLOG_MAX_PAGES] {
        let table = CleanupTable::new().await;
        let keys = table.seed_candidates(page_count + 2).await;
        let candidate = json!({"table-uuid": table.entry.table_uuid, "padding": "x".repeat(135)});
        let size = serde_json::to_vec(&candidate).expect("candidate bytes").len();
        let budget = PostCommitMetadataCleanupBudget {
            batch_size: 2,
            max_read_bytes: 250,
            ..PostCommitMetadataCleanupBudget::MAINTENANCE
        };
        assert!(size <= budget.max_read_bytes && 2 * size > budget.max_read_bytes);
        for key in &keys[..2] {
            table.backend.put_json(CLEANUP_BUCKET, key, candidate.clone()).await;
            table.backend.fail_delete_attempt(CLEANUP_BUCKET, key, 1).await;
        }
        let original = table
            .seed_backlog(keys[..2].to_vec(), keys[2..].iter().map(|key| vec![key.clone()]).collect())
            .await;
        let now = OffsetDateTime::UNIX_EPOCH;
        for index in 0..2 {
            let drained = table.drain_at(budget, now).await;
            assert_eq!((drained.inspected, drained.deleted), (1, 0));
            assert!(drained.remaining);
            let backlog = table.backlog().await.expect("deferred failures");
            assert_eq!(backlog.pending_candidates, keys[index + 1..2]);
            assert_eq!(backlog.pending_pages, original.pending_pages);
            assert_eq!(backlog.deferred_retries.len(), index + 1);
            assert_eq!(backlog.deferred_retries[index].key, keys[index]);
        }
        let drained = table.drain_at(budget, now).await;
        assert_eq!(drained.deleted, 1);
        assert!(drained.remaining);
        assert!(!table.exists(&keys[2]).await);
        let backlog = table.backlog().await.expect("retries remain");
        assert_eq!(backlog.pending_pages, original.pending_pages[1..]);
        assert_eq!(backlog.deferred_retries.len(), 2);
        assert!(table.exists(&keys[0]).await);
        assert!(table.exists(&keys[1]).await);
    }
}

#[tokio::test]
async fn deferred_retry_cooldown_has_no_metadata_io_or_catalog_writes_and_exhausts_at_cap() {
    let table = CleanupTable::new().await;
    let keys = table.seed_candidates(1).await;
    let key = &keys[0];
    table.seed_backlog(keys.clone(), vec![]).await;
    for attempt in 1..=usize::from(BACKLOG_MAX_RETRY_ATTEMPTS) + 1 {
        table.backend.fail_delete_attempt(CLEANUP_BUCKET, key, attempt).await;
    }

    let budget = PostCommitMetadataCleanupBudget::MAINTENANCE;
    let mut now = OffsetDateTime::UNIX_EPOCH;
    let fresh = table.drain_at(budget, now).await;
    assert_eq!((fresh.inspected, fresh.deleted), (1, 0));
    assert!(fresh.remaining);
    for (attempts, delay) in [(1, 5), (2, 10), (3, 20)] {
        let backlog = table.backlog().await.expect("retry remains");
        assert_eq!(
            backlog.deferred_retries,
            vec![TableMetadataCleanupRetry {
                key: key.clone(),
                attempts,
                next_retry_after_unix_seconds: now.unix_timestamp() + delay,
            }]
        );
        assert!(backlog.pending_candidates.is_empty());
        assert!(backlog.pending_pages.is_empty());

        // Only the catalog peek is necessary while the retry is cooling down.
        let (puts, deletes, reads, locks) = {
            let state = table.backend.state.lock().await;
            (
                state.put_attempts.clone(),
                state.delete_attempts.clone(),
                state.read_attempts.clone(),
                state.write_lock_acquisitions.clone(),
            )
        };
        table.backend.reset_call_counts().await;
        let cooling = table.drain_at(budget, now + Duration::seconds(delay - 1)).await;
        assert_eq!(
            cooling,
            TableMetadataCleanupBacklogDrainResult {
                remaining: true,
                ..Default::default()
            }
        );
        {
            let state = table.backend.state.lock().await;
            assert_eq!(state.put_attempts, puts);
            assert_eq!(state.delete_attempts, deletes);
            assert_eq!(state.write_lock_acquisitions, locks);
            assert_eq!(state.metadata_calls, 0);
            for (object, count) in &state.read_attempts {
                if object.0 == CLEANUP_BUCKET {
                    assert_eq!(Some(count), reads.get(object));
                }
            }
        }
        now += Duration::seconds(delay);
        let retry = table.drain_at(budget, now).await;
        assert_eq!((retry.inspected, retry.deleted), (1, 0));
        assert_eq!(retry.remaining, attempts < BACKLOG_MAX_RETRY_ATTEMPTS);
    }
    assert!(table.backlog().await.is_none());
    assert!(table.exists(key).await);
    let state = table.backend.state.lock().await;
    assert_eq!(
        state.delete_attempts.get(&(CLEANUP_BUCKET.to_string(), key.clone())),
        Some(&(usize::from(BACKLOG_MAX_RETRY_ATTEMPTS) + 1))
    );
}
