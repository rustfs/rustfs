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
        assert!(
            backend
                .state
                .lock()
                .await
                .put_attempts
                .keys()
                .all(|(_, key)| !key.contains("metadata-cleanup-backlog") && !key.contains("backlog-pages"))
        );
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
                .put_json_with_mod_time(
                    CLEANUP_BUCKET,
                    key,
                    json!({"table-uuid": self.entry.table_uuid, "last-updated-ms": 1}),
                    Some(OffsetDateTime::UNIX_EPOCH),
                )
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

    async fn assert_no_cleanup_sidecar_writes(&self) {
        assert!(self.backend.state.lock().await.put_attempts.keys().all(|(bucket, key)| {
            bucket != CATALOG_META_BUCKET || (!key.contains("metadata-cleanup-backlog") && !key.contains("backlog-pages"))
        }));
    }

    async fn periodic_gc(&self, remaining: &[String]) {
        self.store
            .put_table_maintenance_config(
                CLEANUP_BUCKET,
                "sales",
                "orders",
                TableMaintenanceConfig {
                    background_enabled: true,
                    delete_enabled: true,
                    retain_recent_metadata_files: 0,
                    ..TableMaintenanceConfig::default()
                },
            )
            .await
            .expect("enable periodic metadata deletion");
        let plan = self
            .store
            .plan_table_metadata_maintenance_for_entry(&self.entry, 0)
            .await
            .expect("plan periodic metadata deletion");
        assert_eq!(plan.deletable_metadata_locations, remaining);
        let report = self
            .store
            .run_table_metadata_maintenance_worker_once_at(
                CLEANUP_BUCKET,
                "sales",
                "orders",
                "metadata-gc".to_string(),
                OffsetDateTime::now_utc(),
            )
            .await
            .expect("run periodic metadata deletion");
        assert_eq!(report.job.status, TableMetadataMaintenanceJobStatus::Successful);
        assert_eq!(report.job.deleted_metadata_file_count, remaining.len());
        for key in remaining {
            assert!(!self.exists(key).await, "{key} should be reclaimed by periodic GC");
        }
        assert!(self.exists(&self.entry.metadata_location).await);
        self.assert_no_cleanup_sidecar_writes().await;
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
    assert!(!result.remaining);
    table.assert_no_cleanup_sidecar_writes().await;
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
    table.assert_no_cleanup_sidecar_writes().await;
    assert!(table.exists(&key).await);
}

#[tokio::test]
async fn metadata_commit_revalidates_direct_history_during_publication() {
    for operation in ["rollback", "update-metadata-location", "commit"] {
        let table = CleanupTable::new().await;
        let target = table.key("candidate.metadata.json");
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
                commit_id: format!("{operation}-missing-history"),
                idempotency_key: None,
                operation: operation.to_string(),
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
        assert_eq!(live.metadata_location, table.entry.metadata_location);
    }
}

#[tokio::test]
async fn commit_table_skips_inherited_history_even_when_operation_is_rollback() {
    let table = CleanupTable::new().await;
    let valid_h = table.key("valid-h.metadata.json");
    let old_dir_file = "tables/imported-old/metadata/00001.metadata.json";
    table.backend.put_json(CLEANUP_BUCKET, &valid_h, table.metadata.clone()).await;
    let mut head_metadata = table.metadata.clone();
    head_metadata["metadata-log"] = json!([
        {"timestamp-ms": 1, "metadata-file": old_dir_file},
        {"timestamp-ms": 2, "metadata-file": valid_h}
    ]);
    table
        .backend
        .put_json(CLEANUP_BUCKET, &table.entry.metadata_location, head_metadata)
        .await;

    let target = table.key("forward-after-rollback-snapshot.metadata.json");
    let mut candidate = table.metadata.clone();
    candidate["metadata-log"] = json!([
        {"timestamp-ms": 1, "metadata-file": old_dir_file},
        {"timestamp-ms": 2, "metadata-file": valid_h},
        {"timestamp-ms": 3, "metadata-file": table.entry.metadata_location}
    ]);
    table.backend.put_json(CLEANUP_BUCKET, &target, candidate).await;
    table.backend.state.lock().await.read_attempts.clear();

    let committed = table
        .store
        .commit_table(TableCommitRequest {
            table_bucket: CLEANUP_BUCKET.to_string(),
            namespace: table.entry.namespace.clone(),
            table: table.entry.table.clone(),
            commit_id: "rollback-summary-forward".to_string(),
            idempotency_key: None,
            operation: "rollback".to_string(),
            expected_version_token: table.entry.version_token.clone(),
            expected_metadata_location: table.entry.metadata_location.clone(),
            new_metadata_location: target.clone(),
            requirements: vec![],
            writer: None,
            request_fingerprint: None,
        })
        .await
        .expect("inherited mixed history must stay writable when operation is rollback");
    assert_eq!(committed.table.metadata_location, target);
    {
        let state = table.backend.state.lock().await;
        for untouched in [valid_h.as_str(), old_dir_file] {
            assert_eq!(
                state
                    .read_attempts
                    .get(&(CLEANUP_BUCKET.to_string(), untouched.to_string()))
                    .copied()
                    .unwrap_or(0),
                0,
                "untouched inherited history {untouched} must not be read"
            );
        }
    }
}

#[tokio::test]
async fn metadata_history_revalidation_matches_inherited_out_of_dir_s3_uri_and_relative_forms() {
    let table = CleanupTable::new().await;
    let relative = "tables/imported-old/metadata/00001.metadata.json";
    let uri = format!("s3://{CLEANUP_BUCKET}/{relative}");
    let mut base_relative = table.metadata.clone();
    base_relative["metadata-log"] = json!([{"timestamp-ms": 1, "metadata-file": relative}]);
    let mut candidate_uri = table.metadata.clone();
    candidate_uri["metadata-log"] = json!([{"timestamp-ms": 1, "metadata-file": uri}]);
    let candidate_key = table.key("candidate-uri.metadata.json");
    assert!(
        metadata_history_locations_to_revalidate(
            &candidate_uri,
            &table.entry,
            Some((&base_relative, &table.entry, &table.entry.metadata_location)),
            &candidate_key,
        )
        .expect("inherited relative entry matched by equivalent s3 URI")
        .is_empty()
    );
    assert!(
        metadata_history_locations_to_revalidate(
            &base_relative,
            &table.entry,
            Some((&candidate_uri, &table.entry, &table.entry.metadata_location)),
            &candidate_key,
        )
        .expect("inherited s3 URI matched by equivalent relative key")
        .is_empty()
    );

    let mut candidate_new_out_of_dir = table.metadata.clone();
    candidate_new_out_of_dir["metadata-log"] = json!([
        {"timestamp-ms": 1, "metadata-file": uri},
        {"timestamp-ms": 2, "metadata-file": format!("s3://{CLEANUP_BUCKET}/tables/other/metadata/00002.metadata.json")}
    ]);
    let err = metadata_history_locations_to_revalidate(
        &candidate_new_out_of_dir,
        &table.entry,
        Some((&base_relative, &table.entry, &table.entry.metadata_location)),
        &candidate_key,
    )
    .expect_err("newly introduced out-of-directory URI must still be rejected");
    assert_matches!(err, TableCatalogStoreError::Invalid(_));
}

#[tokio::test]
async fn inline_cleanup_bounds_batch_without_sidecars_and_periodic_gc_reclaims_remainder() {
    let table = CleanupTable::new().await;
    let keys = table.seed_candidates(24).await;
    let result = table.inline(keys.clone()).await;
    assert_eq!(result.inspected, 16);
    assert_eq!(result.deleted, 16);
    assert!(result.remaining);
    table.assert_no_cleanup_sidecar_writes().await;
    for (index, key) in keys.iter().enumerate() {
        assert_eq!(table.exists(key).await, index >= 16, "wrong inline retention for {key}");
    }
    assert!(table.exists(&table.entry.metadata_location).await);
    table.periodic_gc(&keys[16..]).await;
}

#[tokio::test]
async fn inline_cleanup_tolerates_transient_delete_failure_and_periodic_gc_reclaims_it() {
    let table = CleanupTable::new().await;
    let keys = table.seed_candidates(2).await;
    table.backend.fail_delete_attempt(CLEANUP_BUCKET, &keys[0], 1).await;
    let result = table.inline(keys.clone()).await;
    assert_eq!(result.inspected, 2);
    assert_eq!(result.deleted, 1);
    assert!(result.remaining);
    assert!(table.exists(&keys[0]).await);
    assert!(!table.exists(&keys[1]).await);
    table.assert_no_cleanup_sidecar_writes().await;
    // The injected failure applies only to the first delete attempt.
    table.periodic_gc(&keys[..1]).await;
}
