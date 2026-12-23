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
    for delete_enabled in [true, false] {
        let backend = TestCatalogObjectBackend::default();
        let store = ObjectTableCatalogStore::new(backend.clone());
        let SmallFileCompaction { current, config, .. } = seed_small_file_compaction(&store, bucket).await;
        let (metadata_dir, _) = current.rsplit_once('/').expect("current metadata should have a directory");
        let history = (1..=3)
            .map(|version| format!("{metadata_dir}/{version:05}.metadata.json"))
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

        let report = store
            .commit_table_compaction(bucket, "sales", "orders", config)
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
        assert_eq!(log.len(), 2);
        assert_eq!(log[0]["metadata-file"].as_str(), Some(history[2].as_str()));
        assert_eq!(log[1]["metadata-file"].as_str(), Some(current.as_str()));

        for (index, key) in history.iter().chain([&current, &head]).enumerate() {
            assert_eq!(
                backend
                    .object_exists(bucket, key)
                    .await
                    .expect("metadata lookup should succeed"),
                !delete_enabled || index != 0,
                "unexpected retention of {key}"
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
