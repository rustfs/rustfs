// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::table_catalog::{
    ICEBERG_METADATA_DELETE_AFTER_COMMIT_ENABLED_PROPERTY, ICEBERG_METADATA_PREVIOUS_VERSIONS_MAX_PROPERTY, IdentifierSegment,
    Namespace, ObjectTableCatalogStore, TableSnapshotExpirationConfig, default_table_metadata_file_path,
    read_table_metadata_value,
};
use serde_json::{Value, json};

const BUCKET: &str = "warehouse";

struct TestTable {
    backend: TestTableCatalogObjectBackend,
    store: ObjectTableCatalogStore<TestTableCatalogObjectBackend>,
    namespace: Namespace,
    initial: RestLoadTableResponse,
}

impl TestTable {
    async fn new() -> Self {
        let backend = TestTableCatalogObjectBackend::content_addressed();
        let store = ObjectTableCatalogStore::new(backend.clone());
        let namespace = Namespace::parse("analytics").expect("namespace should parse");
        let initial = create_standard_events_table(&store, &backend, &namespace).await;
        Self {
            backend,
            store,
            namespace,
            initial,
        }
    }

    async fn seed_history(&self, older_versions: usize, other_locations: &[&str]) -> Vec<String> {
        let head = object_key(&self.initial.metadata_location);
        let (metadata_dir, _) = head.rsplit_once('/').expect("head should have a metadata directory");
        let keys = (0..older_versions)
            .map(|index| format!("{metadata_dir}/old-{index:03}.metadata.json"))
            .collect::<Vec<_>>();
        let mut history = Vec::new();
        for key in keys.iter().map(String::as_str).chain(other_locations.iter().copied()) {
            self.backend
                .put_json(BUCKET, key, json!({"table-uuid": self.initial.metadata["table-uuid"]}))
                .await;
            history.push(json!({"timestamp-ms": 1, "metadata-file": key}));
        }
        let mut metadata = self.initial.metadata.clone();
        metadata["metadata-log"] = json!(history);
        self.backend.put_json(BUCKET, &head, metadata).await;
        keys
    }

    async fn commit(&self, request: Value) -> RestCommitTableResponse {
        self.commit_with(&trusted_table_commit_backend(&self.backend), request).await
    }

    async fn commit_with(
        &self,
        commit_backend: &TableCommitObjectBackend<TestTableCatalogObjectBackend>,
        request: Value,
    ) -> RestCommitTableResponse {
        let result = commit_table_response(
            &self.store,
            commit_backend,
            BUCKET,
            &self.namespace,
            "events",
            serde_json::from_value(request).expect("standard commit request should parse"),
        )
        .await;
        commit_backend
            .finish(result)
            .await
            .expect("the standard commit should succeed")
    }

    async fn exists(&self, location: &str) -> bool {
        self.backend
            .object_exists(BUCKET, &object_key(location))
            .await
            .expect("metadata lookup should succeed")
    }
}

fn object_key(location: &str) -> String {
    crate::table_catalog::table_catalog_object_key_from_location(BUCKET, location).expect("test location must be in the bucket")
}

fn metadata_log_keys(metadata: &Value) -> Vec<String> {
    metadata["metadata-log"]
        .as_array()
        .expect("metadata log should be an array")
        .iter()
        .map(|entry| {
            object_key(
                entry["metadata-file"]
                    .as_str()
                    .expect("metadata log entry should contain a location"),
            )
        })
        .collect()
}

fn update_properties(commit_id: &str, properties: Value) -> Value {
    json!({"commit-id": commit_id, "requirements": [], "updates": [{"action": "set-properties", "updates": properties}]})
}

fn retention_properties(max: &str) -> Value {
    json!({
        ICEBERG_METADATA_PREVIOUS_VERSIONS_MAX_PROPERTY: max,
        ICEBERG_METADATA_DELETE_AFTER_COMMIT_ENABLED_PROPERTY: "true"
    })
}

#[tokio::test]
async fn sequential_standard_commits_keep_only_the_most_recent_five_versions() {
    let table = TestTable::new().await;
    let mut locations = vec![object_key(&table.initial.metadata_location)];
    for index in 0_usize..20 {
        let properties = if index == 0 {
            retention_properties("5")
        } else {
            json!({"owner": index.to_string()})
        };
        let response = table.commit(update_properties(&format!("commit-{index}"), properties)).await;
        assert_eq!(metadata_log_keys(&response.metadata), locations[index.saturating_sub(4)..]);
        locations.push(object_key(&response.metadata_location));
    }
    let entry = table
        .store
        .load_table(BUCKET, "analytics", "events")
        .await
        .expect("the catalog lookup should succeed")
        .expect("the table should exist");
    assert_eq!(Some(&entry.metadata_location), locations.last());
    for (index, location) in locations.iter().enumerate() {
        assert_eq!(table.exists(location).await, index >= 15, "unexpected retention of {location}");
    }
}

#[tokio::test]
async fn default_trims_seeded_history_to_one_hundred_without_deleting_files() {
    let table = TestTable::new().await;
    let history = table.seed_history(103, &[]).await;
    let response = table
        .commit(update_properties("default-retention", json!({"owner": "new"})))
        .await;
    let head = object_key(&table.initial.metadata_location);
    let expected = history[4..].iter().chain([&head]).cloned().collect::<Vec<_>>();
    assert_eq!(metadata_log_keys(&response.metadata), expected);
    for key in history.iter().chain([&head, &response.metadata_location]) {
        assert!(table.exists(key).await, "metadata file {key} should remain");
    }
}

#[tokio::test]
async fn zero_retention_keeps_previous_metadata_for_immediate_replay() {
    let table = TestTable::new().await;
    let sibling = "tables/sibling/metadata/00001.metadata.json";
    let data_file = "tables/table-id/data/protected.json";
    let history = table.seed_history(2, &[sibling, data_file]).await;
    let request = update_properties("zero-retention", retention_properties("0"));
    let response = table.commit(request.clone()).await;
    assert_eq!(metadata_log_keys(&response.metadata), vec![object_key(&table.initial.metadata_location)]);
    for key in &history {
        assert!(!table.exists(key).await, "metadata file {key} should be deleted");
    }
    for key in [
        sibling,
        data_file,
        &table.initial.metadata_location,
        &response.metadata_location,
    ] {
        assert!(table.exists(key).await, "protected file {key} should remain");
    }
    let replayed = table.commit(request).await;
    assert_eq!(replayed.metadata_location, response.metadata_location);
    assert_eq!(replayed.generation, response.generation);
    assert_eq!(replayed.metadata, response.metadata);
}

#[tokio::test]
async fn post_commit_cleanup_preserves_foreign_metadata_in_the_same_directory() {
    let table = TestTable::new().await;
    let head = object_key(&table.initial.metadata_location);
    let (directory, _) = head.rsplit_once('/').expect("head should have a metadata directory");
    let foreign = format!("{directory}/foreign.metadata.json");
    let history = table.seed_history(1, &[&foreign]).await;
    let mut foreign_metadata = table.initial.metadata.clone();
    foreign_metadata["table-uuid"] = json!(Uuid::new_v4().to_string());
    table.backend.put_json(BUCKET, &foreign, foreign_metadata).await;

    let response = table
        .commit(update_properties("shared-directory", retention_properties("1")))
        .await;
    assert_eq!(metadata_log_keys(&response.metadata), vec![head]);
    assert!(!table.exists(&history[0]).await, "dropped metadata owned by the table should be deleted");
    assert!(table.exists(&foreign).await, "metadata belonging to a different table should survive");
}

#[tokio::test]
async fn delete_failure_leaves_commit_successful_and_continues_cleaning_up() {
    let table = TestTable::new().await;
    let history = table.seed_history(2, &[]).await;
    table.backend.fail_delete_attempt(BUCKET, &history[0], 1).await;

    let response = table
        .commit(update_properties("delete-failure", retention_properties("1")))
        .await;
    assert_eq!(metadata_log_keys(&response.metadata), vec![object_key(&table.initial.metadata_location)]);
    assert!(table.exists(&history[0]).await);
    assert!(!table.exists(&history[1]).await);
    assert!(table.exists(&response.metadata_location).await);
}

#[tokio::test]
async fn delete_authorization_does_not_poison_the_committed_response() {
    let table = TestTable::new().await;
    let history = table.seed_history(2, &[]).await;
    let authorized_objects = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let commit_backend =
        TableCommitObjectBackend::test(table.backend.clone(), Arc::clone(&authorized_objects), Some(history[0].clone()));

    let response = table
        .commit_with(&commit_backend, update_properties("delete-denied", retention_properties("1")))
        .await;
    assert_eq!(metadata_log_keys(&response.metadata), vec![object_key(&table.initial.metadata_location)]);
    assert!(
        authorized_objects
            .lock()
            .await
            .contains(&(history[0].clone(), S3Action::DeleteObjectAction))
    );
    assert!(table.exists(&history[0]).await);
    assert!(!table.exists(&history[1]).await);
    assert!(table.exists(&response.metadata_location).await);
}

#[tokio::test]
async fn snapshot_expiration_commit_trims_and_deletes_dropped_metadata() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = ObjectTableCatalogStore::new(backend.clone());
    let namespace = Namespace::parse("analytics").expect("namespace should parse");
    let table = IdentifierSegment::parse("events").expect("table name should parse");
    let old = default_table_metadata_file_path(&namespace, &table, "00001.metadata.json");
    let current = default_table_metadata_file_path(&namespace, &table, "00002.metadata.json");
    seed_object_table_for_metadata_maintenance(&store, &backend, BUCKET, &namespace, &table, current.clone()).await;

    let mut metadata = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");
    metadata["properties"] = retention_properties("1");
    metadata["last-updated-ms"] = json!(2000);
    metadata["last-sequence-number"] = json!(2);
    metadata["metadata-log"] = json!([{"timestamp-ms": 500, "metadata-file": old}]);
    metadata["current-snapshot-id"] = json!(20);
    metadata["refs"] = json!({"main": {"snapshot-id": 20, "type": "branch"}});
    metadata["snapshot-log"] = json!([
        {"timestamp-ms": 1000, "snapshot-id": 10},
        {"timestamp-ms": 2000, "snapshot-id": 20}
    ]);
    let mut snapshots = Vec::new();
    for (snapshot_id, sequence_number, timestamp) in [(10, 1, 1000), (20, 2, 2000)] {
        let manifest_list = format!("s3://warehouse/tables/table-id/metadata/snap-{snapshot_id}.avro");
        let data_file = format!("s3://warehouse/tables/table-id/data/part-{snapshot_id}.parquet");
        seed_test_snapshot_manifest(
            &backend,
            BUCKET,
            &manifest_list,
            snapshot_id,
            sequence_number,
            &[(&data_file, 0, 1, snapshot_id, sequence_number)],
        )
        .await;
        snapshots.push(json!({"snapshot-id": snapshot_id, "sequence-number": sequence_number,
            "timestamp-ms": timestamp, "manifest-list": manifest_list, "summary": {"operation": "append"}, "schema-id": 0}));
    }
    metadata["snapshots"] = json!(snapshots);
    backend.put_json(BUCKET, &current, metadata).await;
    backend.put_json(BUCKET, &old, json!({"table-uuid": "table-uuid"})).await;

    let plan = store
        .plan_table_snapshot_expiration(
            BUCKET,
            "analytics",
            "events",
            TableSnapshotExpirationConfig {
                min_snapshots_to_keep: 1,
                max_snapshot_age_ms: 1,
            },
        )
        .await
        .expect("snapshot expiration plan should build");
    let result = commit_table_snapshot_expiration_response(
        &store,
        &trusted_table_commit_backend(&backend),
        BUCKET,
        &namespace,
        "events",
        plan,
    )
    .await
    .expect("snapshot expiration should publish");
    assert_eq!(result.expired_snapshot_ids, vec![10]);
    let head = result
        .committed_metadata_location
        .expect("snapshot expiration should report the committed head");
    let metadata = read_table_metadata_value(&backend, BUCKET, &head)
        .await
        .expect("head should be readable")
        .expect("head should exist");
    assert_eq!(metadata_log_keys(&metadata), vec![current.clone()]);
    assert!(
        !backend
            .object_exists(BUCKET, &old)
            .await
            .expect("dropped metadata lookup should succeed")
    );
    assert!(
        backend
            .object_exists(BUCKET, &current)
            .await
            .expect("retained metadata lookup should succeed")
    );
}

#[tokio::test]
async fn standard_commit_replay_rebuilds_the_same_trimmed_log() {
    let table = TestTable::new().await;
    let history = table.seed_history(2, &[]).await;
    let request = update_properties("replay-trimmed", retention_properties("1"));
    let committed = table.commit(request.clone()).await;
    assert_eq!(metadata_log_keys(&committed.metadata), vec![object_key(&table.initial.metadata_location)]);
    for key in &history {
        assert!(!table.exists(key).await, "dropped metadata file {key} should be deleted");
    }

    let replayed = table.commit(request).await;
    assert_eq!(replayed.commit_id, committed.commit_id);
    assert_eq!(replayed.metadata_location, committed.metadata_location);
    assert_eq!(replayed.generation, committed.generation);
    assert_eq!(replayed.version_token, committed.version_token);
    assert_eq!(replayed.metadata, committed.metadata);
}

#[tokio::test]
async fn standard_commit_accepts_only_exact_retries_of_legacy_untrimmed_metadata() {
    let table = TestTable::new().await;
    table.seed_history(104, &[]).await;
    let entry = table
        .store
        .load_table(BUCKET, "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let previous_metadata = read_table_metadata_json(&table.backend, BUCKET, &entry.metadata_location)
        .await
        .expect("previous metadata should load");
    let previous_location = table_metadata_location_for_client(BUCKET, &entry.metadata_location);
    let previous_timestamp = previous_metadata["last-updated-ms"]
        .as_i64()
        .expect("previous metadata needs a timestamp");
    let commit_id = "11111111-1111-4111-8111-111111111111";
    let request = update_properties(commit_id, json!({"owner": "original"}));
    let exact: RestCommitTableRequest = serde_json::from_value(request.clone()).expect("exact retry should parse");
    let mutated: RestCommitTableRequest =
        serde_json::from_value(update_properties(commit_id, json!({"owner": "changed"}))).expect("mutated retry should parse");
    let mut legacy_metadata =
        apply_table_commit_updates_at(previous_metadata.clone(), &exact.updates, &previous_location, previous_timestamp + 1)
            .expect("commit metadata should build");
    let mut legacy_log = previous_metadata["metadata-log"]
        .as_array()
        .expect("seeded log should be an array")
        .clone();
    legacy_log.push(json!({"timestamp-ms": previous_timestamp, "metadata-file": previous_location}));
    assert_eq!(legacy_log.len(), 105);
    legacy_metadata["metadata-log"] = json!(legacy_log);
    let generated_location = crate::table_catalog::table_metadata_file_path_for_entry(
        &entry,
        &next_metadata_file_name(entry.generation + 1, commit_id),
    )
    .expect("generated metadata path should be valid");
    table
        .backend
        .put_json(BUCKET, &generated_location, legacy_metadata.clone())
        .await;

    assert_eq!(
        compare_generated_metadata_with_standard_commit(&legacy_metadata, &previous_metadata, &exact.updates, &previous_location)
            .expect("exact retry should match generated legacy metadata"),
        GeneratedMetadataComparison::MatchingCommit
    );
    let error = compare_generated_metadata_with_standard_commit(
        &legacy_metadata,
        &previous_metadata,
        &mutated.updates,
        &previous_location,
    )
    .expect_err("mutated retry should conflict with generated legacy metadata");
    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));

    let expected_client_metadata = table_metadata_for_client(BUCKET, legacy_metadata);
    let committed = table.commit(request.clone()).await;
    assert_eq!(object_key(&committed.metadata_location), generated_location);
    assert_eq!(committed.metadata, expected_client_metadata);
    let replayed = table.commit(request).await;
    assert_eq!(replayed.metadata_location, committed.metadata_location);
    assert_eq!(replayed.generation, committed.generation);
    assert_eq!(replayed.metadata, expected_client_metadata);

    let error = commit_table_response(
        &table.store,
        &trusted_table_commit_backend(&table.backend),
        BUCKET,
        &table.namespace,
        "events",
        mutated,
    )
    .await
    .expect_err("mutated retry should conflict with the published legacy commit");
    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
}
