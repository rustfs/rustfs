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
    for retention_enabled in [false, true] {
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
        let publication = if retention_enabled {
            TableCommitObjectBackend::trusted(backend.clone())
        } else {
            TableCommitObjectBackend::rolling_upgrade(backend.clone())
        };
        let result = commit_table_snapshot_expiration_response(&store, &publication, BUCKET, &namespace, "events", plan)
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
        let expected_log = if retention_enabled {
            vec![current.clone()]
        } else {
            vec![old.clone(), current.clone()]
        };
        assert_eq!(metadata_log_keys(&metadata), expected_log);
        assert_eq!(
            backend
                .object_exists(BUCKET, &old)
                .await
                .expect("dropped metadata lookup should succeed"),
            !retention_enabled
        );
        if !retention_enabled {
            assert_no_cleanup_sidecar_writes(&backend).await;
            let entry = store
                .load_table(BUCKET, "analytics", "events")
                .await
                .expect("read table")
                .expect("table exists");
            let prefix = store.paths.commit_log_entries_prefix(BUCKET, &entry.table_id);
            let state = backend.state.lock().await;
            let logs = state
                .objects
                .iter()
                .filter(|((bucket, key), _)| bucket == store.catalog_bucket() && key.starts_with(&prefix))
                .collect::<Vec<_>>();
            assert_eq!(logs.len(), 1);
            let baseline: BaselineCommitLog =
                serde_json::from_slice(&logs[0].1.data).expect("strict baseline reader accepts expiration log");
            assert_eq!(baseline.status, crate::table_catalog::CommitLogStatus::Committed);
            assert_eq!(baseline.new_metadata_location, head);
        }
        assert!(
            backend
                .object_exists(BUCKET, &current)
                .await
                .expect("retained metadata lookup should succeed")
        );
        if retention_enabled {
            let publication = trusted_table_commit_backend(&backend);
            let request = update_properties("advance-after-expiration", json!({"owner": "next"}));
            let commit = commit_table_response(
                &store,
                &publication,
                BUCKET,
                &namespace,
                "events",
                serde_json::from_value(request).expect("commit request"),
            )
            .await;
            publication.finish(commit).await.expect("advance past expiration");
            assert!(!backend.object_exists(BUCKET, &current).await.expect("obsolete metadata"));
            let plan = store
                .plan_table_metadata_maintenance(BUCKET, "analytics", "events", 0)
                .await
                .expect("periodic maintenance after expiration");
            assert!(!plan.retained_metadata_locations.contains(&current));
        }
    }
}

#[tokio::test]
async fn standard_commit_ignores_inferred_rollback_operation_on_mixed_history() {
    for retention_enabled in [false, true] {
        let table = TestTable::new().await;
        let warehouse = table.initial.metadata["location"].as_str().expect("table location");
        let head = object_key(&table.initial.metadata_location);
        let (metadata_dir, _) = head.rsplit_once('/').expect("head metadata directory");
        let v0 = format!("{metadata_dir}/00000-initial.metadata.json");
        let old_dir_file = "tables/imported-old/metadata/00001.metadata.json";
        let manifest = format!("{warehouse}/metadata/snap-10.avro");
        let data = format!("{warehouse}/data/part-10.parquet");
        seed_test_snapshot_manifest(&table.backend, BUCKET, &manifest, 10, 1, &[(&data, 0, 1, 10, 1)]).await;
        table.backend.put_json(BUCKET, &v0, table.initial.metadata.clone()).await;
        let mut head_metadata = table.initial.metadata.clone();
        head_metadata["last-sequence-number"] = json!(1);
        head_metadata["current-snapshot-id"] = json!(10);
        head_metadata["snapshots"] = json!([{
            "snapshot-id": 10,
            "sequence-number": 1,
            "timestamp-ms": 1000,
            "manifest-list": manifest,
            "summary": {"operation": "rollback"}
        }]);
        head_metadata["refs"] = json!({"main": {"type": "branch", "snapshot-id": 10}});
        head_metadata["metadata-log"] = json!([
            {"timestamp-ms": 1, "metadata-file": old_dir_file},
            {"timestamp-ms": 2, "metadata-file": v0}
        ]);
        table.backend.put_json(BUCKET, &head, head_metadata).await;

        let backend = || {
            if retention_enabled {
                trusted_table_commit_backend(&table.backend)
            } else {
                TableCommitObjectBackend::rolling_upgrade(table.backend.clone())
            }
        };
        let entry_path = table.store.paths.table_entry_path(
            BUCKET,
            &table.namespace,
            &IdentifierSegment::parse("events").expect("table name"),
        );
        let request = update_properties("after-rollback-snapshot", json!({"owner": "b"}));
        table.backend.state.lock().await.read_attempts.clear();

        // Fail the table pointer write once so both standard_commit and staged replay are exercised.
        table.backend.fail_next_put(table.store.catalog_bucket(), &entry_path).await;
        retry_result_with(&table, &backend(), request.clone())
            .await
            .expect_err("pointer write should fail after staging");

        let b = table.commit_with(&backend(), request).await;
        assert_eq!(b.metadata["properties"]["owner"], "b");
        assert_eq!(metadata_log_keys(&b.metadata), vec![old_dir_file.to_string(), v0.clone(), head]);
        let state = table.backend.state.lock().await;
        for untouched in [old_dir_file, v0.as_str()] {
            assert_eq!(
                state
                    .read_attempts
                    .get(&(BUCKET.to_string(), untouched.to_string()))
                    .copied()
                    .unwrap_or(0),
                0,
                "inferred rollback standard commit must not read untouched history {untouched}"
            );
        }
    }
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

async fn retry_result(table: &TestTable, request: Value) -> S3Result<RestCommitTableResponse> {
    retry_result_with(table, &trusted_table_commit_backend(&table.backend), request).await
}

async fn retry_result_with(
    table: &TestTable,
    backend: &TableCommitObjectBackend<TestTableCatalogObjectBackend>,
    request: Value,
) -> S3Result<RestCommitTableResponse> {
    let result = commit_table_response(
        &table.store,
        backend,
        BUCKET,
        &table.namespace,
        "events",
        serde_json::from_value(request).expect("request should parse"),
    )
    .await;
    backend.finish(result).await
}

#[tokio::test]
async fn body_commit_ids_replay_after_base_and_target_metadata_are_deleted() {
    let table = TestTable::new().await;
    let mut requests = Vec::new();
    for index in 1..=20 {
        let properties = if index == 1 {
            retention_properties("5")
        } else {
            json!({"owner": index.to_string()})
        };
        let request = update_properties(&format!("historical-{index}"), properties);
        table.commit(request.clone()).await;
        requests.push(request);
    }
    assert!(!table.exists(&table.initial.metadata_location).await);
    for index in [20, 16, 15, 1] {
        let replay = table.commit(requests[index - 1].clone()).await;
        assert_eq!(replay.generation, 21);
        assert_eq!(replay.commit_id, format!("historical-{index}"));
        assert_eq!(replay.metadata["properties"]["owner"], "20");
    }
    for index in [15, 1] {
        let mut mutated = requests[index - 1].clone();
        mutated["updates"][0]["updates"]["owner"] = json!("mutated");
        let error = retry_result(&table, mutated)
            .await
            .expect_err("mutated historical request must conflict");
        assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    }
}

#[tokio::test]
async fn body_idempotency_key_replays_after_base_metadata_is_deleted() {
    let table = TestTable::new().await;
    let request = json!({
        "idempotency-key": "A",
        "updates": [{"action": "set-properties", "updates": retention_properties("1")}]
    });
    let a = table.commit(request.clone()).await;
    let b = table
        .commit(json!({
            "idempotency-key": "B",
            "updates": [{"action": "set-properties", "updates": {"owner": "new"}}]
        }))
        .await;
    assert!(!table.exists(&table.initial.metadata_location).await);
    let replay = table.commit(request.clone()).await;
    assert_eq!(replay.commit_id, a.commit_id);
    assert_eq!(replay.generation, b.generation);
    let mut mutated = request;
    mutated["expected-version-token"] = json!("changed");
    assert_eq!(
        retry_result(&table, mutated)
            .await
            .expect_err("mutated idempotency retry")
            .status_code(),
        Some(StatusCode::CONFLICT)
    );
}

#[tokio::test]
async fn staged_fingerprint_requires_the_original_request_and_full_base_validation() {
    let table = TestTable::new().await;
    let request = update_properties("staged", json!({"owner": "original"}));
    let current = table
        .store
        .load_table(BUCKET, "analytics", "events")
        .await
        .expect("catalog read")
        .expect("table");
    let path =
        table
            .store
            .paths
            .table_entry_path(BUCKET, &table.namespace, &IdentifierSegment::parse("events").expect("table name"));
    table.backend.fail_next_put(table.store.catalog_bucket(), &path).await;
    retry_result(&table, request.clone())
        .await
        .expect_err("pointer write should fail after staging");
    let staged = table
        .store
        .get_commit_by_id(BUCKET, &current.table_id, "staged")
        .await
        .expect("commit lookup")
        .expect("staged commit");
    assert_eq!(staged.status, crate::table_catalog::CommitLogStatus::Staged);
    assert!(staged.request_fingerprint.is_some());

    let mut mutated = request.clone();
    mutated["updates"][0]["updates"]["owner"] = json!("changed");
    assert_eq!(
        retry_result(&table, mutated)
            .await
            .expect_err("mutated staged retry")
            .status_code(),
        Some(StatusCode::CONFLICT)
    );
    table
        .backend
        .delete_object(BUCKET, &current.metadata_location)
        .await
        .expect("delete required base");
    retry_result(&table, request)
        .await
        .expect_err("exact staged retry still needs the base metadata");
    assert_eq!(
        table
            .store
            .load_table(BUCKET, "analytics", "events")
            .await
            .expect("catalog read")
            .expect("table")
            .version_token,
        current.version_token
    );
}

struct PauseMetadataDeleteAuthorization {
    candidate: String,
    started: Arc<tokio::sync::Notify>,
    resume: Arc<tokio::sync::Notify>,
}

impl TableCommitRequestAuthorizer for PauseMetadataDeleteAuthorization {
    fn authorize_s3_actions<'a>(
        &'a mut self,
        _bucket: &'a str,
        object: &'a str,
        actions: &'a [S3Action],
    ) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            if object == self.candidate && actions.contains(&S3Action::DeleteObjectAction) {
                self.started.notify_one();
                self.resume.notified().await;
            }
            Ok(())
        })
    }

    fn authorize_warehouse_location<'a>(&'a self, _bucket: &'a str, _location: &'a str) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

async fn rollback(table: &TestTable, target: &str, version_token: String) -> S3Result<RestCommitTableResponse> {
    let backend = trusted_table_commit_backend(&table.backend);
    let result = rollback_table_response(
        &table.store,
        &backend,
        BUCKET,
        &table.namespace,
        "events",
        RollbackTableRequest {
            metadata_location: target.to_string(),
            version_token,
            commit_id: None,
            idempotency_key: None,
        },
    )
    .await;
    backend.finish(result).await
}

#[tokio::test]
async fn cleanup_rechecks_the_head_after_delete_authorization_pauses() {
    for rollback_to_initial in [true, false] {
        let table = TestTable::new().await;
        let a = table.commit(update_properties("race-a", retention_properties("1"))).await;
        let started = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let mut backend = TableCommitObjectBackend::for_authorizer(
            table.backend.clone(),
            PauseMetadataDeleteAuthorization {
                candidate: object_key(&table.initial.metadata_location),
                started: Arc::clone(&started),
                resume: Arc::clone(&resume),
            },
        );
        backend.metadata_log_retention_fleet_confirmed = true;
        let b = table.commit_with(&backend, update_properties("race-b", json!({"owner": "b"})));
        let newer_publication = async {
            started.notified().await;
            let live = table
                .store
                .load_table(BUCKET, "analytics", "events")
                .await
                .expect("catalog read")
                .expect("table");
            assert_eq!(live.generation, a.generation + 1, "B is visible before cleanup authorizes a delete");
            let published = if rollback_to_initial {
                rollback(&table, &table.initial.metadata_location, live.version_token)
                    .await
                    .expect("rollback to V0")
            } else {
                table
                    .commit(update_properties(
                        "race-disable",
                        json!({
                            ICEBERG_METADATA_DELETE_AFTER_COMMIT_ENABLED_PROPERTY: "false"
                        }),
                    ))
                    .await
            };
            let loaded = load_table_response(&table.store, &table.backend, BUCKET, &table.namespace, "events")
                .await
                .expect("table remains readable while B waits");
            assert_eq!(loaded.metadata_location, published.metadata_location);
            resume.notify_one();
            published
        };
        let (b, newer) = tokio::time::timeout(StdDuration::from_secs(10), async { tokio::join!(b, newer_publication) })
            .await
            .expect("newer publication must not wait for B's IAM check");
        assert_eq!(b.generation, a.generation + 1);
        assert!(table.exists(&table.initial.metadata_location).await);
        let loaded = load_table_response(&table.store, &table.backend, BUCKET, &table.namespace, "events")
            .await
            .expect("table remains readable after B completes");
        assert_eq!(loaded.metadata_location, newer.metadata_location);
    }
}

async fn update_metadata_location(
    table: &TestTable,
    backend: &TableCommitObjectBackend<TestTableCatalogObjectBackend>,
    request: UpdateTableMetadataLocationRequest,
) -> S3Result<TableMetadataLocationResponse> {
    let result =
        update_table_metadata_location_response(&table.store, backend, BUCKET, &table.namespace, "events", request).await;
    backend.finish(result).await
}

#[tokio::test]
async fn explicit_metadata_publication_rejects_missing_direct_history_and_preserves_backup_eligibility() {
    for operation in ["rollback", "update-metadata-location", "commit"] {
        for delete_enabled in [true, false] {
            let table = TestTable::new().await;
            let a = table
                .commit(update_properties(
                    "rollback-a",
                    json!({
                        ICEBERG_METADATA_PREVIOUS_VERSIONS_MAX_PROPERTY: "1",
                        ICEBERG_METADATA_DELETE_AFTER_COMMIT_ENABLED_PROPERTY: delete_enabled.to_string(),
                    }),
                ))
                .await;
            let b = table.commit(update_properties("rollback-b", json!({"owner": "b"}))).await;
            assert_eq!(table.exists(&table.initial.metadata_location).await, !delete_enabled);
            table
                .store
                .create_object_catalog_backup(BUCKET, None)
                .await
                .expect("B should be backup eligible");

            let result = match operation {
                "rollback" => rollback(&table, &a.metadata_location, b.version_token.clone())
                    .await
                    .map(|response| response.metadata_location),
                "update-metadata-location" => update_metadata_location(
                    &table,
                    &trusted_table_commit_backend(&table.backend),
                    UpdateTableMetadataLocationRequest {
                        metadata_location: a.metadata_location.clone(),
                        version_token: b.version_token.clone(),
                        commit_id: Some("native-history".to_string()),
                        idempotency_key: None,
                    },
                )
                .await
                .map(|response| response.metadata_location),
                _ => retry_result(
                    &table,
                    json!({
                        "commit-id": "explicit-history",
                        "expected-version-token": b.version_token,
                        "expected-metadata-location": b.metadata_location,
                        "new-metadata-location": a.metadata_location,
                    }),
                )
                .await
                .map(|response| response.metadata_location),
            };
            let expected = if delete_enabled {
                assert_eq!(result.expect_err("A refers to the deleted V0").status_code(), Some(StatusCode::CONFLICT));
                b.metadata_location
            } else {
                assert_eq!(result.expect("A still has its direct history"), a.metadata_location);
                a.metadata_location
            };
            let loaded = load_table_response(&table.store, &table.backend, BUCKET, &table.namespace, "events")
                .await
                .expect("table should load after publication attempt");
            assert_eq!(loaded.metadata_location, expected, "unexpected head after {operation}");
            if delete_enabled {
                let entry = table
                    .store
                    .load_table(BUCKET, "analytics", "events")
                    .await
                    .expect("catalog read")
                    .expect("table exists");
                assert_eq!(entry.version_token, b.version_token);
            }
            table
                .store
                .create_object_catalog_backup(BUCKET, None)
                .await
                .expect("live table should remain backup eligible");
        }
    }
}

#[tokio::test]
async fn large_history_trim_bounds_inline_cleanup_without_sidecars_and_skips_denied_objects() {
    let table = TestTable::new().await;
    let history = table.seed_history(40, &[]).await;
    let authorized_objects = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let authorizer =
        TableCommitObjectBackend::test(table.backend.clone(), Arc::clone(&authorized_objects), Some(history[0].clone()));
    let response = table
        .commit_with(&authorizer, update_properties("bounded", retention_properties("1")))
        .await;
    assert_eq!(metadata_log_keys(&response.metadata), vec![object_key(&table.initial.metadata_location)]);
    assert!(table.exists(&response.metadata_location).await);
    {
        let state = table.backend.state.lock().await;
        for attempts in [&state.read_attempts, &state.delete_attempts] {
            for (index, key) in history.iter().enumerate() {
                assert_eq!(
                    attempts.get(&(BUCKET.to_string(), key.clone())).copied().unwrap_or(0),
                    usize::from((1..16).contains(&index)),
                    "wrong number of inline attempts for {key}",
                );
            }
        }
    }
    {
        let authorized = authorized_objects.lock().await;
        assert!(authorized.contains(&(history[0].clone(), S3Action::DeleteObjectAction)));
        for key in &history[16..] {
            assert!(
                !authorized.iter().any(|(object, _)| object == key),
                "overflow candidate {key} was authorized inline"
            );
        }
    }
    assert_no_cleanup_sidecar_writes(&table.backend).await;
    for (index, key) in history.iter().enumerate() {
        assert_eq!(table.exists(key).await, index == 0 || index >= 16, "wrong retention for {key}");
    }
}

#[tokio::test]
async fn cleanup_retains_metadata_for_a_long_lived_tag() {
    let table = TestTable::new().await;
    let warehouse = table.initial.metadata["location"].as_str().expect("table location");
    let mut versions = Vec::new();
    let data_10 = format!("{warehouse}/data/part-10.parquet");
    for (snapshot, sequence) in [(10, 1), (11, 2)] {
        let manifest = format!("{warehouse}/metadata/snap-{snapshot}.avro");
        let data = format!("{warehouse}/data/part-{snapshot}.parquet");
        let files: Vec<(&str, i32, i32, i64, i64)> = if snapshot == 10 {
            vec![(&data_10, 0, 1, 10, 1)]
        } else {
            vec![(&data_10, 0, 0, 10, 1), (&data, 0, 1, 11, 2)]
        };
        seed_test_snapshot_manifest(&table.backend, BUCKET, &manifest, snapshot, sequence, &files).await;
        let mut updates = vec![
            json!({"action": "add-snapshot", "snapshot": {
                "snapshot-id": snapshot, "sequence-number": sequence, "timestamp-ms": sequence * 1000,
                "manifest-list": manifest, "summary": {"operation": "append"}
            }}),
            json!({"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": snapshot, "type": "branch"}),
        ];
        if snapshot == 10 {
            updates.push(json!({"action": "set-snapshot-ref", "ref-name": "audit", "snapshot-id": snapshot, "type": "tag"}));
        } else {
            updates[0]["snapshot"]["parent-snapshot-id"] = json!(10);
        }
        versions.push(
            table
                .commit(json!({"commit-id": format!("tag-{snapshot}"), "updates": updates}))
                .await,
        );
    }
    let tagged = object_key(&versions[0].metadata_location);
    let head = table.commit(update_properties("tag-trim", retention_properties("1"))).await;
    assert_eq!(head.metadata["refs"]["audit"]["snapshot-id"], 10);
    assert!(!metadata_log_keys(&head.metadata).contains(&tagged));
    assert!(table.exists(&tagged).await);
    assert!(!table.exists(&table.initial.metadata_location).await);
    let plan = table
        .store
        .plan_table_metadata_maintenance(BUCKET, "analytics", "events", 0)
        .await
        .expect("plan should classify eligible metadata");
    assert!(plan.retained_metadata_locations.contains(&tagged));
    assert!(plan.object_reports.iter().any(|report| {
        report.metadata_location == tagged
            && report
                .reasons
                .contains(&crate::table_catalog::TableMetadataMaintenanceReason::ProtectedSnapshotRef)
    }));
}

async fn seed_explicit_commit_target(table: &TestTable) -> (crate::table_catalog::TableEntry, Value) {
    seed_named_explicit_commit_target(table, "explicit.metadata.json").await
}

async fn seed_named_explicit_commit_target(table: &TestTable, filename: &str) -> (crate::table_catalog::TableEntry, Value) {
    let entry = table
        .store
        .load_table(BUCKET, "analytics", "events")
        .await
        .expect("catalog read")
        .expect("table");
    let candidate = crate::table_catalog::table_metadata_file_path_for_entry(&entry, filename).expect("new metadata location");
    let mut metadata = table.initial.metadata.clone();
    metadata["properties"] = retention_properties("1");
    metadata["metadata-log"] = json!([{
        "metadata-file": table.initial.metadata_location,
        "timestamp-ms": table.initial.metadata["last-updated-ms"]
    }]);
    table.backend.put_json(BUCKET, &candidate, metadata).await;
    let request = json!({
        "commit-id": "explicit-commit",
        "expected-version-token": entry.version_token,
        "expected-metadata-location": entry.metadata_location,
        "new-metadata-location": candidate
    });
    (entry, request)
}

#[tokio::test]
async fn explicit_metadata_commit_replays_after_its_previous_version_is_deleted() {
    let table = TestTable::new().await;
    let (entry, request) = seed_explicit_commit_target(&table).await;
    let explicit = table.commit(request.clone()).await;
    let log = table
        .store
        .get_commit_by_id(BUCKET, &entry.table_id, &explicit.commit_id)
        .await
        .expect("read explicit commit log")
        .expect("commit exists");
    assert!(log.request_fingerprint.is_some());

    let standard = table.commit(update_properties("advance", json!({"owner": "current"}))).await;
    assert!(!table.exists(&table.initial.metadata_location).await);
    let replay = table.commit(request.clone()).await;
    assert_eq!(replay.commit_id, explicit.commit_id);
    assert_eq!(replay.generation, standard.generation);
    assert_eq!(replay.metadata_location, standard.metadata_location);
    let mut changed = request;
    changed["writer"] = json!("changed");
    let error = retry_result(&table, changed)
        .await
        .expect_err("fingerprint must reject a changed request");
    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
}

#[tokio::test]
async fn explicit_commit_retry_with_changed_idempotency_key_conflicts_after_retention() {
    let table = TestTable::new().await;
    let (_, mut request) = seed_named_explicit_commit_target(&table, "exp-a.metadata.json").await;
    request["commit-id"] = json!("exp-a");
    request["idempotency-key"] = json!("original-key");
    let a = table.commit(request.clone()).await;
    table.commit(update_properties("exp-b", json!({"owner": "b"}))).await;
    table.commit(update_properties("exp-c", json!({"owner": "c"}))).await;
    assert!(!table.exists(&table.initial.metadata_location).await);
    assert!(!table.exists(&a.metadata_location).await);

    let mut changed = request.clone();
    changed.as_object_mut().expect("request object").remove("idempotency-key");
    request["idempotency-key"] = json!("other-key");
    for changed in [changed, request] {
        let error = retry_result(&table, changed)
            .await
            .expect_err("changed idempotency key must conflict before reading deleted metadata");
        assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    }
}

#[tokio::test]
async fn external_catalog_sync_replays_live_head_after_retention_without_reverting_bridge() {
    for retention_enabled in [true, false] {
        let table = TestTable::new().await;
        let (entry, explicit_request) = seed_named_explicit_commit_target(&table, "sync-a.metadata.json").await;
        let a_key = explicit_request["new-metadata-location"]
            .as_str()
            .expect("candidate location")
            .to_string();
        let request = ExternalCatalogBridgeSyncRequest {
            catalog: "glue".to_string(),
            external_catalog_id: Some("glue-prod".to_string()),
            external_namespace: "analytics".to_string(),
            external_table: "events".to_string(),
            external_table_uuid: Some(entry.table_uuid.clone()),
            metadata_location: a_key.clone(),
            external_version_token: Some("glue-v2".to_string()),
            expected_version_token: Some(entry.version_token),
            expected_metadata_location: Some(entry.metadata_location),
            commit_id: Some("sync-a".to_string()),
            idempotency_key: None,
            policy_mode: Some("rustfs-authoritative".to_string()),
            credential_mode: Some("rustfs-table-credentials".to_string()),
            rollback_strategy: Some("retain-current-pointer".to_string()),
            properties: BTreeMap::new(),
        };
        let run_sync = |request: ExternalCatalogBridgeSyncRequest| {
            let table = &table;
            async move {
                let backend = if retention_enabled {
                    trusted_table_commit_backend(&table.backend)
                } else {
                    TableCommitObjectBackend::rolling_upgrade(table.backend.clone())
                };
                let result = sync_external_catalog_bridge_response(
                    &table.store,
                    &backend,
                    BUCKET,
                    &table.namespace,
                    "events",
                    request,
                    true,
                )
                .await;
                backend.finish(result).await
            }
        };
        if retention_enabled {
            let mut invalid_bridge = request.clone();
            invalid_bridge.policy_mode = Some("invalid".to_string());
            let err = run_sync(invalid_bridge)
                .await
                .expect_err("invalid bridge parameters must fail before table commit");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
            assert!(
                table
                    .store
                    .get_commit_by_id(BUCKET, &entry.table_id, "sync-a")
                    .await
                    .expect("read sync log after invalid bridge")
                    .is_none(),
                "invalid bridge request must not persist a commit log or fingerprint"
            );
        }
        let a = run_sync(request.clone()).await.expect("publish sync A");
        assert_eq!(object_key(&a.table.metadata_location), a_key);
        let log = table
            .store
            .get_commit_by_id(BUCKET, &entry.table_id, "sync-a")
            .await
            .expect("read sync log")
            .expect("sync log exists");
        assert_eq!(log.request_fingerprint.is_some(), retention_enabled);
        if !retention_enabled {
            continue;
        }

        // Updating the bridge via PUT /bridge on the same head A must not be overwritten by a replay of sync A.
        put_external_catalog_bridge_response(
            &table.store,
            BUCKET,
            &table.namespace,
            "events",
            ExternalCatalogBridgeRequest {
                catalog: "glue".to_string(),
                external_catalog_id: Some("glue-prod".to_string()),
                external_namespace: "analytics".to_string(),
                external_table: "events".to_string(),
                external_table_uuid: Some(entry.table_uuid.clone()),
                metadata_location: Some(a_key.clone()),
                external_version_token: Some("glue-v2-updated".to_string()),
                policy_mode: Some("rustfs-authoritative".to_string()),
                credential_mode: Some("rustfs-table-credentials".to_string()),
                sync_mode: Some("manual".to_string()),
                properties: BTreeMap::new(),
            },
        )
        .await
        .expect("manual PUT /bridge on same head A should succeed");
        let same_head_bridge = table
            .store
            .get_external_catalog_bridge(BUCKET, "analytics", "events")
            .await
            .expect("read same-head bridge after manual PUT")
            .expect("bridge exists");
        assert_eq!(same_head_bridge.external_version_token.as_deref(), Some("glue-v2-updated"));
        assert_eq!(same_head_bridge.last_synced_metadata_location, None);
        let same_head_replay = run_sync(request.clone()).await.expect("replay A on same head");
        assert_eq!(same_head_replay.table.metadata_location, a.table.metadata_location);
        assert_eq!(
            table
                .store
                .get_external_catalog_bridge(BUCKET, "analytics", "events")
                .await
                .expect("read same-head bridge"),
            Some(same_head_bridge)
        );

        let b = table.commit(update_properties("sync-b", json!({"owner": "b"}))).await;
        assert!(table.exists(&a_key).await);
        let mut bridge = table
            .store
            .get_external_catalog_bridge(BUCKET, "analytics", "events")
            .await
            .expect("read bridge")
            .expect("bridge exists");
        let b_key = object_key(&b.metadata_location);
        bridge.metadata_location = Some(b_key.clone());
        bridge.last_synced_metadata_location = Some(b_key.clone());
        bridge.external_version_token = Some("glue-v3".to_string());
        let bridge = table
            .store
            .put_external_catalog_bridge(bridge)
            .await
            .expect("publish newer bridge state");

        let replay = run_sync(request.clone()).await.expect("replay A after B");
        assert_eq!(replay.table.metadata_location, b.metadata_location);
        assert_eq!(replay.table.metadata, b.metadata);
        assert_eq!(
            replay
                .bridge
                .bridge
                .expect("bridge state")
                .last_synced_metadata_location
                .as_deref(),
            Some(b_key.as_str())
        );
        assert_eq!(
            table
                .store
                .get_external_catalog_bridge(BUCKET, "analytics", "events")
                .await
                .expect("read live bridge"),
            Some(bridge.clone())
        );

        let c = table.commit(update_properties("sync-c", json!({"owner": "c"}))).await;
        assert!(!table.exists(&a_key).await);
        assert!(!table.exists(&table.initial.metadata_location).await);
        let replay = run_sync(request.clone()).await.expect("replay A after retention");
        assert_eq!(replay.table.metadata_location, c.metadata_location);
        assert_eq!(replay.table.metadata, c.metadata);
        assert_eq!(
            table
                .store
                .get_external_catalog_bridge(BUCKET, "analytics", "events")
                .await
                .expect("read live bridge"),
            Some(bridge)
        );

        let mut changed = request;
        changed.external_version_token = Some("different-version".to_string());
        let error = run_sync(changed).await.expect_err("changed bridge sync must conflict");
        assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    }
}

#[tokio::test]
async fn rollback_replays_live_head_after_retention_and_respects_rolling_upgrade_gate() {
    for retention_enabled in [true, false] {
        let table = TestTable::new().await;
        let (entry, explicit_request) = seed_named_explicit_commit_target(&table, "rb-a.metadata.json").await;
        let request = RollbackTableRequest {
            metadata_location: explicit_request["new-metadata-location"]
                .as_str()
                .expect("candidate location")
                .to_string(),
            version_token: entry.version_token,
            commit_id: Some("rb-a".to_string()),
            idempotency_key: None,
        };
        let run_rollback = |request: RollbackTableRequest| {
            let table = &table;
            async move {
                let backend = if retention_enabled {
                    trusted_table_commit_backend(&table.backend)
                } else {
                    TableCommitObjectBackend::rolling_upgrade(table.backend.clone())
                };
                let result = rollback_table_response(&table.store, &backend, BUCKET, &table.namespace, "events", request).await;
                backend.finish(result).await
            }
        };
        let a = run_rollback(request.clone()).await.expect("publish rollback A");
        assert_eq!(object_key(&a.metadata_location), request.metadata_location);
        let log = table
            .store
            .get_commit_by_id(BUCKET, &entry.table_id, "rb-a")
            .await
            .expect("read rollback log")
            .expect("rollback log exists");
        assert_eq!(log.request_fingerprint.is_some(), retention_enabled);
        if !retention_enabled {
            continue;
        }

        table.commit(update_properties("rb-b", json!({"owner": "b"}))).await;
        let c = table.commit(update_properties("rb-c", json!({"owner": "c"}))).await;
        assert!(!table.exists(&a.metadata_location).await);
        assert!(!table.exists(&table.initial.metadata_location).await);
        let replay = run_rollback(request.clone()).await.expect("replay rollback after retention");
        assert_eq!(replay.metadata_location, c.metadata_location);
        assert_eq!(replay.metadata, c.metadata);
        assert_eq!(replay.version_token, c.version_token);
        let mut changed = request;
        changed.version_token = c.version_token;
        let error = run_rollback(changed).await.expect_err("changed rollback must conflict");
        assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    }
}

#[tokio::test]
async fn native_metadata_location_replays_after_retention_and_respects_rolling_upgrade_gate() {
    for retention_enabled in [true, false] {
        let table = TestTable::new().await;
        let (entry, explicit_request) = seed_explicit_commit_target(&table).await;
        let request = UpdateTableMetadataLocationRequest {
            metadata_location: explicit_request["new-metadata-location"]
                .as_str()
                .expect("candidate location")
                .to_string(),
            version_token: entry.version_token.clone(),
            commit_id: Some("native-commit".to_string()),
            idempotency_key: Some("native-retry".to_string()),
        };
        let backend = || {
            if retention_enabled {
                trusted_table_commit_backend(&table.backend)
            } else {
                TableCommitObjectBackend::rolling_upgrade(table.backend.clone())
            }
        };
        let committed = update_metadata_location(&table, &backend(), request.clone())
            .await
            .expect("native metadata publication");
        assert_eq!(object_key(&committed.metadata_location), request.metadata_location);
        let mut log = table
            .store
            .get_commit_by_id(BUCKET, &entry.table_id, "native-commit")
            .await
            .expect("read native commit log")
            .expect("commit exists");
        assert_eq!(log.request_fingerprint.is_some(), retention_enabled);
        let path = table
            .store
            .paths
            .commit_log_entry_path(BUCKET, &entry.table_id, "native-commit");
        let raw = table
            .backend
            .read_object(table.store.catalog_bucket(), &path)
            .await
            .expect("read raw log")
            .expect("log exists");
        let json: Value = serde_json::from_slice(&raw.data).expect("commit JSON");
        assert_eq!(json.get("request_fingerprint").is_some(), retention_enabled);

        let head = table
            .commit_with(&backend(), update_properties("native-advance", json!({"owner": "current"})))
            .await;
        assert_eq!(table.exists(&log.previous_metadata_location).await, !retention_enabled);
        let replay = update_metadata_location(&table, &backend(), request.clone())
            .await
            .expect("native commit replay returns the current head");
        assert_eq!(replay.metadata_location, head.metadata_location);
        assert_eq!(replay.version_token, head.version_token);
        assert_eq!(replay.generation, head.generation);

        for changed in [
            UpdateTableMetadataLocationRequest {
                version_token: head.version_token.clone(),
                ..request.clone()
            },
            UpdateTableMetadataLocationRequest {
                metadata_location: head.metadata_location.clone(),
                ..request.clone()
            },
            UpdateTableMetadataLocationRequest {
                commit_id: Some("different-id".to_string()),
                ..request.clone()
            },
        ] {
            let err = update_metadata_location(&table, &backend(), changed)
                .await
                .expect_err("changed native retry must conflict");
            assert_eq!(err.status_code(), Some(StatusCode::CONFLICT));
        }
        if retention_enabled {
            log.status = crate::table_catalog::CommitLogStatus::Failed;
            table
                .backend
                .put_json(
                    table.store.catalog_bucket(),
                    &path,
                    serde_json::to_value(&log).expect("serialize failed log"),
                )
                .await;
            let err = update_metadata_location(&table, &backend(), request)
                .await
                .expect_err("failed native retry must conflict even after base cleanup");
            assert_eq!(err.status_code(), Some(StatusCode::CONFLICT));
            assert_eq!(err.message(), Some("failed commit record cannot be replayed"));
        }
    }
}

#[tokio::test]
async fn retention_preserves_both_legacy_commit_inputs_through_fleet_upgrade() {
    let table = TestTable::new().await;
    let request = update_properties("legacy-a", retention_properties("1"));
    let a = table
        .commit_with(&TableCommitObjectBackend::rolling_upgrade(table.backend.clone()), request.clone())
        .await;
    table.commit(update_properties("advance-b", json!({"owner": "b"}))).await;
    let head = table.commit(update_properties("advance-c", json!({"owner": "c"}))).await;
    assert_eq!(head.metadata["metadata-log"].as_array().expect("history").len(), 1);
    let replay = retry_result(&table, request.clone())
        .await
        .expect("old commit must remain replayable");
    assert_eq!(replay.commit_id, a.commit_id);
    assert_eq!(replay.metadata_location, head.metadata_location);
    assert!(table.exists(&object_key(&table.initial.metadata_location)).await);
    assert!(table.exists(&object_key(&a.metadata_location)).await);
    let plan = table
        .store
        .plan_table_metadata_maintenance(BUCKET, "analytics", "events", 0)
        .await
        .expect("periodic maintenance must inventory legacy retry inputs");
    for location in [&table.initial.metadata_location, &a.metadata_location] {
        let key = object_key(location);
        assert!(plan.retained_metadata_locations.contains(&key), "periodic cleanup lost {key}");
    }
    let mut changed = request;
    changed["updates"][0]["updates"]["owner"] = json!("mutated");
    let error = retry_result(&table, changed)
        .await
        .expect_err("changed legacy request must conflict");
    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
}

#[tokio::test]
async fn legacy_explicit_commit_retry_still_requires_previous_metadata() {
    let table = TestTable::new().await;
    let (entry, request) = seed_explicit_commit_target(&table).await;
    let explicit = table.commit(request.clone()).await;
    let mut log = table
        .store
        .get_commit_by_id(BUCKET, &entry.table_id, &explicit.commit_id)
        .await
        .expect("read explicit commit log")
        .expect("commit exists");
    assert_eq!(log.status, crate::table_catalog::CommitLogStatus::Committed);
    log.request_fingerprint = None;
    let path = table
        .store
        .paths
        .commit_log_entry_path(BUCKET, &entry.table_id, &explicit.commit_id);
    table
        .backend
        .put_json(
            table.store.catalog_bucket(),
            &path,
            serde_json::to_value(&log).expect("serialize legacy log"),
        )
        .await;
    let replay = table.commit(request.clone()).await;
    assert_eq!(replay.commit_id, explicit.commit_id);
    table
        .backend
        .delete_object(BUCKET, &log.previous_metadata_location)
        .await
        .expect("remove legacy commit base");
    assert!(table.exists(&log.new_metadata_location).await);
    let error = retry_result(&table, request)
        .await
        .expect_err("legacy replay must load the missing base");
    assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct BaselineCommitLog {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    vector_commit_binding: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    vector_resource_mutation: Option<Value>,
    version: u16,
    commit_id: String,
    idempotency_key: Option<String>,
    table_id: String,
    operation: String,
    expected_version_token: String,
    new_version_token: String,
    previous_metadata_location: String,
    new_metadata_location: String,
    #[serde(default)]
    requirements: Vec<Value>,
    status: crate::table_catalog::CommitLogStatus,
    writer: Option<String>,
    created_at: Option<String>,
    updated_at: Option<String>,
}

#[tokio::test]
#[serial_test::serial]
async fn rolling_upgrade_commit_logs_omit_request_fingerprints_by_default() {
    use crate::app::storage_api::test::RUSTFS_META_BUCKET;

    for explicit in [false, true] {
        for use_env_default in [false, true] {
            let table = TestTable::new().await;
            let backend = if use_env_default {
                temp_env::with_var_unset(crate::table_catalog::ENV_TABLE_CATALOG_METADATA_LOG_RETENTION_FLEET_CONFIRMED, || {
                    TableCommitObjectBackend::preauthorized(table.backend.clone())
                })
            } else {
                TableCommitObjectBackend::rolling_upgrade(table.backend.clone())
            };
            assert!(!backend.metadata_log_retention_fleet_confirmed);
            let request = if explicit {
                seed_explicit_commit_target(&table).await.1
            } else {
                update_properties("standard-commit", retention_properties("1"))
            };
            let committed = table.commit_with(&backend, request.clone()).await;
            let entry = table
                .store
                .load_table(BUCKET, "analytics", "events")
                .await
                .expect("read table")
                .expect("table exists");
            let path = table
                .store
                .paths
                .commit_log_entry_path(BUCKET, &entry.table_id, &committed.commit_id);
            let raw = table
                .backend
                .read_object(RUSTFS_META_BUCKET, &path)
                .await
                .expect("read raw commit log")
                .expect("commit log exists");
            let json: Value = serde_json::from_slice(&raw.data).expect("commit JSON");
            assert!(json.get("request_fingerprint").is_none());
            let baseline: BaselineCommitLog =
                serde_json::from_slice(&raw.data).expect("strict baseline reader accepts commit log");
            assert_eq!(baseline.commit_id, committed.commit_id);
            assert_eq!(baseline.status, crate::table_catalog::CommitLogStatus::Committed);
            assert_eq!(serde_json::to_value(baseline).expect("serialize baseline log"), json);
            let advance_request = update_properties("advance", json!({"owner": "current"}));
            let head = table
                .commit_with(&TableCommitObjectBackend::rolling_upgrade(table.backend.clone()), advance_request.clone())
                .await;
            assert_eq!(
                metadata_log_keys(&head.metadata),
                vec![
                    object_key(&table.initial.metadata_location),
                    object_key(&committed.metadata_location),
                ]
            );
            assert!(table.exists(&table.initial.metadata_location).await);
            assert_no_cleanup_sidecar_writes(&table.backend).await;
            let replay = table
                .commit_with(&TableCommitObjectBackend::rolling_upgrade(table.backend.clone()), request)
                .await;
            assert_eq!(replay.commit_id, committed.commit_id);
            assert_eq!(replay.metadata_location, head.metadata_location);
            assert_eq!(replay.metadata, head.metadata);
            let replay = table
                .commit_with(&TableCommitObjectBackend::rolling_upgrade(table.backend.clone()), advance_request)
                .await;
            assert_eq!(replay.metadata, head.metadata);
            assert_eq!(replay.commit_id, head.commit_id);
        }
    }
}

#[tokio::test]
async fn rolling_upgrade_replays_fingerprinted_commits_after_base_cleanup() {
    for explicit in [false, true] {
        let table = TestTable::new().await;
        let request = if explicit {
            seed_explicit_commit_target(&table).await.1
        } else {
            update_properties("standard-fingerprinted", retention_properties("1"))
        };
        let committed = table
            .commit_with(&TableCommitObjectBackend::trusted(table.backend.clone()), request.clone())
            .await;
        let entry = table
            .store
            .load_table(BUCKET, "analytics", "events")
            .await
            .expect("read table")
            .expect("table exists");
        let log = table
            .store
            .get_commit_by_id(BUCKET, &entry.table_id, &committed.commit_id)
            .await
            .expect("commit lookup")
            .expect("commit exists");
        assert!(log.request_fingerprint.is_some());
        let head = table.commit(update_properties("advance", json!({"owner": "current"}))).await;
        assert!(!table.exists(&log.previous_metadata_location).await);

        let replay = table
            .commit_with(&TableCommitObjectBackend::rolling_upgrade(table.backend.clone()), request.clone())
            .await;
        assert_eq!(replay.commit_id, committed.commit_id);
        assert_eq!(replay.generation, head.generation);
        assert_eq!(replay.metadata_location, head.metadata_location);
        assert_eq!(replay.metadata, head.metadata);
        let mut changed = request;
        if explicit {
            changed["writer"] = json!("changed");
        } else {
            changed["updates"][0]["updates"]["owner"] = json!("changed");
        }
        let error = retry_result_with(&table, &TableCommitObjectBackend::rolling_upgrade(table.backend.clone()), changed)
            .await
            .expect_err("fingerprinted retry must reject a changed request during rollback");
        assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    }
}

async fn assert_no_cleanup_sidecar_writes(backend: &TestTableCatalogObjectBackend) {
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

#[tokio::test]
async fn mixed_fleet_concurrent_identical_commits_replay_the_winner() {
    for (explicit, legacy_base) in [(false, false), (false, true), (true, false)] {
        for winner_retention_enabled in [false, true] {
            let table = TestTable::new().await;
            let (entry, request) = if explicit {
                seed_explicit_commit_target(&table).await
            } else {
                let base = update_properties("base", retention_properties("1"));
                if legacy_base {
                    table
                        .commit_with(&TableCommitObjectBackend::rolling_upgrade(table.backend.clone()), base)
                        .await;
                } else {
                    table.commit(base).await;
                }
                let entry = table
                    .store
                    .load_table(BUCKET, "analytics", "events")
                    .await
                    .expect("read table")
                    .expect("table exists");
                let request = update_properties("race", json!({"owner": "original"}));
                // A gate-on writer may have uploaded trimmed metadata before either node
                // publishes. The gate-off winner must still omit its fingerprint.
                let parsed: RestCommitTableRequest = serde_json::from_value(request.clone()).expect("parse request");
                let base = read_table_metadata_json(&table.backend, BUCKET, &entry.metadata_location)
                    .await
                    .expect("read base");
                let previous_location = table_metadata_location_for_client(BUCKET, &entry.metadata_location);
                let metadata = apply_table_commit_updates_at(base, &parsed.updates, &previous_location, current_time_millis())
                    .expect("build trimmed metadata");
                let (_, token) = standard_commit_ids(parsed.commit_id);
                let location = crate::table_catalog::table_metadata_file_path_for_entry(
                    &entry,
                    &next_metadata_file_name(entry.generation + 1, &token),
                )
                .expect("generated metadata path");
                table.backend.put_json(BUCKET, &location, metadata).await;
                (entry, request)
            };
            let commit_id = request["commit-id"].as_str().expect("commit id");
            let path = table.store.paths.commit_log_entry_path(BUCKET, &entry.table_id, commit_id);
            let pause = table.backend.pause_next_read(table.store.catalog_bucket(), &path).await;
            let backend_for = |enabled| {
                if enabled {
                    TableCommitObjectBackend::trusted(table.backend.clone())
                } else {
                    TableCommitObjectBackend::rolling_upgrade(table.backend.clone())
                }
            };
            let loser_backend = backend_for(!winner_retention_enabled);
            let winner_backend = backend_for(winner_retention_enabled);
            let (retried, winner) = tokio::time::timeout(StdDuration::from_secs(10), async {
                tokio::join!(retry_result_with(&table, &loser_backend, request.clone()), async {
                    pause.wait_started().await;
                    let winner = table.commit_with(&winner_backend, request.clone()).await;
                    pause.release();
                    winner
                },)
            })
            .await
            .expect("both concurrent commits should complete");
            let retried = retried.expect("identical concurrent request should replay");
            assert_eq!(retried.commit_id, winner.commit_id);
            assert_eq!(retried.metadata_location, winner.metadata_location);
            assert_eq!(retried.metadata, winner.metadata);
            assert_eq!(retried.generation, winner.generation);
            let log = table
                .store
                .get_commit_by_id(BUCKET, &entry.table_id, commit_id)
                .await
                .expect("read winner log")
                .expect("winner log exists");
            assert_eq!(log.request_fingerprint.is_some(), winner_retention_enabled);
            assert_eq!(log.status, crate::table_catalog::CommitLogStatus::Committed);
            if !explicit {
                if legacy_base {
                    // Even a gate-on winner needs the original base to replay a pre-fingerprint receipt.
                    assert!(table.exists(&table.initial.metadata_location).await);
                    let replay = retry_result(&table, update_properties("base", retention_properties("1")))
                        .await
                        .expect("the earlier commit must still be replayable");
                    assert_eq!(replay.commit_id, "base");
                    assert_eq!(replay.metadata_location, winner.metadata_location);
                } else {
                    assert_eq!(table.exists(&table.initial.metadata_location).await, !winner_retention_enabled);
                }
                if !winner_retention_enabled {
                    assert_no_cleanup_sidecar_writes(&table.backend).await;
                }
            }
            let mut changed = request;
            if explicit {
                changed["writer"] = json!("mutated");
            } else {
                changed["updates"][0]["updates"]["owner"] = json!("mutated");
            }
            let error = retry_result_with(&table, &backend_for(!winner_retention_enabled), changed)
                .await
                .expect_err("mutated retry must conflict");
            assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
        }
    }
}

#[tokio::test]
async fn mixed_fleet_concurrent_mutated_standard_commit_conflicts() {
    let table = TestTable::new().await;
    let entry = table
        .store
        .load_table(BUCKET, "analytics", "events")
        .await
        .expect("read table")
        .expect("table exists");
    let request = update_properties("race", json!({"owner": "original"}));
    let mut mutated = request.clone();
    mutated["expected-version-token"] = json!("different-version-token");
    let path = table.store.paths.commit_log_entry_path(BUCKET, &entry.table_id, "race");
    let pause = table.backend.pause_next_read(table.store.catalog_bucket(), &path).await;
    let loser_backend = TableCommitObjectBackend::rolling_upgrade(table.backend.clone());
    let winner_backend = TableCommitObjectBackend::trusted(table.backend.clone());
    let (retried, winner) = tokio::time::timeout(StdDuration::from_secs(10), async {
        tokio::join!(retry_result_with(&table, &loser_backend, mutated), async {
            pause.wait_started().await;
            let winner = table.commit_with(&winner_backend, request).await;
            pause.release();
            winner
        })
    })
    .await
    .expect("both concurrent commits should complete");
    let log = table
        .store
        .get_commit_by_id(BUCKET, &entry.table_id, &winner.commit_id)
        .await
        .expect("read winner log")
        .expect("winner log exists");
    assert!(log.request_fingerprint.is_some());
    let error = retried.expect_err("mutated concurrent request must conflict");
    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
}

#[tokio::test]
async fn staged_winners_and_losers_replay_after_base_deletion() {
    use crate::table_catalog::{CommitLogStatus, TableCommitHistoryIndex};

    for explicit in [false, true] {
        for winning in [false, true] {
            let table = TestTable::new().await;
            let (entry, mut request) = if explicit {
                seed_explicit_commit_target(&table).await
            } else {
                let entry = table
                    .store
                    .load_table(BUCKET, "analytics", "events")
                    .await
                    .expect("read table")
                    .expect("table exists");
                (entry, update_properties("staged", retention_properties("1")))
            };
            request["idempotency-key"] = json!("staged-retry-key");
            request["requirements"] = json!([{"type": "assert-table-uuid", "uuid": entry.table_uuid}]);
            let commit_id = request["commit-id"].as_str().expect("commit id");
            let path = table.store.paths.commit_log_entry_path(BUCKET, &entry.table_id, commit_id);
            if winning {
                // The first PUT stages the log; the second runs after the pointer CAS.
                // A failed finalization leaves both the log and idempotency index staged.
                table.backend.fail_put_attempt(table.store.catalog_bucket(), &path, 2).await;
                table.commit(request.clone()).await;
            } else {
                let entry_path = table.store.paths.table_entry_path(
                    BUCKET,
                    &table.namespace,
                    &IdentifierSegment::parse("events").expect("table name"),
                );
                table.backend.fail_next_put(table.store.catalog_bucket(), &entry_path).await;
                retry_result(&table, request.clone())
                    .await
                    .expect_err("pointer write must fail after staging");
                table.commit(update_properties("winner", retention_properties("1"))).await;
            }
            let head = table.commit(update_properties("advance", json!({"owner": "current"}))).await;
            let log = table
                .store
                .get_commit_by_id(BUCKET, &entry.table_id, commit_id)
                .await
                .expect("read log")
                .expect("staged log");
            assert_eq!(log.status, CommitLogStatus::Staged);
            assert!(log.request_fingerprint.is_some());
            assert!(!table.exists(&log.previous_metadata_location).await);
            let live = table
                .store
                .load_table(BUCKET, "analytics", "events")
                .await
                .expect("read head")
                .expect("table exists");
            let advance = table
                .store
                .get_commit_by_id(BUCKET, &entry.table_id, "advance")
                .await
                .expect("read advance log")
                .expect("advance log");
            assert_eq!(TableCommitHistoryIndex::new(&live, [&log, &advance]).proves_committed(&log), winning);
            let replay = retry_result(&table, request.clone()).await;
            if winning {
                let replay = replay.expect("historically committed staged record must replay");
                assert_eq!(replay.commit_id, commit_id);
                assert_eq!(replay.generation, head.generation);
                assert_eq!(replay.metadata_location, head.metadata_location);
                assert_eq!(replay.metadata, head.metadata);
                for finalized in [
                    table
                        .store
                        .get_commit_by_id(BUCKET, &entry.table_id, commit_id)
                        .await
                        .expect("read finalized log")
                        .expect("finalized log"),
                    table
                        .store
                        .get_commit_by_idempotency_key(BUCKET, &entry.table_id, "staged-retry-key")
                        .await
                        .expect("read index")
                        .expect("finalized index"),
                ] {
                    assert_eq!(finalized.status, CommitLogStatus::Committed);
                }
            } else {
                assert_eq!(
                    replay.expect_err("abandoned staged record must conflict").status_code(),
                    Some(StatusCode::CONFLICT)
                );
            }
            let mut changed = request;
            changed["writer"] = json!("mutated");
            assert_eq!(
                retry_result(&table, changed)
                    .await
                    .expect_err("mutated staged retry")
                    .status_code(),
                Some(StatusCode::CONFLICT)
            );
        }
    }
}

#[tokio::test]
async fn gate_off_explicit_and_sync_replays_survive_earlier_history_deletion() {
    for route in ["update-metadata-location", "commit", "external-catalog-sync"] {
        let table = TestTable::new().await;
        let v0 = object_key(&table.initial.metadata_location);
        // The first writer has a receipt fingerprint, so V0 is expendable. A
        // later writer running with the fleet gate off still needs P and A.
        let p = table.commit(update_properties("step-p", json!({"owner": "p"}))).await;
        let p_key = object_key(&p.metadata_location);
        let entry_p = table
            .store
            .load_table(BUCKET, "analytics", "events")
            .await
            .expect("load table P")
            .expect("table exists");
        let a_key = crate::table_catalog::table_metadata_file_path_for_entry(&entry_p, "gate-off-a.metadata.json")
            .expect("candidate A location");
        let mut a_metadata = p.metadata.clone();
        a_metadata["properties"] = retention_properties("2");
        a_metadata["metadata-log"] = json!([
            {"metadata-file": v0, "timestamp-ms": table.initial.metadata["last-updated-ms"]},
            {"metadata-file": p_key, "timestamp-ms": p.metadata["last-updated-ms"]}
        ]);
        table.backend.put_json(BUCKET, &a_key, a_metadata).await;

        let commit_id = format!("gate-off-{route}");
        let run_route = |backend: TableCommitObjectBackend<TestTableCatalogObjectBackend>, expected_metadata: Option<Value>| {
            let a_key = a_key.clone();
            let entry_p = entry_p.clone();
            let commit_id = commit_id.clone();
            let table_uuid = table.initial.metadata["table-uuid"].as_str().expect("uuid").to_string();
            let table_ref = &table;
            async move {
                match route {
                    "update-metadata-location" => update_metadata_location(
                        table_ref,
                        &backend,
                        UpdateTableMetadataLocationRequest {
                            metadata_location: a_key,
                            version_token: entry_p.version_token,
                            commit_id: Some(commit_id),
                            idempotency_key: None,
                        },
                    )
                    .await
                    .map(|response| response.metadata_location),
                    "commit" => {
                        let result = commit_table_response(
                            &table_ref.store,
                            &backend,
                            BUCKET,
                            &table_ref.namespace,
                            "events",
                            serde_json::from_value(json!({
                                "commit-id": commit_id,
                                "expected-version-token": entry_p.version_token,
                                "expected-metadata-location": entry_p.metadata_location,
                                "new-metadata-location": a_key,
                            }))
                            .expect("explicit commit parses"),
                        )
                        .await;
                        backend.finish(result).await.map(|response| response.metadata_location)
                    }
                    _ => {
                        let result = sync_external_catalog_bridge_response(
                            &table_ref.store,
                            &backend,
                            BUCKET,
                            &table_ref.namespace,
                            "events",
                            ExternalCatalogBridgeSyncRequest {
                                catalog: "glue".to_string(),
                                external_catalog_id: Some("glue-prod".to_string()),
                                external_namespace: "analytics".to_string(),
                                external_table: "events".to_string(),
                                external_table_uuid: Some(table_uuid),
                                metadata_location: a_key,
                                external_version_token: Some("glue-v2".to_string()),
                                expected_version_token: Some(entry_p.version_token),
                                expected_metadata_location: Some(entry_p.metadata_location),
                                commit_id: Some(commit_id),
                                idempotency_key: None,
                                policy_mode: Some("rustfs-authoritative".to_string()),
                                credential_mode: Some("rustfs-table-credentials".to_string()),
                                rollback_strategy: Some("retain-current-pointer".to_string()),
                                properties: BTreeMap::new(),
                            },
                            true,
                        )
                        .await;
                        backend.finish(result).await.map(|response| {
                            if let Some(expected_metadata) = expected_metadata {
                                assert_eq!(response.table.metadata, expected_metadata);
                            }
                            response.table.metadata_location
                        })
                    }
                }
            }
        };

        let rolling_backend = TableCommitObjectBackend::rolling_upgrade(table.backend.clone());
        let published = run_route(rolling_backend, None)
            .await
            .expect("initial gate-off publish should succeed");
        assert_eq!(object_key(&published), a_key);
        let log = table
            .store
            .get_commit_by_id(BUCKET, &entry_p.table_id, &commit_id)
            .await
            .expect("read gate-off commit log")
            .expect("commit log exists");
        assert!(log.request_fingerprint.is_none());

        let head_b = table.commit(update_properties("advance-b", json!({"owner": "b"}))).await;
        assert!(!table.exists(&v0).await, "V0 should be deleted after advancing to B");
        assert!(table.exists(&p_key).await, "P should remain retained by B");
        assert!(table.exists(&a_key).await, "A should remain retained by B");

        let gate_on_backend = trusted_table_commit_backend(&table.backend);
        let replayed = run_route(gate_on_backend, Some(head_b.metadata.clone()))
            .await
            .expect("idempotent replay must survive deletion of earlier history V0");
        assert_eq!(object_key(&replayed), object_key(&head_b.metadata_location));
    }
}

#[tokio::test]
async fn standard_commit_succeeds_on_mixed_out_of_directory_and_valid_history() {
    for max in ["2", "10"] {
        let table = TestTable::new().await;
        let head = object_key(&table.initial.metadata_location);
        let (metadata_dir, _) = head.rsplit_once('/').expect("head metadata directory");
        let valid_history = format!("{metadata_dir}/valid-h.metadata.json");
        let old_dir_file = "tables/imported-old/metadata/00001.metadata.json";
        table
            .backend
            .put_json(BUCKET, &valid_history, table.initial.metadata.clone())
            .await;
        let mut metadata = table.initial.metadata.clone();
        metadata["metadata-log"] = json!([
            {"timestamp-ms": 1, "metadata-file": old_dir_file},
            {"timestamp-ms": 2, "metadata-file": valid_history}
        ]);
        table.backend.put_json(BUCKET, &head, metadata).await;

        let response = table
            .commit(update_properties("mixed-history", retention_properties(max)))
            .await;
        let keys = metadata_log_keys(&response.metadata);
        if max == "2" {
            assert_eq!(keys, vec![valid_history, head]);
        } else {
            assert_eq!(keys, vec![old_dir_file.to_string(), valid_history, head]);
        }
    }
}

#[tokio::test]
async fn explicit_native_and_sync_commits_skip_inherited_history_and_reject_new_missing_entries() {
    for route in ["update-metadata-location", "commit", "external-catalog-sync"] {
        let table = TestTable::new().await;
        let head = object_key(&table.initial.metadata_location);
        let (metadata_dir, _) = head.rsplit_once('/').expect("head metadata directory");
        let valid_h = format!("{metadata_dir}/valid-h.metadata.json");
        let old_dir_file = "tables/imported-old/metadata/00001.metadata.json";
        table.backend.put_json(BUCKET, &valid_h, table.initial.metadata.clone()).await;
        let mut head_metadata = table.initial.metadata.clone();
        head_metadata["metadata-log"] = json!([
            {"timestamp-ms": 1, "metadata-file": old_dir_file},
            {"timestamp-ms": 2, "metadata-file": valid_h}
        ]);
        table.backend.put_json(BUCKET, &head, head_metadata).await;

        let entry = table
            .store
            .load_table(BUCKET, "analytics", "events")
            .await
            .expect("load table")
            .expect("table exists");
        let ok_key = crate::table_catalog::table_metadata_file_path_for_entry(&entry, "mixed-ok.metadata.json")
            .expect("ok candidate path");
        let old_dir_uri = format!("s3://{BUCKET}/{old_dir_file}");
        let mut ok_metadata = table.initial.metadata.clone();
        ok_metadata["metadata-log"] = json!([
            {"timestamp-ms": 1, "metadata-file": old_dir_uri},
            {"timestamp-ms": 2, "metadata-file": valid_h},
            {"timestamp-ms": 3, "metadata-file": head}
        ]);
        table.backend.put_json(BUCKET, &ok_key, ok_metadata).await;

        let run_route = |entry: crate::table_catalog::TableEntry, target_key: String, commit_id: String| {
            let table_ref = &table;
            async move {
                let backend = trusted_table_commit_backend(&table_ref.backend);
                match route {
                    "update-metadata-location" => update_metadata_location(
                        table_ref,
                        &backend,
                        UpdateTableMetadataLocationRequest {
                            metadata_location: target_key,
                            version_token: entry.version_token,
                            commit_id: Some(commit_id),
                            idempotency_key: None,
                        },
                    )
                    .await
                    .map(|response| response.metadata_location),
                    "commit" => retry_result_with(
                        table_ref,
                        &backend,
                        json!({
                            "commit-id": commit_id,
                            "expected-version-token": entry.version_token,
                            "expected-metadata-location": entry.metadata_location,
                            "new-metadata-location": target_key,
                        }),
                    )
                    .await
                    .map(|response| response.metadata_location),
                    _ => {
                        let result = sync_external_catalog_bridge_response(
                            &table_ref.store,
                            &backend,
                            BUCKET,
                            &table_ref.namespace,
                            "events",
                            ExternalCatalogBridgeSyncRequest {
                                catalog: "glue".to_string(),
                                external_catalog_id: Some("glue-prod".to_string()),
                                external_namespace: "analytics".to_string(),
                                external_table: "events".to_string(),
                                external_table_uuid: Some(entry.table_uuid),
                                metadata_location: target_key,
                                external_version_token: Some("glue-v2".to_string()),
                                expected_version_token: Some(entry.version_token),
                                expected_metadata_location: Some(entry.metadata_location),
                                commit_id: Some(commit_id),
                                idempotency_key: None,
                                policy_mode: Some("rustfs-authoritative".to_string()),
                                credential_mode: Some("rustfs-table-credentials".to_string()),
                                rollback_strategy: Some("retain-current-pointer".to_string()),
                                properties: BTreeMap::new(),
                            },
                            true,
                        )
                        .await;
                        backend.finish(result).await.map(|response| response.table.metadata_location)
                    }
                }
            }
        };

        table.backend.state.lock().await.read_attempts.clear();
        let committed = run_route(entry, ok_key.clone(), format!("mixed-ok-{route}"))
            .await
            .expect("route should accept inherited mixed history");
        assert_eq!(object_key(&committed), ok_key);
        {
            let state = table.backend.state.lock().await;
            for untouched in [old_dir_file, valid_h.as_str()] {
                assert_eq!(
                    state
                        .read_attempts
                        .get(&(BUCKET.to_string(), untouched.to_string()))
                        .copied()
                        .unwrap_or(0),
                    0,
                    "{route} must not read untouched inherited history {untouched}"
                );
            }
        }

        let live = table
            .store
            .load_table(BUCKET, "analytics", "events")
            .await
            .expect("load updated table")
            .expect("table exists");
        let missing_key = format!("{metadata_dir}/newly-missing.metadata.json");
        let bad_key = crate::table_catalog::table_metadata_file_path_for_entry(&live, "mixed-bad.metadata.json")
            .expect("bad candidate path");
        let mut bad_metadata = table.initial.metadata.clone();
        bad_metadata["metadata-log"] = json!([
            {"timestamp-ms": 1, "metadata-file": old_dir_file},
            {"timestamp-ms": 2, "metadata-file": valid_h},
            {"timestamp-ms": 3, "metadata-file": missing_key}
        ]);
        table.backend.put_json(BUCKET, &bad_key, bad_metadata).await;
        let err = run_route(live, bad_key, format!("mixed-bad-{route}"))
            .await
            .expect_err("introducing a missing history entry must fail");
        assert_eq!(err.status_code(), Some(StatusCode::CONFLICT));
    }

    // Explicit catalog rollback continues to enforce full backup-reference history validation.
    let table = TestTable::new().await;
    let head = object_key(&table.initial.metadata_location);
    let (metadata_dir, _) = head.rsplit_once('/').expect("head metadata directory");
    let valid_h = format!("{metadata_dir}/valid-h.metadata.json");
    let old_dir_file = "tables/imported-old/metadata/00001.metadata.json";
    table.backend.put_json(BUCKET, &valid_h, table.initial.metadata.clone()).await;
    let mut head_metadata = table.initial.metadata.clone();
    head_metadata["metadata-log"] = json!([
        {"timestamp-ms": 1, "metadata-file": old_dir_file},
        {"timestamp-ms": 2, "metadata-file": valid_h}
    ]);
    table.backend.put_json(BUCKET, &head, head_metadata.clone()).await;
    let entry = table
        .store
        .load_table(BUCKET, "analytics", "events")
        .await
        .expect("load table")
        .expect("table exists");
    let target_key = crate::table_catalog::table_metadata_file_path_for_entry(&entry, "rollback-mixed.metadata.json")
        .expect("rollback target path");
    table.backend.put_json(BUCKET, &target_key, head_metadata).await;
    let err = rollback(&table, &target_key, entry.version_token)
        .await
        .expect_err("catalog rollback must reject out-of-directory metadata-log entries");
    assert_eq!(err.status_code(), Some(StatusCode::CONFLICT));
}

#[tokio::test]
async fn concurrent_retry_replays_after_base_deletion_despite_stale_pre_read_current() {
    for explicit in [false, true] {
        for unfinalized_staged in [false, true] {
            let table = TestTable::new().await;
            let (entry, request) = if explicit {
                let (entry, mut request) = seed_named_explicit_commit_target(&table, "toctou-a.metadata.json").await;
                request["commit-id"] = json!("toctou-race");
                (entry, request)
            } else {
                let entry = table
                    .store
                    .load_table(BUCKET, "analytics", "events")
                    .await
                    .expect("read table")
                    .expect("table exists");
                (entry, update_properties("toctou-race", retention_properties("1")))
            };
            let commit_id = "toctou-race";
            let log_path = table.store.paths.commit_log_entry_path(BUCKET, &entry.table_id, commit_id);
            let pause = table
                .backend
                .pause_before_next_read(table.store.catalog_bucket(), &log_path)
                .await;
            let loser_backend = trusted_table_commit_backend(&table.backend);
            let (retried, head_b) = tokio::time::timeout(StdDuration::from_secs(10), async {
                tokio::join!(retry_result_with(&table, &loser_backend, request.clone()), async {
                    pause.wait_started().await;
                    if unfinalized_staged {
                        // Fail the post-CAS log finalization so the committed winner remains Staged.
                        table
                            .backend
                            .fail_put_attempt(table.store.catalog_bucket(), &log_path, 2)
                            .await;
                    }
                    table.commit(request.clone()).await;
                    let b = table.commit(update_properties("toctou-b", json!({"owner": "b"}))).await;
                    assert!(!table.exists(&entry.metadata_location).await, "base metadata should be deleted");
                    pause.release();
                    b
                })
            })
            .await
            .expect("concurrent retry and advancing commits should complete");
            let replayed = retried.expect("concurrent retry must replay live head despite stale pre-read current");
            assert_eq!(replayed.commit_id, commit_id);
            assert_eq!(replayed.generation, head_b.generation);
            assert_eq!(replayed.metadata_location, head_b.metadata_location);
            assert_eq!(replayed.metadata, head_b.metadata);
        }
    }
}

#[tokio::test]
async fn staged_retry_losing_cas_keeps_matching_receipts_and_allows_backup() {
    use crate::table_catalog::{CommitLogStatus, TableCommitIdempotencyIndexStatus, TableCommitRecoveryState};

    let table = TestTable::new().await;
    let (entry, mut request) = seed_named_explicit_commit_target(&table, "staged-loser.metadata.json").await;
    let commit_id = "staged-loser";
    let idempotency_key = "staged-loser-key";
    request["commit-id"] = json!(commit_id);
    request["idempotency-key"] = json!(idempotency_key);
    let table_path =
        table
            .store
            .paths
            .table_entry_path(BUCKET, &table.namespace, &IdentifierSegment::parse("events").expect("table name"));
    let idempotency_path = table
        .store
        .paths
        .commit_idempotency_entry_path(BUCKET, &entry.table_id, idempotency_key);
    table
        .backend
        .fail_next_put(table.store.catalog_bucket(), &idempotency_path)
        .await;
    assert_eq!(
        retry_result(&table, request.clone())
            .await
            .expect_err("index staging must fail")
            .status_code(),
        Some(StatusCode::INTERNAL_SERVER_ERROR)
    );
    let staged = table
        .store
        .get_commit_by_id(BUCKET, &entry.table_id, commit_id)
        .await
        .expect("read initially staged log")
        .expect("initial staging must persist the commit log");
    assert_eq!(staged.status, CommitLogStatus::Staged);
    assert!(
        table
            .store
            .get_commit_by_idempotency_key(BUCKET, &entry.table_id, idempotency_key)
            .await
            .expect("read index")
            .is_none()
    );
    let manual_bridge = put_manual_bridge_after_staging(&table, &entry, &staged).await;

    let pause = table.backend.pause_next_put(table.store.catalog_bucket(), &table_path).await;
    // Simulate a competing publisher sharing durable objects but using an independent lock domain.
    let winner_backend = TestTableCatalogObjectBackend {
        locks: Default::default(),
        ..table.backend.clone()
    };
    let winner = TestTable {
        store: ObjectTableCatalogStore::new(winner_backend.clone()),
        backend: winner_backend,
        namespace: table.namespace.clone(),
        initial: table.initial.clone(),
    };
    let (retried, winning_commit) = tokio::time::timeout(StdDuration::from_secs(10), async {
        tokio::join!(retry_result(&table, request), async {
            pause.wait_started().await;
            let committed = winner
                .commit(update_properties("cas-winner", json!({"owner": "winner"})))
                .await;
            pause.release();
            committed
        })
    })
    .await
    .expect("the competing commit must win while the staged retry is paused at CAS");
    assert_eq!(retried.expect_err("staged retry must lose CAS").status_code(), Some(StatusCode::CONFLICT));

    let log = table
        .store
        .get_commit_by_id(BUCKET, &entry.table_id, commit_id)
        .await
        .expect("read losing log")
        .expect("losing log");
    let indexed = table
        .store
        .get_commit_by_idempotency_key(BUCKET, &entry.table_id, idempotency_key)
        .await
        .expect("read losing index")
        .expect("losing index");
    assert_eq!(log.status, CommitLogStatus::Staged);
    assert_eq!(log, indexed);
    assert!(
        crate::table_catalog::parse_table_catalog_update_time(log.updated_at.as_deref()).expect("retry timestamp")
            > crate::table_catalog::parse_table_catalog_update_time(manual_bridge.updated_at.as_deref())
                .expect("manual PUT timestamp")
    );
    let report = table
        .store
        .plan_table_commit_recovery(BUCKET, "analytics", "events")
        .await
        .expect("recovery report");
    assert_eq!(report.current_version_token, winning_commit.version_token);
    let loser = report
        .commits
        .iter()
        .find(|commit| commit.commit_id == commit_id)
        .expect("loser recovery entry");
    assert_eq!(loser.recovery_state, TableCommitRecoveryState::Superseded);
    assert_eq!(loser.idempotency_index_status, TableCommitIdempotencyIndexStatus::Matches);
    assert_eq!(report.manual_review_count, 0);
    table
        .store
        .create_object_catalog_backup(BUCKET, None)
        .await
        .expect("matching superseded receipts must allow backup");
}

#[tokio::test]
async fn staged_retry_with_timestamp_drift_is_superseded_and_allows_backup() {
    use crate::table_catalog::{
        CommitLogStatus, TableCatalogStoreError, TableCommitIdempotencyIndexStatus, TableCommitRecoveryState,
        parse_table_catalog_update_time,
    };

    let table = TestTable::new().await;
    let (entry, mut request) = seed_named_explicit_commit_target(&table, "staged-drift.metadata.json").await;
    let commit_id = "staged-drift";
    let idempotency_key = "staged-drift-key";
    request["commit-id"] = json!(commit_id);
    request["idempotency-key"] = json!(idempotency_key);
    let name = IdentifierSegment::parse("events").expect("table name");
    let table_path = table.store.paths.table_entry_path(BUCKET, &table.namespace, &name);
    let commit_path = table.store.paths.commit_log_entry_path(BUCKET, &entry.table_id, commit_id);
    let idempotency_path = table
        .store
        .paths
        .commit_idempotency_entry_path(BUCKET, &entry.table_id, idempotency_key);
    let catalog_bucket = table.store.catalog_bucket();

    table.backend.fail_next_put(catalog_bucket, &table_path).await;
    assert_eq!(
        retry_result(&table, request.clone())
            .await
            .expect_err("initial table CAS must fail")
            .status_code(),
        Some(StatusCode::INTERNAL_SERVER_ERROR)
    );
    let staged = table
        .store
        .get_commit_by_id(BUCKET, &entry.table_id, commit_id)
        .await
        .expect("read initial staged log")
        .expect("initial staged log");
    assert_eq!(staged.status, CommitLogStatus::Staged);
    assert_eq!(
        table
            .store
            .get_commit_by_idempotency_key(BUCKET, &entry.table_id, idempotency_key)
            .await
            .expect("read initial staged index"),
        Some(staged.clone())
    );
    let manual_bridge = put_manual_bridge_after_staging(&table, &entry, &staged).await;

    table.backend.fail_next_put(catalog_bucket, &idempotency_path).await;
    assert_eq!(
        retry_result(&table, request.clone())
            .await
            .expect_err("retry index rewrite must fail")
            .status_code(),
        Some(StatusCode::INTERNAL_SERVER_ERROR)
    );
    let advanced = table
        .store
        .get_commit_by_id(BUCKET, &entry.table_id, commit_id)
        .await
        .expect("read refreshed staged log")
        .expect("refreshed staged log");
    assert!(
        parse_table_catalog_update_time(advanced.updated_at.as_deref()).expect("refreshed staging timestamp")
            > parse_table_catalog_update_time(manual_bridge.updated_at.as_deref()).expect("manual bridge timestamp")
    );
    let mut expected = staged.clone();
    expected.updated_at.clone_from(&advanced.updated_at);
    assert_eq!(advanced, expected, "retry must change only the staged log timestamp");
    assert_eq!(
        table
            .store
            .get_commit_by_idempotency_key(BUCKET, &entry.table_id, idempotency_key)
            .await
            .expect("read stale staged index"),
        Some(staged.clone())
    );
    assert_eq!(
        table
            .store
            .load_table(BUCKET, "analytics", "events")
            .await
            .expect("read base table"),
        Some(entry.clone())
    );

    let receipt_keys = [
        (catalog_bucket.to_string(), commit_path),
        (catalog_bucket.to_string(), idempotency_path.clone()),
    ];
    let before = {
        let state = table.backend.state.lock().await;
        receipt_keys
            .each_ref()
            .map(|key| state.objects.get(key).expect("losing receipt").clone())
    };
    let winner = table
        .commit(update_properties("drift-winner", json!({"owner": "winner"})))
        .await;
    assert_eq!(winner.generation, entry.generation + 1);
    let report = table
        .store
        .plan_table_commit_recovery(BUCKET, "analytics", "events")
        .await
        .expect("recovery report");
    assert_eq!(report.current_version_token, winner.version_token);
    let loser = report
        .commits
        .iter()
        .find(|commit| commit.commit_id == commit_id)
        .expect("loser recovery entry");
    assert_eq!(loser.recovery_state, TableCommitRecoveryState::Superseded);
    assert_eq!(loser.idempotency_index_status, TableCommitIdempotencyIndexStatus::Stale);
    assert_eq!(report.manual_review_count, 0);
    table
        .store
        .create_object_catalog_backup(BUCKET, None)
        .await
        .expect("superseded timestamp-only drift must allow backup");

    let recovered = table
        .store
        .recover_table_commits(BUCKET, "analytics", "events")
        .await
        .expect("recover superseded staged commit");
    assert_eq!(recovered.manual_review_count, 0);
    assert_eq!(recovered.finalized_count, 0);
    assert_eq!(
        retry_result(&table, request)
            .await
            .expect_err("superseded request must still conflict")
            .status_code(),
        Some(StatusCode::CONFLICT)
    );
    {
        let state = table.backend.state.lock().await;
        for (key, original) in receipt_keys.iter().zip(&before) {
            assert_eq!(state.objects.get(key), Some(original), "losing receipt must not be rewritten");
        }
    }

    let mut conflicting = staged;
    conflicting.new_metadata_location.clone_from(&winner.metadata_location);
    table
        .backend
        .put_json(
            catalog_bucket,
            &idempotency_path,
            serde_json::to_value(conflicting).expect("serialize conflicting index"),
        )
        .await;
    let report = table
        .store
        .plan_table_commit_recovery(BUCKET, "analytics", "events")
        .await
        .expect("conflicting recovery report");
    let loser = report
        .commits
        .iter()
        .find(|commit| commit.commit_id == commit_id)
        .expect("conflicting loser entry");
    assert_eq!(loser.recovery_state, TableCommitRecoveryState::ManualReview);
    assert_eq!(loser.idempotency_index_status, TableCommitIdempotencyIndexStatus::Conflicting);
    assert_eq!(report.manual_review_count, 1);
    assert!(matches!(
        table.store.create_object_catalog_backup(BUCKET, None).await,
        Err(TableCatalogStoreError::Conflict(_))
    ));
}

async fn put_manual_bridge_after_staging(
    table: &TestTable,
    entry: &crate::table_catalog::TableEntry,
    staged: &crate::table_catalog::CommitLogEntry,
) -> crate::table_catalog::ExternalCatalogBridgeEntry {
    let request = ExternalCatalogBridgeRequest {
        catalog: "glue".to_string(),
        external_catalog_id: Some("glue-prod".to_string()),
        external_namespace: "analytics".to_string(),
        external_table: "events".to_string(),
        external_table_uuid: Some(entry.table_uuid.clone()),
        metadata_location: None,
        external_version_token: Some("manual-before-retry".to_string()),
        policy_mode: Some("rustfs-authoritative".to_string()),
        credential_mode: Some("rustfs-table-credentials".to_string()),
        sync_mode: Some("manual".to_string()),
        properties: BTreeMap::new(),
    };
    let bridge_path = table.store.paths.external_catalog_bridge_path(
        BUCKET,
        &table.namespace,
        &IdentifierSegment::parse("events").expect("table name"),
    );
    // Seed a prior bridge at the staged timestamp so PUT advances causally even with clock skew.
    let mut prior = external_catalog_bridge_entry_from_request(BUCKET, &table.namespace, "events", request.clone())
        .expect("valid manual bridge");
    prior.updated_at.clone_from(&staged.updated_at);
    prior.external_version_token = None;
    table
        .backend
        .put_json(
            table.store.catalog_bucket(),
            &bridge_path,
            serde_json::to_value(prior).expect("serialize prior bridge"),
        )
        .await;
    put_external_catalog_bridge_response(&table.store, BUCKET, &table.namespace, "events", request)
        .await
        .expect("manual PUT must succeed");
    let bridge = table
        .store
        .get_external_catalog_bridge(BUCKET, "analytics", "events")
        .await
        .expect("read manual bridge")
        .expect("manual bridge");
    assert!(bridge.last_synced_metadata_location.is_none());
    assert!(
        crate::table_catalog::parse_table_catalog_update_time(bridge.updated_at.as_deref()).expect("manual PUT timestamp")
            > crate::table_catalog::parse_table_catalog_update_time(staged.updated_at.as_deref())
                .expect("initial staging timestamp")
    );
    bridge
}

#[tokio::test]
async fn staged_sync_retry_preserves_advanced_timestamp_through_recovery_and_bridge_replay() {
    use crate::table_catalog::CommitLogStatus;

    let table = TestTable::new().await;
    let (entry, request) = seed_named_explicit_commit_target(&table, "staged-sync.metadata.json").await;
    let target = request["new-metadata-location"]
        .as_str()
        .expect("target metadata path")
        .to_string();
    let commit_id = "staged-sync";
    let idempotency_key = "staged-sync-key";
    let sync = ExternalCatalogBridgeSyncRequest {
        catalog: "glue".to_string(),
        external_catalog_id: Some("glue-prod".to_string()),
        external_namespace: "analytics".to_string(),
        external_table: "events".to_string(),
        external_table_uuid: Some(entry.table_uuid.clone()),
        metadata_location: target.clone(),
        external_version_token: Some("glue-synced".to_string()),
        expected_version_token: Some(entry.version_token.clone()),
        expected_metadata_location: Some(entry.metadata_location.clone()),
        commit_id: Some(commit_id.to_string()),
        idempotency_key: Some(idempotency_key.to_string()),
        policy_mode: Some("rustfs-authoritative".to_string()),
        credential_mode: Some("rustfs-table-credentials".to_string()),
        rollback_strategy: Some("retain-current-pointer".to_string()),
        properties: BTreeMap::new(),
    };
    let run_sync = |request: ExternalCatalogBridgeSyncRequest| {
        let table = &table;
        async move {
            let backend = trusted_table_commit_backend(&table.backend);
            let result =
                sync_external_catalog_bridge_response(&table.store, &backend, BUCKET, &table.namespace, "events", request, true)
                    .await;
            backend.finish(result).await
        }
    };
    let name = IdentifierSegment::parse("events").expect("table name");
    let table_path = table.store.paths.table_entry_path(BUCKET, &table.namespace, &name);
    let commit_path = table.store.paths.commit_log_entry_path(BUCKET, &entry.table_id, commit_id);
    let bridge_path = table
        .store
        .paths
        .external_catalog_bridge_path(BUCKET, &table.namespace, &name);
    let catalog_bucket = table.store.catalog_bucket();
    table.backend.fail_next_put(catalog_bucket, &table_path).await;
    assert_eq!(
        run_sync(sync.clone())
            .await
            .expect_err("initial table CAS must fail")
            .status_code(),
        Some(StatusCode::INTERNAL_SERVER_ERROR)
    );
    let staged = table
        .store
        .get_commit_by_id(BUCKET, &entry.table_id, commit_id)
        .await
        .expect("read initial log")
        .expect("initial staged log");
    assert_eq!(staged.status, CommitLogStatus::Staged);
    assert_eq!(
        staged,
        table
            .store
            .get_commit_by_idempotency_key(BUCKET, &entry.table_id, idempotency_key)
            .await
            .expect("read initial index")
            .expect("initial index")
    );
    let manual_bridge = put_manual_bridge_after_staging(&table, &entry, &staged).await;

    let pause = table.backend.pause_next_put(catalog_bucket, &table_path).await;
    let (retried, ()) = tokio::time::timeout(StdDuration::from_secs(10), async {
        tokio::join!(run_sync(sync.clone()), async {
            pause.wait_started().await;
            // Staging has finished. Fail only post-CAS finalization and the subsequent bridge PUT.
            table.backend.fail_next_put(catalog_bucket, &commit_path).await;
            table.backend.fail_next_put(catalog_bucket, &bridge_path).await;
            pause.release();
        })
    })
    .await
    .expect("the staged sync retry must reach the table CAS");
    assert_eq!(
        retried.expect_err("post-CAS bridge PUT must fail").status_code(),
        Some(StatusCode::INTERNAL_SERVER_ERROR)
    );

    let live = table
        .store
        .load_table(BUCKET, "analytics", "events")
        .await
        .expect("read published table")
        .expect("table exists");
    assert_eq!(live.metadata_location, target);
    assert_eq!(live.version_token, staged.new_version_token);
    let advanced = table
        .store
        .get_commit_by_id(BUCKET, &entry.table_id, commit_id)
        .await
        .expect("read staged log after CAS")
        .expect("staged log");
    assert_eq!(advanced.status, CommitLogStatus::Staged);
    assert_eq!(advanced.updated_at, live.updated_at);
    assert!(
        crate::table_catalog::parse_table_catalog_update_time(advanced.updated_at.as_deref())
            .expect("advanced staging timestamp")
            > crate::table_catalog::parse_table_catalog_update_time(manual_bridge.updated_at.as_deref())
                .expect("manual PUT timestamp")
    );
    assert_eq!(
        advanced,
        table
            .store
            .get_commit_by_idempotency_key(BUCKET, &entry.table_id, idempotency_key)
            .await
            .expect("read advanced index")
            .expect("advanced index")
    );
    assert_eq!(
        table
            .store
            .get_external_catalog_bridge(BUCKET, "analytics", "events")
            .await
            .expect("read unchanged bridge"),
        Some(manual_bridge)
    );

    let report = table
        .store
        .recover_table_commits(BUCKET, "analytics", "events")
        .await
        .expect("recover winning staged commit");
    assert_eq!(report.finalized_count, 1);
    let mut committed = advanced;
    committed.status = CommitLogStatus::Committed;
    assert_eq!(
        table
            .store
            .get_commit_by_id(BUCKET, &entry.table_id, commit_id)
            .await
            .expect("read recovered log"),
        Some(committed.clone())
    );
    assert_eq!(
        table
            .store
            .get_commit_by_idempotency_key(BUCKET, &entry.table_id, idempotency_key)
            .await
            .expect("read recovered index"),
        Some(committed)
    );
    let replay = run_sync(sync).await.expect("replay must persist the synced bridge");
    let bridge = replay.bridge.bridge.expect("synced bridge");
    assert_eq!(bridge.external_version_token.as_deref(), Some("glue-synced"));
    assert_eq!(bridge.last_synced_metadata_location.as_deref(), Some(target.as_str()));
    let persisted = table
        .store
        .get_external_catalog_bridge(BUCKET, "analytics", "events")
        .await
        .expect("read persisted synced bridge")
        .expect("persisted bridge");
    assert_eq!(external_catalog_bridge_state_response(persisted), bridge);
}

#[tokio::test]
async fn external_catalog_sync_retry_persists_new_bridge_after_transient_bridge_put_failure() {
    run_sync_with_interleaving(SyncInterleaving::FailedPut).await;
}

#[tokio::test]
async fn sync_retry_cannot_overwrite_a_concurrent_manual_bridge_put() {
    run_sync_with_interleaving(SyncInterleaving::ConcurrentPut).await;
}

#[tokio::test]
async fn sync_racing_an_identical_commit_cannot_overwrite_a_later_manual_edit() {
    run_sync_with_interleaving(SyncInterleaving::ConcurrentCommit).await;
}

enum SyncInterleaving {
    FailedPut,
    ConcurrentPut,
    ConcurrentCommit,
}

async fn run_sync_with_interleaving(race: SyncInterleaving) {
    let table = TestTable::new().await;
    let (entry0, req0) = seed_named_explicit_commit_target(&table, "sync-v1.metadata.json").await;
    let v1_key = req0["new-metadata-location"].as_str().expect("v1 path").to_string();
    let run_sync = |request: ExternalCatalogBridgeSyncRequest| {
        let table_ref = &table;
        async move {
            let backend = trusted_table_commit_backend(&table_ref.backend);
            let result = sync_external_catalog_bridge_response(
                &table_ref.store,
                &backend,
                BUCKET,
                &table_ref.namespace,
                "events",
                request,
                true,
            )
            .await;
            backend.finish(result).await
        }
    };
    let sync0 = ExternalCatalogBridgeSyncRequest {
        catalog: "glue".to_string(),
        external_catalog_id: Some("glue-prod".to_string()),
        external_namespace: "analytics".to_string(),
        external_table: "events".to_string(),
        external_table_uuid: Some(entry0.table_uuid.clone()),
        metadata_location: v1_key.clone(),
        external_version_token: Some("glue-v1".to_string()),
        expected_version_token: Some(entry0.version_token),
        expected_metadata_location: Some(entry0.metadata_location),
        commit_id: Some("sync-0".to_string()),
        idempotency_key: None,
        policy_mode: Some("rustfs-authoritative".to_string()),
        credential_mode: Some("rustfs-table-credentials".to_string()),
        rollback_strategy: Some("retain-current-pointer".to_string()),
        properties: BTreeMap::new(),
    };
    let res0 = run_sync(sync0.clone()).await.expect("initial sync-0 should persist glue-v1");
    assert_eq!(res0.bridge.bridge.expect("bridge v1").external_version_token.as_deref(), Some("glue-v1"));

    let entry1 = table
        .store
        .load_table(BUCKET, "analytics", "events")
        .await
        .expect("load table v1")
        .expect("table exists");
    let v2_key = crate::table_catalog::table_metadata_file_path_for_entry(&entry1, "sync-v2.metadata.json").expect("v2 path");
    let mut v2_meta = table.initial.metadata.clone();
    v2_meta["properties"] = retention_properties("1");
    v2_meta["metadata-log"] = json!([{
        "metadata-file": v1_key,
        "timestamp-ms": table.initial.metadata["last-updated-ms"]
    }]);
    table.backend.put_json(BUCKET, &v2_key, v2_meta).await;

    let sync1 = ExternalCatalogBridgeSyncRequest {
        catalog: "glue".to_string(),
        external_catalog_id: Some("glue-prod".to_string()),
        external_namespace: "analytics".to_string(),
        external_table: "events".to_string(),
        external_table_uuid: Some(entry1.table_uuid.clone()),
        metadata_location: v2_key.clone(),
        external_version_token: Some("glue-v2".to_string()),
        expected_version_token: Some(entry1.version_token),
        expected_metadata_location: Some(entry1.metadata_location),
        commit_id: Some("sync-1".to_string()),
        idempotency_key: None,
        policy_mode: Some("rustfs-authoritative".to_string()),
        credential_mode: Some("rustfs-table-credentials".to_string()),
        rollback_strategy: Some("retain-current-pointer".to_string()),
        properties: BTreeMap::new(),
    };
    let bridge_path = table.store.paths.external_catalog_bridge_path(
        BUCKET,
        &table.namespace,
        &IdentifierSegment::parse("events").expect("table name"),
    );
    if matches!(race, SyncInterleaving::ConcurrentCommit) {
        let pause = table.backend.pause_before_next_read(BUCKET, &v2_key).await;
        let (first, manual) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(run_sync(sync1.clone()), async {
                pause.wait_started().await;
                run_sync(sync1.clone()).await.expect("other request wins");
                let mut edit = table
                    .store
                    .get_external_catalog_bridge(BUCKET, "analytics", "events")
                    .await
                    .expect("read winner")
                    .expect("bridge");
                edit.last_synced_metadata_location = None;
                edit.external_version_token = Some("manual-after-winner".into());
                let saved = table.store.put_external_catalog_bridge(edit).await.expect("manual PUT");
                pause.release();
                saved
            })
        })
        .await
        .expect("sync reaches target read before publication");
        assert_eq!(
            table
                .store
                .get_external_catalog_bridge(BUCKET, "analytics", "events")
                .await
                .expect("bridge"),
            Some(manual)
        );
        assert_eq!(first.expect_err("manual change must win").status_code(), Some(StatusCode::CONFLICT));
        return;
    }
    table.backend.fail_next_put(table.store.catalog_bucket(), &bridge_path).await;
    run_sync(sync1.clone())
        .await
        .expect_err("transient bridge PUT failure should surface an error");
    assert_eq!(
        table
            .store
            .load_table(BUCKET, "analytics", "events")
            .await
            .expect("load table v2")
            .expect("table exists")
            .metadata_location,
        v2_key,
        "table commit succeeded before transient bridge PUT failure"
    );
    assert_eq!(
        table
            .store
            .get_external_catalog_bridge(BUCKET, "analytics", "events")
            .await
            .expect("read stale bridge")
            .expect("bridge exists")
            .external_version_token
            .as_deref(),
        Some("glue-v1")
    );

    if matches!(race, SyncInterleaving::ConcurrentPut) {
        let mut edit = table
            .store
            .get_external_catalog_bridge(BUCKET, "analytics", "events")
            .await
            .expect("read old bridge")
            .expect("bridge exists");
        edit.last_synced_metadata_location = None;
        edit.external_version_token = Some("manual".into());
        let pause = table.backend.pause_next_put(table.store.catalog_bucket(), &bridge_path).await;
        let (result, manual) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(run_sync(sync1.clone()), async {
                pause.wait_started().await;
                let saved = table.store.put_external_catalog_bridge(edit).await.expect("manual PUT");
                pause.release();
                saved
            })
        })
        .await
        .expect("retry reaches conditional write");
        assert_eq!(
            table
                .store
                .get_external_catalog_bridge(BUCKET, "analytics", "events")
                .await
                .expect("read saved configuration"),
            Some(manual)
        );
        assert_eq!(
            result.expect_err("concurrent change must conflict").status_code(),
            Some(StatusCode::CONFLICT)
        );
        return;
    }

    let retried = run_sync(sync1.clone())
        .await
        .expect("retrying sync-1 must persist glue-v2 instead of returning stale glue-v1");
    assert_eq!(object_key(&retried.table.metadata_location), v2_key);
    assert_eq!(
        retried
            .bridge
            .bridge
            .expect("updated bridge")
            .external_version_token
            .as_deref(),
        Some("glue-v2")
    );
    let stored = table
        .store
        .get_external_catalog_bridge(BUCKET, "analytics", "events")
        .await
        .expect("read persisted bridge")
        .expect("bridge exists");
    assert_eq!(stored.external_version_token.as_deref(), Some("glue-v2"));
    assert_eq!(stored.metadata_location.as_deref(), Some(v2_key.as_str()));

    // A manual PUT /bridge omitting metadata_location on the same head must survive replaying sync-1.
    let manual = put_external_catalog_bridge_response(
        &table.store,
        BUCKET,
        &table.namespace,
        "events",
        ExternalCatalogBridgeRequest {
            catalog: "glue".to_string(),
            external_catalog_id: Some("glue-prod".to_string()),
            external_namespace: "analytics".to_string(),
            external_table: "events".to_string(),
            external_table_uuid: Some(entry1.table_uuid.clone()),
            metadata_location: None,
            external_version_token: Some("manual-v2".to_string()),
            policy_mode: Some("rustfs-authoritative".to_string()),
            credential_mode: Some("rustfs-table-credentials".to_string()),
            sync_mode: Some("manual".to_string()),
            properties: BTreeMap::new(),
        },
    )
    .await
    .expect("manual bridge PUT without metadata_location should succeed");
    assert_eq!(
        manual
            .bridge
            .as_ref()
            .expect("manual bridge")
            .external_version_token
            .as_deref(),
        Some("manual-v2")
    );
    let replayed_after_manual = run_sync(sync1)
        .await
        .expect("replaying sync-1 must preserve manual PUT bridge");
    let preserved_manual = replayed_after_manual.bridge.bridge.expect("preserved manual bridge");
    assert_eq!(preserved_manual.external_version_token.as_deref(), Some("manual-v2"));
    assert_eq!(preserved_manual.metadata_location, None);

    // Rolling back from V2 to V1 mints a new version_token, so replaying sync-0 must not rewind
    // a bridge synced at V2 even though the rolled-back head path matches sync-0's target V1.
    table
        .store
        .put_external_catalog_bridge(stored.clone())
        .await
        .expect("restore glue-v2 synced bridge before rollback");
    let head_v2 = table
        .store
        .load_table(BUCKET, "analytics", "events")
        .await
        .expect("load head v2")
        .expect("table exists");
    let rolled_back = rollback(&table, &v1_key, head_v2.version_token)
        .await
        .expect("rollback from V2 to V1 should succeed");
    assert_eq!(object_key(&rolled_back.metadata_location), v1_key);
    let replayed_sync0 = run_sync(sync0)
        .await
        .expect("replaying sync-0 after rollback to V1 should succeed without rewinding bridge");
    assert_eq!(object_key(&replayed_sync0.table.metadata_location), v1_key);
    assert_eq!(
        replayed_sync0
            .bridge
            .bridge
            .expect("bridge preserved after rollback")
            .external_version_token
            .as_deref(),
        Some("glue-v2")
    );
    assert_eq!(
        table
            .store
            .get_external_catalog_bridge(BUCKET, "analytics", "events")
            .await
            .expect("read bridge after rollback replay")
            .expect("bridge exists")
            .external_version_token
            .as_deref(),
        Some("glue-v2")
    );
}

#[tokio::test]
async fn external_catalog_sync_retry_recovers_after_rollback_resync_and_presync_manual_put() {
    let table = TestTable::new().await;
    let (entry0, req1) = seed_named_explicit_commit_target(&table, "bridge-v1.metadata.json").await;
    let v0_key = entry0.metadata_location.clone();
    let v1_key = req1["new-metadata-location"].as_str().expect("v1 path").to_string();
    let run_sync = |request: ExternalCatalogBridgeSyncRequest| {
        let table_ref = &table;
        async move {
            let backend = trusted_table_commit_backend(&table_ref.backend);
            let result = sync_external_catalog_bridge_response(
                &table_ref.store,
                &backend,
                BUCKET,
                &table_ref.namespace,
                "events",
                request,
                true,
            )
            .await;
            backend.finish(result).await
        }
    };
    let bridge_path = table.store.paths.external_catalog_bridge_path(
        BUCKET,
        &table.namespace,
        &IdentifierSegment::parse("events").expect("table name"),
    );

    // Path B: pre-sync manual PUT /bridge (V0, glue-v0) followed by transient bridge PUT failure on sync-1 (V0 -> V1).
    put_external_catalog_bridge_response(
        &table.store,
        BUCKET,
        &table.namespace,
        "events",
        ExternalCatalogBridgeRequest {
            catalog: "glue".to_string(),
            external_catalog_id: Some("glue-prod".to_string()),
            external_namespace: "analytics".to_string(),
            external_table: "events".to_string(),
            external_table_uuid: Some(entry0.table_uuid.clone()),
            metadata_location: Some(v0_key.clone()),
            external_version_token: Some("glue-v0".to_string()),
            policy_mode: Some("rustfs-authoritative".to_string()),
            credential_mode: Some("rustfs-table-credentials".to_string()),
            sync_mode: Some("manual".to_string()),
            properties: BTreeMap::new(),
        },
    )
    .await
    .expect("pre-sync manual PUT /bridge should succeed");

    let sync1 = ExternalCatalogBridgeSyncRequest {
        catalog: "glue".to_string(),
        external_catalog_id: Some("glue-prod".to_string()),
        external_namespace: "analytics".to_string(),
        external_table: "events".to_string(),
        external_table_uuid: Some(entry0.table_uuid.clone()),
        metadata_location: v1_key.clone(),
        external_version_token: Some("glue-v1".to_string()),
        expected_version_token: Some(entry0.version_token),
        expected_metadata_location: Some(v0_key),
        commit_id: Some("sync-after-manual-1".to_string()),
        idempotency_key: None,
        policy_mode: Some("rustfs-authoritative".to_string()),
        credential_mode: Some("rustfs-table-credentials".to_string()),
        rollback_strategy: Some("retain-current-pointer".to_string()),
        properties: BTreeMap::new(),
    };
    table.backend.fail_next_put(table.store.catalog_bucket(), &bridge_path).await;
    run_sync(sync1.clone())
        .await
        .expect_err("transient bridge PUT failure on sync-1 should fail");
    let recovered1 = run_sync(sync1)
        .await
        .expect("retrying sync-1 must overwrite stale pre-sync manual PUT bridge");
    assert_eq!(
        recovered1
            .bridge
            .bridge
            .expect("recovered sync-1 bridge")
            .external_version_token
            .as_deref(),
        Some("glue-v1")
    );

    // Path A: sync-2 (V1 -> V2, glue-v2) -> rollback (V2 -> V1) -> sync-3 (V1 -> V2, glue-v2-repaired) fails bridge PUT.
    let entry1 = table
        .store
        .load_table(BUCKET, "analytics", "events")
        .await
        .expect("load V1")
        .expect("table exists");
    let v2_key = crate::table_catalog::table_metadata_file_path_for_entry(&entry1, "bridge-v2.metadata.json").expect("v2 path");
    let mut v2_meta = table.initial.metadata.clone();
    v2_meta["properties"] = retention_properties("1");
    v2_meta["metadata-log"] = json!([{
        "metadata-file": v1_key,
        "timestamp-ms": table.initial.metadata["last-updated-ms"]
    }]);
    table.backend.put_json(BUCKET, &v2_key, v2_meta).await;

    let sync2 = ExternalCatalogBridgeSyncRequest {
        catalog: "glue".to_string(),
        external_catalog_id: Some("glue-prod".to_string()),
        external_namespace: "analytics".to_string(),
        external_table: "events".to_string(),
        external_table_uuid: Some(entry1.table_uuid.clone()),
        metadata_location: v2_key.clone(),
        external_version_token: Some("glue-v2".to_string()),
        expected_version_token: Some(entry1.version_token),
        expected_metadata_location: Some(entry1.metadata_location),
        commit_id: Some("sync-v2".to_string()),
        idempotency_key: None,
        policy_mode: Some("rustfs-authoritative".to_string()),
        credential_mode: Some("rustfs-table-credentials".to_string()),
        rollback_strategy: Some("retain-current-pointer".to_string()),
        properties: BTreeMap::new(),
    };
    let synced2 = run_sync(sync2).await.expect("sync-2 to V2 should succeed");
    assert_eq!(
        synced2
            .bridge
            .bridge
            .expect("sync-2 bridge")
            .external_version_token
            .as_deref(),
        Some("glue-v2")
    );

    let entry2 = table
        .store
        .load_table(BUCKET, "analytics", "events")
        .await
        .expect("load V2")
        .expect("table exists");
    let rolled_back = rollback(&table, &v1_key, entry2.version_token)
        .await
        .expect("rollback V2 -> V1 should succeed");
    let sync3 = ExternalCatalogBridgeSyncRequest {
        catalog: "glue".to_string(),
        external_catalog_id: Some("glue-prod".to_string()),
        external_namespace: "analytics".to_string(),
        external_table: "events".to_string(),
        external_table_uuid: Some(entry1.table_uuid),
        metadata_location: v2_key.clone(),
        external_version_token: Some("glue-v2-repaired".to_string()),
        expected_version_token: Some(rolled_back.version_token),
        expected_metadata_location: Some(v1_key),
        commit_id: Some("sync-v2-repaired".to_string()),
        idempotency_key: None,
        policy_mode: Some("rustfs-authoritative".to_string()),
        credential_mode: Some("rustfs-table-credentials".to_string()),
        rollback_strategy: Some("retain-current-pointer".to_string()),
        properties: BTreeMap::new(),
    };
    table.backend.fail_next_put(table.store.catalog_bucket(), &bridge_path).await;
    run_sync(sync3.clone())
        .await
        .expect_err("transient bridge PUT failure on sync-3 should fail");
    let recovered3 = run_sync(sync3)
        .await
        .expect("retrying sync-3 on reused V2 path must persist glue-v2-repaired");
    assert_eq!(
        recovered3
            .bridge
            .bridge
            .expect("repaired sync-3 bridge")
            .external_version_token
            .as_deref(),
        Some("glue-v2-repaired")
    );
    assert_eq!(
        table
            .store
            .get_external_catalog_bridge(BUCKET, "analytics", "events")
            .await
            .expect("read repaired bridge")
            .expect("bridge exists")
            .external_version_token
            .as_deref(),
        Some("glue-v2-repaired")
    );
}

#[tokio::test]
async fn non_fingerprinted_committed_retries_avoid_stale_current_toctou_on_rollback_and_sync() {
    // 1. Mixed-fleet gate-off rollback retry with stale pre-read current must replay live head instead of 409.
    {
        let table = TestTable::new().await;
        let a = table.commit(update_properties("step-a", retention_properties("1"))).await;
        let b = table
            .commit_with(
                &TableCommitObjectBackend::rolling_upgrade(table.backend.clone()),
                update_properties("step-b", json!({"owner": "b"})),
            )
            .await;
        assert!(table.exists(&table.initial.metadata_location).await);
        let entry_b = table
            .store
            .load_table(BUCKET, "analytics", "events")
            .await
            .expect("load B")
            .expect("table exists");
        let rollback_req = RollbackTableRequest {
            metadata_location: a.metadata_location.clone(),
            version_token: entry_b.version_token.clone(),
            commit_id: Some("gate-off-rb".to_string()),
            idempotency_key: None,
        };
        let log_path = table
            .store
            .paths
            .commit_log_entry_path(BUCKET, &entry_b.table_id, "gate-off-rb");
        let pause = table
            .backend
            .pause_before_next_read(table.store.catalog_bucket(), &log_path)
            .await;
        let run_rb = |req: RollbackTableRequest, retention_enabled: bool| {
            let table_ref = &table;
            async move {
                let backend = if retention_enabled {
                    trusted_table_commit_backend(&table_ref.backend)
                } else {
                    TableCommitObjectBackend::rolling_upgrade(table_ref.backend.clone())
                };
                let result =
                    rollback_table_response(&table_ref.store, &backend, BUCKET, &table_ref.namespace, "events", req).await;
                backend.finish(result).await
            }
        };
        let (retried, head_c) = tokio::time::timeout(StdDuration::from_secs(10), async {
            tokio::join!(run_rb(rollback_req.clone(), true), async {
                pause.wait_started().await;
                run_rb(rollback_req.clone(), false)
                    .await
                    .expect("gate-off rollback winner should publish");
                let log = table
                    .store
                    .get_commit_by_id(BUCKET, &entry_b.table_id, "gate-off-rb")
                    .await
                    .expect("read rollback log")
                    .expect("log exists");
                assert!(log.request_fingerprint.is_none());
                let c = table.commit(update_properties("step-c", json!({"owner": "c"}))).await;
                assert!(!table.exists(&table.initial.metadata_location).await, "V0 deleted after C");
                assert!(table.exists(&b.metadata_location).await, "B still exists for non-fingerprinted replay");
                pause.release();
                c
            })
        })
        .await
        .expect("mixed-fleet rollback retry should complete");
        let replayed = retried.expect("committed non-fingerprinted rollback retry must not re-check deleted V0");
        assert_eq!(replayed.metadata_location, head_c.metadata_location);
        assert_eq!(replayed.version_token, head_c.version_token);
    }

    // 2. Mixed-fleet gate-off sync retry with stale pre-read current must preserve a subsequent manual PUT /bridge.
    {
        let table = TestTable::new().await;
        let (entry0, req1) = seed_named_explicit_commit_target(&table, "gate-off-sync-v1.metadata.json").await;
        let v1_key = req1["new-metadata-location"].as_str().expect("v1 path").to_string();
        let sync_req = ExternalCatalogBridgeSyncRequest {
            catalog: "glue".to_string(),
            external_catalog_id: Some("glue-prod".to_string()),
            external_namespace: "analytics".to_string(),
            external_table: "events".to_string(),
            external_table_uuid: Some(entry0.table_uuid.clone()),
            metadata_location: v1_key.clone(),
            external_version_token: Some("glue-v1".to_string()),
            expected_version_token: Some(entry0.version_token.clone()),
            expected_metadata_location: Some(entry0.metadata_location.clone()),
            commit_id: Some("gate-off-sync".to_string()),
            idempotency_key: None,
            policy_mode: Some("rustfs-authoritative".to_string()),
            credential_mode: Some("rustfs-table-credentials".to_string()),
            rollback_strategy: Some("retain-current-pointer".to_string()),
            properties: BTreeMap::new(),
        };
        let log_path = table
            .store
            .paths
            .commit_log_entry_path(BUCKET, &entry0.table_id, "gate-off-sync");
        let pause = table
            .backend
            .pause_before_next_read(table.store.catalog_bucket(), &log_path)
            .await;
        let run_sync = |req: ExternalCatalogBridgeSyncRequest, retention_enabled: bool| {
            let table_ref = &table;
            async move {
                let backend = if retention_enabled {
                    trusted_table_commit_backend(&table_ref.backend)
                } else {
                    TableCommitObjectBackend::rolling_upgrade(table_ref.backend.clone())
                };
                let result = sync_external_catalog_bridge_response(
                    &table_ref.store,
                    &backend,
                    BUCKET,
                    &table_ref.namespace,
                    "events",
                    req,
                    true,
                )
                .await;
                backend.finish(result).await
            }
        };
        let (retried, ()) = tokio::time::timeout(StdDuration::from_secs(10), async {
            tokio::join!(run_sync(sync_req.clone(), true), async {
                pause.wait_started().await;
                run_sync(sync_req.clone(), false)
                    .await
                    .expect("gate-off sync winner should publish");
                let log = table
                    .store
                    .get_commit_by_id(BUCKET, &entry0.table_id, "gate-off-sync")
                    .await
                    .expect("read sync log")
                    .expect("log exists");
                assert!(log.request_fingerprint.is_none());
                put_external_catalog_bridge_response(
                    &table.store,
                    BUCKET,
                    &table.namespace,
                    "events",
                    ExternalCatalogBridgeRequest {
                        catalog: "glue".to_string(),
                        external_catalog_id: Some("glue-prod".to_string()),
                        external_namespace: "analytics".to_string(),
                        external_table: "events".to_string(),
                        external_table_uuid: Some(entry0.table_uuid.clone()),
                        metadata_location: None,
                        external_version_token: Some("manual-v1".to_string()),
                        policy_mode: Some("rustfs-authoritative".to_string()),
                        credential_mode: Some("rustfs-table-credentials".to_string()),
                        sync_mode: Some("manual".to_string()),
                        properties: BTreeMap::new(),
                    },
                )
                .await
                .expect("manual PUT /bridge on V1 should succeed");
                pause.release();
            })
        })
        .await
        .expect("mixed-fleet sync retry should complete");
        let replayed = retried.expect("committed non-fingerprinted sync retry should replay");
        assert_eq!(object_key(&replayed.table.metadata_location), v1_key);
        assert_eq!(
            replayed
                .bridge
                .bridge
                .expect("preserved manual bridge")
                .external_version_token
                .as_deref(),
            Some("manual-v1")
        );
        assert_eq!(
            table
                .store
                .get_external_catalog_bridge(BUCKET, "analytics", "events")
                .await
                .expect("read bridge after sync retry")
                .expect("bridge exists")
                .external_version_token
                .as_deref(),
            Some("manual-v1")
        );
    }
}

#[tokio::test]
async fn external_catalog_sync_retry_recovers_after_all_presync_manual_put_sequences() {
    async fn run_sync_for(
        table: &TestTable,
        request: ExternalCatalogBridgeSyncRequest,
    ) -> S3Result<ExternalCatalogBridgeSyncResponse> {
        let backend = trusted_table_commit_backend(&table.backend);
        let result =
            sync_external_catalog_bridge_response(&table.store, &backend, BUCKET, &table.namespace, "events", request, true)
                .await;
        backend.finish(result).await
    }

    // (a) Pre-sync PUT /bridge with metadata_location: None (plus future-skewed clock) -> sync fails bridge PUT -> retry persists.
    {
        let table = TestTable::new().await;
        let (entry0, req1) = seed_named_explicit_commit_target(&table, "presync-none-v1.metadata.json").await;
        let v1_key = req1["new-metadata-location"].as_str().expect("v1 path").to_string();
        let bridge_path = table.store.paths.external_catalog_bridge_path(
            BUCKET,
            &table.namespace,
            &IdentifierSegment::parse("events").expect("table name"),
        );
        put_external_catalog_bridge_response(
            &table.store,
            BUCKET,
            &table.namespace,
            "events",
            ExternalCatalogBridgeRequest {
                catalog: "glue".to_string(),
                external_catalog_id: Some("glue-prod".to_string()),
                external_namespace: "analytics".to_string(),
                external_table: "events".to_string(),
                external_table_uuid: Some(entry0.table_uuid.clone()),
                metadata_location: None,
                external_version_token: Some("pre-glue-none".to_string()),
                policy_mode: Some("rustfs-authoritative".to_string()),
                credential_mode: Some("rustfs-table-credentials".to_string()),
                sync_mode: Some("manual".to_string()),
                properties: BTreeMap::new(),
            },
        )
        .await
        .expect("pre-sync PUT with metadata_location: None should succeed");
        // Simulate a future-skewed node writing the pre-sync manual bridge.
        let mut skewed = table
            .store
            .get_external_catalog_bridge(BUCKET, "analytics", "events")
            .await
            .expect("read pre-sync bridge")
            .expect("bridge exists");
        skewed.updated_at = Some("2099-01-01T00:00:00Z".to_string());
        table
            .backend
            .put_json(
                table.store.catalog_bucket(),
                &bridge_path,
                serde_json::to_value(&skewed).expect("serialize skewed bridge"),
            )
            .await;

        let sync1 = ExternalCatalogBridgeSyncRequest {
            catalog: "glue".to_string(),
            external_catalog_id: Some("glue-prod".to_string()),
            external_namespace: "analytics".to_string(),
            external_table: "events".to_string(),
            external_table_uuid: Some(entry0.table_uuid.clone()),
            metadata_location: v1_key.clone(),
            external_version_token: Some("glue-v1".to_string()),
            expected_version_token: Some(entry0.version_token),
            expected_metadata_location: Some(entry0.metadata_location),
            commit_id: Some("presync-none-sync1".to_string()),
            idempotency_key: None,
            policy_mode: Some("rustfs-authoritative".to_string()),
            credential_mode: Some("rustfs-table-credentials".to_string()),
            rollback_strategy: Some("retain-current-pointer".to_string()),
            properties: BTreeMap::new(),
        };
        table.backend.fail_next_put(table.store.catalog_bucket(), &bridge_path).await;
        run_sync_for(&table, sync1.clone())
            .await
            .expect_err("transient bridge PUT failure should surface");
        let recovered = run_sync_for(&table, sync1.clone())
            .await
            .expect("retry must persist glue-v1 over pre-sync PUT with metadata_location: None");
        let recovered_bridge = recovered.bridge.bridge.expect("recovered bridge");
        assert_eq!(recovered_bridge.external_version_token.as_deref(), Some("glue-v1"));
        assert_eq!(recovered_bridge.last_synced_metadata_location.as_deref(), Some(v1_key.as_str()));

        // A subsequent post-commit manual PUT omitting metadata_location must still survive replay even under future skew.
        put_external_catalog_bridge_response(
            &table.store,
            BUCKET,
            &table.namespace,
            "events",
            ExternalCatalogBridgeRequest {
                catalog: "glue".to_string(),
                external_catalog_id: Some("glue-prod".to_string()),
                external_namespace: "analytics".to_string(),
                external_table: "events".to_string(),
                external_table_uuid: Some(entry0.table_uuid),
                metadata_location: None,
                external_version_token: Some("post-manual-none".to_string()),
                policy_mode: Some("rustfs-authoritative".to_string()),
                credential_mode: Some("rustfs-table-credentials".to_string()),
                sync_mode: Some("manual".to_string()),
                properties: BTreeMap::new(),
            },
        )
        .await
        .expect("post-commit manual PUT should succeed");
        let replayed = run_sync_for(&table, sync1.clone())
            .await
            .expect("replay must preserve post-commit manual PUT");
        assert_eq!(
            replayed
                .bridge
                .bridge
                .expect("post manual bridge")
                .external_version_token
                .as_deref(),
            Some("post-manual-none")
        );

        // Renaming the table out and back advances TableEntry.updated_at while preserving version_token;
        // replaying sync1 must compare against immutable commit_log.updated_at and keep the manual PUT.
        table
            .store
            .rename_table(BUCKET, "analytics", "events", "analytics", "events_renamed")
            .await
            .expect("rename events -> events_renamed should succeed");
        table
            .store
            .rename_table(BUCKET, "analytics", "events_renamed", "analytics", "events")
            .await
            .expect("rename events_renamed -> events should succeed");
        let replayed_after_rename = run_sync_for(&table, sync1)
            .await
            .expect("replay after rename round-trip must preserve post-commit manual PUT");
        assert_eq!(
            replayed_after_rename
                .bridge
                .bridge
                .expect("manual bridge preserved after rename round-trip")
                .external_version_token
                .as_deref(),
            Some("post-manual-none")
        );
    }

    // (b) Pre-sync PUT /bridge (V0) -> intermediate normal commit (V0 -> V1) -> sync (V1 -> V2) fails bridge PUT -> retry persists.
    {
        let table = TestTable::new().await;
        let v0_key = object_key(&table.initial.metadata_location);
        let entry0 = table
            .store
            .load_table(BUCKET, "analytics", "events")
            .await
            .expect("load V0")
            .expect("table exists");
        let bridge_path = table.store.paths.external_catalog_bridge_path(
            BUCKET,
            &table.namespace,
            &IdentifierSegment::parse("events").expect("table name"),
        );
        put_external_catalog_bridge_response(
            &table.store,
            BUCKET,
            &table.namespace,
            "events",
            ExternalCatalogBridgeRequest {
                catalog: "glue".to_string(),
                external_catalog_id: Some("glue-prod".to_string()),
                external_namespace: "analytics".to_string(),
                external_table: "events".to_string(),
                external_table_uuid: Some(entry0.table_uuid.clone()),
                metadata_location: Some(v0_key),
                external_version_token: Some("pre-glue-v0".to_string()),
                policy_mode: Some("rustfs-authoritative".to_string()),
                credential_mode: Some("rustfs-table-credentials".to_string()),
                sync_mode: Some("manual".to_string()),
                properties: BTreeMap::new(),
            },
        )
        .await
        .expect("pre-sync PUT at V0 should succeed");

        let v1 = table.commit(update_properties("mid-commit", json!({"owner": "mid"}))).await;
        let entry1 = table
            .store
            .load_table(BUCKET, "analytics", "events")
            .await
            .expect("load V1")
            .expect("table exists");
        let v2_key =
            crate::table_catalog::table_metadata_file_path_for_entry(&entry1, "presync-mid-v2.metadata.json").expect("v2 path");
        let mut v2_meta = v1.metadata.clone();
        v2_meta["metadata-log"] = json!([{
            "metadata-file": entry1.metadata_location,
            "timestamp-ms": v1.metadata["last-updated-ms"]
        }]);
        table.backend.put_json(BUCKET, &v2_key, v2_meta).await;

        let sync_v2 = ExternalCatalogBridgeSyncRequest {
            catalog: "glue".to_string(),
            external_catalog_id: Some("glue-prod".to_string()),
            external_namespace: "analytics".to_string(),
            external_table: "events".to_string(),
            external_table_uuid: Some(entry1.table_uuid),
            metadata_location: v2_key.clone(),
            external_version_token: Some("glue-v2".to_string()),
            expected_version_token: Some(entry1.version_token),
            expected_metadata_location: Some(entry1.metadata_location),
            commit_id: Some("presync-mid-sync".to_string()),
            idempotency_key: None,
            policy_mode: Some("rustfs-authoritative".to_string()),
            credential_mode: Some("rustfs-table-credentials".to_string()),
            rollback_strategy: Some("retain-current-pointer".to_string()),
            properties: BTreeMap::new(),
        };
        table.backend.fail_next_put(table.store.catalog_bucket(), &bridge_path).await;
        run_sync_for(&table, sync_v2.clone())
            .await
            .expect_err("transient bridge PUT failure should surface");
        let recovered = run_sync_for(&table, sync_v2)
            .await
            .expect("retry must persist glue-v2 after intermediate commit");
        assert_eq!(
            recovered
                .bridge
                .bridge
                .expect("recovered v2 bridge")
                .external_version_token
                .as_deref(),
            Some("glue-v2")
        );
    }

    // (c) Pre-sync PUT /bridge (V0, including legacy updated_at: None) -> same-head sync (V0 -> V0) fails bridge PUT -> retry persists.
    for legacy_none_updated_at in [false, true] {
        let table = TestTable::new().await;
        let entry0 = table
            .store
            .load_table(BUCKET, "analytics", "events")
            .await
            .expect("load V0")
            .expect("table exists");
        let bridge_path = table.store.paths.external_catalog_bridge_path(
            BUCKET,
            &table.namespace,
            &IdentifierSegment::parse("events").expect("table name"),
        );
        put_external_catalog_bridge_response(
            &table.store,
            BUCKET,
            &table.namespace,
            "events",
            ExternalCatalogBridgeRequest {
                catalog: "glue".to_string(),
                external_catalog_id: Some("glue-prod".to_string()),
                external_namespace: "analytics".to_string(),
                external_table: "events".to_string(),
                external_table_uuid: Some(entry0.table_uuid.clone()),
                metadata_location: Some(entry0.metadata_location.clone()),
                external_version_token: Some("pre-glue-same".to_string()),
                policy_mode: Some("rustfs-authoritative".to_string()),
                credential_mode: Some("rustfs-table-credentials".to_string()),
                sync_mode: Some("manual".to_string()),
                properties: BTreeMap::new(),
            },
        )
        .await
        .expect("pre-sync PUT at V0 should succeed");
        if legacy_none_updated_at {
            let mut legacy = table
                .store
                .get_external_catalog_bridge(BUCKET, "analytics", "events")
                .await
                .expect("read bridge")
                .expect("bridge exists");
            legacy.updated_at = None;
            table
                .backend
                .put_json(
                    table.store.catalog_bucket(),
                    &bridge_path,
                    serde_json::to_value(&legacy).expect("serialize legacy bridge"),
                )
                .await;
        }

        let sync_same = ExternalCatalogBridgeSyncRequest {
            catalog: "glue".to_string(),
            external_catalog_id: Some("glue-prod".to_string()),
            external_namespace: "analytics".to_string(),
            external_table: "events".to_string(),
            external_table_uuid: Some(entry0.table_uuid),
            metadata_location: entry0.metadata_location.clone(),
            external_version_token: Some("glue-v0-synced".to_string()),
            expected_version_token: Some(entry0.version_token),
            expected_metadata_location: Some(entry0.metadata_location),
            commit_id: Some("presync-same-head".to_string()),
            idempotency_key: None,
            policy_mode: Some("rustfs-authoritative".to_string()),
            credential_mode: Some("rustfs-table-credentials".to_string()),
            rollback_strategy: Some("retain-current-pointer".to_string()),
            properties: BTreeMap::new(),
        };
        table.backend.fail_next_put(table.store.catalog_bucket(), &bridge_path).await;
        run_sync_for(&table, sync_same.clone())
            .await
            .expect_err("transient bridge PUT failure should surface");
        let recovered = run_sync_for(&table, sync_same)
            .await
            .expect("retry must persist glue-v0-synced on V0 -> V0 sync");
        assert_eq!(
            recovered
                .bridge
                .bridge
                .expect("recovered same-head bridge")
                .external_version_token
                .as_deref(),
            Some("glue-v0-synced")
        );
    }
}

#[tokio::test]
async fn gate_off_explicit_commit_retry_skips_deleted_stale_current_metadata_read() {
    let table = TestTable::new().await;
    let (entry0, mut explicit_req) = seed_named_explicit_commit_target(&table, "gate-off-exp-a.metadata.json").await;
    explicit_req["commit-id"] = json!("gate-off-exp-a");
    let rolling = TableCommitObjectBackend::rolling_upgrade(table.backend.clone());
    table.commit_with(&rolling, explicit_req.clone()).await;
    let log = table
        .store
        .get_commit_by_id(BUCKET, &entry0.table_id, "gate-off-exp-a")
        .await
        .expect("read gate-off explicit log")
        .expect("log exists");
    assert!(log.request_fingerprint.is_none());

    let b = table
        .commit_with(
            &TableCommitObjectBackend::rolling_upgrade(table.backend.clone()),
            update_properties("gate-off-exp-b", json!({"owner": "b"})),
        )
        .await;
    let b_key = object_key(&b.metadata_location);

    let log_path = table
        .store
        .paths
        .commit_log_entry_path(BUCKET, &entry0.table_id, "gate-off-exp-a");
    let pause = table
        .backend
        .pause_before_next_read(table.store.catalog_bucket(), &log_path)
        .await;
    let retry_backend = trusted_table_commit_backend(&table.backend);
    let (retried, head_c) = tokio::time::timeout(StdDuration::from_secs(10), async {
        tokio::join!(retry_result_with(&table, &retry_backend, explicit_req), async {
            pause.wait_started().await;
            let c = table
                .commit_with(
                    &TableCommitObjectBackend::rolling_upgrade(table.backend.clone()),
                    update_properties("gate-off-exp-c", json!({"owner": "c"})),
                )
                .await;
            // Remove the stale pre-read current.metadata_location (B) while keeping previous (V0), target (A), and live head (C).
            table
                .backend
                .delete_object(BUCKET, &b_key)
                .await
                .expect("delete stale current B");
            assert!(!table.exists(&b_key).await);
            assert!(table.exists(&entry0.metadata_location).await);
            pause.release();
            c
        })
    })
    .await
    .expect("gate-off explicit retry should complete");
    let replayed = retried.expect("gate-off explicit retry must not fail on deleted stale current.metadata_location");
    assert_eq!(replayed.metadata_location, head_c.metadata_location);
    assert_eq!(replayed.version_token, head_c.version_token);
}
