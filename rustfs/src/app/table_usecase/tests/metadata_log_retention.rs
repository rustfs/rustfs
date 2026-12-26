// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::table_catalog::{
    ICEBERG_METADATA_DELETE_AFTER_COMMIT_ENABLED_PROPERTY, ICEBERG_METADATA_PREVIOUS_VERSIONS_MAX_PROPERTY, IdentifierSegment,
    Namespace, ObjectTableCatalogStore, PostCommitMetadataCleanupBudget, TableMaintenanceConfig,
    TableMetadataCleanupAuthorization, TableMetadataCleanupBacklogDrainResult, TableSnapshotExpirationConfig,
    default_table_metadata_file_path, read_table_metadata_value,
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

#[tokio::test]
async fn rollback_rejects_missing_direct_history_and_preserves_backup_eligibility() {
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

        let result = rollback(&table, &a.metadata_location, b.version_token.clone()).await;
        let expected = if delete_enabled {
            assert_eq!(result.expect_err("A refers to the deleted V0").status_code(), Some(StatusCode::CONFLICT));
            b.metadata_location
        } else {
            assert_eq!(result.expect("A still has its direct history").metadata_location, a.metadata_location);
            a.metadata_location
        };
        let loaded = load_table_response(&table.store, &table.backend, BUCKET, &table.namespace, "events")
            .await
            .expect("table should load after rollback");
        assert_eq!(loaded.metadata_location, expected);
        table
            .store
            .create_object_catalog_backup(BUCKET, None)
            .await
            .expect("live table should remain backup eligible");
    }
}

#[tokio::test]
async fn inline_denial_is_excluded_from_a_large_paged_backlog() {
    let table = TestTable::new().await;
    let history = table.seed_history(500, &[]).await;
    let authorizer = TableCommitObjectBackend::test(
        table.backend.clone(),
        Arc::new(tokio::sync::Mutex::new(Vec::new())),
        Some(history[0].clone()),
    );
    let response = table
        .commit_with(&authorizer, update_properties("bounded", retention_properties("100")))
        .await;
    {
        let state = table.backend.state.lock().await;
        for attempts in [&state.read_attempts, &state.delete_attempts] {
            let total: usize = history
                .iter()
                .map(|key| attempts.get(&(BUCKET.to_string(), key.clone())).copied().unwrap_or(0))
                .sum();
            assert_eq!(total, 15);
            assert!(!attempts.contains_key(&(BUCKET.to_string(), history[0].clone())));
        }
    }
    let backlog = table
        .store
        .get_table_metadata_cleanup_backlog(BUCKET, "analytics", "events")
        .await
        .expect("read backlog")
        .expect("backlog exists");
    assert_eq!(backlog.authorization, TableMetadataCleanupAuthorization::RequiresMaintenanceOrCallerAuth);
    assert_eq!(backlog.pending_candidates, history[16..272]);
    assert_eq!(backlog.pending_pages.len(), 1);
    let allow_all = TableCommitObjectBackend::test(table.backend.clone(), Arc::new(tokio::sync::Mutex::new(Vec::new())), None);
    let retained = metadata_log_keys(&response.metadata);
    let mut deleted = 0;
    for index in 0..10 {
        let result = table
            .store
            .drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer(
                BUCKET,
                "analytics",
                "events",
                PostCommitMetadataCleanupBudget::MAINTENANCE,
                &allow_all,
            )
            .await
            .expect("drain a bounded batch");
        assert!(result.inspected <= 64 && result.deleted <= 64);
        deleted += result.deleted;
        if !result.remaining {
            assert!(index > 0, "large backlog should take multiple batches");
            break;
        }
    }
    assert_eq!(deleted, history.len() - 99 - 16);
    assert!(
        table
            .store
            .get_table_metadata_cleanup_backlog(BUCKET, "analytics", "events")
            .await
            .expect("read backlog")
            .is_none()
    );
    for (index, key) in history.iter().enumerate() {
        assert_eq!(table.exists(key).await, index == 0 || retained.contains(key), "wrong retention for {key}");
    }
}

#[tokio::test]
async fn per_object_denial_is_excluded_from_small_deferred_batch() {
    let table = TestTable::new().await;
    let history = table.seed_history(20, &[]).await;
    let backend = TableCommitObjectBackend::test(
        table.backend.clone(),
        Arc::new(tokio::sync::Mutex::new(Vec::new())),
        Some(history[17].clone()),
    );
    table
        .commit_with(&backend, update_properties("denied-deferred", retention_properties("1")))
        .await;
    for key in &history[..16] {
        assert!(!table.exists(key).await, "{key} should be deleted inline");
    }
    let backlog = table
        .store
        .get_table_metadata_cleanup_backlog(BUCKET, "analytics", "events")
        .await
        .expect("read backlog")
        .expect("authorized candidates should be deferred");
    assert_eq!(backlog.authorization, TableMetadataCleanupAuthorization::Authorized);
    assert_eq!(backlog.pending_candidates, [16, 18, 19].map(|index| history[index].clone()));
    assert!(backlog.pending_pages.is_empty());
    let drained = table
        .store
        .drain_table_metadata_cleanup_backlog_batch(BUCKET, "analytics", "events")
        .await
        .expect("drain");
    assert_eq!(drained.deleted, 3);
    assert!(!drained.remaining);
    for (index, key) in history.iter().enumerate() {
        assert_eq!(table.exists(key).await, index == 17, "wrong retention for {key}");
    }
}

#[tokio::test]
async fn denied_cleanup_cannot_enqueue_work_when_the_first_unchecked_candidate_is_denied() {
    let table = TestTable::new().await;
    let history = table.seed_history(81, &[]).await;
    let backend = TableCommitObjectBackend::test(
        table.backend.clone(),
        Arc::new(tokio::sync::Mutex::new(Vec::new())),
        Some(history[16].clone()),
    );
    table
        .commit_with(&backend, update_properties("denied-handoff", retention_properties("1")))
        .await;
    assert!(!table.exists(&history[15]).await);
    assert!(table.exists(&history[16]).await);
    assert!(table.exists(&history[17]).await);
    assert!(
        table
            .store
            .get_table_metadata_cleanup_backlog(BUCKET, "analytics", "events")
            .await
            .expect("read backlog")
            .is_none()
    );
}

#[tokio::test]
async fn unchecked_backlog_requires_maintenance_authority_or_per_object_caller_authorization() {
    let table = TestTable::new().await;
    let history = table.seed_history(500, &[]).await;
    let backend = TableCommitObjectBackend::test(
        table.backend.clone(),
        Arc::new(tokio::sync::Mutex::new(Vec::new())),
        Some(history[300].clone()),
    );
    table
        .commit_with(&backend, update_properties("unchecked", retention_properties("1")))
        .await;
    let backlog = table
        .store
        .get_table_metadata_cleanup_backlog(BUCKET, "analytics", "events")
        .await
        .expect("read backlog")
        .expect("unchecked candidates should be deferred");
    assert_eq!(backlog.authorization, TableMetadataCleanupAuthorization::RequiresMaintenanceOrCallerAuth);
    assert_eq!(backlog.pending_pages.len(), 1);
    let blocked = TableMetadataCleanupBacklogDrainResult {
        remaining: true,
        ..Default::default()
    };
    let drain = || {
        table
            .store
            .drain_table_metadata_cleanup_backlog_batch(BUCKET, "analytics", "events")
    };
    assert_eq!(drain().await.expect("check disabled drain"), blocked);
    assert!(table.exists(&history[16]).await);

    for batch in 0..5 {
        let result = table
            .store
            .drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer(
                BUCKET,
                "analytics",
                "events",
                PostCommitMetadataCleanupBudget::MAINTENANCE,
                &backend,
            )
            .await
            .expect("caller can drain by checking each candidate");
        assert!(result.remaining);
        assert_eq!(result.deleted, if batch < 4 { 64 } else { 63 });
    }
    assert!(table.exists(&history[300]).await);
    assert!(!table.exists(&history[301]).await);
    assert!(table.exists(&history[336]).await);

    let mut config = TableMaintenanceConfig {
        background_enabled: true,
        delete_enabled: true,
        worker_paused: true,
        ..TableMaintenanceConfig::default()
    };
    table
        .store
        .put_table_maintenance_config(BUCKET, "analytics", "events", config.clone())
        .await
        .expect("pause the worker");
    assert_eq!(drain().await.expect("check paused drain"), blocked);
    assert!(table.exists(&history[336]).await);

    config.worker_paused = false;
    table
        .store
        .put_table_maintenance_config(BUCKET, "analytics", "events", config)
        .await
        .expect("enable maintenance deletion");
    table
        .store
        .run_table_metadata_maintenance_worker_once(BUCKET, "analytics", "events", "authorized-drain".into())
        .await
        .expect("enabled worker should drain the first page batch");
    assert!(!table.exists(&history[336]).await);
    assert!(table.exists(&history[300]).await);
    assert!(table.exists(&history[400]).await);
    assert_eq!(drain().await.expect("drain next page batch").deleted, 64);
    let last = drain().await.expect("drain last page batch");
    assert_eq!(last.deleted, 36);
    assert!(!last.remaining);
    assert!(table.exists(&history[300]).await);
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
    let entry = table
        .store
        .load_table(BUCKET, "analytics", "events")
        .await
        .expect("catalog read")
        .expect("table");
    let candidate = crate::table_catalog::table_metadata_file_path_for_entry(&entry, "explicit.metadata.json")
        .expect("new metadata location");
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
            .all(|(_, key)| !key.ends_with("/metadata-cleanup-backlog.json") && !key.contains("/backlog-pages/"))
    );
}

#[tokio::test]
async fn mixed_fleet_concurrent_identical_commits_replay_the_winner() {
    for explicit in [false, true] {
        for winner_retention_enabled in [false, true] {
            let table = TestTable::new().await;
            let (entry, request) = if explicit {
                seed_explicit_commit_target(&table).await
            } else {
                table
                    .commit_with(
                        &TableCommitObjectBackend::rolling_upgrade(table.backend.clone()),
                        update_properties("base", retention_properties("1")),
                    )
                    .await;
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
                assert_eq!(table.exists(&table.initial.metadata_location).await, !winner_retention_enabled);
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
