#[path = "tests/catalog_migration_scope.rs"]
mod catalog_migration_scope;
#[path = "tests/real_catalog_failures.rs"]
mod real_catalog_failures;
#[path = "tests/row_level_snapshot_commits.rs"]
mod row_level_snapshot_commits;

use super::*;
use crate::admin::operation::test_support::TestRequest;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, ServerContextSlot};
use crate::storage::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};
use crate::table_catalog::{IcebergCatalogCommit, TableCatalogObjectBackend, TableCatalogStore};
use datafusion::{
    arrow::{
        array::Int32Array,
        datatypes::{DataType, Field, Schema, SchemaRef},
        record_batch::RecordBatch,
    },
    parquet::arrow::ArrowWriter,
};
use rustfs_s3_types::Body;
use std::sync::Arc;

use crate::table_catalog::test_support::{
    TestCatalogObjectBackend as TestTableCatalogObjectBackend, TestCatalogObjectRecord, TestCatalogPublishPause,
    TestTableCatalogStore, manifest_avro_bytes as test_manifest_avro_bytes,
    manifest_avro_bytes_with_nullable_sequences as test_manifest_avro_bytes_with_nullable_sequences,
    manifest_list_avro_bytes as test_manifest_list_avro_bytes, manifest_list_avro_entries as test_manifest_list_avro_entries,
    table_metadata_json as test_table_metadata_json,
};
use rustfs_iam::store::{Store as _, UserType};
use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};

#[tokio::test]
async fn prepared_catalog_reader_rejects_unknown_objects_and_completed_publication() {
    use crate::table_catalog::{CatalogObjectReader, IcebergGraphPublication, TableCommitPublication};
    let backend = TestTableCatalogObjectBackend::content_addressed();
    backend
        .seed_object("warehouse", "metadata/current.json", b"{}".to_vec())
        .await;
    let publication = TableCommitObjectBackend::trusted(backend);
    TableCatalogObjectBackend::read_object_limited(&publication, "warehouse", "metadata/current.json", 16)
        .await
        .unwrap();
    let reads = publication.capture_graph_read_set().unwrap();
    publication.begin_table_bucket("warehouse").await.unwrap();
    publication.prepare("warehouse", "analytics", "events").await.unwrap();
    publication.validate_prepared_graph_read_set(&reads).unwrap();
    let reader = publication.prepared_object_reader().unwrap();
    assert_eq!(
        reader
            .read_object_limited("warehouse", "metadata/current.json", 16)
            .await
            .unwrap()
            .unwrap()
            .data,
        b"{}"
    );
    assert!(reader.object_exists("warehouse", "unobserved.json").await.is_err());
    let other = TableCommitObjectBackend::trusted(TestTableCatalogObjectBackend::content_addressed());
    assert!(other.validate_prepared_graph_read_set(&reads).is_err());
    publication.complete();
    assert!(publication.validate_prepared_graph_read_set(&reads).is_err());
    assert!(
        CatalogObjectReader::object_exists(&publication, "warehouse", "metadata/current.json")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn catalog_observation_cannot_change_during_publication_preparation() {
    use crate::table_catalog::{TableCommitPublication, test_support::TestCatalogObjectPause};
    for stop_during_preparation in [true, false] {
        let backend = TestTableCatalogObjectBackend::content_addressed();
        backend
            .seed_object("warehouse", "metadata/current.json", b"{}".to_vec())
            .await;
        let publication = TableCommitObjectBackend::trusted(backend.clone());
        publication.read_object("warehouse", "metadata/current.json").await.unwrap();
        let frozen = publication.publication.lock().observed_objects.clone();
        let read_pause = backend.pause_next_read("warehouse", "metadata/current.json").await;
        let reading = {
            let publication = publication.clone();
            tokio::spawn(async move { publication.read_object("warehouse", "metadata/current.json").await })
        };
        tokio::time::timeout(StdDuration::from_secs(5), read_pause.wait_started())
            .await
            .unwrap();
        publication.begin_table_bucket("warehouse").await.unwrap();
        let prepare_pause = stop_during_preparation.then(TestCatalogObjectPause::default);
        if let Some(pause) = &prepare_pause {
            backend
                .state
                .lock()
                .await
                .pause_metadata
                .insert(("warehouse".to_owned(), "metadata/current.json".to_owned()), pause.clone());
        }
        let mut preparing = {
            let publication = publication.clone();
            tokio::spawn(async move { publication.prepare("warehouse", "analytics", "events").await })
        };
        if let Some(pause) = &prepare_pause {
            tokio::time::timeout(StdDuration::from_secs(5), pause.wait_started())
                .await
                .unwrap();
            assert!(publication.publication.lock().phase == TableCommitPublicationPhase::Preparing);
        } else {
            tokio::time::timeout(StdDuration::from_secs(5), &mut preparing)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(publication.publication.lock().phase == TableCommitPublicationPhase::Prepared);
        }
        read_pause.release();
        assert!(
            tokio::time::timeout(StdDuration::from_secs(5), reading)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        assert!(publication.publication.lock().observed_objects == frozen);
        if let Some(pause) = prepare_pause {
            pause.release();
            tokio::time::timeout(StdDuration::from_secs(5), preparing)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
        publication.complete();
    }
}

#[tokio::test]
async fn prepared_reader_retains_object_guard_until_in_flight_read_finishes() {
    use crate::table_catalog::{CatalogObjectReader, TableCommitPublication};
    let backend = TestTableCatalogObjectBackend::content_addressed();
    backend
        .seed_object("warehouse", "metadata/current.json", b"{}".to_vec())
        .await;
    let publication = TableCommitObjectBackend::trusted(backend.clone());
    TableCatalogObjectBackend::read_object(&publication, "warehouse", "metadata/current.json")
        .await
        .unwrap();
    publication.begin_table_bucket("warehouse").await.unwrap();
    publication.prepare("warehouse", "analytics", "events").await.unwrap();
    let object_lock = backend
        .locks
        .lock()
        .await
        .get(&("warehouse".to_owned(), "metadata/current.json".to_owned()))
        .unwrap()
        .clone();
    let pause = backend.pause_next_read("warehouse", "metadata/current.json").await;
    let reading = {
        let publication = publication.clone();
        tokio::spawn(async move {
            CatalogObjectReader::read_object_limited(&publication, "warehouse", "metadata/current.json", 16).await
        })
    };
    tokio::time::timeout(StdDuration::from_secs(5), pause.wait_started())
        .await
        .unwrap();
    assert!(object_lock.try_write().is_err());
    publication.complete();
    assert!(
        object_lock.try_write().is_err(),
        "in-flight reader retains the exact object guard after completion"
    );
    pause.release();
    assert!(
        tokio::time::timeout(StdDuration::from_secs(5), reading)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(object_lock.try_write().is_ok(), "the guard is released after the rejected read finishes");
}

struct RequestIam {
    handle: Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>,
}

impl IamInterface for RequestIam {
    fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
        self.handle.clone()
    }

    fn is_ready(&self) -> bool {
        true
    }
}

struct RequestKms;

impl KmsInterface for RequestKms {
    fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
        Arc::new(rustfs_kms::KmsServiceManager::new())
    }
}

const LOAD_TABLE_URI: &str = "/iceberg/v1/warehouse/namespaces/analytics/tables/events";

/// A handler request whose server slot holds `context`; `credentials` `None`
/// leaves the request anonymous.
fn table_catalog_request_builder(
    context: Arc<AppContext>,
    credentials: Option<(&str, &str)>,
    method: Method,
    uri: &str,
) -> TestRequest {
    let slot = ServerContextSlot::new();
    assert!(slot.install(context));
    let request = TestRequest::new(method, uri).extension(slot);
    match credentials {
        Some((access_key, secret_key)) => request.credentials(access_key, secret_key, None),
        None => request,
    }
}

fn load_table_request_builder(context: Arc<AppContext>, access_key: &str, secret_key: &str) -> TestRequest {
    table_catalog_request_builder(context, Some((access_key, secret_key)), Method::GET, LOAD_TABLE_URI)
}

fn table_catalog_handler_request(context: Arc<AppContext>, access_key: &str, secret_key: &str) -> AdminRequest {
    load_table_request_builder(context, access_key, secret_key).build()
}

fn with_access_delegation(request: TestRequest, values: &[&str]) -> AdminRequest {
    values
        .iter()
        .fold(request, |request, value| request.header(ICEBERG_ACCESS_DELEGATION_HEADER, value))
        .build()
}

/// Buffers an owned response into its status, headers and body bytes.
async fn response_parts(response: AdminResponse) -> (StatusCode, HeaderMap, Bytes) {
    let (status, headers, body) = response.into_parts();
    let body = http_body_util::BodyExt::collect(body)
        .await
        .expect("response body should buffer")
        .to_bytes();
    (status, headers, body)
}

async fn call_load_table_handler(request: AdminRequest) -> S3Result<AdminResponse> {
    let mut router = matchit::Router::new();
    router
        .insert("/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}", ())
        .expect("load table test route should insert");
    let path = request.uri().path().to_string();
    let matched = router.at(&path).expect("load table test route should match");
    RestLoadTableHandler {}.call(request, matched.params).await
}

async fn call_catalog_restore_handler(request: AdminRequest) -> S3Result<AdminResponse> {
    let mut router = matchit::Router::new();
    router
        .insert("/iceberg/v1/{warehouse}/catalog/restore", ())
        .expect("restore test route should insert");
    let path = request.uri().path().to_string();
    let matched = router.at(&path).expect("restore test route should match");
    RestoreTableCatalogBackupHandler {}.call(request, matched.params).await
}

async fn call_catalog_backup_export_handler(request: AdminRequest) -> S3Result<AdminResponse> {
    let mut router = matchit::Router::new();
    for prefix in [TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX] {
        router
            .insert(format!("{prefix}/{{warehouse}}/catalog/backup/export"), ())
            .expect("backup export test route should insert");
    }
    let path = request.uri().path().to_string();
    let matched = router.at(&path).expect("backup export test route should match");
    ExportTableCatalogBackupHandler {}.call(request, matched.params).await
}

async fn call_catalog_backup_import_handler(request: AdminRequest) -> S3Result<AdminResponse> {
    let mut router = matchit::Router::new();
    for prefix in [TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX] {
        router
            .insert(format!("{prefix}/{{warehouse}}/catalog/backup/import"), ())
            .expect("backup import test route should insert");
    }
    let path = request.uri().path().to_string();
    let matched = router.at(&path).expect("backup import test route should match");
    ImportTableCatalogBackupHandler {}.call(request, matched.params).await
}

async fn call_catalog_backup_prepare_handler(request: AdminRequest) -> S3Result<AdminResponse> {
    let mut router = matchit::Router::new();
    for prefix in [TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX] {
        router
            .insert(format!("{prefix}/{{warehouse}}/catalog/backup/prepare"), ())
            .expect("backup preparation test route should insert");
    }
    let path = request.uri().path().to_string();
    let matched = router.at(&path).expect("backup preparation test route should match");
    PrepareTableCatalogBackupObjectHandler {}.call(request, matched.params).await
}

async fn call_disable_table_bucket_handler(request: AdminRequest) -> S3Result<AdminResponse> {
    let mut router = matchit::Router::new();
    router.insert("/iceberg/v1/buckets/{warehouse}", ()).unwrap();
    router.insert("/_iceberg/v1/buckets/{warehouse}", ()).unwrap();
    let path = request.uri().path().to_string();
    let matched = router.at(&path).unwrap();
    DisableTableBucketHandler {}.call(request, matched.params).await
}

async fn call_maintenance_worker_handler(request: AdminRequest) -> S3Result<AdminResponse> {
    let mut router = matchit::Router::new();
    router
        .insert("/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/worker/run", ())
        .expect("worker test route should insert");
    let path = request.uri().path().to_string();
    let matched = router.at(&path).expect("worker test route should match");
    RunTableMaintenanceWorkerHandler {}.call(request, matched.params).await
}

#[tokio::test]
async fn commit_backend_borrowed_put_preserves_owner_authorization_and_precondition() {
    use crate::admin::storage_api::object::WriteCommitGuard;
    use crate::storage::storage_api::contract::namespace::NamespaceLocking as _;
    use crate::table_catalog::{EcStoreTableCatalogObjectBackend, TableCatalogPutPrecondition};
    use std::time::Duration;

    let (_temp_dir, _disk_paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = "catalog-borrowed-owner";
    let object = "metadata.json";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create catalog object bucket");
    let lock = store.new_ns_lock(bucket, object).await.expect("target namespace wrapper");
    let guard = WriteCommitGuard::acquire(&lock, Duration::from_secs(5))
        .await
        .expect("hold actual target owner");
    let backend = EcStoreTableCatalogObjectBackend::new(store);
    let authorized = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let commit = TableCommitObjectBackend::test(backend.clone(), Arc::clone(&authorized), None);
    let payload = br#"{"version":1}"#.to_vec();

    tokio::time::timeout(
        Duration::from_secs(5),
        commit.put_object_unlocked(
            bucket,
            object,
            payload.clone(),
            TableCatalogPutPrecondition::IfAbsent,
            vec![guard.clone()],
        ),
    )
    .await
    .expect("borrowed catalog write must not acquire the held target lock again")
    .expect("borrowed catalog publication succeeds");
    assert!(
        authorized
            .lock()
            .await
            .contains(&(object.to_string(), S3Action::PutObjectAction))
    );
    let stored = backend
        .read_object_unlocked(bucket, object)
        .await
        .expect("read under outer write owner")
        .expect("object exists");
    assert_eq!(stored.data, payload);
    assert!(!guard.is_lock_lost());
    let conflict = tokio::time::timeout(
        Duration::from_secs(5),
        commit.put_object_unlocked(
            bucket,
            object,
            b"replacement".to_vec(),
            TableCatalogPutPrecondition::IfAbsent,
            vec![guard],
        ),
    )
    .await
    .expect("conflicting borrowed write must also avoid recursive acquisition")
    .expect_err("IfAbsent must reject an existing object");
    assert!(matches!(conflict, crate::table_catalog::TableCatalogStoreError::Conflict(_)));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), backend.read_object(bucket, object))
            .await
            .expect("failed borrowed write releases its last namespace owner")
            .expect("read after owner release")
            .expect("original remains")
            .data,
        payload
    );
}

#[tokio::test]
async fn staged_create_is_invisible_until_assert_create_commit_across_backings() {
    for mode in [crate::table_catalog::TableCatalogBackingMode::ObjectBacked] {
        let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
        let store = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(metadata_backend.clone(), mode);
        let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
        ensure_table_bucket_entry(&store, "warehouse", true)
            .await
            .expect("table bucket entry should be seeded");
        create_namespace_response(
            &store,
            "warehouse",
            CreateNamespaceRequest {
                namespace: vec!["analytics".to_string()],
                properties: BTreeMap::new(),
            },
            true,
        )
        .await
        .expect("namespace should be created");
        let commit_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());

        let staged =
            create_table_response(&store, &commit_backend, "warehouse", &namespace, staged_events_create_request(), true)
                .await
                .expect("stage-create should return initialized metadata");

        assert_eq!(staged.metadata_location, None, "{mode:?}");
        let staged_json = serde_json::to_value(&staged).expect("staged response should serialize");
        assert!(staged_json["metadata-location"].is_null(), "{mode:?}");
        assert!(
            store
                .load_table("warehouse", "analytics", "events")
                .await
                .expect("table lookup should succeed")
                .is_none(),
            "{mode:?}"
        );
        let metadata_prefix = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/";
        assert!(
            metadata_backend
                .list_objects("warehouse", metadata_prefix)
                .await
                .expect("metadata listing should succeed")
                .is_empty(),
            "{mode:?}"
        );

        let committed = commit_table_response(
            &store,
            &commit_backend,
            "warehouse",
            &namespace,
            "events",
            staged_create_commit_request(&staged.metadata, []),
        )
        .await
        .expect("assert-create commit should publish the table");

        assert_eq!(committed.generation, 1, "{mode:?}");
        assert_eq!(committed.metadata["table-uuid"], staged.metadata["table-uuid"], "{mode:?}");
        assert_eq!(committed.metadata["metadata-log"], serde_json::json!([]), "{mode:?}");
        let entry = store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("table lookup should succeed")
            .expect("committed table should be visible");
        assert_eq!(entry.table_uuid, staged.metadata["table-uuid"].as_str().unwrap(), "{mode:?}");
        assert_eq!(
            committed.metadata_location,
            table_metadata_location_for_client("warehouse", &entry.metadata_location),
            "{mode:?}"
        );
        assert!(
            metadata_backend
                .object_exists("warehouse", &entry.metadata_location)
                .await
                .expect("metadata lookup should succeed"),
            "{mode:?}"
        );
    }
}

#[tokio::test]
async fn staged_create_rejects_an_active_table_warehouse_location() {
    for mode in [crate::table_catalog::TableCatalogBackingMode::ObjectBacked] {
        let catalog_backend = TestTableCatalogObjectBackend::content_addressed();
        let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
        let store = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(catalog_backend, mode);
        let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
        ensure_table_bucket_entry(&store, "warehouse", true)
            .await
            .expect("table bucket entry should be seeded");
        create_namespace_response(
            &store,
            "warehouse",
            CreateNamespaceRequest {
                namespace: vec!["analytics".to_string()],
                properties: BTreeMap::new(),
            },
            true,
        )
        .await
        .expect("namespace should be created");
        let commit_backend = TableCommitObjectBackend::trusted(metadata_backend);
        let active_request = serde_json::from_value::<CreateTableRequest>(serde_json::json!({
            "name": "active_events",
            "location": "s3://warehouse/shared/events",
            "schema": {"type": "struct", "fields": []}
        }))
        .expect("active create request should parse");
        create_table_response(&store, &commit_backend, "warehouse", &namespace, active_request, true)
            .await
            .expect("active table should be created");
        let staged_request = serde_json::from_value::<CreateTableRequest>(serde_json::json!({
            "name": "staged_events",
            "location": "s3://warehouse/shared/events/child",
            "schema": {"type": "struct", "fields": []},
            "stage-create": true
        }))
        .expect("staged create request should parse");

        let error = create_table_response(&store, &commit_backend, "warehouse", &namespace, staged_request, true)
            .await
            .expect_err("stage-create must reject a location owned by an active table");

        assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_ALREADY_EXISTS.into()), "{mode:?}");
        assert_eq!(error.status_code(), Some(StatusCode::CONFLICT), "{mode:?}");
        assert!(
            store
                .load_table("warehouse", "analytics", "staged_events")
                .await
                .expect("table lookup should succeed")
                .is_none(),
            "{mode:?}"
        );
    }
}

#[tokio::test]
async fn concurrent_staged_create_commits_publish_exactly_one_table() {
    for mode in [crate::table_catalog::TableCatalogBackingMode::ObjectBacked] {
        let catalog_backend = TestTableCatalogObjectBackend::content_addressed();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let metadata_backend = TestTableCatalogObjectBackend {
            put_object_barrier: Some(Arc::clone(&barrier)),
            ..TestTableCatalogObjectBackend::content_addressed()
        };
        let store = Arc::new(crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(catalog_backend, mode));
        let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
        ensure_table_bucket_entry(store.as_ref(), "warehouse", true)
            .await
            .expect("table bucket entry should be seeded");
        create_namespace_response(
            store.as_ref(),
            "warehouse",
            CreateNamespaceRequest {
                namespace: vec!["analytics".to_string()],
                properties: BTreeMap::new(),
            },
            true,
        )
        .await
        .expect("namespace should be created");
        let staged = create_table_response(
            store.as_ref(),
            &TableCommitObjectBackend::trusted(metadata_backend.clone()),
            "warehouse",
            &namespace,
            staged_events_create_request(),
            true,
        )
        .await
        .expect("stage-create should succeed");
        let first_store = Arc::clone(&store);
        let first_namespace = namespace.clone();
        let first_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
        let first_request = staged_create_commit_request(&staged.metadata, []);
        let first = tokio::spawn(async move {
            commit_table_response(
                first_store.as_ref(),
                &first_backend,
                "warehouse",
                &first_namespace,
                "events",
                first_request,
            )
            .await
        });
        tokio::time::timeout(StdDuration::from_secs(2), async {
            while metadata_backend.state.lock().await.objects.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("first metadata write should reach the publication pause");
        metadata_backend.lock_attempts.lock().await.clear();
        let second_store = Arc::clone(&store);
        let second_namespace = namespace.clone();
        let second_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
        let second_request = staged_create_commit_request(&staged.metadata, []);
        let second = tokio::spawn(async move {
            commit_table_response(
                second_store.as_ref(),
                &second_backend,
                "warehouse",
                &second_namespace,
                "events",
                second_request,
            )
            .await
        });
        metadata_backend.wait_for_lock_attempts(1).await;
        assert!(
            !second.is_finished(),
            "second create must wait after observing the table as absent: {mode:?}"
        );

        barrier.wait().await;
        let _winner = tokio::time::timeout(StdDuration::from_secs(2), first)
            .await
            .expect("first assert-create commit should complete")
            .expect("first assert-create task should join")
            .expect("first assert-create commit should win");
        tokio::time::timeout(StdDuration::from_secs(2), async {
            while metadata_backend.state.lock().await.objects.len() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("second metadata write should reach the publication pause");
        barrier.wait().await;
        let loser = tokio::time::timeout(StdDuration::from_secs(2), second)
            .await
            .expect("second assert-create commit should complete")
            .expect("second assert-create task should join")
            .expect_err("second assert-create commit must lose at atomic registration");

        assert_eq!(loser.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_ALREADY_EXISTS.into()), "{mode:?}");
        assert_eq!(loser.status_code(), Some(StatusCode::CONFLICT), "{mode:?}");
        assert_eq!(
            store
                .list_tables("warehouse", "analytics")
                .await
                .expect("table listing should succeed")
                .len(),
            1,
            "{mode:?}"
        );
    }
}

#[tokio::test]
async fn renamed_and_recreated_tables_with_the_same_commit_id_use_disjoint_metadata_files() {
    assert_renamed_and_recreated_table_commits(crate::table_catalog::TableCatalogBackingMode::ObjectBacked, "curated").await;
}

#[tokio::test]
async fn concurrent_identical_commits_reuse_table_scoped_metadata_winner() {
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(metadata_backend.clone());
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let current = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let mut foreign_metadata = read_table_metadata_json(&metadata_backend, "warehouse", &current.metadata_location)
        .await
        .expect("current metadata should load");
    foreign_metadata["table-uuid"] = serde_json::Value::String(Uuid::new_v4().to_string());
    let commit_id = "11111111-1111-4111-8111-111111111111";
    let primary_location =
        crate::table_catalog::table_metadata_file_path_for_entry(&current, &next_metadata_file_name(2, commit_id))
            .expect("primary metadata path should be valid");
    metadata_backend
        .put_json("warehouse", &primary_location, foreign_metadata)
        .await;

    let barrier_backend = TestTableCatalogObjectBackend {
        put_object_barrier: Some(Arc::new(tokio::sync::Barrier::new(2))),
        ..metadata_backend.clone()
    };
    let first_backend = trusted_table_commit_backend(&barrier_backend);
    let second_backend = trusted_table_commit_backend(&barrier_backend);
    let (first, second) = tokio::join!(
        standard_commit_table_response(
            &store,
            &first_backend,
            "warehouse",
            &namespace,
            "events",
            standard_property_commit_request(commit_id, &current.table_uuid, "target"),
        ),
        standard_commit_table_response(
            &store,
            &second_backend,
            "warehouse",
            &namespace,
            "events",
            standard_property_commit_request(commit_id, &current.table_uuid, "target"),
        )
    );
    let first = first.expect("first identical commit should succeed");
    let second = second.expect("second identical commit should replay the winner");

    assert_eq!(first.commit_id, second.commit_id);
    assert_eq!(first.metadata_location, second.metadata_location);
    assert_eq!(first.metadata, second.metadata);
    assert!(
        first
            .metadata_location
            .ends_with(&table_scoped_metadata_file_name(2, &current.table_id, commit_id))
    );
    let committed = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    assert_eq!(committed.generation, current.generation + 1);
}

#[tokio::test]
async fn commit_publication_replays_historical_standard_commit_across_backings() {
    for mode in [crate::table_catalog::TableCatalogBackingMode::ObjectBacked] {
        let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
        let store = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(metadata_backend.clone(), mode);
        let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
        create_standard_events_table(&store, &metadata_backend, &namespace).await;
        let first_request = serde_json::json!({
            "commit-id": "commit-a",
            "idempotency-key": "request-a",
            "writer": "test-client",
            "requirements": [],
            "updates": [{
                "action": "set-properties",
                "updates": {"owner": "first"}
            }]
        });
        let first = standard_commit_table_response(
            &store,
            &trusted_table_commit_backend(&metadata_backend),
            "warehouse",
            &namespace,
            "events",
            serde_json::from_value(first_request.clone()).expect("first commit request should parse"),
        )
        .await
        .expect("first commit should update the table");

        if mode == crate::table_catalog::TableCatalogBackingMode::ObjectBacked {
            let current = store
                .load_table("warehouse", "analytics", "events")
                .await
                .expect("first committed table lookup should succeed")
                .expect("first committed table should exist");
            let mut historical = store
                .get_commit_by_id("warehouse", &current.table_id, "commit-a")
                .await
                .expect("historical commit lookup should succeed")
                .expect("historical commit should exist");
            historical.requirements = vec![metadata_digest_requirement(&first.metadata).expect("metadata digest should build")];
            let paths = crate::table_catalog::TableCatalogObjectPaths::default();
            let commit_path = paths.commit_log_entry_path("warehouse", &current.table_id, "commit-a");
            let idempotency_path = paths.commit_idempotency_entry_path("warehouse", &current.table_id, "request-a");
            let historical = serde_json::to_value(historical).expect("historical commit should serialize");
            for path in [commit_path, idempotency_path] {
                metadata_backend
                    .put_json(crate::admin::storage_api::RUSTFS_META_BUCKET, &path, historical.clone())
                    .await;
            }
        }

        let store = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(metadata_backend.clone(), mode);
        let second = standard_commit_table_response(
            &store,
            &trusted_table_commit_backend(&metadata_backend),
            "warehouse",
            &namespace,
            "events",
            serde_json::from_value(serde_json::json!({
                "commit-id": "commit-b",
                "idempotency-key": "request-b",
                "requirements": [],
                "updates": [{
                    "action": "set-properties",
                    "updates": {"owner": "current"}
                }]
            }))
            .expect("second commit request should parse"),
        )
        .await
        .expect("second commit should advance the table");
        let current = store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("current table lookup should succeed")
            .expect("current table should exist");

        let replay = standard_commit_table_response(
            &store,
            &trusted_table_commit_backend(&metadata_backend),
            "warehouse",
            &namespace,
            "events",
            serde_json::from_value(first_request.clone()).expect("first commit retry should parse"),
        )
        .await
        .expect("an exact old commit retry should succeed");

        assert_eq!(replay.commit_id, "commit-a", "{mode:?}");
        assert_eq!(replay.metadata_location, second.metadata_location, "{mode:?}");
        assert_eq!(replay.version_token, second.version_token, "{mode:?}");
        assert_eq!(replay.generation, second.generation, "{mode:?}");
        assert_eq!(replay.metadata["properties"]["owner"], "current", "{mode:?}");
        let unchanged = store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("table lookup after replay should succeed")
            .expect("table should remain present");
        assert_eq!(unchanged.metadata_location, current.metadata_location, "{mode:?}");
        assert_eq!(unchanged.version_token, current.version_token, "{mode:?}");

        let mut mutated_request = first_request;
        mutated_request["updates"][0]["updates"]["owner"] = serde_json::Value::String("mutated".to_string());
        let error = standard_commit_table_response(
            &store,
            &trusted_table_commit_backend(&metadata_backend),
            "warehouse",
            &namespace,
            "events",
            serde_json::from_value(mutated_request).expect("mutated retry should parse"),
        )
        .await
        .expect_err("mutating updates under a persisted idempotency key must conflict");
        assert_eq!(error.status_code(), Some(StatusCode::CONFLICT), "{mode:?}");
    }
}

#[tokio::test]
async fn renamed_table_vending_preserves_identity_and_isolates_recreated_metadata_across_backings() {
    for mode in [crate::table_catalog::TableCatalogBackingMode::ObjectBacked] {
        for destination in ["analytics", "curated"] {
            let backend = TestTableCatalogObjectBackend::content_addressed();
            let store = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(backend.clone(), mode);
            let source = crate::table_catalog::Namespace::parse("analytics").expect("source namespace");
            let destination_namespace = crate::table_catalog::Namespace::parse(destination).expect("destination namespace");
            create_standard_events_table(&store, &backend, &source).await;
            if destination != "analytics" {
                create_namespace_response(
                    &store,
                    "warehouse",
                    CreateNamespaceRequest {
                        namespace: vec![destination.to_string()],
                        properties: BTreeMap::new(),
                    },
                    true,
                )
                .await
                .expect("destination namespace should be created");
            }
            let before = store
                .load_table("warehouse", "analytics", "events")
                .await
                .expect("lookup")
                .expect("table");
            store
                .rename_table("warehouse", "analytics", "events", destination, "renamed_events")
                .await
                .expect("rename should succeed");
            let renamed = store
                .load_table("warehouse", destination, "renamed_events")
                .await
                .expect("lookup")
                .expect("table");
            assert_eq!(renamed.table_id, before.table_id);
            assert_eq!(renamed.table_uuid, before.table_uuid);
            assert_eq!(renamed.warehouse_location, before.warehouse_location);
            assert_eq!(renamed.metadata_location, before.metadata_location);
            assert_eq!(renamed.version_token, before.version_token);
            assert_eq!(renamed.generation, before.generation);
            let issuer = RecordingTableCredentialIssuer::default();
            let delegated = load_table_response_with_credentials(
                &store,
                &backend,
                "warehouse",
                &destination_namespace,
                "renamed_events",
                &issuer,
                None,
            )
            .await
            .expect("renamed table should vend credentials for its retained metadata");
            let credentials =
                load_credentials_response(&store, &backend, "warehouse", &destination_namespace, "renamed_events", &issuer, None)
                    .await
                    .expect("credentials endpoint should accept the retained metadata");
            assert_eq!(
                serde_json::to_value(&credentials.storage_credentials).expect("credential JSON"),
                serde_json::to_value(&delegated.storage_credentials).expect("delegated JSON")
            );
            assert_eq!(delegated.metadata["table-uuid"], before.table_uuid);
            assert_eq!(delegated.storage_credentials.len(), 2);
            assert_eq!(delegated.storage_credentials[0].prefix, format!("{}/", before.warehouse_location));
            assert_eq!(
                delegated.storage_credentials[1].prefix,
                table_metadata_location_for_client("warehouse", &before.metadata_location)
            );
            let missing = load_table_response_with_credentials(&store, &backend, "warehouse", &source, "events", &issuer, None)
                .await
                .expect_err("old identifier must not remain loadable");
            assert_eq!(missing.status_code(), Some(StatusCode::NOT_FOUND));
            let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
                "name": "events", "schema": {"type": "struct", "schema-id": 0, "fields": []}
            }))
            .expect("recreate request");
            create_table_response(
                &store,
                &TableCommitObjectBackend::trusted(backend.clone()),
                "warehouse",
                &source,
                request,
                true,
            )
            .await
            .expect("old identifier should be reusable");
            let recreated = store
                .load_table("warehouse", "analytics", "events")
                .await
                .expect("lookup")
                .expect("table");
            assert_ne!(recreated.table_id, renamed.table_id);
            assert_ne!(recreated.table_uuid, renamed.table_uuid);
            assert_ne!(recreated.metadata_location, renamed.metadata_location);
            assert_ne!(recreated.warehouse_location, renamed.warehouse_location);
            let metadata_object =
                table_metadata_location_for_catalog("warehouse", &renamed.metadata_location).expect("metadata key");
            let prefix = renamed
                .warehouse_location
                .strip_prefix("s3://warehouse/")
                .expect("warehouse prefix");
            let policy =
                table_credential_session_policy(&renamed, &format!("{prefix}/"), &metadata_object).expect("session policy");
            let conditions = HashMap::new();
            let claims = HashMap::new();
            for (object, allowed) in [
                (metadata_object.clone(), true),
                (format!("{metadata_object}.neighbor"), false),
                (
                    table_metadata_location_for_catalog("warehouse", &recreated.metadata_location).expect("recreated key"),
                    false,
                ),
            ] {
                assert_eq!(
                    policy
                        .is_allowed(&rustfs_policy::policy::Args {
                            account: "temporary-access-key",
                            groups: &None,
                            action: Action::S3Action(rustfs_policy::policy::action::S3Action::GetObjectAction),
                            bucket: "warehouse",
                            conditions: &conditions,
                            is_owner: false,
                            object: &object,
                            claims: &claims,
                            deny_only: false,
                        })
                        .await,
                    allowed,
                    "{mode:?} {destination} {object}"
                );
            }
            let reloaded = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(backend.clone(), mode);
            for (namespace, name, expected) in [
                (&destination_namespace, "renamed_events", &renamed),
                (&source, "events", &recreated),
            ] {
                let response =
                    load_table_response_with_credentials(&reloaded, &backend, "warehouse", namespace, name, &issuer, None)
                        .await
                        .expect("fresh store should vend for the correct persisted identity");
                assert_eq!(response.metadata["table-uuid"], expected.table_uuid);
                assert_eq!(response.storage_credentials[0].prefix, format!("{}/", expected.warehouse_location));
                assert_eq!(
                    response.storage_credentials[1].prefix,
                    table_metadata_location_for_client("warehouse", &expected.metadata_location)
                );
                let credentials = load_credentials_response(&reloaded, &backend, "warehouse", namespace, name, &issuer, None)
                    .await
                    .expect("fresh store credentials endpoint should bind the persisted identity");
                assert_eq!(
                    serde_json::to_value(&credentials.storage_credentials).expect("credential JSON"),
                    serde_json::to_value(&response.storage_credentials).expect("delegated JSON")
                );
            }
        }
    }
}

#[tokio::test]
async fn credential_vending_rejects_corrupt_or_foreign_metadata_before_issuance_across_backings() {
    for mode in [crate::table_catalog::TableCatalogBackingMode::ObjectBacked] {
        let backend = TestTableCatalogObjectBackend::content_addressed();
        let store = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(backend.clone(), mode);
        let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace");
        let created = create_standard_events_table(&store, &backend, &namespace).await;
        let before = store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("lookup")
            .expect("table");
        let issuer = RecordingTableCredentialIssuer::default();
        let mut foreign_uuid = created.metadata.clone();
        foreign_uuid["table-uuid"] = serde_json::Value::from("foreign-table-uuid");
        let mut foreign_warehouse = created.metadata.clone();
        foreign_warehouse["location"] = serde_json::Value::from("s3://warehouse/tables/another-table");
        let mut cross_bucket = created.metadata.clone();
        cross_bucket["location"] = serde_json::Value::from("s3://other/tables/another-table");
        let mut missing_uuid = created.metadata.clone();
        missing_uuid.as_object_mut().expect("metadata object").remove("table-uuid");
        let mut unsupported_format = created.metadata.clone();
        unsupported_format["format-version"] = serde_json::Value::from(99);
        for metadata in [
            foreign_uuid,
            foreign_warehouse,
            cross_bucket,
            missing_uuid,
            unsupported_format,
            serde_json::Value::Null,
        ] {
            backend.put_json("warehouse", &before.metadata_location, metadata).await;
            let credentials_error = load_credentials_response(&store, &backend, "warehouse", &namespace, "events", &issuer, None)
                .await
                .expect_err("invalid persisted metadata must not produce credentials");
            let delegated_error =
                load_table_response_with_credentials(&store, &backend, "warehouse", &namespace, "events", &issuer, None)
                    .await
                    .expect_err("delegated load must fail closed");
            for error in [credentials_error, delegated_error] {
                assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
                assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
                assert_eq!(error.message(), Some("persisted table metadata is invalid"));
            }
            assert_eq!(issuer.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
            let after = store
                .load_table("warehouse", "analytics", "events")
                .await
                .expect("lookup")
                .expect("table");
            assert_eq!(after.table_uuid, before.table_uuid);
            assert_eq!(after.metadata_location, before.metadata_location);
            assert_eq!(after.version_token, before.version_token);
            assert_eq!(after.generation, before.generation);
        }
        let disabled =
            load_credentials_response(&store, &backend, "warehouse", &namespace, "events", &DisabledTableCredentialIssuer, None)
                .await
                .expect("disabled vending should not read or validate metadata");
        assert!(disabled.storage_credentials.is_empty());
        backend
            .put_json("warehouse", &before.metadata_location, created.metadata)
            .await;
        backend.fail_next_read("warehouse", &before.metadata_location).await;
        let read_error = load_credentials_response(&store, &backend, "warehouse", &namespace, "events", &issuer, None)
            .await
            .expect_err("metadata read failure must prevent issuance");
        assert_eq!(read_error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
        assert_eq!(read_error.message(), Some("persisted table metadata is invalid"));
        backend
            .delete_object("warehouse", &before.metadata_location)
            .await
            .expect("remove metadata fixture");
        let missing_metadata = load_credentials_response(&store, &backend, "warehouse", &namespace, "events", &issuer, None)
            .await
            .expect_err("missing metadata must prevent issuance");
        assert_eq!(missing_metadata.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
        assert_eq!(issuer.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        let missing =
            load_credentials_response(&store, &backend, "warehouse", &namespace, "missing", &DisabledTableCredentialIssuer, None)
                .await
                .expect_err("disabled vending must still reject missing tables");
        assert_eq!(missing.status_code(), Some(StatusCode::NOT_FOUND));
    }
}

#[tokio::test]
#[serial_test::serial]
async fn disable_table_bucket_preserves_objects_and_can_be_reenabled() {
    let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = format!("disable-{}", Uuid::new_v4().simple());
    object_store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .unwrap();
    let backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new(object_store.clone());
    let catalog = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let publication = TableCommitObjectBackend::preauthorized(backend.clone());
    enable_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket)
        .await
        .unwrap();
    let rejected = object_store
        .update_bucket_metadata_config_validated(&bucket, crate::table_catalog::TABLE_BUCKET_MARKER_CONFIG, Vec::new(), || {
            Err(crate::admin::storage_api::error::StorageError::other("lost publication fence"))
        })
        .await;
    assert!(rejected.is_err());
    assert!(
        object_store
            .get_bucket_metadata(&bucket)
            .await
            .unwrap()
            .table_bucket_enabled()
    );
    backend
        .put_object(
            &bucket,
            "external/orders.parquet",
            b"parquet-fixture".to_vec(),
            crate::table_catalog::TableCatalogPutPrecondition::Any,
        )
        .await
        .unwrap();
    let publication = TableCommitObjectBackend::preauthorized(backend.clone());
    let response = disable_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket)
        .await
        .unwrap();
    assert!(!response.enabled);
    assert!(ensure_table_bucket_entry(&catalog, &bucket, true).await.is_err());
    assert!(
        !object_store
            .get_bucket_metadata(&bucket)
            .await
            .unwrap()
            .table_bucket_enabled()
    );
    assert_eq!(
        backend
            .read_object(&bucket, "external/orders.parquet")
            .await
            .unwrap()
            .unwrap()
            .data,
        b"parquet-fixture"
    );
    let publication = TableCommitObjectBackend::preauthorized(backend.clone());
    assert!(
        !disable_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket)
            .await
            .unwrap()
            .enabled
    );
    let publication = TableCommitObjectBackend::preauthorized(backend.clone());
    assert!(
        enable_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket)
            .await
            .unwrap()
            .enabled
    );
    backend
        .put_object(
            &bucket,
            ".rustfs-table/staged.json",
            b"{}".to_vec(),
            crate::table_catalog::TableCatalogPutPrecondition::Any,
        )
        .await
        .unwrap();
    let publication = TableCommitObjectBackend::preauthorized(backend);
    assert!(
        disable_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket)
            .await
            .is_err()
    );
    assert!(
        object_store
            .get_bucket_metadata(&bucket)
            .await
            .unwrap()
            .table_bucket_enabled()
    );
}

#[tokio::test]
async fn table_catalog_authentication_and_credentials_use_the_request_context() {
    let (_temp_dir, _disk_paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    rustfs_iam::store::object::ObjectStore::new(store.clone())
        .save_iam_config(
            serde_json::json!({"version": 1}),
            format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
        )
        .await
        .expect("request IAM format should be seeded");
    let iam = rustfs_iam::build_iam_sys(store.clone())
        .await
        .expect("request IAM should initialize");
    let user_access_key = "request-table-user";
    let user_secret_key = "request-table-user-secret-key";
    let policy_name = "request-table-get";
    iam.create_user(
        user_access_key,
        &AddOrUpdateUserReq {
            secret_key: user_secret_key.to_string(),
            policy: None,
            status: AccountStatus::Enabled,
        },
    )
    .await
    .expect("request IAM user should be created");
    iam.set_policy(
        policy_name,
        Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:GetTable"]}]}"#)
            .expect("request table policy should parse"),
    )
    .await
    .expect("request table policy should be stored");
    iam.policy_db_set(user_access_key, UserType::Reg, false, policy_name)
        .await
        .expect("request table policy should be attached");
    let context = Arc::new(AppContext::new(
        store.clone(),
        Arc::new(RequestIam { handle: iam.clone() }),
        Arc::new(RequestKms),
    ));
    let credentials = rustfs_credentials::Credentials {
        access_key: "request-root-access-key".to_string(),
        secret_key: "request-root-secret-key".to_string(),
        status: "on".to_string(),
        ..Default::default()
    };
    assert!(context.publish_action_credentials(credentials.clone()));
    let slot = ServerContextSlot::new();
    assert!(slot.install(context));
    let request = TestRequest::new(Method::GET, "/table-context")
        .extension(slot.clone())
        .credentials(user_access_key, user_secret_key, None)
        .build();

    let principal = table_catalog_request_principal(&request)
        .await
        .expect("request IAM credentials should authenticate");
    assert!(!principal.owner);
    assert!(Arc::ptr_eq(&principal.iam_store, &iam));
    authorize_table_catalog_request(&request, AdminAction::GetTableAction)
        .await
        .expect("unscoped authorization should use the request IAM");
    let resource = TableCatalogResource::warehouse("request-warehouse");
    authorize_table_catalog_resource_request(&request, &resource, AdminAction::GetTableAction)
        .await
        .expect("resource authorization should use the request IAM");
    let issuer = IamTableCredentialIssuer::from_request(&request).expect("credential issuer should use the request context");
    assert!(Arc::ptr_eq(&issuer.iam_store, &iam));
    assert_eq!(issuer.token_signing_key.as_deref(), Some("request-root-secret-key"));
    let resolved_store =
        runtime_sources::object_store_from_envelope(request.envelope()).expect("request object store should resolve");
    assert!(Arc::ptr_eq(&resolved_store, &store));

    iam.set_policy(policy_name, Policy::parse_config(br#"{
        "Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":["admin:GetTable","admin:CreatePluginDelegation"]},
            {"Effect":"Deny","Action":["admin:GetTable","admin:CreatePluginDelegation"],"Condition":{"NotIpAddress":{"aws:SourceIp":"10.0.0.0/8"}}}
        ]
    }"#).unwrap()).await.unwrap();
    for (client, allowed) in [
        (None, true),
        (Some("203.0.113.17:7890"), false),
        (Some("10.8.7.6:7890"), true),
    ] {
        let mut request = TestRequest::new(Method::GET, "/table-context")
            .extension(slot.clone())
            .credentials(user_access_key, user_secret_key, None)
            .extension(Some(crate::server::RemoteAddr("10.1.2.3:4567".parse().unwrap())))
            .header("x-forwarded-for", "10.1.2.3");
        if let Some(client) = client {
            request = request.extension(rustfs_trusted_proxies::ClientInfo::direct(client.parse().unwrap()));
        }
        let request = request.build();
        let unscoped = authorize_table_catalog_request(&request, AdminAction::GetTableAction).await;
        let scoped = authorize_table_catalog_resource_request(&request, &resource, AdminAction::GetTableAction).await;
        let delegated =
            crate::admin::handlers::plugin_delegation::owner(&request, AdminAction::CreatePluginDelegationAction).await;
        if allowed {
            unscoped.expect("verified private address authorizes table catalog access");
            scoped.expect("verified private address authorizes scoped table access");
            delegated.expect("verified private address authorizes delegation");
        } else {
            assert_eq!(unscoped.expect_err("external client is denied").code(), &S3ErrorCode::AccessDenied);
            assert_eq!(scoped.err().expect("external client is denied").code(), &S3ErrorCode::AccessDenied);
            assert_eq!(delegated.err().expect("external client is denied").code(), &S3ErrorCode::AccessDenied);
        }
    }
    let request = TestRequest::new(
        Method::POST,
        "/iceberg/v1/request-warehouse/namespaces/analytics/tables/events/maintenance/worker/run",
    )
    .extension(slot)
    .credentials(user_access_key, user_secret_key, None)
    .extension(Some(crate::server::RemoteAddr("10.1.2.3:4567".parse().unwrap())))
    .header("x-forwarded-for", "10.1.2.3")
    .extension(rustfs_trusted_proxies::ClientInfo::direct("10.8.7.6:7890".parse().unwrap()))
    .body(Body::from(br#"{"expected-job-id":"job-a","expected-attempt":0}"#.to_vec()))
    .build();
    let err = call_maintenance_worker_handler(request)
        .await
        .expect_err("table read permission must not authorize a conditional maintenance worker");
    assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
}

#[tokio::test]
async fn table_storage_credentials_are_rejected_by_catalog_authentication() {
    let (_temp_dir, _disk_paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    rustfs_iam::store::object::ObjectStore::new(store.clone())
        .save_iam_config(
            serde_json::json!({"version": 1}),
            format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
        )
        .await
        .expect("seed request IAM format");
    let iam = rustfs_iam::build_iam_sys(store.clone())
        .await
        .expect("initialize request IAM");
    let parent_key = "storage-session-parent";
    let parent_secret = "storage-session-parent-secret";
    iam.create_user(
        parent_key,
        &AddOrUpdateUserReq {
            secret_key: parent_secret.to_string(),
            policy: None,
            status: AccountStatus::Enabled,
        },
    )
    .await
    .expect("create session parent");
    iam.set_policy(
        "storage-session-parent-policy",
        Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"admin:GetTable"}]}"#)
            .expect("parse catalog read policy"),
    )
    .await
    .expect("store parent policy");
    iam.policy_db_set(parent_key, UserType::Reg, false, "storage-session-parent-policy")
        .await
        .expect("attach parent policy");
    let root_key = "storage-session-root";
    let root_secret = "storage-session-root-secret";
    let context = Arc::new(AppContext::new(store, Arc::new(RequestIam { handle: iam.clone() }), Arc::new(RequestKms)));
    assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
        access_key: root_key.to_string(),
        secret_key: root_secret.to_string(),
        status: "on".to_string(),
        ..Default::default()
    }));
    for (key, secret) in [(root_key, root_secret), (parent_key, parent_secret)] {
        authorize_table_catalog_request(
            &table_catalog_handler_request(context.clone(), key, secret),
            AdminAction::GetTableAction,
        )
        .await
        .expect("ordinary catalog identities remain authorized");
    }

    for parent in [root_key, parent_key] {
        let mut cases = vec![(None, serde_json::Value::Null)];
        for marker in ["rustfs:table-bucket", "rustfs:table-id", "rustfs:credential-scope-prefix"] {
            for value in [
                serde_json::json!("table-scope"),
                serde_json::json!(""),
                serde_json::Value::Null,
                serde_json::json!(7),
                serde_json::json!([]),
                serde_json::json!({}),
            ] {
                cases.push((Some(marker), value));
            }
        }
        for (marker, value) in cases {
            let expiration = OffsetDateTime::now_utc().saturating_add(Duration::minutes(15));
            let mut claims = HashMap::from([
                ("exp".to_string(), serde_json::json!(expiration.unix_timestamp())),
                ("parent".to_string(), serde_json::json!(parent)),
            ]);
            if let Some(marker) = marker {
                claims.insert(marker.to_string(), value);
            }
            let mut credential = get_new_credentials_with_metadata(&claims, root_secret).expect("sign a temporary credential");
            credential.parent_user = parent.to_string();
            // A regular parent's sessions must carry its durable STS generation, so publish
            // through the parent-bound path instead of storing an unversioned session.
            let parent_secret = if parent == root_key { root_secret } else { parent_secret };
            let authenticated_parent = rustfs_credentials::Credentials {
                access_key: parent.to_string(),
                secret_key: parent_secret.to_string(),
                status: "on".to_string(),
                ..Default::default()
            };
            iam.set_temp_user_from_parent(&credential, &authenticated_parent)
                .await
                .expect("store temporary credential");
            let request = load_table_request_builder(context.clone(), &credential.access_key, &credential.secret_key)
                .header("x-amz-security-token", &credential.session_token)
                .build();
            let unscoped = authorize_table_catalog_request(&request, AdminAction::GetTableAction).await;
            let scoped = authorize_table_catalog_resource_request(
                &request,
                &TableCatalogResource::warehouse("warehouse"),
                AdminAction::GetTableAction,
            )
            .await;
            if marker.is_some() {
                assert_eq!(
                    unscoped.expect_err("any storage marker must deny catalog access").code(),
                    &S3ErrorCode::AccessDenied
                );
                assert_eq!(
                    scoped
                        .err()
                        .expect("partial or malformed storage claims must fail closed")
                        .code(),
                    &S3ErrorCode::AccessDenied
                );
            } else {
                unscoped.expect("ordinary temporary credentials retain catalog authorization");
                scoped.expect("ordinary temporary credentials retain resource authorization");
            }
        }
    }
}

#[tokio::test]
async fn warehouse_location_claim_checks_request_identity_and_relocation() {
    let (_temp_dir, _disk_paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    store
        .make_bucket("warehouse", &MakeBucketOptions::default())
        .await
        .expect("create warehouse bucket");
    rustfs_iam::store::object::ObjectStore::new(store.clone())
        .save_iam_config(
            serde_json::json!({"version": 1}),
            format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
        )
        .await
        .expect("seed IAM format");
    let iam = rustfs_iam::build_iam_sys(store.clone()).await.expect("initialize IAM");
    let access_key = "location-creator";
    let secret_key = "location-creator-secret";
    iam.create_user(
        access_key,
        &AddOrUpdateUserReq {
            secret_key: secret_key.to_string(),
            policy: None,
            status: AccountStatus::Enabled,
        },
    )
    .await
    .expect("create restricted user");
    iam.set_policy(
        "location-creator",
        Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"admin:CreateTable","Resource":"arn:aws:s3:::warehouse/namespaces/analytics"},
                {"Effect":"Allow","Action":"admin:ClaimTableLocation","Resource":[
                    "arn:aws:s3:::warehouse/owned", "arn:aws:s3:::warehouse/owned/*"
                ]}
            ]}"#,
        )
        .expect("parse location policy"),
    )
    .await
    .expect("store location policy");
    iam.policy_db_set(access_key, UserType::Reg, false, "location-creator")
        .await
        .expect("attach location policy");
    iam.set_policy(
        "owned-object-policy",
        Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::warehouse/owned/*"},{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::warehouse/owned/writable"}]}"#,
        )
        .expect("parse object policy"),
    )
    .await
    .expect("store object policy");
    iam.policy_db_set(access_key, UserType::Reg, false, "location-creator,owned-object-policy")
        .await
        .expect("attach object policy");
    let context = Arc::new(AppContext::new(store, Arc::new(RequestIam { handle: iam }), Arc::new(RequestKms)));
    assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
        access_key: "location-root".to_string(),
        secret_key: "location-root-secret".to_string(),
        status: "on".to_string(),
        ..Default::default()
    }));
    // Exercise the actual owned internal authorization path, including its temporary target.
    let mut owned = table_catalog_handler_request(context.clone(), access_key, secret_key);
    let principal = table_catalog_request_principal(&owned).await.expect("resolve principal");
    // The owned request keeps the region it was given. An already installed region wins.
    // Copying a legacy s3s region into the envelope is covered by from_s3s_copies_every_named_extension.
    {
        let owned_request = load_table_request_builder(context.clone(), access_key, secret_key)
            .region(Some("eu-west-1".to_owned()))
            .build();
        let preserved_request = load_table_request_builder(context.clone(), access_key, secret_key)
            .region(Some("eu-west-1".to_owned()))
            .extension(ReqInfo {
                region: Some("ap-south-1".parse().expect("valid existing region")),
                bucket: Some("original-bucket".to_owned()),
                ..Default::default()
            })
            .build();
        for (mut request, expected_region, expected_bucket) in [
            (owned_request, "eu-west-1", None),
            (preserved_request, "ap-south-1", Some("original-bucket")),
        ] {
            let resolved = table_catalog_request_principal(&request)
                .await
                .expect("resolve actual IAM principal");
            assert_eq!(resolved.credentials.access_key, access_key);
            assert!(!resolved.owner);
            install_table_catalog_s3_request_info(&mut request, &resolved).expect("install request identity");
            let info = request.req_info().expect("request info");
            assert_eq!(info.region.as_ref().map(|value| value.as_str()), Some(expected_region));
            assert_eq!(info.bucket.as_deref(), expected_bucket);
            assert_eq!(info.cred.as_ref().map(|value| value.access_key.as_str()), Some(access_key));
            assert!(!info.is_owner);
            authorize_table_catalog_s3_actions(&mut request, "warehouse", "owned/allowed", &[S3Action::GetObjectAction])
                .await
                .expect("the real IAM policy allows the object");
            let info = request.req_info().expect("request info after authorization");
            assert_eq!(info.region.as_ref().map(|value| value.as_str()), Some(expected_region));
            assert_eq!(info.bucket.as_deref(), expected_bucket);
        }
    }
    install_table_catalog_s3_request_info(&mut owned, &principal).expect("install authorization context");
    let info = owned.req_info_mut().expect("request info");
    info.bucket = Some("original-bucket".to_owned());
    info.object = Some("original-object".to_owned());
    info.version_id = Some("original-version".to_owned());
    for (object, allowed) in [("owned/allowed", true), ("shared/denied", false)] {
        let result = authorize_table_catalog_s3_actions(&mut owned, "warehouse", object, &[S3Action::GetObjectAction]).await;
        if allowed {
            result.expect("the exact owned object should be allowed");
        } else {
            assert_eq!(result.expect_err("the other object should be denied").code(), &S3ErrorCode::AccessDenied);
        }
        let info = owned.envelope().req_info().expect("request info remains installed");
        assert_eq!(info.bucket.as_deref(), Some("original-bucket"));
        assert_eq!(info.object.as_deref(), Some("original-object"));
        assert_eq!(info.version_id.as_deref(), Some("original-version"));
    }
    // The exact-key check selects internal-object mode: a request header the object
    // write does not apply (a malformed x-amz-tagging) must not reach the decision,
    // while the ordinary owned entry point still evaluates it and rejects it.
    let mut tagged = load_table_request_builder(context.clone(), access_key, secret_key)
        .header("x-amz-tagging", "classification=%ZZ")
        .build();
    install_table_catalog_s3_request_info(&mut tagged, &principal).expect("install authorization context");
    authorize_table_catalog_s3_actions(&mut tagged, "warehouse", "owned/writable", &[S3Action::PutObjectAction])
        .await
        .expect("internal-object mode ignores request options the write does not apply");
    let info = tagged.req_info_mut().expect("request info");
    info.bucket = Some("warehouse".to_owned());
    info.object = Some("owned/writable".to_owned());
    crate::app::authorize_owned_request(
        tagged.envelope_mut(),
        rustfs_policy::policy::action::Action::S3Action(S3Action::PutObjectAction),
        None,
    )
    .await
    .expect_err("ordinary mode evaluates the malformed tagging header");
    let objects = TestTableCatalogObjectBackend::default();
    objects
        .seed_object("warehouse", "owned/read-only", b"readable".to_vec())
        .await;
    objects.seed_object("warehouse", "shared/denied", b"unchanged".to_vec()).await;
    let backend = || {
        let mut request = table_catalog_handler_request(context.clone(), access_key, secret_key);
        install_table_catalog_s3_request_info(&mut request, &principal).expect("install authorization context");
        TableCommitObjectBackend::for_request(objects.clone(), request)
    };
    let allowed = backend();
    let object = allowed
        .read_object("warehouse", "owned/read-only")
        .await
        .expect("authorized read")
        .expect("seeded object");
    assert_eq!(object.data, b"readable");
    allowed
        .put_object(
            "warehouse",
            "owned/writable",
            b"written".to_vec(),
            crate::table_catalog::TableCatalogPutPrecondition::Any,
        )
        .await
        .expect("authorized write");
    assert_eq!(
        objects
            .read_object("warehouse", "owned/writable")
            .await
            .expect("read stored object")
            .expect("written object")
            .data,
        b"written"
    );
    for (object, write) in [("shared/denied", false), ("owned/read-only", true), ("shared/denied", true)] {
        let denied = backend();
        let result = if write {
            denied
                .put_object(
                    "warehouse",
                    object,
                    b"modified".to_vec(),
                    crate::table_catalog::TableCatalogPutPrecondition::Any,
                )
                .await
                .map(|_| ())
        } else {
            denied.read_object("warehouse", object).await.map(|_| ())
        };
        assert!(result.is_err(), "unauthorized {object} operation must fail");
        assert_eq!(
            denied.finish(Ok(())).await.expect_err("retain authorization error").code(),
            &S3ErrorCode::AccessDenied
        );
    }
    assert_eq!(
        objects
            .read_object("warehouse", "owned/read-only")
            .await
            .expect("read object")
            .expect("seeded object")
            .data,
        b"readable"
    );
    assert_eq!(
        objects
            .read_object("warehouse", "shared/denied")
            .await
            .expect("read object")
            .expect("seeded object")
            .data,
        b"unchanged"
    );
    let mut request = table_catalog_handler_request(context.clone(), access_key, secret_key);
    install_table_catalog_s3_request_info(&mut request, &principal).expect("install authorization context");
    let real_backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new(context.object_store());
    let commit = TableCommitObjectBackend::for_request(real_backend, request);
    commit
        .put_object(
            "warehouse",
            "owned/writable",
            b"persisted through real IAM".to_vec(),
            crate::table_catalog::TableCatalogPutPrecondition::Any,
        )
        .await
        .expect("authorized ECStore write");
    let persisted = commit
        .read_object("warehouse", "owned/writable")
        .await
        .expect("authorized ECStore read")
        .expect("written object exists");
    assert_eq!(persisted.data, b"persisted through real IAM");
    let request = || table_catalog_handler_request(context.clone(), access_key, secret_key);
    for location in ["s3://warehouse/owned", "s3://warehouse/owned/", "s3://warehouse/owned/child"] {
        authorize_table_warehouse_location_request(&request(), "warehouse", location)
            .await
            .expect("explicit prefix grant permits adoption");
    }
    for (bucket, location) in [
        ("warehouse", "s3://warehouse/shared"),
        ("warehouse", "s3://warehouse/owned2"),
        ("other-bucket", "s3://other-bucket/owned"),
    ] {
        let error = authorize_table_warehouse_location_request(&request(), bucket, location)
            .await
            .expect_err("namespace create grant cannot authorize another prefix");
        assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
    }
    let anonymous = table_catalog_request_builder(context.clone(), None, Method::GET, LOAD_TABLE_URI).build();
    assert!(
        authorize_table_warehouse_location_request(&anonymous, "warehouse", "s3://warehouse/owned")
            .await
            .is_err()
    );
    let root = table_catalog_handler_request(context.clone(), "location-root", "location-root-secret");
    authorize_table_warehouse_location_request(&root, "warehouse", "s3://warehouse/shared")
        .await
        .expect("root can explicitly adopt a location");

    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace");
    let (entry, metadata) = table_entry_from_create_table_request(
        "warehouse",
        &namespace,
        serde_json::from_value(serde_json::json!({
            "name": "events",
            "schema": {"type":"struct","fields":[{"id":1,"name":"id","required":false,"type":"long"}]}
        }))
        .expect("create request"),
    )
    .expect("initial metadata");
    for (location, allowed) in [
        (entry.warehouse_location.as_str(), true),
        ("s3://warehouse/owned", true),
        ("s3://warehouse/shared", false),
    ] {
        let backend = TableCommitObjectBackend::for_request(
            TestTableCatalogObjectBackend::default(),
            table_catalog_handler_request(context.clone(), access_key, secret_key),
        );
        let mut target = metadata.clone();
        target["location"] = serde_json::json!(location);
        let result = validate_table_metadata_snapshot_graph(&backend, "warehouse", &entry, Some(&metadata), &target).await;
        let result = backend.finish(result).await;
        if allowed {
            result.expect("unchanged or explicitly authorized warehouse location");
        } else {
            assert_eq!(
                result.expect_err("relocation requires prefix authorization").code(),
                &S3ErrorCode::AccessDenied
            );
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn table_maintenance_worker_handler_enforces_conditions_after_authorization() {
    use crate::admin::storage_api::RUSTFS_META_BUCKET;
    use crate::table_catalog::{
        TableCatalogObject, TableMaintenanceConfig, TableMetadataMaintenanceJobStatus, TableMetadataMaintenanceReport,
    };

    async fn inventory<B: TableCatalogObjectBackend>(backend: &B) -> BTreeMap<(String, String), TableCatalogObject> {
        let mut objects = BTreeMap::new();
        for bucket in ["warehouse", RUSTFS_META_BUCKET] {
            for object in backend.list_objects(bucket, "").await.expect("list isolated fixture objects") {
                let stored = backend
                    .read_object(bucket, &object)
                    .await
                    .expect("read fixture object")
                    .expect("listed object exists");
                objects.insert((bucket.to_string(), object), stored);
            }
        }
        objects
    }

    temp_env::async_with_vars(
        [(
            crate::table_catalog::ENV_TABLE_CATALOG_BACKING,
            Some(crate::table_catalog::TABLE_CATALOG_BACKING_OBJECT),
        )],
        async {
            let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            object_store
                .make_bucket("warehouse", &MakeBucketOptions::default())
                .await
                .expect("create table bucket");
            rustfs_iam::store::object::ObjectStore::new(object_store.clone())
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed request IAM format");
            let iam = rustfs_iam::build_iam_sys(object_store.clone())
                .await
                .expect("initialize request IAM");
            let context = Arc::new(AppContext::new(
                object_store.clone(),
                Arc::new(RequestIam { handle: iam }),
                Arc::new(RequestKms),
            ));
            let access_key = "maintenance-handler-root";
            let secret_key = "maintenance-handler-root-secret";
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: access_key.to_string(),
                secret_key: secret_key.to_string(),
                status: "on".to_string(),
                ..Default::default()
            }));
            let request = |body: serde_json::Value| {
                table_catalog_request_builder(
                    context.clone(),
                    Some((access_key, secret_key)),
                    Method::POST,
                    "/iceberg/v1/warehouse/namespaces/analytics/tables/events/maintenance/worker/run",
                )
                .body(Body::from(serde_json::to_vec(&body).expect("worker request JSON")))
                .build()
            };
            let setup = request(serde_json::json!({}));
            let backend = table_catalog_backend_from_envelope(setup.envelope()).expect("request catalog backend");
            let catalog = table_catalog_store_from_backend(backend.clone()).expect("object-backed catalog");
            enable_table_bucket_marker(object_store.as_ref(), "warehouse")
                .await
                .expect("enable table bucket");
            ensure_table_bucket_entry(&catalog, "warehouse", true)
                .await
                .expect("create table bucket entry");
            let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace");
            create_namespace_response(
                &catalog,
                "warehouse",
                CreateNamespaceRequest {
                    namespace: vec!["analytics".to_string()],
                    properties: BTreeMap::new(),
                },
                true,
            )
            .await
            .expect("create namespace");
            let create_request = serde_json::from_value::<CreateTableRequest>(serde_json::json!({
                "name": "events",
                "schema": {
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
                }
            }))
            .expect("create table request");
            create_table_response(
                &catalog,
                &TableCommitObjectBackend::trusted(backend.clone()),
                "warehouse",
                &namespace,
                create_request,
                true,
            )
            .await
            .expect("create table and real metadata");
            catalog
                .put_table_maintenance_config(
                    "warehouse",
                    "analytics",
                    "events",
                    TableMaintenanceConfig {
                        background_enabled: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("enable background maintenance");
            let queued = catalog
                .run_table_maintenance_scheduler_once("warehouse", "analytics", "events", "handler-scheduler".to_string())
                .await
                .expect("queue maintenance")
                .report;
            assert_eq!(queued.job.status, TableMetadataMaintenanceJobStatus::Queued);
            assert_eq!(queued.job.attempt, 0);
            let entry = catalog
                .load_table("warehouse", "analytics", "events")
                .await
                .expect("load table")
                .expect("table exists");
            let before = inventory(&backend).await;

            for body in [
                serde_json::json!({"worker-id":"worker-a", "expected-job-id":"missing-job", "expected-attempt":0}),
                serde_json::json!({"worker-id":"worker-a", "expected-job-id":queued.job.job_id, "expected-attempt":1}),
            ] {
                let error = call_maintenance_worker_handler(request(body))
                    .await
                    .expect_err("stale condition must not dispatch an unconditional worker");
                assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
                for id in [queued.job.job_id.as_str(), "latest", "current"] {
                    assert_eq!(
                        catalog
                            .get_table_metadata_maintenance_report("warehouse", "analytics", "events", id)
                            .await
                            .unwrap(),
                        Some(queued.clone()),
                    );
                }
                assert_eq!(catalog.load_table("warehouse", "analytics", "events").await.unwrap(), Some(entry.clone()));
                assert_eq!(inventory(&backend).await, before);
            }

            let claim = serde_json::json!({
                "worker-id":"worker-a", "expected-job-id":queued.job.job_id, "expected-attempt":0
            });
            let response = call_maintenance_worker_handler(request(claim.clone()))
                .await
                .expect("authorized conditional claim");
            let (status, _, body) = response_parts(response).await;
            assert_eq!(status, StatusCode::OK);
            let completed: TableMetadataMaintenanceReport = serde_json::from_slice(&body).expect("worker report");
            assert_eq!(completed.job.job_id, queued.job.job_id);
            assert_eq!(completed.job.attempt, 1);
            assert_eq!(completed.job.status, TableMetadataMaintenanceJobStatus::Successful);
            assert_eq!(completed.job.worker_id.as_deref(), Some("worker-a"));
            for id in [queued.job.job_id.as_str(), "latest", "current"] {
                assert_eq!(
                    catalog
                        .get_table_metadata_maintenance_report("warehouse", "analytics", "events", id)
                        .await
                        .unwrap(),
                    Some(completed.clone()),
                );
            }
            assert_eq!(catalog.load_table("warehouse", "analytics", "events").await.unwrap(), Some(entry.clone()));
            let committed = inventory(&backend).await;
            let response = call_maintenance_worker_handler(request(claim))
                .await
                .expect("same-worker replay");
            let (status, _, body) = response_parts(response).await;
            assert_eq!(status, StatusCode::OK);
            let replay: TableMetadataMaintenanceReport = serde_json::from_slice(&body).expect("replayed report");
            assert_eq!(replay, completed);
            assert_eq!(inventory(&backend).await, committed);

            let error = call_maintenance_worker_handler(request(serde_json::json!({
                "worker-id":"worker-b", "expected-job-id":queued.job.job_id, "expected-attempt":0
            })))
            .await
            .expect_err("another worker cannot replay an old condition");
            assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
            for id in [queued.job.job_id.as_str(), "latest", "current"] {
                assert_eq!(
                    catalog
                        .get_table_metadata_maintenance_report("warehouse", "analytics", "events", id)
                        .await
                        .unwrap(),
                    Some(completed.clone()),
                );
            }
            assert_eq!(catalog.load_table("warehouse", "analytics", "events").await.unwrap(), Some(entry.clone()));
            assert_eq!(inventory(&backend).await, committed);

            let response = call_maintenance_worker_handler(request(serde_json::json!({})))
                .await
                .expect("legacy unconditional request remains supported");
            let (status, _, body) = response_parts(response).await;
            assert_eq!(status, StatusCode::OK);
            let legacy: TableMetadataMaintenanceReport = serde_json::from_slice(&body).expect("legacy worker report");
            assert_ne!(legacy.job.job_id, completed.job.job_id);
            assert_eq!(legacy.job.worker_id.as_deref(), Some(DEFAULT_TABLE_MAINTENANCE_WORKER_ID));
            assert_eq!(legacy.job.status, TableMetadataMaintenanceJobStatus::Successful);
            assert_eq!(catalog.load_table("warehouse", "analytics", "events").await.unwrap(), Some(entry));
        },
    )
    .await;
}

#[tokio::test]
#[serial_test::serial]
async fn load_table_handler_negotiates_vended_credentials_without_breaking_metadata_only_callers() {
    let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    object_store
        .make_bucket("warehouse", &MakeBucketOptions::default())
        .await
        .expect("table bucket should be created");
    rustfs_iam::store::object::ObjectStore::new(object_store.clone())
        .save_iam_config(
            serde_json::json!({"version": 1}),
            format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
        )
        .await
        .expect("request IAM format should be seeded");
    let iam = rustfs_iam::build_iam_sys(object_store.clone())
        .await
        .expect("request IAM should initialize");
    let metadata_access_key = "load-table-metadata-only";
    let metadata_secret_key = "load-table-metadata-only-secret";
    let vended_access_key = "load-table-vended";
    let vended_secret_key = "load-table-vended-secret";
    for (access_key, secret_key) in [
        (metadata_access_key, metadata_secret_key),
        (vended_access_key, vended_secret_key),
    ] {
        iam.create_user(
            access_key,
            &AddOrUpdateUserReq {
                secret_key: secret_key.to_string(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("load table user should be created");
    }
    iam.set_policy(
        "load-table-metadata-only-policy",
        Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:GetTableMetadata"]}]}"#)
            .expect("metadata-only policy should parse"),
    )
    .await
    .expect("metadata-only policy should be stored");
    iam.policy_db_set(metadata_access_key, UserType::Reg, false, "load-table-metadata-only-policy")
        .await
        .expect("metadata-only policy should be attached");
    iam.set_policy(
        "load-table-vended-policy",
        Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:GetTableMetadata","admin:GetTableCredentials"]}]}"#)
            .expect("vended credential policy should parse"),
    )
    .await
    .expect("vended credential policy should be stored");
    iam.policy_db_set(vended_access_key, UserType::Reg, false, "load-table-vended-policy")
        .await
        .expect("vended credential policy should be attached");

    // IAM's persistence reader verifies STS tokens with the process-wide root
    // key, so this context must use the same signer when another test ran first.
    let _ = rustfs_credentials::init_global_action_credentials(
        Some("load-table-root-access-key".to_string()),
        Some("load-table-root-secret-key".to_string()),
    );
    let action_credentials =
        rustfs_credentials::get_global_action_cred().expect("a process-wide root signer should be initialized before vending");
    let context = Arc::new(AppContext::new(
        object_store.clone(),
        Arc::new(RequestIam { handle: iam }),
        Arc::new(RequestKms),
    ));
    assert!(context.publish_action_credentials(action_credentials));

    let setup_request = table_catalog_handler_request(context.clone(), vended_access_key, vended_secret_key);
    let metadata_backend =
        table_catalog_backend_from_envelope(setup_request.envelope()).expect("table catalog backend should resolve");
    let catalog_store = table_catalog_store_from_backend(metadata_backend.clone()).expect("table catalog store should resolve");
    enable_table_bucket_marker(object_store.as_ref(), "warehouse")
        .await
        .expect("table bucket should be enabled");
    ensure_table_bucket_entry(&catalog_store, "warehouse", true)
        .await
        .expect("table bucket entry should be created");
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    create_namespace_response(
        &catalog_store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let create_request = serde_json::from_value::<CreateTableRequest>(serde_json::json!({
        "name": "events",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
        }
    }))
    .expect("create table request should parse");
    create_table_response(
        &catalog_store,
        &TableCommitObjectBackend::trusted(metadata_backend),
        "warehouse",
        &namespace,
        create_request,
        true,
    )
    .await
    .expect("table should be created");

    let absent = temp_env::async_with_vars([(ENV_TABLE_CATALOG_CREDENTIAL_VENDING, Some("true"))], async {
        call_load_table_handler(table_catalog_handler_request(context.clone(), metadata_access_key, metadata_secret_key)).await
    })
    .await
    .expect("metadata-only caller should load without requesting delegation");
    let (_, absent_headers, absent_body) = response_parts(absent).await;
    assert!(absent_headers.get(http::header::CACHE_CONTROL).is_none());
    let absent_json: serde_json::Value = serde_json::from_slice(&absent_body).expect("absent delegation response should parse");
    assert_eq!(absent_json["storage-credentials"], serde_json::json!([]));

    let disabled = temp_env::async_with_vars([(ENV_TABLE_CATALOG_CREDENTIAL_VENDING, None::<&str>)], async {
        call_load_table_handler(with_access_delegation(
            load_table_request_builder(context.clone(), metadata_access_key, metadata_secret_key),
            &["vended-credentials"],
        ))
        .await
    })
    .await
    .expect("disabled vending should not add a credential permission requirement");
    let (_, disabled_headers, disabled_body) = response_parts(disabled).await;
    assert_eq!(
        disabled_headers.get(http::header::CACHE_CONTROL),
        Some(&HeaderValue::from_static("no-store, private"))
    );
    let disabled_json: serde_json::Value =
        serde_json::from_slice(&disabled_body).expect("disabled vending response should parse");
    assert_eq!(
        disabled_json["config"][CREDENTIAL_VENDING_REASON_CONFIG_KEY],
        serde_json::Value::String(CREDENTIAL_VENDING_DISABLED_REASON.to_string())
    );
    assert_eq!(disabled_json["storage-credentials"], serde_json::json!([]));

    let remote_signing = temp_env::async_with_vars([(ENV_TABLE_CATALOG_CREDENTIAL_VENDING, Some("true"))], async {
        call_load_table_handler(with_access_delegation(
            load_table_request_builder(context.clone(), metadata_access_key, metadata_secret_key),
            &["remote-signing"],
        ))
        .await
    })
    .await
    .expect("unrequested vending should preserve metadata-only access");
    let (_, remote_signing_headers, _) = response_parts(remote_signing).await;
    assert!(remote_signing_headers.get(http::header::CACHE_CONTROL).is_none());

    let not_authorized = temp_env::async_with_vars([(ENV_TABLE_CATALOG_CREDENTIAL_VENDING, Some("true"))], async {
        call_load_table_handler(with_access_delegation(
            load_table_request_builder(context.clone(), metadata_access_key, metadata_secret_key),
            &["vended-credentials"],
        ))
        .await
    })
    .await
    .expect("credential denial should fall back to the authorized metadata response");
    let (_, _, not_authorized_body) = response_parts(not_authorized).await;
    let not_authorized_json: serde_json::Value =
        serde_json::from_slice(&not_authorized_body).expect("credential denial response should parse");
    assert_eq!(
        not_authorized_json["config"][CREDENTIAL_VENDING_REASON_CONFIG_KEY],
        serde_json::Value::String(CREDENTIAL_VENDING_NOT_AUTHORIZED_REASON.to_string())
    );
    assert_eq!(not_authorized_json["storage-credentials"], serde_json::json!([]));

    let issued = temp_env::async_with_vars([(ENV_TABLE_CATALOG_CREDENTIAL_VENDING, Some("true"))], async {
        call_load_table_handler(with_access_delegation(
            load_table_request_builder(context.clone(), vended_access_key, vended_secret_key),
            &["remote-signing", "unknown, vended-credentials"],
        ))
        .await
    })
    .await
    .expect("credential-authorized caller should receive vended credentials");
    let (issued_status, issued_headers, issued_body) = response_parts(issued).await;
    assert_eq!(issued_status, StatusCode::OK);
    assert_eq!(
        issued_headers.get(http::header::CACHE_CONTROL),
        Some(&HeaderValue::from_static("no-store, private"))
    );
    assert_eq!(issued_headers.get(http::header::PRAGMA), Some(&HeaderValue::from_static("no-cache")));
    assert_eq!(issued_headers.get(http::header::EXPIRES), Some(&HeaderValue::from_static("0")));
    let issued_json: serde_json::Value = serde_json::from_slice(&issued_body).expect("issued credential response should parse");
    assert_eq!(
        issued_json["config"][CREDENTIAL_VENDING_CONFIG_KEY],
        serde_json::Value::String(CREDENTIAL_VENDING_SUPPORTED.to_string())
    );
    assert_eq!(
        issued_json["config"][CREDENTIAL_MODE_CONFIG_KEY],
        serde_json::Value::String(CREDENTIAL_MODE_CATALOG_VENDED.to_string())
    );
    assert_eq!(issued_json["storage-credentials"].as_array().map(Vec::len), Some(2));
    assert_eq!(issued_json["storage-credentials"][1]["prefix"], issued_json["metadata-location"]);
    assert_eq!(
        issued_json["storage-credentials"][0]["config"][S3_ACCESS_KEY_ID_CONFIG_KEY],
        issued_json["storage-credentials"][1]["config"][S3_ACCESS_KEY_ID_CONFIG_KEY]
    );
    for required_key in [
        S3_ACCESS_KEY_ID_CONFIG_KEY,
        S3_SECRET_ACCESS_KEY_CONFIG_KEY,
        S3_SESSION_TOKEN_CONFIG_KEY,
    ] {
        for credential in issued_json["storage-credentials"]
            .as_array()
            .expect("storage credentials should be an array")
        {
            assert!(
                credential["config"][required_key]
                    .as_str()
                    .is_some_and(|value| !value.is_empty()),
                "LoadTable should include {required_key}"
            );
        }
    }
    let delegated = &issued_json["storage-credentials"][0]["config"];
    let storage_request = load_table_request_builder(
        context.clone(),
        delegated[S3_ACCESS_KEY_ID_CONFIG_KEY].as_str().expect("vended access key"),
        delegated[S3_SECRET_ACCESS_KEY_CONFIG_KEY]
            .as_str()
            .expect("vended secret key"),
    )
    .header(
        "x-amz-security-token",
        delegated[S3_SESSION_TOKEN_CONFIG_KEY].as_str().expect("vended session token"),
    )
    .build();
    let error = call_load_table_handler(storage_request)
        .await
        .expect_err("vended storage credentials must not enter the catalog handler");
    assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
    let reloaded = call_load_table_handler(table_catalog_handler_request(context, vended_access_key, vended_secret_key))
        .await
        .expect("the parent catalog identity remains authorized");
    let (_, _, reloaded_body) = response_parts(reloaded).await;
    let reloaded_json: serde_json::Value = serde_json::from_slice(&reloaded_body).expect("parse reloaded table");
    assert_eq!(reloaded_json["metadata-location"], issued_json["metadata-location"]);
    assert_eq!(reloaded_json["metadata"], issued_json["metadata"]);
}

#[test]
#[serial_test::serial]
fn catalog_config_response_lists_standard_rest_endpoints() {
    let response = temp_env::with_var_unset(crate::table_catalog::ENV_TABLE_CATALOG_BACKING, || catalog_config_response(None))
        .expect("catalog config should build");

    assert_eq!(response.defaults.get(WAREHOUSE_PROPERTY).map(String::as_str), Some(DEFAULT_WAREHOUSE_ID));
    assert_eq!(
        response.defaults.get(CATALOG_ENDPOINT_PREFIX_CONFIG_KEY).map(String::as_str),
        Some(TABLE_CATALOG_PREFIX)
    );
    assert_eq!(
        response
            .defaults
            .get(CATALOG_COMPAT_ENDPOINT_PREFIX_CONFIG_KEY)
            .map(String::as_str),
        Some(TABLE_CATALOG_COMPAT_PREFIX)
    );
    assert_eq!(
        response.defaults.get(CATALOG_BACKING_CONFIG_KEY).map(String::as_str),
        Some(crate::table_catalog::TABLE_CATALOG_BACKING_OBJECT)
    );
    assert!(!response.defaults.contains_key(PREFIX_PROPERTY));
    assert_eq!(
        response.overrides.get(NAMESPACE_SEPARATOR_PROPERTY).map(String::as_str),
        Some(REST_NAMESPACE_SEPARATOR_URL_ENCODED)
    );
    assert!(
        response
            .endpoints
            .contains(&"POST /v1/{prefix}/namespaces/{namespace}/properties")
    );
    assert!(response.endpoints.contains(&"POST /v1/{prefix}/tables/rename"));
    assert_eq!(response.admin_discovery.runtime_capabilities, "/rustfs/admin/v4/runtime/capabilities");
    assert_eq!(response.admin_discovery.cluster_snapshot, "/rustfs/admin/v4/cluster/snapshot");
    assert_eq!(response.admin_discovery.extensions_catalog, "/rustfs/admin/v4/extensions/catalog");
    assert_eq!(response.endpoints.as_slice(), TABLE_CATALOG_ENDPOINTS);
    assert!(response.endpoints.iter().all(|endpoint| endpoint.contains("/v1/{prefix}/")));
}

#[test]
#[serial_test::serial]
fn catalog_config_response_uses_requested_warehouse_as_standard_prefix() {
    let response = temp_env::with_var_unset(crate::table_catalog::ENV_TABLE_CATALOG_BACKING, || {
        catalog_config_response(Some("analytics"))
    })
    .expect("catalog config should build");

    assert_eq!(response.defaults.get(PREFIX_PROPERTY).map(String::as_str), Some("analytics"));
}

#[test]
fn warehouse_config_query_rejects_empty_and_repeated_values() {
    let uri = "/iceberg/v1/config?warehouse=analytics".parse().expect("URI");
    assert_eq!(warehouse_from_config_query(&uri).expect("warehouse query"), Some("analytics".to_string()));

    let uri = "/iceberg/v1/config?warehouse=".parse().expect("URI");
    let error = warehouse_from_config_query(&uri).expect_err("empty warehouse must be rejected");
    assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
    assert_eq!(error.message(), Some("warehouse query parameter must not be empty"));

    for first in ["one", "a"] {
        let uri = format!("/iceberg/v1/config?warehouse={first}&warehouse=two")
            .parse()
            .expect("URI");
        let error = warehouse_from_config_query(&uri).expect_err("repeated warehouse must be rejected");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(error.message(), Some("warehouse query parameter must not be repeated"));
    }
}

#[test]
fn warehouse_parsers_enforce_strict_s3_bucket_naming() {
    let mut router = matchit::Router::new();
    router.insert("/iceberg/v1/{warehouse}", ()).expect("warehouse test route");

    for valid in ["analytics", "warehouse-2026", "data.lake"] {
        let path = format!("/iceberg/v1/{valid}");
        let matched = router.at(&path).expect("valid route match");
        assert_eq!(
            warehouse_from_params(&matched.params).expect("valid S3 bucket name must pass params check"),
            valid
        );

        let uri = format!("/iceberg/v1/config?warehouse={valid}").parse().expect("valid URI");
        assert_eq!(
            warehouse_from_config_query(&uri).expect("valid S3 bucket name must pass query check"),
            Some(valid.to_string())
        );
    }

    for invalid in [".rustfs.sys", ".minio.sys", "UPPERCASE", "bad_warehouse", "ab", "192.168.1.1"] {
        let path = format!("/iceberg/v1/{invalid}");
        let matched = router.at(&path).expect("invalid route match");
        let err = warehouse_from_params(&matched.params).expect_err("invalid S3 bucket name must be rejected in params");
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "params rejected `{invalid}`");

        let uri = format!("/iceberg/v1/config?warehouse={invalid}")
            .parse()
            .expect("invalid URI");
        let err = warehouse_from_config_query(&uri).expect_err("invalid S3 bucket name must be rejected in query");
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "query rejected `{invalid}`");
    }

    let traversal_uri = "/iceberg/v1/config?warehouse=..%2Fescape".parse().expect("traversal URI");
    let err = warehouse_from_config_query(&traversal_uri).expect_err("path traversal warehouse must be rejected");
    assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
}

#[test]
fn drop_table_purge_query_is_explicit_and_strict() {
    for (uri, expected) in [
        ("/iceberg/v1/analytics/namespaces/sales/tables/orders", false),
        ("/iceberg/v1/analytics/namespaces/sales/tables/orders?purgeRequested=false", false),
        ("/iceberg/v1/analytics/namespaces/sales/tables/orders?purgeRequested=true", true),
        ("/iceberg/v1/analytics/namespaces/sales/tables/orders?purgeRequested=False", false),
        ("/iceberg/v1/analytics/namespaces/sales/tables/orders?purgeRequested=True", true),
    ] {
        assert_eq!(
            rest_purge_requested_from_query(&uri.parse().expect("URI")).expect("purge query should parse"),
            expected
        );
    }

    for uri in [
        "/iceberg/v1/analytics/namespaces/sales/tables/orders?purgeRequested=1",
        "/iceberg/v1/analytics/namespaces/sales/tables/orders?purgeRequested=true&purgeRequested=false",
    ] {
        let error = rest_purge_requested_from_query(&uri.parse().expect("URI")).expect_err("invalid purge query should fail");
        assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()));
        assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
    }
}

#[test]
fn table_bucket_cleanup_query_is_explicit_and_strict() {
    for (uri, expected) in [
        ("/iceberg/v1/buckets/analytics", false),
        ("/iceberg/v1/buckets/analytics?cleanup=false", false),
        ("/iceberg/v1/buckets/analytics?cleanup=true", true),
        ("/_iceberg/v1/buckets/analytics?cleanup=true", true),
    ] {
        assert_eq!(table_bucket_cleanup_requested_from_query(&uri.parse().unwrap()).unwrap(), expected);
    }
    for query in [
        "cleanup=",
        "cleanup=1",
        "cleanup=yes",
        "cleanup=true&cleanup=false",
        "cleanup=true&cleanup=true",
    ] {
        let uri = format!("/iceberg/v1/buckets/analytics?{query}").parse().unwrap();
        assert!(table_bucket_cleanup_requested_from_query(&uri).is_err(), "invalid query: {query}");
    }
}

#[test]
fn catalog_conflicts_use_operation_specific_iceberg_errors() {
    let already_exists = catalog_store_already_exists_error(crate::table_catalog::TableCatalogStoreError::Conflict(
        "table already exists".to_string(),
    ));
    assert_eq!(already_exists.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_ALREADY_EXISTS.into()));
    assert_eq!(already_exists.status_code(), Some(StatusCode::CONFLICT));

    let namespace_not_empty = catalog_store_namespace_drop_error(crate::table_catalog::TableCatalogStoreError::Conflict(
        "namespace is not empty".to_string(),
    ));
    assert_eq!(namespace_not_empty.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_NAMESPACE_NOT_EMPTY.into()));
    assert_eq!(namespace_not_empty.status_code(), Some(StatusCode::CONFLICT));

    let namespace_not_found = catalog_store_namespace_drop_error(crate::table_catalog::TableCatalogStoreError::NotFound(
        "namespace not found".to_string(),
    ));
    assert_eq!(namespace_not_found.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_NO_SUCH_NAMESPACE.into()));
    assert_eq!(namespace_not_found.status_code(), Some(StatusCode::NOT_FOUND));

    let unsupported = catalog_store_error(crate::table_catalog::TableCatalogStoreError::Unsupported(
        "operation is unavailable".to_string(),
    ));
    assert_eq!(unsupported.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_UNSUPPORTED_OPERATION.into()));
    assert_eq!(unsupported.status_code(), Some(StatusCode::NOT_ACCEPTABLE));

    for (error, expected_code, expected_status) in [
        (
            crate::table_catalog::TableCatalogStoreError::NamespaceNotFound("namespace not found".to_string()),
            ICEBERG_ERROR_NO_SUCH_NAMESPACE,
            StatusCode::NOT_FOUND,
        ),
        (
            crate::table_catalog::TableCatalogStoreError::TableNotFound("table not found".to_string()),
            ICEBERG_ERROR_NO_SUCH_TABLE,
            StatusCode::NOT_FOUND,
        ),
        (
            crate::table_catalog::TableCatalogStoreError::AlreadyExists("destination exists".to_string()),
            ICEBERG_ERROR_ALREADY_EXISTS,
            StatusCode::CONFLICT,
        ),
    ] {
        let mapped = catalog_store_error(error);
        assert_eq!(mapped.code(), &S3ErrorCode::Custom(expected_code.into()));
        assert_eq!(mapped.status_code(), Some(expected_status));
    }
}

#[test]
fn catalog_unavailable_errors_use_iceberg_503() {
    for error in [
        crate::table_catalog::TableCatalogStoreError::Unavailable(
            "failed to acquire catalog table lock: quorum required 3, achieved 1".to_string(),
        ),
        crate::table_catalog::TableCatalogStoreError::LockUnavailable {
            message: "private publication fence".to_string(),
            source: Box::new(rustfs_lock::LockError::timeout("private/lock", std::time::Duration::from_secs(5))),
        },
    ] {
        let unavailable = catalog_store_error(error);
        assert_eq!(unavailable.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
        assert_eq!(unavailable.status_code(), Some(StatusCode::SERVICE_UNAVAILABLE));
        assert_eq!(unavailable.message(), Some("table catalog is temporarily unavailable"));
        assert!(
            unavailable
                .headers()
                .is_none_or(|headers| !headers.contains_key(rustfs_utils::http::RETRY_AFTER))
        );
    }

    let internal = catalog_store_error(crate::table_catalog::TableCatalogStoreError::Internal(
        "commit state is unknown".to_string(),
    ));
    assert_eq!(internal.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
}

#[test]
fn table_catalog_admin_operation_result_labels_are_stable() {
    let success: Result<(), ()> = Ok(());
    let failure: Result<(), ()> = Err(());

    assert_eq!(table_catalog_admin_operation_result_label(&success), "success");
    assert_eq!(table_catalog_admin_operation_result_label(&failure), "failure");
}

#[test]
fn table_catalog_handlers_require_table_admin_actions() {
    let src = table_catalog_handler_source();

    assert!(
        operation_block(&src, "GetCatalogConfigHandler")
            .contains("authorize_table_catalog_request(&req, AdminAction::GetTableCatalogAction).await?;")
    );
    assert!(
        src.contains("validate_admin_action_with_bucket_object_for_iam("),
        "catalog resource auth should pass namespace/table scope into IAM object matching"
    );

    for (handler, action) in [
        ("EnableTableBucketHandler", "AdminAction::SetTableBucketAction"),
        ("DisableTableBucketHandler", "AdminAction::SetTableBucketAction"),
        ("GetTableBucketHandler", "AdminAction::GetTableBucketAction"),
        ("CreateTableCatalogBackupHandler", "AdminAction::MigrateTableCatalogAction"),
        ("ExportTableCatalogBackupHandler", "AdminAction::MigrateTableCatalogAction"),
        ("ImportTableCatalogBackupHandler", "AdminAction::MigrateTableCatalogAction"),
        ("PrepareTableCatalogBackupObjectHandler", "AdminAction::MigrateTableCatalogAction"),
        ("RestoreTableCatalogBackupHandler", "AdminAction::MigrateTableCatalogAction"),
        ("RestListNamespacesHandler", "AdminAction::GetTableNamespaceAction"),
        ("RestCreateNamespaceHandler", "AdminAction::SetTableNamespaceAction"),
        ("RestGetNamespaceHandler", "AdminAction::GetTableNamespaceAction"),
        ("RestNamespaceExistsHandler", "AdminAction::GetTableNamespaceAction"),
        (
            "RestUpdateNamespacePropertiesHandler",
            "AdminAction::UpdateTableNamespacePropertiesAction",
        ),
        ("RestDropNamespaceHandler", "AdminAction::DeleteTableNamespaceAction"),
        ("RestListTablesHandler", "AdminAction::GetTableAction"),
        ("RestCreateTableHandler", "AdminAction::CreateTableAction"),
        ("RestRegisterTableHandler", "AdminAction::RegisterTableAction"),
        ("RestListViewsHandler", "AdminAction::GetTableMetadataAction"),
        ("RestCreateViewHandler", "AdminAction::CreateTableAction"),
        ("RestLoadTableHandler", "AdminAction::GetTableMetadataAction"),
        ("RestTableExistsHandler", "AdminAction::GetTableAction"),
        ("RestLoadCredentialsHandler", "AdminAction::GetTableCredentialsAction"),
        ("RestCommitTableHandler", "AdminAction::CommitTableAction"),
        ("RestDropTableHandler", "AdminAction::DeleteTableAction"),
        ("RestLoadViewHandler", "AdminAction::GetTableMetadataAction"),
        ("RestReplaceViewHandler", "AdminAction::CommitTableAction"),
        ("RestDropViewHandler", "AdminAction::DeleteTableAction"),
        ("ListTableRefsHandler", "AdminAction::GetTableMetadataAction"),
        ("GetTableMetadataLocationHandler", "AdminAction::GetTableMetadataLocationAction"),
        ("UpdateTableMetadataLocationHandler", "AdminAction::SetTableMetadataLocationAction"),
        ("RestTableMetadataMaintenanceHandler", "AdminAction::RunTableMaintenanceAction"),
        ("GetTableMaintenanceConfigHandler", "AdminAction::GetTableLifecycleAction"),
        ("PutTableMaintenanceConfigHandler", "AdminAction::SetTableLifecycleAction"),
        ("GetTableMaintenanceJobHandler", "AdminAction::GetTableLifecycleAction"),
        ("GetTableMaintenanceSchedulerHandler", "AdminAction::GetTableLifecycleAction"),
        ("RunTableMaintenanceSchedulerHandler", "AdminAction::RunTableMaintenanceAction"),
        ("RunTableMaintenanceWorkerHandler", "AdminAction::RunTableMaintenanceAction"),
        ("TableMaintenanceQuarantineHandler", "AdminAction::RunTableMaintenanceAction"),
        ("ExportTableCatalogHandler", "AdminAction::GetTableMetadataAction"),
        ("ImportTableCatalogHandler", "AdminAction::RegisterTableAction"),
        ("ExternalCatalogBridgeHandler", "AdminAction::GetTableMetadataAction"),
        ("PutExternalCatalogBridgeHandler", "AdminAction::RegisterTableAction"),
        ("SyncExternalCatalogBridgeHandler", "AdminAction::SetTableMetadataLocationAction"),
        ("GetTableCatalogDiagnosticsHandler", "AdminAction::GetTableMetadataAction"),
        ("RecoverTableCatalogHandler", "AdminAction::CommitTableAction"),
        ("RollbackTableCatalogHandler", "AdminAction::CommitTableAction"),
    ] {
        let block = operation_block(&src, handler);
        assert!(
            block.contains(&format!("authorize_table_catalog_resource_request(&req, &resource, {action})")),
            "{handler} should require {action} with catalog resource auth"
        );
        assert!(
            !block.contains("authorize_table_catalog_request(&req,"),
            "{handler} must not use unscoped table catalog authorization"
        );
        assert!(
            !block.contains("authorize_table_catalog_warehouse_request(&req, &warehouse,"),
            "{handler} should not bypass catalog resource auth"
        );
    }

    let commit_table_block = operation_block(&src, "RestCommitTableHandler");
    assert!(commit_table_block.contains("request_has_assert_create_requirement(&request)"));
    assert!(commit_table_block.contains("TableCatalogResource::namespace(&warehouse, &namespace)"));
    assert!(commit_table_block.contains("AdminAction::CreateTableAction"));

    let sync_bridge_block = operation_block(&src, "SyncExternalCatalogBridgeHandler");
    assert!(
        sync_bridge_block.contains("AdminAction::RegisterTableAction"),
        "external catalog sync should require register authorization before creating a missing table"
    );
    assert!(
        sync_bridge_block.contains(".load_table(&warehouse, &namespace.public_name(), &table)"),
        "external catalog sync should branch authorization on current table existence"
    );

    let rename_block = operation_block(&src, "RestRenameTableHandler");
    assert_eq!(rename_block.matches("table_catalog_request_principal(&req).await?;").count(), 1);
    assert_eq!(
        rename_block
            .matches("authorize_table_catalog_resource_for_principal(")
            .count(),
        2
    );
    assert_eq!(rename_block.matches("AdminAction::SetTableAction").count(), 2);
    assert!(rename_block.contains("rename_table_response("));

    let handler = "BackfillTableWarehouseIndexHandler";
    let block = operation_block(&src, handler);
    let warehouse = block.find("warehouse_from_params(&params)?;").expect("warehouse parsing");
    let resource = block
        .find("TableCatalogResource::warehouse(&warehouse)")
        .expect("warehouse resource");
    let authorize = block
        .find("authorize_table_catalog_resource_request(&req, &resource, AdminAction::MigrateTableCatalogAction).await?;")
        .expect("warehouse-aware backfill authorization");
    let marker = block
        .find("ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;")
        .expect("table bucket marker check");
    let store = block
        .find("table_catalog_object_store_from_envelope(req.envelope())?;")
        .expect("request catalog store");
    assert!(
        warehouse < resource && resource < authorize && authorize < marker && marker < store,
        "{handler} must authorize its warehouse before checking the marker or resolving the store"
    );
    assert!(
        !block.contains("authorize_table_catalog_request(&req,"),
        "{handler} must not use unscoped catalog authorization"
    );
    for (handler, action) in [
        ("RestLoadTableHandler", "AdminAction::GetTableMetadataAction"),
        ("RestTableExistsHandler", "AdminAction::GetTableAction"),
        ("RestLoadCredentialsHandler", "AdminAction::GetTableCredentialsAction"),
        ("RestCommitTableHandler", "AdminAction::CommitTableAction"),
        ("RestDropTableHandler", "AdminAction::DeleteTableAction"),
        ("ListTableRefsHandler", "AdminAction::GetTableMetadataAction"),
        ("GetTableMetadataLocationHandler", "AdminAction::GetTableMetadataLocationAction"),
        ("UpdateTableMetadataLocationHandler", "AdminAction::SetTableMetadataLocationAction"),
        ("RestTableMetadataMaintenanceHandler", "AdminAction::RunTableMaintenanceAction"),
        ("GetTableMaintenanceConfigHandler", "AdminAction::GetTableLifecycleAction"),
        ("PutTableMaintenanceConfigHandler", "AdminAction::SetTableLifecycleAction"),
        ("GetTableMaintenanceJobHandler", "AdminAction::GetTableLifecycleAction"),
        ("GetTableMaintenanceSchedulerHandler", "AdminAction::GetTableLifecycleAction"),
        ("RunTableMaintenanceSchedulerHandler", "AdminAction::RunTableMaintenanceAction"),
        ("RunTableMaintenanceWorkerHandler", "AdminAction::RunTableMaintenanceAction"),
        ("TableMaintenanceQuarantineHandler", "AdminAction::RunTableMaintenanceAction"),
        ("ExportTableCatalogHandler", "AdminAction::GetTableMetadataAction"),
        ("ImportTableCatalogHandler", "AdminAction::RegisterTableAction"),
        ("ExternalCatalogBridgeHandler", "AdminAction::GetTableMetadataAction"),
        ("PutExternalCatalogBridgeHandler", "AdminAction::RegisterTableAction"),
        ("SyncExternalCatalogBridgeHandler", "AdminAction::SetTableMetadataLocationAction"),
        ("GetTableCatalogDiagnosticsHandler", "AdminAction::GetTableMetadataAction"),
        ("RecoverTableCatalogHandler", "AdminAction::CommitTableAction"),
        ("RollbackTableCatalogHandler", "AdminAction::CommitTableAction"),
    ] {
        let block = operation_block(&src, handler);
        assert!(
            block.contains("TableCatalogResource::table(&warehouse, &namespace, &table)"),
            "{handler} should build a table-aware catalog resource"
        );
        assert!(
            block.contains(&format!("authorize_table_catalog_resource_request(&req, &resource, {action})")),
            "{handler} should authorize against the table-aware catalog resource"
        );
    }
}

#[test]
fn standard_rest_handlers_wire_strict_response_guards() {
    let src = table_catalog_handler_source();
    let drop_table = operation_block(&src, "RestDropTableHandler");
    assert!(drop_table.contains("rest_purge_requested_from_query(req.uri())?"));
    assert!(drop_table.contains("if purge_requested"));
    assert!(drop_table.contains("StatusCode::NOT_ACCEPTABLE"));

    let load_table = operation_block(&src, "RestLoadTableHandler");
    assert!(load_table.contains("rest_table_snapshot_selection_from_query(req.uri())?"));
    assert!(load_table.contains("apply_rest_table_snapshot_selection(&mut response.metadata, snapshot_selection);"));

    let credentials = operation_block(&src, "RestLoadCredentialsHandler");
    assert!(credentials.contains("build_sensitive_json_response(StatusCode::OK, &response)"));
}

#[test]
fn table_bucket_handlers_resolve_state_from_the_request_context() {
    let src = table_catalog_handler_source();
    let enable = operation_block(&src, "EnableTableBucketHandler");
    assert!(enable.contains("table_catalog_backend_from_envelope(req.envelope())?;"));
    assert!(enable.contains("runtime_sources::object_store_from_envelope(req.envelope())"));

    let get = operation_block(&src, "GetTableBucketHandler");
    assert!(get.contains("table_catalog_store_from_envelope(req.envelope())?;"));
    assert!(get.contains("table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;"));
}

#[test]
fn table_catalog_list_handlers_parse_standard_pagination() {
    let src = table_catalog_handler_source();
    for (handler, helper_call) in [
        (
            "RestListNamespacesHandler",
            "list_namespaces_response(&store, &warehouse, parent.as_ref(), req.uri()).await?",
        ),
        (
            "RestListTablesHandler",
            "list_tables_response(&store, &warehouse, &namespace, req.uri()).await?",
        ),
        (
            "RestListViewsHandler",
            "list_views_response(&store, &warehouse, &namespace, req.uri()).await?",
        ),
    ] {
        let block = operation_block(&src, handler);
        assert!(
            block.contains(helper_call),
            "{handler} should pass the request URI to its paginated list helper"
        );
    }
}

#[test]
fn namespace_write_handlers_bound_request_bodies() {
    let src = table_catalog_handler_source();
    for handler in ["RestCreateNamespaceHandler", "RestUpdateNamespacePropertiesHandler"] {
        let block = operation_block(&src, handler);
        assert!(
            block.contains("read_bounded_json_body::<"),
            "{handler} should enforce the namespace request body limit and timeout"
        );
    }
}

#[test]
fn table_pointer_write_handlers_install_commit_publication_guard() {
    let src = table_catalog_handler_source();
    for handler in [
        "RestRegisterTableHandler",
        "RestCommitTableHandler",
        "UpdateTableMetadataLocationHandler",
        "ImportTableCatalogHandler",
        "PutTableRefHandler",
        "DeleteTableRefHandler",
        "RestReplaceViewHandler",
        "RollbackTableCatalogHandler",
        "SyncExternalCatalogBridgeHandler",
    ] {
        let block = operation_block(&src, handler);
        assert!(
            block.contains("install_table_catalog_s3_request_info(&mut req, &principal)?;"),
            "{handler} should install exact-key S3 authorization context"
        );
        assert!(
            block.contains("TableCommitObjectBackend::for_request(metadata_backend, req)"),
            "{handler} should use the guarded table commit backend"
        );
        assert!(
            block.contains("commit_backend.finish(result).await?"),
            "{handler} should preserve exact-key authorization errors"
        );
    }
}

#[test]
fn table_catalog_handlers_require_enabled_table_bucket_marker_before_catalog_state() {
    let src = table_catalog_handler_source();

    for handler in [
        "ExportTableCatalogBackupHandler",
        "ImportTableCatalogBackupHandler",
        "PrepareTableCatalogBackupObjectHandler",
        "BackfillTableWarehouseIndexHandler",
        "RestListNamespacesHandler",
        "RestCreateNamespaceHandler",
        "RestGetNamespaceHandler",
        "RestNamespaceExistsHandler",
        "RestUpdateNamespacePropertiesHandler",
        "RestDropNamespaceHandler",
        "RestRenameTableHandler",
        "RestListTablesHandler",
        "RestCreateTableHandler",
        "RestRegisterTableHandler",
        "RestListViewsHandler",
        "RestCreateViewHandler",
        "RestLoadTableHandler",
        "RestTableExistsHandler",
        "RestLoadCredentialsHandler",
        "RestCommitTableHandler",
        "RestDropTableHandler",
        "RestLoadViewHandler",
        "RestViewExistsHandler",
        "RestReplaceViewHandler",
        "RestDropViewHandler",
        "ListTableRefsHandler",
        "PutTableRefHandler",
        "DeleteTableRefHandler",
        "GetTableMetadataLocationHandler",
        "UpdateTableMetadataLocationHandler",
        "RestTableMetadataMaintenanceHandler",
        "GetTableMaintenanceConfigHandler",
        "PutTableMaintenanceConfigHandler",
        "GetTableMaintenanceJobHandler",
        "GetTableMaintenanceSchedulerHandler",
        "RunTableMaintenanceSchedulerHandler",
        "RunTableMaintenanceWorkerHandler",
        "HeartbeatTableMaintenanceJobHandler",
        "TableMaintenanceQuarantineHandler",
        "ExportTableCatalogHandler",
        "ImportTableCatalogHandler",
        "ExternalCatalogBridgeHandler",
        "PutExternalCatalogBridgeHandler",
        "SyncExternalCatalogBridgeHandler",
        "GetTableCatalogDiagnosticsHandler",
        "RecoverTableCatalogHandler",
        "RollbackTableCatalogHandler",
    ] {
        let block = operation_block(&src, handler);
        assert!(
            block.contains("ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;")
                || block.contains("table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;"),
            "{handler} should require the table bucket metadata marker before catalog state access"
        );
    }
}

#[test]
fn enable_table_bucket_response_fences_before_marker_and_catalog_entry() {
    let src = table_catalog_handler_source();
    let block = function_block(&src, "async fn enable_table_bucket_response");
    let publication_fence = block
        .find("TableCommitPublication::begin_table_bucket(publication, bucket)")
        .expect("enable should acquire the table-bucket publication fence");
    let marker_write = block
        .find("enable_table_bucket_marker(object_store, bucket).await?;")
        .expect("enable should write the metadata marker");
    let catalog_entry_write = block
        .find("ensure_table_bucket_entry(store, bucket, true).await?;")
        .expect("enable should write the catalog entry");

    assert!(
        publication_fence < marker_write && marker_write < catalog_entry_write,
        "enable should fence object mutations before writing the metadata marker and catalog entry"
    );
}

#[test]
fn table_bucket_toggle_handlers_reload_peer_metadata_after_publication() {
    let src = table_catalog_handler_source();
    let enable = operation_block(&src, "EnableTableBucketHandler");
    let disable = operation_block(&src, "DisableTableBucketHandler");

    for (block, response, operation) in [
        (enable, "enable_table_bucket_response", "enable table bucket"),
        (disable, "disable_table_bucket_response", "disable table bucket"),
    ] {
        let response_offset = block.find(response).expect("table bucket toggle should publish local state");
        let reload = block
            .find(&format!("notify_table_bucket_metadata_reload(warehouse.clone(), \"{operation}\""))
            .expect("table bucket toggle should reload peer metadata");
        assert!(response_offset < reload, "peer reload must follow local publication");
    }
}

#[test]
fn table_commit_publication_acquires_migration_permits_before_publication_lock() {
    let src = table_catalog_handler_source();
    let block = function_block(&src, "async fn begin_bucket_publication_inner");
    let migration_permits = block
        .find("acquire_catalog_migration_read_guards(table_bucket)")
        .expect("publication should acquire catalog migration permits");
    let publication_lock = block
        .find("acquire_write_lock(table_bucket, &publication_lock)")
        .expect("publication should acquire its bucket lock");

    assert!(
        migration_permits < publication_lock,
        "catalog migration permits must be acquired before the table-bucket publication lock"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn table_commit_publication_forwards_lease_loss_to_storage_mutation_fence() {
    use crate::admin::storage_api::RUSTFS_META_BUCKET;
    use crate::table_catalog::test_support::RecordingLeaseClient;
    use crate::table_catalog::{TableCatalogLockGuard, TableCatalogObjectPaths, TableCommitPublication};
    use rustfs_lock::LockClient;

    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let commit_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    TableCommitPublication::begin_table_bucket(&commit_backend, "analytics")
        .await
        .unwrap();
    TableCommitPublication::prepare(&commit_backend, "analytics", "sales", "orders")
        .await
        .unwrap();
    let client = Arc::new(RecordingLeaseClient {
        inner: rustfs_lock::LocalClient::with_manager(Arc::new(rustfs_lock::GlobalLockManager::Enabled(Arc::new(
            rustfs_lock::FastObjectLockManager::new(),
        )))),
        acquired: std::sync::Mutex::new(None),
    });
    let lock = rustfs_lock::NamespaceLockWrapper::new(
        rustfs_lock::NamespaceLock::with_clients_and_quorum(
            "rest-publication-fence-probe".to_string(),
            vec![client.clone() as Arc<dyn LockClient>],
            1,
        ),
        rustfs_lock::ObjectKey::new(
            RUSTFS_META_BUCKET,
            TableCatalogObjectPaths::default().catalog_backup_global_fence_lock_path(),
        ),
        "rest-publication-migration".to_string(),
    );
    let guard = lock.get_read_lock(StdDuration::from_secs(5)).await.unwrap();
    // The guard exposes an aggregate ID; LocalClient owns the recorded response ID.
    let lock_id = client
        .acquired
        .lock()
        .unwrap()
        .clone()
        .expect("local migration lease has an ID");
    assert!(client.check_status(&lock_id).await.unwrap().is_some());
    {
        let mut publication = commit_backend.publication.lock();
        publication
            .guards
            .push(Arc::new(parking_lot::Mutex::new(TableCatalogLockGuard::test_namespace(guard))));
        publication.catalog_migration_read_permit = true;
    }
    let fence = TableCommitPublication::object_mutation_fence(&commit_backend)
        .expect("REST publication must forward its held guards to the storage fence");
    fence.ensure_held().unwrap();
    assert!(TableCommitPublication::holds_table_bucket(&commit_backend, "analytics"));
    assert!(TableCommitPublication::holds_table(&commit_backend, "analytics", "sales", "orders"));
    assert_eq!(TableCommitPublication::catalog_migration_read_permit_status(&commit_backend), Some(true));

    let object = "rest-publication-fence-probe.json";
    metadata_backend
        .seed_object(RUSTFS_META_BUCKET, object, b"before".to_vec())
        .await;
    let before = metadata_backend
        .read_object(RUSTFS_META_BUCKET, object)
        .await
        .unwrap()
        .unwrap();
    let pause = metadata_backend.pause_next_put(RUSTFS_META_BUCKET, object).await;
    let operation = metadata_backend.put_object_fenced(
        RUSTFS_META_BUCKET,
        object,
        b"after".to_vec(),
        crate::table_catalog::TableCatalogPutPrecondition::IfMatch(before.etag.clone().unwrap()),
        &fence,
    );
    let interfere = async {
        tokio::time::timeout(StdDuration::from_secs(5), pause.wait_started())
            .await
            .unwrap();
        assert!(client.force_release(&lock_id).await.unwrap());
        tokio::time::timeout(StdDuration::from_secs(15), async {
            while fence.ensure_held().is_ok() {
                tokio::time::sleep(StdDuration::from_millis(10)).await;
            }
        })
        .await
        .expect("REST publication fence observes migration lease loss during backend await");
        assert!(!TableCommitPublication::holds_table_bucket(&commit_backend, "analytics"));
        assert!(!TableCommitPublication::holds_table(&commit_backend, "analytics", "sales", "orders"));
        assert_eq!(TableCommitPublication::catalog_migration_read_permit_status(&commit_backend), Some(false));
        pause.release();
    };
    let (result, ()) = tokio::join!(operation, interfere);
    assert!(result.is_err());
    assert_eq!(metadata_backend.read_object(RUSTFS_META_BUCKET, object).await.unwrap(), Some(before));
}

#[test]
fn table_catalog_resource_builds_policy_object_scope() {
    let namespace = crate::table_catalog::Namespace::parse("analytics.daily_events").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");

    assert_eq!(TableCatalogResource::warehouse("warehouse-a").object_path(), None);
    assert_eq!(
        TableCatalogResource::namespace("warehouse-a", &namespace)
            .object_path()
            .as_deref(),
        Some("namespaces/analytics/daily_events")
    );
    assert_eq!(
        TableCatalogResource::table("warehouse-a", &namespace, table.as_str())
            .object_path()
            .as_deref(),
        Some("namespaces/analytics/daily_events/tables/events")
    );
}

fn operation_block<'a>(src: &'a str, handler: &str) -> &'a str {
    let marker = format!("impl Operation for {handler}");
    let block = src.split_once(&marker).expect("owned handler impl should exist").1;
    let end = block
        .find("\npub struct ")
        .or_else(|| block.find("\n#[cfg(test)]"))
        .unwrap_or(block.len());
    &block[..end]
}

fn table_catalog_handler_source() -> String {
    [
        include_str!("mod.rs"),
        include_str!("config.rs"),
        include_str!("credentials.rs"),
        include_str!("maintenance.rs"),
        include_str!("namespace.rs"),
        include_str!("refs.rs"),
        include_str!("routes.rs"),
        include_str!("table.rs"),
        include_str!("view.rs"),
    ]
    .join("\n")
}

fn function_block<'a>(src: &'a str, signature: &str) -> &'a str {
    let block = src.split_once(signature).expect("function should exist").1;
    let end = block
        .find("\nfn ")
        .or_else(|| block.find("\nasync fn "))
        .unwrap_or(block.len());
    &block[..end]
}

#[test]
fn rest_catalog_mvp_routes_use_implemented_handlers() {
    fn assert_operation<T: Operation>() {}

    let _: &EnableTableBucketHandler = &ENABLE_TABLE_BUCKET_HANDLER;
    let _: &GetTableBucketHandler = &GET_TABLE_BUCKET_HANDLER;
    let _: &CreateTableCatalogBackupHandler = &CREATE_TABLE_CATALOG_BACKUP_HANDLER;
    let _: &PrepareTableCatalogBackupObjectHandler = &PREPARE_TABLE_CATALOG_BACKUP_OBJECT_HANDLER;
    assert_operation::<PrepareTableCatalogBackupObjectHandler>();
    let _: &RestoreTableCatalogBackupHandler = &RESTORE_TABLE_CATALOG_BACKUP_HANDLER;
    let _: &RestListNamespacesHandler = &LIST_NAMESPACES_HANDLER;
    let _: &RestCreateNamespaceHandler = &CREATE_NAMESPACE_HANDLER;
    let _: &RestGetNamespaceHandler = &GET_NAMESPACE_HANDLER;
    let _: &RestNamespaceExistsHandler = &NAMESPACE_EXISTS_HANDLER;
    let _: &RestUpdateNamespacePropertiesHandler = &UPDATE_NAMESPACE_PROPERTIES_HANDLER;
    let _: &RestDropNamespaceHandler = &DROP_NAMESPACE_HANDLER;
    let _: &RestListTablesHandler = &LIST_TABLES_HANDLER;
    let _: &RestCreateTableHandler = &CREATE_TABLE_HANDLER;
    let _: &RestRegisterTableHandler = &REGISTER_TABLE_HANDLER;
    let _: &RestListViewsHandler = &LIST_VIEWS_HANDLER;
    let _: &RestCreateViewHandler = &CREATE_VIEW_HANDLER;
    let _: &RestLoadTableHandler = &LOAD_TABLE_HANDLER;
    let _: &RestTableExistsHandler = &TABLE_EXISTS_HANDLER;
    let _: &RestLoadCredentialsHandler = &LOAD_CREDENTIALS_HANDLER;
    let _: &RestCommitTableHandler = &COMMIT_TABLE_HANDLER;
    let _: &RestDropTableHandler = &DROP_TABLE_HANDLER;
    let _: &RestRenameTableHandler = &RENAME_TABLE_HANDLER;
    let _: &RestLoadViewHandler = &LOAD_VIEW_HANDLER;
    let _: &RestReplaceViewHandler = &REPLACE_VIEW_HANDLER;
    let _: &RestDropViewHandler = &DROP_VIEW_HANDLER;
    let _: &ListTableRefsHandler = &LIST_TABLE_REFS_HANDLER;
    let _: &GetTableMetadataLocationHandler = &GET_TABLE_METADATA_LOCATION_HANDLER;
    let _: &UpdateTableMetadataLocationHandler = &UPDATE_TABLE_METADATA_LOCATION_HANDLER;
    let _: &RestTableMetadataMaintenanceHandler = &TABLE_METADATA_MAINTENANCE_HANDLER;
    let _: &GetTableMaintenanceConfigHandler = &GET_TABLE_MAINTENANCE_CONFIG_HANDLER;
    let _: &PutTableMaintenanceConfigHandler = &PUT_TABLE_MAINTENANCE_CONFIG_HANDLER;
    let _: &GetTableMaintenanceJobHandler = &GET_TABLE_MAINTENANCE_JOB_HANDLER;
    let _: &GetTableMaintenanceSchedulerHandler = &GET_TABLE_MAINTENANCE_SCHEDULER_HANDLER;
    let _: &RunTableMaintenanceSchedulerHandler = &RUN_TABLE_MAINTENANCE_SCHEDULER_HANDLER;
    let _: &TableMaintenanceQuarantineHandler = &TABLE_MAINTENANCE_QUARANTINE_HANDLER;
    let _: &ExportTableCatalogHandler = &EXPORT_TABLE_CATALOG_HANDLER;
    let _: &ImportTableCatalogHandler = &IMPORT_TABLE_CATALOG_HANDLER;
    let _: &ExternalCatalogBridgeHandler = &EXTERNAL_CATALOG_BRIDGE_HANDLER;
    let _: &PutExternalCatalogBridgeHandler = &PUT_EXTERNAL_CATALOG_BRIDGE_HANDLER;
    let _: &SyncExternalCatalogBridgeHandler = &SYNC_EXTERNAL_CATALOG_BRIDGE_HANDLER;
    let _: &GetTableCatalogDiagnosticsHandler = &GET_TABLE_CATALOG_DIAGNOSTICS_HANDLER;
    let _: &RecoverTableCatalogHandler = &RECOVER_TABLE_CATALOG_HANDLER;
    let _: &RollbackTableCatalogHandler = &ROLLBACK_TABLE_CATALOG_HANDLER;

    assert_operation::<EnableTableBucketHandler>();
    assert_operation::<DisableTableBucketHandler>();
    assert_operation::<GetTableBucketHandler>();
    assert_operation::<RestListNamespacesHandler>();
    assert_operation::<RestCreateNamespaceHandler>();
    assert_operation::<RestGetNamespaceHandler>();
    assert_operation::<RestNamespaceExistsHandler>();
    assert_operation::<RestUpdateNamespacePropertiesHandler>();
    assert_operation::<RestDropNamespaceHandler>();
    assert_operation::<RestListTablesHandler>();
    assert_operation::<RestCreateTableHandler>();
    assert_operation::<RestRegisterTableHandler>();
    assert_operation::<RestListViewsHandler>();
    assert_operation::<RestCreateViewHandler>();
    assert_operation::<RestLoadTableHandler>();
    assert_operation::<RestTableExistsHandler>();
    assert_operation::<RestLoadCredentialsHandler>();
    assert_operation::<RestCommitTableHandler>();
    assert_operation::<RestDropTableHandler>();
    assert_operation::<RestRenameTableHandler>();
    assert_operation::<RestLoadViewHandler>();
    assert_operation::<RestReplaceViewHandler>();
    assert_operation::<RestDropViewHandler>();
    assert_operation::<ListTableRefsHandler>();
    assert_operation::<PutTableRefHandler>();
    assert_operation::<DeleteTableRefHandler>();
    assert_operation::<GetTableMetadataLocationHandler>();
    assert_operation::<UpdateTableMetadataLocationHandler>();
    assert_operation::<RestTableMetadataMaintenanceHandler>();
    assert_operation::<GetTableMaintenanceConfigHandler>();
    assert_operation::<PutTableMaintenanceConfigHandler>();
    assert_operation::<GetTableMaintenanceJobHandler>();
    assert_operation::<GetTableMaintenanceSchedulerHandler>();
    assert_operation::<RunTableMaintenanceSchedulerHandler>();
    assert_operation::<RunTableMaintenanceWorkerHandler>();
    assert_operation::<HeartbeatTableMaintenanceJobHandler>();
    assert_operation::<TableMaintenanceQuarantineHandler>();
    assert_operation::<ExportTableCatalogHandler>();
    assert_operation::<ImportTableCatalogHandler>();
    assert_operation::<ExternalCatalogBridgeHandler>();
    assert_operation::<PutExternalCatalogBridgeHandler>();
    assert_operation::<SyncExternalCatalogBridgeHandler>();
    assert_operation::<GetTableCatalogDiagnosticsHandler>();
    assert_operation::<RecoverTableCatalogHandler>();
    assert_operation::<RollbackTableCatalogHandler>();
}

#[test]
fn table_metadata_maintenance_request_uses_conservative_defaults() {
    let request: TableMetadataMaintenanceRequest =
        serde_json::from_value(serde_json::json!({})).expect("default maintenance request should parse");

    assert_eq!(request.retain_recent_metadata_files, 0);
    assert!(!request.delete);
    assert!(request.snapshot_expiration.is_none());
    assert!(!request.commit_snapshot_expiration);
    assert!(request.compaction.is_none());
    assert!(!request.commit_compaction);
}

#[test]
fn table_metadata_maintenance_request_accepts_delete_mode() {
    let request: TableMetadataMaintenanceRequest = serde_json::from_value(serde_json::json!({
        "retain-recent-metadata-files": 2,
        "delete": true
    }))
    .expect("metadata maintenance request should parse");

    assert_eq!(request.retain_recent_metadata_files, 2);
    assert!(request.delete);
    assert!(request.snapshot_expiration.is_none());
    assert!(!request.commit_snapshot_expiration);
    assert!(request.compaction.is_none());
    assert!(!request.commit_compaction);
}

#[test]
fn table_metadata_maintenance_request_accepts_snapshot_and_compaction_plans() {
    let request: TableMetadataMaintenanceRequest = serde_json::from_value(serde_json::json!({
        "commit-snapshot-expiration": true,
        "snapshot-expiration": {
            "min-snapshots-to-keep": 2,
            "max-snapshot-age-ms": 3600000
        },
        "commit-compaction": true,
        "compaction": {
            "target-file-size-bytes": 536870912,
            "small-file-threshold-bytes": 67108864,
            "min-input-files": 5,
            "max-rewrite-bytes-per-job": 10737418240u64
        }
    }))
    .expect("metadata maintenance request should parse maintenance planning config");

    let snapshot_expiration = request
        .snapshot_expiration
        .expect("snapshot expiration config should be present");
    assert_eq!(snapshot_expiration.min_snapshots_to_keep, 2);
    assert_eq!(snapshot_expiration.max_snapshot_age_ms, 3_600_000);
    assert!(request.commit_snapshot_expiration);
    assert!(request.commit_compaction);
    let compaction = request.compaction.expect("compaction config should be present");
    assert_eq!(compaction.target_file_size_bytes, 536_870_912);
    assert_eq!(compaction.small_file_threshold_bytes, 67_108_864);
    assert_eq!(compaction.min_input_files, 5);
    assert_eq!(compaction.max_rewrite_bytes_per_job, 10_737_418_240);
}

#[test]
fn table_maintenance_scheduler_run_request_uses_stable_default_scheduler_id() {
    let request: TableMaintenanceSchedulerRunRequest =
        serde_json::from_value(serde_json::json!({})).expect("scheduler run request should parse");

    assert_eq!(request.scheduler_id(), "rustfs-maintenance-scheduler");
}

#[tokio::test]
async fn table_maintenance_scheduler_run_request_empty_body_uses_default_scheduler_id() {
    let request: TableMaintenanceSchedulerRunRequest = read_json_body_or_default(Body::empty())
        .await
        .expect("bodyless scheduler run should use the default scheduler id");

    assert_eq!(request.scheduler_id(), "rustfs-maintenance-scheduler");
}

#[test]
fn table_maintenance_scheduler_run_request_accepts_scheduler_id() {
    let request: TableMaintenanceSchedulerRunRequest = serde_json::from_value(serde_json::json!({
        "scheduler-id": "scheduler-a"
    }))
    .expect("scheduler run request should parse scheduler id");

    assert_eq!(request.scheduler_id(), "scheduler-a");
}

#[test]
fn table_maintenance_worker_run_request_uses_stable_default_worker_id() {
    let request: TableMaintenanceWorkerRunRequest =
        serde_json::from_value(serde_json::json!({})).expect("worker run request should parse");

    assert_eq!(request.worker_id(), "rustfs-maintenance-worker");
    assert!(request.condition().expect("legacy request").is_none());
}

#[test]
fn table_maintenance_worker_run_request_accepts_worker_id() {
    let request: TableMaintenanceWorkerRunRequest = serde_json::from_value(serde_json::json!({
        "worker-id": "worker-a"
    }))
    .expect("worker run request should parse worker id");

    assert_eq!(request.worker_id(), "worker-a");
    assert!(request.condition().expect("legacy request").is_none());
}

#[test]
fn table_maintenance_worker_condition_accepts_paired_fields() {
    for attempt in [0, 1, u16::MAX] {
        let request: TableMaintenanceWorkerRunRequest = serde_json::from_value(serde_json::json!({
            "expected-job-id": "job-a", "expected-attempt": attempt
        }))
        .expect("paired condition parses");
        let condition = request
            .condition()
            .expect("valid condition")
            .expect("condition remains present");
        assert_eq!(condition.expected_job_id, "job-a");
        assert_eq!(condition.expected_attempt, attempt);
    }
}

#[test]
fn table_maintenance_worker_condition_rejects_incomplete_or_empty_fields() {
    for value in [
        serde_json::json!({"expected-job-id":"job-a"}),
        serde_json::json!({"expected-attempt":0}),
        serde_json::json!({"expected-job-id":"", "expected-attempt":0}),
        serde_json::json!({"expected-job-id":"  ", "expected-attempt":0}),
        serde_json::json!({"worker-id":"  ", "expected-job-id":"job-a", "expected-attempt":0}),
    ] {
        let request: TableMaintenanceWorkerRunRequest = serde_json::from_value(value).expect("well-typed request");
        let err = request
            .condition()
            .expect_err("partial or empty condition must not run unconditionally");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
    }
}

#[test]
fn table_maintenance_worker_condition_rejects_null_malformed_duplicate_and_unknown_fields() {
    for body in [
        r#"{"expected-job-id":null,"expected-attempt":null}"#,
        r#"{"expected-job-id":null}"#,
        r#"{"expected-attempt":null}"#,
        r#"{"expected-job-id":"job-a","expected-attempt":-1}"#,
        r#"{"expected-job-id":"job-a","expected-attempt":65536}"#,
        r#"{"expected-job-id":"job-a","expected-attempt":0.5}"#,
        r#"{"expected-job-id":"job-a","expected-attempt":"0"}"#,
        r#"{"expected-job-id":"job-a","expected-attempt":false}"#,
        r#"{"expected-job-id":1,"expected-attempt":0}"#,
        r#"{"expected-job-id":"job-a","expected-job-id":"job-b","expected-attempt":0}"#,
        r#"{"expected-job-id":"job-a","expected-attempt":0,"expected-attempt":1}"#,
        r#"{"expected-job-id":"job-a","expected-attempt":0,"force":true}"#,
    ] {
        assert!(serde_json::from_str::<TableMaintenanceWorkerRunRequest>(body).is_err(), "{body}");
    }
}

struct BackupTransferHandlerFixture {
    context: Arc<AppContext>,
    lock_manager: Arc<rustfs_lock::GlobalLockManager>,
    backend: crate::table_catalog::EcStoreTableCatalogObjectBackend<ECStore>,
    catalog: crate::table_catalog::EcStoreTableCatalogStore<ECStore>,
    bucket: String,
    root: rustfs_credentials::Credentials,
    _data_root: tempfile::TempDir,
}

struct BackupPreparationSourceArtifact {
    backup_id: String,
    artifact: Vec<u8>,
    object: String,
    data: Vec<u8>,
    sha256: String,
}

fn backup_object_prepare_body(backup_id: &str, object: &str, data: &[u8]) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "backup-id": backup_id,
        "object": object,
        "data-base64": base64_simd::STANDARD.encode_to_string(data),
    }))
    .expect("object preparation request JSON")
}

impl BackupTransferHandlerFixture {
    async fn create_preparation_source(&self) -> BackupPreparationSourceArtifact {
        self.catalog
            .put_table_bucket(table_bucket_entry_from_metadata_marker(&self.bucket))
            .await
            .unwrap();
        let namespace = crate::table_catalog::Namespace::parse("sales").unwrap();
        create_namespace_response(
            &self.catalog,
            &self.bucket,
            CreateNamespaceRequest {
                namespace: vec!["sales".to_string()],
                properties: BTreeMap::new(),
            },
            true,
        )
        .await
        .unwrap();
        let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
            "name": "orders",
            "schema": {
                "type": "struct", "schema-id": 0,
                "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
            }
        }))
        .unwrap();
        create_table_response(
            &self.catalog,
            &TableCommitObjectBackend::trusted(self.backend.clone()),
            &self.bucket,
            &namespace,
            request,
            true,
        )
        .await
        .expect("Catalog create must publish the source metadata through its normal control-plane boundary");
        let table = self
            .catalog
            .load_table(&self.bucket, "sales", "orders")
            .await
            .unwrap()
            .unwrap();
        let backup = self.catalog.create_catalog_backup(&self.bucket, None).await.unwrap();
        let artifact = self
            .backend
            .read_object(crate::admin::storage_api::RUSTFS_META_BUCKET, &backup.backup_path)
            .await
            .unwrap()
            .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&artifact.data).unwrap();
        assert_eq!(value["version"], 2);
        let reference = value["references"]
            .as_array()
            .unwrap()
            .iter()
            .find(|reference| reference["bucket"] == self.bucket && reference["object"] == table.metadata_location)
            .expect("source v2 backup must inventory its current metadata");
        assert_eq!(reference["kind"], "TABLE_METADATA");
        let payload = self
            .backend
            .read_object(&self.bucket, &table.metadata_location)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reference["size_bytes"].as_u64(), Some(u64::try_from(payload.data.len()).unwrap()));
        BackupPreparationSourceArtifact {
            backup_id: backup.backup_id,
            artifact: artifact.data,
            object: table.metadata_location,
            data: payload.data,
            sha256: reference["sha256"].as_str().unwrap().to_string(),
        }
    }

    async fn new(bucket: &str) -> Self {
        let (data_root, _disk_paths, object_store, instance_ctx) =
            crate::app::gating_test_env::isolated_multi_pool_ecstore_with_context().await;
        object_store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("transfer bucket should be created");
        enable_table_bucket_marker(&object_store, bucket)
            .await
            .expect("transfer bucket marker should be enabled");
        rustfs_iam::store::object::ObjectStore::new(object_store.clone())
            .save_iam_config(
                serde_json::json!({"version": 1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .expect("transfer request IAM format");
        let iam = rustfs_iam::build_iam_sys(object_store.clone())
            .await
            .expect("transfer request IAM");
        for (access_key, secret_key) in [
            ("backup-transfer-reader", "backup-transfer-reader-secret"),
            ("backup-transfer-operator", "backup-transfer-operator-secret"),
        ] {
            iam.create_user(
                access_key,
                &AddOrUpdateUserReq {
                    secret_key: secret_key.to_string(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("transfer request user");
        }
        iam.set_policy(
            "backup-transfer-policy",
            Policy::parse_config(
                &serde_json::to_vec(&serde_json::json!({
                    "Version": "2012-10-17",
                    "Statement": [{
                        "Effect": "Allow",
                        "Action": "admin:MigrateTableCatalog",
                        "Resource": format!("arn:aws:s3:::{bucket}")
                    }]
                }))
                .expect("transfer policy JSON"),
            )
            .expect("transfer policy"),
        )
        .await
        .expect("transfer policy should be stored");
        iam.policy_db_set("backup-transfer-operator", UserType::Reg, false, "backup-transfer-policy")
            .await
            .expect("transfer policy should be warehouse-scoped");

        let _ = rustfs_credentials::init_global_action_credentials(
            Some("backup-transfer-root".to_string()),
            Some("backup-transfer-root-secret".to_string()),
        );
        let mut root = rustfs_credentials::get_global_action_cred().expect("transfer test root signer");
        root.status = "on".to_string();
        let context = Arc::new(AppContext::new(
            object_store.clone(),
            Arc::new(RequestIam { handle: iam }),
            Arc::new(RequestKms),
        ));
        assert!(context.publish_action_credentials(root.clone()));
        let backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new(object_store);
        let catalog = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
            backend.clone(),
            crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
        );
        Self {
            _data_root: data_root,
            context,
            lock_manager: instance_ctx.lock_manager(),
            backend,
            catalog,
            bucket: bucket.to_string(),
            root,
        }
    }

    /// A transfer request against `bucket` presented as `access_key`.
    fn request_builder(
        &self,
        prefix: &str,
        bucket: &str,
        operation: &str,
        data: Vec<u8>,
        (access_key, secret_key): (&str, &str),
    ) -> TestRequest {
        table_catalog_request_builder(
            self.context.clone(),
            Some((access_key, secret_key)),
            Method::POST,
            &format!("{prefix}/{bucket}/catalog/backup/{operation}"),
        )
        .body(Body::from(data))
    }

    fn root_credentials(&self) -> (&str, &str) {
        (&self.root.access_key, &self.root.secret_key)
    }

    fn request(&self, prefix: &str, operation: &str, data: Vec<u8>) -> AdminRequest {
        self.request_builder(prefix, &self.bucket, operation, data, self.root_credentials())
            .build()
    }

    fn operator_request(&self, prefix: &str, operation: &str, data: Vec<u8>) -> AdminRequest {
        self.request_builder(prefix, &self.bucket, operation, data, BACKUP_TRANSFER_OPERATOR)
            .build()
    }

    async fn inventory(&self) -> BTreeMap<(String, String), (Vec<u8>, Option<String>)> {
        let mut objects = BTreeMap::new();
        for bucket in [crate::admin::storage_api::RUSTFS_META_BUCKET, self.bucket.as_str()] {
            for path in self
                .backend
                .list_objects(bucket, "")
                .await
                .expect("transfer inventory should list")
            {
                let object = self
                    .backend
                    .read_object(bucket, &path)
                    .await
                    .expect("transfer inventory object should read")
                    .expect("listed transfer object should exist");
                objects.insert((bucket.to_string(), path), (object.data, object.etag));
            }
        }
        objects
    }
}

const BACKUP_TRANSFER_OPERATOR: (&str, &str) = ("backup-transfer-operator", "backup-transfer-operator-secret");
const BACKUP_TRANSFER_READER: (&str, &str) = ("backup-transfer-reader", "backup-transfer-reader-secret");

/// Asserts the transfer response is a private JSON `200` and returns its body.
async fn private_backup_transfer_body(response: AdminResponse) -> Bytes {
    let (status, headers, body) = response_parts(response).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get(CONTENT_TYPE), Some(&HeaderValue::from_static(JSON_CONTENT_TYPE)));
    assert_eq!(
        headers.get(http::header::CACHE_CONTROL),
        Some(&HeaderValue::from_static("no-store, private"))
    );
    assert_eq!(headers.get(http::header::PRAGMA), Some(&HeaderValue::from_static("no-cache")));
    assert_eq!(headers.get(http::header::EXPIRES), Some(&HeaderValue::from_static("0")));
    body
}

#[test]
fn catalog_backup_export_request_is_strict() {
    let request: CatalogBackupExportRequest = serde_json::from_str(r#"{"backup-id":"backup-a"}"#).expect("export request");
    assert_eq!(request.backup_id, "backup-a");
    for body in [
        r#"{}"#,
        r#"{"backup-id":false}"#,
        r#"{"backup-id":"backup-a","backup-id":"backup-b"}"#,
        r#"{"backup-id":"backup-a","metadata-location":"arbitrary-object"}"#,
        r#"{"backupId":"backup-a"}"#,
    ] {
        assert!(serde_json::from_str::<CatalogBackupExportRequest>(body).is_err(), "{body}");
    }
}

#[tokio::test]
#[serial_test::serial]
async fn catalog_backup_transfer_handlers_preserve_artifact_bytes_and_do_not_publish_catalogs() {
    temp_env::async_with_vars(
        [(
            crate::table_catalog::ENV_TABLE_CATALOG_BACKING,
            Some(crate::table_catalog::TABLE_CATALOG_BACKING_OBJECT),
        )],
        async {
            let bucket = format!("backup-transfer-{}", Uuid::new_v4().simple());
            let source = BackupTransferHandlerFixture::new(&bucket).await;
            source
                .catalog
                .put_table_bucket(table_bucket_entry_from_metadata_marker(&bucket))
                .await
                .expect("source catalog should exist before capture");
            let backup = source
                .catalog
                .create_catalog_backup(&bucket, None)
                .await
                .expect("source backup");
            let artifact = source
                .backend
                .read_object(crate::admin::storage_api::RUSTFS_META_BUCKET, &backup.backup_path)
                .await
                .expect("read saved artifact")
                .expect("saved artifact");
            let export_body = serde_json::to_vec(&serde_json::json!({"backup-id": backup.backup_id})).unwrap();
            let source_before = source.inventory().await;
            for prefix in [TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX] {
                let exported = call_catalog_backup_export_handler(source.operator_request(prefix, "export", export_body.clone()))
                    .await
                    .expect("warehouse-authorized operator can export");
                let exported = private_backup_transfer_body(exported).await;
                assert_eq!(exported.as_ref(), artifact.data.as_slice());
                assert_eq!(source.inventory().await, source_before, "export modified the saved artifact or catalog");
            }

            let target = BackupTransferHandlerFixture::new(&bucket).await;
            let target_before = target.inventory().await;
            assert!(
                target
                    .catalog
                    .get_table_bucket(&bucket)
                    .await
                    .expect("target catalog lookup")
                    .is_none()
            );
            for prefix in [TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX] {
                for operation in ["export", "import"] {
                    let data = if operation == "export" {
                        export_body.clone()
                    } else {
                        artifact.data.clone()
                    };
                    let request = target
                        .request_builder(prefix, &target.bucket, operation, data, BACKUP_TRANSFER_READER)
                        .build();
                    let error = if operation == "export" {
                        call_catalog_backup_export_handler(request).await
                    } else {
                        call_catalog_backup_import_handler(request).await
                    }
                    .expect_err("a reader without migrate permission cannot transfer an artifact");
                    assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
                    assert_eq!(target.inventory().await, target_before, "permission denial modified target objects");
                }
            }

            let imported = call_catalog_backup_import_handler(target.operator_request(
                TABLE_CATALOG_PREFIX,
                "import",
                artifact.data.clone(),
            ))
            .await
            .expect("import should only save the candidate artifact");
            let imported: serde_json::Value = serde_json::from_slice(&private_backup_transfer_body(imported).await).unwrap();
            assert_eq!(imported["status"], "CREATED");
            assert_eq!(imported["backup_id"], backup.backup_id);
            assert_eq!(imported["created_at"], backup.created_at);
            let mut after_import = target.inventory().await;
            let saved = after_import
                .remove(&(crate::admin::storage_api::RUSTFS_META_BUCKET.to_string(), backup.backup_path.clone()))
                .expect("only the artifact path should have been added");
            assert_eq!(saved.0, artifact.data);
            assert!(saved.1.is_some());
            assert_eq!(after_import, target_before, "import published catalog, metadata, or recovery objects");
            assert!(
                target
                    .catalog
                    .get_table_bucket(&bucket)
                    .await
                    .expect("target remains unpublished")
                    .is_none()
            );

            let target_after = target.inventory().await;
            for prefix in [TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX] {
                let repeated =
                    call_catalog_backup_import_handler(target.operator_request(prefix, "import", artifact.data.clone()))
                        .await
                        .expect("identical import should be idempotent");
                let mut repeated: serde_json::Value =
                    serde_json::from_slice(&private_backup_transfer_body(repeated).await).unwrap();
                assert_eq!(repeated["status"], "ALREADY_PRESENT");
                repeated["status"] = imported["status"].clone();
                assert_eq!(repeated, imported, "retry changed the saved timestamp or report");
                let exported = call_catalog_backup_export_handler(target.operator_request(prefix, "export", export_body.clone()))
                    .await
                    .expect("a saved candidate is exportable before restore");
                let exported = private_backup_transfer_body(exported).await;
                assert_eq!(exported.as_ref(), artifact.data.as_slice());
                assert_eq!(target.inventory().await, target_after, "retry or export rewrote object bytes or ETags");
            }

            let foreign_bucket = format!("foreign-transfer-{}", Uuid::new_v4().simple());
            let target_store = target.context.object_store();
            target_store
                .make_bucket(&foreign_bucket, &MakeBucketOptions::default())
                .await
                .unwrap();
            enable_table_bucket_marker(&target_store, &foreign_bucket).await.unwrap();
            let before = target.inventory().await;
            for operation in ["export", "import"] {
                let data = if operation == "export" {
                    export_body.clone()
                } else {
                    artifact.data.clone()
                };
                let request = target
                    .request_builder(TABLE_CATALOG_PREFIX, &foreign_bucket, operation, data, BACKUP_TRANSFER_OPERATOR)
                    .build();
                let error = if operation == "export" {
                    call_catalog_backup_export_handler(request).await
                } else {
                    call_catalog_backup_import_handler(request).await
                }
                .expect_err("warehouse-scoped permission cannot transfer another warehouse");
                assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
                assert_eq!(target.inventory().await, before);
            }
        },
    )
    .await;
}

#[tokio::test]
#[serial_test::serial]
async fn catalog_backup_transfer_handlers_reject_invalid_bodies_and_disabled_buckets_without_writes() {
    temp_env::async_with_vars(
        [(
            crate::table_catalog::ENV_TABLE_CATALOG_BACKING,
            Some(crate::table_catalog::TABLE_CATALOG_BACKING_OBJECT),
        )],
        async {
            let bucket = format!("backup-import-limits-{}", Uuid::new_v4().simple());
            let fixture = BackupTransferHandlerFixture::new(&bucket).await;
            fixture
                .catalog
                .put_table_bucket(table_bucket_entry_from_metadata_marker(&bucket))
                .await
                .expect("source catalog for validation fixture");
            let backup = fixture
                .catalog
                .create_catalog_backup(&bucket, None)
                .await
                .expect("validation artifact");
            let stored = fixture
                .backend
                .read_object(crate::admin::storage_api::RUSTFS_META_BUCKET, &backup.backup_path)
                .await
                .unwrap()
                .unwrap();
            let before = fixture.inventory().await;
            for modification in ["malformed", "unknown-field", "foreign-warehouse", "identity"] {
                let data = if modification == "malformed" {
                    b"not-json".to_vec()
                } else {
                    let mut candidate: serde_json::Value = serde_json::from_slice(&stored.data).unwrap();
                    match modification {
                        "unknown-field" => candidate["allow-replace"] = serde_json::Value::Bool(true),
                        "foreign-warehouse" => candidate["table_bucket"] = serde_json::json!("unrelated-warehouse"),
                        "identity" => candidate["backup_id"] = serde_json::json!("wrong-backup-identity"),
                        _ => unreachable!(),
                    }
                    serde_json::to_vec(&candidate).unwrap()
                };
                let error = call_catalog_backup_import_handler(fixture.request(TABLE_CATALOG_PREFIX, "import", data))
                    .await
                    .expect_err("invalid artifact must not enter persistent storage");
                assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST), "{modification}");
                assert_eq!(fixture.inventory().await, before, "invalid {modification} mutated persistent state");
            }

            let error = call_catalog_backup_export_handler(fixture.request(
                TABLE_CATALOG_PREFIX,
                "export",
                serde_json::to_vec(&serde_json::json!({"backup-id": backup.backup_id, "unknown": true})).unwrap(),
            ))
            .await
            .expect_err("export JSON must reject unknown fields");
            assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
            assert_eq!(fixture.inventory().await, before);

            let error = call_catalog_backup_import_handler(fixture.request(
                TABLE_CATALOG_PREFIX,
                "import",
                vec![b' '; CATALOG_BACKUP_IMPORT_BODY_MAX_SIZE + 1],
            ))
            .await
            .expect_err("import body limit must apply before artifact decoding or persistence");
            assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
            assert_eq!(fixture.inventory().await, before);

            let disabled_bucket = format!("backup-disabled-{}", Uuid::new_v4().simple());
            fixture
                .context
                .object_store()
                .make_bucket(&disabled_bucket, &MakeBucketOptions::default())
                .await
                .unwrap();
            let before = fixture.inventory().await;
            for operation in ["export", "import"] {
                let data = if operation == "export" {
                    serde_json::to_vec(&serde_json::json!({"backup-id": backup.backup_id})).unwrap()
                } else {
                    stored.data.clone()
                };
                let request = fixture
                    .request_builder(TABLE_CATALOG_PREFIX, &disabled_bucket, operation, data, fixture.root_credentials())
                    .build();
                let error = if operation == "export" {
                    call_catalog_backup_export_handler(request).await
                } else {
                    call_catalog_backup_import_handler(request).await
                }
                .expect_err("a bucket without the table marker must reject artifact transfer");
                assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
                assert!(error.message().unwrap_or_default().contains("not table-enabled"));
                assert_eq!(fixture.inventory().await, before);
            }
        },
    )
    .await;
}

#[tokio::test]
async fn catalog_backup_transfer_handlers_authenticate_before_store_access() {
    for prefix in [TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX] {
        for operation in ["export", "import"] {
            let request = TestRequest::new(Method::POST, format!("{prefix}/warehouse/catalog/backup/{operation}"))
                .body(Body::from(b"not-an-artifact".to_vec()))
                .build();
            let error = if operation == "export" {
                call_catalog_backup_export_handler(request).await
            } else {
                call_catalog_backup_import_handler(request).await
            }
            .expect_err("transfer must authenticate before resolving its object store or body");
            assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
            assert!(error.message().unwrap_or_default().contains("authentication required"));
        }
    }
}

#[test]
fn catalog_backup_object_prepare_request_is_strict() {
    let request: CatalogBackupObjectPrepareRequest =
        serde_json::from_str(r#"{"backup-id":"backup-a","object":"tables/table-id/data/part.parquet","data-base64":"Zg=="}"#)
            .unwrap();
    assert_eq!(request.backup_id, "backup-a");
    assert_eq!(request.object, "tables/table-id/data/part.parquet");
    assert_eq!(request.data_base64, "Zg==");
    for invalid in [
        r#"{}"#,
        r#"{"backup-id":"a","object":"object"}"#,
        r#"{"backup-id":"a","data-base64":"Zg=="}"#,
        r#"{"object":"object","data-base64":"Zg=="}"#,
        r#"{"backupId":"a","object":"object","data-base64":"Zg=="}"#,
        r#"{"backup-id":"a","object":"object","dataBase64":"Zg=="}"#,
        r#"{"backup-id":"a","object":"object","data-base64":"Zg==","unknown":true}"#,
        r#"{"backup-id":"a","backup-id":"b","object":"object","data-base64":"Zg=="}"#,
        r#"{"backup-id":"a","object":"object","object":"other","data-base64":"Zg=="}"#,
        r#"{"backup-id":"a","object":"object","data-base64":"Zg==","data-base64":"Zg=="}"#,
        r#"{"backup-id":null,"object":"object","data-base64":"Zg=="}"#,
        r#"{"backup-id":"a","object":null,"data-base64":"Zg=="}"#,
        r#"{"backup-id":"a","object":"object","data-base64":null}"#,
        r#"{"backup-id":"a","object":"object","data-base64":42}"#,
        r#"[]"#,
    ] {
        assert!(
            serde_json::from_str::<CatalogBackupObjectPrepareRequest>(invalid).is_err(),
            "accepted {invalid}"
        );
    }
}

#[tokio::test]
async fn catalog_backup_prepare_handler_authenticates_before_store_or_body_access() {
    for prefix in [TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX] {
        let request = TestRequest::new(Method::POST, format!("{prefix}/warehouse/catalog/backup/prepare"))
            .body(Body::from(b"not-json".to_vec()))
            .build();
        let error = call_catalog_backup_prepare_handler(request)
            .await
            .expect_err("preparation must authenticate first");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert!(error.message().unwrap_or_default().contains("authentication required"));
    }
}

#[tokio::test]
#[serial_test::serial]
async fn catalog_backup_prepare_handler_uses_isolated_targets_without_catalog_publication() {
    temp_env::async_with_vars(
        [(
            crate::table_catalog::ENV_TABLE_CATALOG_BACKING,
            Some(crate::table_catalog::TABLE_CATALOG_BACKING_OBJECT),
        )],
        async {
            let bucket = format!("backup-prepare-{}", Uuid::new_v4().simple());
            let source = BackupTransferHandlerFixture::new(&bucket).await;
            let backup = source.create_preparation_source().await;
            let source_before = source.inventory().await;
            let target = BackupTransferHandlerFixture::new(&bucket).await;
            assert!(target.catalog.get_table_bucket(&bucket).await.unwrap().is_none());
            let imported = call_catalog_backup_import_handler(target.operator_request(
                TABLE_CATALOG_PREFIX,
                "import",
                backup.artifact.clone(),
            ))
            .await
            .expect("target must accept the candidate artifact before object preparation");
            private_backup_transfer_body(imported).await;
            let request_body = backup_object_prepare_body(&backup.backup_id, &backup.object, &backup.data);
            let before = target.inventory().await;
            for prefix in [TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX] {
                let request = target
                    .request_builder(prefix, &target.bucket, "prepare", request_body.clone(), BACKUP_TRANSFER_READER)
                    .build();
                let error = call_catalog_backup_prepare_handler(request)
                    .await
                    .expect_err("reader cannot prepare backup objects");
                assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
                assert_eq!(target.inventory().await, before);
            }
            let prepared = call_catalog_backup_prepare_handler(target.operator_request(
                TABLE_CATALOG_PREFIX,
                "prepare",
                request_body.clone(),
            ))
            .await
            .expect("warehouse-authorized operator can prepare the exact source payload");
            let prepared: serde_json::Value = serde_json::from_slice(&private_backup_transfer_body(prepared).await).unwrap();
            assert_eq!(prepared["status"], "PREPARED");
            assert_eq!(prepared["table_bucket"], bucket);
            assert_eq!(prepared["backup_id"], backup.backup_id);
            assert_eq!(prepared["object"], backup.object);
            assert_eq!(prepared["sha256"], backup.sha256);
            assert_eq!(prepared["size_bytes"].as_u64(), Some(u64::try_from(backup.data.len()).unwrap()));
            let mut after = target.inventory().await;
            let stored = after
                .remove(&(bucket.clone(), backup.object.clone()))
                .expect("preparation must add only the referenced payload");
            assert_eq!(stored.0, backup.data);
            assert!(stored.1.is_some());
            assert_eq!(prepared["etag"].as_str(), stored.1.as_deref());
            assert_eq!(after, before, "preparation published catalog, intent, or other objects");
            assert!(target.catalog.get_table_bucket(&bucket).await.unwrap().is_none());
            let prepared_versions = target.inventory().await;
            for prefix in [TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX] {
                let repeated =
                    call_catalog_backup_prepare_handler(target.operator_request(prefix, "prepare", request_body.clone()))
                        .await
                        .expect("exact preparation retries must remain idempotent");
                let mut repeated: serde_json::Value =
                    serde_json::from_slice(&private_backup_transfer_body(repeated).await).unwrap();
                assert_eq!(repeated["status"], "ALREADY_PRESENT");
                repeated["status"] = prepared["status"].clone();
                assert_eq!(repeated, prepared);
                assert_eq!(target.inventory().await, prepared_versions, "retry changed bytes or ETags");
            }
            let mut changed = backup.data.clone();
            changed.push(b' ');
            let error = call_catalog_backup_prepare_handler(target.operator_request(
                TABLE_CATALOG_PREFIX,
                "prepare",
                backup_object_prepare_body(&backup.backup_id, &backup.object, &changed),
            ))
            .await
            .expect_err("a changed body cannot overwrite prepared bytes");
            assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
            assert_eq!(target.inventory().await, prepared_versions);
            let error = call_catalog_backup_prepare_handler(target.operator_request(
                TABLE_CATALOG_COMPAT_PREFIX,
                "prepare",
                backup_object_prepare_body(&backup.backup_id, "unlisted/object.metadata.json", &backup.data),
            ))
            .await
            .expect_err("a valid body cannot authorize an unlisted object");
            assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
            assert_eq!(target.inventory().await, prepared_versions);

            let foreign_bucket = format!("foreign-prepare-{}", Uuid::new_v4().simple());
            let target_store = target.context.object_store();
            target_store
                .make_bucket(&foreign_bucket, &MakeBucketOptions::default())
                .await
                .unwrap();
            enable_table_bucket_marker(&target_store, &foreign_bucket).await.unwrap();
            let before_foreign = target.inventory().await;
            for prefix in [TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX] {
                let request = target
                    .request_builder(prefix, &foreign_bucket, "prepare", request_body.clone(), BACKUP_TRANSFER_OPERATOR)
                    .build();
                let error = call_catalog_backup_prepare_handler(request)
                    .await
                    .expect_err("warehouse permission must not authorize another warehouse");
                assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
                assert_eq!(target.inventory().await, before_foreign);
                assert!(target.backend.list_objects(&foreign_bucket, "").await.unwrap().is_empty());
            }
            assert_eq!(source.inventory().await, source_before);
        },
    )
    .await;
}

#[tokio::test]
#[serial_test::serial]
async fn catalog_backup_prepare_handler_rejects_strict_json_base64_limits_and_disabled_buckets_without_writes() {
    temp_env::async_with_vars(
        [(
            crate::table_catalog::ENV_TABLE_CATALOG_BACKING,
            Some(crate::table_catalog::TABLE_CATALOG_BACKING_OBJECT),
        )],
        async {
            let bucket = format!("backup-prepare-limits-{}", Uuid::new_v4().simple());
            let source = BackupTransferHandlerFixture::new(&bucket).await;
            let backup = source.create_preparation_source().await;
            let target = BackupTransferHandlerFixture::new(&bucket).await;
            call_catalog_backup_import_handler(target.operator_request(TABLE_CATALOG_PREFIX, "import", backup.artifact.clone()))
                .await
                .unwrap();
            let before = target.inventory().await;
            for prefix in [TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX] {
                for body in [
                    b"not-json".to_vec(),
                    br#"{"backup-id":"a","object":"object","data-base64":null}"#.to_vec(),
                    br#"{"backup-id":"a","object":"object","data-base64":"","unknown":true}"#.to_vec(),
                    br#"{"backup-id":"a","object":"object","object":"other","data-base64":""}"#.to_vec(),
                ] {
                    let error = call_catalog_backup_prepare_handler(target.operator_request(prefix, "prepare", body))
                        .await
                        .unwrap_err();
                    assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
                    assert_eq!(target.inventory().await, before);
                }
                for encoded in ["***", "Zg", "_w==", "Zm9v\n", "Zg===", "Zh=="] {
                    let body = serde_json::to_vec(&serde_json::json!({
                        "backup-id": backup.backup_id, "object": backup.object, "data-base64": encoded,
                    }))
                    .unwrap();
                    let error = call_catalog_backup_prepare_handler(target.operator_request(prefix, "prepare", body))
                        .await
                        .unwrap_err();
                    assert_eq!(error.code(), &S3ErrorCode::InvalidRequest, "accepted nonstandard Base64 {encoded:?}");
                    assert_eq!(target.inventory().await, before);
                }
            }
            let oversized_encoded = serde_json::to_vec(&serde_json::json!({
                "backup-id": backup.backup_id, "object": backup.object,
                "data-base64": "A".repeat(CATALOG_BACKUP_PREPARE_BASE64_MAX_SIZE + 4),
            }))
            .unwrap();
            let error =
                call_catalog_backup_prepare_handler(target.operator_request(TABLE_CATALOG_PREFIX, "prepare", oversized_encoded))
                    .await
                    .expect_err("encoded length must be bounded before Base64 allocation");
            assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
            assert!(error.message().unwrap_or_default().contains("encoded preparation limit"));
            assert_eq!(target.inventory().await, before);
            let decoded_over_limit = backup_object_prepare_body(
                &backup.backup_id,
                &backup.object,
                &vec![0; CATALOG_BACKUP_PREPARE_OBJECT_MAX_SIZE + 1],
            );
            let error =
                call_catalog_backup_prepare_handler(target.operator_request(TABLE_CATALOG_PREFIX, "prepare", decoded_over_limit))
                    .await
                    .expect_err("the equal-length padded Base64 boundary must still enforce the decoded limit");
            assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
            assert_eq!(target.inventory().await, before);
            let error = call_catalog_backup_prepare_handler(target.operator_request(
                TABLE_CATALOG_PREFIX,
                "prepare",
                vec![b' '; CATALOG_BACKUP_PREPARE_BODY_MAX_SIZE + 1],
            ))
            .await
            .expect_err("the JSON body must be bounded before deserialization");
            assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
            assert_eq!(target.inventory().await, before);
            let length_request = target
                .request_builder(TABLE_CATALOG_PREFIX, &target.bucket, "prepare", Vec::new(), BACKUP_TRANSFER_OPERATOR)
                .header("content-length", &(CATALOG_BACKUP_PREPARE_BODY_MAX_SIZE + 1).to_string())
                .build();
            let error = call_catalog_backup_prepare_handler(length_request).await.unwrap_err();
            assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
            assert!(error.message().unwrap_or_default().contains("request body is too large"));
            assert_eq!(target.inventory().await, before);

            let disabled_bucket = format!("disabled-prepare-{}", Uuid::new_v4().simple());
            target
                .context
                .object_store()
                .make_bucket(&disabled_bucket, &MakeBucketOptions::default())
                .await
                .unwrap();
            let before_disabled = target.inventory().await;
            for prefix in [TABLE_CATALOG_PREFIX, TABLE_CATALOG_COMPAT_PREFIX] {
                let request = target
                    .request_builder(prefix, &disabled_bucket, "prepare", b"not-json".to_vec(), target.root_credentials())
                    .build();
                let error = call_catalog_backup_prepare_handler(request).await.unwrap_err();
                assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
                assert!(error.message().unwrap_or_default().contains("not table-enabled"));
                assert_eq!(target.inventory().await, before_disabled);
                assert!(target.backend.list_objects(&disabled_bucket, "").await.unwrap().is_empty());
            }
        },
    )
    .await;
}

#[test]
fn catalog_restore_request_accepts_legacy_and_explicit_restore_id() {
    let legacy: CatalogRestoreRequest =
        serde_json::from_str(r#"{"backup-id":"backup-a"}"#).expect("legacy restore request should parse");
    assert_eq!(legacy.backup_id, "backup-a");
    assert!(legacy.restore_id.is_none());
    assert!(legacy.expected_snapshot_etag.is_none());
    assert!(!legacy.allow_replace);

    let explicit: CatalogRestoreRequest = serde_json::from_str(
        r#"{"backup-id":"backup-a","restore-id":"restore-a","expected-snapshot-etag":"target-a","allow-replace":true}"#,
    )
    .expect("restore request with id should parse");
    assert_eq!(explicit.restore_id.as_deref(), Some("restore-a"));
    assert_eq!(explicit.expected_snapshot_etag.as_deref(), Some("target-a"));
    assert!(explicit.allow_replace);
}

#[test]
fn catalog_restore_request_rejects_ambiguous_or_unknown_fields() {
    for body in [
        r#"{"backup-id":"backup-a","restore-id":42}"#,
        r#"{"backup-id":"backup-a","restore-id":false}"#,
        r#"{"backup-id":"backup-a","restore-id":[]}"#,
        r#"{"backup-id":"backup-a","restore-id":"restore-a","restore-id":"restore-b"}"#,
        r#"{"backup-id":"backup-a","restore-id":"restore-a","force":true}"#,
        r#"{"backup-id":"backup-a","restoreId":"restore-a"}"#,
    ] {
        assert!(serde_json::from_str::<CatalogRestoreRequest>(body).is_err(), "{body}");
    }
}

#[tokio::test]
async fn catalog_restore_handler_authenticates_legacy_and_identified_requests_before_store_access() {
    for body in [
        r#"{"backup-id":"backup-a"}"#,
        r#"{"backup-id":"backup-a","restore-id":"restore-a"}"#,
    ] {
        let request = TestRequest::new(Method::POST, "/iceberg/v1/warehouse/catalog/restore")
            .body(Body::from(body.as_bytes().to_vec()))
            .build();
        let error = call_catalog_restore_handler(request)
            .await
            .expect_err("restore requires authentication before resolving an object store");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert!(error.message().unwrap_or_default().contains("authentication required"));
    }
}

#[tokio::test]
#[serial_test::serial]
async fn catalog_restore_handler_forwards_restore_id_and_replays_without_writes() {
    temp_env::async_with_vars(
        [(
            crate::table_catalog::ENV_TABLE_CATALOG_BACKING,
            Some(crate::table_catalog::TABLE_CATALOG_BACKING_OBJECT),
        )],
        async {
            let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let bucket = format!("restore-request-{}", Uuid::new_v4().simple());
            object_store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("restore bucket should be created");
            enable_table_bucket_marker(&object_store, &bucket)
                .await
                .expect("restore bucket marker should be enabled");
            rustfs_iam::store::object::ObjectStore::new(object_store.clone())
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("request IAM format should be seeded");
            let iam = rustfs_iam::build_iam_sys(object_store.clone())
                .await
                .expect("request IAM should initialize");
            iam.create_user(
                "restore-request-reader",
                &AddOrUpdateUserReq {
                    secret_key: "restore-request-reader-secret".to_string(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("unprivileged restore caller should be created");
            let context = Arc::new(AppContext::new(
                object_store.clone(),
                Arc::new(RequestIam { handle: iam }),
                Arc::new(RequestKms),
            ));
            let root_access_key = "restore-request-root";
            let root_secret_key = "restore-request-root-secret";
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: root_access_key.to_string(),
                secret_key: root_secret_key.to_string(),
                status: "on".to_string(),
                ..Default::default()
            }));
            let backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new(object_store);
            let catalog = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
                backend.clone(),
                crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
            );
            catalog
                .put_table_bucket(table_bucket_entry_from_metadata_marker(&bucket))
                .await
                .expect("restore bucket catalog should be seeded");
            let backup = catalog
                .create_catalog_backup(&bucket, None)
                .await
                .expect("backup should be created");
            let request_as = |credentials: Option<(&str, &str)>, body: serde_json::Value| {
                table_catalog_request_builder(
                    context.clone(),
                    credentials,
                    Method::POST,
                    &format!("/iceberg/v1/{bucket}/catalog/restore"),
                )
                .body(Body::from(serde_json::to_vec(&body).expect("restore request body")))
                .build()
            };
            let request = |body: serde_json::Value| request_as(Some((root_access_key, root_secret_key)), body);
            let inventory = || async {
                let mut objects = BTreeMap::new();
                for path in backend
                    .list_objects(crate::admin::storage_api::RUSTFS_META_BUCKET, "")
                    .await
                    .expect("catalog inventory should list")
                {
                    let object = backend
                        .read_object(crate::admin::storage_api::RUSTFS_META_BUCKET, &path)
                        .await
                        .expect("catalog inventory object should read")
                        .expect("listed catalog object should exist");
                    objects.insert(path, (object.data, object.etag));
                }
                objects
            };
            for restore_id in [String::new(), "x".repeat(1025)] {
                let before = inventory().await;
                let error = call_catalog_restore_handler(request(serde_json::json!({
                    "backup-id": backup.backup_id,
                    "restore-id": restore_id
                })))
                .await
                .expect_err("invalid restore id must be rejected");
                assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()));
                assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
                assert_eq!(inventory().await, before, "invalid id mutated catalog objects");
            }
            let body = serde_json::json!({"backup-id": backup.backup_id, "restore-id": "restore-a"});
            let before = inventory().await;
            let unauthenticated = request_as(None, body.clone());
            let error = call_catalog_restore_handler(unauthenticated)
                .await
                .expect_err("unauthenticated restore must be rejected");
            assert!(error.message().unwrap_or_default().contains("authentication required"));
            assert_eq!(inventory().await, before, "unauthenticated restore mutated catalog objects");

            let unauthorized = request_as(Some(("restore-request-reader", "restore-request-reader-secret")), body.clone());
            let error = call_catalog_restore_handler(unauthorized)
                .await
                .expect_err("unprivileged restore caller must be rejected");
            assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
            assert_eq!(inventory().await, before, "unauthorized restore mutated catalog objects");

            let initial = call_catalog_restore_handler(request(body.clone()))
                .await
                .expect("identified restore should succeed");
            let (initial_status, _, initial) = response_parts(initial).await;
            assert_eq!(initial_status, StatusCode::OK);
            let initial: serde_json::Value = serde_json::from_slice(&initial).expect("initial receipt JSON");
            let state_path = crate::table_catalog::TableCatalogObjectPaths::default().catalog_restore_state_path(&bucket);
            let barrier = backend
                .read_object(crate::admin::storage_api::RUSTFS_META_BUCKET, &state_path)
                .await
                .expect("restore barrier should read")
                .expect("restore barrier should exist");
            let barrier: serde_json::Value = serde_json::from_slice(&barrier.data).expect("restore barrier JSON");
            assert_eq!(barrier["restore_id"], "restore-a", "handler did not forward explicit restore id");
            let before = inventory().await;
            let repeated = call_catalog_restore_handler(request(body))
                .await
                .expect("same restore id should replay");
            let (repeated_status, _, repeated) = response_parts(repeated).await;
            assert_eq!(repeated_status, StatusCode::OK);
            let mut repeated: serde_json::Value = serde_json::from_slice(&repeated).expect("repeated receipt JSON");
            assert_eq!(repeated["status"], "ALREADY_RESTORED");
            repeated["status"] = initial["status"].clone();
            assert_eq!(repeated, initial, "replay changed the persisted receipt");
            assert_eq!(inventory().await, before, "replay changed object bytes or ETags");

            let error = call_catalog_restore_handler(request(serde_json::json!({
                "backup-id": backup.backup_id,
                "restore-id": "restore-a",
                "allow-replace": true
            })))
            .await
            .expect_err("reuse with different request options must conflict");
            assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
            assert_eq!(inventory().await, before, "request identity conflict mutated objects");
        },
    )
    .await;
}

#[tokio::test]
async fn table_maintenance_worker_handler_requires_authentication_for_both_request_forms() {
    for body in [r#"{}"#, r#"{"expected-job-id":"job-a","expected-attempt":0}"#] {
        let request = crate::admin::operation::test_support::TestRequest::new(
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/events/maintenance/worker/run",
        )
        .headers(HeaderMap::new())
        .extensions(http::Extensions::new())
        .body(Body::from(body.as_bytes().to_vec()))
        .build();
        let err = call_maintenance_worker_handler(request)
            .await
            .expect_err("worker requires authentication");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert!(err.message().unwrap_or_default().contains("authentication required"));
    }
}

#[test]
fn table_maintenance_heartbeat_request_requires_lease_id() {
    let err = serde_json::from_value::<TableMaintenanceHeartbeatRequest>(serde_json::json!({
        "worker-id": "worker-a"
    }))
    .expect_err("heartbeat request should require lease id");

    assert!(err.to_string().contains("lease-id"));
}

#[tokio::test]
async fn table_bucket_response_reports_catalog_discovery_without_credentials() {
    let store = TestTableCatalogStore::default();
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");

    let response = table_bucket_response(&store, "warehouse", true)
        .await
        .expect("bucket response should build");

    assert_eq!(response.table_bucket, "warehouse");
    assert!(response.enabled);
    assert_eq!(response.catalog_type, crate::table_catalog::TABLE_BUCKET_CATALOG_TYPE);
    assert_eq!(response.warehouse_location, "s3://warehouse/");
    assert_eq!(response.catalog_uri, "/iceberg/v1/warehouse");
    assert_eq!(response.compat_catalog_uri, "/_iceberg/v1/warehouse");
    assert_eq!(response.credential_vending, CREDENTIAL_VENDING_UNSUPPORTED);
    assert_eq!(response.credential_scope, "warehouse-prefix");
    assert_eq!(response.credential_scope_prefix, "s3://warehouse/");
    assert!(response.catalog_entry_present);
}

#[test]
fn table_catalog_ingress_requests_reject_unknown_fields() {
    assert_rejects_unknown_field::<CreateNamespaceRequest>(
        "CreateNamespaceRequest",
        serde_json::json!({
            "namespace": ["analytics"],
            "unexpected": true
        }),
    );
    assert_rejects_unknown_field::<UpdateNamespacePropertiesRequest>(
        "UpdateNamespacePropertiesRequest",
        serde_json::json!({
            "updates": {},
            "unexpected": true
        }),
    );
    assert_rejects_unknown_field::<RenameTableRequest>(
        "RenameTableRequest",
        serde_json::json!({
            "source": {"namespace": ["analytics"], "name": "events"},
            "destination": {"namespace": ["curated"], "name": "events_v2"},
            "unexpected": true
        }),
    );
    assert_rejects_unknown_field::<RegisterTableRequest>(
        "RegisterTableRequest",
        serde_json::json!({
            "name": "events",
            "metadata-location": ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json",
            "unexpected": true
        }),
    );
    assert_rejects_unknown_field::<CreateTableRequest>(
        "CreateTableRequest",
        serde_json::json!({
            "name": "events",
            "schema": {},
            "unexpected": true
        }),
    );
    assert_rejects_unknown_field::<RestCommitTableRequest>(
        "RestCommitTableRequest",
        serde_json::json!({
            "unexpected": true
        }),
    );
    assert_rejects_unknown_field::<TableMetadataMaintenanceRequest>(
        "TableMetadataMaintenanceRequest",
        serde_json::json!({
            "delete": true,
            "unexpected": true
        }),
    );
    assert_rejects_unknown_field::<UpdateTableMetadataLocationRequest>(
        "UpdateTableMetadataLocationRequest",
        serde_json::json!({
            "metadata-location": ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002.metadata.json",
            "version-token": "token-v1",
            "unexpected": true
        }),
    );
    assert_rejects_unknown_field::<CatalogImportRequest>(
        "CatalogImportRequest",
        serde_json::json!({
            "metadata-location": ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json",
            "unexpected": true
        }),
    );
    assert_rejects_unknown_field::<ExternalCatalogBridgeRequest>(
        "ExternalCatalogBridgeRequest",
        serde_json::json!({
            "catalog": "polaris",
            "external-namespace": "analytics",
            "external-table": "events",
            "unexpected": true
        }),
    );
    assert_rejects_unknown_field::<ExternalCatalogBridgeSyncRequest>(
        "ExternalCatalogBridgeSyncRequest",
        serde_json::json!({
            "catalog": "glue",
            "external-namespace": "analytics",
            "external-table": "events",
            "metadata-location": ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json",
            "unexpected": true
        }),
    );
    assert_rejects_unknown_field::<RollbackTableRequest>(
        "RollbackTableRequest",
        serde_json::json!({
            "metadata-location": ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json",
            "version-token": "token-v2",
            "unexpected": true
        }),
    );
    assert_rejects_unknown_field::<crate::table_catalog::TableMaintenanceConfig>(
        "TableMaintenanceConfig",
        serde_json::json!({
            "version": 1,
            "unexpected": true
        }),
    );
}

#[test]
fn rename_table_request_uses_standard_identifiers_and_strict_serde() {
    let request: RenameTableRequest = serde_json::from_value(serde_json::json!({
        "source": {"namespace": ["analytics", "raw"], "name": "events"},
        "destination": {"namespace": ["analytics", "curated"], "name": "events_v2"}
    }))
    .expect("rename request should parse");
    assert_eq!(request.source.namespace, vec!["analytics", "raw"]);
    assert_eq!(request.source.name, "events");
    assert_eq!(request.destination.namespace, vec!["analytics", "curated"]);
    assert_eq!(request.destination.name, "events_v2");

    assert_rejects_unknown_field::<RenameTableRequest>(
        "RenameTableRequest.source",
        serde_json::json!({
            "source": {"namespace": ["analytics"], "name": "events", "unexpected": true},
            "destination": {"namespace": ["curated"], "name": "events_v2"}
        }),
    );
}

#[tokio::test]
async fn rename_table_body_rejects_declared_and_streamed_oversize_payloads() {
    let mut oversized_headers = HeaderMap::new();
    oversized_headers.insert(
        http::header::CONTENT_LENGTH,
        HeaderValue::from_str(&(RENAME_TABLE_BODY_MAX_SIZE + 1).to_string()).expect("content length should parse"),
    );
    let declared = read_bounded_json_body::<RenameTableRequest>(
        &oversized_headers,
        Body::empty(),
        RENAME_TABLE_BODY_MAX_SIZE,
        RENAME_TABLE_BODY_TIMEOUT,
        "rename table",
    )
    .await
    .expect_err("oversized declared body should fail before reading");
    assert_eq!(declared.code(), &S3ErrorCode::InvalidRequest);

    let streamed = read_bounded_json_body::<RenameTableRequest>(
        &HeaderMap::new(),
        Body::from(vec![b' '; RENAME_TABLE_BODY_MAX_SIZE + 1]),
        RENAME_TABLE_BODY_MAX_SIZE,
        RENAME_TABLE_BODY_TIMEOUT,
        "rename table",
    )
    .await
    .expect_err("oversized streamed body should fail");
    assert_eq!(streamed.code(), &S3ErrorCode::InvalidRequest);
    assert_eq!(streamed.message(), Some("failed to read request body: length limit exceeded"));
}

fn assert_rejects_unknown_field<T>(target: &str, value: serde_json::Value)
where
    T: serde::de::DeserializeOwned,
{
    let err = match serde_json::from_value::<T>(value) {
        Ok(_) => panic!("{target} should reject unknown fields"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("unknown field"),
        "{target} should reject unknown fields, got: {err}"
    );
}

#[test]
fn create_namespace_request_uses_rest_namespace_segments_and_properties() {
    let request: CreateNamespaceRequest = serde_json::from_value(serde_json::json!({
        "namespace": ["analytics", "daily_events"],
        "properties": {
            "owner": "lakehouse"
        }
    }))
    .expect("request should parse");
    let namespace = namespace_from_segments(&request.namespace).expect("namespace should be valid");
    let response = namespace_response_from_entry(crate::table_catalog::NamespaceEntry {
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: "warehouse".to_string(),
        namespace: namespace.public_name(),
        namespace_id: namespace.storage_id(),
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties: request.properties,
        created_at: None,
        updated_at: None,
    })
    .expect("namespace response should build");

    assert_eq!(namespace.public_name(), "analytics.daily_events");
    assert_eq!(response.namespace, vec!["analytics".to_string(), "daily_events".to_string()]);
    assert_eq!(response.properties.get("owner").map(String::as_str), Some("lakehouse"));
    assert!(namespace_from_segments(&["analytics.daily_events".to_string()]).is_err());
}

#[tokio::test]
async fn invalid_namespace_properties_fail_before_catalog_state_changes() {
    let store = TestTableCatalogStore::default();
    let error = create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::from([(
                "owner".to_string(),
                "x".repeat(crate::table_catalog::NAMESPACE_PROPERTY_VALUE_MAX_LEN + 1),
            )]),
        },
        true,
    )
    .await
    .expect_err("oversized namespace property must fail");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()));
    assert!(store.table_buckets.lock().await.is_empty());
    assert!(store.namespaces.lock().await.is_empty());
}

#[test]
fn namespace_parent_query_accepts_standard_and_legacy_path_separators() {
    let path_namespace = namespace_from_path_value("accounting%1Ftax").expect("encoded path namespace should parse");
    assert_eq!(path_namespace.public_name(), "accounting.tax");
    let lowercase_path_namespace =
        namespace_from_path_value("accounting%1ftax").expect("lowercase encoded path namespace should parse");
    assert_eq!(lowercase_path_namespace.public_name(), "accounting.tax");
    let legacy_path_namespace = namespace_from_path_value("accounting.tax").expect("legacy dotted path namespace should parse");
    assert_eq!(legacy_path_namespace.public_name(), "accounting.tax");
    assert!(namespace_from_path_value("accounting%2Etax").is_err());
    assert!(namespace_from_path_value("accounting.tax%2Epaid").is_err());
    assert!(namespace_from_path_value("accounting%2Ftax").is_err());
    assert!(namespace_from_path_value("%FF").is_err());

    let uri = "/iceberg/v1/analytics/namespaces?parent=accounting%1Ftax"
        .parse()
        .expect("URI");
    let parent = rest_namespace_parent_from_query(&uri)
        .expect("parent query should parse")
        .expect("parent should be present");
    assert_eq!(parent.public_name(), "accounting.tax");

    let uri = "/iceberg/v1/analytics/namespaces?parent=".parse().expect("URI");
    assert!(
        rest_namespace_parent_from_query(&uri)
            .expect("empty parent should parse")
            .is_none()
    );

    let uri = "/iceberg/v1/analytics/namespaces?parent=one&parent=two".parse().expect("URI");
    let error = rest_namespace_parent_from_query(&uri).expect_err("repeated parent should fail");
    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()));
    assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
}

#[test]
fn namespace_property_update_uses_standard_shape_and_rejects_invalid_key_sets() {
    let request: UpdateNamespacePropertiesRequest = serde_json::from_value(serde_json::json!({
        "removals": ["retention"],
        "updates": {"owner": "platform"}
    }))
    .expect("namespace property update should parse");
    let update = namespace_properties_update_from_request(request).expect("disjoint property update should validate");
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let mut entry = crate::table_catalog::NamespaceEntry {
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: "warehouse".to_string(),
        namespace: namespace.public_name(),
        namespace_id: namespace.storage_id(),
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties: BTreeMap::from([("retention".to_string(), "30d".to_string())]),
        created_at: None,
        updated_at: None,
    };
    let result = update.apply_to(&mut entry);
    assert_eq!(result.removed, vec!["retention".to_string()]);
    assert_eq!(result.updated, vec!["owner".to_string()]);
    assert_eq!(entry.properties.get("owner").map(String::as_str), Some("platform"));

    let duplicate = namespace_properties_update_from_request(UpdateNamespacePropertiesRequest {
        removals: vec!["owner".to_string(), "owner".to_string()],
        updates: BTreeMap::new(),
    })
    .expect_err("duplicate removals should fail");
    assert_eq!(duplicate.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()));
    assert_eq!(duplicate.status_code(), Some(StatusCode::BAD_REQUEST));

    let overlap = namespace_properties_update_from_request(UpdateNamespacePropertiesRequest {
        removals: vec!["owner".to_string()],
        updates: BTreeMap::from([("owner".to_string(), "platform".to_string())]),
    })
    .expect_err("overlapping property sets should fail");
    assert_eq!(overlap.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_UNPROCESSABLE_ENTITY.into()));
    assert_eq!(overlap.status_code(), Some(StatusCode::UNPROCESSABLE_ENTITY));
}

#[tokio::test]
async fn namespace_property_update_body_is_bounded_and_required() {
    let mut oversized_headers = HeaderMap::new();
    oversized_headers.insert(
        http::header::CONTENT_LENGTH,
        HeaderValue::from_str(&(NAMESPACE_REQUEST_BODY_MAX_SIZE + 1).to_string()).expect("content length should parse"),
    );
    let error = read_bounded_json_body::<UpdateNamespacePropertiesRequest>(
        &oversized_headers,
        Body::empty(),
        NAMESPACE_REQUEST_BODY_MAX_SIZE,
        NAMESPACE_REQUEST_BODY_TIMEOUT,
        "namespace properties",
    )
    .await
    .expect_err("oversized declared body should fail before reading");
    assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);

    let error = read_bounded_json_body::<UpdateNamespacePropertiesRequest>(
        &HeaderMap::new(),
        Body::from(vec![b' '; NAMESPACE_REQUEST_BODY_MAX_SIZE + 1]),
        NAMESPACE_REQUEST_BODY_MAX_SIZE,
        NAMESPACE_REQUEST_BODY_TIMEOUT,
        "namespace properties",
    )
    .await
    .expect_err("oversized streamed body should fail");
    assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);

    let error = read_bounded_json_body::<UpdateNamespacePropertiesRequest>(
        &HeaderMap::new(),
        Body::empty(),
        NAMESPACE_REQUEST_BODY_MAX_SIZE,
        NAMESPACE_REQUEST_BODY_TIMEOUT,
        "namespace properties",
    )
    .await
    .expect_err("empty body should fail");
    assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);

    let request = read_bounded_json_body::<UpdateNamespacePropertiesRequest>(
        &HeaderMap::new(),
        Body::from(r#"{"updates":{"owner":"platform"}}"#.to_string()),
        NAMESPACE_REQUEST_BODY_MAX_SIZE,
        NAMESPACE_REQUEST_BODY_TIMEOUT,
        "namespace properties",
    )
    .await
    .expect("bounded request should parse");
    assert_eq!(request.updates.get("owner").map(String::as_str), Some("platform"));

    let mut maximum_properties = BTreeMap::new();
    for index in 0..15 {
        maximum_properties.insert(format!("k{index:02}"), "v".repeat(crate::table_catalog::NAMESPACE_PROPERTY_VALUE_MAX_LEN));
    }
    let used = maximum_properties
        .iter()
        .map(|(key, value)| key.len() + value.len())
        .sum::<usize>();
    let final_key = "k15".to_string();
    maximum_properties.insert(
        final_key.clone(),
        "v".repeat(crate::table_catalog::NAMESPACE_PROPERTIES_MAX_TOTAL_BYTES - used - final_key.len()),
    );
    let maximum_body = serde_json::to_vec(&serde_json::json!({"updates": maximum_properties}))
        .expect("maximum namespace properties should encode");
    assert!(maximum_body.len() > crate::table_catalog::NAMESPACE_PROPERTIES_MAX_TOTAL_BYTES);
    assert!(maximum_body.len() < NAMESPACE_REQUEST_BODY_MAX_SIZE);
    let request = read_bounded_json_body::<UpdateNamespacePropertiesRequest>(
        &HeaderMap::new(),
        Body::from(maximum_body),
        NAMESPACE_REQUEST_BODY_MAX_SIZE,
        NAMESPACE_REQUEST_BODY_TIMEOUT,
        "namespace properties",
    )
    .await
    .expect("maximum valid namespace properties body should parse");
    crate::table_catalog::validate_namespace_properties(&request.updates)
        .expect("maximum valid namespace properties should remain within the domain limit");
}

#[tokio::test(start_paused = true)]
async fn generic_json_body_readers_time_out_stalled_streams() {
    let required_stream = futures::stream::pending::<Result<Bytes, std::io::Error>>();
    let required = tokio::spawn(read_json_body::<serde_json::Value>(Body::from_stream(required_stream)));
    let optional_stream = futures::stream::pending::<Result<Bytes, std::io::Error>>();
    let optional = tokio::spawn(read_json_body_or_default::<serde_json::Value>(Body::from_stream(optional_stream)));
    tokio::task::yield_now().await;
    tokio::time::advance(TABLE_CATALOG_REQUEST_BODY_TIMEOUT).await;

    let required_error = required
        .await
        .expect("required body task should complete")
        .expect_err("stalled required body should time out");
    let optional_error = optional
        .await
        .expect("optional body task should complete")
        .expect_err("stalled optional body should time out");

    assert_eq!(required_error.code(), &S3ErrorCode::InvalidRequest);
    assert_eq!(optional_error.code(), &S3ErrorCode::InvalidRequest);
}

#[test]
fn list_tables_response_uses_rest_identifier_shape() {
    let namespace = crate::table_catalog::Namespace::parse("analytics.daily_events").expect("namespace should parse");
    let response = list_tables_response_from_entries(
        vec![crate::table_catalog::TableEntry {
            vector_head_binding: None,
            vector_index_definition: None,
            vector_maintenance_binding: None,
            version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
            table_bucket: "warehouse".to_string(),
            namespace: namespace.public_name(),
            table: "events".to_string(),
            table_id: "table-id".to_string(),
            table_uuid: "table-uuid".to_string(),
            format: "ICEBERG".to_string(),
            format_version: 2,
            warehouse_location: "s3://warehouse/tables/table-id".to_string(),
            metadata_location:
                ".rustfs-table/warehouses/default/namespaces/analytics/daily_events/tables/events/metadata/00001.metadata.json"
                    .to_string(),
            version_token: "token-v1".to_string(),
            generation: 1,
            state: crate::table_catalog::TableCatalogEntryState::Active,
            properties: BTreeMap::new(),
            created_at: None,
            updated_at: None,
        }],
        None,
    )
    .expect("table list response should build");

    assert_eq!(
        response.identifiers[0].namespace,
        vec!["analytics".to_string(), "daily_events".to_string()]
    );
    assert_eq!(response.identifiers[0].name, "events");
    assert!(response.next_page_token.is_none());
}

#[test]
fn rest_pagination_round_trips_context_bound_tokens() {
    let context = RestPageContext {
        resource: TABLE_CATALOG_TABLE_RESOURCE_ROOT,
        warehouse: "warehouse",
        namespace: Some("analytics"),
    };
    let first_request = "/?pageSize=2".parse::<http::Uri>().expect("first page URI should parse");
    let first_pagination = rest_pagination_from_query(&first_request, context).expect("pageSize should start pagination");
    let (cursor, limit) = first_pagination.page_request().expect("pageSize should enable pagination");
    assert_eq!(cursor, None);
    assert_eq!(limit.get(), 2);
    let next_page_token = first_pagination
        .next_page_token(Some("object:beta".to_string()))
        .expect("page token should encode")
        .expect("page token should be present");
    let second_request = format!("/?pageSize=2&pageToken={next_page_token}")
        .parse::<http::Uri>()
        .expect("second page URI should parse");
    let second_pagination = rest_pagination_from_query(&second_request, context).expect("continuation token should decode");
    let (cursor, limit) = second_pagination
        .page_request()
        .expect("continuation should remain paginated");
    assert_eq!(cursor, Some("object:beta"));
    assert_eq!(limit.get(), 2);
    assert!(
        second_pagination
            .next_page_token(None)
            .expect("terminal token should build")
            .is_none()
    );

    let default_size_request = format!("/?pageToken={next_page_token}")
        .parse::<http::Uri>()
        .expect("continuation URI should parse without pageSize");
    let default_size_pagination =
        rest_pagination_from_query(&default_size_request, context).expect("continuation should use the default page size");
    let (cursor, limit) = default_size_pagination
        .page_request()
        .expect("continuation should remain paginated");
    assert_eq!(cursor, Some("object:beta"));
    assert_eq!(limit.get(), REST_DEFAULT_PAGE_SIZE);

    for other_context in [
        RestPageContext {
            resource: TABLE_CATALOG_VIEW_RESOURCE_ROOT,
            warehouse: "warehouse",
            namespace: Some("analytics"),
        },
        RestPageContext {
            resource: TABLE_CATALOG_TABLE_RESOURCE_ROOT,
            warehouse: "other-warehouse",
            namespace: Some("analytics"),
        },
        RestPageContext {
            resource: TABLE_CATALOG_TABLE_RESOURCE_ROOT,
            warehouse: "warehouse",
            namespace: Some("other-namespace"),
        },
    ] {
        let expected_context = rest_page_context_fingerprint(other_context);
        let error = decode_rest_page_token(&next_page_token, &expected_context).expect_err("cross-context token should fail");
        assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()));
        assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
    }
}

#[test]
fn rest_pagination_rejects_invalid_query_parameters() {
    let context = RestPageContext {
        resource: TABLE_CATALOG_NAMESPACE_RESOURCE_ROOT,
        warehouse: "warehouse",
        namespace: None,
    };
    for uri in [
        "/?pageSize=0",
        "/?pageSize=one",
        "/?pageSize=1&pageSize=2",
        "/?pageToken=first&pageToken=second",
    ] {
        let uri = uri.parse::<http::Uri>().expect("invalid pagination URI should still parse");
        let error = rest_pagination_from_query(&uri, context).expect_err("invalid pagination query should fail");
        assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()), "{uri}");
        assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST), "{uri}");
    }

    let oversized_token = "a".repeat(REST_PAGE_TOKEN_MAX_LENGTH + 1);
    let oversized_uri = format!("/?pageToken={oversized_token}")
        .parse::<http::Uri>()
        .expect("oversized token URI should parse");
    let error = rest_pagination_from_query(&oversized_uri, context).expect_err("oversized token should fail");
    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()));
    assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));

    let empty_token = "/?pageToken=".parse::<http::Uri>().expect("empty token URI should parse");
    let pagination = rest_pagination_from_query(&empty_token, context).expect("empty token should start the first page");
    let (cursor, limit) = pagination.page_request().expect("empty token should enable pagination");
    assert_eq!(cursor, None);
    assert_eq!(limit.get(), REST_DEFAULT_PAGE_SIZE);

    let capped_size = "/?pageSize=5000"
        .parse::<http::Uri>()
        .expect("large page size URI should parse");
    let pagination = rest_pagination_from_query(&capped_size, context).expect("large page size should be capped");
    let (cursor, limit) = pagination.page_request().expect("pageSize alone should enable pagination");
    assert_eq!(cursor, None);
    assert_eq!(limit.get(), REST_MAX_PAGE_SIZE);

    let unpaginated = rest_pagination_from_query(&"/".parse().expect("URI should parse"), context)
        .expect("request without pagination should parse");
    assert!(unpaginated.page_request().is_none());
}

#[test]
fn rest_pagination_rejects_malformed_token_payloads() {
    let context = RestPageContext {
        resource: TABLE_CATALOG_NAMESPACE_RESOURCE_ROOT,
        warehouse: "warehouse",
        namespace: None,
    };
    let context_fingerprint = rest_page_context_fingerprint(context);
    let encoded_json =
        |value: serde_json::Value| base64_encode_url_safe_no_pad(&serde_json::to_vec(&value).expect("test token should encode"));
    let malformed_tokens = [
        "*".to_string(),
        base64_encode_url_safe_no_pad(b"not-json"),
        encoded_json(serde_json::json!({
            "version": REST_PAGE_TOKEN_VERSION,
            "context": context_fingerprint,
            "cursor": "legacy:alpha",
            "unknown": true
        })),
        encoded_json(serde_json::json!({
            "version": REST_PAGE_TOKEN_VERSION + 1,
            "context": context_fingerprint,
            "cursor": "legacy:alpha"
        })),
        encoded_json(serde_json::json!({
            "version": REST_PAGE_TOKEN_VERSION,
            "context": context_fingerprint,
            "cursor": ""
        })),
    ];

    for token in malformed_tokens {
        let uri = format!(
            "/?pageToken={}",
            url::form_urlencoded::byte_serialize(token.as_bytes()).collect::<String>()
        )
        .parse::<http::Uri>()
        .expect("malformed token URI should parse");
        let error = rest_pagination_from_query(&uri, context).expect_err("malformed token should fail");
        assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()));
        assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
    }
}

#[tokio::test]
async fn namespace_listing_returns_direct_children_and_scopes_pagination_to_parent() {
    let store = TestTableCatalogStore::default();
    for name in [
        "accounting",
        "accounting.tax.paid",
        "accounting.ledger",
        "analytics",
        "analytics.daily",
        "sales",
    ] {
        let namespace = crate::table_catalog::Namespace::parse(name).expect("namespace should parse");
        store.namespaces.lock().await.push(crate::table_catalog::NamespaceEntry {
            version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
            table_bucket: "warehouse".to_string(),
            namespace: namespace.public_name(),
            namespace_id: namespace.storage_id(),
            state: crate::table_catalog::TableCatalogEntryState::Active,
            properties: BTreeMap::new(),
            created_at: None,
            updated_at: None,
        });
    }

    let root_uri = "/".parse::<http::Uri>().expect("root namespace URI should parse");
    let root = list_namespaces_response(&store, "warehouse", None, &root_uri)
        .await
        .expect("root namespace list should load");
    assert_eq!(
        root.namespaces,
        vec![
            vec!["accounting".to_string()],
            vec!["analytics".to_string()],
            vec!["sales".to_string()]
        ]
    );

    let parent = crate::table_catalog::Namespace::parse("accounting").expect("parent namespace should parse");
    let first_uri = "/?pageSize=1".parse::<http::Uri>().expect("first page URI should parse");
    let first = list_namespaces_response(&store, "warehouse", Some(&parent), &first_uri)
        .await
        .expect("first child page should load");
    assert_eq!(first.namespaces, vec![vec!["accounting".to_string(), "ledger".to_string()]]);
    let token = first.next_page_token.expect("child continuation token should exist");
    let second_uri = format!("/?pageSize=1&pageToken={token}")
        .parse::<http::Uri>()
        .expect("second page URI should parse");
    let second = list_namespaces_response(&store, "warehouse", Some(&parent), &second_uri)
        .await
        .expect("second child page should load");
    assert_eq!(second.namespaces, vec![vec!["accounting".to_string(), "tax".to_string()]]);
    assert!(second.next_page_token.is_none());

    let different_parent = crate::table_catalog::Namespace::parse("analytics").expect("parent namespace should parse");
    let mismatched_uri = format!("/?pageSize=1&pageToken={token}")
        .parse::<http::Uri>()
        .expect("mismatched page URI should parse");
    assert!(
        list_namespaces_response(&store, "warehouse", Some(&different_parent), &mismatched_uri)
            .await
            .is_err()
    );

    let missing = crate::table_catalog::Namespace::parse("missing").expect("missing namespace should parse");
    let error = list_namespaces_response(&store, "warehouse", Some(&missing), &root_uri)
        .await
        .expect_err("missing parent should return an Iceberg error");
    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_NO_SUCH_NAMESPACE.into()));
    assert_eq!(error.status_code(), Some(StatusCode::NOT_FOUND));

    let leaf = crate::table_catalog::Namespace::parse("sales").expect("leaf namespace should parse");
    let empty = list_namespaces_response(&store, "warehouse", Some(&leaf), &root_uri)
        .await
        .expect("existing leaf namespace should return an empty child list");
    assert!(empty.namespaces.is_empty());
    assert!(empty.next_page_token.is_none());
}

#[tokio::test]
async fn rest_list_pagination_covers_namespaces_tables_and_views() {
    let store = TestTableCatalogStore::default();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    for name in ["beta", "alpha"] {
        store.namespaces.lock().await.push(crate::table_catalog::NamespaceEntry {
            version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
            table_bucket: "warehouse".to_string(),
            namespace: name.to_string(),
            namespace_id: name.to_string(),
            state: crate::table_catalog::TableCatalogEntryState::Active,
            properties: BTreeMap::new(),
            created_at: None,
            updated_at: None,
        });
        store.tables.lock().await.push(crate::table_catalog::TableEntry {
            vector_head_binding: None,
            vector_index_definition: None,
            vector_maintenance_binding: None,
            version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
            table_bucket: "warehouse".to_string(),
            namespace: namespace.public_name(),
            table: name.to_string(),
            table_id: format!("table-{name}"),
            table_uuid: format!("table-uuid-{name}"),
            format: "ICEBERG".to_string(),
            format_version: 2,
            warehouse_location: format!("s3://warehouse/tables/table-{name}"),
            metadata_location: format!("s3://warehouse/tables/table-{name}/metadata/00001.metadata.json"),
            version_token: "token-v1".to_string(),
            generation: 1,
            state: crate::table_catalog::TableCatalogEntryState::Active,
            properties: BTreeMap::new(),
            created_at: None,
            updated_at: None,
        });
        store.views.lock().await.push(crate::table_catalog::ViewEntry {
            version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
            table_bucket: "warehouse".to_string(),
            namespace: namespace.public_name(),
            view: name.to_string(),
            view_id: format!("view-{name}"),
            view_uuid: format!("view-uuid-{name}"),
            format: "ICEBERG_VIEW".to_string(),
            format_version: 1,
            warehouse_location: format!("s3://warehouse/views/view-{name}"),
            metadata_location: format!("s3://warehouse/views/view-{name}/metadata/00001.view.json"),
            version_token: "token-v1".to_string(),
            generation: 1,
            state: crate::table_catalog::TableCatalogEntryState::Active,
            properties: BTreeMap::new(),
            created_at: None,
            updated_at: None,
        });
    }

    let first_uri = "/?pageSize=1".parse::<http::Uri>().expect("first page URI should parse");
    let namespaces = list_namespaces_response(&store, "warehouse", None, &first_uri)
        .await
        .expect("namespace first page should load");
    assert_eq!(namespaces.namespaces, vec![vec!["alpha".to_string()]]);
    let namespace_token = namespaces.next_page_token.expect("namespace continuation should exist");
    let namespace_uri = format!("/?pageSize=1&pageToken={namespace_token}")
        .parse::<http::Uri>()
        .expect("namespace continuation URI should parse");
    let namespaces = list_namespaces_response(&store, "warehouse", None, &namespace_uri)
        .await
        .expect("namespace second page should load");
    assert_eq!(namespaces.namespaces, vec![vec!["beta".to_string()]]);
    assert!(namespaces.next_page_token.is_none());

    let tables = list_tables_response(&store, "warehouse", &namespace, &first_uri)
        .await
        .expect("table first page should load");
    assert_eq!(tables.identifiers.len(), 1);
    assert_eq!(tables.identifiers[0].name, "alpha");
    let table_token = tables.next_page_token.expect("table continuation should exist");
    let table_uri = format!("/?pageSize=1&pageToken={table_token}")
        .parse::<http::Uri>()
        .expect("table continuation URI should parse");
    let tables = list_tables_response(&store, "warehouse", &namespace, &table_uri)
        .await
        .expect("table second page should load");
    assert_eq!(tables.identifiers.len(), 1);
    assert_eq!(tables.identifiers[0].name, "beta");
    assert!(tables.next_page_token.is_none());

    let views = list_views_response(&store, "warehouse", &namespace, &first_uri)
        .await
        .expect("view first page should load");
    assert_eq!(views.identifiers.len(), 1);
    assert_eq!(views.identifiers[0].name, "alpha");
    let view_token = views.next_page_token.expect("view continuation should exist");
    let view_uri = format!("/?pageSize=1&pageToken={view_token}")
        .parse::<http::Uri>()
        .expect("view continuation URI should parse");
    let views = list_views_response(&store, "warehouse", &namespace, &view_uri)
        .await
        .expect("view second page should load");
    assert_eq!(views.identifiers.len(), 1);
    assert_eq!(views.identifiers[0].name, "beta");
    assert!(views.next_page_token.is_none());

    for uri in ["/", "/?pageSize=2"] {
        let uri = uri.parse::<http::Uri>().expect("list URI should parse");
        let namespaces = list_namespaces_response(&store, "warehouse", None, &uri)
            .await
            .expect("namespace exact page should load");
        let tables = list_tables_response(&store, "warehouse", &namespace, &uri)
            .await
            .expect("table exact page should load");
        let views = list_views_response(&store, "warehouse", &namespace, &uri)
            .await
            .expect("view exact page should load");
        assert_eq!(namespaces.namespaces.len(), 2);
        assert!(namespaces.next_page_token.is_none());
        assert_eq!(tables.identifiers.len(), 2);
        assert!(tables.next_page_token.is_none());
        assert_eq!(views.identifiers.len(), 2);
        assert!(views.next_page_token.is_none());
    }
}

#[test]
fn list_responses_expose_null_next_page_token_at_end() {
    for value in [
        serde_json::to_value(RestListNamespacesResponse {
            namespaces: vec![vec!["analytics".to_string()]],
            next_page_token: None,
        })
        .expect("namespace response should serialize"),
        serde_json::to_value(RestListTablesResponse {
            identifiers: Vec::new(),
            next_page_token: None,
        })
        .expect("table response should serialize"),
        serde_json::to_value(RestListViewsResponse {
            identifiers: Vec::new(),
            next_page_token: None,
        })
        .expect("view response should serialize"),
    ] {
        assert!(value.get("next-page-token").is_some_and(serde_json::Value::is_null));
    }
}

#[tokio::test]
async fn namespace_exists_status_uses_head_rest_semantics() {
    let store = TestTableCatalogStore::default();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");

    assert_eq!(
        namespace_exists_status(&store, "warehouse", &namespace)
            .await
            .expect("missing namespace check should succeed"),
        StatusCode::NOT_FOUND
    );

    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");

    assert_eq!(
        namespace_exists_status(&store, "warehouse", &namespace)
            .await
            .expect("existing namespace check should succeed"),
        StatusCode::NO_CONTENT
    );
}

#[tokio::test]
async fn table_exists_status_uses_head_rest_semantics() {
    let store = TestTableCatalogStore::default();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");

    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");

    assert_eq!(
        table_exists_status(&store, "warehouse", &namespace, "events")
            .await
            .expect("missing table check should succeed"),
        StatusCode::NOT_FOUND
    );

    store
        .create_table(crate::table_catalog::TableEntry {
            vector_head_binding: None,
            vector_index_definition: None,
            vector_maintenance_binding: None,
            version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
            table_bucket: "warehouse".to_string(),
            namespace: namespace.public_name(),
            table: "events".to_string(),
            table_id: "table-id".to_string(),
            table_uuid: "table-uuid".to_string(),
            format: "ICEBERG".to_string(),
            format_version: 2,
            warehouse_location: "s3://warehouse/tables/table-id".to_string(),
            metadata_location: ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json"
                .to_string(),
            version_token: "token-v1".to_string(),
            generation: 1,
            state: crate::table_catalog::TableCatalogEntryState::Active,
            properties: BTreeMap::new(),
            created_at: None,
            updated_at: None,
        })
        .await
        .expect("table should be created");

    assert_eq!(
        table_exists_status(&store, "warehouse", &namespace, "events")
            .await
            .expect("existing table check should succeed"),
        StatusCode::NO_CONTENT
    );
}

#[test]
fn register_table_request_builds_initial_table_entry() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let request: RegisterTableRequest = serde_json::from_value(serde_json::json!({
            "name": "events",
            "metadata-location": "s3://warehouse/.rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json",
            "overwrite": false
        }))
        .expect("request should parse");

    let entry = table_entry_from_register_request("warehouse", &namespace, request).expect("table entry should build");

    assert_eq!(entry.table_bucket, "warehouse");
    assert_eq!(entry.namespace, "analytics");
    assert_eq!(entry.table, "events");
    assert_eq!(
        entry.metadata_location,
        ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json"
    );
    assert!(entry.properties.is_empty());
    assert_eq!(entry.generation, 1);
    assert!(!entry.version_token.is_empty());
}

#[test]
fn create_table_request_accepts_standard_iceberg_rest_shape() {
    let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {
                    "id": 1,
                    "name": "id",
                    "required": true,
                    "type": "long"
                }
            ]
        },
        "partition-spec": {
            "spec-id": 0,
            "fields": []
        },
        "write-order": {
            "order-id": 0,
            "fields": []
        },
        "properties": {
            "write.format.default": "parquet"
        }
    }))
    .expect("standard create table request should parse");

    assert_eq!(request.name, "events");
}

#[test]
fn create_table_assigns_positive_ids_to_spark_schema() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 0, "name": "id", "required": false, "type": "long"},
                {"id": 1, "name": "payload", "required": false, "type": "string"}
            ]
        },
        "partition-spec": {"spec-id": 0, "fields": []},
        "properties": {"owner": "spark"}
    }))
    .expect("Spark create table request should parse");

    let (_, metadata) = table_entry_from_create_table_request("warehouse", &namespace, request)
        .expect("catalog should assign positive field IDs");

    assert_eq!(metadata["schemas"][0]["fields"][0]["id"], 1);
    assert_eq!(metadata["schemas"][0]["fields"][1]["id"], 2);
    assert_eq!(metadata["last-column-id"], 2);
}

#[test]
fn create_table_assigns_fresh_id_to_negative_temporary_field_id() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events",
        "schema": {
            "type": "struct",
            "identifier-field-ids": [-1],
            "fields": [{"id": -1, "name": "id", "required": true, "type": "long"}]
        },
        "partition-spec": {
            "fields": [{"source-id": -1, "name": "id", "transform": "identity"}]
        },
        "write-order": {
            "fields": [{
                "source-id": -1,
                "transform": "identity",
                "direction": "asc",
                "null-order": "nulls-first"
            }]
        }
    }))
    .expect("create table request with a negative temporary field ID should parse");

    let (_, metadata) = table_entry_from_create_table_request("warehouse", &namespace, request)
        .expect("catalog should replace the negative temporary field ID");

    assert_eq!(metadata["schemas"][0]["fields"][0]["id"], 1);
    assert_eq!(metadata["schemas"][0]["identifier-field-ids"], serde_json::json!([1]));
    assert_eq!(metadata["partition-specs"][0]["fields"][0]["source-id"], 1);
    assert_eq!(metadata["sort-orders"][0]["fields"][0]["source-id"], 1);
    assert_eq!(metadata["last-column-id"], 1);
}

#[test]
fn create_table_request_honors_supported_format_version_property() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events_v1",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
        },
        "properties": {"format-version": "1"}
    }))
    .expect("v1 create table request should parse");

    let (entry, metadata) =
        table_entry_from_create_table_request("warehouse", &namespace, request).expect("v1 table metadata should be created");

    assert_eq!(entry.format_version, 1);
    assert_eq!(metadata["format-version"], 1);
    assert!(!entry.properties.contains_key("format-version"));
    assert!(metadata["properties"].get("format-version").is_none());
    assert!(metadata.get("schema").is_some());
    assert!(metadata.get("partition-spec").is_some());
    assert!(metadata.get("schemas").is_some());
    assert_eq!(metadata["current-schema-id"], 0);
    assert!(metadata.get("partition-specs").is_some());
    assert!(metadata.get("sort-orders").is_some());
    assert_eq!(metadata["sort-orders"][0]["order-id"], 0);
    assert_eq!(metadata["default-sort-order-id"], 0);
    assert!(metadata.get("last-sequence-number").is_none());
}

#[test]
fn catalog_assigns_read_only_schema_spec_and_sort_order_ids() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events",
        "schema": {
            "type": "struct",
            "schema-id": 41,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
        },
        "partition-spec": {
            "spec-id": 42,
            "fields": [{"source-id": 1, "name": "id", "transform": "identity"}]
        },
        "write-order": {
            "order-id": 43,
            "fields": [{
                "source-id": 1,
                "transform": "identity",
                "direction": "asc",
                "null-order": "nulls-first"
            }]
        },
        "properties": {}
    }))
    .expect("create table request should parse");
    let (_, metadata) =
        table_entry_from_create_table_request("warehouse", &namespace, request).expect("table metadata should be created");

    assert_eq!(metadata["schemas"][0]["schema-id"], 0);
    assert_eq!(metadata["current-schema-id"], 0);
    assert_eq!(metadata["partition-specs"][0]["spec-id"], 0);
    assert_eq!(metadata["partition-specs"][0]["fields"][0]["field-id"], 1000);
    assert_eq!(metadata["default-spec-id"], 0);
    assert_eq!(metadata["last-partition-id"], 1000);
    assert_eq!(metadata["sort-orders"][0]["order-id"], 1);
    assert_eq!(metadata["default-sort-order-id"], 1);

    let updated = apply_table_commit_updates_at(
        metadata,
        &[
            serde_json::json!({
                "action": "add-schema",
                "schema": {
                    "type": "struct",
                    "schema-id": 41,
                    "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
                }
            }),
            serde_json::json!({"action": "set-current-schema", "schema-id": -1}),
            serde_json::json!({
                "action": "add-spec",
                "spec": {
                    "spec-id": 42,
                    "fields": [
                        {"source-id": 1, "name": "id", "transform": "identity"},
                        {"source-id": 1, "name": "id_bucket", "transform": "bucket[16]"}
                    ]
                }
            }),
            serde_json::json!({"action": "set-default-spec", "spec-id": -1}),
            serde_json::json!({
                "action": "add-sort-order",
                "sort-order": {"order-id": 43, "fields": []}
            }),
            serde_json::json!({"action": "set-default-sort-order", "sort-order-id": -1}),
        ],
        "s3://warehouse/tables/table-id/metadata/v1.metadata.json",
        2,
    )
    .expect("catalog-assigned metadata IDs should apply");

    assert_eq!(updated["schemas"][1]["schema-id"], 1);
    assert_eq!(updated["current-schema-id"], 1);
    assert_eq!(updated["partition-specs"][1]["spec-id"], 1);
    assert_eq!(updated["partition-specs"][1]["fields"][0]["field-id"], 1000);
    assert_eq!(updated["partition-specs"][1]["fields"][1]["field-id"], 1001);
    assert_eq!(updated["default-spec-id"], 1);
    assert_eq!(updated["last-partition-id"], 1001);
    assert_eq!(updated["sort-orders"].as_array().map(Vec::len), Some(2));
    assert_eq!(updated["sort-orders"][0]["order-id"], 1);
    assert_eq!(updated["sort-orders"][1]["order-id"], 0);
    assert_eq!(updated["default-sort-order-id"], 0);
}

#[test]
fn create_table_assigns_fresh_schema_field_ids_and_rewrites_references() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events",
        "schema": {
            "type": "struct",
            "schema-id": 41,
            "identifier-field-ids": [0],
            "fields": [
                {"id": 0, "name": "id", "required": true, "type": "long"},
                {
                    "id": 10,
                    "name": "details",
                    "required": false,
                    "type": {
                        "type": "struct",
                        "fields": [{"id": 11, "name": "category", "required": false, "type": "string"}]
                    }
                },
                {
                    "id": 20,
                    "name": "tags",
                    "required": false,
                    "type": {
                        "type": "list",
                        "element-id": 21,
                        "element-required": false,
                        "element": "string"
                    }
                },
                {
                    "id": 30,
                    "name": "attributes",
                    "required": false,
                    "type": {
                        "type": "map",
                        "key-id": 31,
                        "key": "string",
                        "value-id": 32,
                        "value-required": false,
                        "value": {
                            "type": "struct",
                            "fields": [{"id": 33, "name": "score", "required": false, "type": "int"}]
                        }
                    }
                }
            ]
        },
        "partition-spec": {
            "spec-id": 42,
            "fields": [{"source-id": 0, "name": "id", "transform": "identity"}]
        },
        "write-order": {
            "order-id": 43,
            "fields": [{
                "source-id": 11,
                "transform": "identity",
                "direction": "asc",
                "null-order": "nulls-first"
            }]
        }
    }))
    .expect("create table request should parse");

    let (_, metadata) =
        table_entry_from_create_table_request("warehouse", &namespace, request).expect("catalog should assign fresh field IDs");

    let schema = &metadata["schemas"][0];
    assert_eq!(schema["fields"][0]["id"], 1);
    assert_eq!(schema["fields"][1]["id"], 2);
    assert_eq!(schema["fields"][2]["id"], 3);
    assert_eq!(schema["fields"][3]["id"], 4);
    assert_eq!(schema["fields"][1]["type"]["fields"][0]["id"], 5);
    assert_eq!(schema["fields"][2]["type"]["element-id"], 6);
    assert_eq!(schema["fields"][3]["type"]["key-id"], 7);
    assert_eq!(schema["fields"][3]["type"]["value-id"], 8);
    assert_eq!(schema["fields"][3]["type"]["value"]["fields"][0]["id"], 9);
    assert_eq!(schema["identifier-field-ids"], serde_json::json!([1]));
    assert_eq!(metadata["last-column-id"], 9);
    assert_eq!(metadata["partition-specs"][0]["fields"][0]["source-id"], 1);
    assert_eq!(metadata["sort-orders"][0]["fields"][0]["source-id"], 5);
}

#[test]
fn create_table_rejects_duplicate_temporary_schema_field_ids() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events",
        "schema": {
            "type": "struct",
            "fields": [
                {"id": 0, "name": "id", "required": false, "type": "long"},
                {"id": 0, "name": "payload", "required": false, "type": "string"}
            ]
        }
    }))
    .expect("create table request should parse");

    let error = table_entry_from_create_table_request("warehouse", &namespace, request)
        .expect_err("duplicate temporary field IDs must be rejected");

    assert_eq!(error.message(), Some("duplicate create schema field id 0"));
}

#[test]
fn create_table_rejects_excessive_schema_nesting() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let mut field_type = serde_json::Value::from("long");
    for element_id in 1..=crate::table_catalog::ICEBERG_MAX_SCHEMA_NESTING_DEPTH + 1 {
        field_type = serde_json::json!({
            "type": "list",
            "element-id": element_id,
            "element-required": false,
            "element": field_type
        });
    }
    let request = CreateTableRequest {
        name: "events".to_string(),
        location: None,
        schema: serde_json::json!({
            "type": "struct",
            "fields": [{"id": 0, "name": "nested", "required": false, "type": field_type}]
        }),
        partition_spec: None,
        write_order: None,
        stage_create: false,
        properties: BTreeMap::new(),
    };

    let error = table_entry_from_create_table_request("warehouse", &namespace, request)
        .expect_err("excessively nested create schemas must be rejected");

    assert_eq!(error.message(), Some("create schema exceeds the maximum nesting depth"));
}

#[test]
fn standard_commit_binds_new_specs_and_sort_orders_to_current_schema() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
        },
        "properties": {}
    }))
    .expect("create table request should parse");
    let (_, metadata) =
        table_entry_from_create_table_request("warehouse", &namespace, request).expect("table metadata should be created");
    let schema_updates = [
        serde_json::json!({
            "action": "add-schema",
            "schema": {"type": "struct", "schema-id": 1, "fields": []}
        }),
        serde_json::json!({"action": "set-current-schema", "schema-id": -1}),
    ];

    let mut spec_updates = schema_updates.to_vec();
    spec_updates.push(serde_json::json!({
        "action": "add-spec",
        "spec": {
            "spec-id": 1,
            "fields": [{"source-id": 1, "name": "id", "transform": "identity"}]
        }
    }));
    apply_table_commit_updates_at(
        metadata.clone(),
        &spec_updates,
        "s3://warehouse/tables/table-id/metadata/v1.metadata.json",
        2,
    )
    .expect_err("a new partition spec must bind to the current schema");
    spec_updates[2]["spec"]["fields"][0]["transform"] = serde_json::Value::from("void");
    apply_table_commit_updates_at(
        metadata.clone(),
        &spec_updates,
        "s3://warehouse/tables/table-id/metadata/v1.metadata.json",
        2,
    )
    .expect("a void partition field may retain a source removed from the current schema");

    let mut sort_updates = schema_updates.to_vec();
    sort_updates.push(serde_json::json!({
        "action": "add-sort-order",
        "sort-order": {
            "order-id": 1,
            "fields": [{
                "source-id": 1,
                "transform": "identity",
                "direction": "asc",
                "null-order": "nulls-first"
            }]
        }
    }));
    apply_table_commit_updates_at(metadata, &sort_updates, "s3://warehouse/tables/table-id/metadata/v1.metadata.json", 2)
        .expect_err("a new sort order must bind to the current schema");

    let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events_v1",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
        },
        "properties": {"format-version": "1"}
    }))
    .expect("v1 create table request should parse");
    let (_, v1_metadata) =
        table_entry_from_create_table_request("warehouse", &namespace, request).expect("v1 table metadata should be created");
    spec_updates[2]["spec"]["fields"][0]["transform"] = serde_json::Value::from("identity");
    apply_table_commit_updates_at(
        v1_metadata.clone(),
        &spec_updates,
        "s3://warehouse/tables/table-id/metadata/v1.metadata.json",
        2,
    )
    .expect_err("a new v1 partition spec must bind to the updated current schema");
    apply_table_commit_updates_at(
        v1_metadata.clone(),
        &sort_updates,
        "s3://warehouse/tables/table-id/metadata/v1.metadata.json",
        2,
    )
    .expect_err("a new v1 sort order must bind to the updated current schema");

    let mut singular_v1_metadata = v1_metadata.clone();
    let singular_v1_object = singular_v1_metadata
        .as_object_mut()
        .expect("v1 table metadata should be an object");
    for field in [
        "schemas",
        "current-schema-id",
        "partition-specs",
        "default-spec-id",
        "last-partition-id",
        "sort-orders",
        "default-sort-order-id",
    ] {
        singular_v1_object.remove(field);
    }
    let singular_v1_updates = [
        serde_json::json!({
            "action": "add-schema",
            "schema": {
                "type": "struct",
                "schema-id": 1,
                "fields": [{"id": 2, "name": "category", "required": true, "type": "string"}]
            }
        }),
        serde_json::json!({
            "action": "add-spec",
            "spec": {
                "spec-id": 1,
                "fields": [{"source-id": 1, "name": "id", "transform": "identity"}]
            }
        }),
    ];
    let singular_v1_updated = apply_table_commit_updates_at(
        singular_v1_metadata,
        &singular_v1_updates,
        "s3://warehouse/tables/table-id/metadata/v1.metadata.json",
        2,
    )
    .expect("a singular v1 table may add schema history without changing its current schema");
    assert_eq!(singular_v1_updated["current-schema-id"], 0);
    assert_eq!(singular_v1_updated["schema"]["schema-id"], 0);

    let valid_v1_updates = [
        serde_json::json!({
            "action": "add-schema",
            "schema": {
                "type": "struct",
                "schema-id": 1,
                "fields": [{"id": 2, "name": "category", "required": true, "type": "string"}]
            }
        }),
        serde_json::json!({"action": "set-current-schema", "schema-id": -1}),
        serde_json::json!({
            "action": "add-spec",
            "spec": {
                "spec-id": 1,
                "fields": [{"source-id": 2, "name": "category", "transform": "identity"}]
            }
        }),
    ];
    apply_table_commit_updates_at(
        v1_metadata,
        &valid_v1_updates,
        "s3://warehouse/tables/table-id/metadata/v1.metadata.json",
        2,
    )
    .expect("a new v1 partition spec may bind to a field in the updated current schema");
}

#[test]
fn last_added_table_ids_require_a_preceding_add_update() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
        },
        "properties": {}
    }))
    .expect("create table request should parse");
    let (_, metadata) =
        table_entry_from_create_table_request("warehouse", &namespace, request).expect("table metadata should be created");
    let invalid_update_sequences = [
        vec![
            serde_json::json!({"action": "set-current-schema", "schema-id": -1}),
            serde_json::json!({
                "action": "add-schema",
                "schema": {"type": "struct", "schema-id": 1, "fields": []}
            }),
        ],
        vec![
            serde_json::json!({"action": "set-default-spec", "spec-id": -1}),
            serde_json::json!({
                "action": "add-spec",
                "spec": {"spec-id": 1, "fields": []}
            }),
        ],
        vec![
            serde_json::json!({"action": "set-default-sort-order", "sort-order-id": -1}),
            serde_json::json!({
                "action": "add-sort-order",
                "sort-order": {"order-id": 1, "fields": []}
            }),
        ],
    ];

    for updates in invalid_update_sequences {
        let error = apply_table_commit_updates_at(
            metadata.clone(),
            &updates,
            "s3://warehouse/tables/table-id/metadata/v1.metadata.json",
            2,
        )
        .expect_err("a later add update must not satisfy an earlier -1 reference");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert!(
            error
                .message()
                .is_some_and(|message| message.contains("requires a preceding"))
        );
    }
}

#[test]
fn create_table_counts_collection_ids_in_last_column_id() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {
                    "id": 1,
                    "name": "items",
                    "required": true,
                    "type": {
                        "type": "list",
                        "element-id": 7,
                        "element-required": true,
                        "element": "long"
                    }
                },
                {
                    "id": 2,
                    "name": "lookup",
                    "required": true,
                    "type": {
                        "type": "map",
                        "key-id": 8,
                        "key": "string",
                        "value-id": 9,
                        "value-required": false,
                        "value": "string"
                    }
                }
            ]
        }
    }))
    .expect("create table request should parse");

    let (_, metadata) =
        table_entry_from_create_table_request("warehouse", &namespace, request).expect("table metadata should be created");

    let schema = &metadata["schemas"][0];
    assert_eq!(schema["fields"][0]["type"]["element-id"], 3);
    assert_eq!(schema["fields"][1]["type"]["key-id"], 4);
    assert_eq!(schema["fields"][1]["type"]["value-id"], 5);
    assert_eq!(metadata["last-column-id"], 5);
}

#[test]
fn commit_table_request_accepts_standard_iceberg_rest_shape() {
    let request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [
            {
                "type": "assert-table-uuid",
                "uuid": "table-uuid"
            }
        ],
        "updates": [
            {
                "action": "set-properties",
                "updates": {
                    "owner": "lakehouse"
                }
            }
        ]
    }))
    .expect("standard commit table request should parse");

    assert_eq!(request.requirements.len(), 1);
}

#[tokio::test]
async fn commit_request_readers_require_standard_arrays_and_preserve_legacy_pointer_shapes() {
    let table_error = read_rest_commit_table_request(Body::from("{}".to_string()))
        .await
        .expect_err("standard table commits must include requirements and updates");
    assert_eq!(table_error.code(), &S3ErrorCode::InvalidRequest);

    let table = read_rest_commit_table_request(Body::from(r#"{"requirements":[],"updates":[]}"#.to_string()))
        .await
        .expect("standard table commits may provide empty requirements and updates");
    assert!(table.requirements.is_empty());
    assert!(table.updates.is_empty());

    let legacy_table = read_rest_commit_table_request(Body::from(
        r#"{"expected-version-token":"token-v1","expected-metadata-location":"s3://warehouse/tables/table-id/metadata/v1.metadata.json","new-metadata-location":"s3://warehouse/tables/table-id/metadata/v2.metadata.json"}"#
            .to_string(),
    ))
    .await
    .expect("legacy pointer commits may omit standard arrays");
    assert_eq!(
        legacy_table.new_metadata_location.as_deref(),
        Some("s3://warehouse/tables/table-id/metadata/v2.metadata.json")
    );

    let mixed_table = read_rest_commit_table_request(Body::from(
        r#"{"expected-version-token":"token-v1","new-metadata-location":"s3://warehouse/tables/table-id/metadata/v2.metadata.json","requirements":[],"updates":[{"action":"set-properties","updates":{"owner":"lakehouse"}}]}"#
            .to_string(),
    ))
    .await
    .expect_err("legacy pointer commits must not silently discard standard updates");
    assert_eq!(mixed_table.code(), &S3ErrorCode::InvalidRequest);

    let view_error = read_rest_commit_view_request(Body::from("{}".to_string()))
        .await
        .expect_err("standard view commits must include updates");
    assert_eq!(view_error.code(), &S3ErrorCode::InvalidRequest);

    let view = read_rest_commit_view_request(Body::from(r#"{"updates":[]}"#.to_string()))
        .await
        .expect("standard view commits may omit requirements");
    assert!(view.requirements.is_empty());
    assert!(view.updates.is_empty());

    let legacy_view = read_rest_commit_view_request(Body::from(
        r#"{"commit-id":"legacy-view-update","new-metadata-location":"s3://warehouse/views/view-id/metadata/v2.metadata.json"}"#
            .to_string(),
    ))
    .await
    .expect("legacy view pointer commits may omit standard updates");
    assert_eq!(legacy_view._commit_id.as_deref(), Some("legacy-view-update"));
}

#[test]
fn register_overwrite_returns_iceberg_unsupported_error() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let register_error = table_entry_from_register_request(
        "warehouse",
        &namespace,
        RegisterTableRequest {
            name: "events".to_string(),
            metadata_location: "s3://warehouse/metadata/00001.metadata.json".to_string(),
            overwrite: true,
        },
    )
    .expect_err("register overwrite should remain unsupported");
    assert_eq!(register_error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_UNSUPPORTED_OPERATION.into()));
    assert_eq!(register_error.status_code(), Some(StatusCode::NOT_ACCEPTABLE));
}

#[test]
fn standard_commit_ids_use_uuid_for_metadata_file_when_provided() {
    let commit_id = "11111111-1111-4111-8111-111111111111";
    assert_eq!(
        standard_commit_ids(Some(commit_id.to_string())),
        (commit_id.to_string(), commit_id.to_string())
    );
}

#[test]
fn standard_commit_ids_generate_metadata_hash_for_non_uuid_client_id() {
    let (commit_id, metadata_file_token) = standard_commit_ids(Some("commit-1".to_string()));

    assert_eq!(commit_id, "commit-1");
    assert_ne!(metadata_file_token, commit_id);
    assert_eq!(metadata_file_token, table_catalog_path_hash("commit-1"));
}

#[test]
fn format_upgrade_assigns_v1_snapshot_sequences_and_rejects_v3() {
    let mut metadata = serde_json::json!({
        "format-version": 1,
        "table-uuid": "table-uuid",
        "location": "s3://warehouse/tables/table-id",
        "last-updated-ms": 1,
        "last-column-id": 1,
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
        },
        "partition-spec": [{"source-id": 1, "name": "id", "transform": "identity"}],
        "snapshots": [{
            "snapshot-id": 10,
            "timestamp-ms": 1,
            "manifests": ["s3://warehouse/tables/table-id/metadata/manifest-10.avro"],
            "summary": {"operation": "append"}
        }]
    });

    apply_upgrade_format_version_update(
        &mut metadata,
        &serde_json::json!({"action": "upgrade-format-version", "format-version": 2}),
    )
    .expect("v1 metadata should upgrade to v2");
    crate::table_catalog::synchronize_table_metadata_version_fields(&mut metadata)
        .expect("upgraded metadata fields should synchronize");

    assert_eq!(metadata["snapshots"][0]["sequence-number"], 0);
    assert_eq!(metadata["partition-specs"][0]["fields"][0]["field-id"], 1000);
    assert_eq!(metadata["last-partition-id"], 1000);
    crate::table_catalog::validate_supported_table_metadata(&metadata).expect("upgraded metadata should satisfy the v2 contract");

    let error = apply_upgrade_format_version_update(
        &mut metadata,
        &serde_json::json!({"action": "upgrade-format-version", "format-version": 3}),
    )
    .expect_err("format version 3 is not supported");
    assert_eq!(error.status_code(), Some(StatusCode::NOT_ACCEPTABLE));
}

#[tokio::test]
async fn create_table_response_writes_initial_metadata_for_standard_request() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");

    let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {
                    "id": 1,
                    "name": "id",
                    "required": true,
                    "type": "long"
                }
            ]
        },
        "properties": {
            "write.format.default": "parquet"
        }
    }))
    .expect("standard create table request should parse");

    let commit_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let response = create_table_response(&store, &commit_backend, "warehouse", &namespace, request, true)
        .await
        .expect("table should be created");

    assert_eq!(response.metadata["format-version"], 2);
    assert_eq!(response.metadata["current-schema-id"], 0);
    assert_eq!(response.metadata["default-spec-id"], 0);
    assert_eq!(response.metadata["default-sort-order-id"], 0);
    assert_eq!(
        response.metadata["properties"]["write.format.default"],
        serde_json::Value::String("parquet".to_string())
    );
    let entry = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    assert_eq!(
        response.metadata_location,
        Some(format!(
            "s3://warehouse/.rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001-{}.metadata.json",
            entry.table_id
        ))
    );
    assert_eq!(response.metadata["table-uuid"], entry.table_uuid);
    assert!(
        metadata_backend
            .object_exists("warehouse", &entry.metadata_location)
            .await
            .expect("metadata object lookup should succeed")
    );
}

#[tokio::test]
async fn create_table_holds_bucket_fence_from_metadata_write_through_registration() {
    let store = Arc::new(TestTableCatalogStore::default());
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let metadata_backend = TestTableCatalogObjectBackend {
        put_object_barrier: Some(Arc::clone(&barrier)),
        ..TestTableCatalogObjectBackend::content_addressed()
    };
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(store.as_ref(), "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        store.as_ref(),
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let request = serde_json::from_value::<CreateTableRequest>(serde_json::json!({
        "name": "events",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
        }
    }))
    .expect("create table request should parse");

    let create_store = Arc::clone(&store);
    let create_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let create_namespace = namespace.clone();
    let create = tokio::spawn(async move {
        create_table_response(create_store.as_ref(), &create_backend, "warehouse", &create_namespace, request, true).await
    });
    tokio::time::timeout(StdDuration::from_secs(2), async {
        while metadata_backend.state.lock().await.objects.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("initial metadata write should reach its publication pause");

    let bucket_lock = crate::table_catalog::default_table_bucket_publication_lock_path();
    assert!(
        metadata_backend.write_lock_is_held("warehouse", &bucket_lock).await,
        "first publication must fence data-plane writers before initial metadata is visible"
    );
    metadata_backend.lock_attempts.lock().await.clear();
    let writer_backend = metadata_backend.clone();
    let writer_lock = bucket_lock.clone();
    let writer = tokio::spawn(async move {
        crate::table_catalog::TableCatalogObjectBackend::acquire_read_lock(&writer_backend, "warehouse", &writer_lock).await
    });
    metadata_backend.wait_for_lock_attempts(1).await;
    assert!(!writer.is_finished(), "a first-publication writer must wait until registration finishes");

    barrier.wait().await;
    tokio::time::timeout(StdDuration::from_secs(2), create)
        .await
        .expect("table creation should complete")
        .expect("table creation task should join")
        .expect("table creation should succeed");
    tokio::time::timeout(StdDuration::from_secs(2), writer)
        .await
        .expect("writer should continue after registration")
        .expect("writer task should join")
        .expect("writer lock acquisition should succeed");
    assert!(
        store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("table lookup should succeed")
            .is_some(),
        "table must become visible before the bucket fence is released"
    );
}

#[tokio::test]
async fn create_view_holds_publication_fences_from_metadata_write_through_registration() {
    let pause = TestCatalogPublishPause::default();
    let store = Arc::new(TestTableCatalogStore {
        create_view_pause: Some(pause.clone()),
        ..Default::default()
    });
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let metadata_backend = TestTableCatalogObjectBackend {
        put_object_barrier: Some(Arc::clone(&barrier)),
        ..Default::default()
    };
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(store.as_ref(), "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        store.as_ref(),
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let request = serde_json::from_value::<CreateViewRequest>(serde_json::json!({
        "name": "recent_events",
        "schema": {"type": "struct", "fields": []},
        "view-version": {
            "version-id": 1,
            "timestamp-ms": 1,
            "schema-id": 0,
            "summary": {},
            "default-namespace": ["analytics"],
            "representations": [{"type": "sql", "sql": "SELECT 1", "dialect": "spark"}]
        }
    }))
    .expect("create view request should parse");

    let create_store = Arc::clone(&store);
    let create_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let create_namespace = namespace.clone();
    let create = tokio::spawn(async move {
        create_view_response(create_store.as_ref(), &create_backend, "warehouse", &create_namespace, request, true).await
    });
    tokio::time::timeout(StdDuration::from_secs(2), async {
        while metadata_backend.state.lock().await.objects.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("initial view metadata write should reach its publication pause");

    let bucket_lock = crate::table_catalog::default_table_bucket_publication_lock_path();
    assert!(
        metadata_backend.write_lock_is_held("warehouse", &bucket_lock).await,
        "view publication must fence data-plane writers before initial metadata is visible"
    );
    barrier.wait().await;
    tokio::time::timeout(StdDuration::from_secs(2), pause.wait_started())
        .await
        .expect("view creation should reach catalog publication");

    let view_name = crate::table_catalog::IdentifierSegment::parse("recent_events").expect("view should parse");
    let view_lock = crate::table_catalog::default_table_publication_lock_path(&namespace, &view_name);
    assert!(
        metadata_backend.write_lock_is_held("warehouse", &bucket_lock).await,
        "view creation must retain the bucket fence until catalog publication"
    );
    assert!(
        metadata_backend.write_lock_is_held("warehouse", &view_lock).await,
        "view creation must hold the view publication fence before registration"
    );
    assert!(
        store
            .load_view("warehouse", "analytics", "recent_events")
            .await
            .expect("view lookup should succeed")
            .is_none(),
        "the view must remain invisible before catalog publication"
    );

    metadata_backend.lock_attempts.lock().await.clear();
    let writer_backend = metadata_backend.clone();
    let writer_lock = bucket_lock.clone();
    let writer = tokio::spawn(async move {
        crate::table_catalog::TableCatalogObjectBackend::acquire_read_lock(&writer_backend, "warehouse", &writer_lock).await
    });
    metadata_backend.wait_for_lock_attempts(1).await;
    assert!(!writer.is_finished(), "a data-plane writer must wait for view registration");

    pause.release();
    tokio::time::timeout(StdDuration::from_secs(2), create)
        .await
        .expect("view creation should complete")
        .expect("view creation task should join")
        .expect("view creation should succeed");
    tokio::time::timeout(StdDuration::from_secs(2), writer)
        .await
        .expect("writer should continue after view registration")
        .expect("writer task should join")
        .expect("writer lock acquisition should succeed");
    assert!(
        store
            .load_view("warehouse", "analytics", "recent_events")
            .await
            .expect("view lookup should succeed")
            .is_some(),
        "the view must become visible after catalog publication"
    );
}

#[tokio::test]
async fn object_create_table_response_recreates_renamed_source_without_relocking_or_crossing_identities() {
    for destination in ["analytics", "curated"] {
        let backend = TestTableCatalogObjectBackend {
            reject_reads_while_write_locked: true,
            ..TestTableCatalogObjectBackend::content_addressed()
        };
        let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
        let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
        create_standard_events_table(&store, &backend, &namespace).await;
        let first = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
        let initial_metadata = backend
            .read_object("warehouse", &first.metadata_location)
            .await
            .unwrap()
            .unwrap();
        let commit_id = "11111111-1111-4111-8111-111111111111";
        let first_commit = standard_commit_table_response(
            &store,
            &trusted_table_commit_backend(&backend),
            "warehouse",
            &namespace,
            "events",
            standard_property_commit_request(commit_id, &first.table_uuid, "original"),
        )
        .await
        .expect("original table should commit before rename");
        let first_commit_object = table_metadata_location_for_catalog("warehouse", &first_commit.metadata_location).unwrap();
        let committed_metadata = backend.read_object("warehouse", &first_commit_object).await.unwrap().unwrap();
        if destination != "analytics" {
            create_namespace_response(
                &store,
                "warehouse",
                CreateNamespaceRequest {
                    namespace: vec![destination.to_string()],
                    properties: BTreeMap::new(),
                },
                true,
            )
            .await
            .unwrap();
        }
        store
            .rename_table("warehouse", "analytics", "events", destination, "events_v2")
            .await
            .unwrap();
        let restarted = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
        let renamed = restarted
            .load_table("warehouse", destination, "events_v2")
            .await
            .unwrap()
            .unwrap();
        let original_receipt = restarted
            .get_commit_by_id("warehouse", &renamed.table_id, commit_id)
            .await
            .unwrap()
            .unwrap();
        let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
            "name": "events",
            "schema": {"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"}
            ]}
        }))
        .unwrap();
        let response = create_table_response(
            &restarted,
            &TableCommitObjectBackend::trusted(backend.clone()),
            "warehouse",
            &namespace,
            request,
            true,
        )
        .await
        .expect("source recreation should publish without re-locking its tombstone");
        let recreated = restarted
            .load_table("warehouse", "analytics", "events")
            .await
            .unwrap()
            .unwrap();
        assert_ne!(recreated.table_id, renamed.table_id);
        assert_ne!(recreated.table_uuid, renamed.table_uuid);
        assert_ne!(recreated.warehouse_location, renamed.warehouse_location);
        assert_ne!(recreated.metadata_location, renamed.metadata_location);
        assert_ne!(recreated.metadata_location, first.metadata_location);
        assert_eq!(response.metadata["table-uuid"], recreated.table_uuid);
        assert_eq!(response.metadata["location"], recreated.warehouse_location);
        let published = backend
            .read_object("warehouse", &recreated.metadata_location)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&published.data).unwrap(), response.metadata);
        let second_commit = standard_commit_table_response(
            &restarted,
            &trusted_table_commit_backend(&backend),
            "warehouse",
            &namespace,
            "events",
            standard_property_commit_request(commit_id, &recreated.table_uuid, "replacement"),
        )
        .await
        .expect("recreated table should commit with its own scoped receipt and metadata");
        let fresh = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
        let advanced = fresh.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
        assert_eq!(advanced.generation, recreated.generation + 1);
        assert_ne!(advanced.version_token, recreated.version_token);
        assert_eq!(
            table_metadata_location_for_client("warehouse", &advanced.metadata_location),
            second_commit.metadata_location
        );
        assert_eq!(second_commit.metadata["table-uuid"], recreated.table_uuid);
        assert_eq!(second_commit.metadata["properties"]["owner"], "replacement");
        assert_ne!(second_commit.metadata_location, first_commit.metadata_location);
        assert_eq!(
            fresh.load_table("warehouse", destination, "events_v2").await.unwrap(),
            Some(renamed.clone())
        );
        assert_eq!(
            fresh
                .get_commit_by_id("warehouse", &renamed.table_id, commit_id)
                .await
                .unwrap(),
            Some(original_receipt)
        );
        let replacement_receipt = fresh
            .get_commit_by_id("warehouse", &recreated.table_id, commit_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replacement_receipt.table_id, recreated.table_id);
        assert_eq!(replacement_receipt.new_metadata_location, advanced.metadata_location);
        assert_eq!(
            backend.read_object("warehouse", &first.metadata_location).await.unwrap(),
            Some(initial_metadata)
        );
        assert_eq!(
            backend.read_object("warehouse", &first_commit_object).await.unwrap(),
            Some(committed_metadata)
        );
        drop_table_in_store(&fresh, "warehouse", &namespace, "events").await.unwrap();
        let destination_namespace = crate::table_catalog::Namespace::parse(destination).unwrap();
        drop_table_in_store(&fresh, "warehouse", &destination_namespace, "events_v2")
            .await
            .unwrap();
        drop_namespace_in_store(&fresh, "warehouse", "analytics").await.unwrap();
        if destination != "analytics" {
            drop_namespace_in_store(&fresh, "warehouse", destination).await.unwrap();
        }
    }
}

#[tokio::test]
async fn create_table_response_recreates_dropped_identifier_without_overwriting_retained_metadata() {
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(metadata_backend.clone());
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let first_entry = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("first table lookup should succeed")
        .expect("first table should exist");
    let retained_initial = metadata_backend
        .read_object("warehouse", &first_entry.metadata_location)
        .await
        .expect("first metadata lookup should succeed")
        .expect("first metadata should exist");

    let commit_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "commit-id": "11111111-1111-4111-8111-111111111111",
        "updates": [
            {
                "action": "set-properties",
                "updates": {
                    "owner": "first-table"
                }
            }
        ]
    }))
    .expect("standard commit request should parse");
    standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        commit_request,
    )
    .await
    .expect("first table metadata commit should succeed");
    let first_committed_entry = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("committed table lookup should succeed")
        .expect("committed table should exist");

    drop_table_in_store(&store, "warehouse", &namespace, "events")
        .await
        .expect("first table should drop");
    drop_namespace_in_store(&store, "warehouse", "analytics")
        .await
        .expect("first namespace should drop");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be recreated");

    let create_request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {
                    "id": 1,
                    "name": "id",
                    "required": true,
                    "type": "long"
                }
            ]
        }
    }))
    .expect("recreate table request should parse");
    let commit_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let second = create_table_response(&store, &commit_backend, "warehouse", &namespace, create_request, true)
        .await
        .expect("dropped table identifier should be reusable");
    let second_entry = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("recreated table lookup should succeed")
        .expect("recreated table should exist");

    assert_ne!(first_entry.table_id, second_entry.table_id);
    assert_ne!(first_entry.table_uuid, second_entry.table_uuid);
    assert_ne!(first_entry.metadata_location, second_entry.metadata_location);
    assert_ne!(first_committed_entry.metadata_location, second_entry.metadata_location);
    assert_eq!(second.metadata["table-uuid"], second_entry.table_uuid);
    assert_eq!(second.metadata["metadata-log"], serde_json::json!([]));
    assert_eq!(
        metadata_backend
            .read_object("warehouse", &first_entry.metadata_location)
            .await
            .expect("retained metadata lookup should succeed")
            .expect("retained metadata should still exist")
            .data,
        retained_initial.data
    );
    assert!(
        metadata_backend
            .object_exists("warehouse", &first_committed_entry.metadata_location)
            .await
            .expect("committed metadata lookup should succeed")
    );
    assert!(
        metadata_backend
            .object_exists("warehouse", &second_entry.metadata_location)
            .await
            .expect("recreated metadata lookup should succeed")
    );

    let second_commit = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        standard_property_commit_request("11111111-1111-4111-8111-111111111111", &second_entry.table_uuid, "second-table"),
    )
    .await
    .expect("recreated table should use a scoped metadata path when retained metadata occupies the normal path");
    assert!(second_commit.metadata_location.ends_with(&table_scoped_metadata_file_name(
        2,
        &second_entry.table_id,
        "11111111-1111-4111-8111-111111111111"
    )));
    assert_eq!(second_commit.metadata["table-uuid"], second_entry.table_uuid);
    assert_eq!(second_commit.metadata["properties"]["owner"], "second-table");
}

#[tokio::test]
async fn concurrent_create_table_responses_keep_one_catalog_winner_with_distinct_metadata() {
    let catalog_backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(catalog_backend);
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let create_request = || {
        serde_json::from_value::<CreateTableRequest>(serde_json::json!({
            "name": "events",
            "schema": {
                "type": "struct",
                "schema-id": 0,
                "fields": [
                    {
                        "id": 1,
                        "name": "id",
                        "required": true,
                        "type": "long"
                    }
                ]
            }
        }))
        .expect("concurrent create table request should parse")
    };

    let first_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let second_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let (first, second) = tokio::join!(
        create_table_response(&store, &first_backend, "warehouse", &namespace, create_request(), true,),
        create_table_response(&store, &second_backend, "warehouse", &namespace, create_request(), true,)
    );
    assert_ne!(first.is_ok(), second.is_ok(), "exactly one concurrent create should succeed");
    let (winner, loser) = match (first, second) {
        (Ok(winner), Err(loser)) | (Err(loser), Ok(winner)) => (winner, loser),
        _ => unreachable!("success count was checked above"),
    };
    assert!(format!("{loser:?}").contains("AlreadyExistsException"));

    let tables = store
        .list_tables("warehouse", "analytics")
        .await
        .expect("table listing should succeed");
    assert_eq!(tables.len(), 1);
    let winner_entry = &tables[0];
    assert_eq!(
        winner.metadata_location,
        Some(table_metadata_location_for_client("warehouse", &winner_entry.metadata_location))
    );
    let metadata_prefix = winner_entry
        .metadata_location
        .rsplit_once('/')
        .map(|(prefix, _)| format!("{prefix}/"))
        .expect("metadata location should contain a file name");
    // Both creates wrote a distinct initial metadata file under their own
    // fresh table id; the loser's registration failed before any catalog
    // write, so its file was removed again and only the winner's remains.
    let metadata_objects = metadata_backend
        .list_objects("warehouse", &metadata_prefix)
        .await
        .expect("metadata listing should succeed");
    assert_eq!(metadata_objects, vec![winner_entry.metadata_location.clone()]);
    let state = metadata_backend.state.lock().await;
    let written = state
        .put_attempts
        .keys()
        .filter(|(bucket, object)| bucket == "warehouse" && object.starts_with(&metadata_prefix))
        .map(|(_, object)| object.clone())
        .collect::<Vec<_>>();
    assert_eq!(written.len(), 2, "each create wrote its own initial metadata file: {written:?}");
    let removed = state
        .delete_attempts
        .keys()
        .filter(|(bucket, object)| bucket == "warehouse" && object.starts_with(&metadata_prefix))
        .map(|(_, object)| object.clone())
        .collect::<Vec<_>>();
    assert_eq!(removed.len(), 1, "only the loser's file is removed: {removed:?}");
    assert_ne!(removed[0], winner_entry.metadata_location);
    assert!(written.contains(&removed[0]));
    drop(state);

    let metadata = metadata_backend
        .read_object("warehouse", &winner_entry.metadata_location)
        .await
        .expect("metadata lookup should succeed")
        .expect("metadata object should exist");
    let metadata: serde_json::Value = serde_json::from_slice(&metadata.data).expect("metadata object should contain JSON");
    assert_eq!(metadata["table-uuid"].as_str(), Some(winner_entry.table_uuid.as_str()));
}

#[tokio::test]
async fn staged_create_commit_accepts_initial_snapshot_for_spark_ctas() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let commit_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let staged = create_table_response(&store, &commit_backend, "warehouse", &namespace, staged_events_create_request(), true)
        .await
        .expect("stage-create should succeed");
    let table_location = staged.metadata["location"]
        .as_str()
        .expect("table location should be present");
    let manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let data_file = format!("{table_location}/data/part-10.parquet");
    seed_test_snapshot_manifest(&metadata_backend, "warehouse", &manifest_list, 10, 1, &[(&data_file, 0, 1, 10, 1)]).await;

    let committed = commit_table_response(
        &store,
        &commit_backend,
        "warehouse",
        &namespace,
        "events",
        staged_create_commit_request(
            &staged.metadata,
            [
                serde_json::json!({
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 10,
                        "sequence-number": 1,
                        "timestamp-ms": 1234,
                        "manifest-list": manifest_list,
                        "summary": {"operation": "append"}
                    }
                }),
                serde_json::json!({
                    "action": "set-snapshot-ref",
                    "ref-name": "main",
                    "snapshot-id": 10,
                    "type": "branch"
                }),
            ],
        ),
    )
    .await
    .expect("Spark CTAS-style create commit should succeed");

    assert_eq!(committed.metadata["current-snapshot-id"], 10);
    assert_eq!(committed.metadata["last-sequence-number"], 1);
    assert_eq!(committed.metadata["refs"]["main"]["snapshot-id"], 10);
}

#[test]
fn staged_create_commit_defaults_to_format_version_two_without_upgrade() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let (_, staged_metadata) = table_entry_from_create_table_request("warehouse", &namespace, staged_events_create_request())
        .expect("staged create metadata should initialize");
    let mut request = staged_create_commit_request(&staged_metadata, []);
    request
        .updates
        .retain(|update| update.get("action").and_then(serde_json::Value::as_str) != Some("upgrade-format-version"));

    let metadata = apply_table_create_updates_at(&request.updates, 1234)
        .expect("create updates without an explicit upgrade should use the Iceberg default");

    assert_eq!(metadata["format-version"], 2);
    assert_eq!(metadata["last-sequence-number"], 0);
}

#[tokio::test]
async fn malformed_or_conflicting_assert_create_does_not_replace_a_table() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let commit_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let malformed = serde_json::from_value(serde_json::json!({
        "requirements": [{"type": "assert-create"}],
        "updates": []
    }))
    .expect("malformed create commit should parse");
    let error = commit_table_response(&store, &commit_backend, "warehouse", &namespace, "events", malformed)
        .await
        .expect_err("incomplete create updates must fail");
    assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
    assert!(
        store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("table lookup should succeed")
            .is_none()
    );

    let staged = create_table_response(&store, &commit_backend, "warehouse", &namespace, staged_events_create_request(), true)
        .await
        .expect("stage-create should succeed");
    let first = commit_table_response(
        &store,
        &commit_backend,
        "warehouse",
        &namespace,
        "events",
        staged_create_commit_request(&staged.metadata, []),
    )
    .await
    .expect("first assert-create should succeed");
    let error = commit_table_response(
        &store,
        &commit_backend,
        "warehouse",
        &namespace,
        "events",
        staged_create_commit_request(&staged.metadata, []),
    )
    .await
    .expect_err("assert-create must fail after the table exists");
    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    let current = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should remain visible");
    assert_eq!(current.generation, first.generation);
    assert_eq!(
        table_metadata_location_for_client("warehouse", &current.metadata_location),
        first.metadata_location
    );
}

#[tokio::test]
async fn standard_commit_applies_updates_and_writes_next_metadata() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_uuid = created.metadata["table-uuid"]
        .as_str()
        .expect("created metadata should have table uuid")
        .to_string();
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let data_file = format!("{table_location}/data/part-10.parquet");
    seed_test_snapshot_manifest(&metadata_backend, "warehouse", &manifest_list, 10, 1, &[(&data_file, 0, 1, 10, 1)]).await;

    let commit_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [
            {
                "type": "assert-table-uuid",
                "uuid": table_uuid
            },
            {
                "type": "assert-current-schema-id",
                "current-schema-id": 0
            }
        ],
        "updates": [
            {
                "action": "set-properties",
                "updates": {
                    "owner": "lakehouse"
                }
            },
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": manifest_list,
                    "summary": {
                        "operation": "append"
                    }
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            }
        ]
    }))
    .expect("standard commit table request should parse");

    let commit = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        commit_request,
    )
    .await
    .expect("standard commit should succeed");

    let metadata_file_prefix =
        "s3://warehouse/.rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002-";
    let metadata_file_suffix = ".metadata.json";
    let generated_commit_id = commit
        .metadata_location
        .strip_prefix(metadata_file_prefix)
        .and_then(|file| file.strip_suffix(metadata_file_suffix))
        .expect("standard commit metadata file should include a UUID suffix");
    Uuid::parse_str(generated_commit_id).expect("metadata file suffix should be a UUID");
    assert_eq!(commit.commit_id, generated_commit_id);
    assert_eq!(commit.metadata["properties"]["owner"], serde_json::Value::String("lakehouse".to_string()));
    assert_eq!(commit.metadata["current-snapshot-id"], 10);
    assert_eq!(commit.metadata["last-sequence-number"], 1);
    assert_eq!(commit.metadata["refs"]["main"]["snapshot-id"], 10);
    assert_eq!(commit.metadata["metadata-log"][0]["metadata-file"], created.metadata_location);
    assert_eq!(commit.metadata["metadata-log"][0]["timestamp-ms"], created.metadata["last-updated-ms"]);
    let committed = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("committed table lookup should succeed")
        .expect("committed table should exist");
    assert_eq!(
        table_metadata_location_for_client("warehouse", &committed.metadata_location),
        commit.metadata_location
    );
    assert!(
        metadata_backend
            .object_exists("warehouse", &committed.metadata_location)
            .await
            .expect("committed metadata lookup should succeed")
    );
}

#[test]
fn table_metadata_file_name_scoping_is_bounded_and_identity_sensitive() {
    let metadata_file_token = "a".repeat(64);
    let table_id = "11111111-1111-4111-8111-111111111111";
    let first = table_scoped_metadata_file_name(u64::MAX, table_id, &metadata_file_token);
    let second = table_scoped_metadata_file_name(u64::MAX, "22222222-2222-4222-8222-222222222222", &metadata_file_token);
    let third = table_scoped_metadata_file_name(u64::MAX, table_id, &"b".repeat(64));
    let alias_commit_id = format!("table-metadata:{}:{table_id}{metadata_file_token}", table_id.len());
    let (_, alias_token) = standard_commit_ids(Some(alias_commit_id));
    let normal_alias = next_metadata_file_name(u64::MAX, &alias_token);

    assert_eq!(
        table_scoped_metadata_file_name(2, table_id, &metadata_file_token),
        "00002-table-accc41bda78e38e3814a0d4a09a66e47256c24d88dde9b8c1ea57db0e434c599.metadata.json"
    );
    assert_ne!(first, second);
    assert_ne!(first, third);
    assert_ne!(first, normal_alias);
    assert!(first.len() <= crate::table_catalog::TABLE_METADATA_FILE_NAME_MAX_LEN);
    let scoped_token = first
        .strip_prefix(&format!("{}-table-", u64::MAX))
        .and_then(|file_name| file_name.strip_suffix(".metadata.json"))
        .expect("scoped metadata file should use the generated file name shape");
    assert_eq!(scoped_token.len(), 64);
    assert!(
        scoped_token
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    );
}

#[tokio::test]
async fn object_catalog_cross_namespace_rename_accepts_isolated_standard_commits() {
    assert_renamed_and_recreated_table_commits(crate::table_catalog::TableCatalogBackingMode::ObjectBacked, "curated").await;
}

#[tokio::test]
async fn object_catalog_same_namespace_rename_accepts_isolated_standard_commits() {
    assert_renamed_and_recreated_table_commits(crate::table_catalog::TableCatalogBackingMode::ObjectBacked, "analytics").await;
}

async fn assert_renamed_and_recreated_table_commits(mode: crate::table_catalog::TableCatalogBackingMode, destination: &str) {
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(metadata_backend.clone(), mode);
    let source_namespace = crate::table_catalog::Namespace::parse("analytics").expect("source namespace should parse");
    let destination_namespace = crate::table_catalog::Namespace::parse(destination).expect("destination namespace should parse");
    create_standard_events_table(&store, &metadata_backend, &source_namespace).await;
    let original = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    if source_namespace != destination_namespace {
        create_namespace_response(
            &store,
            "warehouse",
            CreateNamespaceRequest {
                namespace: vec![destination.to_string()],
                properties: BTreeMap::new(),
            },
            true,
        )
        .await
        .expect("destination namespace should be created");
    }
    store
        .rename_table("warehouse", "analytics", "events", destination, "events_v2")
        .await
        .expect("table should rename");

    let recreate_request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events",
        "schema": {"type": "struct", "schema-id": 0, "fields": []}
    }))
    .expect("recreate table request should parse");
    create_table_response(
        &store,
        &TableCommitObjectBackend::trusted(metadata_backend.clone()),
        "warehouse",
        &source_namespace,
        recreate_request,
        true,
    )
    .await
    .expect("source identifier should be reusable");

    let renamed = store
        .load_table("warehouse", destination, "events_v2")
        .await
        .expect("renamed table lookup should succeed")
        .expect("renamed table should exist");
    let recreated = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("recreated table lookup should succeed")
        .expect("recreated table should exist");
    assert_ne!(renamed.table_id, recreated.table_id);
    assert_ne!(renamed.table_uuid, recreated.table_uuid);
    assert_ne!(renamed.warehouse_location, recreated.warehouse_location);
    assert_eq!(renamed.table_id, original.table_id);
    assert_eq!(renamed.table_uuid, original.table_uuid);
    assert_eq!(renamed.warehouse_location, original.warehouse_location);
    assert_eq!(renamed.metadata_location, original.metadata_location);
    assert_eq!(renamed.version_token, original.version_token);
    assert_eq!(renamed.generation, original.generation);

    let commit_id = "11111111-1111-4111-8111-111111111111";
    let renamed_request = || {
        let mut request = standard_property_commit_request(commit_id, &renamed.table_uuid, "curated");
        request.idempotency_key = Some("renamed-request".to_string());
        request
    };
    let renamed_commit = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &destination_namespace,
        "events_v2",
        renamed_request(),
    )
    .await
    .expect("renamed table commit should succeed");
    let committed = store
        .load_table("warehouse", destination, "events_v2")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(committed.table_id, renamed.table_id);
    assert_eq!(committed.table_uuid, renamed.table_uuid);
    assert_eq!(committed.warehouse_location, renamed.warehouse_location);
    assert_eq!(committed.generation, renamed.generation + 1);
    assert_ne!(committed.version_token, renamed.version_token);
    assert_ne!(committed.metadata_location, renamed.metadata_location);
    assert_eq!(renamed_commit.metadata["table-uuid"], renamed.table_uuid);
    assert_eq!(renamed_commit.metadata["location"], renamed.warehouse_location);
    assert_eq!(renamed_commit.metadata["properties"]["owner"], "curated");
    let receipt = store
        .get_commit_by_id("warehouse", &renamed.table_id, commit_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.status, crate::table_catalog::CommitLogStatus::Committed);
    assert_eq!(receipt.new_version_token, committed.version_token);
    assert_eq!(receipt.new_metadata_location, committed.metadata_location);
    assert_eq!(
        store
            .get_commit_by_idempotency_key("warehouse", &renamed.table_id, receipt.idempotency_key.as_deref().unwrap())
            .await
            .unwrap(),
        Some(receipt.clone())
    );
    let replay = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &destination_namespace,
        "events_v2",
        renamed_request(),
    )
    .await
    .expect("same commit ID should replay after rename");
    assert_eq!(replay.metadata_location, renamed_commit.metadata_location);
    assert_eq!(replay.metadata, renamed_commit.metadata);
    assert_eq!(
        store.load_table("warehouse", destination, "events_v2").await.unwrap(),
        Some(committed.clone())
    );

    let stale_request = crate::table_catalog::TableCommitRequest {
        table_bucket: "warehouse".to_string(),
        namespace: destination.to_string(),
        table: "events_v2".to_string(),
        commit_id: "stale-after-rename".to_string(),
        idempotency_key: Some("stale-after-rename".to_string()),
        operation: "append".to_string(),
        expected_version_token: renamed.version_token.clone(),
        expected_metadata_location: renamed.metadata_location.clone(),
        new_metadata_location: committed.metadata_location.clone(),
        requirements: Vec::new(),
        writer: None,
    };
    for metadata_only in [false, true] {
        let mut request = stale_request.clone();
        if metadata_only {
            request.expected_version_token = committed.version_token.clone();
            request.commit_id = "stale-metadata-after-rename".to_string();
            request.idempotency_key = Some(request.commit_id.clone());
        }
        assert!(matches!(
            store.commit_table(request.clone()).await,
            Err(crate::table_catalog::TableCatalogStoreError::Conflict(_))
        ));
        assert!(
            store
                .get_commit_by_id("warehouse", &renamed.table_id, &request.commit_id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .get_commit_by_idempotency_key("warehouse", &renamed.table_id, request.idempotency_key.as_deref().unwrap())
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store.load_table("warehouse", destination, "events_v2").await.unwrap(),
            Some(committed.clone())
        );
    }
    let current_namespace_path = crate::table_catalog::default_table_metadata_dir_path(
        &destination_namespace,
        &crate::table_catalog::IdentifierSegment::parse("events_v2").unwrap(),
    );
    let foreign_namespace_path = crate::table_catalog::default_table_metadata_dir_path(
        &source_namespace,
        &crate::table_catalog::IdentifierSegment::parse("foreign").unwrap(),
    );
    let retained_directory = committed.metadata_location.rsplit_once('/').unwrap().0;
    let persisted_metadata = read_table_metadata_json(&metadata_backend, "warehouse", &committed.metadata_location)
        .await
        .unwrap();
    for (index, location) in [
        format!("{current_namespace_path}/00003.metadata.json"),
        format!("{foreign_namespace_path}/00003.metadata.json"),
        format!("s3://other-warehouse/{foreign_namespace_path}/00003.metadata.json"),
        format!("{retained_directory}/../00003.metadata.json"),
        format!("{retained_directory}/child/00003.metadata.json"),
        format!("{retained_directory}/%2e%2e.json"),
    ]
    .into_iter()
    .enumerate()
    {
        if index < 2 {
            metadata_backend
                .put_json("warehouse", &location, persisted_metadata.clone())
                .await;
        }
        let mut request = stale_request.clone();
        request.commit_id = format!("invalid-renamed-path-{index}");
        request.idempotency_key = Some(request.commit_id.clone());
        request.expected_version_token = committed.version_token.clone();
        request.expected_metadata_location = committed.metadata_location.clone();
        request.new_metadata_location = location;
        assert!(matches!(
            store.commit_table(request.clone()).await,
            Err(crate::table_catalog::TableCatalogStoreError::Invalid(_))
        ));
        assert!(
            store
                .get_commit_by_id("warehouse", &renamed.table_id, &request.commit_id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .get_commit_by_idempotency_key("warehouse", &renamed.table_id, request.idempotency_key.as_deref().unwrap())
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store.load_table("warehouse", destination, "events_v2").await.unwrap(),
            Some(committed.clone())
        );
        assert_eq!(
            store.load_table("warehouse", "analytics", "events").await.unwrap(),
            Some(recreated.clone())
        );
    }
    let wrong_identity = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &destination_namespace,
        "events_v2",
        standard_property_commit_request("22222222-2222-4222-8222-222222222222", &recreated.table_uuid, "wrong-identity"),
    )
    .await
    .expect_err("recreated source identity cannot commit to the renamed table");
    assert_eq!(wrong_identity.status_code(), Some(StatusCode::CONFLICT));
    assert_eq!(
        store.load_table("warehouse", destination, "events_v2").await.unwrap(),
        Some(committed.clone())
    );
    let recreated_commit = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &source_namespace,
        "events",
        standard_property_commit_request(commit_id, &recreated.table_uuid, "analytics"),
    )
    .await
    .expect("recreated table commit should succeed");

    assert_ne!(renamed_commit.metadata_location, recreated_commit.metadata_location);
    assert!(
        renamed_commit
            .metadata_location
            .ends_with(&next_metadata_file_name(2, commit_id))
    );
    let original_metadata_root = crate::table_catalog::default_table_metadata_dir_path(
        &source_namespace,
        &crate::table_catalog::IdentifierSegment::parse("events").expect("source table should parse"),
    );
    assert!(
        renamed_commit
            .metadata_location
            .starts_with(&format!("s3://warehouse/{original_metadata_root}/"))
    );
    assert!(
        !renamed_commit
            .metadata_location
            .contains(&format!("/namespaces/{destination}/tables/events_v2/"))
    );
    assert!(
        recreated_commit
            .metadata_location
            .ends_with(&table_scoped_metadata_file_name(2, &recreated.table_id, commit_id))
    );
    assert_eq!(recreated_commit.metadata["table-uuid"], recreated.table_uuid);
    assert_eq!(recreated_commit.metadata["properties"]["owner"], "analytics");
    for metadata_location in [&renamed_commit.metadata_location, &recreated_commit.metadata_location] {
        let object_key = test_snapshot_object_key("warehouse", metadata_location);
        assert!(
            metadata_backend
                .object_exists("warehouse", &object_key)
                .await
                .expect("metadata lookup should succeed")
        );
    }
    let restarted = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(metadata_backend, mode);
    assert_eq!(
        restarted.load_table("warehouse", destination, "events_v2").await.unwrap(),
        Some(committed)
    );
    let recreated_after = restarted
        .load_table("warehouse", "analytics", "events")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recreated_after.table_id, recreated.table_id);
    assert_eq!(recreated_after.table_uuid, recreated.table_uuid);
    assert_eq!(recreated_after.warehouse_location, recreated.warehouse_location);
    assert_eq!(recreated_after.generation, recreated.generation + 1);
    assert_eq!(
        restarted
            .get_commit_by_id("warehouse", &renamed.table_id, commit_id)
            .await
            .unwrap(),
        Some(receipt)
    );
}

#[tokio::test]
async fn standard_commit_reuses_matching_normal_metadata_orphan() {
    let (store, metadata_backend, namespace, current, request, primary_location, fallback_location) =
        standard_commit_primary_fixture("target", "target").await;

    let committed = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect("matching prewritten metadata should be reusable");

    assert_eq!(
        committed.metadata_location,
        table_metadata_location_for_client("warehouse", &primary_location)
    );
    assert!(
        !metadata_backend
            .object_exists("warehouse", &fallback_location)
            .await
            .expect("fallback metadata lookup should succeed")
    );
    let committed_entry = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    assert_eq!(committed_entry.generation, current.generation + 1);
    let persisted = read_table_metadata_json(&metadata_backend, "warehouse", &primary_location)
        .await
        .expect("persisted metadata should load");
    assert_eq!(committed.metadata, persisted);
}

#[tokio::test]
async fn standard_commit_reuses_graph_orphan_with_distinct_commit_timestamps() {
    for prewrite_orphan in [false, true] {
        let backend = TestTableCatalogObjectBackend::content_addressed();
        let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
        let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
        let created = create_standard_events_table(&store, &backend, &namespace).await;
        let current = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
        let warehouse = &current.warehouse_location;
        let manifest_list = format!("{warehouse}/metadata/snap-10.avro");
        let manifest = format!("{warehouse}/metadata/manifest-snap-10.avro");
        let data_file = format!("{warehouse}/data/part-10.parquet");
        seed_test_snapshot_manifest(&backend, "warehouse", &manifest_list, 10, 1, &[(&data_file, 0, 1, 10, 1)]).await;
        let commit_id = "22222222-2222-4222-8222-222222222222";
        let snapshot_timestamp = created.metadata["last-updated-ms"].as_i64().unwrap() + 1;
        let request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
            "commit-id": commit_id,
            "requirements": [{"type": "assert-table-uuid", "uuid": current.table_uuid}],
            "updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 10, "sequence-number": 1, "timestamp-ms": snapshot_timestamp,
                    "manifest-list": manifest_list, "summary": {"operation": "append"}
                }},
                {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 10}
            ]
        }))
        .unwrap();
        let candidate =
            crate::table_catalog::table_metadata_file_path_for_entry(&current, &next_metadata_file_name(2, commit_id)).unwrap();
        let persisted_timestamp = snapshot_timestamp + 86_400_000;
        let persisted = apply_table_commit_updates_at(
            created.metadata,
            &request.updates,
            &table_metadata_location_for_client("warehouse", &current.metadata_location),
            persisted_timestamp,
        )
        .unwrap();
        if prewrite_orphan {
            backend.put_json("warehouse", &candidate, persisted.clone()).await;
            assert_ne!(persisted_timestamp, current_time_millis());
        }
        let committed = standard_commit_table_response(
            &store,
            &trusted_table_commit_backend(&backend),
            "warehouse",
            &namespace,
            "events",
            request,
        )
        .await
        .expect("validated snapshot graph survives matching orphan reconciliation");
        if prewrite_orphan {
            assert_eq!(
                committed.metadata, persisted,
                "the published metadata retains the exact persisted commit timestamps"
            );
        }
        assert_eq!(committed.metadata["snapshots"][0]["timestamp-ms"], snapshot_timestamp);
        let head = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
        assert_eq!(head.metadata_location, candidate);
        assert_eq!(head.generation, current.generation + 1);
        let state = backend.state.lock().await;
        for location in [&manifest_list, &manifest] {
            let key = ("warehouse".to_owned(), test_snapshot_object_key("warehouse", location));
            assert_eq!(
                state.read_attempts.get(&key),
                Some(&2),
                "one graph validation and one snapshot conflict check; orphan reconciliation adds no traversal: {location}"
            );
        }
    }
}

#[tokio::test]
async fn standard_commit_rejects_mutated_retry_after_normal_metadata_orphan() {
    let (store, metadata_backend, namespace, current, request, _primary_location, fallback_location) =
        standard_commit_primary_fixture("original", "mutated").await;

    let error = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect_err("a reused commit id must not accept a different payload");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_COMMIT_FAILED.into()));
    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    assert_events_table_entry_unchanged(&store, &current).await;
    assert!(
        !metadata_backend
            .object_exists("warehouse", &fallback_location)
            .await
            .expect("fallback metadata lookup should succeed")
    );
}

#[tokio::test]
async fn standard_commit_rejects_malformed_normal_metadata_orphan() {
    let (store, metadata_backend, namespace, current, request, primary_location, fallback_location) =
        standard_commit_primary_fixture("target", "target").await;
    metadata_backend
        .put_json("warehouse", &primary_location, serde_json::json!({}))
        .await;

    let error = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect_err("malformed prewritten metadata must fail closed");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
    assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
    assert_events_table_entry_unchanged(&store, &current).await;
    assert!(
        !metadata_backend
            .object_exists("warehouse", &fallback_location)
            .await
            .expect("fallback metadata lookup should succeed")
    );
}

#[tokio::test]
async fn standard_commit_rejects_same_uuid_metadata_without_timestamp_as_server_state() {
    let (store, metadata_backend, namespace, current, request, primary_location, fallback_location) =
        standard_commit_primary_fixture("target", "target").await;
    let mut persisted = read_table_metadata_json(&metadata_backend, "warehouse", &primary_location)
        .await
        .expect("persisted metadata should load");
    persisted
        .as_object_mut()
        .expect("metadata should be an object")
        .remove("last-updated-ms");
    metadata_backend.put_json("warehouse", &primary_location, persisted).await;

    let error = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect_err("same-uuid metadata without a timestamp must fail as server state");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
    assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
    assert_eq!(error.message(), Some("existing generated metadata is invalid"));
    assert_events_table_entry_unchanged(&store, &current).await;
    assert!(
        !metadata_backend
            .object_exists("warehouse", &fallback_location)
            .await
            .expect("fallback metadata lookup should succeed")
    );
}

#[tokio::test]
async fn standard_commit_rejects_same_uuid_unsupported_metadata_as_server_state() {
    let (store, metadata_backend, namespace, current, request, primary_location, fallback_location) =
        standard_commit_primary_fixture("target", "target").await;
    let mut persisted = read_table_metadata_json(&metadata_backend, "warehouse", &primary_location)
        .await
        .expect("persisted metadata should load");
    persisted["format-version"] = serde_json::json!(3);
    metadata_backend.put_json("warehouse", &primary_location, persisted).await;

    let error = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect_err("same-uuid unsupported metadata must fail as server state");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
    assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
    assert_eq!(error.message(), Some("existing generated metadata is invalid"));
    assert_events_table_entry_unchanged(&store, &current).await;
    assert!(
        !metadata_backend
            .object_exists("warehouse", &fallback_location)
            .await
            .expect("fallback metadata lookup should succeed")
    );
}

#[tokio::test]
async fn standard_commit_rejects_unparseable_normal_metadata_orphan_as_server_state() {
    let (store, metadata_backend, namespace, current, request, primary_location, fallback_location) =
        standard_commit_primary_fixture("target", "target").await;
    metadata_backend
        .put_bytes("warehouse", &primary_location, b"{".to_vec())
        .await;

    let error = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect_err("unparseable prewritten metadata must fail as server state");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
    assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
    assert_events_table_entry_unchanged(&store, &current).await;
    assert!(
        !metadata_backend
            .object_exists("warehouse", &fallback_location)
            .await
            .expect("fallback metadata lookup should succeed")
    );
}

#[tokio::test]
async fn standard_commit_rejects_unsupported_normal_metadata_orphan_as_server_state() {
    let (store, metadata_backend, namespace, current, mut current_metadata, request, fallback_location) =
        standard_commit_foreign_primary_fixture().await;
    current_metadata["table-uuid"] = serde_json::Value::String(Uuid::new_v4().to_string());
    current_metadata["format-version"] = serde_json::json!(3);
    let primary_location = crate::table_catalog::table_metadata_file_path_for_entry(
        &current,
        &next_metadata_file_name(2, "11111111-1111-4111-8111-111111111111"),
    )
    .expect("primary metadata path should be valid");
    metadata_backend
        .put_json("warehouse", &primary_location, current_metadata)
        .await;

    let error = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect_err("unsupported generated metadata must fail as server state");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
    assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
    assert_events_table_entry_unchanged(&store, &current).await;
    assert!(
        !metadata_backend
            .object_exists("warehouse", &fallback_location)
            .await
            .expect("fallback metadata lookup should succeed")
    );
}

#[tokio::test]
async fn standard_commit_rejects_same_uuid_metadata_from_different_lineage() {
    let (store, metadata_backend, namespace, current, request, primary_location, fallback_location) =
        standard_commit_primary_fixture("target", "target").await;
    let mut persisted_metadata = read_table_metadata_json(&metadata_backend, "warehouse", &primary_location)
        .await
        .expect("persisted metadata should load");
    persisted_metadata["metadata-log"][0]["metadata-file"] =
        serde_json::json!("s3://warehouse/foreign/metadata/00001.metadata.json");
    metadata_backend
        .put_json("warehouse", &primary_location, persisted_metadata)
        .await;

    let error = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect_err("same-uuid metadata from another lineage must fail closed");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_COMMIT_FAILED.into()));
    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    assert_events_table_entry_unchanged(&store, &current).await;
    assert!(
        !metadata_backend
            .object_exists("warehouse", &fallback_location)
            .await
            .expect("fallback metadata lookup should succeed")
    );
}

#[tokio::test]
async fn standard_commit_recovers_matching_table_scoped_metadata_orphan() {
    let (store, metadata_backend, namespace, current, current_metadata, request, fallback_location) =
        standard_commit_foreign_primary_fixture().await;
    let previous_metadata_location = table_metadata_location_for_client("warehouse", &current.metadata_location);
    let timestamp_ms = current_metadata["last-updated-ms"]
        .as_i64()
        .expect("current metadata should include last-updated-ms")
        .saturating_add(1);
    let matching_metadata =
        apply_table_commit_updates_at(current_metadata, &request.updates, &previous_metadata_location, timestamp_ms)
            .expect("matching fallback metadata should build");
    metadata_backend
        .put_json("warehouse", &fallback_location, matching_metadata)
        .await;

    let committed = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect("a matching fallback orphan should be recoverable");

    assert_eq!(
        committed.metadata_location,
        table_metadata_location_for_client("warehouse", &fallback_location)
    );
    assert_eq!(committed.metadata["properties"]["owner"], "target");
    let committed_entry = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    assert_eq!(committed_entry.generation, current.generation + 1);
}

#[tokio::test]
async fn standard_commit_rejects_mismatched_table_scoped_metadata_orphan() {
    let (store, metadata_backend, namespace, current, current_metadata, request, fallback_location) =
        standard_commit_foreign_primary_fixture().await;
    let previous_metadata_location = table_metadata_location_for_client("warehouse", &current.metadata_location);
    let timestamp_ms = current_metadata["last-updated-ms"]
        .as_i64()
        .expect("current metadata should include last-updated-ms")
        .saturating_add(1);
    let mismatched_request =
        standard_property_commit_request("11111111-1111-4111-8111-111111111111", &current.table_uuid, "different");
    let mismatched_metadata =
        apply_table_commit_updates_at(current_metadata, &mismatched_request.updates, &previous_metadata_location, timestamp_ms)
            .expect("mismatched fallback metadata should build");
    metadata_backend
        .put_json("warehouse", &fallback_location, mismatched_metadata)
        .await;

    let error = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect_err("a fallback orphan for another payload must fail closed");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_COMMIT_FAILED.into()));
    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    assert_events_table_entry_unchanged(&store, &current).await;
}

#[tokio::test]
async fn standard_commit_rejects_foreign_table_scoped_metadata_as_server_state() {
    let (store, metadata_backend, namespace, current, mut current_metadata, request, fallback_location) =
        standard_commit_foreign_primary_fixture().await;
    current_metadata["table-uuid"] = serde_json::Value::String(Uuid::new_v4().to_string());
    metadata_backend
        .put_json("warehouse", &fallback_location, current_metadata)
        .await;

    let error = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect_err("a table-scoped path owned by another table must fail as server state");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
    assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
    assert_events_table_entry_unchanged(&store, &current).await;
}

#[tokio::test]
async fn standard_commit_reports_missing_generated_metadata_as_server_state() {
    let (store, metadata_backend, namespace, current, current_metadata, request, fallback_location) =
        standard_commit_foreign_primary_fixture().await;
    let previous_metadata_location = table_metadata_location_for_client("warehouse", &current.metadata_location);
    let timestamp_ms = current_metadata["last-updated-ms"]
        .as_i64()
        .expect("current metadata should include last-updated-ms")
        .saturating_add(1);
    let matching_metadata =
        apply_table_commit_updates_at(current_metadata, &request.updates, &previous_metadata_location, timestamp_ms)
            .expect("matching fallback metadata should build");
    metadata_backend
        .put_json("warehouse", &fallback_location, matching_metadata)
        .await;
    *metadata_backend.missing_read_object_path.lock().await = Some(fallback_location.clone());

    let error = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect_err("a generated object that disappears before readback must fail as server state");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
    assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
    assert_eq!(error.message(), Some("generated metadata object is missing"));
    assert_events_table_entry_unchanged(&store, &current).await;
    assert!(
        metadata_backend
            .object_exists("warehouse", &fallback_location)
            .await
            .expect("fallback metadata lookup should succeed")
    );
}

#[tokio::test]
async fn standard_commit_redacts_generated_metadata_read_failures() {
    let (store, metadata_backend, namespace, current, _current_metadata, request, fallback_location) =
        standard_commit_foreign_primary_fixture().await;
    *metadata_backend.fail_read_object_path.lock().await = Some(fallback_location);

    let error = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect_err("generated metadata read failures must be redacted");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
    assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
    assert_eq!(error.message(), Some("existing generated metadata is invalid"));
    assert!(!error.message().is_some_and(|message| message.contains("private")));
    assert_events_table_entry_unchanged(&store, &current).await;
}

#[tokio::test]
async fn standard_commit_propagates_fallback_write_failure() {
    let (store, metadata_backend, namespace, current, _current_metadata, request, fallback_location) =
        standard_commit_foreign_primary_fixture().await;
    *metadata_backend.fail_put_object_path.lock().await = Some(fallback_location.clone());

    let error = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect_err("fallback write failures must be propagated");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
    assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
    assert_events_table_entry_unchanged(&store, &current).await;
    assert!(
        !metadata_backend
            .object_exists("warehouse", &fallback_location)
            .await
            .expect("fallback metadata lookup should succeed")
    );
}

#[tokio::test]
async fn standard_commit_rejects_fallback_readback_mismatch() {
    let (store, metadata_backend, namespace, current, _current_metadata, request, fallback_location) =
        standard_commit_foreign_primary_fixture().await;
    *metadata_backend.corrupt_put_object_path.lock().await = Some(fallback_location);

    let error = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect_err("fallback readback changes must prevent catalog publication");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_COMMIT_FAILED.into()));
    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    assert_events_table_entry_unchanged(&store, &current).await;
}

#[tokio::test]
async fn standard_commit_uses_client_uuid_commit_id_in_metadata_file_name() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    create_standard_events_table(&store, &metadata_backend, &namespace).await;

    let commit_id = "11111111-1111-4111-8111-111111111111";
    let commit_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "commit-id": commit_id,
        "updates": [
            {
                "action": "set-properties",
                "updates": {
                    "owner": "lakehouse"
                }
            }
        ]
    }))
    .expect("standard commit table request should parse");
    let commit = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        commit_request,
    )
    .await
    .expect("standard commit should succeed");

    assert_eq!(commit.commit_id, commit_id);
    assert_eq!(
        commit.metadata_location,
        "s3://warehouse/.rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002-11111111-1111-4111-8111-111111111111.metadata.json"
    );
    let committed = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("committed table lookup should succeed")
        .expect("committed table should exist");
    assert!(
        metadata_backend
            .object_exists("warehouse", &committed.metadata_location)
            .await
            .expect("committed metadata lookup should succeed")
    );
}

#[tokio::test]
async fn standard_commit_accepts_non_uuid_client_commit_id_without_using_it_in_metadata_file_name() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    create_standard_events_table(&store, &metadata_backend, &namespace).await;

    let commit_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "commit-id": "commit-1",
        "updates": [
            {
                "action": "set-properties",
                "updates": {
                    "owner": "lakehouse"
                }
            }
        ]
    }))
    .expect("standard commit table request should parse");
    let commit = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        commit_request,
    )
    .await
    .expect("standard commit should succeed");

    let metadata_file_prefix =
        "s3://warehouse/.rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002-";
    let metadata_file_suffix = ".metadata.json";
    let metadata_file_token = commit
        .metadata_location
        .strip_prefix(metadata_file_prefix)
        .and_then(|file| file.strip_suffix(metadata_file_suffix))
        .expect("standard commit metadata file should include a safe token suffix");
    assert_eq!(commit.commit_id, "commit-1");
    assert_ne!(metadata_file_token, commit.commit_id);
    assert_eq!(metadata_file_token, table_catalog_path_hash("commit-1"));
}

#[tokio::test]
async fn commit_publication_uses_idempotency_key_as_retry_identity() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let idempotency_key = Uuid::now_v7().to_string();
    let request = serde_json::from_value(serde_json::json!({
        "idempotency-key": idempotency_key,
        "requirements": [],
        "updates": [{
            "action": "set-properties",
            "updates": {"owner": "lakehouse"}
        }]
    }))
    .expect("standard commit request should parse");

    let commit = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect("standard commit should succeed");

    assert_eq!(commit.commit_id, idempotency_key);
    assert!(commit.metadata_location.contains(&idempotency_key));
}

#[tokio::test]
async fn staged_standard_commit_retry_revalidates_referenced_objects() {
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(metadata_backend.clone());
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let current = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let table_name = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let data_file = format!("{table_location}/data/part-10.parquet");
    seed_test_snapshot_manifest(&metadata_backend, "warehouse", &manifest_list, 10, 1, &[(&data_file, 0, 1, 10, 1)]).await;
    let commit_id = "11111111-1111-4111-8111-111111111111";
    let request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "commit-id": commit_id,
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": manifest_list,
                    "summary": {"operation": "append"}
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            }
        ]
    }))
    .expect("standard commit request should parse");
    let previous_metadata = read_table_metadata_json(&metadata_backend, "warehouse", &current.metadata_location)
        .await
        .expect("current metadata should load");
    let target_metadata = apply_table_commit_updates_at(
        previous_metadata,
        &request.updates,
        &table_metadata_location_for_client("warehouse", &current.metadata_location),
        2000,
    )
    .expect("target metadata should build");
    let (_, metadata_file_token) = standard_commit_ids(Some(commit_id.to_string()));
    let target_location = crate::table_catalog::default_table_metadata_file_path(
        &namespace,
        &table_name,
        &next_metadata_file_name(current.generation.saturating_add(1), &metadata_file_token),
    );
    metadata_backend
        .put_json("warehouse", &target_location, target_metadata.clone())
        .await;
    let staged = crate::table_catalog::CommitLogEntry {
        vector_commit_binding: None,
        vector_resource_mutation: None,
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        commit_id: commit_id.to_string(),
        idempotency_key: None,
        table_id: current.table_id.clone(),
        operation: table_commit_operation(&target_metadata),
        expected_version_token: current.version_token.clone(),
        new_version_token: "staged-token".to_string(),
        previous_metadata_location: current.metadata_location.clone(),
        new_metadata_location: target_location,
        requirements: Vec::new(),
        status: crate::table_catalog::CommitLogStatus::Staged,
        writer: None,
        created_at: None,
        updated_at: None,
    };
    let commit_path =
        crate::table_catalog::TableCatalogObjectPaths::default().commit_log_entry_path("warehouse", &current.table_id, commit_id);
    metadata_backend
        .put_json(
            crate::admin::storage_api::RUSTFS_META_BUCKET,
            &commit_path,
            serde_json::to_value(staged).expect("staged commit should serialize"),
        )
        .await;
    let data_object = test_snapshot_object_key("warehouse", &data_file);
    crate::table_catalog::TableCatalogObjectBackend::delete_object(&metadata_backend, "warehouse", &data_object)
        .await
        .expect("referenced data object should be removed before retry");
    let authorized = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let commit_backend = TableCommitObjectBackend::test(metadata_backend, Arc::clone(&authorized), None);

    let result = standard_commit_table_response(&store, &commit_backend, "warehouse", &namespace, "events", request).await;
    commit_backend
        .finish(result)
        .await
        .expect_err("a staged retry must reject a now-missing referenced object");

    assert!(authorized.lock().await.contains(&(data_object, S3Action::GetObjectAction)));
    let unchanged = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should remain");
    assert_eq!(unchanged.metadata_location, current.metadata_location);
    assert_eq!(unchanged.version_token, current.version_token);
}

#[tokio::test]
async fn commit_publication_denies_generated_metadata_write_before_pointer_advance() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let before = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let commit_id = "11111111-1111-4111-8111-111111111111";
    let table_name = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let next_metadata_location = crate::table_catalog::default_table_metadata_file_path(
        &namespace,
        &table_name,
        &next_metadata_file_name(before.generation.saturating_add(1), commit_id),
    );
    let request = serde_json::from_value(serde_json::json!({
        "commit-id": commit_id,
        "requirements": [],
        "updates": [{
            "action": "set-properties",
            "updates": {"owner": "lakehouse"}
        }]
    }))
    .expect("commit request should parse");
    let authorized = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let commit_backend =
        TableCommitObjectBackend::test(metadata_backend.clone(), Arc::clone(&authorized), Some(next_metadata_location.clone()));

    let result = commit_table_response(&store, &commit_backend, "warehouse", &namespace, "events", request).await;
    let error = commit_backend
        .finish(result)
        .await
        .expect_err("denied metadata write should fail the commit");

    assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
    assert!(
        authorized
            .lock()
            .await
            .contains(&(next_metadata_location.clone(), S3Action::PutObjectAction))
    );
    let after = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should remain");
    assert_eq!(after.metadata_location, before.metadata_location);
    assert_eq!(after.version_token, before.version_token);
    assert_eq!(after.generation, before.generation);
    assert!(
        !metadata_backend
            .object_exists("warehouse", &next_metadata_location)
            .await
            .expect("metadata object lookup should succeed")
    );
}

#[tokio::test]
async fn commit_publication_authorizes_referenced_objects() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let entry = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let manifest = format!("{table_location}/metadata/manifest-snap-10.avro");
    let data_file = format!("{table_location}/data/part-10.parquet");
    let statistics_file = format!("{table_location}/metadata/stats-10.puffin");
    let partition_statistics_file = format!("{table_location}/metadata/partition-stats-10.parquet");
    let statistics_bytes = b"PFA1PFA1".to_vec();
    let partition_statistics_bytes = test_parquet_i32_bytes(&[1]);
    seed_test_snapshot_manifest(&metadata_backend, "warehouse", &manifest_list, 10, 1, &[(&data_file, 0, 1, 10, 1)]).await;
    metadata_backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &statistics_file),
            statistics_bytes.clone(),
        )
        .await;
    metadata_backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &partition_statistics_file),
            partition_statistics_bytes.clone(),
        )
        .await;
    let request = serde_json::from_value(serde_json::json!({
        "commit-id": "22222222-2222-4222-8222-222222222222",
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": manifest_list,
                    "summary": {"operation": "append"}
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            },
            {
                "action": "set-statistics",
                "statistics": {
                    "snapshot-id": 10,
                    "statistics-path": statistics_file,
                    "file-size-in-bytes": statistics_bytes.len(),
                    "file-footer-size-in-bytes": 0,
                    "blob-metadata": []
                }
            },
            {
                "action": "set-partition-statistics",
                "partition-statistics": {
                    "snapshot-id": 10,
                    "statistics-path": partition_statistics_file,
                    "file-size-in-bytes": partition_statistics_bytes.len()
                }
            }
        ]
    }))
    .expect("standard commit request should parse");
    let authorized = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let commit_backend = TableCommitObjectBackend::test(metadata_backend.clone(), Arc::clone(&authorized), None);

    let result = commit_table_response(&store, &commit_backend, "warehouse", &namespace, "events", request).await;
    commit_backend
        .finish(result)
        .await
        .expect("authorized standard commit should succeed");

    let authorizations = authorized.lock().await;
    let expected_reads = [
        entry.metadata_location,
        test_snapshot_object_key("warehouse", &manifest_list),
        test_snapshot_object_key("warehouse", &manifest),
        test_snapshot_object_key("warehouse", &data_file),
        test_snapshot_object_key("warehouse", &statistics_file),
        test_snapshot_object_key("warehouse", &partition_statistics_file),
    ];
    for object in expected_reads {
        assert!(
            authorizations
                .iter()
                .any(|(authorized_object, action)| authorized_object == &object && *action == S3Action::GetObjectAction),
            "missing GetObject authorization for {object}"
        );
    }
}

#[tokio::test]
async fn commit_publication_denies_referenced_data_read_before_pointer_advance() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let before = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let data_file = format!("{table_location}/data/part-10.parquet");
    seed_test_snapshot_manifest(&metadata_backend, "warehouse", &manifest_list, 10, 1, &[(&data_file, 0, 1, 10, 1)]).await;
    let request = serde_json::from_value(serde_json::json!({
        "commit-id": "33333333-3333-4333-8333-333333333333",
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": manifest_list,
                    "summary": {"operation": "append"}
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            }
        ]
    }))
    .expect("standard commit request should parse");
    let denied_object = test_snapshot_object_key("warehouse", &data_file);
    let authorized = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let commit_backend = TableCommitObjectBackend::test(metadata_backend, Arc::clone(&authorized), Some(denied_object.clone()));

    let result = commit_table_response(&store, &commit_backend, "warehouse", &namespace, "events", request).await;
    let error = commit_backend
        .finish(result)
        .await
        .expect_err("denied referenced data read should fail the commit");

    assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
    assert!(authorized.lock().await.contains(&(denied_object, S3Action::GetObjectAction)));
    let after = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should remain");
    assert_eq!(after.metadata_location, before.metadata_location);
    assert_eq!(after.version_token, before.version_token);
    assert_eq!(after.generation, before.generation);
}

#[tokio::test]
async fn commit_publication_holds_referenced_object_locks_until_pointer_publish() {
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let store = Arc::new(crate::table_catalog::ObjectTableCatalogStore::new(metadata_backend.clone()));
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(store.as_ref(), &metadata_backend, &namespace).await;
    let table_name = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let table_key =
        crate::table_catalog::TableCatalogObjectPaths::default().table_entry_path("warehouse", &namespace, &table_name);
    let before = metadata_backend
        .read_object(crate::admin::storage_api::RUSTFS_META_BUCKET, &table_key)
        .await
        .unwrap()
        .unwrap();
    let before_entry: crate::table_catalog::TableEntry = serde_json::from_slice(&before.data).unwrap();
    let pause = metadata_backend
        .pause_next_put(crate::admin::storage_api::RUSTFS_META_BUCKET, &table_key)
        .await;
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let manifest = format!("{table_location}/metadata/manifest-snap-10.avro");
    let data_file = format!("{table_location}/data/part-10.parquet");
    seed_test_snapshot_manifest(&metadata_backend, "warehouse", &manifest_list, 10, 1, &[(&data_file, 0, 1, 10, 1)]).await;
    let request = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": manifest_list,
                    "summary": {"operation": "append"}
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            }
        ]
    }))
    .expect("standard commit request should parse");
    let commit_store = Arc::clone(&store);
    let commit_namespace = namespace.clone();
    let commit_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let commit = tokio::spawn(async move {
        let result =
            commit_table_response(commit_store.as_ref(), &commit_backend, "warehouse", &commit_namespace, "events", request)
                .await;
        commit_backend.finish(result).await
    });

    tokio::time::timeout(StdDuration::from_secs(2), pause.wait_started())
        .await
        .expect("commit should reach catalog publication");
    let publication_lock = crate::table_catalog::default_table_publication_lock_path(&namespace, &table_name);
    assert!(
        metadata_backend.write_lock_is_held("warehouse", &publication_lock).await,
        "table publication fence must remain held during catalog publication"
    );
    let bucket_publication_lock = crate::table_catalog::default_table_bucket_publication_lock_path();
    assert!(
        metadata_backend
            .write_lock_is_held("warehouse", &bucket_publication_lock)
            .await,
        "table-bucket publication protection must block exclusive lifecycle changes"
    );
    for location in [&manifest_list, &manifest] {
        let object = test_snapshot_object_key("warehouse", location);
        assert!(
            metadata_backend.write_lock_is_held("warehouse", &object).await,
            "snapshot metadata lock must remain held during catalog publication: {location}"
        );
    }
    let data_object = test_snapshot_object_key("warehouse", &data_file);
    assert!(
        !metadata_backend.write_lock_is_held("warehouse", &data_object).await,
        "live data files must not consume one retained publication lock per object"
    );
    metadata_backend.lock_attempts.lock().await.clear();
    let data_plane_backend = metadata_backend.clone();
    let data_plane_publication_lock = publication_lock.clone();
    let data_plane = tokio::spawn(async move {
        crate::table_catalog::TableCatalogObjectBackend::acquire_read_lock(
            &data_plane_backend,
            "warehouse",
            &data_plane_publication_lock,
        )
        .await
    });
    let bucket_reader_backend = metadata_backend.clone();
    let bucket_reader_key = bucket_publication_lock.clone();
    let bucket_reader =
        tokio::spawn(async move { bucket_reader_backend.acquire_read_lock("warehouse", &bucket_reader_key).await });
    metadata_backend.wait_for_lock_attempts(2).await;
    assert!(!data_plane.is_finished(), "a data-plane mutation must wait for catalog publication");
    assert!(
        !bucket_reader.is_finished(),
        "the existing bucket-exclusive publication must block shared readers"
    );
    assert_eq!(
        metadata_backend
            .read_object(crate::admin::storage_api::RUSTFS_META_BUCKET, &table_key)
            .await
            .unwrap(),
        Some(before),
        "the exact Catalog head PUT is paused before publication"
    );
    pause.release();
    let committed = tokio::time::timeout(StdDuration::from_secs(2), commit)
        .await
        .expect("commit task should complete")
        .expect("commit task should join")
        .expect("standard commit should succeed");
    tokio::time::timeout(StdDuration::from_secs(2), data_plane)
        .await
        .expect("data-plane publication guard should unblock")
        .expect("data-plane guard task should join")
        .expect("data-plane guard acquisition should succeed");
    tokio::time::timeout(StdDuration::from_secs(2), bucket_reader)
        .await
        .expect("bucket reader must resume after publication")
        .expect("bucket reader task should join")
        .expect("bucket reader should acquire the released guard");
    let after = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    assert_eq!(after.generation, before_entry.generation + 1);
    assert_ne!(after.version_token, before_entry.version_token);
    assert_eq!(committed.metadata_location, format!("s3://warehouse/{}", after.metadata_location));
    assert_eq!(committed.metadata["current-snapshot-id"], 10);
    assert!(
        !metadata_backend
            .write_lock_is_held("warehouse", &bucket_publication_lock)
            .await
    );
    assert!(
        !metadata_backend.write_lock_is_held("warehouse", &publication_lock).await,
        "table publication fence must be released after catalog publication"
    );
    for location in [&manifest_list, &manifest] {
        let object = test_snapshot_object_key("warehouse", location);
        assert!(
            !metadata_backend.write_lock_is_held("warehouse", &object).await,
            "snapshot metadata lock must be released after catalog publication: {location}"
        );
    }
}

#[tokio::test]
async fn table_local_publication_prepare_preserves_parallel_unrelated_tables() {
    use crate::table_catalog::TableCommitPublication;

    let backend = TestTableCatalogObjectBackend::content_addressed();
    let manifest_list = "s3://warehouse/tables/table-id/metadata/snap-10.avro";
    let manifest = "s3://warehouse/tables/table-id/metadata/manifest-snap-10.avro";
    let data_file = "s3://warehouse/tables/table-id/data/part-10.parquet";
    seed_test_snapshot_manifest(&backend, "warehouse", manifest_list, 10, 1, &[(data_file, 0, 1, 10, 1)]).await;
    let publication = TableCommitObjectBackend::trusted(backend.clone());
    for location in [manifest_list, manifest] {
        let key = test_snapshot_object_key("warehouse", location);
        publication.read_object("warehouse", &key).await.unwrap().unwrap();
    }
    let data_key = test_snapshot_object_key("warehouse", data_file);
    assert!(publication.object_exists("warehouse", &data_key).await.unwrap());
    publication.prepare("warehouse", "analytics", "events").await.unwrap();
    let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
    let table = crate::table_catalog::IdentifierSegment::parse("events").unwrap();
    let sibling = crate::table_catalog::IdentifierSegment::parse("metrics").unwrap();
    let table_lock = crate::table_catalog::default_table_publication_lock_path(&namespace, &table);
    let sibling_lock = crate::table_catalog::default_table_publication_lock_path(&namespace, &sibling);
    let bucket_lock = crate::table_catalog::default_table_bucket_publication_lock_path();
    assert!(!backend.write_lock_is_held("warehouse", &bucket_lock).await);
    assert!(backend.write_lock_is_held("warehouse", &table_lock).await);
    assert!(!backend.write_lock_is_held("warehouse", &data_key).await);
    for location in [manifest_list, manifest] {
        let key = test_snapshot_object_key("warehouse", location);
        assert!(backend.write_lock_is_held("warehouse", &key).await);
    }
    let sibling_guard = tokio::time::timeout(StdDuration::from_secs(2), backend.acquire_write_lock("warehouse", &sibling_lock))
        .await
        .expect("preparing one table must permit another table publication")
        .expect("unrelated table guard");
    drop(sibling_guard);
    let bucket_guard = tokio::time::timeout(StdDuration::from_secs(2), backend.acquire_read_lock("warehouse", &bucket_lock))
        .await
        .expect("table-local preparation must not serialize the bucket")
        .expect("shared bucket guard");
    drop(bucket_guard);
    backend.lock_attempts.lock().await.clear();
    let waiting_backend = backend.clone();
    let waiting_key = table_lock.clone();
    let same_table = tokio::spawn(async move { waiting_backend.acquire_read_lock("warehouse", &waiting_key).await });
    backend.wait_for_lock_attempts(1).await;
    assert!(!same_table.is_finished(), "the prepared table must remain protected");
    publication.complete();
    tokio::time::timeout(StdDuration::from_secs(2), same_table)
        .await
        .expect("same-table reader must resume after completion")
        .expect("same-table reader task")
        .expect("same-table reader guard");
    assert!(!backend.write_lock_is_held("warehouse", &table_lock).await);
    for location in [manifest_list, manifest] {
        let key = test_snapshot_object_key("warehouse", location);
        assert!(!backend.write_lock_is_held("warehouse", &key).await);
    }
}

#[tokio::test]
async fn commit_publication_authority_unavailable_returns_503_without_catalog_advance() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let before = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let new_metadata = crate::table_catalog::table_metadata_file_path_for_entry(&before, "00002.metadata.json")
        .expect("candidate stays in the table metadata directory");
    metadata_backend.put_json("warehouse", &new_metadata, created.metadata).await;
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    metadata_backend
        .fail_next_write_lock(
            crate::table_catalog::default_table_publication_lock_path(&namespace, &table),
            crate::table_catalog::TableCatalogStoreError::Unavailable(
                "failed to acquire catalog table lock: quorum required 3, achieved 1".to_string(),
            ),
        )
        .await;
    let commit_backend = TableCommitObjectBackend::trusted(metadata_backend);

    let error = publish_table_commit(
        &store,
        &commit_backend,
        false,
        crate::table_catalog::TableCommitRequest {
            table_bucket: "warehouse".to_string(),
            namespace: "analytics".to_string(),
            table: "events".to_string(),
            commit_id: "authority-unavailable".to_string(),
            idempotency_key: None,
            operation: "append".to_string(),
            expected_version_token: before.version_token.clone(),
            expected_metadata_location: before.metadata_location.clone(),
            new_metadata_location: new_metadata,
            requirements: Vec::new(),
            writer: Some("authority-contract-test".to_string()),
        },
        None,
    )
    .await
    .expect_err("missing publication authority must fail before catalog publication");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
    assert_eq!(error.status_code(), Some(StatusCode::SERVICE_UNAVAILABLE));
    assert_eq!(error.message(), Some("table catalog is temporarily unavailable"));
    let after = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should remain");
    assert_eq!(after.metadata_location, before.metadata_location);
    assert_eq!(after.version_token, before.version_token);
    assert_eq!(after.generation, before.generation);
    assert!(
        store.commits.lock().await.is_empty(),
        "an unattempted commit must not enter recovery history"
    );
}

#[tokio::test]
async fn rolling_upgrade_commit_retains_legacy_data_file_guard_until_publication_completes() {
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let data_file = "tables/table-id/data/part-00001.parquet";
    metadata_backend.put_bytes("warehouse", data_file, b"data".to_vec()).await;
    let commit_backend = TableCommitObjectBackend::rolling_upgrade(metadata_backend.clone());
    assert!(
        crate::table_catalog::TableCatalogObjectBackend::object_exists(&commit_backend, "warehouse", data_file)
            .await
            .expect("data-file discovery should succeed")
    );

    crate::table_catalog::TableCatalogObjectBackend::prepare_table_commit_publication(
        &commit_backend,
        "warehouse",
        "analytics",
        "events",
    )
    .await
    .expect("rolling-upgrade publication should prepare");
    assert!(
        metadata_backend.write_lock_is_held("warehouse", data_file).await,
        "old-node object writers must remain fenced until every node uses table publication locks"
    );

    let old_writer_backend = metadata_backend.clone();
    let old_writer = tokio::spawn(async move {
        crate::table_catalog::TableCatalogObjectBackend::acquire_write_lock(&old_writer_backend, "warehouse", data_file).await
    });
    metadata_backend.wait_for_lock_attempts(3).await;
    assert!(!old_writer.is_finished(), "an old-node object writer must wait for catalog publication");

    crate::table_catalog::TableCatalogObjectBackend::complete_table_commit_publication(&commit_backend);
    tokio::time::timeout(StdDuration::from_secs(2), old_writer)
        .await
        .expect("old-node writer should continue after publication")
        .expect("old-node writer task should join")
        .expect("old-node writer lock acquisition should succeed");
}

#[tokio::test]
async fn rolling_upgrade_initial_publication_fences_old_and_new_data_plane_writers() {
    let pause = TestCatalogPublishPause::default();
    let store = Arc::new(TestTableCatalogStore {
        register_table_pause: Some(pause.clone()),
        ..Default::default()
    });
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(store.as_ref(), "warehouse", true)
        .await
        .expect("table bucket entry should seed");
    create_namespace_response(
        store.as_ref(),
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should seed");

    let data_file = "tables/table-id/data/part-00001.parquet";
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    metadata_backend.put_bytes("warehouse", data_file, b"data".to_vec()).await;
    let publication_backend = TableCommitObjectBackend::rolling_upgrade(metadata_backend.clone());
    assert!(
        crate::table_catalog::TableCatalogObjectBackend::object_exists(&publication_backend, "warehouse", data_file)
            .await
            .expect("data-file discovery should succeed")
    );
    let entry = crate::table_catalog::TableEntry {
        vector_head_binding: None,
        vector_index_definition: None,
        vector_maintenance_binding: None,
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: "warehouse".to_string(),
        namespace: namespace.public_name(),
        table: "events".to_string(),
        table_id: "table-id".to_string(),
        table_uuid: "table-uuid".to_string(),
        format: "ICEBERG".to_string(),
        format_version: 2,
        warehouse_location: "s3://warehouse/tables/table-id".to_string(),
        metadata_location: "s3://warehouse/tables/table-id/metadata/v1.metadata.json".to_string(),
        version_token: "token-v1".to_string(),
        generation: 1,
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties: BTreeMap::new(),
        created_at: None,
        updated_at: None,
    };
    let register_store = Arc::clone(&store);
    let register_backend = publication_backend.clone();
    let register = tokio::spawn(async move { register_store.register_table_with_publication(entry, &register_backend).await });

    tokio::time::timeout(StdDuration::from_secs(2), pause.wait_started())
        .await
        .expect("registration should reach catalog publication");
    let bucket_publication_lock = crate::table_catalog::default_table_bucket_publication_lock_path();
    assert!(
        metadata_backend
            .write_lock_is_held("warehouse", &bucket_publication_lock)
            .await,
        "initial publication must retain the bucket fence before the table entry is visible"
    );
    assert!(
        metadata_backend.write_lock_is_held("warehouse", data_file).await,
        "rolling-upgrade publication must retain the exact object guard for old-node writers"
    );
    assert!(
        store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("table lookup should succeed")
            .is_none(),
        "the table must still be invisible while the registration is paused"
    );

    metadata_backend.lock_attempts.lock().await.clear();
    let new_writer_backend = metadata_backend.clone();
    let new_writer_lock = bucket_publication_lock.clone();
    let new_writer = tokio::spawn(async move {
        crate::table_catalog::TableCatalogObjectBackend::acquire_read_lock(&new_writer_backend, "warehouse", &new_writer_lock)
            .await
    });
    let old_writer_backend = metadata_backend.clone();
    let old_writer = tokio::spawn(async move {
        crate::table_catalog::TableCatalogObjectBackend::acquire_write_lock(&old_writer_backend, "warehouse", data_file).await
    });
    metadata_backend.wait_for_lock_attempts(2).await;
    assert!(
        !new_writer.is_finished(),
        "a new-node first-publication writer must wait on the table-bucket fence"
    );
    assert!(!old_writer.is_finished(), "an old-node writer must wait on the exact object guard");

    pause.release();
    tokio::time::timeout(StdDuration::from_secs(2), register)
        .await
        .expect("registration should complete after the pause is released")
        .expect("registration task should join")
        .expect("registration should succeed");
    tokio::time::timeout(StdDuration::from_secs(2), new_writer)
        .await
        .expect("new-node writer should continue after registration")
        .expect("new-node writer task should join")
        .expect("new-node writer guard acquisition should succeed");
    tokio::time::timeout(StdDuration::from_secs(2), old_writer)
        .await
        .expect("old-node writer should continue after registration")
        .expect("old-node writer task should join")
        .expect("old-node writer guard acquisition should succeed");
}

#[tokio::test]
async fn warehouse_relocation_holds_bucket_fence_before_catalog_publication() {
    let pause = TestCatalogPublishPause::default();
    let store = Arc::new(TestTableCatalogStore {
        commit_table_pause: Some(pause.clone()),
        ..Default::default()
    });
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(store.as_ref(), &metadata_backend, &namespace).await;
    let current = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let mut target_metadata = created.metadata;
    target_metadata["location"] = serde_json::json!("s3://warehouse/tables/relocated-table-id");
    let table_bucket_fence_required =
        table_warehouse_location_changes(&current, &target_metadata).expect("relocated warehouse location should be valid");
    assert!(table_bucket_fence_required);

    let new_metadata = crate::table_catalog::table_metadata_file_path_for_entry(&current, "00002.metadata.json")
        .expect("candidate stays in the table metadata directory");
    metadata_backend.put_json("warehouse", &new_metadata, target_metadata).await;

    let commit_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let commit_store = Arc::clone(&store);
    let commit = tokio::spawn(async move {
        publish_table_commit(
            commit_store.as_ref(),
            &commit_backend,
            table_bucket_fence_required,
            crate::table_catalog::TableCommitRequest {
                table_bucket: "warehouse".to_string(),
                namespace: "analytics".to_string(),
                table: "events".to_string(),
                commit_id: "relocate-commit".to_string(),
                idempotency_key: None,
                operation: "set-location".to_string(),
                expected_version_token: current.version_token,
                expected_metadata_location: current.metadata_location,
                new_metadata_location: new_metadata,
                requirements: Vec::new(),
                writer: Some("test".to_string()),
            },
            None,
        )
        .await
    });

    tokio::time::timeout(StdDuration::from_secs(2), pause.wait_started())
        .await
        .expect("relocation should reach catalog publication");
    let bucket_publication_lock = crate::table_catalog::default_table_bucket_publication_lock_path();
    assert!(
        metadata_backend
            .write_lock_is_held("warehouse", &bucket_publication_lock)
            .await,
        "warehouse relocation must retain the table-bucket fence before pointer publication"
    );
    metadata_backend.lock_attempts.lock().await.clear();
    let writer_backend = metadata_backend.clone();
    let writer_lock = bucket_publication_lock.clone();
    let writer = tokio::spawn(async move {
        crate::table_catalog::TableCatalogObjectBackend::acquire_read_lock(&writer_backend, "warehouse", &writer_lock).await
    });
    metadata_backend.wait_for_lock_attempts(1).await;
    assert!(
        !writer.is_finished(),
        "a writer in the new warehouse prefix must wait for relocation publication"
    );

    pause.release();
    tokio::time::timeout(StdDuration::from_secs(2), commit)
        .await
        .expect("relocation commit should complete")
        .expect("relocation task should join")
        .expect("relocation commit should succeed");
    tokio::time::timeout(StdDuration::from_secs(2), writer)
        .await
        .expect("writer should continue after relocation publication")
        .expect("writer task should join")
        .expect("writer guard acquisition should succeed");
}

#[tokio::test]
async fn commit_publication_lock_order_remains_compatible_with_old_maintenance_nodes() {
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let current_metadata = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00001.metadata.json");
    let new_metadata = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002.metadata.json");
    let store = Arc::new(crate::table_catalog::ObjectTableCatalogStore::new(metadata_backend.clone()));
    seed_object_table_for_metadata_maintenance(
        store.as_ref(),
        &metadata_backend,
        "warehouse",
        &namespace,
        &table,
        current_metadata.clone(),
    )
    .await;
    let metadata = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");
    metadata_backend
        .put_json("warehouse", &current_metadata, metadata.clone())
        .await;
    metadata_backend.put_json("warehouse", &new_metadata, metadata).await;
    let commit_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    crate::table_catalog::TableCatalogObjectBackend::read_object(&commit_backend, "warehouse", &current_metadata)
        .await
        .expect("base metadata discovery should succeed")
        .expect("base metadata should exist");
    crate::table_catalog::TableCatalogObjectBackend::read_object(&commit_backend, "warehouse", &new_metadata)
        .await
        .expect("new metadata discovery should succeed")
        .expect("new metadata should exist");

    let table_path = crate::table_catalog::TableCatalogObjectPaths::default().table_entry_path("warehouse", &namespace, &table);
    let old_table_guard = crate::table_catalog::TableCatalogObjectBackend::acquire_write_lock(
        &metadata_backend,
        crate::admin::storage_api::RUSTFS_META_BUCKET,
        &table_path,
    )
    .await
    .expect("old maintenance node should acquire the table lock first");
    metadata_backend.lock_attempts.lock().await.clear();
    let commit_store = Arc::clone(&store);
    let publication_backend = commit_backend.clone();
    let commit_new_metadata = new_metadata.clone();
    let commit = tokio::spawn(async move {
        commit_store
            .commit_table_with_publication(
                crate::table_catalog::TableCommitRequest {
                    table_bucket: "warehouse".to_string(),
                    namespace: "analytics".to_string(),
                    table: "events".to_string(),
                    commit_id: "mixed-version-lock-order".to_string(),
                    idempotency_key: None,
                    operation: "append".to_string(),
                    expected_version_token: "token-v1".to_string(),
                    expected_metadata_location: current_metadata,
                    new_metadata_location: commit_new_metadata,
                    requirements: Vec::new(),
                    writer: Some("rolling-upgrade-test".to_string()),
                },
                &publication_backend,
            )
            .await
    });
    metadata_backend.wait_for_lock_attempts(3).await;
    let migration_lock = crate::table_catalog::TableCatalogObjectPaths::default().catalog_backup_fence_lock_path("warehouse");
    assert_eq!(
        metadata_backend.lock_attempts.lock().await.as_slice(),
        &[
            (
                "warehouse".to_string(),
                crate::table_catalog::default_table_bucket_publication_lock_path()
            ),
            (crate::admin::storage_api::RUSTFS_META_BUCKET.to_string(), migration_lock),
            (crate::admin::storage_api::RUSTFS_META_BUCKET.to_string(), table_path),
        ]
    );

    let old_object_guard = tokio::time::timeout(
        StdDuration::from_secs(2),
        crate::table_catalog::TableCatalogObjectBackend::acquire_write_lock(&metadata_backend, "warehouse", &new_metadata),
    )
    .await
    .expect("new commit must not hold object locks while waiting for the old table lock")
    .expect("old maintenance node should acquire the object lock");
    drop(old_object_guard);
    drop(old_table_guard);
    tokio::time::timeout(StdDuration::from_secs(2), commit)
        .await
        .expect("commit should complete after old maintenance releases its locks")
        .expect("commit task should join")
        .expect("commit should succeed");
}

#[tokio::test]
async fn commit_publication_acquires_discovered_object_locks_in_key_order() {
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let first = "metadata/a.json";
    let last = "metadata/z.json";
    metadata_backend.put_bytes("warehouse", first, b"a".to_vec()).await;
    metadata_backend.put_bytes("warehouse", last, b"z".to_vec()).await;
    let commit_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());

    crate::table_catalog::TableCatalogObjectBackend::read_object(&commit_backend, "warehouse", last)
        .await
        .expect("last object discovery should succeed");
    let first_writer = crate::table_catalog::TableCatalogObjectBackend::acquire_write_lock(&metadata_backend, "warehouse", first)
        .await
        .expect("first object writer should acquire its lock");
    tokio::time::timeout(
        StdDuration::from_secs(2),
        crate::table_catalog::TableCatalogObjectBackend::read_object(&commit_backend, "warehouse", first),
    )
    .await
    .expect("discovery must not retain the last object's lock")
    .expect("first object discovery should succeed");

    metadata_backend.lock_attempts.lock().await.clear();
    let publication_backend = commit_backend.clone();
    let publication = tokio::spawn(async move {
        crate::table_catalog::TableCatalogObjectBackend::prepare_table_commit_publication(
            &publication_backend,
            "warehouse",
            "analytics",
            "events",
        )
        .await
    });
    metadata_backend.wait_for_lock_attempts(2).await;
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let publication_lock = crate::table_catalog::default_table_publication_lock_path(&namespace, &table);
    assert_eq!(
        metadata_backend.lock_attempts.lock().await.as_slice(),
        &[
            ("warehouse".to_string(), publication_lock.clone()),
            ("warehouse".to_string(), first.to_string()),
        ]
    );

    let last_writer = tokio::time::timeout(
        StdDuration::from_secs(2),
        crate::table_catalog::TableCatalogObjectBackend::acquire_write_lock(&metadata_backend, "warehouse", last),
    )
    .await
    .expect("publication waiting on the first key must not retain the last key")
    .expect("last object writer should acquire its lock");
    assert_eq!(
        metadata_backend.lock_attempts.lock().await.pop(),
        Some(("warehouse".to_string(), last.to_string()))
    );
    drop(last_writer);
    drop(first_writer);
    tokio::time::timeout(StdDuration::from_secs(2), publication)
        .await
        .expect("ordered publication locking should complete")
        .expect("publication task should join")
        .expect("publication preparation should succeed");
    assert_eq!(
        metadata_backend.lock_attempts.lock().await.as_slice(),
        &[
            ("warehouse".to_string(), publication_lock),
            ("warehouse".to_string(), first.to_string()),
            ("warehouse".to_string(), last.to_string()),
        ]
    );
    crate::table_catalog::TableCatalogObjectBackend::complete_table_commit_publication(&commit_backend);
}

#[tokio::test]
async fn catalog_publication_reads_graph_once_for_registration_and_relocation() {
    for relocate in [false, true] {
        let backend = TestTableCatalogObjectBackend::content_addressed();
        let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
        let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace");
        let (metadata_location, mut metadata, version_token) = if relocate {
            let created = create_standard_events_table(&store, &backend, &namespace).await;
            let current = store
                .load_table("warehouse", "analytics", "events")
                .await
                .expect("load table")
                .expect("table exists");
            let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table");
            (
                crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002-relocation.metadata.json"),
                created.metadata,
                Some(current.version_token),
            )
        } else {
            let (_, location) = seed_events_registration_target(&store, &backend).await;
            (
                location,
                test_table_metadata_json("metadata-table-uuid", "s3://warehouse/tables/table-id"),
                None,
            )
        };
        let warehouse = "s3://warehouse/tables/revision-graph";
        let manifest_list = format!("{warehouse}/metadata/snap-10.avro");
        let manifest = format!("{warehouse}/metadata/manifest-snap-10.avro");
        let data_file = format!("{warehouse}/data/part-10.parquet");
        metadata["location"] = serde_json::json!(warehouse);
        metadata["last-sequence-number"] = serde_json::json!(1);
        metadata["snapshots"] = serde_json::json!([{
            "snapshot-id": 10, "sequence-number": 1, "timestamp-ms": 10,
            "manifest-list": manifest_list, "summary": {"operation": "append"}
        }]);
        metadata["current-snapshot-id"] = serde_json::json!(10);
        metadata["refs"] = serde_json::json!({"main": {"type": "branch", "snapshot-id": 10}});
        backend.put_json("warehouse", &metadata_location, metadata).await;
        seed_test_snapshot_manifest(&backend, "warehouse", &manifest_list, 10, 1, &[(&data_file, 0, 1, 10, 1)]).await;
        let commit = TableCommitObjectBackend::trusted(backend.clone());
        if let Some(version_token) = version_token {
            update_table_metadata_location_response(
                &store,
                &commit,
                "warehouse",
                &namespace,
                "events",
                UpdateTableMetadataLocationRequest {
                    metadata_location: table_metadata_location_for_client("warehouse", &metadata_location),
                    version_token,
                    commit_id: Some("revision-relocation".to_string()),
                    idempotency_key: None,
                },
            )
            .await
            .expect("relocation publishes the validated graph");
        } else {
            register_table_response(
                &store,
                &commit,
                "warehouse",
                &namespace,
                RegisterTableRequest {
                    name: "events".to_string(),
                    metadata_location: metadata_location.clone(),
                    overwrite: false,
                },
                true,
            )
            .await
            .expect("registration publishes the validated graph");
        }
        let published = store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("load published table")
            .expect("table exists");
        assert_eq!(published.warehouse_location, warehouse);
        assert_eq!(published.metadata_location, metadata_location);
        let state = backend.state.lock().await;
        for location in [&manifest_list, &manifest] {
            let key = ("warehouse".to_string(), test_snapshot_object_key("warehouse", location));
            assert_eq!(
                state.read_attempts.get(&key),
                Some(&1),
                "manifest bodies must be read once, before the bucket fence: {location}"
            );
            assert_eq!(
                state.read_lock_acquisitions.get(&key),
                Some(&1),
                "publication must retain the manifest object read lock"
            );
        }
    }
}

#[tokio::test]
async fn catalog_create_binds_generated_metadata_before_publication() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace");
    let created = create_standard_events_table(&store, &backend, &namespace).await;
    let object = table_metadata_location_for_catalog("warehouse", &created.metadata_location).expect("metadata key");
    let state = backend.state.lock().await;
    let key = ("warehouse".to_string(), object);
    assert_eq!(
        state.read_attempts.get(&key),
        Some(&1),
        "initial create keeps its generated metadata SHA read bounded"
    );
    assert!(
        state
            .objects
            .get(&key)
            .expect("created metadata exists")
            .body_revision
            .is_some()
    );
    assert_eq!(
        state.read_lock_acquisitions.get(&key),
        Some(&1),
        "create keeps its metadata body stable until publication"
    );
}

#[tokio::test]
async fn commit_publication_revalidates_legacy_bytes_with_a_total_budget() {
    use crate::table_catalog::{TableCatalogObjectBackend as _, TableCatalogStoreError};

    let backend = TestTableCatalogObjectBackend::content_addressed();
    let first = "metadata/legacy-first.avro";
    let second = "metadata/legacy-second.avro";
    let payload = vec![b'x'; TABLE_COMMIT_LEGACY_REVALIDATION_MAX_BYTES / 2 + 1];
    for object in [first, second] {
        backend.put_bytes("warehouse", object, payload.clone()).await;
        backend
            .state
            .lock()
            .await
            .objects
            .get_mut(&("warehouse".to_string(), object.to_string()))
            .expect("legacy fixture exists")
            .body_revision = None;
    }
    let commit = TableCommitObjectBackend::trusted(backend.clone());
    commit
        .read_object("warehouse", first)
        .await
        .expect("first legacy object fits");
    commit
        .read_object("warehouse", first)
        .await
        .expect("repeated observations do not consume the budget twice");
    let error = commit
        .read_object("warehouse", second)
        .await
        .expect_err("combined legacy payload exceeds the budget");
    assert!(matches!(error, TableCatalogStoreError::Unavailable(_)));
    assert!(
        backend.lock_attempts.lock().await.is_empty(),
        "oversized legacy validation fails before publication locks"
    );

    // A supported small legacy object still uses the original body fingerprint,
    // even when metadata and the absent revision cannot distinguish an overwrite.
    let legacy = "metadata/legacy-small.json";
    backend.put_bytes("warehouse", legacy, b"before".to_vec()).await;
    backend
        .state
        .lock()
        .await
        .objects
        .get_mut(&("warehouse".to_string(), legacy.to_string()))
        .expect("small legacy fixture exists")
        .body_revision = None;
    let commit = TableCommitObjectBackend::trusted(backend.clone());
    commit.read_object("warehouse", legacy).await.expect("read legacy object");
    backend
        .state
        .lock()
        .await
        .objects
        .get_mut(&("warehouse".to_string(), legacy.to_string()))
        .expect("legacy object remains")
        .data = b"after!".to_vec();
    let error = commit
        .prepare_table_commit_publication("warehouse", "analytics", "events")
        .await
        .expect_err("legacy SHA validation detects an equal-length overwrite with unchanged metadata");
    assert!(matches!(error, TableCatalogStoreError::Conflict(_)));

    // Rewriting old objects supplies fresh server revisions and removes the
    // legacy-only size restriction without removing publication validation.
    for object in [first, second] {
        backend.put_bytes("warehouse", object, payload.clone()).await;
    }
    let commit = TableCommitObjectBackend::trusted(backend.clone());
    for object in [first, second] {
        commit
            .read_object("warehouse", object)
            .await
            .expect("rewritten object can be validated");
    }
    let reads = backend.read_call_count().await;
    commit
        .begin_table_bucket_commit_publication("warehouse")
        .await
        .expect("take bucket fence");
    commit
        .prepare_table_commit_publication("warehouse", "analytics", "events")
        .await
        .expect("publish rewritten objects");
    assert_eq!(
        backend.read_call_count().await,
        reads,
        "revision validation must not reread bodies under the bucket fence"
    );
    commit.complete_table_commit_publication();
}

#[tokio::test]
async fn commit_publication_bounds_unread_generated_metadata() {
    use crate::table_catalog::{TableCatalogObjectBackend as _, TableCatalogPutPrecondition, TableCatalogStoreError};
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let payload = vec![b'x'; TABLE_COMMIT_LEGACY_REVALIDATION_MAX_BYTES + 1];
    let commit = TableCommitObjectBackend::trusted(backend.clone());
    commit
        .put_object("warehouse", "metadata/generated.json", payload, TableCatalogPutPrecondition::IfAbsent)
        .await
        .expect("write generated metadata before its normal readback");
    let error = commit
        .prepare_table_commit_publication("warehouse", "analytics", "events")
        .await
        .expect_err("publication cannot read oversized unbound generated metadata under its locks");
    assert!(matches!(error, TableCatalogStoreError::Unavailable(_)));
    assert!(backend.lock_attempts.lock().await.is_empty());
    assert_eq!(backend.read_call_count().await, 0);
    commit
        .read_object("warehouse", "metadata/generated.json")
        .await
        .expect("the existing generated metadata readback binds the revision");
    let reads = backend.read_call_count().await;
    commit
        .prepare_table_commit_publication("warehouse", "analytics", "events")
        .await
        .expect("bound generated metadata can publish");
    assert_eq!(backend.read_call_count().await, reads);
    commit.complete_table_commit_publication();
}

#[tokio::test]
async fn commit_publication_accepts_metadata_only_changes_with_same_body_revision() {
    use crate::table_catalog::TableCatalogObjectBackend as _;
    let backend = TestTableCatalogObjectBackend::content_addressed();
    backend
        .put_bytes("warehouse", "metadata/current.json", b"unchanged body".to_vec())
        .await;
    let commit = TableCommitObjectBackend::trusted(backend.clone());
    commit
        .read_object("warehouse", "metadata/current.json")
        .await
        .expect("observe body");
    {
        let mut state = backend.state.lock().await;
        let object = state
            .objects
            .get_mut(&("warehouse".to_string(), "metadata/current.json".to_string()))
            .expect("object exists");
        object.etag = "metadata-only-update".to_string();
        object.mod_time = Some(time::OffsetDateTime::now_utc());
    }
    commit
        .prepare_table_commit_publication("warehouse", "analytics", "events")
        .await
        .expect("unchanged body remains valid after a metadata-only update");
    assert_eq!(backend.read_call_count().await, 1);
    commit.complete_table_commit_publication();
}

#[tokio::test]
async fn commit_publication_accepts_unchanged_legacy_bytes() {
    use crate::table_catalog::TableCatalogObjectBackend as _;
    let backend = TestTableCatalogObjectBackend::content_addressed();
    backend
        .put_bytes("warehouse", "metadata/legacy.json", b"unchanged".to_vec())
        .await;
    backend
        .state
        .lock()
        .await
        .objects
        .get_mut(&("warehouse".to_string(), "metadata/legacy.json".to_string()))
        .expect("legacy fixture exists")
        .body_revision = None;
    let commit = TableCommitObjectBackend::trusted(backend.clone());
    commit
        .read_object("warehouse", "metadata/legacy.json")
        .await
        .expect("observe legacy body");
    commit
        .prepare_table_commit_publication("warehouse", "analytics", "events")
        .await
        .expect("small legacy object remains supported");
    assert_eq!(
        backend.read_call_count().await,
        2,
        "legacy body must still be verified under its object lock"
    );
    commit.complete_table_commit_publication();
}

#[tokio::test]
async fn catalog_body_revision_changes_on_real_identical_body_overwrite() {
    use crate::table_catalog::{EcStoreTableCatalogObjectBackend, TableCatalogObjectBackend as _, TableCatalogPutPrecondition};
    let (_temp_dir, _disk_paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = "catalog-body-revision";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    let backend = EcStoreTableCatalogObjectBackend::new(store);
    backend
        .put_object(bucket, "manifest.avro", b"same bytes".to_vec(), TableCatalogPutPrecondition::IfAbsent)
        .await
        .expect("write object");
    let before = backend
        .read_object(bucket, "manifest.avro")
        .await
        .expect("read body")
        .expect("object exists");
    let before_stat = backend
        .object_metadata(bucket, "manifest.avro")
        .await
        .expect("stat body")
        .expect("object exists");
    assert!(before.body_revision.is_some());
    assert_eq!(before.body_revision, before_stat.body_revision);
    backend
        .put_object(
            bucket,
            "manifest.avro",
            b"same bytes".to_vec(),
            TableCatalogPutPrecondition::IfMatch(before.etag.clone().expect("etag exists")),
        )
        .await
        .expect("overwrite same bytes");
    let after = backend
        .read_object(bucket, "manifest.avro")
        .await
        .expect("read overwritten body")
        .expect("object exists");
    let after_stat = backend
        .object_metadata(bucket, "manifest.avro")
        .await
        .expect("stat overwritten body")
        .expect("object exists");
    assert_eq!(before.etag, after.etag);
    assert_ne!(before.body_revision, after.body_revision);
    assert_eq!(after.body_revision, after_stat.body_revision);
}

#[tokio::test]
async fn commit_publication_revalidates_objects_after_ordered_lock_acquisition() {
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let object = "metadata/current.json";
    metadata_backend.put_bytes("warehouse", object, b"before".to_vec()).await;
    let commit_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    crate::table_catalog::TableCatalogObjectBackend::read_object(&commit_backend, "warehouse", object)
        .await
        .expect("object discovery should succeed");
    metadata_backend.put_bytes("warehouse", object, b"after".to_vec()).await;

    let error = crate::table_catalog::TableCatalogObjectBackend::prepare_table_commit_publication(
        &commit_backend,
        "warehouse",
        "analytics",
        "events",
    )
    .await
    .expect_err("changed object must fail publication preparation");
    assert!(matches!(error, crate::table_catalog::TableCatalogStoreError::Conflict(_)));
}

#[tokio::test]
async fn commit_publication_binds_fingerprint_to_returned_bytes() {
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let object = "metadata/current.json";
    let original = b"original".to_vec();
    let replacement = b"replacement".to_vec();
    let original_etag = hex_sha256(&original, str::to_string);
    metadata_backend.state.lock().await.objects.insert(
        ("warehouse".to_string(), object.to_string()),
        TestCatalogObjectRecord {
            body_revision: Some(Uuid::new_v4()),
            data: replacement,
            etag: original_etag.clone(),
            mod_time: None,
        },
    );
    let commit_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    crate::table_catalog::TableCatalogObjectBackend::read_object(&commit_backend, "warehouse", object)
        .await
        .expect("replacement bytes should be discovered")
        .expect("replacement object should exist");
    metadata_backend.state.lock().await.objects.insert(
        ("warehouse".to_string(), object.to_string()),
        TestCatalogObjectRecord {
            body_revision: Some(Uuid::new_v4()),
            data: original,
            etag: original_etag,
            mod_time: None,
        },
    );

    let error = crate::table_catalog::TableCatalogObjectBackend::prepare_table_commit_publication(
        &commit_backend,
        "warehouse",
        "analytics",
        "events",
    )
    .await
    .expect_err("restoring the statted version after reading replacement bytes must fail publication");

    assert!(matches!(error, crate::table_catalog::TableCatalogStoreError::Conflict(_)));
}

#[tokio::test]
async fn standard_commit_publishes_more_than_ten_thousand_live_files() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should include the table location");
    let manifest_list = format!("{table_location}/metadata/boundary-list.avro");
    let manifest = format!("{table_location}/metadata/boundary-manifest.avro");
    let data_file_count = 10_001;
    let data_files = (0..data_file_count)
        .map(|index| format!("{table_location}/data/part-{index:05}.parquet"))
        .collect::<Vec<_>>();
    let manifest_files = data_files.iter().map(|file| (file.as_str(), 0, 1, 20, 1)).collect::<Vec<_>>();
    let manifest_bytes = test_manifest_avro_bytes(&manifest_files);
    metadata_backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &manifest_list),
            test_manifest_list_avro_bytes(&[(&manifest, manifest_bytes.len())], 1, 20),
        )
        .await;
    metadata_backend
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &manifest), manifest_bytes)
        .await;
    {
        let mut state = metadata_backend.state.lock().await;
        let data = vec![1];
        let etag = hex_sha256(&data, str::to_string);
        for file in &data_files {
            state.objects.insert(
                ("warehouse".to_string(), test_snapshot_object_key("warehouse", file)),
                TestCatalogObjectRecord {
                    body_revision: Some(Uuid::new_v4()),
                    data: data.clone(),
                    etag: etag.clone(),
                    mod_time: None,
                },
            );
        }
    }
    let request = serde_json::from_value(serde_json::json!({
        "commit-id": "publication-boundary",
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 20,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": manifest_list,
                    "summary": {"operation": "append"}
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 20,
                "type": "branch"
            }
        ]
    }))
    .expect("boundary commit request should parse");
    let commit_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());

    let result = standard_commit_table_response(&store, &commit_backend, "warehouse", &namespace, "events", request).await;
    let response = commit_backend
        .finish(result)
        .await
        .expect("a valid snapshot with more than ten thousand live files should publish");

    assert_eq!(response.metadata["current-snapshot-id"], 20);
    for location in [&manifest_list, &manifest] {
        let key = ("warehouse".to_string(), test_snapshot_object_key("warehouse", location));
        assert_eq!(
            metadata_backend.state.lock().await.read_attempts.get(&key),
            Some(&2),
            "graph and conflict validation each read manifests once; publication must not read them again"
        );
    }
    assert_eq!(
        store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("committed table lookup should succeed")
            .expect("committed table should exist")
            .metadata_location,
        table_metadata_location_for_catalog("warehouse", &response.metadata_location)
            .expect("response metadata location should map to the catalog object")
    );
}

#[tokio::test]
async fn commit_publication_rejects_recreated_object_observed_by_exists() {
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let object = "data/part-00001.parquet";
    metadata_backend.put_bytes("warehouse", object, b"before".to_vec()).await;
    let commit_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    assert!(
        crate::table_catalog::TableCatalogObjectBackend::object_exists(&commit_backend, "warehouse", object)
            .await
            .expect("object discovery should succeed")
    );
    crate::table_catalog::TableCatalogObjectBackend::delete_object(&metadata_backend, "warehouse", object)
        .await
        .expect("object delete should succeed");
    metadata_backend.put_bytes("warehouse", object, b"after".to_vec()).await;

    let error = crate::table_catalog::TableCatalogObjectBackend::prepare_table_commit_publication(
        &commit_backend,
        "warehouse",
        "analytics",
        "events",
    )
    .await
    .expect_err("a recreated object with different bytes must fail publication preparation");

    assert!(matches!(error, crate::table_catalog::TableCatalogStoreError::Conflict(_)));
}

#[tokio::test]
async fn standard_commit_ignores_generation_only_orphan_metadata_file() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    create_standard_events_table(&store, &metadata_backend, &namespace).await;
    metadata_backend
        .put_json(
            "warehouse",
            ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002.metadata.json",
            serde_json::json!({
                "format-version": 2,
                "table-uuid": "orphan",
                "location": "s3://warehouse/tables/table-id"
            }),
        )
        .await;

    let commit_id = "22222222-2222-4222-8222-222222222222";
    let commit_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "commit-id": commit_id,
        "updates": [
            {
                "action": "set-properties",
                "updates": {
                    "owner": "lakehouse"
                }
            }
        ]
    }))
    .expect("standard commit table request should parse");
    let commit = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        commit_request,
    )
    .await
    .expect("standard commit should not collide with generation-only orphan");

    assert_eq!(
        commit.metadata_location,
        "s3://warehouse/.rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002-22222222-2222-4222-8222-222222222222.metadata.json"
    );
    assert_eq!(commit.metadata["properties"]["owner"], "lakehouse");
}

#[tokio::test]
async fn concurrent_standard_commits_write_distinct_metadata_files_before_pointer_conflict() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    create_standard_events_table(&store, &metadata_backend, &namespace).await;

    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let metadata_backend = TestTableCatalogObjectBackend {
        state: Arc::clone(&metadata_backend.state),
        put_object_barrier: Some(barrier),
        ..TestTableCatalogObjectBackend::content_addressed()
    };
    let first_commit_id = "33333333-3333-4333-8333-333333333333";
    let second_commit_id = "44444444-4444-4444-8444-444444444444";
    let first_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "commit-id": first_commit_id,
        "updates": [
            {
                "action": "set-properties",
                "updates": {
                    "owner": "first"
                }
            }
        ]
    }))
    .expect("first standard commit table request should parse");
    let second_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "commit-id": second_commit_id,
        "updates": [
            {
                "action": "set-properties",
                "updates": {
                    "owner": "second"
                }
            }
        ]
    }))
    .expect("second standard commit table request should parse");

    let first_backend = trusted_table_commit_backend(&metadata_backend);
    let second_backend = trusted_table_commit_backend(&metadata_backend);
    let (first, second) = tokio::join!(
        commit_table_response(&store, &first_backend, "warehouse", &namespace, "events", first_request),
        commit_table_response(&store, &second_backend, "warehouse", &namespace, "events", second_request)
    );
    let success_count = [first.is_ok(), second.is_ok()].into_iter().filter(|ok| *ok).count();

    assert_eq!(success_count, 1);
    assert!(
            metadata_backend
                .object_exists(
                    "warehouse",
                    ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002-33333333-3333-4333-8333-333333333333.metadata.json"
                )
                .await
                .expect("first metadata object lookup should succeed")
        );
    assert!(
            metadata_backend
                .object_exists(
                    "warehouse",
                    ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002-44444444-4444-4444-8444-444444444444.metadata.json"
                )
                .await
                .expect("second metadata object lookup should succeed")
        );
}

#[tokio::test]
async fn standard_commit_rejects_unbound_legacy_catalog_identity() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let current_location = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json";
    let legacy_entry = table_entry_from_register_request(
        "warehouse",
        &namespace,
        RegisterTableRequest {
            name: "events".to_string(),
            metadata_location: current_location.to_string(),
            overwrite: false,
        },
    )
    .expect("table entry should build");
    assert_ne!(legacy_entry.table_uuid, "metadata-table-uuid");
    store
        .register_table(legacy_entry.clone())
        .await
        .expect("legacy table entry should register");
    metadata_backend
        .put_json(
            "warehouse",
            current_location,
            test_table_metadata_json("metadata-table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;

    let commit_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "updates": [
            {
                "action": "set-properties",
                "updates": {
                    "owner": "lakehouse"
                }
            }
        ]
    }))
    .expect("standard commit table request should parse");
    let error = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        commit_request,
    )
    .await
    .expect_err("a legacy catalog identity that does not match persisted metadata must fail closed");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
    assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
    assert_events_table_entry_unchanged(&store, &legacy_entry).await;
}

#[tokio::test]
async fn metadata_location_api_rejects_unbound_legacy_catalog_identity() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let current_location = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json";
    let legacy_entry = table_entry_from_register_request(
        "warehouse",
        &namespace,
        RegisterTableRequest {
            name: "events".to_string(),
            metadata_location: current_location.to_string(),
            overwrite: false,
        },
    )
    .expect("table entry should build");
    assert_ne!(legacy_entry.table_uuid, "metadata-table-uuid");
    store
        .register_table(legacy_entry.clone())
        .await
        .expect("legacy table entry should register");
    metadata_backend
        .put_json(
            "warehouse",
            current_location,
            test_table_metadata_json("metadata-table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    let next_location = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002.metadata.json";
    let mut next_metadata = test_table_metadata_json("metadata-table-uuid", "s3://warehouse/tables/table-id");
    next_metadata["last-sequence-number"] = serde_json::Value::from(2);
    metadata_backend.put_json("warehouse", next_location, next_metadata).await;

    let error = update_table_metadata_location_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        UpdateTableMetadataLocationRequest {
            metadata_location: next_location.to_string(),
            version_token: legacy_entry.version_token.clone(),
            commit_id: Some("commit-1".to_string()),
            idempotency_key: None,
        },
    )
    .await
    .expect_err("metadata-location updates must reject unbound legacy catalog identity");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
    assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
    assert_events_table_entry_unchanged(&store, &legacy_entry).await;
}

#[tokio::test]
async fn rename_request_cancellation_finishes_the_persisted_bucket_fence() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
    let source = crate::table_catalog::IdentifierSegment::parse("events").unwrap();
    let destination = crate::table_catalog::IdentifierSegment::parse("renamed").unwrap();
    create_standard_events_table(&store, &backend, &namespace).await;
    let original = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    let paths = crate::table_catalog::TableCatalogObjectPaths::default();
    let source_path = paths.table_entry_path("warehouse", &namespace, &source);
    let attempt = backend
        .put_attempt_count(crate::admin::storage_api::RUSTFS_META_BUCKET, &source_path)
        .await
        + 2;
    let pause = backend
        .pause_put_attempt(crate::admin::storage_api::RUSTFS_META_BUCKET, &source_path, attempt)
        .await;
    let request = tokio::spawn(table::rename_table_response(
        store.clone(),
        "warehouse".to_string(),
        namespace.clone(),
        source.clone(),
        namespace.clone(),
        destination.clone(),
    ));
    tokio::time::timeout(std::time::Duration::from_secs(10), pause.wait_started())
        .await
        .expect("rename reaches persisted fence");
    assert!(
        store
            .get_table_bucket("warehouse")
            .await
            .unwrap()
            .unwrap()
            .active_rename_id
            .is_some()
    );
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    pause.release();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while store
            .get_table_bucket("warehouse")
            .await
            .unwrap()
            .unwrap()
            .active_rename_id
            .is_some()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("detached mutation clears the durable fence");
    let renamed = store.load_table("warehouse", "analytics", "renamed").await.unwrap().unwrap();
    assert_eq!(renamed.table_id, original.table_id);
    assert_eq!(renamed.metadata_location, original.metadata_location);
    assert!(store.load_table("warehouse", "analytics", "events").await.unwrap().is_none());
    assert!(
        store
            .resolve_table_data_plane_resource("warehouse", "ordinary.txt")
            .await
            .unwrap()
            .is_none()
    );
    table::rename_table_response(store.clone(), "warehouse".to_string(), namespace.clone(), destination, namespace, source)
        .await
        .expect("subsequent ordinary rename succeeds");
    assert!(store.load_table("warehouse", "analytics", "events").await.unwrap().is_some());
}

#[tokio::test]
async fn table_metadata_maintenance_helper_runs_dry_run_and_delete() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let old = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00001.metadata.json");
    let current = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002.metadata.json");

    seed_object_table_for_metadata_maintenance(&store, &backend, bucket, &namespace, &table, current.clone()).await;
    backend
        .put_json_with_mod_time(bucket, &old, serde_json::json!({}), Some(OffsetDateTime::UNIX_EPOCH))
        .await;
    backend
        .put_json_with_mod_time(
            bucket,
            &current,
            serde_json::json!({
                "current-snapshot-id": 20,
                "metadata-log": [],
                "snapshots": [
                    {
                        "snapshot-id": 10,
                        "timestamp-ms": 1000,
                        "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-10.avro"
                    },
                    {
                        "snapshot-id": 20,
                        "timestamp-ms": 2000,
                        "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-20.avro"
                    }
                ],
                "refs": {
                    "main": {
                        "snapshot-id": 20,
                        "type": "branch"
                    }
                }
            }),
            Some(OffsetDateTime::UNIX_EPOCH),
        )
        .await;

    let default_config = store
        .get_table_maintenance_config(bucket, "analytics", "events")
        .await
        .expect("default maintenance config should load");
    assert_eq!(default_config, crate::table_catalog::TableMaintenanceConfig::default());
    let config = store
        .put_table_maintenance_config(
            bucket,
            "analytics",
            "events",
            crate::table_catalog::TableMaintenanceConfig {
                version: crate::table_catalog::TABLE_MAINTENANCE_CONFIG_VERSION,
                retain_recent_metadata_files: 2,
                delete_enabled: true,
                background_enabled: false,
                ..Default::default()
            },
        )
        .await
        .expect("maintenance config should persist");
    assert_eq!(config.retain_recent_metadata_files, 2);
    assert!(config.delete_enabled);
    let background_config = store
        .put_table_maintenance_config(
            bucket,
            "analytics",
            "events",
            crate::table_catalog::TableMaintenanceConfig {
                version: crate::table_catalog::TABLE_MAINTENANCE_CONFIG_VERSION,
                retain_recent_metadata_files: 2,
                delete_enabled: true,
                background_enabled: true,
                ..Default::default()
            },
        )
        .await
        .expect("background maintenance config should persist");
    assert!(background_config.background_enabled);

    let dry_run = table_metadata_maintenance_response(
        &store,
        &backend,
        bucket,
        &namespace,
        "events",
        TableMetadataMaintenanceRequest {
            retain_recent_metadata_files: 0,
            delete: false,
            snapshot_expiration: Some(crate::table_catalog::TableSnapshotExpirationConfig {
                min_snapshots_to_keep: 1,
                max_snapshot_age_ms: 1,
            }),
            commit_snapshot_expiration: false,
            compaction: Some(crate::table_catalog::TableCompactionPlanningConfig {
                target_file_size_bytes: 512 * 1024 * 1024,
                small_file_threshold_bytes: 64 * 1024 * 1024,
                min_input_files: 2,
                max_rewrite_bytes_per_job: 1024 * 1024 * 1024,
            }),
            commit_compaction: false,
        },
    )
    .await
    .expect("metadata maintenance dry-run should succeed");
    assert_eq!(dry_run.cleanup_candidate_locations, vec![old.clone()]);
    assert_eq!(dry_run.deletable_metadata_locations, vec![old.clone()]);
    let snapshot_expiration = dry_run
        .snapshot_expiration
        .as_ref()
        .expect("dry-run report should include snapshot expiration planning");
    assert_eq!(snapshot_expiration.expiration_candidate_count, 1);
    assert_eq!(snapshot_expiration.current_snapshot_id, Some(20));
    let compaction = dry_run
        .compaction
        .as_ref()
        .expect("dry-run report should include compaction planning");
    assert_eq!(
        compaction.status,
        crate::table_catalog::TableCompactionPlanningStatus::ManualReviewRequired
    );
    assert_eq!(compaction.manual_review_count, 1);
    let stored_dry_run = store
        .get_table_metadata_maintenance_report(bucket, "analytics", "events", &dry_run.job.job_id)
        .await
        .expect("maintenance job lookup should succeed")
        .expect("maintenance job should be stored");
    assert_eq!(stored_dry_run, dry_run);
    assert!(
        backend
            .object_exists(bucket, &old)
            .await
            .expect("old metadata lookup should succeed")
    );

    let deleted = table_metadata_maintenance_response(
        &store,
        &backend,
        bucket,
        &namespace,
        "events",
        TableMetadataMaintenanceRequest {
            retain_recent_metadata_files: 0,
            delete: true,
            snapshot_expiration: None,
            commit_snapshot_expiration: false,
            compaction: None,
            commit_compaction: false,
        },
    )
    .await
    .expect("metadata maintenance delete should succeed");
    assert_eq!(deleted.cleanup_candidate_locations, vec![old.clone()]);
    assert_eq!(deleted.deletable_metadata_locations, vec![old.clone()]);
    assert!(
        !backend
            .object_exists(bucket, &old)
            .await
            .expect("old metadata lookup should succeed after delete")
    );
    let publication_lock = crate::table_catalog::default_table_publication_lock_path(&namespace, &table);
    assert!(
        backend
            .lock_attempts
            .lock()
            .await
            .contains(&(bucket.to_string(), publication_lock)),
        "metadata deletion should enter through the table publication fence"
    );
}

#[tokio::test]
async fn table_metadata_maintenance_helper_commits_snapshot_expiration() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let current = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002.metadata.json");

    seed_object_table_for_metadata_maintenance(&store, &backend, bucket, &namespace, &table, current.clone()).await;
    backend
        .put_json_with_mod_time(
            bucket,
            &current,
            serde_json::json!({
                "format-version": 2,
                "table-uuid": "table-uuid",
                "location": "s3://warehouse/tables/table-id",
                "last-sequence-number": 2,
                "last-updated-ms": 2000,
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
                "current-snapshot-id": 20,
                "metadata-log": [],
                "snapshot-log": [
                    {
                        "timestamp-ms": 1000,
                        "snapshot-id": 10
                    },
                    {
                        "timestamp-ms": 2000,
                        "snapshot-id": 20
                    }
                ],
                "snapshots": [
                    {
                        "snapshot-id": 10,
                        "sequence-number": 1,
                        "timestamp-ms": 1000,
                        "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-10.avro",
                        "summary": {"operation": "append"}
                    },
                    {
                        "snapshot-id": 20,
                        "sequence-number": 2,
                        "timestamp-ms": 2000,
                        "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-20.avro",
                        "summary": {"operation": "append"}
                    }
                ],
                "refs": {
                    "main": {
                        "snapshot-id": 20,
                        "type": "branch"
                    }
                }
            }),
            Some(OffsetDateTime::UNIX_EPOCH),
        )
        .await;
    backend.lock_attempts.lock().await.clear();

    let report = table_metadata_maintenance_response(
        &store,
        &backend,
        bucket,
        &namespace,
        "events",
        TableMetadataMaintenanceRequest {
            retain_recent_metadata_files: 0,
            delete: false,
            snapshot_expiration: Some(crate::table_catalog::TableSnapshotExpirationConfig {
                min_snapshots_to_keep: 1,
                max_snapshot_age_ms: 1,
            }),
            commit_snapshot_expiration: true,
            compaction: None,
            commit_compaction: false,
        },
    )
    .await
    .expect("snapshot expiration commit should succeed");

    let snapshot_expiration = report
        .snapshot_expiration
        .as_ref()
        .expect("maintenance report should include snapshot expiration");
    assert_eq!(snapshot_expiration.expired_snapshot_ids, vec![10]);
    let committed_location = snapshot_expiration
        .committed_metadata_location
        .as_ref()
        .expect("snapshot expiration commit should report committed metadata")
        .clone();
    assert_ne!(committed_location, current);

    let entry = store
        .load_table(bucket, "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    assert_eq!(entry.metadata_location, committed_location);
    assert_eq!(entry.generation, 2);

    let committed_object = backend
        .read_object(bucket, &entry.metadata_location)
        .await
        .expect("committed metadata lookup should succeed")
        .expect("committed metadata object should exist");
    let committed_metadata =
        serde_json::from_slice::<serde_json::Value>(&committed_object.data).expect("committed metadata should be valid JSON");
    let snapshots = committed_metadata
        .get("snapshots")
        .and_then(serde_json::Value::as_array)
        .expect("committed metadata should contain snapshots");
    assert_eq!(snapshots.len(), 1);
    assert_eq!(snapshots[0].get("snapshot-id").and_then(serde_json::Value::as_i64), Some(20));
    let snapshot_log = committed_metadata
        .get("snapshot-log")
        .and_then(serde_json::Value::as_array)
        .expect("committed metadata should contain snapshot-log");
    assert_eq!(snapshot_log.len(), 1);
    assert_eq!(
        committed_metadata["metadata-log"][0]["metadata-file"],
        serde_json::Value::String(table_metadata_location_for_client(bucket, &current))
    );
    assert!(
        backend
            .object_exists(bucket, &current)
            .await
            .expect("previous metadata lookup should succeed")
    );
    let publication_lock = crate::table_catalog::default_table_publication_lock_path(&namespace, &table);
    assert!(
        backend
            .lock_attempts
            .lock()
            .await
            .contains(&(bucket.to_string(), publication_lock)),
        "internal snapshot expiration commits should enter through the table publication fence"
    );
    assert!(
        backend.lock_attempts.lock().await.contains(&(bucket.to_string(), current)),
        "snapshot expiration must retain the metadata observation through pointer publication"
    );
}

#[tokio::test]
async fn table_metadata_maintenance_helper_commits_compaction_through_publication_observer() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let metadata_dir = crate::table_catalog::default_table_metadata_dir_path(&namespace, &table);
    let data_dir = crate::table_catalog::default_table_data_dir_path(&namespace, &table);
    let current = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002.metadata.json");
    let manifest_list = format!("{metadata_dir}/snap-20.avro");
    let manifest = format!("{metadata_dir}/manifest-20.avro");
    let left_data = format!("{data_dir}/part-left.parquet");
    let right_data = format!("{data_dir}/part-right.parquet");
    let manifest_bytes = test_manifest_avro_bytes(&[(&left_data, 0, 0, 20, 7), (&right_data, 0, 0, 20, 7)]);

    seed_object_table_for_metadata_maintenance(&store, &backend, bucket, &namespace, &table, current.clone()).await;
    backend
        .put_bytes(
            bucket,
            &manifest_list,
            test_manifest_list_avro_bytes(&[(&manifest, manifest_bytes.len())], 7, 20),
        )
        .await;
    backend.put_bytes(bucket, &manifest, manifest_bytes).await;
    backend.put_bytes(bucket, &left_data, test_parquet_i32_bytes(&[1, 2])).await;
    backend.put_bytes(bucket, &right_data, test_parquet_i32_bytes(&[3, 4])).await;
    let mut metadata = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");
    metadata["schemas"][0]["fields"][0]["type"] = serde_json::json!("int");
    metadata.as_object_mut().expect("metadata object").extend(
        serde_json::json!({
            "format-version": 2,
            "table-uuid": "table-uuid",
            "location": "s3://warehouse/tables/table-id",
            "last-sequence-number": 7,
            "last-updated-ms": 2000,
            "metadata-log": [],
            "snapshots": [{
                "snapshot-id": 20,
                "sequence-number": 7,
                "timestamp-ms": 2000,
                "manifest-list": manifest_list,
                "summary": {"operation": "append"}
            }],
            "current-snapshot-id": 20,
            "refs": {
                "main": {
                    "snapshot-id": 20,
                    "type": "branch"
                }
            }
        })
        .as_object()
        .expect("snapshot metadata fields")
        .clone(),
    );
    backend.put_json(bucket, &current, metadata).await;
    backend.lock_attempts.lock().await.clear();

    let report = table_metadata_maintenance_response(
        &store,
        &backend,
        bucket,
        &namespace,
        "events",
        TableMetadataMaintenanceRequest {
            retain_recent_metadata_files: 0,
            delete: false,
            snapshot_expiration: None,
            commit_snapshot_expiration: false,
            compaction: Some(crate::table_catalog::TableCompactionPlanningConfig {
                target_file_size_bytes: 64 * 1024,
                small_file_threshold_bytes: 64 * 1024,
                min_input_files: 2,
                max_rewrite_bytes_per_job: 128 * 1024,
            }),
            commit_compaction: true,
        },
    )
    .await
    .expect("compaction maintenance commit should succeed");

    let compaction = report.compaction.expect("maintenance report should include compaction");
    assert_eq!(compaction.status, crate::table_catalog::TableCompactionPlanningStatus::Committed);
    let lock_attempts = backend.lock_attempts.lock().await;
    for observed_object in [current, manifest_list, manifest, left_data, right_data] {
        assert!(
            lock_attempts.contains(&(bucket.to_string(), observed_object.clone())),
            "compaction must retain its content observation through pointer publication: {observed_object}"
        );
    }
}

#[tokio::test]
async fn table_metadata_maintenance_helper_rejects_snapshot_expiration_manual_review_commit() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let current = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002.metadata.json");

    seed_object_table_for_metadata_maintenance(&store, &backend, bucket, &namespace, &table, current.clone()).await;
    backend
        .put_json_with_mod_time(
            bucket,
            &current,
            serde_json::json!({
                "format-version": 2,
                "table-uuid": "table-uuid",
                "location": "s3://warehouse/tables/table-id",
                "current-snapshot-id": 20,
                "metadata-log": [],
                "snapshot-log": [],
                "snapshots": [
                    {
                        "snapshot-id": 10,
                        "timestamp-ms": 1000,
                        "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-10.avro"
                    },
                    {
                        "snapshot-id": 20,
                        "timestamp-ms": 2000,
                        "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-20.avro"
                    }
                ],
                "refs": {
                    "main": {
                        "snapshot-id": 20,
                        "type": "branch"
                    },
                    "audit": {
                        "snapshot-id": 10,
                        "type": "tag"
                    }
                }
            }),
            Some(OffsetDateTime::UNIX_EPOCH),
        )
        .await;

    let result = table_metadata_maintenance_response(
        &store,
        &backend,
        bucket,
        &namespace,
        "events",
        TableMetadataMaintenanceRequest {
            retain_recent_metadata_files: 0,
            delete: false,
            snapshot_expiration: Some(crate::table_catalog::TableSnapshotExpirationConfig {
                min_snapshots_to_keep: 1,
                max_snapshot_age_ms: 1,
            }),
            commit_snapshot_expiration: true,
            compaction: None,
            commit_compaction: false,
        },
    )
    .await;

    assert!(result.is_err());
    let entry = store
        .load_table(bucket, "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    assert_eq!(entry.metadata_location, current);
    assert_eq!(entry.generation, 1);
}

#[tokio::test]
async fn table_metadata_maintenance_helper_rejects_stale_snapshot_expiration_plan() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let current = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002.metadata.json");
    let next = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00003.metadata.json");

    let snapshot_metadata = serde_json::json!({
        "format-version": 2,
        "table-uuid": "table-uuid",
        "location": "s3://warehouse/tables/table-id",
        "current-snapshot-id": 20,
        "metadata-log": [],
        "snapshot-log": [],
        "snapshots": [
            {
                "snapshot-id": 10,
                "sequence-number": 1,
                "timestamp-ms": 1000,
                "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-10.avro",
                "summary": {"operation": "append"},
                "schema-id": 0
            },
            {
                "snapshot-id": 20,
                "sequence-number": 2,
                "timestamp-ms": 2000,
                "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-20.avro",
                "summary": {"operation": "append"},
                "schema-id": 0
            }
        ],
        "refs": {
            "main": {
                "snapshot-id": 20,
                "type": "branch"
            }
        }
    });
    let mut metadata = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");
    metadata["last-sequence-number"] = serde_json::json!(2);
    metadata["last-updated-ms"] = serde_json::json!(2000);
    metadata
        .as_object_mut()
        .expect("metadata object")
        .extend(snapshot_metadata.as_object().expect("snapshot metadata fields").clone());
    seed_object_table_for_metadata_maintenance(&store, &backend, bucket, &namespace, &table, current.clone()).await;
    backend
        .put_json_with_mod_time(bucket, &current, metadata.clone(), Some(OffsetDateTime::UNIX_EPOCH))
        .await;
    backend
        .put_json_with_mod_time(bucket, &next, metadata, Some(OffsetDateTime::UNIX_EPOCH))
        .await;

    for (snapshot_id, sequence_number) in [(10, 1), (20, 2)] {
        let manifest_list = format!("s3://warehouse/tables/table-id/metadata/snap-{snapshot_id}.avro");
        let data_file = format!("s3://warehouse/tables/table-id/data/part-{snapshot_id}.parquet");
        seed_test_snapshot_manifest(
            &backend,
            bucket,
            &manifest_list,
            snapshot_id,
            sequence_number,
            &[(&data_file, 0, 1, snapshot_id, sequence_number)],
        )
        .await;
    }

    let stale_plan = store
        .plan_table_snapshot_expiration(
            bucket,
            "analytics",
            "events",
            crate::table_catalog::TableSnapshotExpirationConfig {
                min_snapshots_to_keep: 1,
                max_snapshot_age_ms: 1,
            },
        )
        .await
        .expect("snapshot expiration plan should build");
    store
        .commit_table(crate::table_catalog::TableCommitRequest {
            table_bucket: bucket.to_string(),
            namespace: namespace.public_name(),
            table: table.as_str().to_string(),
            commit_id: "advance-pointer".to_string(),
            idempotency_key: None,
            operation: "append".to_string(),
            expected_version_token: "token-v1".to_string(),
            expected_metadata_location: current,
            new_metadata_location: next,
            requirements: Vec::new(),
            writer: Some("test".to_string()),
        })
        .await
        .expect("pointer advance should succeed");

    let result = commit_table_snapshot_expiration_response(
        &store,
        &trusted_table_commit_backend(&backend),
        bucket,
        &namespace,
        "events",
        stale_plan,
    )
    .await;

    assert!(result.is_err());
    let entry = store
        .load_table(bucket, "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    assert_eq!(entry.generation, 2);
}

#[tokio::test]
async fn table_metadata_maintenance_helper_rejects_delete_with_snapshot_expiration_commit() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");

    let result = table_metadata_maintenance_response(
        &store,
        &backend,
        "warehouse",
        &namespace,
        "events",
        TableMetadataMaintenanceRequest {
            retain_recent_metadata_files: 0,
            delete: true,
            snapshot_expiration: Some(crate::table_catalog::TableSnapshotExpirationConfig {
                min_snapshots_to_keep: 1,
                max_snapshot_age_ms: 1,
            }),
            commit_snapshot_expiration: true,
            compaction: None,
            commit_compaction: false,
        },
    )
    .await;

    assert!(result.is_err());
}

#[tokio::test]
async fn table_refs_response_reports_current_and_user_defined_refs() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let current = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00001.metadata.json");
    seed_object_table_for_metadata_maintenance(&store, &backend, bucket, &namespace, &table, current.clone()).await;
    let mut metadata = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");
    metadata["last-sequence-number"] = serde_json::Value::from(2);
    metadata["snapshots"] = serde_json::json!([
        {
            "snapshot-id": 9,
            "sequence-number": 1,
            "timestamp-ms": 1,
            "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-9.avro",
            "summary": {"operation": "append"}
        },
        {
            "snapshot-id": 10,
            "parent-snapshot-id": 9,
            "sequence-number": 2,
            "timestamp-ms": 2,
            "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-10.avro",
            "summary": {"operation": "append"}
        }
    ]);
    metadata["current-snapshot-id"] = serde_json::Value::from(10);
    metadata["snapshot-log"] = serde_json::json!([
        {"timestamp-ms": 1, "snapshot-id": 9},
        {"timestamp-ms": 2, "snapshot-id": 10}
    ]);
    metadata["refs"] = serde_json::json!({
        "main": {"snapshot-id": 10, "type": "branch"},
        "audit": {"snapshot-id": 9, "type": "tag"}
    });
    backend
        .put_json_with_mod_time(bucket, &current, metadata, Some(OffsetDateTime::UNIX_EPOCH))
        .await;

    let response = table_refs_response(&store, &backend, bucket, &namespace, "events")
        .await
        .expect("refs response should load");

    assert_eq!(response.current_snapshot_id, Some(10));
    assert_eq!(response.protected_ref_count, 1);
    assert_eq!(response.user_defined_ref_count, 1);
    assert!(response.refs.contains_key("main"));
    assert!(response.refs.contains_key("audit"));
}

#[tokio::test]
async fn external_catalog_bridge_response_lists_supported_operator_bridges() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend);
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, bucket, true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        bucket,
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let response = external_catalog_bridge_response(&store, bucket, &namespace, "events")
        .await
        .expect("bridge response should load");

    assert_eq!(response.status, "bridge-unconfigured");
    assert!(response.unsupported_bridges.is_empty());
    assert_eq!(response.capabilities.len(), 4);
    assert!(
        response
            .capabilities
            .iter()
            .any(|bridge| bridge.catalog == "polaris" && bridge.status == "operator-sync-supported")
    );
}

#[tokio::test]
async fn external_catalog_bridge_persists_identity_and_boundary() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend);
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, bucket, true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        bucket,
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");

    let configured = put_external_catalog_bridge_response(
        &store,
        bucket,
        &namespace,
        "events",
        ExternalCatalogBridgeRequest {
            catalog: "polaris".to_string(),
            external_catalog_id: Some("prod-catalog".to_string()),
            external_namespace: "sales.analytics".to_string(),
            external_table: "orders".to_string(),
            external_table_uuid: Some("table-uuid".to_string()),
            metadata_location: None,
            external_version_token: Some("polaris-v7".to_string()),
            policy_mode: Some("rustfs-authoritative".to_string()),
            credential_mode: Some("rustfs-table-credentials".to_string()),
            sync_mode: Some("manual".to_string()),
            properties: BTreeMap::from([("owner".to_string(), "lakehouse".to_string())]),
        },
    )
    .await
    .expect("bridge should configure");

    assert_eq!(configured.status, "bridge-configured");
    let bridge = configured.bridge.as_ref().expect("bridge state should be returned");
    assert_eq!(bridge.catalog, "polaris");
    assert_eq!(bridge.external_catalog_id.as_deref(), Some("prod-catalog"));
    assert_eq!(bridge.external_namespace, "sales.analytics");
    assert_eq!(bridge.external_table, "orders");
    assert_eq!(bridge.external_version_token.as_deref(), Some("polaris-v7"));
    assert_eq!(bridge.policy_mode, "rustfs-authoritative");
    assert_eq!(bridge.credential_mode, "rustfs-table-credentials");
    assert_eq!(bridge.sync_mode, "manual");

    let loaded = external_catalog_bridge_response(&store, bucket, &namespace, "events")
        .await
        .expect("bridge response should load");
    assert_eq!(loaded.status, "bridge-configured");
    assert!(
        loaded
            .capabilities
            .iter()
            .any(|capability| capability.catalog == "polaris" && capability.status == "operator-sync-supported")
    );
}

#[tokio::test]
async fn external_catalog_bridge_sync_registers_missing_table_from_snapshot() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    ensure_table_bucket_entry(&store, bucket, true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        bucket,
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let metadata_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00001.metadata.json");
    backend
        .put_json(
            bucket,
            &metadata_location,
            test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    let commit_backend = trusted_table_commit_backend(&backend);

    let synced = sync_external_catalog_bridge_response(
        &store,
        &commit_backend,
        bucket,
        &namespace,
        "events",
        ExternalCatalogBridgeSyncRequest {
            catalog: "glue".to_string(),
            external_catalog_id: Some("aws-glue-prod".to_string()),
            external_namespace: "sales".to_string(),
            external_table: "orders".to_string(),
            external_table_uuid: Some("table-uuid".to_string()),
            metadata_location: metadata_location.clone(),
            external_version_token: Some("glue-version-1".to_string()),
            expected_version_token: None,
            expected_metadata_location: None,
            commit_id: Some("external-sync-1".to_string()),
            idempotency_key: Some("external-sync-idempotency-1".to_string()),
            policy_mode: Some("rustfs-authoritative".to_string()),
            credential_mode: Some("rustfs-table-credentials".to_string()),
            rollback_strategy: Some("retain-current-pointer".to_string()),
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("external sync should register missing table");

    assert_eq!(synced.action, "registered");
    assert_eq!(
        synced.table.metadata_location,
        table_metadata_location_for_client(bucket, &metadata_location)
    );
    let bridge = synced.bridge.bridge.as_ref().expect("bridge state should be returned");
    assert_eq!(bridge.catalog, "glue");
    assert_eq!(bridge.last_sync_status.as_deref(), Some("synced"));
    assert_eq!(bridge.last_synced_metadata_location.as_deref(), Some(metadata_location.as_str()));
    assert_eq!(bridge.rollback_strategy, "retain-current-pointer");
    let current = store
        .load_table(bucket, "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should be registered");
    assert_eq!(current.metadata_location, metadata_location);
    assert_eq!(current.table_uuid, "table-uuid");
}

#[tokio::test]
async fn external_catalog_bridge_sync_commits_existing_table_pointer() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let current_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00001.metadata.json");
    let next_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002.metadata.json");
    seed_object_table_for_metadata_maintenance(&store, &backend, bucket, &namespace, &table, current_location.clone()).await;
    let mut current_metadata = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");
    current_metadata["last-sequence-number"] = serde_json::Value::from(1);
    backend.put_json(bucket, &current_location, current_metadata).await;
    let mut next_metadata = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");
    next_metadata["last-sequence-number"] = serde_json::Value::from(2);
    backend.put_json(bucket, &next_location, next_metadata).await;
    let commit_backend = trusted_table_commit_backend(&backend);

    let synced = sync_external_catalog_bridge_response(
        &store,
        &commit_backend,
        bucket,
        &namespace,
        "events",
        ExternalCatalogBridgeSyncRequest {
            catalog: "hive-metastore".to_string(),
            external_catalog_id: Some("hms-prod".to_string()),
            external_namespace: "sales".to_string(),
            external_table: "orders".to_string(),
            external_table_uuid: Some("table-uuid".to_string()),
            metadata_location: table_metadata_location_for_client(bucket, &next_location),
            external_version_token: Some("hms-version-2".to_string()),
            expected_version_token: Some("token-v1".to_string()),
            expected_metadata_location: Some(table_metadata_location_for_client(bucket, &current_location)),
            commit_id: Some("external-sync-2".to_string()),
            idempotency_key: Some("external-sync-idempotency-2".to_string()),
            policy_mode: Some("rustfs-authoritative".to_string()),
            credential_mode: Some("rustfs-table-credentials".to_string()),
            rollback_strategy: Some("retain-current-pointer".to_string()),
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("external sync should commit existing table");

    assert_eq!(synced.action, "committed");
    assert_eq!(synced.table.metadata_location, table_metadata_location_for_client(bucket, &next_location));
    let current = store
        .load_table(bucket, "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    assert_eq!(current.metadata_location, next_location);
    assert_eq!(current.generation, 2);
}

#[tokio::test]
async fn external_catalog_bridge_sync_denies_metadata_reads_before_pointer_publish() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let current_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00001.metadata.json");
    let next_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002.metadata.json");
    seed_object_table_for_metadata_maintenance(&store, &backend, bucket, &namespace, &table, current_location.clone()).await;
    backend
        .put_json(
            bucket,
            &current_location,
            test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    backend
        .put_json(
            bucket,
            &next_location,
            test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    let authorized = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let commit_backend = TableCommitObjectBackend::test(backend, Arc::clone(&authorized), Some(next_location.clone()));

    let result = sync_external_catalog_bridge_response(
        &store,
        &commit_backend,
        bucket,
        &namespace,
        "events",
        ExternalCatalogBridgeSyncRequest {
            catalog: "hive-metastore".to_string(),
            external_catalog_id: Some("hms-prod".to_string()),
            external_namespace: "sales".to_string(),
            external_table: "orders".to_string(),
            external_table_uuid: Some("table-uuid".to_string()),
            metadata_location: next_location.clone(),
            external_version_token: Some("hms-version-2".to_string()),
            expected_version_token: Some("token-v1".to_string()),
            expected_metadata_location: Some(current_location.clone()),
            commit_id: Some("external-sync-denied".to_string()),
            idempotency_key: None,
            policy_mode: Some("rustfs-authoritative".to_string()),
            credential_mode: Some("rustfs-table-credentials".to_string()),
            rollback_strategy: Some("retain-current-pointer".to_string()),
            properties: BTreeMap::new(),
        },
        true,
    )
    .await;
    let error = commit_backend
        .finish(result)
        .await
        .expect_err("denied external metadata read must fail before pointer publication");

    assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
    assert!(authorized.lock().await.contains(&(next_location, S3Action::GetObjectAction)));
    let current = store
        .load_table(bucket, "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should remain");
    assert_eq!(current.metadata_location, current_location);
    assert_eq!(current.version_token, "token-v1");
}

#[tokio::test]
async fn external_catalog_bridge_sync_conflicts_leave_pointer_unchanged() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let current_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00001.metadata.json");
    let next_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002.metadata.json");
    seed_object_table_for_metadata_maintenance(&store, &backend, bucket, &namespace, &table, current_location.clone()).await;
    backend
        .put_json(
            bucket,
            &current_location,
            test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    backend
        .put_json(
            bucket,
            &next_location,
            test_table_metadata_json("different-table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    let commit_backend = trusted_table_commit_backend(&backend);

    let result = sync_external_catalog_bridge_response(
        &store,
        &commit_backend,
        bucket,
        &namespace,
        "events",
        ExternalCatalogBridgeSyncRequest {
            catalog: "dlf".to_string(),
            external_catalog_id: Some("dlf-prod".to_string()),
            external_namespace: "sales".to_string(),
            external_table: "orders".to_string(),
            external_table_uuid: Some("different-table-uuid".to_string()),
            metadata_location: next_location.clone(),
            external_version_token: Some("dlf-version-2".to_string()),
            expected_version_token: Some("token-v1".to_string()),
            expected_metadata_location: Some(current_location.clone()),
            commit_id: Some("external-sync-3".to_string()),
            idempotency_key: Some("external-sync-idempotency-3".to_string()),
            policy_mode: Some("rustfs-authoritative".to_string()),
            credential_mode: Some("rustfs-table-credentials".to_string()),
            rollback_strategy: Some("retain-current-pointer".to_string()),
            properties: BTreeMap::new(),
        },
        true,
    )
    .await;

    assert!(result.is_err());
    let current = store
        .load_table(bucket, "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    assert_eq!(current.metadata_location, current_location);
    assert_eq!(current.version_token, "token-v1");
}

#[test]
fn snapshot_conflict_requirements_validate_snapshot_ref_id() {
    let metadata = serde_json::json!({
        "current-snapshot-id": 10,
        "refs": {"main": {"type": "branch", "snapshot-id": 10}}
    });

    let matching = vec![serde_json::json!({
        "type": "assert-ref-snapshot-id",
        "ref": "main",
        "snapshot-id": 10
    })];
    validate_table_commit_requirements(&metadata, &matching).expect("matching current snapshot should pass");

    let stale = vec![serde_json::json!({
        "type": "assert-ref-snapshot-id",
        "ref": "main",
        "snapshot-id": 9
    })];
    assert!(validate_table_commit_requirements(&metadata, &stale).is_err());

    let no_snapshot_metadata = serde_json::json!({});
    let create_like = vec![serde_json::json!({
        "type": "assert-ref-snapshot-id",
        "ref": "main",
        "snapshot-id": null
    })];
    validate_table_commit_requirements(&no_snapshot_metadata, &create_like)
        .expect("null current snapshot requirement should pass when no current snapshot exists");
}

#[test]
fn snapshot_conflict_rejects_unknown_parent_or_stale_sequence_number() {
    let mut metadata = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");
    metadata["current-snapshot-id"] = serde_json::Value::from(10);
    metadata["last-sequence-number"] = serde_json::Value::from(4);
    metadata["snapshots"] = serde_json::json!([{
        "snapshot-id": 10,
        "sequence-number": 4,
        "timestamp-ms": 1234,
        "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-10.avro",
        "summary": {"operation": "append"}
    }]);
    metadata["refs"] = serde_json::json!({"main": {"snapshot-id": 10, "type": "branch"}});

    let unknown_parent = vec![serde_json::json!({
        "action": "add-snapshot",
        "snapshot": {
            "snapshot-id": 11,
            "parent-snapshot-id": 9,
            "sequence-number": 5,
            "timestamp-ms": 2234,
            "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-11.avro",
            "summary": {
                "operation": "append"
            }
        }
    })];
    let error = apply_table_commit_updates(metadata.clone(), &unknown_parent, "metadata/00001.metadata.json")
        .expect_err("unknown snapshot parents must fail");
    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_COMMIT_FAILED.into()));
    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    assert_eq!(error.message(), Some("snapshot parent does not exist"));

    let stale_sequence = vec![serde_json::json!({
        "action": "add-snapshot",
        "snapshot": {
            "snapshot-id": 11,
            "parent-snapshot-id": 10,
            "sequence-number": 4,
            "timestamp-ms": 2234,
            "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-11.avro",
            "summary": {
                "operation": "append"
            }
        }
    })];
    let error = apply_table_commit_updates(metadata.clone(), &stale_sequence, "metadata/00001.metadata.json")
        .expect_err("snapshot sequence numbers must advance");
    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_COMMIT_FAILED.into()));
    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    assert_eq!(error.message(), Some("snapshot sequence number must advance"));

    let stale_root_sequence = vec![serde_json::json!({
        "action": "add-snapshot",
        "snapshot": {
            "snapshot-id": 11,
            "sequence-number": 4,
            "timestamp-ms": 2234,
            "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-11.avro",
            "summary": {
                "operation": "append"
            }
        }
    })];
    let error = apply_table_commit_updates(metadata, &stale_root_sequence, "metadata/00001.metadata.json")
        .expect_err("root snapshot sequence numbers must advance");
    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_COMMIT_FAILED.into()));
    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    assert_eq!(error.message(), Some("snapshot sequence number must advance"));
}

#[test]
fn snapshot_updates_move_only_the_declared_reference() {
    let mut metadata = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");
    metadata["current-snapshot-id"] = serde_json::Value::from(10);
    metadata["last-sequence-number"] = serde_json::Value::from(4);
    metadata["snapshots"] = serde_json::json!([
        {
            "snapshot-id": 9,
            "sequence-number": 3,
            "timestamp-ms": 1000,
            "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-9.avro",
            "summary": {"operation": "append"}
        },
        {
            "snapshot-id": 10,
            "parent-snapshot-id": 9,
            "sequence-number": 4,
            "timestamp-ms": 1234,
            "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-10.avro",
            "summary": {"operation": "append"}
        }
    ]);
    metadata["refs"] = serde_json::json!({"main": {"snapshot-id": 10, "type": "branch"}});
    metadata["snapshot-log"] = serde_json::json!([{"timestamp-ms": 1234, "snapshot-id": 10}]);
    let add_snapshot = serde_json::json!({
        "action": "add-snapshot",
        "snapshot": {
            "snapshot-id": 11,
            "parent-snapshot-id": 9,
            "sequence-number": 5,
            "timestamp-ms": 2234,
            "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-11.avro",
            "summary": {"operation": "append"}
        }
    });

    let added =
        apply_table_commit_updates_at(metadata, std::slice::from_ref(&add_snapshot), "metadata/00001.metadata.json", 3000)
            .expect("a snapshot may branch from any retained parent");
    assert_eq!(added["current-snapshot-id"], 10);
    assert_eq!(added["refs"]["main"]["snapshot-id"], 10);
    assert_eq!(added["snapshot-log"].as_array().map(Vec::len), Some(1));

    let branch = apply_table_commit_updates_at(
        added,
        &[serde_json::json!({
            "action": "set-snapshot-ref",
            "ref-name": "audit",
            "snapshot-id": 11,
            "type": "branch"
        })],
        "metadata/00002.metadata.json",
        3001,
    )
    .expect("a non-main branch should be updated");
    assert_eq!(branch["current-snapshot-id"], 10);
    assert_eq!(branch["refs"]["main"]["snapshot-id"], 10);
    assert_eq!(branch["refs"]["audit"]["snapshot-id"], 11);
    assert_eq!(branch["snapshot-log"].as_array().map(Vec::len), Some(1));

    let main = apply_table_commit_updates_at(
        branch,
        &[serde_json::json!({
            "action": "set-snapshot-ref",
            "ref-name": "main",
            "snapshot-id": 11,
            "type": "branch"
        })],
        "metadata/00003.metadata.json",
        3002,
    )
    .expect("main should move to a retained snapshot");
    assert_eq!(main["current-snapshot-id"], 11);
    assert_eq!(main["snapshot-log"].as_array().map(Vec::len), Some(2));
    assert_eq!(main["snapshot-log"][1], serde_json::json!({"timestamp-ms": 3002, "snapshot-id": 11}));

    let unchanged = apply_table_commit_updates_at(
        main,
        &[serde_json::json!({
            "action": "set-snapshot-ref",
            "ref-name": "main",
            "snapshot-id": 11,
            "type": "branch"
        })],
        "metadata/00004.metadata.json",
        3003,
    )
    .expect("replaying an unchanged main reference should be a no-op for snapshot history");
    assert_eq!(unchanged["snapshot-log"].as_array().map(Vec::len), Some(2));
}

#[test]
fn newly_added_main_snapshot_uses_its_snapshot_timestamp_in_history() {
    let mut metadata = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");
    metadata["current-snapshot-id"] = serde_json::Value::from(-1);
    let updated = apply_table_commit_updates_at(
        metadata,
        &[
            serde_json::json!({
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 11,
                    "sequence-number": 1,
                    "timestamp-ms": 2234,
                    "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-11.avro",
                    "summary": {"operation": "append"}
                }
            }),
            serde_json::json!({
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 11,
                "type": "branch"
            }),
        ],
        "metadata/00001.metadata.json",
        3000,
    )
    .expect("new snapshot and main reference should apply");

    assert_eq!(updated["current-snapshot-id"], 11);
    assert_eq!(updated["snapshot-log"], serde_json::json!([{"timestamp-ms": 2234, "snapshot-id": 11}]));
}

#[test]
fn only_v1_snapshots_may_omit_sequence_number() {
    let v1 = serde_json::json!({
        "format-version": 1,
        "table-uuid": "table-uuid",
        "location": "s3://warehouse/tables/table-id",
        "last-updated-ms": 1,
        "last-column-id": 1,
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
        },
        "partition-spec": [],
        "properties": {},
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": []
    });
    let v1_updated = apply_table_commit_updates_at(
        v1,
        &[serde_json::json!({
            "action": "add-snapshot",
            "snapshot": {
                "snapshot-id": 10,
                "timestamp-ms": 2234,
                "manifests": ["s3://warehouse/tables/table-id/metadata/manifest-10.avro"],
                "summary": {"operation": "append"}
            }
        })],
        "metadata/00001.metadata.json",
        3000,
    )
    .expect("an Iceberg v1 zero sequence snapshot may omit sequence-number");
    assert!(v1_updated["snapshots"][0].get("sequence-number").is_none());
    assert!(v1_updated.get("last-sequence-number").is_none());

    let v2 = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");
    let v2_error = apply_table_commit_updates_at(
        v2,
        &[serde_json::json!({
            "action": "add-snapshot",
            "snapshot": {
                "snapshot-id": 10,
                "timestamp-ms": 2234,
                "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-10.avro",
                "summary": {"operation": "append"}
            }
        })],
        "metadata/00001.metadata.json",
        3000,
    )
    .expect_err("new Iceberg v2 snapshots must include sequence-number");
    assert_eq!(v2_error.code(), &S3ErrorCode::InvalidRequest);
    assert_eq!(v2_error.message(), Some("Iceberg v2 snapshot sequence-number is required"));
}

#[test]
fn snapshot_updates_reject_non_integer_parent_ids() {
    let metadata = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");
    let error = apply_table_commit_updates_at(
        metadata,
        &[serde_json::json!({
            "action": "add-snapshot",
            "snapshot": {
                "snapshot-id": 10,
                "parent-snapshot-id": "invalid",
                "sequence-number": 1,
                "timestamp-ms": 2234,
                "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-10.avro",
                "summary": {"operation": "append"}
            }
        })],
        "metadata/00001.metadata.json",
        3000,
    )
    .expect_err("snapshot parent IDs must be integers");

    assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
}

#[tokio::test]
async fn standard_commit_accepts_multiple_ordered_snapshots() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::default();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let first_manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let first_manifest = format!("{table_location}/metadata/manifest-snap-10.avro");
    let first_data_file = format!("{table_location}/data/part-10.parquet");
    seed_test_snapshot_manifest(
        &metadata_backend,
        "warehouse",
        &first_manifest_list,
        10,
        1,
        &[(&first_data_file, 0, 1, 10, 1)],
    )
    .await;
    let second_manifest_list = format!("{table_location}/metadata/snap-11.avro");
    let second_manifest = format!("{table_location}/metadata/manifest-11.avro");
    let second_data_file = format!("{table_location}/data/part-11.parquet");
    seed_test_manifest(&metadata_backend, "warehouse", &second_manifest, &[(&second_data_file, 0, 1, 11, 2)]).await;
    seed_test_manifest_list_entries(
        &metadata_backend,
        "warehouse",
        &second_manifest_list,
        &[(&first_manifest, 1, 10), (&second_manifest, 2, 11)],
    )
    .await;
    let request = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": first_manifest_list,
                    "summary": {"operation": "append"}
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            },
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 11,
                    "parent-snapshot-id": 10,
                    "sequence-number": 2,
                    "timestamp-ms": 2234,
                    "manifest-list": second_manifest_list,
                    "summary": {"operation": "append"}
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 11,
                "type": "branch"
            }
        ]
    }))
    .expect("multi-snapshot commit request should parse");

    let committed = standard_commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request,
    )
    .await
    .expect("ordered intermediate snapshots should commit");

    assert_eq!(committed.metadata["snapshots"].as_array().map(Vec::len), Some(2));
    assert_eq!(committed.metadata["current-snapshot-id"], 11);
    assert_eq!(committed.metadata["last-sequence-number"], 2);
    assert_eq!(
        committed.metadata["snapshot-log"],
        serde_json::json!([{"timestamp-ms": 2234, "snapshot-id": 11}])
    );
}

#[test]
fn snapshot_conflict_rejects_unknown_snapshot_operations() {
    let mut metadata = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");
    metadata["current-snapshot-id"] = serde_json::Value::from(10);
    metadata["last-sequence-number"] = serde_json::Value::from(4);
    metadata["snapshots"] = serde_json::json!([{
        "snapshot-id": 10,
        "sequence-number": 4,
        "timestamp-ms": 1234,
        "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-10.avro",
        "summary": {"operation": "append"}
    }]);
    metadata["refs"] = serde_json::json!({"main": {"snapshot-id": 10, "type": "branch"}});

    let updates = vec![serde_json::json!({
        "action": "add-snapshot",
        "snapshot": {
            "snapshot-id": 11,
            "parent-snapshot-id": 10,
            "sequence-number": 5,
            "timestamp-ms": 2234,
            "manifest-list": "s3://warehouse/tables/table-id/metadata/snap-11.avro",
            "summary": {
                "operation": "unknown"
            }
        }
    })];
    let error = apply_table_commit_updates(metadata, &updates, "metadata/00001.metadata.json")
        .expect_err("unknown snapshot operations must fail");
    assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
    assert_eq!(error.message(), Some("unsupported snapshot operation: unknown"));
}

#[tokio::test]
async fn row_level_conflict_allows_overwrite_when_deleted_file_is_current() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let current_manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let old_data_file = format!("{table_location}/data/part-10.parquet");
    seed_test_snapshot_manifest(
        &metadata_backend,
        "warehouse",
        &current_manifest_list,
        10,
        1,
        &[(&old_data_file, 0, 1, 10, 1)],
    )
    .await;
    let append_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": current_manifest_list,
                    "summary": {
                        "operation": "append"
                    }
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            }
        ]
    }))
    .expect("append request should parse");
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        append_request,
    )
    .await
    .expect("append commit should succeed");

    let overwrite_manifest_list = format!("{table_location}/metadata/snap-11.avro");
    let replacement_data_file = format!("{table_location}/data/part-11.parquet");
    seed_test_snapshot_manifest(
        &metadata_backend,
        "warehouse",
        &overwrite_manifest_list,
        11,
        2,
        &[(&old_data_file, 0, 2, 11, 2), (&replacement_data_file, 0, 1, 11, 2)],
    )
    .await;
    let overwrite_request_json = serde_json::json!({
        "requirements": [
            {
                "type": "assert-ref-snapshot-id",
                "ref": "main",
                "snapshot-id": 10
            }
        ],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 11,
                    "parent-snapshot-id": 10,
                    "sequence-number": 2,
                    "timestamp-ms": 2234,
                    "manifest-list": overwrite_manifest_list,
                    "summary": {
                        "operation": "overwrite"
                    }
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 11,
                "type": "branch"
            }
        ]
    });
    let stale_overwrite_request: RestCommitTableRequest =
        serde_json::from_value(overwrite_request_json.clone()).expect("stale overwrite request should parse");

    let error = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        stale_overwrite_request,
    )
    .await
    .expect_err("deleted file sequence must not change");
    assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);

    seed_test_snapshot_manifest(
        &metadata_backend,
        "warehouse",
        &overwrite_manifest_list,
        11,
        2,
        &[(&old_data_file, 0, 2, 11, 1), (&replacement_data_file, 0, 1, 11, 2)],
    )
    .await;
    let overwrite_request: RestCommitTableRequest =
        serde_json::from_value(overwrite_request_json).expect("overwrite request should parse");

    let commit = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        overwrite_request,
    )
    .await
    .expect("overwrite commit should pass manifest conflict validation");

    assert_eq!(commit.metadata["current-snapshot-id"], 11);
    assert_eq!(commit.metadata["last-sequence-number"], 2);
}

#[tokio::test]
async fn row_level_conflict_rejects_embedded_manifests_for_v2_snapshot() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let manifest = format!("{table_location}/metadata/manifest-10.avro");
    let current = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let append_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifests": [
                        manifest.clone()
                    ],
                    "summary": {
                        "operation": "append"
                    }
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            }
        ]
    }))
    .expect("append request should parse");

    let error = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        append_request,
    )
    .await
    .expect_err("new v2 snapshots must use a manifest list");

    assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
    let unchanged = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should still exist");
    assert_eq!(unchanged.metadata_location, current.metadata_location);
    assert_eq!(unchanged.version_token, current.version_token);
    assert_eq!(unchanged.generation, current.generation);
}

#[tokio::test]
async fn row_level_conflict_inherits_manifest_list_sequence_numbers() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let manifest = format!("{table_location}/metadata/manifest-10.avro");
    let data_file = format!("{table_location}/data/part-10.parquet");
    seed_test_manifest_with_nullable_sequences(&metadata_backend, "warehouse", &manifest, &[(&data_file, 0, 1, 10, None)]).await;
    seed_test_manifest_list(&metadata_backend, "warehouse", &manifest_list, &[&manifest], 1, 10).await;
    let append_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": manifest_list,
                    "summary": {
                        "operation": "append"
                    }
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            }
        ]
    }))
    .expect("append request should parse");

    let commit = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        append_request,
    )
    .await
    .expect("manifest entry should inherit sequence numbers from manifest list");

    assert_eq!(commit.metadata["current-snapshot-id"], 10);
    assert_eq!(commit.metadata["last-sequence-number"], 1);
}

#[tokio::test]
async fn row_level_conflict_allows_inherited_manifests_on_append() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let first_manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let first_manifest = format!("{table_location}/metadata/manifest-10.avro");
    let first_data_file = format!("{table_location}/data/part-10.parquet");
    seed_test_manifest(&metadata_backend, "warehouse", &first_manifest, &[(&first_data_file, 0, 1, 10, 1)]).await;
    seed_test_manifest_list(&metadata_backend, "warehouse", &first_manifest_list, &[&first_manifest], 1, 10).await;
    let first_append: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": first_manifest_list,
                    "summary": {
                        "operation": "append"
                    }
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            }
        ]
    }))
    .expect("first append request should parse");
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        first_append,
    )
    .await
    .expect("first append should commit");

    let second_manifest_list = format!("{table_location}/metadata/snap-11.avro");
    let second_manifest = format!("{table_location}/metadata/manifest-11.avro");
    let second_data_file = format!("{table_location}/data/part-11.parquet");
    seed_test_manifest(&metadata_backend, "warehouse", &second_manifest, &[(&second_data_file, 0, 1, 11, 2)]).await;
    seed_test_manifest_list_entries(
        &metadata_backend,
        "warehouse",
        &second_manifest_list,
        &[(&first_manifest, 1, 10), (&second_manifest, 2, 11)],
    )
    .await;
    let second_append: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [
            {
                "type": "assert-ref-snapshot-id",
                "ref": "main",
                "snapshot-id": 10
            }
        ],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 11,
                    "parent-snapshot-id": 10,
                    "sequence-number": 2,
                    "timestamp-ms": 2234,
                    "manifest-list": second_manifest_list,
                    "summary": {
                        "operation": "append"
                    }
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 11,
                "type": "branch"
            }
        ]
    }))
    .expect("second append request should parse");

    let commit = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        second_append,
    )
    .await
    .expect("append should preserve inherited manifests");

    assert_eq!(commit.metadata["current-snapshot-id"], 11);
    assert_eq!(commit.metadata["last-sequence-number"], 2);
}

#[tokio::test]
async fn row_level_conflict_rejects_changed_inherited_manifest_identity() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let first_manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let first_manifest = format!("{table_location}/metadata/manifest-10.avro");
    let first_data_file = format!("{table_location}/data/part-10.parquet");
    seed_test_manifest(&metadata_backend, "warehouse", &first_manifest, &[(&first_data_file, 0, 1, 10, 1)]).await;
    seed_test_manifest_list(&metadata_backend, "warehouse", &first_manifest_list, &[&first_manifest], 1, 10).await;
    let first_append: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": first_manifest_list,
                    "summary": {
                        "operation": "append"
                    }
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            }
        ]
    }))
    .expect("first append request should parse");
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        first_append,
    )
    .await
    .expect("first append should commit");
    let current = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");

    let second_manifest_list = format!("{table_location}/metadata/snap-11.avro");
    seed_test_manifest_list(&metadata_backend, "warehouse", &second_manifest_list, &[&first_manifest], 2, 10).await;
    let second_append: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [
            {
                "type": "assert-ref-snapshot-id",
                "ref": "main",
                "snapshot-id": 10
            }
        ],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 11,
                    "parent-snapshot-id": 10,
                    "sequence-number": 2,
                    "timestamp-ms": 2234,
                    "manifest-list": second_manifest_list,
                    "summary": {
                        "operation": "append"
                    }
                }
            }
        ]
    }))
    .expect("second append request should parse");

    let error = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        second_append,
    )
    .await
    .expect_err("inherited manifest identity must not change");

    assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
    let unchanged = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should still exist");
    assert_eq!(unchanged.metadata_location, current.metadata_location);
    assert_eq!(unchanged.version_token, current.version_token);
    assert_eq!(unchanged.generation, current.generation);
}

fn manifest_rewrite_metadata_bytes(bytes: Vec<u8>, case: &str) -> Vec<u8> {
    use apache_avro::types::Value;
    let reader = apache_avro::Reader::new(bytes.as_slice()).unwrap();
    let mut schema_json = serde_json::to_value(reader.writer_schema()).unwrap();
    let metadata = reader.user_metadata().clone();
    let mut records = reader.map(Result::unwrap).collect::<Vec<_>>();
    let fields = schema_json["fields"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|field| field["name"] == "data_file")
        .unwrap()["type"]["fields"]
        .as_array_mut()
        .unwrap();
    let mut replacements = vec![(
        "file_format",
        serde_json::json!("string"),
        Value::String(
            if case == "file_format" {
                "ORC"
            } else if case == "format_case" {
                "parquet"
            } else {
                "PARQUET"
            }
            .to_string(),
        ),
    )];
    if case != "legacy" {
        replacements.extend([
            (
                "partition",
                serde_json::json!({"type": "record", "name": "partition", "fields": [{"name": "id", "type": ["null", "long"]}]}),
                Value::Record(vec![(
                    "id".to_string(),
                    Value::Union(1, Box::new(Value::Long(if case == "partition" { 43 } else { 42 }))),
                )]),
            ),
            (
                "record_count",
                serde_json::json!("long"),
                Value::Long(if case == "record_count" { 2 } else { 1 }),
            ),
            (
                "file_size_in_bytes",
                serde_json::json!("long"),
                Value::Long(if case == "file_size_in_bytes" { 2 } else { 1 }),
            ),
            (
                "sort_order_id",
                serde_json::json!(["null", "int"]),
                Value::Union(1, Box::new(Value::Int(if case == "sort_order_id" { 2 } else { 1 }))),
            ),
            (
                "key_metadata",
                serde_json::json!(["null", "bytes"]),
                Value::Union(1, Box::new(Value::Bytes(vec![u8::from(case == "key_metadata")]))),
            ),
            (
                "split_offsets",
                serde_json::json!(["null", {"type": "array", "items": "long"}]),
                Value::Union(1, Box::new(Value::Array(vec![Value::Long(i64::from(case == "split_offsets"))]))),
            ),
            (
                "equality_ids",
                serde_json::json!(["null", {"type": "array", "items": "int"}]),
                Value::Union(1, Box::new(Value::Array(vec![Value::Int(if case == "equality_ids" { 2 } else { 1 })]))),
            ),
            (
                "custom_metadata",
                serde_json::json!(["null", "long"]),
                Value::Union(1, Box::new(Value::Long(i64::from(case == "custom_metadata")))),
            ),
        ]);
        for name in [
            "column_sizes",
            "value_counts",
            "null_value_counts",
            "nan_value_counts",
            "lower_bounds",
            "upper_bounds",
        ] {
            if case == "missing_metric" && name == "lower_bounds" {
                continue;
            }
            let is_bound = matches!(name, "lower_bounds" | "upper_bounds");
            let mut entries = (1..=2)
                .map(|key| {
                    let number = u8::from(case == name && key == 1);
                    let value = if is_bound {
                        Value::Bytes(vec![number])
                    } else {
                        Value::Long(i64::from(number))
                    };
                    Value::Record(vec![("key".to_string(), Value::Int(key)), ("value".to_string(), value)])
                })
                .collect::<Vec<_>>();
            if case == "reordered_metadata" {
                entries.reverse();
            }
            replacements.push((
                name,
                serde_json::json!(["null", {"type": "array", "items": {
                    "type": "record", "name": format!("{name}_entry"), "fields": [
                        {"name": "key", "type": "int"}, {"name": "value", "type": if is_bound { "bytes" } else { "long" }}
                    ]
                }}]),
                match case {
                    "null_metrics" => Value::Union(0, Box::new(Value::Null)),
                    "append_empty_metrics" => Value::Union(1, Box::new(Value::Array(Vec::new()))),
                    _ => Value::Union(1, Box::new(Value::Array(entries))),
                },
            ));
        }
    }
    if matches!(case, "optional_null" | "legacy") {
        replacements.push((
            "referenced_data_file",
            serde_json::json!(["null", "string"]),
            Value::Union(0, Box::new(Value::Null)),
        ));
    }
    if case == "legacy" {
        replacements.push((
            "sort_order_id",
            serde_json::json!(["null", "int"]),
            Value::Union(1, Box::new(Value::Int(0))),
        ));
    }
    let floating_partition = match case {
        "positive_zero" => Some(Value::Double(0.0)),
        "negative_zero" => Some(Value::Double(-0.0)),
        "nan" => Some(Value::Double(f64::NAN)),
        "other_nan" => Some(Value::Double(f64::from_bits(0x7ff8_0000_0000_0001))),
        "float_zero" => Some(Value::Float(0.0)),
        "float_negative_zero" => Some(Value::Float(-0.0)),
        "float_nan" => Some(Value::Float(f32::NAN)),
        _ => None,
    };
    if let Some(value) = floating_partition {
        let field_type = if matches!(value, Value::Float(_)) { "float" } else { "double" };
        replacements.push((
            "partition",
            serde_json::json!({"type": "record", "name": "partition", "fields": [{"name": "id", "type": field_type}]}),
            Value::Record(vec![("id".to_string(), value)]),
        ));
    }
    for (name, field_type, _) in &replacements {
        if let Some(field) = fields.iter_mut().find(|field| field["name"] == *name) {
            field["type"] = field_type.clone();
        } else {
            fields.push(serde_json::json!({"name": name, "type": field_type}));
        }
    }
    if case == "reordered_metadata" {
        fields.reverse();
    }
    let field_order = fields
        .iter()
        .map(|field| field["name"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    for record in &mut records {
        let Value::Record(entry_fields) = record else { panic!("expected manifest entry") };
        let Value::Record(data_fields) = &mut entry_fields.iter_mut().find(|(name, _)| name == "data_file").unwrap().1 else {
            panic!("expected data_file")
        };
        for (name, _, value) in &replacements {
            if let Some((_, existing)) = data_fields.iter_mut().find(|(field, _)| field == name) {
                *existing = value.clone();
            } else {
                data_fields.push((name.to_string(), value.clone()));
            }
        }
        let content = data_fields
            .iter()
            .find(|(name, _)| name == "content")
            .and_then(|(_, value)| match value {
                Value::Int(content) => Some(*content),
                _ => None,
            });
        for (name, value) in data_fields.iter_mut() {
            if (name == "equality_ids" && content != Some(2) && case != "equality_ids")
                || (name == "sort_order_id" && content == Some(1) && case != "sort_order_id")
            {
                *value = Value::Union(0, Box::new(Value::Null));
            }
        }
        data_fields.sort_by_key(|(name, _)| field_order.iter().position(|field| field == name).unwrap());
    }
    let schema = apache_avro::Schema::parse(schema_json).unwrap();
    let mut writer = apache_avro::Writer::new(&schema, Vec::new()).unwrap();
    for (key, value) in metadata {
        writer.add_user_metadata(key, value).unwrap();
    }
    for record in records {
        writer.append_value(record).unwrap();
    }
    writer.into_inner().unwrap()
}

#[test]
fn manifest_rewrite_compares_floating_partition_values() {
    let metadata = |case| {
        let bytes = manifest_rewrite_metadata_bytes(
            test_manifest_avro_bytes(&[("s3://warehouse/table/data/file.parquet", 0, 0, 10, 1)]),
            case,
        );
        crate::table_catalog::data_file_references_from_manifest_avro(&bytes)
            .unwrap()
            .remove(0)
            .data_file_metadata
    };
    assert_ne!(metadata("positive_zero"), metadata("negative_zero"));
    assert_ne!(metadata("float_zero"), metadata("float_negative_zero"));
    assert_ne!(metadata("float_zero"), metadata("negative_zero"));
    assert_eq!(metadata("float_zero"), metadata("positive_zero"));
    assert_eq!(metadata("float_negative_zero"), metadata("negative_zero"));
    assert_eq!(metadata("nan"), metadata("other_nan"));
    assert_eq!(metadata("float_nan"), metadata("nan"));
    assert_ne!(metadata("nan"), metadata("positive_zero"));
}

fn manifest_rewrite_list_bytes(entries: &[(&str, usize, i32, i32, i64, i64, i64)], statuses: &[i32]) -> Vec<u8> {
    let bytes = crate::table_catalog::test_support::manifest_list_avro_entries_with_min_sequences(entries);
    let reader = apache_avro::Reader::new(bytes.as_slice()).unwrap();
    let schema = reader.writer_schema().clone();
    let mut writer = apache_avro::Writer::new(&schema, Vec::new()).unwrap();
    assert_eq!(entries.len(), statuses.len());
    for (record, status) in reader.zip(statuses) {
        let apache_avro::types::Value::Record(mut fields) = record.unwrap() else {
            panic!("manifest-list entry must be a record");
        };
        // Each fixture manifest contains one file.
        for (name, value) in &mut fields {
            for (prefix, entry_status) in [("existing", 0), ("added", 1), ("deleted", 2)] {
                let count = i32::from(*status == entry_status);
                if *name == format!("{prefix}_files_count") {
                    *value = apache_avro::types::Value::Int(count);
                } else if *name == format!("{prefix}_rows_count") {
                    *value = apache_avro::types::Value::Long(i64::from(count));
                }
            }
        }
        writer.append_value(apache_avro::types::Value::Record(fields)).unwrap();
    }
    writer.into_inner().unwrap()
}

#[tokio::test]
async fn manifest_rewrite_deleted_reference_validation() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = TestTableCatalogStore::default();
    let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
    let created = create_standard_events_table(&store, &backend, &namespace).await;
    let entry = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    let location = format!("{}/data/removed.parquet", created.metadata["location"].as_str().unwrap());
    let bytes = test_manifest_avro_bytes(&[(&location, 0, 2, 11, 1)]);
    let reference = crate::table_catalog::data_file_references_from_manifest_avro(&bytes)
        .unwrap()
        .remove(0);
    for (status, outside, expected) in [
        (Some(2), false, None),
        (Some(0), false, Some("manifest referenced data file is missing")),
        (Some(1), false, Some("manifest referenced data file is missing")),
        (Some(2), true, Some("snapshot object is outside the table warehouse")),
        (Some(3), false, Some("manifest entry status is unsupported")),
        (None, false, Some("manifest entry status is required")),
    ] {
        let mut reference = reference.clone();
        reference.entry_status = status;
        if outside {
            reference.location = "s3://warehouse/outside/data/removed.parquet".to_string();
        }
        let result = validate_manifest_data_file_reference(&backend, "warehouse", &entry, &reference).await;
        if let Some(message) = expected {
            let error = result.expect_err("invalid references must remain rejected");
            assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
            assert_eq!(error.message(), Some(message));
        } else {
            result.expect("a deleted entry must not require the removed object");
        }
    }
}

#[tokio::test]
async fn manifest_rewrite_commit_preserves_live_files() {
    use crate::table_catalog::test_support::manifest_avro_bytes_with_entry_sequences;

    for content in [0, 1, 2] {
        for case in [
            "rewrite",
            "missing_deleted",
            "inherited_manifest",
            "missing_live",
            "omitted_file",
            "extra_file",
            "data_sequence",
            "file_sequence",
            "content_kind",
            "snapshot_id",
            "partition",
            "partition_spec",
            "inherited_partition_spec",
            "file_format",
            "format_case",
            "record_count",
            "file_size_in_bytes",
            "sort_order_id",
            "column_sizes",
            "value_counts",
            "null_value_counts",
            "nan_value_counts",
            "lower_bounds",
            "upper_bounds",
            "key_metadata",
            "split_offsets",
            "equality_ids",
            "custom_metadata",
            "missing_metric",
            "append_empty_metrics",
            "reordered_metadata",
            "optional_null",
            "duplicate_file",
            "intermediate_duplicate",
            "stale_requirement",
            "staged_retry",
            "staged_missing_live",
        ] {
            let backend = TestTableCatalogObjectBackend::content_addressed();
            let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
            let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
            let created = create_standard_events_table(&store, &backend, &namespace).await;
            commit_table_response(
                &store, &trusted_table_commit_backend(&backend), "warehouse", &namespace, "events",
                serde_json::from_value(serde_json::json!({"updates": [
                    {"action": "add-spec", "spec": {"spec-id": 1, "fields": [{"source-id": 1, "field-id": 1000, "name": "id", "transform": "identity"}]}},
                    {"action": "add-spec", "spec": {"spec-id": 2, "fields": [{"source-id": 1, "field-id": 1001, "name": "id", "transform": "truncate[10]"}]}},
                    {"action": "add-sort-order", "sort-order": {"order-id": 1, "fields": [{"source-id": 1, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}]}},
                    {"action": "add-sort-order", "sort-order": {"order-id": 2, "fields": [{"source-id": 1, "transform": "identity", "direction": "desc", "null-order": "nulls-first"}]}}
                ]})).unwrap(),
            ).await.unwrap();
            let location = created.metadata["location"].as_str().unwrap();
            let removed = format!("{location}/data/removed.parquet");
            let retained = format!("{location}/data/retained.parquet");
            let added = format!("{location}/data/added.parquet");
            let extra = format!("{location}/data/extra.parquet");
            let mut parent_manifests = Vec::new();

            for (snapshot_id, sequence, operation, files) in [
                (10, 1, "append", vec![(&removed, 0, 1, 10, 1), (&retained, 0, 1, 10, 1)]),
                (
                    11,
                    2,
                    "overwrite",
                    vec![(&removed, 0, 2, 11, 1), (&retained, 0, 0, 10, 1), (&added, content, 1, 11, 2)],
                ),
            ] {
                let mut manifests = Vec::new();
                for (index, (file, file_content, status, entry_snapshot, entry_sequence)) in files.iter().enumerate() {
                    let manifest = format!("{location}/metadata/manifest-{snapshot_id}-{index}.avro");
                    let bytes = manifest_rewrite_metadata_bytes(
                        test_manifest_avro_bytes(&[(file, *file_content, *status, *entry_snapshot, *entry_sequence)]),
                        if case == "append_empty_metrics" && *file == &added && *status == 1 {
                            "null_metrics"
                        } else {
                            "unchanged"
                        },
                    );
                    manifests.push((manifest.clone(), bytes.len(), i32::from(*file_content != 0), *entry_sequence));
                    backend
                        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &manifest), bytes)
                        .await;
                }
                seed_test_manifest_data_files(
                    &backend,
                    "warehouse",
                    &files
                        .iter()
                        .map(|(p, c, s, id, seq)| (p.as_str(), *c, *s, *id, *seq))
                        .collect::<Vec<_>>(),
                )
                .await;
                let list = format!("{location}/metadata/snap-{snapshot_id}.avro");
                let entries = manifests
                    .iter()
                    .map(|(p, len, kind, min)| (p.as_str(), *len, 1, *kind, sequence, *min, snapshot_id))
                    .collect::<Vec<_>>();
                backend
                    .put_bytes(
                        "warehouse",
                        &test_snapshot_object_key("warehouse", &list),
                        manifest_rewrite_list_bytes(
                            &entries,
                            &files.iter().map(|(_, _, status, _, _)| *status).collect::<Vec<_>>(),
                        ),
                    )
                    .await;
                let mut snapshot = serde_json::json!({
                    "snapshot-id": snapshot_id, "sequence-number": sequence,
                    "timestamp-ms": 1000 * sequence, "manifest-list": list,
                    "summary": {"operation": operation}
                });
                if snapshot_id == 11 {
                    snapshot["parent-snapshot-id"] = 10.into();
                }
                let request = serde_json::from_value(serde_json::json!({
                    "updates": [
                        {"action": "add-snapshot", "snapshot": snapshot},
                        {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": snapshot_id, "type": "branch"}
                    ]
                }))
                .unwrap();
                commit_table_response(
                    &store,
                    &trusted_table_commit_backend(&backend),
                    "warehouse",
                    &namespace,
                    "events",
                    request,
                )
                .await
                .expect("parent snapshot should commit");
                parent_manifests = manifests;
            }
            let expiration = serde_json::from_value(serde_json::json!({
                "updates": [{"action": "remove-snapshots", "snapshot-ids": [10]}]
            }))
            .unwrap();
            commit_table_response(
                &store,
                &trusted_table_commit_backend(&backend),
                "warehouse",
                &namespace,
                "events",
                expiration,
            )
            .await
            .expect("the last live reference to the removed file should expire");

            let mut rewritten = vec![
                (retained.as_str(), 0, 0, 10, Some(1), Some(1)),
                (added.as_str(), content, 0, 11, Some(2), Some(2)),
            ];
            match case {
                "missing_deleted" => {
                    backend
                        .delete_object("warehouse", &test_snapshot_object_key("warehouse", &removed))
                        .await
                        .unwrap();
                }
                "missing_live" => {
                    backend
                        .delete_object("warehouse", &test_snapshot_object_key("warehouse", &added))
                        .await
                        .unwrap();
                }
                "omitted_file" | "inherited_manifest" | "inherited_partition_spec" => {
                    rewritten.pop();
                }
                "append_empty_metrics" => {
                    seed_test_manifest_data_files(&backend, "warehouse", &[(&extra, 0, 1, 12, 3)]).await;
                    rewritten.push((extra.as_str(), 0, 1, 12, Some(3), Some(3)));
                }
                "extra_file" => {
                    backend
                        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &extra), b"extra".to_vec())
                        .await;
                    rewritten.push((extra.as_str(), 0, 0, 10, Some(1), Some(1)));
                }
                "data_sequence" => {
                    rewritten[1].4 = Some(1);
                }
                "file_sequence" => {
                    rewritten[1].5 = Some(1);
                }
                "snapshot_id" => {
                    rewritten[1].3 = 10;
                }
                "content_kind" => {
                    rewritten[1].1 = if content == 0 {
                        1
                    } else if content == 1 {
                        2
                    } else {
                        1
                    };
                }
                "duplicate_file" => {
                    rewritten.push(rewritten[0]);
                }
                "intermediate_duplicate" => {
                    rewritten[1] = rewritten[0];
                }
                _ => {}
            }
            let mut manifests = Vec::new();
            for (index, reference) in rewritten.iter().enumerate() {
                let manifest = format!("{location}/metadata/rewrite-{index}.avro");
                let bytes = manifest_rewrite_metadata_bytes(
                    manifest_avro_bytes_with_entry_sequences(&[*reference]),
                    if index == 1 { case } else { "unchanged" },
                );
                manifests.push((
                    manifest.clone(),
                    bytes.len(),
                    if case == "partition_spec" && index == 1 { 2 } else { 1 },
                    i32::from(reference.1 != 0),
                    3,
                    reference.4.unwrap(),
                    12,
                ));
                backend
                    .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &manifest), bytes)
                    .await;
            }
            if matches!(case, "inherited_manifest" | "inherited_partition_spec") {
                let (manifest, size, kind, min) = &parent_manifests[2];
                manifests.push((
                    manifest.clone(),
                    *size,
                    if case == "inherited_partition_spec" { 2 } else { 1 },
                    *kind,
                    2,
                    *min,
                    11,
                ));
            }
            let list = format!("{location}/metadata/snap-12.avro");
            let entries = manifests
                .iter()
                .map(|(p, len, spec, kind, seq, min, id)| (p.as_str(), *len, *spec, *kind, *seq, *min, *id))
                .collect::<Vec<_>>();
            backend
                .put_bytes(
                    "warehouse",
                    &test_snapshot_object_key("warehouse", &list),
                    manifest_rewrite_list_bytes(
                        &entries,
                        &rewritten
                            .iter()
                            .map(|entry| entry.2)
                            .chain(matches!(case, "inherited_manifest" | "inherited_partition_spec").then_some(1))
                            .collect::<Vec<_>>(),
                    ),
                )
                .await;
            let before = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
            let mut request_json = serde_json::json!({
                "commit-id": "87200000-0000-4000-8000-000000000012",
                "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": if case == "stale_requirement" { 10 } else { 11 }}],
                "updates": [
                    {"action": "add-snapshot", "snapshot": {
                        "snapshot-id": 12, "parent-snapshot-id": 11, "sequence-number": 3, "timestamp-ms": 3000,
                        "manifest-list": list, "summary": {"operation": "replace"}
                    }},
                    {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 12, "type": "branch"}
                ]
            });
            if case == "append_empty_metrics" {
                request_json["updates"][0]["snapshot"]["summary"]["operation"] = "append".into();
            }
            if case == "intermediate_duplicate" {
                let final_list = format!("{location}/metadata/snap-13.avro");
                backend
                    .put_bytes(
                        "warehouse",
                        &test_snapshot_object_key("warehouse", &final_list),
                        manifest_rewrite_list_bytes(&entries[..1], &[0]),
                    )
                    .await;
                // Only the final snapshot reaches graph validation; the intermediate rewrite must preserve the live set too.
                request_json["updates"].as_array_mut().unwrap().extend([
                    serde_json::json!({"action": "add-snapshot", "snapshot": {
                        "snapshot-id": 13, "parent-snapshot-id": 12, "sequence-number": 4,
                        "timestamp-ms": 4000, "manifest-list": final_list, "summary": {"operation": "replace"}
                    }}),
                    serde_json::json!({"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 13, "type": "branch"}),
                    serde_json::json!({"action": "remove-snapshots", "snapshot-ids": [12]}),
                ]);
            }
            if matches!(case, "staged_retry" | "staged_missing_live") {
                let table = crate::table_catalog::IdentifierSegment::parse("events").unwrap();
                *backend.fail_put_object_path.lock().await = Some(
                    crate::table_catalog::TableCatalogObjectPaths::default().table_entry_path("warehouse", &namespace, &table),
                );
                let error = commit_table_response(
                    &store,
                    &trusted_table_commit_backend(&backend),
                    "warehouse",
                    &namespace,
                    "events",
                    serde_json::from_value(request_json.clone()).unwrap(),
                )
                .await
                .expect_err("the injected table pointer write failure should leave a staged commit");
                assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
                assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
                assert_eq!(error.message(), Some("injected metadata write failure"));
                let staged = store
                    .get_commit_by_id("warehouse", &before.table_id, request_json["commit-id"].as_str().unwrap())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(staged.status, crate::table_catalog::CommitLogStatus::Staged);
                let unchanged = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
                assert_eq!(unchanged.metadata_location, before.metadata_location);
                assert_eq!(unchanged.version_token, before.version_token);
                if case == "staged_missing_live" {
                    backend
                        .delete_object("warehouse", &test_snapshot_object_key("warehouse", &added))
                        .await
                        .unwrap();
                } else {
                    backend
                        .delete_object("warehouse", &test_snapshot_object_key("warehouse", &removed))
                        .await
                        .unwrap();
                }
            }
            let result = commit_table_response(
                &store,
                &trusted_table_commit_backend(&backend),
                "warehouse",
                &namespace,
                "events",
                serde_json::from_value(request_json.clone()).unwrap(),
            )
            .await;
            let after = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
            if matches!(
                case,
                "rewrite"
                    | "missing_deleted"
                    | "inherited_manifest"
                    | "staged_retry"
                    | "reordered_metadata"
                    | "append_empty_metrics"
                    | "optional_null"
                    | "format_case"
            ) {
                let response = result.unwrap_or_else(|err| panic!("content={content}, case={case}: {err}"));
                assert_eq!(response.metadata["current-snapshot-id"], 12);
                assert_eq!(after.generation, before.generation + 1);
                let live = load_snapshot_live_files(&backend, "warehouse", &after, &response.metadata, Some(12))
                    .await
                    .unwrap();
                let is_append = case == "append_empty_metrics";
                assert_eq!(live.data_files.len() + live.delete_files.len(), 2 + usize::from(is_append));
                assert_eq!(live.data_files.contains_key(&extra), is_append);
                assert_eq!(live.data_files[&retained].sequence_number, Some(1));
                let kind = if content == 0 {
                    crate::table_catalog::TableMetadataMaintenanceObjectKind::DataFile
                } else {
                    crate::table_catalog::TableMetadataMaintenanceObjectKind::DeleteFile
                };
                let identity = live.identity(&added, &kind).unwrap();
                assert_eq!(identity.sequence_number, Some(2));
                assert_eq!(identity.file_sequence_number, Some(2));
                let replay = commit_table_response(
                    &store,
                    &trusted_table_commit_backend(&backend),
                    "warehouse",
                    &namespace,
                    "events",
                    serde_json::from_value(request_json).unwrap(),
                )
                .await
                .expect("a committed manifest rewrite should replay");
                assert_eq!(replay.metadata, response.metadata);
                let replayed = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
                assert_eq!(replayed.generation, after.generation);
                assert_eq!(replayed.metadata_location, after.metadata_location);
            } else {
                let error = result.expect_err("an invalid rewrite must fail before publication");
                if case == "stale_requirement" {
                    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
                } else {
                    assert_eq!(error.code(), &S3ErrorCode::InvalidRequest, "content={content}, case={case}: {error}");
                }
                let message = match case {
                    "missing_live" | "staged_missing_live" => Some("manifest referenced data file is missing"),
                    "duplicate_file" => Some("snapshot contains a duplicate file reference"),
                    "stale_requirement" => None,
                    _ => Some("manifest rewrite must preserve the parent snapshot's live files"),
                };
                if let Some(message) = message {
                    assert_eq!(error.message(), Some(message), "content={content}, case={case}");
                }
                assert_eq!(after.metadata_location, before.metadata_location);
                assert_eq!(after.generation, before.generation);
                assert_eq!(after.version_token, before.version_token);
            }
        }
    }
}

#[tokio::test]
async fn manifest_rewrite_preserves_v1_files_after_upgrade() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
    create_standard_events_table(&store, &backend, &namespace).await;
    let created = create_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        serde_json::from_value(serde_json::json!({
            "name": "legacy", "properties": {"format-version": "1"},
            "schema": {"type": "struct", "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]}
        }))
        .unwrap(),
        true,
    )
    .await
    .unwrap();
    let location = created.metadata["location"].as_str().unwrap();
    let file = format!("{location}/data/legacy.parquet");
    let manifest = format!("{location}/metadata/legacy.avro");
    let schema = apache_avro::Schema::parse_str(
        r#"{
        "type": "record", "name": "manifest_entry", "fields": [
            {"name": "status", "type": "int"},
            {"name": "snapshot_id", "type": "long"},
            {"name": "data_file", "type": {"type": "record", "name": "data_file", "fields": [
                {"name": "file_path", "type": "string"},
                {"name": "file_format", "type": "string"},
                {"name": "partition", "type": {"type": "record", "name": "partition", "fields": []}},
                {"name": "record_count", "type": "long"},
                {"name": "file_size_in_bytes", "type": "long"},
                {"name": "block_size_in_bytes", "type": "long"}
            ]}}
        ]
    }"#,
    )
    .unwrap();
    let mut writer = apache_avro::Writer::new(&schema, Vec::new()).unwrap();
    writer.add_user_metadata("partition-spec-id".to_string(), "0").unwrap();
    use apache_avro::types::Value;
    writer
        .append_value(Value::Record(vec![
            ("status".to_string(), Value::Int(1)),
            ("snapshot_id".to_string(), Value::Long(10)),
            (
                "data_file".to_string(),
                Value::Record(vec![
                    ("file_path".to_string(), Value::String(file.clone())),
                    ("file_format".to_string(), Value::String("PARQUET".to_string())),
                    ("partition".to_string(), Value::Record(Vec::new())),
                    ("record_count".to_string(), Value::Long(1)),
                    ("file_size_in_bytes".to_string(), Value::Long(1)),
                    ("block_size_in_bytes".to_string(), Value::Long(64 * 1024 * 1024)),
                ]),
            ),
        ]))
        .unwrap();
    let bytes = writer.into_inner().unwrap();
    let manifest_length = bytes.len();
    backend
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &manifest), bytes)
        .await;
    backend
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &file), b"legacy".to_vec())
        .await;
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "legacy",
        serde_json::from_value(serde_json::json!({"updates": [
            {"action": "add-snapshot", "snapshot": {
                "snapshot-id": 10, "timestamp-ms": 1000, "manifests": [manifest], "summary": {"operation": "append"}
            }},
            {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 10, "type": "branch"}
        ]}))
        .unwrap(),
    )
    .await
    .expect("a v1 snapshot without sequence fields should commit");
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "legacy",
        serde_json::from_value(serde_json::json!({"updates": [{"action": "upgrade-format-version", "format-version": 2}]}))
            .unwrap(),
    )
    .await
    .expect("the table should upgrade while retaining v1 history");
    let backup = store
        .create_object_catalog_backup("warehouse", None)
        .await
        .expect("backup should capture the upgraded table and its inline v1 manifests");
    let backup_object = backend
        .read_object(crate::admin::storage_api::RUSTFS_META_BUCKET, &backup.backup_path)
        .await
        .expect("read captured backup")
        .expect("backup artifact exists");
    let backup_json: serde_json::Value = serde_json::from_slice(&backup_object.data).expect("decode backup artifact");
    let references = backup_json["references"].as_array().expect("physical object inventory");
    for location in [&manifest, &file] {
        let key = test_snapshot_object_key("warehouse", location);
        assert!(references.iter().any(|reference| reference["object"] == key), "missing {key}");
    }
    let inherited_list = format!("{location}/metadata/snap-11.avro");
    for sequence in [1, 0] {
        backend
            .put_bytes(
                "warehouse",
                &test_snapshot_object_key("warehouse", &inherited_list),
                manifest_rewrite_list_bytes(&[(&manifest, manifest_length, 0, 0, sequence, 0, 10)], &[1]),
            )
            .await;
        let before = store.load_table("warehouse", "analytics", "legacy").await.unwrap().unwrap();
        let result = commit_table_response(
            &store,
            &trusted_table_commit_backend(&backend),
            "warehouse",
            &namespace,
            "legacy",
            serde_json::from_value(serde_json::json!({"updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 11, "parent-snapshot-id": 10, "sequence-number": 1,
                    "timestamp-ms": 2000, "manifest-list": inherited_list, "summary": {"operation": "replace"}
                }},
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 11, "type": "branch"}
            ]}))
            .unwrap(),
        )
        .await;
        let after = store.load_table("warehouse", "analytics", "legacy").await.unwrap().unwrap();
        if sequence == 0 {
            result.expect("an inherited v1 manifest must retain sequence zero");
            assert_eq!(after.generation, before.generation + 1);
        } else {
            let error = result.expect_err("manifest-list inheritance must not change v1 file sequences");
            assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
            assert_eq!(error.message(), Some("manifest rewrite must preserve the parent snapshot's live files"));
            assert_eq!(after.metadata_location, before.metadata_location);
            assert_eq!(after.version_token, before.version_token);
            assert_eq!(after.generation, before.generation);
        }
    }
    let rewritten = format!("{location}/metadata/rewritten.avro");
    let bytes = manifest_rewrite_metadata_bytes(test_manifest_avro_bytes(&[(&file, 0, 0, 10, 0)]), "legacy");
    let list = format!("{location}/metadata/snap-12.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &list),
            manifest_rewrite_list_bytes(&[(&rewritten, bytes.len(), 0, 0, 2, 0, 12)], &[0]),
        )
        .await;
    backend
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &rewritten), bytes)
        .await;
    let response = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "legacy",
        serde_json::from_value(serde_json::json!({"updates": [
            {"action": "add-snapshot", "snapshot": {
                "snapshot-id": 12, "parent-snapshot-id": 11, "sequence-number": 2,
                "timestamp-ms": 3000, "manifest-list": list, "summary": {"operation": "replace"}
            }},
            {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 12, "type": "branch"}
        ]}))
        .unwrap(),
    )
    .await
    .expect("v1 files should retain their implicit sequence zero in rewritten v2 manifests");
    assert_eq!(response.metadata["current-snapshot-id"], 12);
    let entry = store.load_table("warehouse", "analytics", "legacy").await.unwrap().unwrap();
    let live = load_snapshot_live_files(&backend, "warehouse", &entry, &response.metadata, Some(12))
        .await
        .unwrap();
    assert_eq!(live.data_files.len(), 1);
    assert_eq!(live.data_files[&file].sequence_number, Some(0));
    assert_eq!(live.data_files[&file].file_sequence_number, Some(0));
}

#[tokio::test]
async fn row_level_conflict_rewrite_data_sequence_numbers() {
    use crate::table_catalog::test_support::{
        manifest_avro_bytes_with_entry_sequences, manifest_list_avro_entries_with_min_sequences,
    };

    let invalid_data_sequence = "Iceberg v2 manifest entry sequence number exceeds its manifest sequence";
    let invalid_file_sequence = "added manifest entry file sequence must match its manifest";
    // A rewrite preserves the data age while adding a new physical file.
    for (data_sequence, file_sequence, expected_error) in [
        (Some(1), None, None),
        (Some(1), Some(2), None),
        (None, None, None),
        (Some(0), Some(2), None),
        (Some(2), Some(2), None),
        (Some(1), Some(1), Some(invalid_file_sequence)),
        (Some(-1), Some(2), Some(invalid_data_sequence)),
        (Some(3), Some(2), Some(invalid_data_sequence)),
    ] {
        let store = TestTableCatalogStore::default();
        let backend = TestTableCatalogObjectBackend::content_addressed();
        let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
        let created = create_standard_events_table(&store, &backend, &namespace).await;
        let location = created.metadata["location"].as_str().expect("table location should exist");
        let old_file = format!("{location}/data/old.parquet");
        let old_list = format!("{location}/metadata/snap-10.avro");
        seed_test_snapshot_manifest(&backend, "warehouse", &old_list, 10, 1, &[(&old_file, 0, 1, 10, 1)]).await;
        let append = serde_json::from_value(serde_json::json!({
            "updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 10, "sequence-number": 1, "timestamp-ms": 1234,
                    "manifest-list": old_list, "summary": {"operation": "append"}
                }},
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 10, "type": "branch"}
            ]
        }))
        .expect("append request should parse");
        commit_table_response(&store, &trusted_table_commit_backend(&backend), "warehouse", &namespace, "events", append)
            .await
            .expect("initial append should succeed");
        let before = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();

        let new_file = format!("{location}/data/rewritten.parquet");
        let manifest = format!("{location}/metadata/rewrite.avro");
        let manifest_list = format!("{location}/metadata/snap-11.avro");
        let manifest_bytes = manifest_avro_bytes_with_entry_sequences(&[
            (&old_file, 0, 2, 11, Some(1), Some(1)),
            (&new_file, 0, 1, 11, data_sequence, file_sequence),
        ]);
        let list_bytes = manifest_list_avro_entries_with_min_sequences(&[(
            &manifest,
            manifest_bytes.len(),
            0,
            0,
            2,
            data_sequence.unwrap_or(2).clamp(0, 2),
            11,
        )]);
        backend
            .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &manifest), manifest_bytes)
            .await;
        backend
            .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &manifest_list), list_bytes)
            .await;
        backend
            .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &new_file), b"data".to_vec())
            .await;
        let rewrite = serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 10}],
            "updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 11, "parent-snapshot-id": 10, "sequence-number": 2,
                    "timestamp-ms": 2234, "manifest-list": manifest_list,
                    "summary": {"operation": "replace"}
                }},
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 11, "type": "branch"}
            ]
        }))
        .expect("rewrite request should parse");
        let result = commit_table_response(
            &store,
            &trusted_table_commit_backend(&backend),
            "warehouse",
            &namespace,
            "events",
            rewrite,
        )
        .await;
        let after = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
        if expected_error.is_none() {
            let commit = result.unwrap_or_else(|err| panic!("data={data_sequence:?}, file={file_sequence:?}: {err}"));
            assert_eq!(commit.metadata["current-snapshot-id"], 11);
            assert_eq!(commit.metadata["last-sequence-number"], 2);
            assert_eq!(after.generation, before.generation + 1);
            let live_files = load_snapshot_live_files(&backend, "warehouse", &after, &commit.metadata, Some(11))
                .await
                .expect("committed snapshot should load");
            assert!(!live_files.data_files.contains_key(&old_file));
            let added = live_files.data_files.get(&new_file).expect("rewritten file should be live");
            assert_eq!(added.sequence_number, Some(data_sequence.unwrap_or(2)));
            assert_eq!(added.file_sequence_number, Some(2));
        } else {
            let error = result.expect_err("invalid sequence numbers must be rejected");
            assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
            assert_eq!(error.message(), expected_error);
            assert_eq!(after.metadata_location, before.metadata_location);
            assert_eq!(after.generation, before.generation);
            assert_eq!(after.version_token, before.version_token);
        }
    }
}

/// Table-driven coverage for stale or historical manifest sequence failures.
#[tokio::test]
async fn row_level_conflict_rejects_stale_or_historical_manifest_sequences() {
    // (case, manifest-list sequence, data-file suffix, manifest-entry snapshot id, expected failure)
    let cases: &[(&str, i64, &str, i64, &str)] = &[
        (
            "stale-new-manifest-sequence",
            1,
            "11",
            11,
            "new manifest sequence must match the committed snapshot",
        ),
        (
            "stale-added-file-sequence",
            2,
            "11",
            11,
            "added file sequence must match the new manifest",
        ),
        (
            "historical-change-in-new-manifest",
            2,
            "10",
            10,
            "new manifest must not claim a historical changed entry",
        ),
    ];

    for (case, manifest_list_sequence, data_file_suffix, entry_snapshot_id, failure) in cases {
        let store = TestTableCatalogStore::default();
        let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
        let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
        let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
        let table_location = created.metadata["location"]
            .as_str()
            .expect("created metadata should have table location");
        let current = store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("table lookup should succeed")
            .expect("table should exist");
        let manifest_list = format!("{table_location}/metadata/snap-11.avro");
        let manifest = format!("{table_location}/metadata/manifest-11.avro");
        let data_file = format!("{table_location}/data/part-{data_file_suffix}.parquet");
        seed_test_manifest(&metadata_backend, "warehouse", &manifest, &[(&data_file, 0, 1, *entry_snapshot_id, 1)]).await;
        seed_test_manifest_list(&metadata_backend, "warehouse", &manifest_list, &[&manifest], *manifest_list_sequence, 11).await;
        let append_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 11,
                        "sequence-number": 2,
                        "timestamp-ms": 2234,
                        "manifest-list": manifest_list,
                        "summary": {
                            "operation": "append"
                        }
                    }
                }
            ]
        }))
        .expect("append request should parse");

        let Err(error) = commit_table_response(
            &store,
            &trusted_table_commit_backend(&metadata_backend),
            "warehouse",
            &namespace,
            "events",
            append_request,
        )
        .await
        else {
            panic!("[{case}] {failure}");
        };

        assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest, "[{case}] {failure}");
        let unchanged = store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("table lookup should succeed")
            .expect("table should still exist");
        assert_eq!(unchanged.metadata_location, current.metadata_location, "[{case}] {failure}");
        assert_eq!(unchanged.version_token, current.version_token, "[{case}] {failure}");
        assert_eq!(unchanged.generation, current.generation, "[{case}] {failure}");
    }
}

#[tokio::test]
async fn row_level_conflict_allows_add_only_overwrite_snapshot() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let current_manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let current_data_file = format!("{table_location}/data/part-10.parquet");
    let current_manifest = format!("{table_location}/metadata/manifest-10.avro");
    seed_test_manifest(&metadata_backend, "warehouse", &current_manifest, &[(&current_data_file, 0, 1, 10, 1)]).await;
    seed_test_manifest_list(&metadata_backend, "warehouse", &current_manifest_list, &[&current_manifest], 1, 10).await;
    let append_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": current_manifest_list,
                    "summary": {
                        "operation": "append"
                    }
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            }
        ]
    }))
    .expect("append request should parse");
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        append_request,
    )
    .await
    .expect("append commit should succeed");

    let overwrite_manifest_list = format!("{table_location}/metadata/snap-11.avro");
    let added_data_file = format!("{table_location}/data/part-11.parquet");
    let added_manifest = format!("{table_location}/metadata/manifest-11.avro");
    seed_test_manifest(&metadata_backend, "warehouse", &added_manifest, &[(&added_data_file, 0, 1, 11, 2)]).await;
    seed_test_manifest_list_entries(
        &metadata_backend,
        "warehouse",
        &overwrite_manifest_list,
        &[(&current_manifest, 1, 10), (&added_manifest, 2, 11)],
    )
    .await;
    let overwrite_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [
            {
                "type": "assert-ref-snapshot-id",
                "ref": "main",
                "snapshot-id": 10
            }
        ],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 11,
                    "parent-snapshot-id": 10,
                    "sequence-number": 2,
                    "timestamp-ms": 2234,
                    "manifest-list": overwrite_manifest_list,
                    "summary": {
                        "operation": "overwrite"
                    }
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 11,
                "type": "branch"
            }
        ]
    }))
    .expect("overwrite request should parse");

    let commit = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        overwrite_request,
    )
    .await
    .expect("add-only overwrite should pass conflict validation");

    assert_eq!(commit.metadata["current-snapshot-id"], 11);
    assert_eq!(commit.metadata["last-sequence-number"], 2);
}

#[tokio::test]
async fn noop_overwrite_snapshot_expiration_retains_shared_manifests_and_live_data_files() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &backend, &namespace).await;
    let location = created.metadata["location"].as_str().expect("table location");
    let data_file = format!("{location}/data/part-10.parquet");
    let manifest_10 = format!("{location}/metadata/manifest-10.avro");
    let snap_10 = format!("{location}/metadata/snap-10.avro");
    let snap_11 = format!("{location}/metadata/snap-11.avro");
    seed_test_manifest(&backend, bucket, &manifest_10, &[(&data_file, 0, 1, 10, 1)]).await;
    seed_test_manifest_list(&backend, bucket, &snap_10, &[&manifest_10], 1, 10).await;
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        bucket,
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 10,
                        "sequence-number": 1,
                        "timestamp-ms": 1000,
                        "manifest-list": snap_10,
                        "summary": {"operation": "append"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 10, "type": "branch"}
            ]
        }))
        .expect("append request should parse"),
    )
    .await
    .expect("append should commit");

    seed_test_manifest_list_entries(&backend, bucket, &snap_11, &[(&manifest_10, 1, 10)]).await;
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        bucket,
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 10}],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 11,
                        "parent-snapshot-id": 10,
                        "sequence-number": 2,
                        "timestamp-ms": 2000,
                        "manifest-list": snap_11,
                        "summary": {"operation": "overwrite"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 11, "type": "branch"}
            ]
        }))
        .expect("no-op overwrite request should parse"),
    )
    .await
    .expect("no-op overwrite should commit");

    let expiration = table_metadata_maintenance_response(
        &store,
        &backend,
        bucket,
        &namespace,
        "events",
        TableMetadataMaintenanceRequest {
            retain_recent_metadata_files: 0,
            delete: false,
            snapshot_expiration: Some(crate::table_catalog::TableSnapshotExpirationConfig {
                min_snapshots_to_keep: 1,
                max_snapshot_age_ms: 1,
            }),
            commit_snapshot_expiration: true,
            compaction: None,
            commit_compaction: false,
        },
    )
    .await
    .expect("snapshot expiration after no-op overwrite should succeed");
    assert_eq!(
        expiration
            .snapshot_expiration
            .as_ref()
            .expect("expiration report")
            .expired_snapshot_ids,
        vec![10]
    );

    // Prune `metadata-log` on the current metadata (as `write.metadata.previous-versions-max` would)
    // and backdate objects past the safety window so cleanup evaluates Snapshot 11's live graph alone.
    let current_entry = store
        .load_table(bucket, "analytics", "events")
        .await
        .expect("table lookup")
        .expect("table exists");
    let current_meta_obj = backend
        .read_object(bucket, &current_entry.metadata_location)
        .await
        .expect("read current metadata")
        .expect("current metadata exists");
    let mut pruned_metadata: serde_json::Value = serde_json::from_slice(&current_meta_obj.data).expect("decode current metadata");
    pruned_metadata["metadata-log"] = serde_json::json!([]);
    backend
        .put_json(bucket, &current_entry.metadata_location, pruned_metadata)
        .await;
    store
        .put_table_maintenance_config(
            bucket,
            "analytics",
            "events",
            crate::table_catalog::TableMaintenanceConfig {
                version: crate::table_catalog::TABLE_MAINTENANCE_CONFIG_VERSION,
                retain_recent_metadata_files: 0,
                delete_enabled: true,
                ..Default::default()
            },
        )
        .await
        .expect("maintenance delete config should persist");
    for record in backend.state.lock().await.objects.values_mut() {
        record.mod_time = Some(OffsetDateTime::UNIX_EPOCH);
    }

    let cleanup = table_metadata_maintenance_response(
        &store,
        &backend,
        bucket,
        &namespace,
        "events",
        TableMetadataMaintenanceRequest {
            retain_recent_metadata_files: 0,
            delete: true,
            snapshot_expiration: None,
            commit_snapshot_expiration: false,
            compaction: None,
            commit_compaction: false,
        },
    )
    .await
    .expect("metadata cleanup after parent snapshot expiration should succeed");
    assert_eq!(cleanup.job.status, crate::table_catalog::TableMetadataMaintenanceJobStatus::Successful);
    assert!(!cleanup.deletable_metadata_locations.is_empty());

    let snap_10_key = test_snapshot_object_key(bucket, &snap_10);
    let snap_11_key = test_snapshot_object_key(bucket, &snap_11);
    let manifest_10_key = test_snapshot_object_key(bucket, &manifest_10);
    let data_file_key = test_snapshot_object_key(bucket, &data_file);
    assert_eq!(cleanup.deletable_object_locations, vec![snap_10_key.clone()]);
    assert!(
        !backend.object_exists(bucket, &snap_10_key).await.expect("snap-10 lookup"),
        "expired parent snapshot's manifest-list should be reclaimed once unreferenced"
    );
    for retained_key in [&snap_11_key, &manifest_10_key, &data_file_key] {
        assert!(
            backend.object_exists(bucket, retained_key).await.expect("retained lookup"),
            "shared object referenced by surviving no-op overwrite snapshot must remain retained: {retained_key}"
        );
    }
}

#[tokio::test]
async fn row_level_conflict_rejects_delete_of_non_current_file() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let current_manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let current_data_file = format!("{table_location}/data/part-10.parquet");
    seed_test_snapshot_manifest(
        &metadata_backend,
        "warehouse",
        &current_manifest_list,
        10,
        1,
        &[(&current_data_file, 0, 1, 10, 1)],
    )
    .await;
    let append_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": current_manifest_list,
                    "summary": {
                        "operation": "append"
                    }
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            }
        ]
    }))
    .expect("append request should parse");
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        append_request,
    )
    .await
    .expect("append commit should succeed");
    let committed = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");

    let stale_data_file = format!("{table_location}/data/stale.parquet");
    let stale_key = test_snapshot_object_key("warehouse", &stale_data_file);
    metadata_backend.put_bytes("warehouse", &stale_key, b"stale".to_vec()).await;
    let overwrite_manifest_list = format!("{table_location}/metadata/snap-11.avro");
    seed_test_snapshot_manifest(
        &metadata_backend,
        "warehouse",
        &overwrite_manifest_list,
        11,
        2,
        &[(&stale_data_file, 0, 2, 11, 2)],
    )
    .await;
    let overwrite_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [
            {
                "type": "assert-ref-snapshot-id",
                "ref": "main",
                "snapshot-id": 10
            }
        ],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 11,
                    "parent-snapshot-id": 10,
                    "sequence-number": 2,
                    "timestamp-ms": 2234,
                    "manifest-list": overwrite_manifest_list,
                    "summary": {
                        "operation": "overwrite"
                    }
                }
            }
        ]
    }))
    .expect("overwrite request should parse");

    let error = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        overwrite_request,
    )
    .await
    .expect_err("stale row-level delete should conflict");

    assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::Custom(ICEBERG_ERROR_COMMIT_FAILED.into()));
    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    let unchanged = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should still exist");
    assert_eq!(unchanged.metadata_location, committed.metadata_location);
    assert_eq!(unchanged.version_token, committed.version_token);
    assert_eq!(unchanged.generation, committed.generation);
}

#[tokio::test]
async fn row_level_conflict_rejects_append_with_delete_files() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let current = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let delete_file = format!("{table_location}/delete/delete-10.parquet");
    seed_test_snapshot_manifest(&metadata_backend, "warehouse", &manifest_list, 10, 1, &[(&delete_file, 1, 1, 10, 1)]).await;
    let append_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": manifest_list,
                    "summary": {
                        "operation": "append"
                    }
                }
            }
        ]
    }))
    .expect("append request should parse");

    let error = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        append_request,
    )
    .await
    .expect_err("append must not add delete files");

    assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
    let unchanged = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should still exist");
    assert_eq!(unchanged.metadata_location, current.metadata_location);
    assert_eq!(unchanged.version_token, current.version_token);
    assert_eq!(unchanged.generation, current.generation);
}

#[tokio::test]
async fn row_level_conflict_rejects_missing_manifest_before_pointer_update() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let current_manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let current_data_file = format!("{table_location}/data/part-10.parquet");
    seed_test_snapshot_manifest(
        &metadata_backend,
        "warehouse",
        &current_manifest_list,
        10,
        1,
        &[(&current_data_file, 0, 1, 10, 1)],
    )
    .await;
    let append_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": current_manifest_list,
                    "summary": {
                        "operation": "append"
                    }
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            }
        ]
    }))
    .expect("append request should parse");
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        append_request,
    )
    .await
    .expect("append commit should succeed");
    let committed = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let missing_manifest_list = format!("{table_location}/metadata/missing-snap-11.avro");
    let overwrite_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [
            {
                "type": "assert-ref-snapshot-id",
                "ref": "main",
                "snapshot-id": 10
            }
        ],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 11,
                    "parent-snapshot-id": 10,
                    "sequence-number": 2,
                    "timestamp-ms": 2234,
                    "manifest-list": missing_manifest_list,
                    "summary": {
                        "operation": "overwrite"
                    }
                }
            }
        ]
    }))
    .expect("overwrite request should parse");

    let error = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        overwrite_request,
    )
    .await
    .expect_err("missing manifest-list should fail before pointer update");

    assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
    let unchanged = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should still exist");
    assert_eq!(unchanged.metadata_location, committed.metadata_location);
    assert_eq!(unchanged.version_token, committed.version_token);
    assert_eq!(unchanged.generation, committed.generation);
}

#[tokio::test]
async fn row_level_conflict_rejects_manifest_outside_table_warehouse() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let current_manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let current_data_file = format!("{table_location}/data/part-10.parquet");
    seed_test_snapshot_manifest(
        &metadata_backend,
        "warehouse",
        &current_manifest_list,
        10,
        1,
        &[(&current_data_file, 0, 1, 10, 1)],
    )
    .await;
    let append_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": current_manifest_list,
                    "summary": {
                        "operation": "append"
                    }
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            }
        ]
    }))
    .expect("append request should parse");
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        append_request,
    )
    .await
    .expect("append commit should succeed");
    let committed = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let outside_manifest_list = "s3://warehouse/tables/other-table/metadata/snap-11.avro";
    let overwrite_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [
            {
                "type": "assert-ref-snapshot-id",
                "ref": "main",
                "snapshot-id": 10
            }
        ],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 11,
                    "parent-snapshot-id": 10,
                    "sequence-number": 2,
                    "timestamp-ms": 2234,
                    "manifest-list": outside_manifest_list,
                    "summary": {
                        "operation": "overwrite"
                    }
                }
            }
        ]
    }))
    .expect("overwrite request should parse");

    let error = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        overwrite_request,
    )
    .await
    .expect_err("outside manifest-list should fail before pointer update");

    assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
    let unchanged = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should still exist");
    assert_eq!(unchanged.metadata_location, committed.metadata_location);
    assert_eq!(unchanged.version_token, committed.version_token);
    assert_eq!(unchanged.generation, committed.generation);
}

#[tokio::test]
async fn issue_9632_noop_delete_commits_succeed_and_preserve_live_files() {
    use crate::table_catalog::test_support::manifest_list_avro_entries_with_min_sequences;

    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");

    // 1. Empty table (parent = None) 0-change "delete".
    let empty_created = create_standard_events_table(&store, &backend, &namespace).await;
    let empty_location = empty_created.metadata["location"]
        .as_str()
        .expect("empty table location should exist");
    let empty_list = format!("{empty_location}/metadata/snap-empty-10.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &empty_list),
            test_manifest_list_avro_bytes(&[], 1, 10),
        )
        .await;
    let empty_delete: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null}],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1000,
                    "manifest-list": empty_list,
                    "summary": {"operation": "delete"}
                }
            },
            {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 10, "type": "branch"}
        ]
    }))
    .expect("empty delete request should parse");
    let empty_committed = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        empty_delete,
    )
    .await
    .expect("0-change delete on an empty table should succeed");
    assert_eq!(empty_committed.metadata["current-snapshot-id"], 10);
    assert_eq!(empty_committed.metadata["last-sequence-number"], 1);
    let entry = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    let empty_live = load_snapshot_live_files(&backend, "warehouse", &entry, &empty_committed.metadata, Some(10))
        .await
        .unwrap();
    assert_eq!(empty_live.live_file_count(), 0);

    // 2. Populated table (data + MoR delete) 0-change "delete": inherited manifests, replay, status=0 rewrite, and post-truncate pure-DELETED manifest drop.
    let data_file = format!("{empty_location}/data/part-11.parquet");
    let data_manifest = format!("{empty_location}/metadata/manifest-11.avro");
    let list_11 = format!("{empty_location}/metadata/snap-11.avro");
    seed_test_manifest(&backend, "warehouse", &data_manifest, &[(&data_file, 0, 1, 11, 2)]).await;
    seed_test_manifest_list(&backend, "warehouse", &list_11, &[&data_manifest], 2, 11).await;
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 10}],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 11,
                        "parent-snapshot-id": 10,
                        "sequence-number": 2,
                        "timestamp-ms": 2000,
                        "manifest-list": list_11,
                        "summary": {"operation": "append"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 11, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("append after empty delete should succeed");

    let delete_file = format!("{empty_location}/delete/pos-12.parquet");
    let delete_manifest = format!("{empty_location}/metadata/manifest-12.avro");
    let delete_bytes = test_manifest_avro_bytes(&[(&delete_file, 1, 1, 12, 3)]);
    let data_manifest_len = backend
        .state
        .lock()
        .await
        .objects
        .get(&("warehouse".to_string(), test_snapshot_object_key("warehouse", &data_manifest)))
        .unwrap()
        .data
        .len();
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &delete_manifest),
            delete_bytes.clone(),
        )
        .await;
    seed_test_manifest_data_files(&backend, "warehouse", &[(&delete_file, 1, 1, 12, 3)]).await;
    let list_12 = format!("{empty_location}/metadata/snap-12.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &list_12),
            manifest_list_avro_entries_with_min_sequences(&[
                (&data_manifest, data_manifest_len, 0, 0, 2, 2, 11),
                (&delete_manifest, delete_bytes.len(), 0, 1, 3, 3, 12),
            ]),
        )
        .await;
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 11}],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 12,
                        "parent-snapshot-id": 11,
                        "sequence-number": 3,
                        "timestamp-ms": 3000,
                        "manifest-list": list_12,
                        "summary": {"operation": "delete"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 12, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("MoR delete commit should succeed");

    // Inherited-manifests 0-change "delete" + idempotent replay.
    let list_13 = format!("{empty_location}/metadata/snap-13.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &list_13),
            manifest_list_avro_entries_with_min_sequences(&[
                (&data_manifest, data_manifest_len, 0, 0, 2, 2, 11),
                (&delete_manifest, delete_bytes.len(), 0, 1, 3, 3, 12),
            ]),
        )
        .await;
    let noop_inherited_json = serde_json::json!({
        "commit-id": "96320000-0000-4000-8000-000000000013",
        "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 12}],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 13,
                    "parent-snapshot-id": 12,
                    "sequence-number": 4,
                    "timestamp-ms": 4000,
                    "manifest-list": list_13,
                    "summary": {"operation": "delete"}
                }
            },
            {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 13, "type": "branch"}
        ]
    });
    let noop_inherited = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(noop_inherited_json.clone()).unwrap(),
    )
    .await
    .expect("0-change delete inheriting parent manifests should succeed");
    assert_eq!(noop_inherited.metadata["current-snapshot-id"], 13);
    assert_eq!(noop_inherited.metadata["last-sequence-number"], 4);
    let after_13 = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    let replay_13 = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(noop_inherited_json).unwrap(),
    )
    .await
    .expect("0-change delete commit should replay idempotently");
    assert_eq!(replay_13.metadata, noop_inherited.metadata);
    assert_eq!(
        store
            .load_table("warehouse", "analytics", "events")
            .await
            .unwrap()
            .unwrap()
            .generation,
        after_13.generation
    );

    // Rewritten status=0 (EXISTING) manifests 0-change "delete".
    let rewritten_data = format!("{empty_location}/metadata/manifest-14-data.avro");
    let rewritten_delete = format!("{empty_location}/metadata/manifest-14-del.avro");
    let rewritten_data_bytes = test_manifest_avro_bytes(&[(&data_file, 0, 0, 11, 2)]);
    let rewritten_delete_bytes = test_manifest_avro_bytes(&[(&delete_file, 1, 0, 12, 3)]);
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &rewritten_data),
            rewritten_data_bytes.clone(),
        )
        .await;
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &rewritten_delete),
            rewritten_delete_bytes.clone(),
        )
        .await;
    let list_14 = format!("{empty_location}/metadata/snap-14.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &list_14),
            manifest_list_avro_entries_with_min_sequences(&[
                (&rewritten_data, rewritten_data_bytes.len(), 0, 0, 5, 2, 14),
                (&rewritten_delete, rewritten_delete_bytes.len(), 0, 1, 5, 3, 14),
            ]),
        )
        .await;
    let noop_rewritten = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 13}],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 14,
                        "parent-snapshot-id": 13,
                        "sequence-number": 5,
                        "timestamp-ms": 5000,
                        "manifest-list": list_14,
                        "summary": {"operation": "delete"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 14, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("0-change delete rewriting live entries as status=0 should succeed");
    assert_eq!(noop_rewritten.metadata["current-snapshot-id"], 14);
    let entry_14 = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    let live_14 = load_snapshot_live_files(&backend, "warehouse", &entry_14, &noop_rewritten.metadata, Some(14))
        .await
        .unwrap();
    assert_eq!(live_14.data_files.len(), 1);
    assert_eq!(live_14.delete_files.len(), 1);

    // Truncate all live files via status=2 in S15, then drop pure-DELETED manifests in S16 0-change "delete".
    let trunc_data = format!("{empty_location}/metadata/manifest-15-data.avro");
    let trunc_delete = format!("{empty_location}/metadata/manifest-15-del.avro");
    let trunc_data_bytes = test_manifest_avro_bytes(&[(&data_file, 0, 2, 15, 2)]);
    let trunc_delete_bytes = test_manifest_avro_bytes(&[(&delete_file, 1, 2, 15, 3)]);
    backend
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &trunc_data), trunc_data_bytes.clone())
        .await;
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &trunc_delete),
            trunc_delete_bytes.clone(),
        )
        .await;
    let list_15 = format!("{empty_location}/metadata/snap-15.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &list_15),
            manifest_list_avro_entries_with_min_sequences(&[
                (&trunc_data, trunc_data_bytes.len(), 0, 0, 6, 2, 15),
                (&trunc_delete, trunc_delete_bytes.len(), 0, 1, 6, 3, 15),
            ]),
        )
        .await;
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 14}],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 15,
                        "parent-snapshot-id": 14,
                        "sequence-number": 6,
                        "timestamp-ms": 6000,
                        "manifest-list": list_15,
                        "summary": {"operation": "delete"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 15, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("truncate-all delete should succeed");

    let list_16 = format!("{empty_location}/metadata/snap-16.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &list_16),
            test_manifest_list_avro_bytes(&[], 7, 16),
        )
        .await;
    let post_truncate = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 15}],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 16,
                        "parent-snapshot-id": 15,
                        "sequence-number": 7,
                        "timestamp-ms": 7000,
                        "manifest-list": list_16,
                        "summary": {"operation": "delete"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 16, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("0-change delete dropping pure-DELETED manifests after truncate should succeed");
    assert_eq!(post_truncate.metadata["current-snapshot-id"], 16);
    assert_eq!(post_truncate.metadata["last-sequence-number"], 7);
}

#[tokio::test]
async fn publishing_new_snapshot_histories_preserves_existing_branch_heads() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
    let created = create_standard_events_table(&store, &backend, &namespace).await;
    let location = created.metadata["location"].as_str().unwrap();
    let data_file = format!("{location}/data/older-partition.parquet");
    let list = format!("{location}/metadata/snap-10.avro");
    seed_test_snapshot_manifest(&backend, "warehouse", &list, 10, 1, &[(&data_file, 0, 1, 10, 1)]).await;
    let empty_list = format!("{location}/metadata/snap-11.avro");
    seed_test_manifest_list(&backend, "warehouse", &empty_list, &[], 2, 11).await;

    let commit = async |updates: Vec<serde_json::Value>| {
        let request = serde_json::from_value(serde_json::json!({ "updates": updates })).unwrap();
        commit_table_response(
            &store,
            &trusted_table_commit_backend(&backend),
            "warehouse",
            &namespace,
            "events",
            request,
        )
        .await
    };
    let publish = |branch: &str, id: i64| serde_json::json!({"action": "set-snapshot-ref", "ref-name": branch, "type": "branch", "snapshot-id": id});
    let tag = |name: &str, id: i64| serde_json::json!({"action": "set-snapshot-ref", "ref-name": name, "type": "tag", "snapshot-id": id});
    let append = serde_json::json!({"action": "add-snapshot", "snapshot": {
        "snapshot-id": 10, "sequence-number": 1, "timestamp-ms": 1000,
        "manifest-list": list, "summary": {"operation": "append"}
    }});
    let populated = commit(vec![append, publish("main", 10), publish("audit", 10), tag("release", 10)])
        .await
        .unwrap();
    let root = |operation: &str| {
        serde_json::json!({"action": "add-snapshot", "snapshot": {
            "snapshot-id": 11, "sequence-number": 2, "timestamp-ms": 2000,
            "manifest-list": empty_list, "summary": {"operation": operation}
        }})
    };
    let child_list = format!("{location}/metadata/snap-12.avro");
    seed_test_manifest_list(&backend, "warehouse", &child_list, &[], 3, 12).await;
    let child = serde_json::json!({"action": "add-snapshot", "snapshot": {
        "snapshot-id": 12, "parent-snapshot-id": 11, "sequence-number": 3, "timestamp-ms": 3000,
        "manifest-list": child_list, "summary": {"operation": "append"}
    }});
    let third_list = format!("{location}/metadata/snap-13.avro");
    seed_test_manifest_list(&backend, "warehouse", &third_list, &[], 4, 13).await;
    let third_root = serde_json::json!({"action": "add-snapshot", "snapshot": {
        "snapshot-id": 13, "sequence-number": 4, "timestamp-ms": 4000,
        "manifest-list": third_list, "summary": {"operation": "delete"}
    }});
    let mut grandchild = third_root.clone();
    grandchild["snapshot"]["parent-snapshot-id"] = serde_json::json!(12);
    let reject = async |updates| {
        let error = commit(updates).await.unwrap_err();
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(error.message(), Some("cannot publish a new snapshot history over an existing branch"));
    };
    for branch in ["main", "audit"] {
        for operation in ["append", "overwrite", "replace", "delete"] {
            reject(vec![root(operation), publish(branch, 11)]).await;
            reject(vec![root(operation), child.clone(), publish(branch, 12)]).await;
        }
    }
    reject(vec![root("delete"), publish("release", 11)]).await;
    reject(vec![root("overwrite"), tag("audit", 11)]).await;
    reject(vec![
        root("overwrite"),
        publish("new-branch", 11),
        child.clone(),
        grandchild,
        publish("audit", 13),
    ])
    .await;
    reject(vec![
        root("append"),
        publish("new-branch", 11),
        third_root.clone(),
        publish("new-branch", 13),
    ])
    .await;
    reject(vec![
        serde_json::json!({"action": "remove-snapshots", "snapshot-ids": [10]}),
        root("append"),
        publish("main", 11),
    ])
    .await;
    let assert_preserved = async |expected: &RestCommitTableResponse| {
        let entry = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
        assert_eq!(entry.version_token, expected.version_token);
        assert_eq!(
            table_metadata_location_for_client("warehouse", &entry.metadata_location),
            expected.metadata_location
        );
        let persisted = read_persisted_table_metadata_for_entry(&backend, &entry, &entry.metadata_location, true)
            .await
            .unwrap();
        assert_eq!(persisted["current-snapshot-id"], 10);
        let audit = crate::table_catalog::table_snapshot_ref_id(&persisted, "audit");
        assert_eq!(audit, Some(10));
        let live = load_snapshot_live_files(&backend, "warehouse", &entry, &persisted, audit)
            .await
            .unwrap();
        assert!(live.data_files.contains_key(&data_file));
    };
    assert_preserved(&populated).await;

    let branched = commit(vec![
        root("overwrite"),
        tag("release-next", 11),
        publish("new-branch", 11),
        child,
        publish("new-branch", 12),
    ])
    .await
    .unwrap();
    assert_eq!(branched.metadata["refs"]["new-branch"]["snapshot-id"], 12);
    assert_eq!(branched.metadata["current-snapshot-id"], 10);

    let staged = commit(vec![third_root]).await.unwrap();
    assert_eq!(staged.metadata["current-snapshot-id"], 10);
    reject(vec![publish("audit", 13)]).await;
    reject(vec![publish("main", 12)]).await;
    let stage_child = |parent: i64, manifest_list: &str| {
        serde_json::json!({"action": "add-snapshot", "snapshot": {
            "snapshot-id": 14, "parent-snapshot-id": parent, "sequence-number": 5, "timestamp-ms": 5000,
            "manifest-list": manifest_list, "summary": {"operation": "delete"}
        }})
    };
    reject(vec![stage_child(13, &third_list), publish("audit", 14)]).await;
    assert_preserved(&staged).await;

    commit(vec![stage_child(10, &list)]).await.unwrap();
    let published = commit(vec![publish("audit", 14)]).await.unwrap();
    assert_eq!(published.metadata["refs"]["audit"]["snapshot-id"], 14);
    let restored = commit(vec![publish("audit", 10), tag("release", 13)]).await.unwrap();
    assert_eq!(restored.metadata["refs"]["release"]["snapshot-id"], 13);
    assert_preserved(&restored).await;

    let reset = serde_json::json!({"action": "remove-snapshot-ref", "ref-name": "audit"});
    let replaced = commit(vec![reset, publish("audit", 13)]).await.unwrap();
    assert_eq!(replaced.metadata["refs"]["audit"]["snapshot-id"], 13);
    assert_eq!(replaced.metadata["current-snapshot-id"], 10);
}

#[tokio::test]
async fn row_level_delete_mutations_and_stale_delete_conflict() {
    use crate::table_catalog::test_support::manifest_list_avro_entries_with_min_sequences;

    let store = TestTableCatalogStore::default();
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &backend, &namespace).await;
    let location = created.metadata["location"].as_str().expect("table location should exist");

    // Empty-table MoR equality delete (parent = None, content = 2, status = 1).
    let eq_delete = format!("{location}/delete/eq-10.parquet");
    let eq_manifest = format!("{location}/metadata/manifest-10.avro");
    let eq_bytes = test_manifest_avro_bytes(&[(&eq_delete, 2, 1, 10, 1)]);
    backend
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &eq_manifest), eq_bytes.clone())
        .await;
    seed_test_manifest_data_files(&backend, "warehouse", &[(&eq_delete, 2, 1, 10, 1)]).await;
    let list_10 = format!("{location}/metadata/snap-10.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &list_10),
            manifest_list_avro_entries_with_min_sequences(&[(&eq_manifest, eq_bytes.len(), 0, 1, 1, 1, 10)]),
        )
        .await;
    let commit_10 = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null}],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 10,
                        "sequence-number": 1,
                        "timestamp-ms": 1000,
                        "manifest-list": list_10,
                        "summary": {"operation": "delete"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 10, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("empty-table equality delete should commit");
    assert_eq!(commit_10.metadata["current-snapshot-id"], 10);

    // Append D1 + D2 while inheriting eq_delete.
    let d1 = format!("{location}/data/part-11-a.parquet");
    let d2 = format!("{location}/data/part-11-b.parquet");
    let data_manifest_11 = format!("{location}/metadata/manifest-11.avro");
    let data_11_bytes = test_manifest_avro_bytes(&[(&d1, 0, 1, 11, 2), (&d2, 0, 1, 11, 2)]);
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &data_manifest_11),
            data_11_bytes.clone(),
        )
        .await;
    seed_test_manifest_data_files(&backend, "warehouse", &[(&d1, 0, 1, 11, 2), (&d2, 0, 1, 11, 2)]).await;
    let list_11 = format!("{location}/metadata/snap-11.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &list_11),
            manifest_list_avro_entries_with_min_sequences(&[
                (&data_manifest_11, data_11_bytes.len(), 0, 0, 2, 2, 11),
                (&eq_manifest, eq_bytes.len(), 0, 1, 1, 1, 10),
            ]),
        )
        .await;
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 10}],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 11,
                        "parent-snapshot-id": 10,
                        "sequence-number": 2,
                        "timestamp-ms": 2000,
                        "manifest-list": list_11,
                        "summary": {"operation": "append"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 11, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("append preserving equality delete should commit");

    // Metadata status=2 data delete of D1 while keeping D2 (status=0) and inheriting eq_delete.
    let data_manifest_12 = format!("{location}/metadata/manifest-12.avro");
    let data_12_bytes = test_manifest_avro_bytes(&[(&d1, 0, 2, 12, 2), (&d2, 0, 0, 11, 2)]);
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &data_manifest_12),
            data_12_bytes.clone(),
        )
        .await;
    let list_12 = format!("{location}/metadata/snap-12.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &list_12),
            manifest_list_avro_entries_with_min_sequences(&[
                (&data_manifest_12, data_12_bytes.len(), 0, 0, 3, 2, 12),
                (&eq_manifest, eq_bytes.len(), 0, 1, 1, 1, 10),
            ]),
        )
        .await;
    let commit_12 = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 11}],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 12,
                        "parent-snapshot-id": 11,
                        "sequence-number": 3,
                        "timestamp-ms": 3000,
                        "manifest-list": list_12,
                        "summary": {"operation": "delete"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 12, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("metadata status=2 data delete should commit");
    let entry_12 = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    let live_12 = load_snapshot_live_files(&backend, "warehouse", &entry_12, &commit_12.metadata, Some(12))
        .await
        .unwrap();
    assert!(!live_12.data_files.contains_key(&d1));
    assert!(live_12.data_files.contains_key(&d2));
    assert!(live_12.delete_files.contains_key(&eq_delete));

    // MoR status=1 position delete on populated table while inheriting D2 and eq_delete.
    let pos_delete = format!("{location}/delete/pos-13.parquet");
    let pos_manifest = format!("{location}/metadata/manifest-13-pos.avro");
    let pos_bytes = test_manifest_avro_bytes(&[(&pos_delete, 1, 1, 13, 4)]);
    backend
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &pos_manifest), pos_bytes.clone())
        .await;
    seed_test_manifest_data_files(&backend, "warehouse", &[(&pos_delete, 1, 1, 13, 4)]).await;
    let list_13_pos = format!("{location}/metadata/snap-13-pos.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &list_13_pos),
            manifest_list_avro_entries_with_min_sequences(&[
                (&data_manifest_12, data_12_bytes.len(), 0, 0, 3, 2, 12),
                (&eq_manifest, eq_bytes.len(), 0, 1, 1, 1, 10),
                (&pos_manifest, pos_bytes.len(), 0, 1, 4, 4, 13),
            ]),
        )
        .await;
    let commit_13 = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 12}],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 13,
                        "parent-snapshot-id": 12,
                        "sequence-number": 4,
                        "timestamp-ms": 4000,
                        "manifest-list": list_13_pos,
                        "summary": {"operation": "delete"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 13, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("MoR position delete should commit");
    let entry_13 = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    let live_13 = load_snapshot_live_files(&backend, "warehouse", &entry_13, &commit_13.metadata, Some(13))
        .await
        .unwrap();
    assert_eq!(live_13.delete_files.len(), 2);

    // Stale status=2 delete of already-deleted D1 must fail with 409 Conflict.
    let stale_manifest = format!("{location}/metadata/manifest-14-stale.avro");
    let stale_bytes = test_manifest_avro_bytes(&[(&d1, 0, 2, 14, 2), (&d2, 0, 0, 11, 2)]);
    backend
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &stale_manifest), stale_bytes.clone())
        .await;
    let list_14 = format!("{location}/metadata/snap-14.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &list_14),
            manifest_list_avro_entries_with_min_sequences(&[
                (&stale_manifest, stale_bytes.len(), 0, 0, 5, 2, 14),
                (&eq_manifest, eq_bytes.len(), 0, 1, 1, 1, 10),
                (&pos_manifest, pos_bytes.len(), 0, 1, 4, 4, 13),
            ]),
        )
        .await;
    let error = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 13}],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 14,
                        "parent-snapshot-id": 13,
                        "sequence-number": 5,
                        "timestamp-ms": 5000,
                        "manifest-list": list_14,
                        "summary": {"operation": "delete"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 14, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect_err("deleting a non-live file on delete must fail with 409");
    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_COMMIT_FAILED.into()));
    assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    assert_eq!(
        error.message(),
        Some("commit requirement failed: deleted file is not in the parent snapshot")
    );
    let unchanged = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    assert_eq!(unchanged.metadata_location, entry_13.metadata_location);
    assert_eq!(unchanged.generation, entry_13.generation);
}

#[tokio::test]
async fn noop_and_root_overwrite_replace_wap_and_v1_empty_manifests_commits() {
    use crate::table_catalog::test_support::manifest_list_avro_entries_with_min_sequences;

    // 1. Empty-table (parent = None) 0-change "overwrite" and 0-change "replace".
    for operation in ["overwrite", "replace"] {
        let store = TestTableCatalogStore::default();
        let backend = TestTableCatalogObjectBackend::content_addressed();
        let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
        let created = create_standard_events_table(&store, &backend, &namespace).await;
        let location = created.metadata["location"].as_str().unwrap();
        let list = format!("{location}/metadata/snap-10.avro");
        backend
            .put_bytes(
                "warehouse",
                &test_snapshot_object_key("warehouse", &list),
                test_manifest_list_avro_bytes(&[], 1, 10),
            )
            .await;
        let committed = commit_table_response(
            &store,
            &trusted_table_commit_backend(&backend),
            "warehouse",
            &namespace,
            "events",
            serde_json::from_value(serde_json::json!({
                "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null}],
                "updates": [
                    {
                        "action": "add-snapshot",
                        "snapshot": {
                            "snapshot-id": 10,
                            "sequence-number": 1,
                            "timestamp-ms": 1000,
                            "manifest-list": list,
                            "summary": {"operation": operation}
                        }
                    },
                    {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 10, "type": "branch"}
                ]
            }))
            .unwrap(),
        )
        .await
        .unwrap_or_else(|err| panic!("empty-table 0-change {operation} should succeed: {err}"));
        assert_eq!(committed.metadata["current-snapshot-id"], 10);
    }

    // 2. Empty-table mutating "overwrite", populated 0-change "overwrite", WAP stageOnly(), and atomic REPLACE TABLE.
    let store = TestTableCatalogStore::default();
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
    let created = create_standard_events_table(&store, &backend, &namespace).await;
    let location = created.metadata["location"].as_str().unwrap();

    let d1 = format!("{location}/data/part-10.parquet");
    let manifest_10 = format!("{location}/metadata/manifest-10.avro");
    let list_10 = format!("{location}/metadata/snap-10.avro");
    seed_test_manifest(&backend, "warehouse", &manifest_10, &[(&d1, 0, 1, 10, 1)]).await;
    seed_test_manifest_list(&backend, "warehouse", &list_10, &[&manifest_10], 1, 10).await;
    let root_overwrite = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null}],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 10,
                        "sequence-number": 1,
                        "timestamp-ms": 1000,
                        "manifest-list": list_10,
                        "summary": {"operation": "overwrite"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 10, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("empty-table mutating overwrite should succeed");
    assert_eq!(root_overwrite.metadata["current-snapshot-id"], 10);

    // Populated 0-change "overwrite" (inherited manifest S11 + status=0 rewritten manifest S12).
    let list_11 = format!("{location}/metadata/snap-11.avro");
    seed_test_manifest_list(&backend, "warehouse", &list_11, &[&manifest_10], 1, 10).await;
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 10}],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 11,
                        "parent-snapshot-id": 10,
                        "sequence-number": 2,
                        "timestamp-ms": 2000,
                        "manifest-list": list_11,
                        "summary": {"operation": "overwrite"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 11, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("populated 0-change overwrite inheriting manifest should succeed");

    let manifest_12 = format!("{location}/metadata/manifest-12.avro");
    let bytes_12 = test_manifest_avro_bytes(&[(&d1, 0, 0, 10, 1)]);
    backend
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &manifest_12), bytes_12.clone())
        .await;
    let list_12 = format!("{location}/metadata/snap-12.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &list_12),
            manifest_list_avro_entries_with_min_sequences(&[(&manifest_12, bytes_12.len(), 0, 0, 3, 1, 12)]),
        )
        .await;
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 11}],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 12,
                        "parent-snapshot-id": 11,
                        "sequence-number": 3,
                        "timestamp-ms": 3000,
                        "manifest-list": list_12,
                        "summary": {"operation": "overwrite"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 12, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("populated 0-change overwrite with status=0 manifest should succeed");

    // Staging a parentless snapshot leaves the current branch head in place.
    let staged_file = format!("{location}/data/staged-13.parquet");
    let list_13 = format!("{location}/metadata/snap-13.avro");
    seed_test_snapshot_manifest(&backend, "warehouse", &list_13, 13, 4, &[(&staged_file, 0, 1, 13, 4)]).await;
    let wap_commit = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "updates": [{
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 13,
                    "sequence-number": 4,
                    "timestamp-ms": 4000,
                    "manifest-list": list_13,
                    "summary": {"operation": "overwrite"}
                }
            }]
        }))
        .unwrap(),
    )
    .await
    .expect("staging a root snapshot should preserve main");
    assert_eq!(wap_commit.metadata["current-snapshot-id"], 12);
    assert_eq!(wap_commit.metadata["refs"]["main"]["snapshot-id"], 12);

    // Atomic REPLACE TABLE: stale assert-ref-snapshot-id fails with 409; matching requirement succeeds with 200.
    let replacement_file = format!("{location}/data/replacement-14.parquet");
    let list_14 = format!("{location}/metadata/snap-14.avro");
    seed_test_snapshot_manifest(&backend, "warehouse", &list_14, 14, 5, &[(&replacement_file, 0, 1, 14, 5)]).await;
    let before_replace = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    for stale_ref in [serde_json::Value::Null, serde_json::Value::from(10)] {
        let error = commit_table_response(
            &store,
            &trusted_table_commit_backend(&backend),
            "warehouse",
            &namespace,
            "events",
            serde_json::from_value(serde_json::json!({
                "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": stale_ref}],
                "updates": [
                    {"action": "remove-snapshot-ref", "ref-name": "main"},
                    {
                        "action": "add-snapshot",
                        "snapshot": {
                            "snapshot-id": 14,
                            "sequence-number": 5,
                            "timestamp-ms": 5000,
                            "manifest-list": list_14,
                            "summary": {"operation": "overwrite"}
                        }
                    },
                    {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 14, "type": "branch"}
                ]
            }))
            .unwrap(),
        )
        .await
        .expect_err("stale assert-ref-snapshot-id on REPLACE TABLE must conflict");
        assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_COMMIT_FAILED.into()));
        assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    }
    let unchanged = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    assert_eq!(unchanged.metadata_location, before_replace.metadata_location);

    let replaced = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 12}],
            "updates": [
                {"action": "remove-snapshot-ref", "ref-name": "main"},
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 14,
                        "sequence-number": 5,
                        "timestamp-ms": 5000,
                        "manifest-list": list_14,
                        "summary": {"operation": "overwrite"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 14, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("atomic REPLACE TABLE with matching assert-ref-snapshot-id should succeed");
    assert_eq!(replaced.metadata["current-snapshot-id"], 14);
    assert_eq!(replaced.metadata["refs"]["main"]["snapshot-id"], 14);
    let after_replace = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    let replaced_live = load_snapshot_live_files(&backend, "warehouse", &after_replace, &replaced.metadata, Some(14))
        .await
        .unwrap();
    assert_eq!(replaced_live.live_file_count(), 1);
    assert!(replaced_live.data_files.contains_key(&replacement_file));

    // 3. Iceberg v1 empty inline "manifests": [].
    create_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        serde_json::from_value(serde_json::json!({
            "name": "legacy_v1",
            "properties": {"format-version": "1"},
            "schema": {"type": "struct", "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]}
        }))
        .unwrap(),
        true,
    )
    .await
    .expect("v1 table should create");
    let v1_commit = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "legacy_v1",
        serde_json::from_value(serde_json::json!({
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 10,
                        "timestamp-ms": 1000,
                        "manifests": [],
                        "summary": {"operation": "delete"}
                    }
                },
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 10, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("Iceberg v1 empty inline manifests array should commit");
    assert_eq!(v1_commit.metadata["current-snapshot-id"], 10);
}

#[tokio::test]
async fn merge_append_prunes_obsolete_delete_files_and_rejects_active_delete_pruning() {
    use crate::table_catalog::test_support::manifest_list_avro_entries_with_min_sequences;

    let store = TestTableCatalogStore::default();
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
    let created = create_standard_events_table(&store, &backend, &namespace).await;
    let location = created.metadata["location"].as_str().unwrap();

    // S10 (seq=1): append D1 (seq=1).
    let d1 = format!("{location}/data/d1.parquet");
    let m10 = format!("{location}/metadata/m10.avro");
    let l10 = format!("{location}/metadata/snap-10.avro");
    seed_test_manifest(&backend, "warehouse", &m10, &[(&d1, 0, 1, 10, 1)]).await;
    seed_test_manifest_list(&backend, "warehouse", &l10, &[&m10], 1, 10).await;
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 10, "sequence-number": 1, "timestamp-ms": 1000,
                    "manifest-list": l10, "summary": {"operation": "append"}
                }},
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 10, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .unwrap();
    let m10_len = backend
        .state
        .lock()
        .await
        .objects
        .get(&("warehouse".to_string(), test_snapshot_object_key("warehouse", &m10)))
        .unwrap()
        .data
        .len();

    // S11 (seq=2): MoR delete adding Del1 (seq=2), inheriting D1.
    let del1 = format!("{location}/delete/del1.parquet");
    let m11_del = format!("{location}/metadata/m11-del.avro");
    let m11_del_bytes = test_manifest_avro_bytes(&[(&del1, 1, 1, 11, 2)]);
    backend
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &m11_del), m11_del_bytes.clone())
        .await;
    seed_test_manifest_data_files(&backend, "warehouse", &[(&del1, 1, 1, 11, 2)]).await;
    let l11 = format!("{location}/metadata/snap-11.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &l11),
            manifest_list_avro_entries_with_min_sequences(&[
                (&m10, m10_len, 0, 0, 1, 1, 10),
                (&m11_del, m11_del_bytes.len(), 0, 1, 2, 2, 11),
            ]),
        )
        .await;
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 11, "parent-snapshot-id": 10, "sequence-number": 2, "timestamp-ms": 2000,
                    "manifest-list": l11, "summary": {"operation": "delete"}
                }},
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 11, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .unwrap();

    // S12 (seq=3): delete D1 via status=2 while inheriting Del1 (seq=2).
    let m12_data = format!("{location}/metadata/m12-data.avro");
    let m12_data_bytes = test_manifest_avro_bytes(&[(&d1, 0, 2, 12, 1)]);
    backend
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &m12_data), m12_data_bytes.clone())
        .await;
    let l12 = format!("{location}/metadata/snap-12.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &l12),
            manifest_list_avro_entries_with_min_sequences(&[
                (&m12_data, m12_data_bytes.len(), 0, 0, 3, 1, 12),
                (&m11_del, m11_del_bytes.len(), 0, 1, 2, 2, 11),
            ]),
        )
        .await;
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 12, "parent-snapshot-id": 11, "sequence-number": 3, "timestamp-ms": 3000,
                    "manifest-list": l12, "summary": {"operation": "delete"}
                }},
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 12, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .unwrap();

    // S13 (seq=4): append D2 (seq=4), dropping pure-DELETED m12_data and inheriting Del1 (seq=2).
    let d2 = format!("{location}/data/d2.parquet");
    let m13_data = format!("{location}/metadata/m13-data.avro");
    let m13_data_bytes = test_manifest_avro_bytes(&[(&d2, 0, 1, 13, 4)]);
    backend
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &m13_data), m13_data_bytes.clone())
        .await;
    seed_test_manifest_data_files(&backend, "warehouse", &[(&d2, 0, 1, 13, 4)]).await;
    let l13 = format!("{location}/metadata/snap-13.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &l13),
            manifest_list_avro_entries_with_min_sequences(&[
                (&m13_data, m13_data_bytes.len(), 0, 0, 4, 4, 13),
                (&m11_del, m11_del_bytes.len(), 0, 1, 2, 2, 11),
            ]),
        )
        .await;
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 13, "parent-snapshot-id": 12, "sequence-number": 4, "timestamp-ms": 4000,
                    "manifest-list": l13, "summary": {"operation": "append"}
                }},
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 13, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("append dropping pure-DELETED parent manifest should commit");

    // S14 (seq=5): add active delete file Del2 (seq=5 >= min_data_seq=4).
    let del2 = format!("{location}/delete/del2.parquet");
    let m14_del = format!("{location}/metadata/m14-del.avro");
    let m14_del_bytes = test_manifest_avro_bytes(&[(&del2, 1, 1, 14, 5)]);
    backend
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &m14_del), m14_del_bytes.clone())
        .await;
    seed_test_manifest_data_files(&backend, "warehouse", &[(&del2, 1, 1, 14, 5)]).await;
    let l14 = format!("{location}/metadata/snap-14.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &l14),
            manifest_list_avro_entries_with_min_sequences(&[
                (&m13_data, m13_data_bytes.len(), 0, 0, 4, 4, 13),
                (&m11_del, m11_del_bytes.len(), 0, 1, 2, 2, 11),
                (&m14_del, m14_del_bytes.len(), 0, 1, 5, 5, 14),
            ]),
        )
        .await;
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 14, "parent-snapshot-id": 13, "sequence-number": 5, "timestamp-ms": 5000,
                    "manifest-list": l14, "summary": {"operation": "delete"}
                }},
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 14, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .unwrap();
    let before_15 = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();

    // Negative: pruning active Del2 (seq=5 >= min_data_seq=4) must fail with 400.
    let d3 = format!("{location}/data/d3.parquet");
    let m15_new_data = format!("{location}/metadata/m15-data.avro");
    let m15_new_data_bytes = test_manifest_avro_bytes(&[(&d3, 0, 1, 15, 6)]);
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &m15_new_data),
            m15_new_data_bytes.clone(),
        )
        .await;
    seed_test_manifest_data_files(&backend, "warehouse", &[(&d3, 0, 1, 15, 6)]).await;

    let m15_bad_del = format!("{location}/metadata/m15-bad-del.avro");
    let m15_bad_del_bytes = test_manifest_avro_bytes(&[(&del1, 1, 0, 11, 2), (&del2, 1, 2, 15, 5)]);
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &m15_bad_del),
            m15_bad_del_bytes.clone(),
        )
        .await;
    let l15_bad = format!("{location}/metadata/snap-15-bad.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &l15_bad),
            manifest_list_avro_entries_with_min_sequences(&[
                (&m13_data, m13_data_bytes.len(), 0, 0, 4, 4, 13),
                (&m15_new_data, m15_new_data_bytes.len(), 0, 0, 6, 6, 15),
                (&m15_bad_del, m15_bad_del_bytes.len(), 0, 1, 6, 2, 15),
            ]),
        )
        .await;
    let bad_error = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 15, "parent-snapshot-id": 14, "sequence-number": 6, "timestamp-ms": 6000,
                    "manifest-list": l15_bad, "summary": {"operation": "append"}
                }},
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 15, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect_err("append must reject deleting an active delete file");
    assert_eq!(bad_error.code(), &S3ErrorCode::InvalidRequest);
    assert_eq!(bad_error.message(), Some("append snapshot cannot delete active delete files"));
    assert_eq!(
        store
            .load_table("warehouse", "analytics", "events")
            .await
            .unwrap()
            .unwrap()
            .metadata_location,
        before_15.metadata_location
    );

    // Boundary negative: del_seq == min_data_seq (Del_eq at seq=1 when min_data_seq == 1).
    let store_eq = TestTableCatalogStore::default();
    let backend_eq = TestTableCatalogObjectBackend::content_addressed();
    let created_eq = create_standard_events_table(&store_eq, &backend_eq, &namespace).await;
    let loc_eq = created_eq.metadata["location"].as_str().unwrap();
    let d_eq = format!("{loc_eq}/data/d-eq.parquet");
    let del_eq = format!("{loc_eq}/delete/del-eq.parquet");
    let m_eq_data = format!("{loc_eq}/metadata/m-eq-data.avro");
    let m_eq_del = format!("{loc_eq}/metadata/m-eq-del.avro");
    let m_eq_data_bytes = test_manifest_avro_bytes(&[(&d_eq, 0, 1, 10, 1)]);
    let m_eq_del_bytes = test_manifest_avro_bytes(&[(&del_eq, 1, 1, 10, 1)]);
    backend_eq
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &m_eq_data), m_eq_data_bytes.clone())
        .await;
    backend_eq
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &m_eq_del), m_eq_del_bytes.clone())
        .await;
    seed_test_manifest_data_files(&backend_eq, "warehouse", &[(&d_eq, 0, 1, 10, 1), (&del_eq, 1, 1, 10, 1)]).await;
    let l_eq_10 = format!("{loc_eq}/metadata/snap-10.avro");
    backend_eq
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &l_eq_10),
            manifest_list_avro_entries_with_min_sequences(&[
                (&m_eq_data, m_eq_data_bytes.len(), 0, 0, 1, 1, 10),
                (&m_eq_del, m_eq_del_bytes.len(), 0, 1, 1, 1, 10),
            ]),
        )
        .await;
    commit_table_response(
        &store_eq,
        &trusted_table_commit_backend(&backend_eq),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 10, "sequence-number": 1, "timestamp-ms": 1000,
                    "manifest-list": l_eq_10, "summary": {"operation": "overwrite"}
                }},
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 10, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .unwrap();
    let m_eq_prune = format!("{loc_eq}/metadata/m-eq-prune.avro");
    let m_eq_prune_bytes = test_manifest_avro_bytes(&[(&del_eq, 1, 2, 11, 1)]);
    backend_eq
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &m_eq_prune), m_eq_prune_bytes.clone())
        .await;
    let l_eq_11 = format!("{loc_eq}/metadata/snap-11.avro");
    backend_eq
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &l_eq_11),
            manifest_list_avro_entries_with_min_sequences(&[
                (&m_eq_data, m_eq_data_bytes.len(), 0, 0, 1, 1, 10),
                (&m_eq_prune, m_eq_prune_bytes.len(), 0, 1, 2, 1, 11),
            ]),
        )
        .await;
    let eq_err = commit_table_response(
        &store_eq,
        &trusted_table_commit_backend(&backend_eq),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 11, "parent-snapshot-id": 10, "sequence-number": 2, "timestamp-ms": 2000,
                    "manifest-list": l_eq_11, "summary": {"operation": "append"}
                }},
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 11, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect_err("append must reject deleting a delete file with del_seq == min_data_seq");
    assert_eq!(eq_err.code(), &S3ErrorCode::InvalidRequest);
    assert_eq!(eq_err.message(), Some("append snapshot cannot delete active delete files"));

    // Positive MergeAppend: pruning obsolete Del1 (seq=2 < min_data_seq=4) while preserving D2 and active Del2 succeeds.
    let m15_ok_del = format!("{location}/metadata/m15-ok-del.avro");
    let m15_ok_del_bytes = test_manifest_avro_bytes(&[(&del1, 1, 2, 15, 2), (&del2, 1, 0, 14, 5)]);
    backend
        .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &m15_ok_del), m15_ok_del_bytes.clone())
        .await;
    let l15_ok = format!("{location}/metadata/snap-15-ok.avro");
    backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", &l15_ok),
            manifest_list_avro_entries_with_min_sequences(&[
                (&m13_data, m13_data_bytes.len(), 0, 0, 4, 4, 13),
                (&m15_new_data, m15_new_data_bytes.len(), 0, 0, 6, 6, 15),
                (&m15_ok_del, m15_ok_del_bytes.len(), 0, 1, 6, 2, 15),
            ]),
        )
        .await;
    let ok_commit = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 15, "parent-snapshot-id": 14, "sequence-number": 6, "timestamp-ms": 6000,
                    "manifest-list": l15_ok, "summary": {"operation": "append"}
                }},
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 15, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect("MergeAppend pruning obsolete delete file (seq < min_data_seq) should succeed");
    assert_eq!(ok_commit.metadata["current-snapshot-id"], 15);
    let after_15 = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    let live_15 = load_snapshot_live_files(&backend, "warehouse", &after_15, &ok_commit.metadata, Some(15))
        .await
        .unwrap();
    assert_eq!(live_15.data_files.len(), 2);
    assert_eq!(live_15.delete_files.len(), 1);
    assert!(live_15.delete_files.contains_key(&del2));
    assert!(!live_15.delete_files.contains_key(&del1));
}

#[tokio::test]
async fn snapshot_commit_rejects_silent_truncation_tampered_existing_and_disguised_operations() {
    use crate::table_catalog::test_support::manifest_list_avro_entries_with_min_sequences;

    let store = TestTableCatalogStore::default();
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
    let created = create_standard_events_table(&store, &backend, &namespace).await;
    let location = created.metadata["location"].as_str().unwrap();

    // Seed parent snapshot 10 with two live data files D1 and D2.
    let d1 = format!("{location}/data/part-1.parquet");
    let d2 = format!("{location}/data/part-2.parquet");
    let d3 = format!("{location}/data/part-3.parquet");
    let forged = format!("{location}/data/forged.parquet");
    let del_file = format!("{location}/delete/del-3.parquet");
    for path in [&d3, &forged, &del_file] {
        backend
            .put_bytes("warehouse", &test_snapshot_object_key("warehouse", path), b"data".to_vec())
            .await;
    }
    let m10_a = format!("{location}/metadata/m10-a.avro");
    let m10_b = format!("{location}/metadata/m10-b.avro");
    seed_test_manifest(&backend, "warehouse", &m10_a, &[(&d1, 0, 1, 10, 1)]).await;
    seed_test_manifest(&backend, "warehouse", &m10_b, &[(&d2, 0, 1, 10, 1)]).await;
    let l10 = format!("{location}/metadata/snap-10.avro");
    seed_test_manifest_list(&backend, "warehouse", &l10, &[&m10_a, &m10_b], 1, 10).await;
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 10, "sequence-number": 1, "timestamp-ms": 1000,
                    "manifest-list": l10, "summary": {"operation": "append"}
                }},
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 10, "type": "branch"}
            ]
        }))
        .unwrap(),
    )
    .await
    .unwrap();
    let baseline = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    let m10_a_len = backend
        .state
        .lock()
        .await
        .objects
        .get(&("warehouse".to_string(), test_snapshot_object_key("warehouse", &m10_a)))
        .unwrap()
        .data
        .len();
    let m10_b_len = backend
        .state
        .lock()
        .await
        .objects
        .get(&("warehouse".to_string(), test_snapshot_object_key("warehouse", &m10_b)))
        .unwrap()
        .data
        .len();

    let put_manifest = |name: &str, bytes: Vec<u8>| {
        let path = format!("{location}/metadata/{name}.avro");
        let len = bytes.len();
        let backend = backend.clone();
        async move {
            backend
                .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &path), bytes)
                .await;
            (path, len)
        }
    };
    let put_list = |name: &str, entries: &[(&str, usize, i32, i32, i64, i64, i64)]| {
        let path = format!("{location}/metadata/{name}.avro");
        let bytes = manifest_list_avro_entries_with_min_sequences(entries);
        let backend = backend.clone();
        async move {
            backend
                .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &path), bytes)
                .await;
            path
        }
    };

    let empty_list = put_list("snap-empty", &[]).await;
    let partial_existing_list = put_list("snap-partial-existing", &[(&m10_a, m10_a_len, 0, 0, 1, 1, 10)]).await;
    let (m_add_d3, m_add_d3_len) = put_manifest("m-add-d3", test_manifest_avro_bytes(&[(&d3, 0, 1, 11, 2)])).await;
    let (m_add_del, m_add_del_len) = put_manifest("m-add-del", test_manifest_avro_bytes(&[(&del_file, 1, 1, 11, 2)])).await;
    let partial_append_list = put_list(
        "snap-partial-append",
        &[(&m10_a, m10_a_len, 0, 0, 1, 1, 10), (&m_add_d3, m_add_d3_len, 0, 0, 2, 2, 11)],
    )
    .await;
    let add_only_full_list = put_list(
        "snap-add-only-full",
        &[
            (&m10_a, m10_a_len, 0, 0, 1, 1, 10),
            (&m10_b, m10_b_len, 0, 0, 1, 1, 10),
            (&m_add_d3, m_add_d3_len, 0, 0, 2, 2, 11),
        ],
    )
    .await;
    let add_only_root_list = put_list("snap-add-only-root", &[(&m_add_d3, m_add_d3_len, 0, 0, 2, 2, 11)]).await;
    let add_del_root_list = put_list("snap-add-del-root", &[(&m_add_del, m_add_del_len, 0, 1, 2, 2, 11)]).await;
    let mixed_root_list = put_list(
        "snap-mixed-root",
        &[
            (&m_add_d3, m_add_d3_len, 0, 0, 2, 2, 11),
            (&m_add_del, m_add_del_len, 0, 1, 2, 2, 11),
        ],
    )
    .await;

    let (m_forged_existing, m_forged_existing_len) =
        put_manifest("m-forged-existing", test_manifest_avro_bytes(&[(&forged, 0, 0, 10, 1)])).await;
    let forged_noop_list = put_list(
        "snap-forged-noop",
        &[
            (&m10_a, m10_a_len, 0, 0, 1, 1, 10),
            (&m_forged_existing, m_forged_existing_len, 0, 0, 2, 1, 11),
        ],
    )
    .await;
    let forged_root_list = put_list("snap-forged-root", &[(&m_forged_existing, m_forged_existing_len, 0, 0, 2, 1, 11)]).await;
    let forged_root_mutating_list = put_list(
        "snap-forged-root-mut",
        &[
            (&m_forged_existing, m_forged_existing_len, 0, 0, 2, 1, 11),
            (&m_add_d3, m_add_d3_len, 0, 0, 2, 2, 11),
        ],
    )
    .await;

    let tampered_bytes = manifest_rewrite_metadata_bytes(test_manifest_avro_bytes(&[(&d1, 0, 0, 10, 1)]), "record_count");
    let (m_tampered_d1, m_tampered_d1_len) = put_manifest("m-tampered-d1", tampered_bytes).await;
    let tampered_noop_list = put_list(
        "snap-tampered-noop",
        &[
            (&m_tampered_d1, m_tampered_d1_len, 0, 0, 2, 1, 11),
            (&m10_b, m10_b_len, 0, 0, 1, 1, 10),
        ],
    )
    .await;
    let tampered_append_list = put_list(
        "snap-tampered-append",
        &[
            (&m_tampered_d1, m_tampered_d1_len, 0, 0, 2, 1, 11),
            (&m10_b, m10_b_len, 0, 0, 1, 1, 10),
            (&m_add_d3, m_add_d3_len, 0, 0, 2, 2, 11),
        ],
    )
    .await;

    let (m_del_d2, m_del_d2_len) = put_manifest("m-del-d2", test_manifest_avro_bytes(&[(&d2, 0, 2, 11, 1)])).await;
    let tampered_mutating_delete_list = put_list(
        "snap-tampered-mut-del",
        &[
            (&m_tampered_d1, m_tampered_d1_len, 0, 0, 2, 1, 11),
            (&m_del_d2, m_del_d2_len, 0, 0, 2, 1, 11),
        ],
    )
    .await;
    let tampered_mutating_overwrite_list = put_list(
        "snap-tampered-mut-ow",
        &[
            (&m_tampered_d1, m_tampered_d1_len, 0, 0, 2, 1, 11),
            (&m_add_d3, m_add_d3_len, 0, 0, 2, 2, 11),
        ],
    )
    .await;

    let (m_forged_del_data, m_forged_del_data_len) =
        put_manifest("m-forged-del-data", test_manifest_avro_bytes(&[(&d1, 0, 2, 11, 1)])).await;
    let forged_del_data_list =
        put_list("snap-forged-del-data", &[(&m_forged_del_data, m_forged_del_data_len, 0, 0, 2, 1, 11)]).await;
    let (m_forged_del_delete, m_forged_del_delete_len) =
        put_manifest("m-forged-del-delete", test_manifest_avro_bytes(&[(&del_file, 1, 2, 11, 1)])).await;
    let forged_del_delete_list = put_list(
        "snap-forged-del-delete",
        &[(&m_forged_del_delete, m_forged_del_delete_len, 0, 1, 2, 1, 11)],
    )
    .await;

    // Content-confusion: deleting live DataFile d1 using PositionDelete content=1 status=2.
    let (m_wrong_content_del, m_wrong_content_del_len) =
        put_manifest("m-wrong-content-del", test_manifest_avro_bytes(&[(&d1, 1, 2, 11, 1)])).await;
    let wrong_content_list = put_list(
        "snap-wrong-content",
        &[
            (&m_wrong_content_del, m_wrong_content_del_len, 0, 1, 2, 1, 11),
            (&m10_b, m10_b_len, 0, 0, 1, 1, 10),
        ],
    )
    .await;

    let cases = &[
        (
            "root-delete-adds-data-and-delete-files",
            None,
            "delete",
            &mixed_root_list,
            StatusCode::BAD_REQUEST,
            "delete snapshot cannot add data files",
        ),
        (
            "delete-omits-untouched-data-file",
            Some(10),
            "delete",
            &forged_del_data_list,
            StatusCode::BAD_REQUEST,
            "snapshot must retain or explicitly delete each live file in the parent snapshot",
        ),
        (
            "overwrite-omits-untouched-data-file",
            Some(10),
            "overwrite",
            &partial_append_list,
            StatusCode::BAD_REQUEST,
            "snapshot must retain or explicitly delete each live file in the parent snapshot",
        ),
        (
            "replace-omits-untouched-data-file",
            Some(10),
            "replace",
            &forged_del_data_list,
            StatusCode::BAD_REQUEST,
            "snapshot must retain or explicitly delete each live file in the parent snapshot",
        ),
        // Silent truncation via empty or partial manifest-list on populated delete, overwrite, append.
        (
            "delete-empty-truncation",
            Some(10),
            "delete",
            &empty_list,
            StatusCode::BAD_REQUEST,
            "no-op snapshot must preserve the parent snapshot's live files",
        ),
        (
            "delete-partial-truncation",
            Some(10),
            "delete",
            &partial_existing_list,
            StatusCode::BAD_REQUEST,
            "no-op snapshot must preserve the parent snapshot's live files",
        ),
        (
            "overwrite-empty-truncation",
            Some(10),
            "overwrite",
            &empty_list,
            StatusCode::BAD_REQUEST,
            "no-op snapshot must preserve the parent snapshot's live files",
        ),
        (
            "overwrite-partial-truncation",
            Some(10),
            "overwrite",
            &partial_existing_list,
            StatusCode::BAD_REQUEST,
            "no-op snapshot must preserve the parent snapshot's live files",
        ),
        (
            "append-empty-truncation",
            Some(10),
            "append",
            &empty_list,
            StatusCode::BAD_REQUEST,
            "append snapshot must preserve the parent snapshot's live files",
        ),
        (
            "append-partial-truncation",
            Some(10),
            "append",
            &partial_append_list,
            StatusCode::BAD_REQUEST,
            "append snapshot must preserve the parent snapshot's live files",
        ),
        // Forged / tampered status=0 (EXISTING) across 0-change & mutating delete, overwrite, append, and parent=None.
        (
            "delete-noop-forged-existing",
            Some(10),
            "delete",
            &forged_noop_list,
            StatusCode::BAD_REQUEST,
            "no-op snapshot must preserve the parent snapshot's live files",
        ),
        (
            "delete-noop-tampered-existing",
            Some(10),
            "delete",
            &tampered_noop_list,
            StatusCode::BAD_REQUEST,
            "no-op snapshot must preserve the parent snapshot's live files",
        ),
        (
            "delete-mutating-tampered-existing",
            Some(10),
            "delete",
            &tampered_mutating_delete_list,
            StatusCode::BAD_REQUEST,
            "existing manifest entry must match a live file in the parent snapshot",
        ),
        (
            "overwrite-noop-forged-existing",
            Some(10),
            "overwrite",
            &forged_noop_list,
            StatusCode::BAD_REQUEST,
            "no-op snapshot must preserve the parent snapshot's live files",
        ),
        (
            "overwrite-mutating-tampered-existing",
            Some(10),
            "overwrite",
            &tampered_mutating_overwrite_list,
            StatusCode::BAD_REQUEST,
            "existing manifest entry must match a live file in the parent snapshot",
        ),
        (
            "append-tampered-existing",
            Some(10),
            "append",
            &tampered_append_list,
            StatusCode::BAD_REQUEST,
            "append snapshot must preserve the parent snapshot's live files",
        ),
        (
            "root-delete-forged-existing",
            None,
            "delete",
            &forged_root_list,
            StatusCode::BAD_REQUEST,
            "no-op snapshot must preserve the parent snapshot's live files",
        ),
        (
            "root-overwrite-noop-forged-existing",
            None,
            "overwrite",
            &forged_root_list,
            StatusCode::BAD_REQUEST,
            "no-op snapshot must preserve the parent snapshot's live files",
        ),
        (
            "root-overwrite-mutating-forged-existing",
            None,
            "overwrite",
            &forged_root_mutating_list,
            StatusCode::BAD_REQUEST,
            "existing manifest entry must match a live file in the parent snapshot",
        ),
        (
            "root-replace-forged-existing",
            None,
            "replace",
            &forged_root_list,
            StatusCode::BAD_REQUEST,
            "manifest rewrite must preserve the parent snapshot's live files",
        ),
        (
            "root-append-forged-existing",
            None,
            "append",
            &forged_root_list,
            StatusCode::BAD_REQUEST,
            "append snapshot must preserve the parent snapshot's live files",
        ),
        // Forged status=2 (DELETED) on parent=None -> 409 Conflict.
        (
            "root-delete-forged-deleted",
            None,
            "delete",
            &forged_del_data_list,
            StatusCode::CONFLICT,
            "commit requirement failed: deleted file is not in the parent snapshot",
        ),
        (
            "root-overwrite-forged-deleted",
            None,
            "overwrite",
            &forged_del_data_list,
            StatusCode::CONFLICT,
            "commit requirement failed: deleted file is not in the parent snapshot",
        ),
        (
            "root-replace-forged-deleted",
            None,
            "replace",
            &forged_del_data_list,
            StatusCode::CONFLICT,
            "commit requirement failed: deleted file is not in the parent snapshot",
        ),
        (
            "root-append-forged-deleted-delete-file",
            None,
            "append",
            &forged_del_delete_list,
            StatusCode::CONFLICT,
            "commit requirement failed: deleted file is not in the parent snapshot",
        ),
        // Add-only data/delete commits disguised as "delete" or "replace".
        (
            "populated-add-only-disguised-as-delete",
            Some(10),
            "delete",
            &add_only_full_list,
            StatusCode::BAD_REQUEST,
            "delete snapshot cannot add data files",
        ),
        (
            "root-add-only-disguised-as-delete",
            None,
            "delete",
            &add_only_root_list,
            StatusCode::BAD_REQUEST,
            "delete snapshot cannot add data files",
        ),
        (
            "populated-add-only-disguised-as-replace",
            Some(10),
            "replace",
            &add_only_full_list,
            StatusCode::BAD_REQUEST,
            "replace snapshot operation requires deleted files",
        ),
        (
            "root-add-only-data-disguised-as-replace",
            None,
            "replace",
            &add_only_root_list,
            StatusCode::BAD_REQUEST,
            "replace snapshot operation requires deleted files",
        ),
        (
            "root-add-only-delete-disguised-as-replace",
            None,
            "replace",
            &add_del_root_list,
            StatusCode::BAD_REQUEST,
            "replace snapshot operation requires deleted files",
        ),
        // Content-kind confusion on status=2.
        (
            "append-delete-content-confusion",
            Some(10),
            "append",
            &wrong_content_list,
            StatusCode::BAD_REQUEST,
            "deleted manifest entry content must match the parent snapshot",
        ),
        (
            "delete-content-confusion",
            Some(10),
            "delete",
            &wrong_content_list,
            StatusCode::BAD_REQUEST,
            "deleted manifest entry content must match the parent snapshot",
        ),
    ];

    for (label, parent_id, operation, list_path, expected_status, expected_message) in cases {
        // A root snapshot can be published to a new branch for manifest validation.
        let ref_name = if parent_id.is_none() { "new-branch" } else { "main" };
        let mut snapshot = serde_json::json!({
            "snapshot-id": 11,
            "sequence-number": 2,
            "timestamp-ms": 2000,
            "manifest-list": list_path,
            "summary": {"operation": operation}
        });
        if let Some(parent_id) = parent_id {
            snapshot["parent-snapshot-id"] = serde_json::Value::from(*parent_id);
        }
        let Err(error) = commit_table_response(
            &store,
            &trusted_table_commit_backend(&backend),
            "warehouse",
            &namespace,
            "events",
            serde_json::from_value(serde_json::json!({
                "updates": [
                    {"action": "add-snapshot", "snapshot": snapshot},
                    {"action": "set-snapshot-ref", "ref-name": ref_name, "snapshot-id": 11, "type": "branch"}
                ]
            }))
            .unwrap(),
        )
        .await
        else {
            panic!("[{label}] invalid snapshot commit must fail");
        };
        if *expected_status == StatusCode::CONFLICT {
            assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_COMMIT_FAILED.into()), "[{label}]");
            assert_eq!(error.status_code(), Some(StatusCode::CONFLICT), "[{label}]");
        } else {
            assert_eq!(error.code(), &S3ErrorCode::InvalidRequest, "[{label}]");
        }
        assert_eq!(error.message(), Some(*expected_message), "[{label}]");
        let after = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
        assert_eq!(after.metadata_location, baseline.metadata_location, "[{label}]");
        assert_eq!(after.version_token, baseline.version_token, "[{label}]");
        assert_eq!(after.generation, baseline.generation, "[{label}]");
    }

    // Intermediate snapshot marking the same file as both existing (status=0) and deleted (status=2) must fail with 400.
    let both_existing_and_deleted = put_list(
        "snap-existing-and-deleted",
        &[
            (&m10_a, m10_a_len, 0, 0, 1, 1, 10),
            (&m10_b, m10_b_len, 0, 0, 1, 1, 10),
            (&m_forged_del_data, m_forged_del_data_len, 0, 0, 2, 1, 11),
        ],
    )
    .await;
    let final_list = put_list("snap-12-valid", &[(&m10_b, m10_b_len, 0, 0, 1, 1, 10)]).await;
    let overlap_error = commit_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        "warehouse",
        &namespace,
        "events",
        serde_json::from_value(serde_json::json!({
            "updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 11, "parent-snapshot-id": 10, "sequence-number": 2,
                    "timestamp-ms": 2000, "manifest-list": both_existing_and_deleted,
                    "summary": {"operation": "delete"}
                }},
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 12, "parent-snapshot-id": 11, "sequence-number": 3,
                    "timestamp-ms": 3000, "manifest-list": final_list,
                    "summary": {"operation": "delete"}
                }},
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 12, "type": "branch"},
                {"action": "remove-snapshots", "snapshot-ids": [11]}
            ]
        }))
        .unwrap(),
    )
    .await
    .expect_err("intermediate snapshot marking file both existing and deleted must fail");
    assert_eq!(overlap_error.code(), &S3ErrorCode::InvalidRequest);
    assert_eq!(
        overlap_error.message(),
        Some("snapshot cannot mark the same file as existing and deleted")
    );
    let after = store.load_table("warehouse", "analytics", "events").await.unwrap().unwrap();
    assert_eq!(after.metadata_location, baseline.metadata_location);
}

#[tokio::test]
async fn statistics_updates_reject_unpublished_objects_before_pointer_update() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::default();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let data_file = format!("{table_location}/data/part-10.parquet");
    seed_test_snapshot_manifest(&metadata_backend, "warehouse", &manifest_list, 10, 1, &[(&data_file, 0, 1, 10, 1)]).await;
    let append_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": manifest_list,
                    "summary": {"operation": "append"}
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            }
        ]
    }))
    .expect("append request should parse");
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        append_request,
    )
    .await
    .expect("append commit should succeed");
    let committed = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let outside_statistics_file = "s3://warehouse/tables/other-table/metadata/stats-10.puffin";
    metadata_backend
        .put_bytes(
            "warehouse",
            &test_snapshot_object_key("warehouse", outside_statistics_file),
            b"outside-stats".to_vec(),
        )
        .await;

    for (commit_id, statistics_file) in [
        (
            "55555555-5555-4555-8555-555555555551",
            format!("{table_location}/metadata/missing-stats-10.puffin"),
        ),
        ("55555555-5555-4555-8555-555555555552", outside_statistics_file.to_string()),
    ] {
        let request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
            "commit-id": commit_id,
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 10}],
            "updates": [{
                "action": "set-statistics",
                "statistics": {
                    "snapshot-id": 10,
                    "statistics-path": statistics_file,
                    "file-size-in-bytes": 5,
                    "file-footer-size-in-bytes": 0,
                    "blob-metadata": []
                }
            }]
        }))
        .expect("statistics request should parse");

        let error = commit_table_response(
            &store,
            &trusted_table_commit_backend(&metadata_backend),
            "warehouse",
            &namespace,
            "events",
            request,
        )
        .await
        .expect_err("unpublished statistics object should fail before pointer update");

        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        let unchanged = store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("table lookup should succeed")
            .expect("table should still exist");
        assert_eq!(unchanged.metadata_location, committed.metadata_location);
        assert_eq!(unchanged.version_token, committed.version_token);
        assert_eq!(unchanged.generation, committed.generation);
    }
}

#[tokio::test]
async fn bodyless_ref_delete_uses_default_request_options() {
    let request: DeleteTableRefRequest = read_json_body_or_default(Body::empty())
        .await
        .expect("bodyless ref delete should use default request options");

    assert!(request.expected_snapshot_id.is_none());
    assert!(!request.force);
    assert!(request.commit_id.is_none());
    assert!(request.idempotency_key.is_none());
    assert!(request.writer.is_none());
}

#[test]
fn unknown_commit_requirements_and_updates_are_bad_requests() {
    let unknown_requirement = vec![serde_json::json!({"type": "unknown-requirement"})];
    let nonstandard_table_requirement = vec![serde_json::json!({"type": "assert-current-snapshot-id", "snapshot-id": 10})];
    let unknown_update = vec![serde_json::json!({"action": "unknown-update"})];
    let table_requirement_error = validate_table_commit_requirements(&serde_json::json!({}), &unknown_requirement)
        .expect_err("unknown table requirement should fail");
    let nonstandard_table_requirement_error =
        validate_table_commit_requirements(&serde_json::json!({"current-snapshot-id": 10}), &nonstandard_table_requirement)
            .expect_err("nonstandard table requirement should fail");
    let table_update_error = apply_table_commit_updates(serde_json::json!({}), &unknown_update, "metadata/00001.metadata.json")
        .expect_err("unknown table update should fail");
    let view_requirement_error = validate_view_commit_requirements(&serde_json::json!({}), &unknown_requirement)
        .expect_err("unknown view requirement should fail");
    let nonstandard_view_requirement_error = validate_view_commit_requirements(
        &serde_json::json!({"current-version-id": 1}),
        &[serde_json::json!({"type": "assert-current-view-version-id", "current-view-version-id": 1})],
    )
    .expect_err("nonstandard view requirement should fail");
    let nonstandard_view_update_error = apply_view_commit_updates_at(
        serde_json::json!({}),
        &[serde_json::json!({"action": "set-current-schema", "schema-id": 1})],
        0,
    )
    .expect_err("nonstandard view update should fail");
    assert_eq!(
        nonstandard_view_update_error.message(),
        Some("unsupported view update: set-current-schema")
    );
    let view_update_error =
        apply_view_commit_updates_at(serde_json::json!({}), &unknown_update, 0).expect_err("unknown view update should fail");

    for error in [
        table_requirement_error,
        nonstandard_table_requirement_error,
        table_update_error,
        view_requirement_error,
        nonstandard_view_requirement_error,
        nonstandard_view_update_error,
        view_update_error,
    ] {
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
    }
}

#[test]
fn failed_commit_requirements_use_iceberg_conflict_errors() {
    let table_error = validate_table_commit_requirements(
        &serde_json::json!({"table-uuid": "current"}),
        &[serde_json::json!({"type": "assert-table-uuid", "uuid": "stale"})],
    )
    .expect_err("stale table requirement should fail");
    let view_error = validate_view_commit_requirements(
        &serde_json::json!({"view-uuid": "current"}),
        &[serde_json::json!({"type": "assert-view-uuid", "uuid": "stale"})],
    )
    .expect_err("stale view requirement should fail");

    for error in [table_error, view_error] {
        assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_COMMIT_FAILED.into()));
        assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
    }
}

#[test]
fn commit_identifier_must_match_the_resource_url() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let matching = RestTableIdentifier {
        namespace: vec!["analytics".to_string()],
        name: "events".to_string(),
    };
    validate_rest_commit_identifier(Some(&matching), &namespace, "events").expect("matching identifier should be accepted");

    for identifier in [
        RestTableIdentifier {
            namespace: vec!["staging".to_string()],
            name: "events".to_string(),
        },
        RestTableIdentifier {
            namespace: vec!["analytics".to_string()],
            name: "other".to_string(),
        },
    ] {
        assert_eq!(
            validate_rest_commit_identifier(Some(&identifier), &namespace, "events")
                .expect_err("identifier mismatch should fail")
                .code(),
            &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into())
        );
    }
}

#[tokio::test]
async fn mismatched_commit_identifiers_leave_catalog_pointers_unchanged() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::default();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_before = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let table_error = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        RestCommitTableRequest {
            identifier: Some(RestTableIdentifier {
                namespace: vec!["analytics".to_string()],
                name: "other".to_string(),
            }),
            commit_id: None,
            idempotency_key: None,
            operation: None,
            expected_version_token: None,
            expected_metadata_location: None,
            new_metadata_location: None,
            requirements: Vec::new(),
            updates: vec![serde_json::json!({"action": "set-properties", "updates": {"owner": "bad"}})],
            writer: None,
        },
    )
    .await
    .expect_err("mismatched table identifier should fail");
    assert_eq!(table_error.status_code(), Some(StatusCode::BAD_REQUEST));
    assert_eq!(
        store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("table lookup should succeed")
            .expect("table should exist"),
        table_before
    );

    create_standard_recent_events_view(&store, &metadata_backend, &namespace).await;
    let view_before = store
        .load_view("warehouse", "analytics", "recent_events")
        .await
        .expect("view lookup should succeed")
        .expect("view should exist");
    let view_error = replace_view_response(
        &store,
        &metadata_backend,
        "warehouse",
        &namespace,
        "recent_events",
        RestCommitViewRequest {
            identifier: Some(RestTableIdentifier {
                namespace: vec!["analytics".to_string()],
                name: "other".to_string(),
            }),
            _commit_id: None,
            expected_version_token: None,
            expected_metadata_location: None,
            new_metadata_location: None,
            requirements: Vec::new(),
            updates: vec![serde_json::json!({"action": "set-properties", "updates": {"owner": "bad"}})],
        },
    )
    .await
    .expect_err("mismatched view identifier should fail");
    assert_eq!(view_error.status_code(), Some(StatusCode::BAD_REQUEST));
    assert_eq!(
        store
            .load_view("warehouse", "analytics", "recent_events")
            .await
            .expect("view lookup should succeed")
            .expect("view should exist"),
        view_before
    );
}

#[test]
fn table_updates_apply_standard_statistics_and_metadata_cleanup_actions() {
    let metadata = serde_json::json!({
        "last-updated-ms": 1,
        "schemas": [
            {"type": "struct", "schema-id": 0, "fields": []},
            {"type": "struct", "schema-id": 1, "fields": []}
        ],
        "current-schema-id": 0,
        "partition-specs": [
            {"spec-id": 0, "fields": []},
            {"spec-id": 1, "fields": []}
        ],
        "default-spec-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0,
        "snapshots": [{"snapshot-id": 10, "schema-id": 0}],
        "current-snapshot-id": 10,
        "refs": {"main": {"type": "branch", "snapshot-id": 10}},
        "metadata-log": []
    });
    let updated = apply_table_commit_updates_at(
        metadata,
        &[
            serde_json::json!({
                "action": "set-statistics",
                "statistics": {
                    "snapshot-id": 10,
                    "statistics-path": "s3://warehouse/tables/table-id/metadata/stats.puffin",
                    "file-size-in-bytes": 128,
                    "file-footer-size-in-bytes": 16,
                    "blob-metadata": [{
                        "type": "apache-datasketches-theta-v1",
                        "snapshot-id": 10,
                        "sequence-number": 1,
                        "fields": [1],
                        "properties": {"compression-codec": "zstd"}
                    }]
                }
            }),
            serde_json::json!({
                "action": "set-partition-statistics",
                "partition-statistics": {
                    "snapshot-id": 10,
                    "statistics-path": "s3://warehouse/tables/table-id/metadata/partition-stats.parquet",
                    "file-size-in-bytes": 64
                }
            }),
            serde_json::json!({"action": "remove-partition-specs", "spec-ids": [1]}),
            serde_json::json!({"action": "remove-schemas", "schema-ids": [1]}),
        ],
        "metadata/00001.metadata.json",
        100,
    )
    .expect("standard table updates should apply");
    assert_eq!(updated["statistics"][0]["snapshot-id"], 10);
    assert_eq!(updated["partition-statistics"][0]["snapshot-id"], 10);
    assert_eq!(updated["partition-specs"].as_array().map(Vec::len), Some(1));
    assert_eq!(updated["schemas"].as_array().map(Vec::len), Some(1));
    let removed = apply_table_commit_updates_at(
        updated,
        &[
            serde_json::json!({"action": "remove-statistics", "snapshot-id": 10}),
            serde_json::json!({"action": "remove-partition-statistics", "snapshot-id": 10}),
        ],
        "metadata/00002.metadata.json",
        101,
    )
    .expect("standard table removals should apply");
    assert!(removed["statistics"].as_array().is_some_and(Vec::is_empty));
    assert!(removed["partition-statistics"].as_array().is_some_and(Vec::is_empty));
}

#[test]
fn remove_snapshots_rejects_mixed_snapshot_id_types() {
    let metadata = serde_json::json!({
        "snapshots": [{"snapshot-id": 10}, {"snapshot-id": 11}],
        "snapshot-log": [{"snapshot-id": 10}, {"snapshot-id": 11}],
        "metadata-log": []
    });
    let error = apply_table_commit_updates_at(
        metadata,
        &[serde_json::json!({"action": "remove-snapshots", "snapshot-ids": [10, "bad"]})],
        "metadata/00001.metadata.json",
        100,
    )
    .expect_err("mixed snapshot id types must fail before removing snapshots");

    assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
}

#[test]
fn remove_snapshots_removes_associated_statistics_entries() {
    let metadata = serde_json::json!({
        "last-updated-ms": 1,
        "snapshots": [{"snapshot-id": 10}, {"snapshot-id": 11}],
        "snapshot-log": [{"snapshot-id": 10}, {"snapshot-id": 11}],
        "statistics": [
            {"snapshot-id": 10, "statistics-path": "s3://warehouse/stats-10.puffin"},
            {"snapshot-id": 11, "statistics-path": "s3://warehouse/stats-11.puffin"}
        ],
        "partition-statistics": [
            {"snapshot-id": 10, "statistics-path": "s3://warehouse/partition-stats-10.parquet"},
            {"snapshot-id": 11, "statistics-path": "s3://warehouse/partition-stats-11.parquet"}
        ],
        "metadata-log": []
    });
    let updated = apply_table_commit_updates_at(
        metadata,
        &[serde_json::json!({"action": "remove-snapshots", "snapshot-ids": [10]})],
        "metadata/00001.metadata.json",
        100,
    )
    .expect("snapshot expiration should remove associated statistics entries");

    for field in ["snapshots", "snapshot-log", "statistics", "partition-statistics"] {
        assert_eq!(updated[field].as_array().map(Vec::len), Some(1));
        assert_eq!(updated[field][0]["snapshot-id"], 11);
    }
}

#[test]
fn removing_snapshots_clears_dangling_references_and_current_snapshot() {
    let metadata = serde_json::json!({
        "last-updated-ms": 1,
        "current-snapshot-id": 10,
        "snapshots": [{"snapshot-id": 10}, {"snapshot-id": 11}],
        "refs": {
            "main": {"snapshot-id": 10, "type": "branch"},
            "release": {"snapshot-id": 10, "type": "tag"},
            "audit": {"snapshot-id": 11, "type": "branch"}
        },
        "snapshot-log": [{"snapshot-id": 10}, {"snapshot-id": 11}],
        "metadata-log": []
    });
    let updated = apply_table_commit_updates_at(
        metadata,
        &[serde_json::json!({"action": "remove-snapshots", "snapshot-ids": [10]})],
        "metadata/00001.metadata.json",
        100,
    )
    .expect("snapshot removal should clean references");

    assert_eq!(updated["current-snapshot-id"], -1);
    assert!(updated["refs"].get("main").is_none());
    assert!(updated["refs"].get("release").is_none());
    assert_eq!(updated["refs"]["audit"]["snapshot-id"], 11);
}

#[test]
fn removing_an_intermediate_snapshot_truncates_earlier_history() {
    let metadata = serde_json::json!({
        "last-updated-ms": 1,
        "current-snapshot-id": 12,
        "snapshots": [{"snapshot-id": 10}, {"snapshot-id": 11}, {"snapshot-id": 12}],
        "refs": {"main": {"snapshot-id": 12, "type": "branch"}},
        "snapshot-log": [
            {"timestamp-ms": 10, "snapshot-id": 10},
            {"timestamp-ms": 11, "snapshot-id": 11},
            {"timestamp-ms": 12, "snapshot-id": 12}
        ],
        "metadata-log": []
    });
    let updated = apply_table_commit_updates_at(
        metadata,
        &[serde_json::json!({"action": "remove-snapshots", "snapshot-ids": [11]})],
        "metadata/00001.metadata.json",
        100,
    )
    .expect("snapshot removal should preserve valid time-travel history only");

    assert_eq!(updated["snapshot-log"], serde_json::json!([{"timestamp-ms": 12, "snapshot-id": 12}]));
}

#[test]
fn root_delete_publication_respects_an_implicit_main_branch() {
    let mut metadata = serde_json::json!({
        "current-snapshot-id": 10,
        "snapshots": [
            {"snapshot-id": 10},
            {"snapshot-id": 11, "timestamp-ms": 100, "summary": {"operation": "delete"}}
        ]
    });
    let publish = serde_json::json!({"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 11, "type": "branch"});
    let mut roots = SnapshotCommitRoots::new(&metadata);
    let requirement = serde_json::json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 10});
    validate_table_commit_requirements(&metadata, &[requirement]).unwrap();
    let error = apply_set_snapshot_ref_update(&mut metadata, &publish, &mut roots, 100).unwrap_err();
    assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
    assert_eq!(metadata["current-snapshot-id"], 10);

    apply_remove_snapshot_ref_update(
        &mut metadata,
        &serde_json::json!({"action": "remove-snapshot-ref", "ref-name": "main"}),
        &mut roots,
    )
    .unwrap();
    assert_eq!(metadata["current-snapshot-id"], -1);
    apply_set_snapshot_ref_update(&mut metadata, &publish, &mut roots, 100).unwrap();
    assert_eq!(metadata["current-snapshot-id"], 11);
}

#[test]
fn expired_parents_preserve_ancestor_moves_and_reject_newer_roots() {
    // Snapshot 2 has expired. Snapshot 1 can still be an ancestor of 3, but 5 cannot.
    let metadata = serde_json::json!({
        "current-snapshot-id": 3,
        "snapshots": [
            {"snapshot-id": 4, "parent-snapshot-id": 3, "sequence-number": 4},
            {"snapshot-id": 3, "parent-snapshot-id": 2, "sequence-number": 3},
            {"snapshot-id": 5, "sequence-number": 5},
            {"snapshot-id": 1, "sequence-number": 1}
        ]
    });
    let mut roots = SnapshotCommitRoots::new(&metadata);
    roots.set_ref(&metadata, "main", true, 4).unwrap();
    assert!(roots.set_ref(&metadata, "main", true, 5).is_err());
    roots.set_ref(&metadata, "main", true, 1).unwrap();
    roots.set_ref(&metadata, "main", true, 4).unwrap();
}

#[test]
fn removing_main_snapshot_reference_clears_current_snapshot() {
    let metadata = serde_json::json!({
        "last-updated-ms": 1,
        "current-snapshot-id": 10,
        "snapshots": [{"snapshot-id": 10}],
        "refs": {"main": {"snapshot-id": 10, "type": "branch"}},
        "snapshot-log": [{"snapshot-id": 10}],
        "metadata-log": []
    });
    let updated = apply_table_commit_updates_at(
        metadata,
        &[serde_json::json!({"action": "remove-snapshot-ref", "ref-name": "main"})],
        "metadata/00001.metadata.json",
        100,
    )
    .expect("main reference removal should succeed");

    assert_eq!(updated["current-snapshot-id"], -1);
    assert!(updated["refs"].get("main").is_none());
}

#[test]
fn table_statistics_updates_reject_malformed_standard_files() {
    let metadata = serde_json::json!({"metadata-log": []});
    for update in [
        serde_json::json!({
            "action": "set-statistics",
            "statistics": {
                "snapshot-id": 10,
                "statistics-path": "s3://warehouse/stats.puffin",
                "file-footer-size-in-bytes": 1,
                "blob-metadata": []
            }
        }),
        serde_json::json!({
            "action": "set-statistics",
            "statistics": {
                "snapshot-id": 10,
                "statistics-path": "s3://warehouse/stats.puffin",
                "file-size-in-bytes": 1,
                "file-footer-size-in-bytes": 2,
                "blob-metadata": []
            }
        }),
        serde_json::json!({
            "action": "set-partition-statistics",
            "partition-statistics": {
                "snapshot-id": 10,
                "statistics-path": "s3://warehouse/partition-stats.parquet"
            }
        }),
        serde_json::json!({
            "action": "set-statistics",
            "snapshot-id": 11,
            "statistics": {
                "snapshot-id": 10,
                "statistics-path": "s3://warehouse/stats.puffin",
                "file-size-in-bytes": 1,
                "file-footer-size-in-bytes": 0,
                "blob-metadata": []
            }
        }),
    ] {
        let error = apply_table_commit_updates_at(metadata.clone(), &[update], "metadata/00001.metadata.json", 100)
            .expect_err("malformed statistics updates must fail");
        assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()));
        assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
    }
}

#[test]
fn table_encryption_key_updates_require_format_version_three() {
    for update in [
        serde_json::json!({
            "action": "add-encryption-key",
            "encryption-key": {"key-id": "key-1", "encrypted-key-metadata": "AQID"}
        }),
        serde_json::json!({"action": "remove-encryption-key", "key-id": "key-1"}),
    ] {
        let error = apply_table_commit_updates_at(
            test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id"),
            &[update],
            "metadata/00001.metadata.json",
            100,
        )
        .expect_err("Iceberg v2 tables must reject v3 encryption-key updates");
        assert_eq!(error.status_code(), Some(StatusCode::NOT_ACCEPTABLE));
    }
}

#[test]
fn table_location_updates_must_stay_inside_bucket() {
    let metadata = serde_json::json!({
        "location": "s3://warehouse/tables/table-id",
        "last-updated-ms": 1,
        "metadata-log": []
    });
    let updates = vec![serde_json::json!({
        "action": "set-location",
        "location": "s3://other-warehouse/tables/table-id"
    })];

    let updated = apply_table_commit_updates(metadata, &updates, "metadata/00001.metadata.json")
        .expect("set-location should update metadata before boundary validation");

    assert!(validate_metadata_table_location_in_bucket("warehouse", &updated).is_err());
}

#[test]
fn create_view_request_accepts_standard_iceberg_rest_shape() {
    let request: CreateViewRequest = serde_json::from_value(serde_json::json!({
        "name": "recent_events",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {
                    "id": 1,
                    "name": "id",
                    "required": true,
                    "type": "long"
                }
            ]
        },
        "view-version": {
            "version-id": 1,
            "timestamp-ms": 1,
            "schema-id": 0,
            "summary": {
                "engine-name": "spark",
                "engine-version": "3.5.0"
            },
            "default-catalog": "warehouse",
            "default-namespace": ["analytics"],
            "representations": [
                {
                    "type": "sql",
                    "sql": "SELECT id FROM analytics.events WHERE ts >= current_date()",
                    "dialect": "spark"
                }
            ]
        },
        "properties": {
            "comment": "recent event ids"
        }
    }))
    .expect("standard create view request should parse");

    assert_eq!(request.name, "recent_events");
    assert_eq!(request.properties.get("comment").map(String::as_str), Some("recent event ids"));
}

#[test]
fn view_versions_use_the_created_schema_and_resolve_minus_one() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let request: CreateViewRequest = serde_json::from_value(serde_json::json!({
        "name": "recent_events",
        "schema": {"type": "struct", "schema-id": 3, "fields": []},
        "view-version": {
            "version-id": 1,
            "timestamp-ms": 1,
            "schema-id": 99,
            "summary": {"engine-name": "spark"},
            "default-catalog": "warehouse",
            "default-namespace": ["analytics"],
            "representations": [{"type": "sql", "sql": "SELECT 1", "dialect": "spark"}]
        },
        "properties": {}
    }))
    .expect("view request should parse");
    let (_, metadata) = view_entry_from_create_view_request("warehouse", &namespace, request)
        .expect("create should resolve the current schema placeholder");
    assert_eq!(metadata["schemas"][0]["schema-id"], 0);
    assert_eq!(metadata["versions"][0]["schema-id"], 0);

    let updated = apply_view_commit_updates_at(
        metadata,
        &[
            serde_json::json!({
                "action": "add-schema",
                "schema": {"type": "struct", "schema-id": 99, "fields": []}
            }),
            serde_json::json!({
                "action": "add-view-version",
                "view-version": {
                    "version-id": 2,
                    "timestamp-ms": 2,
                    "schema-id": -1,
                    "summary": {"engine-name": "spark"},
                    "default-catalog": "warehouse",
                    "default-namespace": ["analytics"],
                    "representations": [{"type": "sql", "sql": "SELECT 2", "dialect": "spark"}]
                }
            }),
        ],
        2,
    )
    .expect("view commit should resolve the current schema placeholder");
    assert_eq!(updated["schemas"][1]["schema-id"], 1);
    assert_eq!(updated["versions"][1]["schema-id"], 1);
    assert_eq!(updated["versions"][1]["timestamp-ms"], 2);
    assert!(updated.get("last-updated-ms").is_none());
    assert!(updated.get("metadata-log").is_none());
    assert!(updated.get("last-column-id").is_none());
}

#[test]
fn current_view_version_minus_one_selects_the_last_added_version() {
    let metadata = serde_json::json!({
        "format-version": 1,
        "view-uuid": "view-uuid",
        "location": "s3://warehouse/views/view-id",
        "current-version-id": 5,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
        "versions": [{
            "version-id": 5,
            "timestamp-ms": 1,
            "schema-id": 0,
            "summary": {},
            "default-namespace": ["analytics"],
            "representations": [{"type": "sql", "sql": "SELECT 5", "dialect": "spark"}]
        }],
        "version-log": [{"version-id": 5, "timestamp-ms": 1}],
        "properties": {}
    });
    let updated = apply_view_commit_updates_at(
        metadata,
        &[
            serde_json::json!({
                "action": "add-view-version",
                "view-version": {
                    "version-id": 3,
                    "timestamp-ms": 2,
                    "schema-id": 0,
                    "summary": {},
                    "default-namespace": ["analytics"],
                    "representations": [{"type": "sql", "sql": "SELECT 3", "dialect": "spark"}]
                }
            }),
            serde_json::json!({"action": "set-current-view-version", "view-version-id": -1}),
        ],
        2,
    )
    .expect("minus one should resolve to the last added view version");

    assert_eq!(updated["current-version-id"], 3);
    assert_eq!(
        updated["version-log"]
            .as_array()
            .and_then(|log| log.last())
            .map(|entry| &entry["version-id"]),
        Some(&serde_json::Value::from(3))
    );
    assert_eq!(
        updated["version-log"]
            .as_array()
            .and_then(|log| log.last())
            .map(|entry| &entry["timestamp-ms"]),
        Some(&serde_json::Value::from(2))
    );
}

#[test]
fn last_added_view_ids_require_a_preceding_add_update() {
    let metadata = serde_json::json!({
        "format-version": 1,
        "view-uuid": "view-uuid",
        "location": "s3://warehouse/views/view-id",
        "current-version-id": 1,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
        "versions": [{
            "version-id": 1,
            "timestamp-ms": 1,
            "schema-id": 0,
            "summary": {},
            "default-namespace": ["analytics"],
            "representations": [{"type": "sql", "sql": "SELECT 1", "dialect": "spark"}]
        }],
        "version-log": [{"version-id": 1, "timestamp-ms": 1}],
        "properties": {}
    });
    let version = serde_json::json!({
        "action": "add-view-version",
        "view-version": {
            "version-id": 2,
            "timestamp-ms": 2,
            "schema-id": 0,
            "summary": {},
            "default-namespace": ["analytics"],
            "representations": [{"type": "sql", "sql": "SELECT 2", "dialect": "spark"}]
        }
    });
    let invalid_update_sequences = [
        vec![serde_json::json!({
            "action": "add-view-version",
            "view-version": {
                "version-id": 2,
                "timestamp-ms": 2,
                "schema-id": -1,
                "summary": {},
                "default-namespace": ["analytics"],
                "representations": [{"type": "sql", "sql": "SELECT 2", "dialect": "spark"}]
            }
        })],
        vec![serde_json::json!({"action": "set-current-view-version", "view-version-id": -1})],
        vec![
            serde_json::json!({"action": "set-current-view-version", "view-version-id": -1}),
            version,
        ],
    ];

    for updates in invalid_update_sequences {
        let error = apply_view_commit_updates_at(metadata.clone(), &updates, 3)
            .expect_err("historical or later view objects must not satisfy a -1 reference");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert!(
            error
                .message()
                .is_some_and(|message| message.contains("requires a preceding"))
        );
    }
}

#[test]
fn view_history_uses_added_version_time_and_skips_current_version_noops() {
    let metadata = serde_json::json!({
        "format-version": 1,
        "view-uuid": "view-uuid",
        "location": "s3://warehouse/views/view-id",
        "current-version-id": 1,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
        "versions": [{
            "version-id": 1,
            "timestamp-ms": 1,
            "schema-id": 0,
            "summary": {},
            "default-namespace": ["analytics"],
            "representations": [{"type": "sql", "sql": "SELECT 1", "dialect": "spark"}]
        }],
        "version-log": [{"version-id": 1, "timestamp-ms": 1}],
        "properties": {}
    });
    let unchanged = apply_view_commit_updates_at(
        metadata.clone(),
        &[serde_json::json!({"action": "set-current-view-version", "view-version-id": 1})],
        100,
    )
    .expect("setting the current view version again should be a no-op");
    assert_eq!(unchanged["version-log"], metadata["version-log"]);

    let updated = apply_view_commit_updates_at(
        metadata,
        &[
            serde_json::json!({
                "action": "add-view-version",
                "view-version": {
                    "version-id": 2,
                    "timestamp-ms": 20,
                    "schema-id": 0,
                    "summary": {},
                    "default-namespace": ["analytics"],
                    "representations": [{"type": "sql", "sql": "SELECT 2", "dialect": "spark"}]
                }
            }),
            serde_json::json!({
                "action": "add-view-version",
                "view-version": {
                    "version-id": 3,
                    "timestamp-ms": 30,
                    "schema-id": 0,
                    "summary": {},
                    "default-namespace": ["analytics"],
                    "representations": [{"type": "sql", "sql": "SELECT 3", "dialect": "spark"}]
                }
            }),
            serde_json::json!({"action": "set-current-view-version", "view-version-id": 2}),
        ],
        100,
    )
    .expect("an explicitly selected version added in this commit should use its own timestamp");
    assert_eq!(updated["current-version-id"], 2);
    assert_eq!(
        updated["version-log"].as_array().and_then(|log| log.last()),
        Some(&serde_json::json!({
            "timestamp-ms": 20,
            "version-id": 2
        }))
    );
}

#[test]
fn view_requests_and_metadata_require_standard_fields() {
    let request_without_properties = serde_json::from_value::<CreateViewRequest>(serde_json::json!({
        "name": "recent_events",
        "schema": {"type": "struct", "schema-id": 0, "fields": []},
        "view-version": {
            "version-id": 1,
            "timestamp-ms": 1,
            "schema-id": 0,
            "summary": {},
            "default-namespace": ["analytics"],
            "representations": [{"type": "sql", "sql": "SELECT 1", "dialect": "spark"}]
        }
    }))
    .expect("the Java REST serializer omits empty view properties");
    assert!(request_without_properties.properties.is_empty());

    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let request = serde_json::from_value::<CreateViewRequest>(serde_json::json!({
        "name": "recent_events",
        "schema": {"type": "struct", "schema-id": 0, "fields": []},
        "view-version": {
            "version-id": 1,
            "schema-id": 0,
            "summary": {},
            "default-namespace": ["analytics"],
            "representations": [{"type": "sql", "sql": "SELECT 1", "dialect": "spark"}]
        },
        "properties": {}
    }))
    .expect("request shape should parse before metadata validation");
    let error = view_entry_from_create_view_request("warehouse", &namespace, request)
        .expect_err("view-version timestamp-ms must be required");
    assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);

    let malformed_schema_request = serde_json::from_value::<CreateViewRequest>(serde_json::json!({
        "name": "recent_events",
        "schema": {},
        "view-version": {
            "version-id": 1,
            "timestamp-ms": 1,
            "schema-id": 0,
            "summary": {},
            "default-namespace": ["analytics"],
            "representations": [{"type": "sql", "sql": "SELECT 1", "dialect": "spark"}]
        },
        "properties": {}
    }))
    .expect("request shape should parse before schema validation");
    view_entry_from_create_view_request("warehouse", &namespace, malformed_schema_request)
        .expect_err("create view must reject schemas missing type and fields");

    let metadata = serde_json::json!({
        "format-version": 1,
        "view-uuid": "view-uuid",
        "location": "s3://warehouse/views/view-id",
        "current-version-id": 1,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
        "versions": [{
            "version-id": 1,
            "timestamp-ms": 1,
            "schema-id": 0,
            "summary": {},
            "default-namespace": ["analytics"],
            "representations": [{"type": "sql", "sql": "SELECT 1", "dialect": "spark"}]
        }],
        "version-log": [{"version-id": 1, "timestamp-ms": 1}],
        "properties": {}
    });
    let mut missing_current = metadata.clone();
    missing_current
        .as_object_mut()
        .expect("metadata should be an object")
        .remove("current-version-id");
    validate_supported_view_metadata(&missing_current).expect_err("current-version-id must be required");

    let mut unsupported_representation = metadata.clone();
    unsupported_representation["versions"][0]["representations"][0]["type"] = serde_json::Value::from("python");
    validate_supported_view_metadata(&unsupported_representation).expect_err("non-SQL view representations must be rejected");

    let mut duplicate_dialect = metadata.clone();
    duplicate_dialect["versions"][0]["representations"] = serde_json::json!([
        {"type": "sql", "sql": "SELECT 1", "dialect": "spark"},
        {"type": "sql", "sql": "SELECT 2", "dialect": "SPARK"}
    ]);
    validate_supported_view_metadata(&duplicate_dialect).expect_err("a view version must not contain duplicate SQL dialects");

    let mut malformed_schema = metadata.clone();
    malformed_schema["schemas"] = serde_json::json!([{"schema-id": 0}]);
    validate_supported_view_metadata(&malformed_schema).expect_err("view schemas must include type and fields");

    let updated = apply_view_commit_updates_at(
        metadata.clone(),
        &[serde_json::json!({"action": "set-properties", "updates": {"owner": "analytics"}})],
        2,
    )
    .expect("standard view metadata without table-only timestamps must remain mutable");
    assert_eq!(updated["properties"]["owner"], "analytics");
    assert!(updated.get("last-updated-ms").is_none());
    assert!(updated.get("metadata-log").is_none());

    let missing_version_id = apply_view_commit_updates_at(
        metadata,
        &[serde_json::json!({
            "action": "add-view-version",
            "view-version": {
                "timestamp-ms": 2,
                "schema-id": 0,
                "summary": {},
                "default-namespace": ["analytics"],
                "representations": [{"type": "sql", "sql": "SELECT 2", "dialect": "spark"}]
            }
        })],
        2,
    )
    .expect_err("add-view-version must not synthesize version-id");
    assert_eq!(missing_version_id.code(), &S3ErrorCode::InvalidRequest);
}

#[test]
fn view_commit_rejects_unsupported_format_version_upgrade() {
    let metadata = serde_json::json!({
        "format-version": 1,
        "view-uuid": "view-uuid",
        "location": "s3://warehouse/views/view-id",
        "schemas": [{"schema-id": 0, "type": "struct", "fields": []}],
        "versions": [{
            "version-id": 1,
            "timestamp-ms": 1,
            "schema-id": 0,
            "summary": {"engine-name": "spark"},
            "default-namespace": ["analytics"],
            "representations": [{"type": "sql", "sql": "SELECT 1", "dialect": "spark"}]
        }],
        "current-version-id": 1,
        "version-log": [],
        "metadata-log": [],
        "properties": {}
    });

    let error = apply_view_commit_updates_at(
        metadata,
        &[serde_json::json!({"action": "upgrade-format-version", "format-version": 2})],
        0,
    )
    .expect_err("Iceberg view format-version 2 is unsupported");

    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_UNSUPPORTED_OPERATION.into()));
    assert_eq!(error.status_code(), Some(StatusCode::NOT_ACCEPTABLE));
}

#[test]
fn create_view_request_accepts_deep_warehouse_location() {
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let deep_prefix = (0..80).map(|index| format!("level-{index}")).collect::<Vec<_>>().join("/");
    let location = format!("s3://warehouse/{deep_prefix}");
    assert!(crate::table_catalog::validate_table_warehouse_location("warehouse", &location).is_err());
    let request: CreateViewRequest = serde_json::from_value(serde_json::json!({
        "name": "recent_events",
        "location": location,
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": []
        },
        "view-version": {
            "version-id": 1,
            "timestamp-ms": 1,
            "schema-id": 0,
            "summary": {
                "engine-name": "spark"
            },
            "default-catalog": "warehouse",
            "default-namespace": ["analytics"],
            "representations": [
                {
                    "type": "sql",
                    "sql": "SELECT 1",
                    "dialect": "spark"
                }
            ]
        },
        "properties": {}
    }))
    .expect("deep create view request should parse");

    let (entry, metadata) = view_entry_from_create_view_request("warehouse", &namespace, request)
        .expect("view location should not inherit table warehouse index depth limits");

    assert_eq!(entry.warehouse_location, format!("s3://warehouse/{deep_prefix}"));
    validate_metadata_view_location_in_bucket("warehouse", &metadata)
        .expect("view metadata location should not inherit table warehouse index depth limits");
}

#[tokio::test]
async fn view_catalog_responses_persist_replace_and_drop_view_metadata() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");

    let create_request: CreateViewRequest = serde_json::from_value(serde_json::json!({
        "name": "recent_events",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {
                    "id": 1,
                    "name": "id",
                    "required": true,
                    "type": "long"
                }
            ]
        },
        "view-version": {
            "version-id": 1,
            "timestamp-ms": 1,
            "schema-id": 0,
            "summary": {
                "engine-name": "spark"
            },
            "default-catalog": "warehouse",
            "default-namespace": ["analytics"],
            "representations": [
                {
                    "type": "sql",
                    "sql": "SELECT id FROM analytics.events",
                    "dialect": "spark"
                }
            ]
        },
        "properties": {}
    }))
    .expect("standard create view request should parse");

    let create_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let created = create_view_response(&store, &create_backend, "warehouse", &namespace, create_request, true)
        .await
        .expect("view should be created");
    assert_eq!(created.metadata["format-version"], 1);
    assert_eq!(created.metadata["current-version-id"], 1);
    assert_eq!(created.metadata["versions"][0]["representations"][0]["dialect"], "spark");
    let created_metadata_key = table_metadata_location_for_catalog("warehouse", &created.metadata_location)
        .expect("created metadata location should normalize for the object backend");
    assert!(
        metadata_backend
            .object_exists("warehouse", &created_metadata_key)
            .await
            .expect("view metadata object lookup should succeed")
    );

    let unpaginated_uri = "/".parse::<http::Uri>().expect("list URI should parse");
    let listed = list_views_response(&store, "warehouse", &namespace, &unpaginated_uri)
        .await
        .expect("views should list");
    assert_eq!(listed.identifiers.len(), 1);
    assert_eq!(listed.identifiers[0].name, "recent_events");

    let loaded = load_view_response(&store, &metadata_backend, "warehouse", &namespace, "recent_events")
        .await
        .expect("view should load");
    assert_eq!(loaded.metadata_location, created.metadata_location);

    let metadata_directory = created_metadata_key
        .rsplit_once('/')
        .map(|(directory, _)| directory)
        .expect("created metadata key should have a directory");
    let invalid_target_key = format!("{metadata_directory}/invalid.metadata.json");
    let mut invalid_target = created.metadata.clone();
    invalid_target["format-version"] = serde_json::Value::from(2);
    metadata_backend
        .put_json("warehouse", &invalid_target_key, invalid_target)
        .await;
    let invalid_replace = serde_json::from_value::<RestCommitViewRequest>(serde_json::json!({
        "new-metadata-location": table_metadata_location_for_client("warehouse", &invalid_target_key),
        "updates": []
    }))
    .expect("external replace request should parse");
    let invalid_replace_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let error = replace_view_response(
        &store,
        &invalid_replace_backend,
        "warehouse",
        &namespace,
        "recent_events",
        invalid_replace,
    )
    .await
    .expect_err("unsupported external view metadata must fail before pointer publication");
    assert_eq!(error.status_code(), Some(StatusCode::NOT_ACCEPTABLE));
    assert_eq!(
        store
            .load_view("warehouse", "analytics", "recent_events")
            .await
            .expect("view lookup should succeed")
            .expect("view should remain registered")
            .metadata_location,
        created_metadata_key
    );

    let replace_request: RestCommitViewRequest = serde_json::from_value(serde_json::json!({
        "updates": [
            {
                "action": "add-view-version",
                "view-version": {
                    "version-id": 2,
                    "timestamp-ms": 2,
                    "schema-id": 0,
                    "summary": {
                        "engine-name": "spark"
                    },
                    "default-catalog": "warehouse",
                    "default-namespace": ["analytics"],
                    "representations": [
                        {
                            "type": "sql",
                            "sql": "SELECT id FROM analytics.events WHERE id > 10",
                            "dialect": "spark"
                        }
                    ]
                }
            },
            {
                "action": "set-current-view-version",
                "view-version-id": 2
            }
        ]
    }))
    .expect("replace view request should parse");
    let replace_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let replaced = replace_view_response(&store, &replace_backend, "warehouse", &namespace, "recent_events", replace_request)
        .await
        .expect("view should replace");
    assert_ne!(replaced.metadata_location, created.metadata_location);
    assert_eq!(replaced.metadata["current-version-id"], 2);
    assert_eq!(
        replaced.metadata["version-log"]
            .as_array()
            .expect("version log should be an array")
            .len(),
        2
    );

    drop_view_in_store(&store, "warehouse", &namespace, "recent_events")
        .await
        .expect("view should drop");
    let listed = list_views_response(&store, "warehouse", &namespace, &unpaginated_uri)
        .await
        .expect("views should list after drop");
    assert!(listed.identifiers.is_empty());

    let recreate_request: CreateViewRequest = serde_json::from_value(serde_json::json!({
        "name": "recent_events",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {
                    "id": 1,
                    "name": "id",
                    "required": true,
                    "type": "long"
                }
            ]
        },
        "view-version": {
            "version-id": 1,
            "timestamp-ms": 1,
            "schema-id": 0,
            "summary": {
                "engine-name": "spark"
            },
            "default-catalog": "warehouse",
            "default-namespace": ["analytics"],
            "representations": [
                {
                    "type": "sql",
                    "sql": "SELECT id FROM analytics.events WHERE id > 100",
                    "dialect": "spark"
                }
            ]
        },
        "properties": {}
    }))
    .expect("standard recreate view request should parse");
    let recreate_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let recreated = create_view_response(&store, &recreate_backend, "warehouse", &namespace, recreate_request, true)
        .await
        .expect("dropped view name should be reusable");
    assert_ne!(recreated.metadata_location, created.metadata_location);
}

#[tokio::test]
async fn replace_view_holds_target_metadata_and_view_fences_until_pointer_publish() {
    let pause = TestCatalogPublishPause::default();
    let store = Arc::new(TestTableCatalogStore {
        replace_view_pause: Some(pause.clone()),
        ..Default::default()
    });
    let metadata_backend = TestTableCatalogObjectBackend::default();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_recent_events_view(store.as_ref(), &metadata_backend, &namespace).await;
    let current_metadata_key = table_metadata_location_for_catalog("warehouse", &created.metadata_location)
        .expect("created metadata location should normalize");
    let metadata_directory = current_metadata_key
        .rsplit_once('/')
        .map(|(directory, _)| directory)
        .expect("created metadata key should have a directory");
    let target_metadata_key = format!("{metadata_directory}/external.metadata.json");
    metadata_backend
        .put_json("warehouse", &target_metadata_key, created.metadata.clone())
        .await;
    let request = serde_json::from_value::<RestCommitViewRequest>(serde_json::json!({
        "new-metadata-location": table_metadata_location_for_client("warehouse", &target_metadata_key),
        "requirements": [],
        "updates": []
    }))
    .expect("replace view request should parse");

    let replace_store = Arc::clone(&store);
    let replace_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let replace_namespace = namespace.clone();
    let replace = tokio::spawn(async move {
        let result = replace_view_response(
            replace_store.as_ref(),
            &replace_backend,
            "warehouse",
            &replace_namespace,
            "recent_events",
            request,
        )
        .await;
        replace_backend.finish(result).await
    });
    tokio::time::timeout(StdDuration::from_secs(2), pause.wait_started())
        .await
        .expect("view replacement should reach catalog publication");

    let view_name = crate::table_catalog::IdentifierSegment::parse("recent_events").expect("view should parse");
    let view_lock = crate::table_catalog::default_table_publication_lock_path(&namespace, &view_name);
    let bucket_lock = crate::table_catalog::default_table_bucket_publication_lock_path();
    assert!(
        !metadata_backend.write_lock_is_held("warehouse", &bucket_lock).await,
        "view replacement without warehouse relocation must not serialize the table bucket"
    );
    assert!(
        metadata_backend.write_lock_is_held("warehouse", &view_lock).await,
        "view replacement must retain its publication fence until pointer publication"
    );
    assert!(
        metadata_backend.write_lock_is_held("warehouse", &target_metadata_key).await,
        "target view metadata must remain stable until pointer publication"
    );

    metadata_backend.lock_attempts.lock().await.clear();
    let writer_backend = metadata_backend.clone();
    let writer_target = target_metadata_key.clone();
    let writer = tokio::spawn(async move {
        crate::table_catalog::TableCatalogObjectBackend::acquire_write_lock(&writer_backend, "warehouse", &writer_target).await
    });
    metadata_backend.wait_for_lock_attempts(1).await;
    assert!(!writer.is_finished(), "a target metadata writer must wait for pointer publication");

    pause.release();
    let replaced = tokio::time::timeout(StdDuration::from_secs(2), replace)
        .await
        .expect("view replacement should complete")
        .expect("view replacement task should join")
        .expect("view replacement should succeed");
    tokio::time::timeout(StdDuration::from_secs(2), writer)
        .await
        .expect("target metadata writer should continue after publication")
        .expect("target metadata writer task should join")
        .expect("target metadata writer lock acquisition should succeed");
    assert_eq!(
        table_metadata_location_for_catalog("warehouse", &replaced.metadata_location)
            .expect("replaced metadata location should normalize"),
        target_metadata_key
    );
}

#[tokio::test]
async fn replace_view_holds_table_bucket_fence_for_warehouse_relocation() {
    let pause = TestCatalogPublishPause::default();
    let store = Arc::new(TestTableCatalogStore {
        replace_view_pause: Some(pause.clone()),
        ..Default::default()
    });
    let metadata_backend = TestTableCatalogObjectBackend::default();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_recent_events_view(store.as_ref(), &metadata_backend, &namespace).await;
    let current_metadata_key = table_metadata_location_for_catalog("warehouse", &created.metadata_location)
        .expect("created metadata location should normalize");
    let metadata_directory = current_metadata_key
        .rsplit_once('/')
        .map(|(directory, _)| directory)
        .expect("created metadata key should have a directory");
    let target_metadata_key = format!("{metadata_directory}/relocated.metadata.json");
    let mut target_metadata = created.metadata;
    target_metadata["location"] = serde_json::Value::String("s3://warehouse/views/relocated".to_string());
    metadata_backend
        .put_json("warehouse", &target_metadata_key, target_metadata)
        .await;
    let request = serde_json::from_value::<RestCommitViewRequest>(serde_json::json!({
        "new-metadata-location": table_metadata_location_for_client("warehouse", &target_metadata_key),
        "requirements": [],
        "updates": []
    }))
    .expect("replace view request should parse");

    let replace_store = Arc::clone(&store);
    let replace_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let replace_namespace = namespace.clone();
    let replace = tokio::spawn(async move {
        let result = replace_view_response(
            replace_store.as_ref(),
            &replace_backend,
            "warehouse",
            &replace_namespace,
            "recent_events",
            request,
        )
        .await;
        replace_backend.finish(result).await
    });
    tokio::time::timeout(StdDuration::from_secs(2), pause.wait_started())
        .await
        .expect("view replacement should reach catalog publication");

    let bucket_lock = crate::table_catalog::default_table_bucket_publication_lock_path();
    assert!(
        metadata_backend.write_lock_is_held("warehouse", &bucket_lock).await,
        "view warehouse relocation must retain the table-bucket publication fence"
    );

    pause.release();
    tokio::time::timeout(StdDuration::from_secs(2), replace)
        .await
        .expect("view replacement should complete")
        .expect("view replacement task should join")
        .expect("view replacement should succeed");
}

#[tokio::test]
async fn external_view_metadata_replacement_repairs_legacy_incomplete_metadata() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::default();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_recent_events_view(&store, &metadata_backend, &namespace).await;
    let current = store
        .load_view("warehouse", "analytics", "recent_events")
        .await
        .expect("view lookup should succeed")
        .expect("view should exist");
    let mut incomplete = created.metadata.clone();
    incomplete
        .as_object_mut()
        .expect("view metadata should be an object")
        .remove("versions");
    metadata_backend
        .put_json("warehouse", &current.metadata_location, incomplete)
        .await;
    load_view_response(&store, &metadata_backend, "warehouse", &namespace, "recent_events")
        .await
        .expect_err("legacy incomplete view metadata must not be served");

    let metadata_directory = current
        .metadata_location
        .rsplit_once('/')
        .map(|(directory, _)| directory)
        .expect("current metadata location should have a directory");
    let target = format!("{metadata_directory}/repaired.metadata.json");
    metadata_backend
        .put_json("warehouse", &target, created.metadata.clone())
        .await;
    let request = serde_json::from_value::<RestCommitViewRequest>(serde_json::json!({
        "new-metadata-location": table_metadata_location_for_client("warehouse", &target),
        "requirements": [{"type": "assert-view-uuid", "uuid": current.view_uuid}],
        "updates": []
    }))
    .expect("view repair request should parse");
    let publication_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let repaired = replace_view_response(&store, &publication_backend, "warehouse", &namespace, "recent_events", request)
        .await
        .expect("a valid external metadata target should repair legacy incomplete metadata");

    assert_eq!(repaired.metadata, created.metadata);
    load_view_response(&store, &metadata_backend, "warehouse", &namespace, "recent_events")
        .await
        .expect("the repaired view should load");
}

#[tokio::test]
async fn table_ref_write_responses_use_commit_guard_and_protect_deletes() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_location = created.metadata["location"]
        .as_str()
        .expect("created metadata should have table location");
    let manifest_list = format!("{table_location}/metadata/snap-10.avro");
    let data_file = format!("{table_location}/data/part-10.parquet");
    seed_test_snapshot_manifest(&metadata_backend, "warehouse", &manifest_list, 10, 1, &[(&data_file, 0, 1, 10, 1)]).await;

    let append_request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
        "requirements": [],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1234,
                    "manifest-list": manifest_list,
                    "summary": {
                        "operation": "append"
                    }
                }
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "snapshot-id": 10,
                "type": "branch"
            }
        ]
    }))
    .expect("append request should parse");
    commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        append_request,
    )
    .await
    .expect("append should commit");

    let ref_request_json = serde_json::json!({
        "snapshot-id": 10,
        "type": "tag",
        "max-ref-age-ms": 86400000,
        "expected-snapshot-id": null
    });
    let before = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let denied_authorizations = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let denied_backend = TableCommitObjectBackend::test(
        metadata_backend.clone(),
        Arc::clone(&denied_authorizations),
        Some(before.metadata_location.clone()),
    );
    let denied_request: PutTableRefRequest =
        serde_json::from_value(ref_request_json.clone()).expect("denied ref put request should parse");
    let denied =
        put_table_ref_response(&store, &denied_backend, "warehouse", &namespace, "events", "audit", denied_request).await;
    let error = denied_backend
        .finish(denied)
        .await
        .expect_err("ref writes must honor exact object authorization");
    assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
    assert!(
        denied_authorizations
            .lock()
            .await
            .contains(&(before.metadata_location.clone(), S3Action::GetObjectAction))
    );
    let after_denial = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should remain");
    assert_eq!(after_denial.metadata_location, before.metadata_location);
    assert_eq!(after_denial.version_token, before.version_token);
    assert_eq!(after_denial.generation, before.generation);

    let ref_request: PutTableRefRequest = serde_json::from_value(ref_request_json).expect("ref put request should parse");
    let ref_authorizations = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let ref_backend = TableCommitObjectBackend::test(metadata_backend.clone(), Arc::clone(&ref_authorizations), None);
    let result = put_table_ref_response(&store, &ref_backend, "warehouse", &namespace, "events", "audit", ref_request).await;
    ref_backend.finish(result).await.expect("ref put should commit");
    assert!(
        ref_authorizations
            .lock()
            .await
            .iter()
            .any(|(_, action)| *action == S3Action::PutObjectAction)
    );

    let refs = table_refs_response(&store, &metadata_backend, "warehouse", &namespace, "events")
        .await
        .expect("refs should load");
    assert_eq!(refs.refs["audit"]["type"], "tag");
    assert_eq!(refs.refs["audit"]["max-ref-age-ms"], 86400000);

    let delete_without_force: DeleteTableRefRequest =
        serde_json::from_value(serde_json::json!({})).expect("ref delete request should parse");
    let error = delete_table_ref_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        "audit",
        delete_without_force,
    )
    .await
    .expect_err("retention refs should require force delete");
    assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);

    let force_delete: DeleteTableRefRequest =
        serde_json::from_value(serde_json::json!({ "force": true })).expect("ref force delete should parse");
    let delete_authorizations = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let delete_backend = TableCommitObjectBackend::test(metadata_backend.clone(), Arc::clone(&delete_authorizations), None);
    let result =
        delete_table_ref_response(&store, &delete_backend, "warehouse", &namespace, "events", "audit", force_delete).await;
    delete_backend.finish(result).await.expect("force delete should commit");
    assert!(
        delete_authorizations
            .lock()
            .await
            .iter()
            .any(|(_, action)| *action == S3Action::PutObjectAction)
    );
    let refs = table_refs_response(&store, &metadata_backend, "warehouse", &namespace, "events")
        .await
        .expect("refs should load after delete");
    assert!(!refs.refs.contains_key("audit"));

    let main_delete: DeleteTableRefRequest =
        serde_json::from_value(serde_json::json!({ "force": true })).expect("main delete request should parse");
    let error = delete_table_ref_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        "main",
        main_delete,
    )
    .await
    .expect_err("main ref should remain protected");
    assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
}

#[test]
fn load_table_response_includes_rest_metadata_payload() {
    let metadata = serde_json::json!({
        "format-version": 2,
        "table-uuid": "table-uuid",
        "location": "s3://warehouse/tables/table-id",
        "metadata-log": [
            {
                "timestamp-ms": 1,
                "metadata-file": ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00000.metadata.json"
            },
            {
                "timestamp-ms": 2,
                "metadata-file": "s3://warehouse/external/metadata/00000.metadata.json"
            }
        ]
    });
    let response = load_table_response_from_entry(table_entry_for_credentials(), metadata);

    assert_eq!(
        response.metadata_location,
        "s3://warehouse/.rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json"
    );
    assert_eq!(
        response.metadata["metadata-log"][0]["metadata-file"],
        "s3://warehouse/.rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00000.metadata.json"
    );
    assert_eq!(
        response.metadata["metadata-log"][1]["metadata-file"],
        "s3://warehouse/external/metadata/00000.metadata.json"
    );
    assert!(response.storage_credentials.is_empty());
    assert_eq!(response.config.get("rustfs.credential-vending"), Some(&"unsupported".to_string()));
    assert_eq!(
        response.config.get("rustfs.credential-vending-reason"),
        Some(&"temporary-credentials-not-implemented".to_string())
    );
    assert_eq!(response.config.get("rustfs.credential-scope"), Some(&"table-prefix".to_string()));
    assert_eq!(
        response.config.get("rustfs.credential-scope-prefix"),
        Some(&"s3://warehouse/tables/table-id".to_string())
    );
    assert_eq!(
        response.config.get("rustfs.credential-mode"),
        Some(&"client-provided-s3-credentials-required".to_string())
    );
    assert!(!response.config.contains_key("s3.access-key-id"));
    assert!(!response.config.contains_key("s3.secret-access-key"));
    assert!(!response.config.contains_key("s3.session-token"));
}

#[test]
fn load_table_response_preserves_format_v4_relative_metadata_log() {
    let metadata = serde_json::json!({
        "format-version": 4,
        "table-uuid": "table-uuid",
        "metadata-log": [
            {
                "timestamp-ms": 1,
                "metadata-file": "metadata/00000.metadata.json"
            },
            {
                "timestamp-ms": 2,
                "metadata-file": ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00000.metadata.json"
            }
        ]
    });

    let response = load_table_response_from_entry(table_entry_for_credentials(), metadata);

    assert_eq!(response.metadata["metadata-log"][0]["metadata-file"], "metadata/00000.metadata.json");
    assert_eq!(
        response.metadata["metadata-log"][1]["metadata-file"],
        "s3://warehouse/.rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00000.metadata.json"
    );
}

#[test]
fn load_table_snapshot_selection_validates_and_filters_refs() {
    assert_eq!(
        rest_table_snapshot_selection_from_query(&"/".parse().expect("URI should parse"))
            .expect("omitted snapshots selection should parse"),
        RestTableSnapshotSelection::All
    );
    assert_eq!(
        rest_table_snapshot_selection_from_query(&"/?snapshots=all".parse().expect("URI should parse"))
            .expect("all snapshots selection should parse"),
        RestTableSnapshotSelection::All
    );
    assert_eq!(
        rest_table_snapshot_selection_from_query(&"/?snapshots=refs".parse().expect("URI should parse"))
            .expect("referenced snapshots selection should parse"),
        RestTableSnapshotSelection::Refs
    );
    for uri in ["/?snapshots=unknown", "/?snapshots=all&snapshots=refs"] {
        let error = rest_table_snapshot_selection_from_query(&uri.parse().expect("URI should parse"))
            .expect_err("invalid snapshots selections must fail");
        assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()));
    }

    let metadata = serde_json::json!({
        "snapshots": [
            {"snapshot-id": 1},
            {"snapshot-id": 2},
            {"snapshot-id": 3}
        ],
        "refs": {
            "audit": {"type": "tag", "snapshot-id": 1},
            "main": {"type": "branch", "snapshot-id": 3}
        }
    });
    let mut all = metadata.clone();
    apply_rest_table_snapshot_selection(&mut all, RestTableSnapshotSelection::All);
    assert_eq!(all["snapshots"].as_array().map(Vec::len), Some(3));

    let mut referenced = metadata;
    apply_rest_table_snapshot_selection(&mut referenced, RestTableSnapshotSelection::Refs);
    assert_eq!(
        referenced["snapshots"]
            .as_array()
            .expect("snapshots should remain an array")
            .iter()
            .filter_map(|snapshot| snapshot["snapshot-id"].as_i64())
            .collect::<Vec<_>>(),
        vec![1, 3]
    );

    let mut implicit_main = serde_json::json!({
        "current-snapshot-id": 2,
        "snapshots": [
            {"snapshot-id": 1},
            {"snapshot-id": 2}
        ]
    });
    apply_rest_table_snapshot_selection(&mut implicit_main, RestTableSnapshotSelection::Refs);
    assert_eq!(
        implicit_main["snapshots"]
            .as_array()
            .expect("snapshots should remain an array")
            .iter()
            .filter_map(|snapshot| snapshot["snapshot-id"].as_i64())
            .collect::<Vec<_>>(),
        vec![2]
    );
}

#[test]
fn table_metadata_location_for_catalog_accepts_only_the_table_bucket() {
    let object_key = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json";

    assert_eq!(
        table_metadata_location_for_catalog("warehouse", &format!("s3://warehouse/{object_key}"))
            .expect("same-bucket metadata location should normalize"),
        object_key
    );
    assert!(table_metadata_location_for_catalog("warehouse", &format!("s3://other/{object_key}")).is_err());
}

fn table_entry_for_credentials() -> crate::table_catalog::TableEntry {
    crate::table_catalog::TableEntry {
        vector_head_binding: None,
        vector_index_definition: None,
        vector_maintenance_binding: None,
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: "warehouse".to_string(),
        namespace: "analytics".to_string(),
        table: "events".to_string(),
        table_id: "table-id".to_string(),
        table_uuid: "table-uuid".to_string(),
        format: "ICEBERG".to_string(),
        format_version: 2,
        warehouse_location: "s3://warehouse/tables/table-id".to_string(),
        metadata_location: ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json"
            .to_string(),
        version_token: "token-v1".to_string(),
        generation: 1,
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties: BTreeMap::new(),
        created_at: None,
        updated_at: None,
    }
}

#[tokio::test]
async fn disabled_table_credential_issuer_keeps_credentials_empty() {
    let issuer = DisabledTableCredentialIssuer;
    let response = load_credentials_response_from_entry(&table_entry_for_credentials(), &serde_json::Value::Null, &issuer, None)
        .await
        .expect("disabled issuer should build an empty response");

    assert!(response.storage_credentials.is_empty());
    assert_eq!(
        response.config.get(CREDENTIAL_VENDING_CONFIG_KEY),
        Some(&CREDENTIAL_VENDING_UNSUPPORTED.to_string())
    );
    assert_eq!(
        response.config.get(CREDENTIAL_MODE_CONFIG_KEY),
        Some(&CREDENTIAL_MODE_CLIENT_PROVIDED.to_string())
    );
    assert_eq!(
        response.config.get(CREDENTIAL_VENDING_REASON_CONFIG_KEY),
        Some(&"credential-vending-disabled".to_string())
    );
}

#[tokio::test]
async fn disabled_table_credential_issuer_skips_scope_validation() {
    let issuer = DisabledTableCredentialIssuer;
    let mut entry = table_entry_for_credentials();
    entry.warehouse_location = "s3://warehouse/".to_string();

    let response = load_credentials_response_from_entry(&entry, &serde_json::Value::Null, &issuer, None)
        .await
        .expect("disabled issuer should not validate credential scopes");

    assert!(response.storage_credentials.is_empty());
    assert_eq!(
        response.config.get(CREDENTIAL_VENDING_CONFIG_KEY),
        Some(&CREDENTIAL_VENDING_UNSUPPORTED.to_string())
    );
    assert!(!response.config.contains_key(CREDENTIAL_SCOPE_PREFIX_CONFIG_KEY));
}

struct UnavailableTableCredentialIssuer;

#[async_trait::async_trait]
impl TableCredentialIssuer for UnavailableTableCredentialIssuer {
    async fn issue_table_credentials(
        &self,
        request: TableCredentialIssueRequest<'_>,
    ) -> S3Result<Option<IssuedTableCredentials>> {
        assert_eq!(request.scope_prefix, "s3://warehouse/tables/table-id/");
        Ok(None)
    }
}

#[tokio::test]
async fn unavailable_table_credential_issuer_reports_fallback_scope() {
    let issuer = UnavailableTableCredentialIssuer;
    let response =
        load_credentials_response_from_entry(&table_entry_for_credentials(), &table_metadata_for_credentials(), &issuer, None)
            .await
            .expect("unavailable issuer should build a fallback response");

    assert!(response.storage_credentials.is_empty());
    assert_eq!(
        response.config.get(CREDENTIAL_VENDING_CONFIG_KEY),
        Some(&CREDENTIAL_VENDING_UNSUPPORTED.to_string())
    );
    assert_eq!(
        response.config.get(CREDENTIAL_MODE_CONFIG_KEY),
        Some(&CREDENTIAL_MODE_CLIENT_PROVIDED.to_string())
    );
    assert_eq!(
        response.config.get(CREDENTIAL_VENDING_REASON_CONFIG_KEY),
        Some(&CREDENTIAL_VENDING_UNSUPPORTED_REASON.to_string())
    );
    assert_eq!(
        response.config.get(CREDENTIAL_SCOPE_CONFIG_KEY),
        Some(&CREDENTIAL_SCOPE_TABLE_PREFIX.to_string())
    );
    assert_eq!(
        response.config.get(CREDENTIAL_SCOPE_PREFIX_CONFIG_KEY),
        Some(&"s3://warehouse/tables/table-id/".to_string())
    );
}

struct TestTableCredentialIssuer;

fn table_metadata_for_credentials() -> serde_json::Value {
    test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id")
}

#[derive(Default)]
struct RecordingTableCredentialIssuer {
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl TableCredentialIssuer for RecordingTableCredentialIssuer {
    async fn issue_table_credentials(
        &self,
        request: TableCredentialIssueRequest<'_>,
    ) -> S3Result<Option<IssuedTableCredentials>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            request.scope_prefix,
            format!("{}/", request.entry.warehouse_location.trim_end_matches('/'))
        );
        assert_eq!(
            request.metadata_object,
            crate::table_catalog::table_catalog_object_key_from_location(
                &request.entry.table_bucket,
                &request.entry.metadata_location,
            )
            .expect("metadata must belong to the table bucket")
        );
        Ok(Some(IssuedTableCredentials {
            access_key_id: "temporary-access-key".to_string(),
            secret_access_key: "temporary-secret-key".to_string(),
            session_token: "temporary-session-token".to_string(),
            expiration: OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("test timestamp should be valid"),
        }))
    }
}

#[async_trait::async_trait]
impl TableCredentialIssuer for TestTableCredentialIssuer {
    async fn issue_table_credentials(
        &self,
        request: TableCredentialIssueRequest<'_>,
    ) -> S3Result<Option<IssuedTableCredentials>> {
        assert_eq!(request.entry.table_bucket, "warehouse");
        assert_eq!(request.scope_prefix, "s3://warehouse/tables/table-id/");
        assert_eq!(request.object_prefix, "tables/table-id/");
        assert_eq!(
            request.metadata_object,
            ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json"
        );
        Ok(Some(IssuedTableCredentials {
            access_key_id: "temporary-access-key".to_string(),
            secret_access_key: "temporary-secret-key".to_string(),
            session_token: "temporary-session-token".to_string(),
            expiration: OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("test timestamp should be valid"),
        }))
    }
}

#[tokio::test]
async fn credential_issuer_returns_temporary_scoped_storage_credentials() {
    let issuer = TestTableCredentialIssuer;
    let principal = rustfs_credentials::Credentials {
        access_key: "parent-access-key".to_string(),
        secret_key: "parent-secret-key".to_string(),
        ..Default::default()
    };

    let response = load_credentials_response_from_entry(
        &table_entry_for_credentials(),
        &table_metadata_for_credentials(),
        &issuer,
        Some(&principal),
    )
    .await
    .expect("issuer should build a scoped credential response");

    assert_eq!(
        response.config.get(CREDENTIAL_VENDING_CONFIG_KEY),
        Some(&CREDENTIAL_VENDING_SUPPORTED.to_string())
    );
    assert_eq!(
        response.config.get(CREDENTIAL_MODE_CONFIG_KEY),
        Some(&CREDENTIAL_MODE_CATALOG_VENDED.to_string())
    );
    assert!(!response.config.contains_key(S3_ACCESS_KEY_ID_CONFIG_KEY));
    assert!(!response.config.contains_key(S3_SECRET_ACCESS_KEY_CONFIG_KEY));
    assert!(!response.config.contains_key(S3_SESSION_TOKEN_CONFIG_KEY));
    assert_eq!(response.storage_credentials.len(), 2);
    assert_eq!(response.storage_credentials[0].prefix, "s3://warehouse/tables/table-id/");
    assert_eq!(
        response.storage_credentials[1].prefix,
        "s3://warehouse/.rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json"
    );
    for credential in &response.storage_credentials {
        assert_eq!(credential.config.get("s3.access-key-id"), Some(&"temporary-access-key".to_string()));
        assert_eq!(credential.config.get("s3.secret-access-key"), Some(&"temporary-secret-key".to_string()));
        assert_eq!(credential.config.get("s3.session-token"), Some(&"temporary-session-token".to_string()));
        assert_eq!(
            credential.config.get("rustfs.credential-mode"),
            Some(&"catalog-vended-temporary-credentials".to_string())
        );
        assert_eq!(credential.config.get("rustfs.credential-scope-prefix"), Some(&credential.prefix));
        assert_eq!(
            credential.config.get("rustfs.credential-expiration-unix-seconds"),
            Some(&"1800000000".to_string())
        );
        assert!(!credential.config.contains_key("rustfs.credential-vending-reason"));
    }
}

#[tokio::test]
async fn load_table_uses_the_shared_credential_vending_result() {
    let entry = table_entry_for_credentials();
    let metadata = table_metadata_for_credentials();
    let principal = rustfs_credentials::Credentials {
        access_key: "parent-access-key".to_string(),
        secret_key: "parent-secret-key".to_string(),
        ..Default::default()
    };
    let load_table = enrich_load_table_response_with_credentials(
        load_table_response_from_entry(entry.clone(), metadata),
        &entry,
        &TestTableCredentialIssuer,
        Some(&principal),
    )
    .await
    .expect("load table should include vended credentials");
    let credentials = load_credentials_response_from_entry(
        &entry,
        &table_metadata_for_credentials(),
        &TestTableCredentialIssuer,
        Some(&principal),
    )
    .await
    .expect("credentials endpoint should include vended credentials");

    assert_eq!(
        load_table.config.get(CREDENTIAL_VENDING_CONFIG_KEY),
        Some(&CREDENTIAL_VENDING_SUPPORTED.to_string())
    );
    assert_eq!(
        load_table.config.get(CREDENTIAL_MODE_CONFIG_KEY),
        Some(&CREDENTIAL_MODE_CATALOG_VENDED.to_string())
    );
    assert!(!load_table.config.contains_key(CREDENTIAL_VENDING_REASON_CONFIG_KEY));
    assert_eq!(
        load_table.config.get(CREDENTIAL_SCOPE_PREFIX_CONFIG_KEY),
        credentials.config.get(CREDENTIAL_SCOPE_PREFIX_CONFIG_KEY)
    );
    assert_eq!(
        serde_json::to_value(&load_table.storage_credentials).expect("load table credentials should serialize"),
        serde_json::to_value(&credentials.storage_credentials).expect("endpoint credentials should serialize")
    );
}

struct RefusingTableCredentialIssuer;

#[async_trait::async_trait]
impl TableCredentialIssuer for RefusingTableCredentialIssuer {
    async fn issue_table_credentials(
        &self,
        _request: TableCredentialIssueRequest<'_>,
    ) -> S3Result<Option<IssuedTableCredentials>> {
        Err(S3Error::with_message(
            S3ErrorCode::AccessDenied,
            "table credential issuer refused request",
        ))
    }
}

#[tokio::test]
async fn load_table_and_credentials_endpoint_propagate_issuer_refusal() {
    let entry = table_entry_for_credentials();
    let credentials_error =
        load_credentials_response_from_entry(&entry, &table_metadata_for_credentials(), &RefusingTableCredentialIssuer, None)
            .await
            .expect_err("credentials endpoint should propagate issuer refusal");
    let load_table_error = enrich_load_table_response_with_credentials(
        load_table_response_from_entry(entry.clone(), table_metadata_for_credentials()),
        &entry,
        &RefusingTableCredentialIssuer,
        None,
    )
    .await
    .expect_err("load table should propagate issuer refusal");

    assert_eq!(load_table_error.code(), credentials_error.code());
    assert_eq!(credentials_error.code(), &S3ErrorCode::AccessDenied);
    assert_eq!(load_table_error.status_code(), credentials_error.status_code());
    assert_eq!(load_table_error.message(), credentials_error.message());
}

#[tokio::test]
async fn credential_response_serializes_sensitive_config_only_inside_storage_credentials() {
    let issuer = TestTableCredentialIssuer;
    let response =
        load_credentials_response_from_entry(&table_entry_for_credentials(), &table_metadata_for_credentials(), &issuer, None)
            .await
            .expect("issuer should build a scoped credential response");

    let value = serde_json::to_value(&response).expect("credential response should serialize");

    assert_eq!(
        value["config"][CREDENTIAL_VENDING_CONFIG_KEY],
        serde_json::Value::String(CREDENTIAL_VENDING_SUPPORTED.to_string())
    );
    assert!(value["config"].get(S3_ACCESS_KEY_ID_CONFIG_KEY).is_none());
    assert!(value["config"].get(S3_SECRET_ACCESS_KEY_CONFIG_KEY).is_none());
    assert!(value["config"].get(S3_SESSION_TOKEN_CONFIG_KEY).is_none());
    assert_eq!(
        value["storage-credentials"][0]["config"][S3_ACCESS_KEY_ID_CONFIG_KEY],
        serde_json::Value::String("temporary-access-key".to_string())
    );
}

#[test]
fn credential_http_response_disables_caching() {
    let response = build_sensitive_json_response(StatusCode::OK, &serde_json::json!({"storage-credentials": []}))
        .expect("sensitive response should build");
    let (_, headers, _) = response.into_parts();

    assert_eq!(
        headers.get(http::header::CACHE_CONTROL),
        Some(&HeaderValue::from_static("no-store, private"))
    );
    assert_eq!(headers.get(http::header::PRAGMA), Some(&HeaderValue::from_static("no-cache")));
    assert_eq!(headers.get(http::header::EXPIRES), Some(&HeaderValue::from_static("0")));
}

#[tokio::test]
async fn credential_debug_output_redacts_secrets_and_tokens() {
    let response = load_credentials_response_from_entry(
        &table_entry_for_credentials(),
        &table_metadata_for_credentials(),
        &TestTableCredentialIssuer,
        None,
    )
    .await
    .expect("issuer should build a scoped credential response");
    let debug_output = format!("{response:?}");

    assert!(!debug_output.contains("temporary-access-key"));
    assert!(!debug_output.contains("temporary-secret-key"));
    assert!(!debug_output.contains("temporary-session-token"));
    assert!(debug_output.contains("[REDACTED]"));
}

#[test]
fn table_credentials_do_not_snapshot_parent_groups() {
    let principal = rustfs_credentials::Credentials {
        access_key: "parent-access-key".to_string(),
        groups: Some(vec!["analytics-writers".to_string()]),
        ..Default::default()
    };
    let mut credential = rustfs_credentials::Credentials::default();

    bind_table_credential_parent(&mut credential, &principal);

    assert_eq!(credential.parent_user, "parent-access-key");
    assert!(credential.groups.is_none());
}

#[tokio::test]
async fn table_credential_session_policy_is_limited_to_table_prefix() {
    let metadata_object = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json";
    let policy = table_credential_session_policy(&table_entry_for_credentials(), "tables/table-id/", metadata_object)
        .expect("table credential policy should build");
    let groups = None;
    let conditions = std::collections::HashMap::new();
    let claims = std::collections::HashMap::new();

    assert!(
        policy
            .is_allowed(&rustfs_policy::policy::Args {
                account: "temporary-access-key",
                groups: &groups,
                action: Action::S3Action(rustfs_policy::policy::action::S3Action::GetObjectAction),
                bucket: "warehouse",
                conditions: &conditions,
                is_owner: false,
                object: "tables/table-id/data/file.parquet",
                claims: &claims,
                deny_only: false,
            })
            .await
    );
    assert!(
        policy
            .is_allowed(&rustfs_policy::policy::Args {
                account: "temporary-access-key",
                groups: &groups,
                action: Action::S3Action(rustfs_policy::policy::action::S3Action::GetBucketLocationAction),
                bucket: "warehouse",
                conditions: &conditions,
                is_owner: false,
                object: "",
                claims: &claims,
                deny_only: false,
            })
            .await
    );
    assert!(
        policy
            .is_allowed(&rustfs_policy::policy::Args {
                account: "temporary-access-key",
                groups: &groups,
                action: Action::AdminAction(rustfs_policy::policy::action::AdminAction::SetTableMetadataAction),
                bucket: "warehouse",
                conditions: &conditions,
                is_owner: false,
                object: "namespaces/analytics/tables/events",
                claims: &claims,
                deny_only: false,
            })
            .await
    );
    assert!(
        policy
            .is_allowed(&rustfs_policy::policy::Args {
                account: "temporary-access-key",
                groups: &groups,
                action: Action::S3Action(rustfs_policy::policy::action::S3Action::GetObjectAction),
                bucket: "warehouse",
                conditions: &conditions,
                is_owner: false,
                object: metadata_object,
                claims: &claims,
                deny_only: false,
            })
            .await
    );
    assert!(
        !policy
            .is_allowed(&rustfs_policy::policy::Args {
                account: "temporary-access-key",
                groups: &groups,
                action: Action::S3Action(rustfs_policy::policy::action::S3Action::PutObjectAction),
                bucket: "warehouse",
                conditions: &conditions,
                is_owner: false,
                object: metadata_object,
                claims: &claims,
                deny_only: false,
            })
            .await
    );
    assert!(
        !policy
            .is_allowed(&rustfs_policy::policy::Args {
                account: "temporary-access-key",
                groups: &groups,
                action: Action::S3Action(rustfs_policy::policy::action::S3Action::DeleteObjectAction),
                bucket: "warehouse",
                conditions: &conditions,
                is_owner: false,
                object: metadata_object,
                claims: &claims,
                deny_only: false,
            })
            .await
    );
    assert!(
        !policy
            .is_allowed(&rustfs_policy::policy::Args {
                account: "temporary-access-key",
                groups: &groups,
                action: Action::S3Action(rustfs_policy::policy::action::S3Action::GetObjectAction),
                bucket: "warehouse",
                conditions: &conditions,
                is_owner: false,
                object: ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002.metadata.json",
                claims: &claims,
                deny_only: false,
            })
            .await
    );
    assert!(
        !policy
            .is_allowed(&rustfs_policy::policy::Args {
                account: "temporary-access-key",
                groups: &groups,
                action: Action::S3Action(rustfs_policy::policy::action::S3Action::GetObjectAction),
                bucket: "warehouse",
                conditions: &conditions,
                is_owner: false,
                object: "tables/other/data/file.parquet",
                claims: &claims,
                deny_only: false,
            })
            .await
    );
    assert!(
        !policy
            .is_allowed(&rustfs_policy::policy::Args {
                account: "temporary-access-key",
                groups: &groups,
                action: Action::S3Action(rustfs_policy::policy::action::S3Action::PutObjectAction),
                bucket: "other-warehouse",
                conditions: &conditions,
                is_owner: false,
                object: "tables/table-id/data/file.parquet",
                claims: &claims,
                deny_only: false,
            })
            .await
    );
}

#[tokio::test]
async fn table_credential_session_policy_includes_table_resource_actions() {
    let policy = table_credential_session_policy(
        &table_entry_for_credentials(),
        "tables/table-id/",
        ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json",
    )
    .expect("table credential policy should build");
    let groups = None;
    let conditions = std::collections::HashMap::new();
    let claims = std::collections::HashMap::new();

    assert!(
        policy
            .is_allowed(&rustfs_policy::policy::Args {
                account: "temporary-access-key",
                groups: &groups,
                action: Action::AdminAction(rustfs_policy::policy::action::AdminAction::GetTableMetadataAction),
                bucket: "warehouse",
                conditions: &conditions,
                is_owner: false,
                object: "namespaces/analytics/tables/events",
                claims: &claims,
                deny_only: false,
            })
            .await
    );
    assert!(
        !policy
            .is_allowed(&rustfs_policy::policy::Args {
                account: "temporary-access-key",
                groups: &groups,
                action: Action::AdminAction(rustfs_policy::policy::action::AdminAction::SetTableMetadataAction),
                bucket: "warehouse",
                conditions: &conditions,
                is_owner: false,
                object: "namespaces/analytics/tables/orders",
                claims: &claims,
                deny_only: false,
            })
            .await
    );
    assert!(
        !policy
            .is_allowed(&rustfs_policy::policy::Args {
                account: "temporary-access-key",
                groups: &groups,
                action: Action::AdminAction(rustfs_policy::policy::action::AdminAction::CreateTableAction),
                bucket: "warehouse",
                conditions: &conditions,
                is_owner: false,
                object: "namespaces/analytics/tables/events",
                claims: &claims,
                deny_only: false,
            })
            .await
    );
}

#[test]
fn table_credential_scope_rejects_cross_bucket_or_unsafe_prefix() {
    let mut entry = table_entry_for_credentials();
    entry.warehouse_location = "s3://other-warehouse/tables/table-id".to_string();
    assert!(table_credential_scope(&entry, &table_metadata_for_credentials()).is_err());

    let mut entry = table_entry_for_credentials();
    entry.warehouse_location = "s3://warehouse/tables/../table-id".to_string();
    assert!(table_credential_scope(&entry, &table_metadata_for_credentials()).is_err());

    let mut entry = table_entry_for_credentials();
    entry.warehouse_location = "s3://warehouse/.rustfs-table".to_string();
    assert!(table_credential_scope(&entry, &table_metadata_for_credentials()).is_err());

    let mut entry = table_entry_for_credentials();
    entry.metadata_location = "s3://other/.rustfs-table/metadata/00001.metadata.json".to_string();
    assert!(table_credential_scope(&entry, &table_metadata_for_credentials()).is_err());

    let mut entry = table_entry_for_credentials();
    entry.metadata_location =
        ".rustfs-table/warehouses/default/namespaces/analytics/tables/orders/metadata/00001.metadata.json".to_string();
    let foreign_metadata = test_table_metadata_json("orders-table-uuid", &entry.warehouse_location);
    assert!(table_credential_scope(&entry, &foreign_metadata).is_err());
}

#[test]
fn table_credential_scope_accepts_entry_relative_metadata_location() {
    let mut entry = table_entry_for_credentials();
    entry.metadata_location = "s3://warehouse/tables/table-id/metadata/v1.metadata.json".to_string();

    let scope = table_credential_scope(&entry, &table_metadata_for_credentials())
        .expect("entry-relative metadata should remain vendable");

    assert_eq!(scope.metadata_object, "tables/table-id/metadata/v1.metadata.json");
    assert_eq!(scope.metadata_scope_prefix, "s3://warehouse/tables/table-id/metadata/v1.metadata.json");
    table_credential_session_policy(&entry, &scope.warehouse_object_prefix, &scope.metadata_object)
        .expect("entry-relative metadata should produce a credential policy");
}

#[test]
fn vended_credential_delegation_requires_an_exact_comma_separated_token() {
    let mut headers = HeaderMap::new();
    assert!(!requests_vended_credentials(&headers));

    headers.append(ICEBERG_ACCESS_DELEGATION_HEADER, HeaderValue::from_static("remote-signing"));
    headers.append(ICEBERG_ACCESS_DELEGATION_HEADER, HeaderValue::from_static("unknown, vended-credentials"));
    assert!(requests_vended_credentials(&headers));

    let mut headers = HeaderMap::new();
    headers.insert(
        ICEBERG_ACCESS_DELEGATION_HEADER,
        HeaderValue::from_static("not-vended-credentials, VENDED-CREDENTIALS"),
    );
    assert!(!requests_vended_credentials(&headers));
}

#[test]
fn commit_table_request_uses_rest_commit_fields() {
    let request: RestCommitTableRequest = serde_json::from_value(serde_json::json!({
            "commit-id": "commit-1",
            "idempotency-key": "retry-1",
            "operation": "append",
            "expected-version-token": "token-v1",
            "expected-metadata-location": ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json",
            "new-metadata-location": ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002.metadata.json",
            "requirements": [
                {
                    "type": "assert-ref-snapshot-id",
                    "ref": "main",
                    "snapshot-id": 10
                }
            ],
            "updates": [],
            "writer": "pyiceberg"
        }))
        .expect("commit request should parse");

    assert_eq!(request.commit_id.as_deref(), Some("commit-1"));
    assert_eq!(request.idempotency_key.as_deref(), Some("retry-1"));
    assert_eq!(request.operation.as_deref(), Some("append"));
    assert_eq!(request.expected_version_token.as_deref(), Some("token-v1"));
    assert_eq!(
        request.new_metadata_location.as_deref(),
        Some(".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002.metadata.json")
    );
    assert_eq!(request.requirements.len(), 1);
    assert_eq!(request.writer.as_deref(), Some("pyiceberg"));
}

#[test]
fn rest_commit_item_counts_are_bounded_before_processing() {
    let allowed = vec![serde_json::Value::Null; TABLE_CATALOG_COMMIT_REQUIREMENT_MAX_COUNT];
    validate_rest_commit_item_counts(&allowed, &[]).expect("the documented requirement limit should be accepted");
    let too_many_requirements = vec![serde_json::Value::Null; TABLE_CATALOG_COMMIT_REQUIREMENT_MAX_COUNT + 1];
    assert_eq!(
        validate_rest_commit_item_counts(&too_many_requirements, &[])
            .expect_err("excess requirements must be rejected")
            .code(),
        &S3ErrorCode::InvalidRequest
    );
    let too_many_updates = vec![serde_json::Value::Null; TABLE_CATALOG_COMMIT_UPDATE_MAX_COUNT + 1];
    assert_eq!(
        validate_rest_commit_item_counts(&[], &too_many_updates)
            .expect_err("excess updates must be rejected")
            .code(),
        &S3ErrorCode::InvalidRequest
    );
}

fn trusted_table_commit_backend(
    backend: &TestTableCatalogObjectBackend,
) -> TableCommitObjectBackend<TestTableCatalogObjectBackend> {
    TableCommitObjectBackend::trusted(backend.clone())
}

fn test_snapshot_object_key(bucket: &str, location: &str) -> String {
    crate::table_catalog::table_catalog_object_key_from_location(bucket, location)
        .expect("test snapshot object location should be valid")
}

fn test_parquet_i32_bytes(values: &[i32]) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(Arc::clone(&schema) as SchemaRef, vec![Arc::new(Int32Array::from(values.to_vec()))])
        .expect("parquet test batch should build");
    let mut bytes = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).expect("parquet writer should build");
        writer.write(&batch).expect("parquet batch should write");
        writer.close().expect("parquet writer should close");
    }
    bytes
}

async fn seed_test_manifest_list(
    backend: &TestTableCatalogObjectBackend,
    bucket: &str,
    manifest_list_location: &str,
    manifest_locations: &[&str],
    sequence_number: i64,
    snapshot_id: i64,
) {
    let manifest_list_key = test_snapshot_object_key(bucket, manifest_list_location);
    let mut manifests = Vec::with_capacity(manifest_locations.len());
    for manifest_location in manifest_locations {
        let manifest_key = test_snapshot_object_key(bucket, manifest_location);
        let manifest_length = backend
            .state
            .lock()
            .await
            .objects
            .get(&(bucket.to_string(), manifest_key))
            .map(|object| object.data.len())
            .expect("test manifest must be seeded before its manifest list");
        manifests.push((*manifest_location, manifest_length));
    }
    backend
        .put_bytes(
            bucket,
            &manifest_list_key,
            test_manifest_list_avro_bytes(&manifests, sequence_number, snapshot_id),
        )
        .await;
}

async fn seed_test_manifest_list_entries(
    backend: &TestTableCatalogObjectBackend,
    bucket: &str,
    manifest_list_location: &str,
    manifest_entries: &[(&str, i64, i64)],
) {
    let manifest_list_key = test_snapshot_object_key(bucket, manifest_list_location);
    let mut manifests = Vec::with_capacity(manifest_entries.len());
    for (manifest_location, sequence_number, snapshot_id) in manifest_entries {
        let manifest_key = test_snapshot_object_key(bucket, manifest_location);
        let manifest_length = backend
            .state
            .lock()
            .await
            .objects
            .get(&(bucket.to_string(), manifest_key))
            .map(|object| object.data.len())
            .expect("test manifest must be seeded before its manifest list");
        manifests.push((*manifest_location, manifest_length, *sequence_number, *snapshot_id));
    }
    backend
        .put_bytes(bucket, &manifest_list_key, test_manifest_list_avro_entries(&manifests))
        .await;
}

async fn seed_test_snapshot_manifest(
    backend: &TestTableCatalogObjectBackend,
    bucket: &str,
    manifest_list_location: &str,
    snapshot_id: i64,
    sequence_number: i64,
    files: &[(&str, i32, i32, i64, i64)],
) {
    let manifest_location = manifest_list_location
        .rsplit_once('/')
        .map(|(prefix, name)| format!("{prefix}/manifest-{name}"))
        .expect("manifest list location should include a file name");
    let manifest_key = test_snapshot_object_key(bucket, &manifest_location);
    let manifest_list_key = test_snapshot_object_key(bucket, manifest_list_location);
    let manifest_bytes = test_manifest_avro_bytes(files);
    backend
        .put_bytes(
            bucket,
            &manifest_list_key,
            test_manifest_list_avro_bytes(&[(&manifest_location, manifest_bytes.len())], sequence_number, snapshot_id),
        )
        .await;
    backend.put_bytes(bucket, &manifest_key, manifest_bytes).await;
    seed_test_manifest_data_files(backend, bucket, files).await;
}

async fn seed_test_manifest_with_nullable_sequences(
    backend: &TestTableCatalogObjectBackend,
    bucket: &str,
    manifest_location: &str,
    files: &[(&str, i32, i32, i64, Option<i64>)],
) {
    let manifest_key = test_snapshot_object_key(bucket, manifest_location);
    backend
        .put_bytes(bucket, &manifest_key, test_manifest_avro_bytes_with_nullable_sequences(files))
        .await;
    let data_files = files
        .iter()
        .map(|(file_path, content, status, snapshot_id, sequence_number)| {
            (*file_path, *content, *status, *snapshot_id, sequence_number.unwrap_or_default())
        })
        .collect::<Vec<_>>();
    seed_test_manifest_data_files(backend, bucket, &data_files).await;
}

async fn seed_test_manifest(
    backend: &TestTableCatalogObjectBackend,
    bucket: &str,
    manifest_location: &str,
    files: &[(&str, i32, i32, i64, i64)],
) {
    let manifest_key = test_snapshot_object_key(bucket, manifest_location);
    backend
        .put_bytes(bucket, &manifest_key, test_manifest_avro_bytes(files))
        .await;
    seed_test_manifest_data_files(backend, bucket, files).await;
}

async fn seed_test_manifest_data_files(
    backend: &TestTableCatalogObjectBackend,
    bucket: &str,
    files: &[(&str, i32, i32, i64, i64)],
) {
    for (file_path, _, status, _, _) in files {
        if *status != 2 {
            let object_key = test_snapshot_object_key(bucket, file_path);
            backend.put_bytes(bucket, &object_key, b"data".to_vec()).await;
        }
    }
}

fn staged_events_create_request() -> CreateTableRequest {
    serde_json::from_value(serde_json::json!({
        "name": "events",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "payload", "required": false, "type": "string"}
            ]
        },
        "stage-create": true,
        "properties": {"write.format.default": "parquet"}
    }))
    .expect("staged create table request should parse")
}

fn staged_create_commit_request(
    staged_metadata: &serde_json::Value,
    additional_updates: impl IntoIterator<Item = serde_json::Value>,
) -> RestCommitTableRequest {
    let mut updates = vec![
        serde_json::json!({
            "action": "assign-uuid",
            "uuid": staged_metadata["table-uuid"]
        }),
        serde_json::json!({
            "action": "upgrade-format-version",
            "format-version": staged_metadata["format-version"]
        }),
        serde_json::json!({
            "action": "add-schema",
            "schema": staged_metadata["schemas"][0]
        }),
        serde_json::json!({"action": "set-current-schema", "schema-id": -1}),
        serde_json::json!({
            "action": "add-spec",
            "spec": staged_metadata["partition-specs"][0]
        }),
        serde_json::json!({"action": "set-default-spec", "spec-id": -1}),
        serde_json::json!({
            "action": "add-sort-order",
            "sort-order": staged_metadata["sort-orders"][0]
        }),
        serde_json::json!({"action": "set-default-sort-order", "sort-order-id": -1}),
        serde_json::json!({
            "action": "set-location",
            "location": staged_metadata["location"]
        }),
        serde_json::json!({
            "action": "set-properties",
            "updates": staged_metadata["properties"]
        }),
    ];
    updates.extend(additional_updates);
    serde_json::from_value(serde_json::json!({
        "requirements": [{"type": "assert-create"}],
        "updates": updates
    }))
    .expect("staged create commit request should parse")
}

async fn create_standard_events_table<S>(
    store: &S,
    metadata_backend: &TestTableCatalogObjectBackend,
    namespace: &crate::table_catalog::Namespace,
) -> RestLoadTableResponse
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    ensure_table_bucket_entry(store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: namespace.public_name().split('.').map(str::to_string).collect(),
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let create_request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {
                    "id": 1,
                    "name": "id",
                    "required": true,
                    "type": "long"
                }
            ]
        }
    }))
    .expect("standard create table request should parse");
    let commit_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let response = create_table_response(store, &commit_backend, "warehouse", namespace, create_request, true)
        .await
        .expect("table should be created");
    RestLoadTableResponse {
        metadata_location: response
            .metadata_location
            .expect("direct create should return metadata location"),
        metadata: response.metadata,
        config: response.config,
        storage_credentials: response.storage_credentials,
    }
}

async fn create_standard_recent_events_view<S>(
    store: &S,
    metadata_backend: &TestTableCatalogObjectBackend,
    namespace: &crate::table_catalog::Namespace,
) -> RestLoadViewResponse
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    ensure_table_bucket_entry(store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    if store
        .get_namespace("warehouse", &namespace.public_name())
        .await
        .expect("namespace lookup should succeed")
        .is_none()
    {
        create_namespace_response(
            store,
            "warehouse",
            CreateNamespaceRequest {
                namespace: namespace.public_name().split('.').map(str::to_string).collect(),
                properties: BTreeMap::new(),
            },
            true,
        )
        .await
        .expect("namespace should be created");
    }
    let request: CreateViewRequest = serde_json::from_value(serde_json::json!({
        "name": "recent_events",
        "schema": {"type": "struct", "fields": []},
        "view-version": {
            "version-id": 1,
            "timestamp-ms": 1,
            "schema-id": 0,
            "summary": {},
            "default-namespace": ["analytics"],
            "representations": [{"type": "sql", "sql": "SELECT 1", "dialect": "spark"}]
        },
        "properties": {}
    }))
    .expect("standard create view request should parse");
    let publication_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    create_view_response(store, &publication_backend, "warehouse", namespace, request, true)
        .await
        .expect("view should be created")
}

fn standard_property_commit_request(commit_id: &str, table_uuid: &str, owner: &str) -> RestCommitTableRequest {
    serde_json::from_value(serde_json::json!({
        "commit-id": commit_id,
        "requirements": [{"type": "assert-table-uuid", "uuid": table_uuid}],
        "updates": [{"action": "set-properties", "updates": {"owner": owner}}]
    }))
    .expect("property commit request should parse")
}

async fn standard_commit_foreign_primary_fixture() -> (
    TestTableCatalogStore,
    TestTableCatalogObjectBackend,
    crate::table_catalog::Namespace,
    crate::table_catalog::TableEntry,
    serde_json::Value,
    RestCommitTableRequest,
    String,
) {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let current = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let current_metadata = read_table_metadata_json(&metadata_backend, "warehouse", &current.metadata_location)
        .await
        .expect("current metadata should load");
    let commit_id = "11111111-1111-4111-8111-111111111111";
    let request = standard_property_commit_request(commit_id, &current.table_uuid, "target");
    let primary_location =
        crate::table_catalog::table_metadata_file_path_for_entry(&current, &next_metadata_file_name(2, commit_id))
            .expect("primary metadata path should be valid");
    let mut foreign_metadata = current_metadata.clone();
    foreign_metadata["table-uuid"] = serde_json::Value::String(Uuid::new_v4().to_string());
    metadata_backend
        .put_json("warehouse", &primary_location, foreign_metadata)
        .await;
    let fallback_location = crate::table_catalog::table_metadata_file_path_for_entry(
        &current,
        &table_scoped_metadata_file_name(2, &current.table_id, commit_id),
    )
    .expect("fallback metadata path should be valid");
    (store, metadata_backend, namespace, current, current_metadata, request, fallback_location)
}

async fn standard_commit_primary_fixture(
    persisted_owner: &str,
    requested_owner: &str,
) -> (
    TestTableCatalogStore,
    TestTableCatalogObjectBackend,
    crate::table_catalog::Namespace,
    crate::table_catalog::TableEntry,
    RestCommitTableRequest,
    String,
    String,
) {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let current = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let current_metadata = read_table_metadata_json(&metadata_backend, "warehouse", &current.metadata_location)
        .await
        .expect("current metadata should load");
    let commit_id = "11111111-1111-4111-8111-111111111111";
    let persisted_request = standard_property_commit_request(commit_id, &current.table_uuid, persisted_owner);
    let requested = standard_property_commit_request(commit_id, &current.table_uuid, requested_owner);
    let previous_metadata_location = table_metadata_location_for_client("warehouse", &current.metadata_location);
    let timestamp_ms = current_metadata["last-updated-ms"]
        .as_i64()
        .expect("current metadata should include last-updated-ms")
        .saturating_add(1);
    let persisted_metadata =
        apply_table_commit_updates_at(current_metadata, &persisted_request.updates, &previous_metadata_location, timestamp_ms)
            .expect("persisted metadata should build");
    let primary_location =
        crate::table_catalog::table_metadata_file_path_for_entry(&current, &next_metadata_file_name(2, commit_id))
            .expect("primary metadata path should be valid");
    metadata_backend
        .put_json("warehouse", &primary_location, persisted_metadata)
        .await;
    let fallback_location = crate::table_catalog::table_metadata_file_path_for_entry(
        &current,
        &table_scoped_metadata_file_name(2, &current.table_id, commit_id),
    )
    .expect("fallback metadata path should be valid");
    (
        store,
        metadata_backend,
        namespace,
        current,
        requested,
        primary_location,
        fallback_location,
    )
}

async fn assert_events_table_entry_unchanged(store: &TestTableCatalogStore, expected: &crate::table_catalog::TableEntry) {
    let actual = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    assert_eq!(actual.metadata_location, expected.metadata_location);
    assert_eq!(actual.generation, expected.generation);
    assert_eq!(actual.version_token, expected.version_token);
}

async fn seed_events_registration_target<S>(
    store: &S,
    metadata_backend: &TestTableCatalogObjectBackend,
) -> (crate::table_catalog::Namespace, String)
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let metadata_location =
        ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json".to_string();
    metadata_backend
        .put_json(
            "warehouse",
            &metadata_location,
            test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    (namespace, metadata_location)
}

async fn seed_object_table_for_metadata_maintenance(
    store: &crate::table_catalog::ObjectTableCatalogStore<TestTableCatalogObjectBackend>,
    backend: &TestTableCatalogObjectBackend,
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    table: &crate::table_catalog::IdentifierSegment,
    current_metadata_location: String,
) {
    store
        .put_table_bucket(crate::table_catalog::TableBucketEntry {
            vector_bucket_binding: None,
            version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
            table_bucket: bucket.to_string(),
            catalog_type: crate::table_catalog::TABLE_BUCKET_CATALOG_TYPE.to_string(),
            warehouse_root: format!("s3://{bucket}/"),
            state: crate::table_catalog::TableCatalogEntryState::Active,
            properties: BTreeMap::new(),
            active_rename_id: None,
            created_at: None,
            updated_at: None,
        })
        .await
        .expect("table bucket entry should seed");
    store
        .create_namespace(crate::table_catalog::NamespaceEntry {
            version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
            table_bucket: bucket.to_string(),
            namespace: namespace.public_name(),
            namespace_id: namespace.storage_id(),
            state: crate::table_catalog::TableCatalogEntryState::Active,
            properties: BTreeMap::new(),
            created_at: None,
            updated_at: None,
        })
        .await
        .expect("namespace entry should seed");
    store
        .create_table(crate::table_catalog::TableEntry {
            vector_head_binding: None,
            vector_index_definition: None,
            vector_maintenance_binding: None,
            version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
            table_bucket: bucket.to_string(),
            namespace: namespace.public_name(),
            table: table.as_str().to_string(),
            table_id: "table-id".to_string(),
            table_uuid: "table-uuid".to_string(),
            format: "ICEBERG".to_string(),
            format_version: 2,
            warehouse_location: format!("s3://{bucket}/tables/table-id"),
            metadata_location: current_metadata_location,
            version_token: "token-v1".to_string(),
            generation: 1,
            state: crate::table_catalog::TableCatalogEntryState::Active,
            properties: BTreeMap::new(),
            created_at: None,
            updated_at: None,
        })
        .await
        .expect("table entry should seed");
    backend
        .put_json(bucket, "unrelated/ignored.json", serde_json::json!({}))
        .await;
}

#[tokio::test]
async fn ensure_table_bucket_entry_seeds_enabled_bucket_before_namespace_create() {
    let store = TestTableCatalogStore::default();

    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    let table_bucket = store
        .get_table_bucket("warehouse")
        .await
        .expect("table bucket lookup should succeed")
        .expect("table bucket entry should exist");

    assert_eq!(table_bucket.table_bucket, "warehouse");
    assert_eq!(table_bucket.catalog_type, crate::table_catalog::TABLE_BUCKET_CATALOG_TYPE);
    assert_eq!(table_bucket.warehouse_root, "s3://warehouse/");
}

#[tokio::test]
async fn ensure_table_bucket_entry_rejects_bucket_without_table_marker() {
    let store = TestTableCatalogStore::default();

    assert!(ensure_table_bucket_entry(&store, "warehouse", false).await.is_err());
    assert!(
        store
            .get_table_bucket("warehouse")
            .await
            .expect("table bucket lookup should succeed")
            .is_none()
    );
}

#[tokio::test]
async fn ensure_table_bucket_entry_propagates_catalog_entry_failure() {
    let store = TestTableCatalogStore::default();
    *store.fail_put_table_bucket.lock().await = true;

    assert!(ensure_table_bucket_entry(&store, "warehouse", true).await.is_err());
    assert!(
        store
            .get_table_bucket("warehouse")
            .await
            .expect("table bucket lookup should succeed")
            .is_none()
    );
    assert!(!*store.fail_put_table_bucket.lock().await);
}

#[tokio::test]
async fn namespace_helpers_call_catalog_store() {
    let store = TestTableCatalogStore::default();
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    let create = create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::from([("owner".to_string(), "lakehouse".to_string())]),
        },
        true,
    )
    .await
    .expect("namespace should be created");

    assert_eq!(create.namespace, vec!["analytics".to_string()]);
    assert_eq!(create.properties.get("owner").map(String::as_str), Some("lakehouse"));

    let unpaginated_uri = "/".parse::<http::Uri>().expect("list URI should parse");
    let list = list_namespaces_response(&store, "warehouse", None, &unpaginated_uri)
        .await
        .expect("namespace list should load");
    assert_eq!(list.namespaces, vec![vec!["analytics".to_string()]]);

    let update = update_namespace_properties_response(
        &store,
        "warehouse",
        &crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse"),
        UpdateNamespacePropertiesRequest {
            removals: vec!["owner".to_string(), "missing".to_string()],
            updates: BTreeMap::from([("retention".to_string(), "30d".to_string())]),
        },
    )
    .await
    .expect("namespace properties should update");
    assert_eq!(update.updated, vec!["retention".to_string()]);
    assert_eq!(update.removed, vec!["owner".to_string()]);
    assert_eq!(update.missing, vec!["missing".to_string()]);
    let updated = get_namespace_response(
        &store,
        "warehouse",
        &crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse"),
    )
    .await
    .expect("updated namespace should load");
    assert_eq!(updated.properties.get("retention").map(String::as_str), Some("30d"));
    assert!(!updated.properties.contains_key("owner"));

    drop_namespace_in_store(&store, "warehouse", "analytics")
        .await
        .expect("namespace should drop");
    let list = list_namespaces_response(&store, "warehouse", None, &unpaginated_uri)
        .await
        .expect("namespace list should load after drop");
    assert!(list.namespaces.is_empty());
}

#[tokio::test]
#[serial_test::serial]
async fn namespace_property_handler_updates_object_backed_catalog_and_maps_errors() {
    use crate::admin::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    temp_env::async_with_vars(
        [(
            crate::table_catalog::ENV_TABLE_CATALOG_BACKING,
            Some(crate::table_catalog::TABLE_CATALOG_BACKING_OBJECT),
        )],
        async {
            let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let bucket = format!("namespace-properties-{}", Uuid::new_v4().simple());
            object_store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("table bucket should be created");
            enable_table_bucket_marker(&object_store, &bucket)
                .await
                .expect("table bucket marker should be enabled");

            rustfs_iam::store::object::ObjectStore::new(object_store.clone())
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("request IAM format should be seeded");
            let iam = rustfs_iam::build_iam_sys(object_store.clone())
                .await
                .expect("request IAM should initialize");
            let context = Arc::new(AppContext::new(
                object_store.clone(),
                Arc::new(RequestIam { handle: iam }),
                Arc::new(RequestKms),
            ));
            let root_access_key = "namespace-properties-root";
            let root_secret_key = "namespace-properties-root-secret";
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: root_access_key.to_string(),
                secret_key: root_secret_key.to_string(),
                status: "on".to_string(),
                ..Default::default()
            }));
            let slot = ServerContextSlot::new();
            assert!(slot.install(context.clone()));

            let backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new(object_store);
            let catalog = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
                backend.clone(),
                crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
            );
            catalog
                .put_table_bucket(table_bucket_entry_from_metadata_marker(&bucket))
                .await
                .expect("table bucket catalog entry should be seeded");
            let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
            let entry = crate::table_catalog::NamespaceEntry {
                version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
                table_bucket: bucket.clone(),
                namespace: namespace.public_name(),
                namespace_id: namespace.storage_id(),
                state: crate::table_catalog::TableCatalogEntryState::Active,
                properties: BTreeMap::from([("owner".to_string(), "lakehouse".to_string())]),
                created_at: None,
                updated_at: None,
            };
            catalog
                .create_namespace(entry.clone())
                .await
                .expect("namespace should be seeded");

            let request = |namespace: &str, body: serde_json::Value| {
                TestRequest::new(Method::POST, format!("/iceberg/v1/{bucket}/namespaces/{namespace}/properties"))
                    .extension(slot.clone())
                    .body(Body::from(serde_json::to_vec(&body).expect("request body should serialize")))
                    .credentials(root_access_key, root_secret_key, None)
                    .build()
            };
            let mut params_router = matchit::Router::new();
            params_router
                .insert("/iceberg/v1/{warehouse}/namespaces/{namespace}/properties", ())
                .expect("handler parameter route should register");
            let success_path = format!("/iceberg/v1/{bucket}/namespaces/analytics/properties");
            let params = params_router
                .at(&success_path)
                .expect("success handler parameters should match")
                .params;
            let response = RestUpdateNamespacePropertiesHandler {}
                .call(
                    request(
                        "analytics",
                        serde_json::json!({
                        "removals": ["owner", "missing"],
                        "updates": {"retention": "30d"}
                            }),
                    ),
                    params,
                )
                .await
                .expect("handler should update object-backed namespace properties");
            let (status, _, body) = response_parts(response).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&body).expect("response body should decode"),
                serde_json::json!({
                    "updated": ["retention"],
                    "removed": ["owner"],
                    "missing": ["missing"]
                })
            );
            let persisted = catalog
                .get_namespace(&bucket, &namespace.public_name())
                .await
                .expect("updated namespace should load")
                .expect("updated namespace should remain");
            assert_eq!(persisted.properties.get("retention").map(String::as_str), Some("30d"));
            assert!(!persisted.properties.contains_key("owner"));

            let missing_path = format!("/iceberg/v1/{bucket}/namespaces/missing/properties");
            let params = params_router
                .at(&missing_path)
                .expect("missing handler parameters should match")
                .params;
            let missing = RestUpdateNamespacePropertiesHandler {}
                .call(request("missing", serde_json::json!({"updates": {"owner": "platform"}})), params)
                .await
                .expect_err("missing namespace should fail");
            assert_eq!(missing.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_NO_SUCH_NAMESPACE.into()));
            assert_eq!(missing.status_code(), Some(StatusCode::NOT_FOUND));

            let corrupt = crate::table_catalog::Namespace::parse("corrupt").expect("namespace should parse");
            let corrupt_path = crate::table_catalog::TableCatalogObjectPaths::default().namespace_entry_path(&bucket, &corrupt);
            backend
                .put_object(
                    crate::admin::storage_api::RUSTFS_META_BUCKET,
                    &corrupt_path,
                    b"{".to_vec(),
                    crate::table_catalog::TableCatalogPutPrecondition::Any,
                )
                .await
                .expect("corrupt namespace entry should be seeded");
            let corrupt_request_path = format!("/iceberg/v1/{bucket}/namespaces/corrupt/properties");
            let params = params_router
                .at(&corrupt_request_path)
                .expect("corrupt handler parameters should match")
                .params;
            let corrupt = RestUpdateNamespacePropertiesHandler {}
                .call(request("corrupt", serde_json::json!({"updates": {"owner": "platform"}})), params)
                .await
                .expect_err("corrupt namespace should fail");
            assert_eq!(corrupt.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()));
            assert_eq!(corrupt.status_code(), Some(StatusCode::BAD_REQUEST));
        },
    )
    .await;
}

#[tokio::test]
async fn table_helpers_call_catalog_store() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");

    let metadata_location = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json";
    metadata_backend
        .put_json(
            "warehouse",
            metadata_location,
            test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    let register = register_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        RegisterTableRequest {
            name: "events".to_string(),
            metadata_location: metadata_location.to_string(),
            overwrite: false,
        },
        true,
    )
    .await
    .expect("table should register");

    let client_metadata_location = table_metadata_location_for_client("warehouse", metadata_location);
    assert_eq!(register.metadata_location, client_metadata_location);
    assert_eq!(register.metadata["format-version"], 2);

    let unpaginated_uri = "/".parse::<http::Uri>().expect("list URI should parse");
    let list = list_tables_response(&store, "warehouse", &namespace, &unpaginated_uri)
        .await
        .expect("table list should load");
    assert_eq!(list.identifiers[0].name, "events");

    let load = load_table_response(&store, &metadata_backend, "warehouse", &namespace, "events")
        .await
        .expect("table should load");
    assert_eq!(load.metadata_location, client_metadata_location);
    assert_eq!(load.metadata["table-uuid"], "table-uuid");

    let current = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let next_metadata_location =
        ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002.metadata.json";
    let mut next_metadata = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");
    next_metadata["last-sequence-number"] = serde_json::Value::from(2);
    metadata_backend
        .put_json("warehouse", next_metadata_location, next_metadata)
        .await;
    let client_requirements = vec![serde_json::json!({
        "type": "assert-table-uuid",
        "uuid": "table-uuid"
    })];
    let commit = commit_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        RestCommitTableRequest {
            commit_id: Some("commit-1".to_string()),
            idempotency_key: Some("retry-1".to_string()),
            operation: Some("append".to_string()),
            expected_version_token: Some(current.version_token.clone()),
            expected_metadata_location: Some(table_metadata_location_for_client("warehouse", &current.metadata_location)),
            new_metadata_location: Some(table_metadata_location_for_client("warehouse", next_metadata_location)),
            requirements: client_requirements.clone(),
            updates: Vec::new(),
            identifier: None,
            writer: Some("pyiceberg".to_string()),
        },
    )
    .await
    .expect("table commit should succeed");
    assert_eq!(
        commit.metadata_location,
        table_metadata_location_for_client("warehouse", next_metadata_location)
    );
    assert_eq!(commit.version_token, "token-committed");
    assert_eq!(commit.generation, current.generation + 1);
    assert_eq!(commit.commit_id, "commit-1");
    assert_eq!(
        store
            .commits
            .lock()
            .await
            .last()
            .expect("commit log should be recorded")
            .requirements,
        client_requirements,
        "persisted requirements must remain compatible with clients that do not know RustFS-private requirements"
    );

    let committed = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("committed table lookup should succeed")
        .expect("committed table should exist");
    assert_eq!(committed.metadata_location, next_metadata_location);

    drop_table_in_store(&store, "warehouse", &namespace, "events")
        .await
        .expect("table should drop");
    assert!(
        load_table_response(&store, &metadata_backend, "warehouse", &namespace, "events")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn load_table_rejects_invalid_persisted_metadata() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::default();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let metadata_key = table_metadata_location_for_catalog("warehouse", &created.metadata_location)
        .expect("created metadata location should normalize");
    let mut invalid_metadata = created.metadata;
    invalid_metadata["location"] = serde_json::Value::from("s3://other-warehouse/tables/table-id");
    metadata_backend.put_json("warehouse", &metadata_key, invalid_metadata).await;

    let error = load_table_response(&store, &metadata_backend, "warehouse", &namespace, "events")
        .await
        .expect_err("load table must reject persisted metadata outside the table bucket");
    assert_eq!(error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
    assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
}

#[test]
fn table_format_upgrade_accepts_historical_v1_metadata_and_rejects_downgrade() {
    let entry = crate::table_catalog::TableEntry {
        vector_head_binding: None,
        vector_index_definition: None,
        vector_maintenance_binding: None,
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: "warehouse".to_string(),
        namespace: "analytics".to_string(),
        table: "events".to_string(),
        table_id: "table-id".to_string(),
        table_uuid: "table-uuid".to_string(),
        format: "ICEBERG".to_string(),
        format_version: 2,
        warehouse_location: "s3://warehouse/tables/table-id".to_string(),
        metadata_location: "tables/table-id/metadata/00002.metadata.json".to_string(),
        version_token: "token-v2".to_string(),
        generation: 2,
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties: BTreeMap::new(),
        created_at: None,
        updated_at: None,
    };
    let historical_v1 = serde_json::json!({
        "format-version": 1,
        "table-uuid": "table-uuid",
        "location": "s3://warehouse/tables/table-id",
        "last-updated-ms": 1,
        "last-column-id": 1,
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
        },
        "partition-spec": [],
        "properties": {},
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": []
    });
    let current_v2 = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");

    validate_persisted_table_metadata(&entry, &historical_v1, false)
        .expect("historical v1 metadata should remain readable after a v2 upgrade");
    validate_persisted_table_metadata(&entry, &historical_v1, true)
        .expect_err("the current pointer must match the catalog format version");
    let mut legacy_entry = entry;
    legacy_entry.format_version = 1;
    validate_persisted_table_metadata(&legacy_entry, &current_v2, true)
        .expect("a current v2 metadata file committed before format persistence must remain readable");
    validate_persisted_table_metadata(&legacy_entry, &current_v2, false)
        .expect("post-upgrade v2 metadata must remain readable as a historical commit base");
    validate_metadata_identity_matches_current_metadata(&historical_v1, &current_v2).expect("a v1 table may upgrade to v2");
    validate_metadata_identity_matches_current_metadata(&current_v2, &historical_v1)
        .expect_err("a v2 table must not downgrade to v1");
}

#[tokio::test]
async fn load_responses_reject_persisted_metadata_for_another_catalog_identity() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::default();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let table_entry = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let mut foreign_table_metadata = table.metadata;
    foreign_table_metadata["table-uuid"] = serde_json::Value::from("foreign-table-uuid");
    metadata_backend
        .put_json("warehouse", &table_entry.metadata_location, foreign_table_metadata)
        .await;

    let table_error = load_table_response(&store, &metadata_backend, "warehouse", &namespace, "events")
        .await
        .expect_err("load table must bind persisted metadata to the catalog identity");
    assert_eq!(table_error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
    assert_eq!(table_error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));

    let view = create_standard_recent_events_view(&store, &metadata_backend, &namespace).await;
    let view_entry = store
        .load_view("warehouse", "analytics", "recent_events")
        .await
        .expect("view lookup should succeed")
        .expect("view should exist");
    let mut foreign_view_metadata = view.metadata;
    foreign_view_metadata["view-uuid"] = serde_json::Value::from("foreign-view-uuid");
    metadata_backend
        .put_json("warehouse", &view_entry.metadata_location, foreign_view_metadata)
        .await;

    let view_error = load_view_response(&store, &metadata_backend, "warehouse", &namespace, "recent_events")
        .await
        .expect_err("load view must bind persisted metadata to the catalog identity");
    assert_eq!(view_error.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_REST.into()));
    assert_eq!(view_error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
}

#[tokio::test]
async fn register_table_response_adopts_metadata_table_uuid() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let metadata_location = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json";
    metadata_backend
        .put_json(
            "warehouse",
            metadata_location,
            test_table_metadata_json("metadata-table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;

    register_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        RegisterTableRequest {
            name: "events".to_string(),
            metadata_location: metadata_location.to_string(),
            overwrite: false,
        },
        true,
    )
    .await
    .expect("table should register");

    let entry = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    assert_eq!(entry.table_uuid, "metadata-table-uuid");
}

#[tokio::test]
async fn register_table_denies_metadata_read_before_catalog_publication() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let (namespace, metadata_location) = seed_events_registration_target(&store, &metadata_backend).await;
    let authorized = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let guarded_backend =
        TableCommitObjectBackend::test(metadata_backend, Arc::clone(&authorized), Some(metadata_location.clone()));

    let result = register_table_response(
        &store,
        &guarded_backend,
        "warehouse",
        &namespace,
        RegisterTableRequest {
            name: "events".to_string(),
            metadata_location: metadata_location.clone(),
            overwrite: false,
        },
        true,
    )
    .await;
    let error = guarded_backend
        .finish(result)
        .await
        .expect_err("denied registration metadata read must fail before catalog publication");

    assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
    assert!(
        authorized
            .lock()
            .await
            .contains(&(metadata_location, S3Action::GetObjectAction))
    );
    assert!(
        store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("table lookup should succeed")
            .is_none()
    );
}

#[tokio::test]
async fn catalog_import_denies_metadata_read_before_catalog_publication() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let (namespace, metadata_location) = seed_events_registration_target(&store, &metadata_backend).await;
    let authorized = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let guarded_backend =
        TableCommitObjectBackend::test(metadata_backend, Arc::clone(&authorized), Some(metadata_location.clone()));

    let result = catalog_import_response(
        &store,
        &guarded_backend,
        "warehouse",
        &namespace,
        "events",
        CatalogImportRequest {
            metadata_location: metadata_location.clone(),
            properties: BTreeMap::new(),
        },
        true,
    )
    .await;
    let error = guarded_backend
        .finish(result)
        .await
        .expect_err("denied import metadata read must fail before catalog publication");

    assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
    assert!(
        authorized
            .lock()
            .await
            .contains(&(metadata_location, S3Action::GetObjectAction))
    );
    assert!(
        store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("table lookup should succeed")
            .is_none()
    );
}

#[tokio::test]
async fn register_table_rejects_metadata_replaced_before_catalog_publication() {
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let store = Arc::new(crate::table_catalog::ObjectTableCatalogStore::new(metadata_backend.clone()));
    let (namespace, metadata_location) = seed_events_registration_target(store.as_ref(), &metadata_backend).await;
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let table_path = crate::table_catalog::TableCatalogObjectPaths::default().table_entry_path("warehouse", &namespace, &table);
    let table_guard = crate::table_catalog::TableCatalogObjectBackend::acquire_write_lock(
        &metadata_backend,
        crate::admin::storage_api::RUSTFS_META_BUCKET,
        &table_path,
    )
    .await
    .expect("catalog publication gate should acquire its lock");
    metadata_backend.lock_attempts.lock().await.clear();
    let guarded_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let register_store = Arc::clone(&store);
    let register_backend = guarded_backend.clone();
    let register_namespace = namespace.clone();
    let register_location = metadata_location.clone();
    let registration = tokio::spawn(async move {
        let result = register_table_response(
            register_store.as_ref(),
            &register_backend,
            "warehouse",
            &register_namespace,
            RegisterTableRequest {
                name: "events".to_string(),
                metadata_location: register_location,
                overwrite: false,
            },
            true,
        )
        .await;
        register_backend.finish(result).await
    });
    metadata_backend.wait_for_lock_attempts(3).await;
    let writer_guard = tokio::time::timeout(
        StdDuration::from_secs(2),
        crate::table_catalog::TableCatalogObjectBackend::acquire_write_lock(&metadata_backend, "warehouse", &metadata_location),
    )
    .await
    .expect("metadata validation must release its read lock before catalog publication")
    .expect("concurrent metadata writer should acquire its lock");
    metadata_backend
        .put_json(
            "warehouse",
            &metadata_location,
            test_table_metadata_json("replacement-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    drop(writer_guard);
    drop(table_guard);

    tokio::time::timeout(StdDuration::from_secs(2), registration)
        .await
        .expect("registration should finish after the writer releases its lock")
        .expect("registration task should join")
        .expect_err("replaced metadata must not be registered");
    assert!(
        store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("table lookup should succeed")
            .is_none()
    );
}

#[tokio::test]
async fn catalog_import_rejects_metadata_replaced_before_catalog_publication() {
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let store = Arc::new(crate::table_catalog::ObjectTableCatalogStore::new(metadata_backend.clone()));
    let (namespace, metadata_location) = seed_events_registration_target(store.as_ref(), &metadata_backend).await;
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let table_path = crate::table_catalog::TableCatalogObjectPaths::default().table_entry_path("warehouse", &namespace, &table);
    let table_guard = crate::table_catalog::TableCatalogObjectBackend::acquire_write_lock(
        &metadata_backend,
        crate::admin::storage_api::RUSTFS_META_BUCKET,
        &table_path,
    )
    .await
    .expect("catalog publication gate should acquire its lock");
    metadata_backend.lock_attempts.lock().await.clear();
    let guarded_backend = TableCommitObjectBackend::trusted(metadata_backend.clone());
    let import_store = Arc::clone(&store);
    let import_backend = guarded_backend.clone();
    let import_namespace = namespace.clone();
    let import_location = metadata_location.clone();
    let import = tokio::spawn(async move {
        let result = catalog_import_response(
            import_store.as_ref(),
            &import_backend,
            "warehouse",
            &import_namespace,
            "events",
            CatalogImportRequest {
                metadata_location: import_location,
                properties: BTreeMap::new(),
            },
            true,
        )
        .await;
        import_backend.finish(result).await
    });
    metadata_backend.wait_for_lock_attempts(3).await;
    let writer_guard = tokio::time::timeout(
        StdDuration::from_secs(2),
        crate::table_catalog::TableCatalogObjectBackend::acquire_write_lock(&metadata_backend, "warehouse", &metadata_location),
    )
    .await
    .expect("metadata validation must release its read lock before catalog publication")
    .expect("concurrent metadata writer should acquire its lock");
    metadata_backend
        .put_json(
            "warehouse",
            &metadata_location,
            test_table_metadata_json("replacement-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    drop(writer_guard);
    drop(table_guard);

    tokio::time::timeout(StdDuration::from_secs(2), import)
        .await
        .expect("import should finish after the writer releases its lock")
        .expect("import task should join")
        .expect_err("replaced metadata must not be imported");
    assert!(
        store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("table lookup should succeed")
            .is_none()
    );
}

#[tokio::test]
async fn register_table_response_rejects_metadata_without_format_version() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let metadata_location = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json";
    metadata_backend
        .put_json(
            "warehouse",
            metadata_location,
            serde_json::json!({
                "table-uuid": "metadata-table-uuid",
                "location": "s3://warehouse/tables/table-id"
            }),
        )
        .await;

    assert!(
        register_table_response(
            &store,
            &trusted_table_commit_backend(&metadata_backend),
            "warehouse",
            &namespace,
            RegisterTableRequest {
                name: "events".to_string(),
                metadata_location: metadata_location.to_string(),
                overwrite: false,
            },
            true,
        )
        .await
        .is_err()
    );
    assert!(
        store
            .load_table("warehouse", "analytics", "events")
            .await
            .expect("table lookup should succeed")
            .is_none()
    );
}

#[tokio::test]
async fn metadata_location_api_loads_and_updates_current_pointer() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let current_location = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json";
    let entry = table_entry_from_register_request(
        "warehouse",
        &namespace,
        RegisterTableRequest {
            name: "events".to_string(),
            metadata_location: current_location.to_string(),
            overwrite: false,
        },
    )
    .expect("table entry should build");
    let table_uuid = entry.table_uuid.clone();
    let warehouse_location = entry.warehouse_location.clone();
    store.register_table(entry).await.expect("table should register");
    metadata_backend
        .put_json("warehouse", current_location, test_table_metadata_json(&table_uuid, &warehouse_location))
        .await;
    let current = get_table_metadata_location_response(&store, "warehouse", &namespace, "events")
        .await
        .expect("metadata location should load");
    assert_eq!(
        current.metadata_location,
        table_metadata_location_for_client("warehouse", current_location)
    );
    let next_location = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002.metadata.json";
    metadata_backend
        .put_json("warehouse", next_location, test_table_metadata_json(&table_uuid, &warehouse_location))
        .await;

    let updated = update_table_metadata_location_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        UpdateTableMetadataLocationRequest {
            metadata_location: table_metadata_location_for_client("warehouse", next_location),
            version_token: current.version_token.clone(),
            commit_id: Some("commit-1".to_string()),
            idempotency_key: Some("retry-1".to_string()),
        },
    )
    .await
    .expect("metadata location should update");

    assert_eq!(updated.metadata_location, table_metadata_location_for_client("warehouse", next_location));
    assert_eq!(updated.generation, current.generation + 1);
    assert_ne!(updated.version_token, current.version_token);
}

#[tokio::test]
async fn metadata_location_api_accepts_gzip_table_metadata() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let current = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let target_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002.metadata.json.gz");
    metadata_backend
        .put_gzip_json("warehouse", &target_location, created.metadata)
        .await;

    let updated = update_table_metadata_location_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        UpdateTableMetadataLocationRequest {
            metadata_location: table_metadata_location_for_client("warehouse", &target_location),
            version_token: current.version_token,
            commit_id: Some("gzip-metadata".to_string()),
            idempotency_key: None,
        },
    )
    .await
    .expect("gzip table metadata should commit");

    assert_eq!(
        updated.metadata_location,
        table_metadata_location_for_client("warehouse", &target_location)
    );
}

#[tokio::test]
async fn metadata_location_api_validates_snapshot_graph_before_commit() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let current = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let target_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002-graph.metadata.json");
    let manifest_list = format!("{}/metadata/snap-10.avro", current.warehouse_location);
    let data_file = format!("{}/data/part-10.parquet", current.warehouse_location);
    let mut target_metadata = created.metadata;
    target_metadata["last-sequence-number"] = serde_json::Value::from(1);
    target_metadata["snapshots"] = serde_json::json!([{
        "snapshot-id": 10,
        "sequence-number": 1,
        "timestamp-ms": 10,
        "manifest-list": manifest_list,
        "summary": {"operation": "append"}
    }]);
    target_metadata["current-snapshot-id"] = serde_json::Value::from(10);
    target_metadata["refs"] = serde_json::json!({"main": {"type": "branch", "snapshot-id": 10}});
    metadata_backend
        .put_json("warehouse", &target_location, target_metadata)
        .await;
    let request = || UpdateTableMetadataLocationRequest {
        metadata_location: table_metadata_location_for_client("warehouse", &target_location),
        version_token: current.version_token.clone(),
        commit_id: Some("graph-commit".to_string()),
        idempotency_key: Some("graph-replay".to_string()),
    };

    let error = update_table_metadata_location_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request(),
    )
    .await
    .expect_err("missing manifest-list must fail before pointer publication");
    assert_eq!(error.message(), Some("snapshot manifest-list object is missing"));
    let unchanged = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should remain present");
    assert_eq!(unchanged.metadata_location, current.metadata_location);

    seed_test_snapshot_manifest(&metadata_backend, "warehouse", &manifest_list, 10, 1, &[(&data_file, 0, 1, 10, 1)]).await;
    update_table_metadata_location_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        request(),
    )
    .await
    .expect("complete snapshot graph should commit");
}

#[tokio::test]
async fn metadata_location_api_validates_relocated_snapshot_graph_under_target_warehouse() {
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(metadata_backend.clone());
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let created = create_standard_events_table(&store, &metadata_backend, &namespace).await;
    let current = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let target_location =
        crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002-relocated.metadata.json");
    let target_warehouse = "s3://warehouse/tables/relocated-table-id";
    let manifest_list = format!("{target_warehouse}/metadata/snap-10.avro");
    let data_file = format!("{target_warehouse}/data/part-10.parquet");
    let mut target_metadata = created.metadata;
    target_metadata["location"] = serde_json::Value::String(target_warehouse.to_string());
    target_metadata["last-sequence-number"] = serde_json::Value::from(1);
    target_metadata["snapshots"] = serde_json::json!([{
        "snapshot-id": 10,
        "sequence-number": 1,
        "timestamp-ms": 10,
        "manifest-list": manifest_list,
        "summary": {"operation": "append"}
    }]);
    target_metadata["current-snapshot-id"] = serde_json::Value::from(10);
    target_metadata["refs"] = serde_json::json!({"main": {"type": "branch", "snapshot-id": 10}});
    metadata_backend
        .put_json("warehouse", &target_location, target_metadata)
        .await;
    seed_test_snapshot_manifest(&metadata_backend, "warehouse", &manifest_list, 10, 1, &[(&data_file, 0, 1, 10, 1)]).await;

    update_table_metadata_location_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        "events",
        UpdateTableMetadataLocationRequest {
            metadata_location: table_metadata_location_for_client("warehouse", &target_location),
            version_token: current.version_token,
            commit_id: Some("relocate-graph".to_string()),
            idempotency_key: None,
        },
    )
    .await
    .expect("snapshot objects under the target warehouse should validate");

    let relocated = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    assert_eq!(relocated.warehouse_location, target_warehouse);
}

#[tokio::test]
async fn metadata_location_api_rejects_invalid_target_metadata_before_commit() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let current_location = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json";
    let entry = table_entry_from_register_request(
        "warehouse",
        &namespace,
        RegisterTableRequest {
            name: "events".to_string(),
            metadata_location: current_location.to_string(),
            overwrite: false,
        },
    )
    .expect("table entry should build");
    let table_uuid = entry.table_uuid.clone();
    store.register_table(entry).await.expect("table should register");
    metadata_backend
        .put_json(
            "warehouse",
            current_location,
            test_table_metadata_json(&table_uuid, "s3://warehouse/tables/table-id"),
        )
        .await;
    let current = get_table_metadata_location_response(&store, "warehouse", &namespace, "events")
        .await
        .expect("metadata location should load");
    let invalid_location = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002.metadata.json";
    metadata_backend
        .put_json(
            "warehouse",
            invalid_location,
            test_table_metadata_json(&table_uuid, "s3://other-warehouse/tables/table-id"),
        )
        .await;

    assert!(
        update_table_metadata_location_response(
            &store,
            &trusted_table_commit_backend(&metadata_backend),
            "warehouse",
            &namespace,
            "events",
            UpdateTableMetadataLocationRequest {
                metadata_location: invalid_location.to_string(),
                version_token: current.version_token,
                commit_id: Some("commit-1".to_string()),
                idempotency_key: None,
            },
        )
        .await
        .is_err()
    );
    let unchanged = get_table_metadata_location_response(&store, "warehouse", &namespace, "events")
        .await
        .expect("metadata location should still load");
    assert_eq!(
        unchanged.metadata_location,
        table_metadata_location_for_client("warehouse", current_location)
    );
    assert_eq!(unchanged.generation, current.generation);
}

#[tokio::test]
async fn metadata_location_api_rejects_mismatched_table_uuid_before_commit() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let current_location = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json";
    metadata_backend
        .put_json(
            "warehouse",
            current_location,
            test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    register_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        RegisterTableRequest {
            name: "events".to_string(),
            metadata_location: current_location.to_string(),
            overwrite: false,
        },
        true,
    )
    .await
    .expect("table should register");
    let current = get_table_metadata_location_response(&store, "warehouse", &namespace, "events")
        .await
        .expect("metadata location should load");
    let mismatched_location = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002.metadata.json";
    metadata_backend
        .put_json(
            "warehouse",
            mismatched_location,
            test_table_metadata_json("other-table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;

    assert!(
        update_table_metadata_location_response(
            &store,
            &trusted_table_commit_backend(&metadata_backend),
            "warehouse",
            &namespace,
            "events",
            UpdateTableMetadataLocationRequest {
                metadata_location: mismatched_location.to_string(),
                version_token: current.version_token,
                commit_id: Some("commit-1".to_string()),
                idempotency_key: None,
            },
        )
        .await
        .is_err()
    );
    let unchanged = get_table_metadata_location_response(&store, "warehouse", &namespace, "events")
        .await
        .expect("metadata location should still load");
    assert_eq!(
        unchanged.metadata_location,
        table_metadata_location_for_client("warehouse", current_location)
    );
    assert_eq!(unchanged.generation, current.generation);
}

#[tokio::test]
async fn catalog_import_and_rollback_use_register_and_commit_paths() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    ensure_table_bucket_entry(&store, bucket, true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        bucket,
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let imported_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00001.metadata.json");
    backend
        .put_json(
            bucket,
            &imported_location,
            test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;

    let imported = catalog_import_response(
        &store,
        &trusted_table_commit_backend(&backend),
        bucket,
        &namespace,
        "events",
        CatalogImportRequest {
            metadata_location: table_metadata_location_for_client(bucket, &imported_location),
            properties: BTreeMap::from([("owner".to_string(), "lakehouse".to_string())]),
        },
        true,
    )
    .await
    .expect("catalog import should register table");
    assert_eq!(imported.metadata_location, table_metadata_location_for_client(bucket, &imported_location));
    let current = store
        .load_table(bucket, "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    assert_eq!(current.properties.get("owner").map(String::as_str), Some("lakehouse"));

    let imported_again = catalog_import_response(
        &store,
        &trusted_table_commit_backend(&backend),
        bucket,
        &namespace,
        "events",
        CatalogImportRequest {
            metadata_location: imported_location.clone(),
            properties: BTreeMap::from([("owner".to_string(), "lakehouse".to_string())]),
        },
        true,
    )
    .await
    .expect("repeated catalog import should be idempotent");
    assert_eq!(
        imported_again.metadata_location,
        table_metadata_location_for_client(bucket, &imported_location)
    );

    let rollback_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002.metadata.json");
    let mut rollback_metadata = test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id");
    rollback_metadata["last-sequence-number"] = serde_json::Value::from(2);
    backend.put_json(bucket, &rollback_location, rollback_metadata).await;
    let rollback = rollback_table_response(
        &store,
        &trusted_table_commit_backend(&backend),
        bucket,
        &namespace,
        "events",
        RollbackTableRequest {
            metadata_location: table_metadata_location_for_client(bucket, &rollback_location),
            version_token: current.version_token,
            commit_id: Some("rollback-1".to_string()),
            idempotency_key: None,
        },
    )
    .await
    .expect("rollback should commit selected metadata");

    assert_eq!(rollback.metadata_location, table_metadata_location_for_client(bucket, &rollback_location));
    assert_eq!(rollback.commit_id, "rollback-1");
}

#[tokio::test]
async fn rollback_denies_metadata_reads_before_pointer_publish() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    let current_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00001.metadata.json");
    let rollback_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002.metadata.json");
    seed_object_table_for_metadata_maintenance(&store, &backend, bucket, &namespace, &table, current_location.clone()).await;
    backend
        .put_json(
            bucket,
            &current_location,
            test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    backend
        .put_json(
            bucket,
            &rollback_location,
            test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    let authorized = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let commit_backend = TableCommitObjectBackend::test(backend, Arc::clone(&authorized), Some(rollback_location.clone()));

    let result = rollback_table_response(
        &store,
        &commit_backend,
        bucket,
        &namespace,
        "events",
        RollbackTableRequest {
            metadata_location: rollback_location.clone(),
            version_token: "token-v1".to_string(),
            commit_id: Some("rollback-denied".to_string()),
            idempotency_key: None,
        },
    )
    .await;
    let error = commit_backend
        .finish(result)
        .await
        .expect_err("denied rollback metadata read must fail before pointer publication");

    assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
    assert!(
        authorized
            .lock()
            .await
            .contains(&(rollback_location, S3Action::GetObjectAction))
    );
    let current = store
        .load_table(bucket, "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should remain");
    assert_eq!(current.metadata_location, current_location);
    assert_eq!(current.version_token, "token-v1");
}

#[tokio::test]
async fn rollback_rejects_invalid_target_metadata_before_commit() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    ensure_table_bucket_entry(&store, bucket, true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        bucket,
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let current_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00001.metadata.json");
    backend
        .put_json(
            bucket,
            &current_location,
            test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    catalog_import_response(
        &store,
        &trusted_table_commit_backend(&backend),
        bucket,
        &namespace,
        "events",
        CatalogImportRequest {
            metadata_location: current_location.clone(),
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("catalog import should register table");
    let current = store
        .load_table(bucket, "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");

    let invalid_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002.metadata.json");
    backend
        .put_json(
            bucket,
            &invalid_location,
            serde_json::json!({
                "format-version": 2,
                "table-uuid": "table-uuid",
                "location": "s3://other-warehouse/tables/table-id"
            }),
        )
        .await;

    assert!(
        rollback_table_response(
            &store,
            &trusted_table_commit_backend(&backend),
            bucket,
            &namespace,
            "events",
            RollbackTableRequest {
                metadata_location: invalid_location,
                version_token: current.version_token,
                commit_id: Some("rollback-1".to_string()),
                idempotency_key: None,
            },
        )
        .await
        .is_err()
    );
    let unchanged = store
        .load_table(bucket, "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should still exist");

    assert_eq!(unchanged.metadata_location, current_location);
    assert_eq!(unchanged.generation, current.generation);
}

#[tokio::test]
async fn rollback_rejects_mismatched_table_uuid_before_commit() {
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
    let bucket = "warehouse";
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse");
    ensure_table_bucket_entry(&store, bucket, true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        bucket,
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let current_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00001.metadata.json");
    backend
        .put_json(
            bucket,
            &current_location,
            test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    catalog_import_response(
        &store,
        &trusted_table_commit_backend(&backend),
        bucket,
        &namespace,
        "events",
        CatalogImportRequest {
            metadata_location: current_location.clone(),
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("catalog import should register table");
    let current = store
        .load_table(bucket, "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");

    let mismatched_location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00002.metadata.json");
    backend
        .put_json(
            bucket,
            &mismatched_location,
            test_table_metadata_json("other-table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;

    assert!(
        rollback_table_response(
            &store,
            &trusted_table_commit_backend(&backend),
            bucket,
            &namespace,
            "events",
            RollbackTableRequest {
                metadata_location: mismatched_location,
                version_token: current.version_token,
                commit_id: Some("rollback-1".to_string()),
                idempotency_key: None,
            },
        )
        .await
        .is_err()
    );
    let unchanged = store
        .load_table(bucket, "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should still exist");
    assert_eq!(unchanged.metadata_location, current_location);
    assert_eq!(unchanged.generation, current.generation);
}

#[tokio::test]
async fn legacy_commit_rejects_mismatched_table_uuid_before_commit() {
    let store = TestTableCatalogStore::default();
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let current_location = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json";
    metadata_backend
        .put_json(
            "warehouse",
            current_location,
            test_table_metadata_json("table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;
    register_table_response(
        &store,
        &trusted_table_commit_backend(&metadata_backend),
        "warehouse",
        &namespace,
        RegisterTableRequest {
            name: "events".to_string(),
            metadata_location: current_location.to_string(),
            overwrite: false,
        },
        true,
    )
    .await
    .expect("table should register");
    let current = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should exist");
    let mismatched_location = ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00002.metadata.json";
    metadata_backend
        .put_json(
            "warehouse",
            mismatched_location,
            test_table_metadata_json("other-table-uuid", "s3://warehouse/tables/table-id"),
        )
        .await;

    assert!(
        commit_table_response(
            &store,
            &trusted_table_commit_backend(&metadata_backend),
            "warehouse",
            &namespace,
            "events",
            RestCommitTableRequest {
                commit_id: Some("commit-1".to_string()),
                idempotency_key: None,
                operation: Some("append".to_string()),
                expected_version_token: Some(current.version_token.clone()),
                expected_metadata_location: Some(current.metadata_location.clone()),
                new_metadata_location: Some(mismatched_location.to_string()),
                requirements: Vec::new(),
                updates: Vec::new(),
                identifier: None,
                writer: Some("pyiceberg".to_string()),
            },
        )
        .await
        .is_err()
    );
    let unchanged = store
        .load_table("warehouse", "analytics", "events")
        .await
        .expect("table lookup should succeed")
        .expect("table should still exist");
    assert_eq!(unchanged.metadata_location, current_location);
    assert_eq!(unchanged.generation, current.generation);
}

#[derive(Clone)]
struct ColdRegistrationBackend<B> {
    inner: B,
    armed: Arc<std::sync::atomic::AtomicBool>,
    reader_ready: Arc<tokio::sync::Notify>,
    resume: Arc<tokio::sync::Notify>,
}

impl<B> ColdRegistrationBackend<B> {
    async fn pause_after_reader(&self) {
        if self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            self.reader_ready.notify_one();
            self.resume.notified().await;
        }
    }
}

#[async_trait::async_trait]
impl<B: crate::table_catalog::TableCatalogObjectBackend> crate::table_catalog::TableCatalogObjectBackend
    for ColdRegistrationBackend<B>
{
    async fn read_table_bucket_incarnation(&self, bucket: &str) -> crate::table_catalog::TableCatalogStoreResult<Uuid> {
        self.inner.read_table_bucket_incarnation(bucket).await
    }

    fn registration_cache(&self) -> Option<crate::table_catalog::TableCatalogRegistrationCache> {
        self.inner.registration_cache()
    }

    async fn acquire_catalog_migration_read_guards(
        &self,
        bucket: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Vec<crate::table_catalog::TableCatalogLockGuard>> {
        let guards = self.inner.acquire_catalog_migration_read_guards(bucket).await?;
        self.pause_after_reader().await;
        Ok(guards)
    }

    async fn acquire_read_lock(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::TableCatalogLockGuard> {
        let guard = self.inner.acquire_read_lock(bucket, object).await?;
        if object == crate::table_catalog::TableCatalogObjectPaths::default().catalog_backup_global_fence_lock_path() {
            self.pause_after_reader().await;
        }
        Ok(guard)
    }

    async fn acquire_write_lock(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::TableCatalogLockGuard> {
        self.inner.acquire_write_lock(bucket, object).await
    }

    async fn read_object(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObject>> {
        self.inner.read_object(bucket, object).await
    }

    async fn read_object_unlocked(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObject>> {
        self.inner.read_object_unlocked(bucket, object).await
    }

    async fn read_object_limited(
        &self,
        bucket: &str,
        object: &str,
        max_size: usize,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObject>> {
        self.inner.read_object_limited(bucket, object, max_size).await
    }

    async fn object_metadata(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObjectMetadata>> {
        self.inner.object_metadata(bucket, object).await
    }

    async fn object_exists(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<bool> {
        self.inner.object_exists(bucket, object).await
    }

    async fn put_object(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: crate::table_catalog::TableCatalogPutPrecondition,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.inner.put_object(bucket, object, data, precondition).await
    }

    async fn put_object_unlocked(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: crate::table_catalog::TableCatalogPutPrecondition,
        guards: Vec<crate::admin::storage_api::object::WriteCommitGuard>,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.inner
            .put_object_unlocked(bucket, object, data, precondition, guards)
            .await
    }

    async fn put_object_fenced(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: crate::table_catalog::TableCatalogPutPrecondition,
        fence: &crate::table_catalog::TableCatalogObjectMutationFence,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.inner.put_object_fenced(bucket, object, data, precondition, fence).await
    }

    async fn put_object_unlocked_fenced(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: crate::table_catalog::TableCatalogPutPrecondition,
        guards: Vec<crate::admin::storage_api::object::WriteCommitGuard>,
        fence: &crate::table_catalog::TableCatalogObjectMutationFence,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.inner
            .put_object_unlocked_fenced(bucket, object, data, precondition, guards, fence)
            .await
    }

    async fn delete_object(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.inner.delete_object(bucket, object).await
    }

    async fn delete_object_if_match(
        &self,
        bucket: &str,
        object: &str,
        expected_etag: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.inner.delete_object_if_match(bucket, object, expected_etag).await
    }

    async fn list_objects(&self, bucket: &str, prefix: &str) -> crate::table_catalog::TableCatalogStoreResult<Vec<String>> {
        self.inner.list_objects(bucket, prefix).await
    }

    async fn list_objects_for_cleanup(
        &self,
        bucket: &str,
        prefix: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Vec<crate::table_catalog::TableCatalogCleanupObject>> {
        self.inner.list_objects_for_cleanup(bucket, prefix).await
    }
}

#[tokio::test]
async fn cold_object_registration_completes_while_other_bucket_backup_waits() {
    use crate::table_catalog::{EcStoreTableCatalogObjectBackend, ObjectTableCatalogStore, TableCatalogPutPrecondition};
    let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = format!("cold-register-{}", Uuid::new_v4().simple());
    let backup_bucket = format!("other-backup-{}", Uuid::new_v4().simple());
    for bucket in [&bucket, &backup_bucket] {
        object_store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create table bucket");
        enable_table_bucket_marker(&object_store, bucket)
            .await
            .expect("enable table bucket marker");
    }
    let inner = EcStoreTableCatalogObjectBackend::new(object_store);
    let backend = ColdRegistrationBackend {
        inner: inner.clone(),
        armed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        reader_ready: Arc::new(tokio::sync::Notify::new()),
        resume: Arc::new(tokio::sync::Notify::new()),
    };
    let catalog = ObjectTableCatalogStore::new(backend.clone());
    for bucket in [&bucket, &backup_bucket] {
        catalog
            .put_table_bucket(table_bucket_entry_from_metadata_marker(bucket))
            .await
            .expect("seed object table bucket");
    }
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace");
    catalog
        .create_namespace(crate::table_catalog::NamespaceEntry {
            version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
            table_bucket: bucket.clone(),
            namespace: namespace.public_name(),
            namespace_id: namespace.storage_id(),
            state: crate::table_catalog::TableCatalogEntryState::Active,
            properties: BTreeMap::new(),
            created_at: None,
            updated_at: None,
        })
        .await
        .expect("seed namespace");
    let table = crate::table_catalog::IdentifierSegment::parse("events").expect("table");
    let location = crate::table_catalog::default_table_metadata_file_path(&namespace, &table, "00001.metadata.json");
    inner
        .put_object(
            &bucket,
            &location,
            serde_json::to_vec(&test_table_metadata_json(
                "metadata-table-uuid",
                &format!("s3://{bucket}/tables/table-id"),
            ))
            .expect("metadata JSON"),
            TableCatalogPutPrecondition::IfAbsent,
        )
        .await
        .expect("seed valid metadata");
    let publication = TableCommitObjectBackend::trusted(backend.clone());
    backend.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    let registration_bucket = bucket.clone();
    let mut registration = tokio::spawn(async move {
        let result = register_table_response(
            &catalog,
            &publication,
            &registration_bucket,
            &namespace,
            RegisterTableRequest {
                name: "events".to_string(),
                metadata_location: location,
                overwrite: false,
            },
            true,
        )
        .await;
        publication.finish(result).await
    });
    tokio::time::timeout(StdDuration::from_secs(5), backend.reader_ready.notified())
        .await
        .expect("registration holds first real global reader");
    // The backup targets another bucket, so its documented writer-drain precondition is met.
    let backup_catalog = ObjectTableCatalogStore::new(inner);
    let mut backup = Box::pin(backup_catalog.create_object_catalog_backup(&backup_bucket, None));
    assert!(
        futures::poll!(backup.as_mut()).is_pending(),
        "actual backup writer must queue behind held registration reader"
    );
    backend.resume.notify_one();
    let result = tokio::time::timeout(StdDuration::from_secs(2), &mut registration).await;
    if result.is_err() {
        // Prove that the queued backup, rather than ECStore I/O latency, caused the stall.
        drop(backup);
        tokio::time::timeout(StdDuration::from_secs(5), &mut registration)
            .await
            .expect("registration must resume once only the queued backup is cancelled")
            .expect("registration control joins")
            .expect("registration control succeeds");
        panic!("cold registration stalled behind a queued backup while retaining its own global reader");
    }
    result
        .expect("registration should complete without a recursive global read")
        .expect("registration joins")
        .expect("registration succeeds");
    tokio::time::timeout(StdDuration::from_secs(5), backup)
        .await
        .expect("the other bucket backup should resume when registration releases its reader")
        .expect("the other bucket backup succeeds");
}

async fn create_dropped_empty_tables_for_cleanup<S, B>(
    catalog: &S,
    backend: &B,
    object_store: &ECStore,
    bucket: &str,
    table_count: usize,
) -> Vec<String>
where
    S: TableCatalogStore + ?Sized,
    B: TableCatalogObjectBackend,
{
    object_store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
    enable_table_bucket_response(catalog, &TableCommitObjectBackend::trusted(backend.clone()), object_store, bucket)
        .await
        .unwrap();
    let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
    create_namespace_response(
        catalog,
        bucket,
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .unwrap();
    let mut metadata_objects = Vec::new();
    for number in 0..table_count {
        let name = format!("events_{number:02}");
        let request = serde_json::from_value(serde_json::json!({
            "name": name,
            "schema": {
                "type": "struct",
                "schema-id": 0,
                "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
            }
        }))
        .unwrap();
        create_table_response(
            catalog,
            &TableCommitObjectBackend::trusted(backend.clone()),
            bucket,
            &namespace,
            request,
            true,
        )
        .await
        .unwrap();
        metadata_objects.push(
            catalog
                .load_table(bucket, &namespace.public_name(), &name)
                .await
                .unwrap()
                .unwrap()
                .metadata_location,
        );
    }
    for number in 0..table_count {
        catalog
            .drop_table(bucket, &namespace.public_name(), &format!("events_{number:02}"))
            .await
            .unwrap();
    }
    catalog.drop_namespace(bucket, &namespace.public_name()).await.unwrap();
    metadata_objects
}

#[tokio::test]
#[serial_test::serial]
async fn object_catalog_registration_cache_checks_real_records_without_additional_objects() {
    use crate::admin::storage_api::RUSTFS_META_BUCKET;
    use crate::table_catalog::{
        ConfiguredTableCatalogStore, EcStoreTableCatalogObjectBackend, TableCatalogBackingMode, TableCatalogObjectPaths,
        TableCatalogStoreError,
    };

    let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = format!("registration-cache-{}", Uuid::new_v4().simple());
    let backend = EcStoreTableCatalogObjectBackend::new(object_store.clone());
    let catalog = ConfiguredTableCatalogStore::new_for_test(backend.clone(), TableCatalogBackingMode::ObjectBacked);
    object_store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .unwrap();
    enable_table_bucket_response(&catalog, &TableCommitObjectBackend::trusted(backend.clone()), &object_store, &bucket)
        .await
        .unwrap();
    let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
    create_namespace_response(
        &catalog,
        &bucket,
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .unwrap();
    let paths = TableCatalogObjectPaths::default();
    let bucket_entry = paths.table_bucket_entry_path(&bucket);
    let catalog_prefix = format!("{}/", bucket_entry.rsplit_once('/').unwrap().0);
    let mut create_micros = Vec::new();
    for number in 0..100 {
        let store = ConfiguredTableCatalogStore::new_for_test(backend.clone(), TableCatalogBackingMode::ObjectBacked);
        let request = serde_json::from_value(serde_json::json!({
            "name": format!("events_{number:03}"),
            "schema": {
                "type": "struct",
                "schema-id": 0,
                "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
            }
        }))
        .unwrap();
        let started = std::time::Instant::now();
        create_table_response(
            &store,
            &TableCommitObjectBackend::trusted(backend.clone()),
            &bucket,
            &namespace,
            request,
            true,
        )
        .await
        .expect("fresh store instances share the runtime cache and create independent tables");
        create_micros.push(started.elapsed().as_micros());
        if matches!(number + 1, 20 | 100) {
            let before = backend.list_objects(RUSTFS_META_BUCKET, &catalog_prefix).await.unwrap();
            let cold_backend = EcStoreTableCatalogObjectBackend::new(object_store.clone());
            let probe = ConfiguredTableCatalogStore::new_for_test(cold_backend, TableCatalogBackingMode::ObjectBacked);
            let mut duplicate = catalog
                .load_table(&bucket, "analytics", &format!("events_{number:03}"))
                .await
                .unwrap()
                .unwrap();
            duplicate.table = "duplicate_probe".to_string();
            for cache_state in ["cold", "warm"] {
                let started = std::time::Instant::now();
                assert!(matches!(
                    probe.create_table(duplicate.clone()).await,
                    Err(TableCatalogStoreError::Conflict(_))
                ));
                eprintln!(
                    "registration_check tables={} cache={} elapsed_us={}",
                    number + 1,
                    cache_state,
                    started.elapsed().as_micros()
                );
            }
            assert_eq!(before, backend.list_objects(RUSTFS_META_BUCKET, &catalog_prefix).await.unwrap());
            let mut recent = create_micros[create_micros.len() - 5..].to_vec();
            recent.sort_unstable();
            eprintln!("create_table_response tables={} last_five_median_us={}", number + 1, recent[2]);
        }
    }
    assert_eq!(catalog.list_all_tables(&bucket).await.unwrap().len(), 100);
    let namespace_entry = paths.namespace_entry_path(&bucket, &namespace);
    let index_prefix = paths.warehouse_index_entries_prefix(&bucket);
    let objects = backend.list_objects(RUSTFS_META_BUCKET, &catalog_prefix).await.unwrap();
    assert!(objects.iter().all(|key| {
        key == &bucket_entry || key == &namespace_entry || key.starts_with(&index_prefix) || key.ends_with("/table-entry.json")
    }));
}

#[tokio::test]
#[serial_test::serial]
async fn cleanup_empty_table_bucket_reclaims_twenty_dropped_tables_and_allows_bucket_deletion() {
    let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = format!("cleanup-{}", Uuid::new_v4().simple());
    let backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new(object_store.clone());
    let catalog = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
        backend.clone(),
        crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
    );
    let metadata_objects = create_dropped_empty_tables_for_cleanup(&catalog, &backend, object_store.as_ref(), &bucket, 20).await;
    assert!(
        disable_table_bucket_response(
            &catalog,
            &TableCommitObjectBackend::trusted(backend.clone()),
            object_store.as_ref(),
            &bucket,
        )
        .await
        .is_err()
    );
    for object in &metadata_objects {
        assert!(backend.object_exists(&bucket, object).await.unwrap());
    }

    let authorizations = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let publication = TableCommitObjectBackend::test(backend.clone(), authorizations.clone(), None);
    let result = cleanup_empty_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket).await;
    assert!(!publication.finish(result).await.unwrap().enabled);
    for object in &metadata_objects {
        assert!(!backend.object_exists(&bucket, object).await.unwrap());
        let authorized = authorizations.lock().await;
        assert!(authorized.contains(&(object.clone(), S3Action::GetObjectAction)));
        assert!(authorized.contains(&(object.clone(), S3Action::DeleteObjectAction)));
    }
    assert!(
        !object_store
            .get_bucket_metadata(&bucket)
            .await
            .unwrap()
            .table_bucket_enabled()
    );
    let publication = TableCommitObjectBackend::trusted(backend);
    assert!(
        !cleanup_empty_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket)
            .await
            .unwrap()
            .enabled
    );
    object_store.delete_bucket(&bucket, &Default::default()).await.unwrap();
}

#[tokio::test]
#[serial_test::serial]
async fn cleanup_empty_table_bucket_retries_a_retained_table_config_after_validating_all_resources() {
    use crate::admin::storage_api::RUSTFS_META_BUCKET;
    use crate::table_catalog::{IdentifierSegment, Namespace, TableCatalogObjectPaths, TableMaintenanceConfig};

    let (_temp, _disks, storage) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = format!("cleanup-config-{}", Uuid::new_v4().simple());
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let catalog = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
        backend.clone(),
        crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
    );
    let metadata = create_dropped_empty_tables_for_cleanup(&catalog, &backend, &storage, &bucket, 1).await;
    let object = backend.read_object(&bucket, &metadata[0]).await.unwrap().unwrap();
    let json: serde_json::Value = serde_json::from_slice(&object.data).unwrap();
    let table_id = json["location"].as_str().unwrap().rsplit('/').next().unwrap();
    let paths = TableCatalogObjectPaths::default();
    let namespace = Namespace::parse("analytics").unwrap();
    let table = IdentifierSegment::parse("events_00").unwrap();
    let config = paths.table_maintenance_config_path(&bucket, &namespace, &table, table_id);
    let bytes = serde_json::to_vec(&TableMaintenanceConfig::default()).unwrap();
    backend.seed_object(RUSTFS_META_BUCKET, &config, bytes.clone()).await;

    for blocker in [
        paths.table_entry_path(&bucket, &namespace, &table),
        paths.table_maintenance_current_job_path(&bucket, &namespace, &table, table_id),
        paths.table_bucket_maintenance_config_path(&bucket),
        format!("{}/maintenance/invalid/config.json", config.rsplit_once("/maintenance/").unwrap().0),
    ] {
        backend.seed_object(RUSTFS_META_BUCKET, &blocker, bytes.clone()).await;
        let publication = TableCommitObjectBackend::trusted(backend.clone());
        assert!(
            cleanup_empty_table_bucket_response(&catalog, &publication, &storage, &bucket)
                .await
                .is_err()
        );
        assert!(backend.object_exists(&bucket, &metadata[0]).await.unwrap());
        assert!(backend.object_exists(RUSTFS_META_BUCKET, &config).await.unwrap());
        backend.delete_object(RUSTFS_META_BUCKET, &blocker).await.unwrap();
    }
    backend.seed_object(RUSTFS_META_BUCKET, &config, b"{}".to_vec()).await;
    let publication = TableCommitObjectBackend::trusted(backend.clone());
    assert!(
        cleanup_empty_table_bucket_response(&catalog, &publication, &storage, &bucket)
            .await
            .is_err()
    );
    assert!(backend.object_exists(&bucket, &metadata[0]).await.unwrap());

    backend.seed_object(RUSTFS_META_BUCKET, &config, bytes).await;
    backend.fail_delete_attempt(RUSTFS_META_BUCKET, &config, 1).await;
    let publication = TableCommitObjectBackend::trusted(backend.clone());
    let error = cleanup_empty_table_bucket_response(&catalog, &publication, &storage, &bucket)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("injected"));
    assert!(backend.object_exists(RUSTFS_META_BUCKET, &config).await.unwrap());
    let publication = TableCommitObjectBackend::trusted(backend.clone());
    assert!(
        !cleanup_empty_table_bucket_response(&catalog, &publication, &storage, &bucket)
            .await
            .unwrap()
            .enabled
    );
    assert!(!backend.object_exists(RUSTFS_META_BUCKET, &config).await.unwrap());
}

#[tokio::test]
#[serial_test::serial]
async fn cleanup_empty_table_bucket_validates_directory_candidate_path_and_body_before_deletion() {
    use crate::admin::storage_api::RUSTFS_META_BUCKET;
    use crate::table_catalog::{TableCatalogObjectPaths, TableCatalogPutPrecondition};

    let (_temp, _disks, storage) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = format!("cleanup-directory-{}", Uuid::new_v4().simple());
    let backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new(storage.clone());
    let catalog = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
        backend.clone(),
        crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
    );
    let metadata = create_dropped_empty_tables_for_cleanup(&catalog, &backend, &storage, &bucket, 1).await;
    let paths = TableCatalogObjectPaths::default();
    let bucket_entry = paths.table_bucket_entry_path(&bucket);
    let directory = format!("{}/table-entry-directory/v1/", bucket_entry.rsplit_once('/').unwrap().0);
    let real = format!("{directory}analytics/tables/events_00/table-entry.json");
    // Entry writers add candidates only while the directory is active; seed the
    // one a backfill would have written so cleanup has a valid candidate to keep.
    let real_target = format!("{}analytics/tables/events_00/table-entry.json", paths.namespace_entries_prefix(&bucket));
    backend
        .put_object(RUSTFS_META_BUCKET, &real, real_target.into_bytes(), TableCatalogPutPrecondition::IfAbsent)
        .await
        .unwrap();
    assert!(backend.object_exists(RUSTFS_META_BUCKET, &real).await.unwrap());
    for (suffix, target_suffix) in [
        ("bad segment/tables/x/table-entry.json", "bad segment/tables/x/table-entry.json"),
        ("analytics/tables/forged/table-entry.json", "analytics/tables/events_00/table-entry.json"),
    ] {
        let unknown = format!("{directory}{suffix}");
        let target = format!("{}{target_suffix}", paths.namespace_entries_prefix(&bucket));
        backend
            .put_object(RUSTFS_META_BUCKET, &unknown, target.into_bytes(), TableCatalogPutPrecondition::IfAbsent)
            .await
            .unwrap();
        let publication = TableCommitObjectBackend::trusted(backend.clone());
        assert!(
            cleanup_empty_table_bucket_response(&catalog, &publication, &storage, &bucket)
                .await
                .is_err()
        );
        assert!(backend.object_exists(RUSTFS_META_BUCKET, &unknown).await.unwrap());
        assert!(backend.object_exists(RUSTFS_META_BUCKET, &real).await.unwrap());
        assert!(backend.object_exists(&bucket, &metadata[0]).await.unwrap());
        backend.delete_object(RUSTFS_META_BUCKET, &unknown).await.unwrap();
    }
    let publication = TableCommitObjectBackend::trusted(backend.clone());
    assert!(
        !cleanup_empty_table_bucket_response(&catalog, &publication, &storage, &bucket)
            .await
            .unwrap()
            .enabled
    );
    assert!(!backend.object_exists(RUSTFS_META_BUCKET, &real).await.unwrap());
}

#[tokio::test]
#[serial_test::serial]
async fn cleanup_empty_table_bucket_validates_authorization_and_metadata_before_deleting() {
    let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = format!("cleanup-check-{}", Uuid::new_v4().simple());
    let backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new(object_store.clone());
    let catalog = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
        backend.clone(),
        crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
    );
    let metadata_objects = create_dropped_empty_tables_for_cleanup(&catalog, &backend, object_store.as_ref(), &bucket, 2).await;
    let publication = TableCommitObjectBackend::rolling_upgrade(backend.clone());
    assert!(
        cleanup_empty_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket)
            .await
            .is_err()
    );
    for object in &metadata_objects {
        assert!(backend.object_exists(&bucket, object).await.unwrap());
    }

    let authorizations = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let denied_object = metadata_objects.last().unwrap().clone();
    let publication = TableCommitObjectBackend::test(backend.clone(), authorizations, Some(denied_object.clone()));
    let result = cleanup_empty_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket).await;
    assert_eq!(publication.finish(result).await.unwrap_err().code(), &S3ErrorCode::AccessDenied);
    for object in &metadata_objects {
        assert!(backend.object_exists(&bucket, object).await.unwrap());
    }

    let original = backend.read_object(&bucket, &denied_object).await.unwrap().unwrap().data;
    backend
        .put_object(
            &bucket,
            &denied_object,
            b"{".to_vec(),
            crate::table_catalog::TableCatalogPutPrecondition::Any,
        )
        .await
        .unwrap();
    let publication = TableCommitObjectBackend::trusted(backend.clone());
    assert!(
        cleanup_empty_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket)
            .await
            .is_err()
    );
    for object in &metadata_objects {
        assert!(backend.object_exists(&bucket, object).await.unwrap());
    }
    assert!(
        object_store
            .get_bucket_metadata(&bucket)
            .await
            .unwrap()
            .table_bucket_enabled()
    );

    backend
        .put_object(&bucket, &denied_object, original, crate::table_catalog::TableCatalogPutPrecondition::Any)
        .await
        .unwrap();
    let publication = TableCommitObjectBackend::trusted(backend);
    assert!(
        !cleanup_empty_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket)
            .await
            .unwrap()
            .enabled
    );
    object_store.delete_bucket(&bucket, &Default::default()).await.unwrap();
}

#[tokio::test]
#[serial_test::serial]
async fn cleanup_empty_table_bucket_handler_enforces_request_object_permissions() {
    temp_env::async_with_vars(
        [
            (
                crate::table_catalog::ENV_TABLE_CATALOG_BACKING,
                Some(crate::table_catalog::TABLE_CATALOG_BACKING_OBJECT),
            ),
            (crate::table_catalog::ENV_TABLE_CATALOG_PUBLICATION_FENCE_FLEET_CONFIRMED, Some("true")),
        ],
        async {
            let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let bucket = format!("cleanup-request-{}", Uuid::new_v4().simple());
            rustfs_iam::store::object::ObjectStore::new(object_store.clone())
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .unwrap();
            let iam = rustfs_iam::build_iam_sys(object_store.clone()).await.unwrap();
            let access_key = "cleanup-request-user";
            let secret_key = "cleanup-request-user-secret";
            iam.create_user(
                access_key,
                &AddOrUpdateUserReq {
                    secret_key: secret_key.to_string(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .unwrap();
            let context = Arc::new(AppContext::new(
                object_store.clone(),
                Arc::new(RequestIam { handle: iam.clone() }),
                Arc::new(RequestKms),
            ));
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "cleanup-request-root".to_string(),
                secret_key: "cleanup-request-root-secret".to_string(),
                status: "on".to_string(),
                ..Default::default()
            }));
            let backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new_with_registration_cache(
                object_store.clone(),
                context.table_catalog_registration_cache(),
            );
            let catalog = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
                backend.clone(),
                crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
            );
            let metadata_objects =
                create_dropped_empty_tables_for_cleanup(&catalog, &backend, object_store.as_ref(), &bucket, 2).await;
            let request = |prefix: &str| {
                table_catalog_request_builder(
                    context.clone(),
                    Some((access_key, secret_key)),
                    Method::DELETE,
                    &format!("{prefix}/v1/buckets/{bucket}?cleanup=true"),
                )
                .build()
            };
            let object_resource = format!("arn:aws:s3:::{bucket}/*");
            let first_metadata_resource = format!("arn:aws:s3:::{bucket}/{}", metadata_objects[0]);
            for (policy_name, object_statements, allowed) in [
                ("cleanup-request-no-read", Vec::new(), false),
                (
                    "cleanup-request-partial-delete",
                    vec![
                        serde_json::json!({"Effect":"Allow","Action":["s3:GetObject"],"Resource":[object_resource]}),
                        serde_json::json!({"Effect":"Allow","Action":["s3:DeleteObject"],"Resource":[first_metadata_resource]}),
                    ],
                    false,
                ),
                (
                    "cleanup-request-full",
                    vec![serde_json::json!({
                        "Effect":"Allow",
                        "Action":["s3:GetObject","s3:DeleteObject"],
                        "Resource":[object_resource],
                    })],
                    true,
                ),
            ] {
                let mut statements = vec![serde_json::json!({"Effect":"Allow","Action":["admin:SetTableBucket"]})];
                statements.extend(object_statements);
                let policy = serde_json::to_vec(&serde_json::json!({"Version":"2012-10-17","Statement":statements})).unwrap();
                iam.set_policy(policy_name, Policy::parse_config(&policy).unwrap())
                    .await
                    .unwrap();
                iam.policy_db_set(access_key, UserType::Reg, false, policy_name)
                    .await
                    .unwrap();

                let result = call_disable_table_bucket_handler(request(if allowed { "/_iceberg" } else { "/iceberg" })).await;
                if allowed {
                    let (status, _, body) = result
                        .expect("request-scoped object permissions should authorize cleanup")
                        .into_parts();
                    assert_eq!(status, StatusCode::OK);
                    let body = http_body_util::BodyExt::collect(body)
                        .await
                        .expect("cleanup response body")
                        .to_bytes();
                    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(body["enabled"], false);
                    for object in &metadata_objects {
                        assert!(!backend.object_exists(&bucket, object).await.unwrap());
                    }
                } else {
                    assert_eq!(result.expect_err("request must be denied").code(), &S3ErrorCode::AccessDenied);
                    for object in &metadata_objects {
                        assert!(backend.object_exists(&bucket, object).await.unwrap());
                    }
                    assert!(
                        object_store
                            .get_bucket_metadata(&bucket)
                            .await
                            .unwrap()
                            .table_bucket_enabled()
                    );
                    assert_eq!(
                        catalog.get_table_bucket(&bucket).await.unwrap().unwrap().state,
                        crate::table_catalog::TableCatalogEntryState::Active,
                    );
                }
            }
            object_store.delete_bucket(&bucket, &Default::default()).await.unwrap();
        },
    )
    .await;
}

#[tokio::test]
#[serial_test::serial]
async fn cleanup_empty_table_bucket_retries_after_marker_write_rejection() {
    use crate::table_catalog::TableCommitPublication;

    let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = format!("cleanup-marker-{}", Uuid::new_v4().simple());
    let backend = TestTableCatalogObjectBackend::default();
    let catalog = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
        backend.clone(),
        crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
    );
    let metadata_objects = create_dropped_empty_tables_for_cleanup(&catalog, &backend, object_store.as_ref(), &bucket, 2).await;
    let publication = TableCommitObjectBackend::trusted(backend.clone());
    TableCommitPublication::begin_table_bucket(&publication, &bucket)
        .await
        .unwrap();
    let incarnation = object_store.bucket_incarnation_id_from_disk(&bucket).await.unwrap();
    let mut cleanup = catalog
        .prepare_empty_table_bucket_cleanup(table_bucket_entry_from_metadata_marker(&bucket), &publication)
        .await
        .unwrap();
    catalog
        .execute_empty_table_bucket_cleanup(&mut cleanup, incarnation)
        .await
        .unwrap();
    let marker_result = object_store
        .update_bucket_metadata_config_for_incarnation_validated(
            &bucket,
            crate::table_catalog::TABLE_BUCKET_MARKER_CONFIG,
            Vec::new(),
            incarnation,
            || {
                Err(crate::admin::storage_api::error::StorageError::other(
                    "injected marker publication rejection",
                ))
            },
        )
        .await;
    assert!(marker_result.is_err());
    drop(cleanup);
    TableCommitPublication::complete(&publication);
    for object in &metadata_objects {
        assert!(!backend.object_exists(&bucket, object).await.unwrap());
    }
    assert_eq!(
        catalog.get_table_bucket(&bucket).await.unwrap().unwrap().state,
        crate::table_catalog::TableCatalogEntryState::Deleted,
    );
    assert!(
        object_store
            .get_bucket_metadata(&bucket)
            .await
            .unwrap()
            .table_bucket_enabled()
    );

    let publication = TableCommitObjectBackend::trusted(backend);
    assert!(
        !cleanup_empty_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket)
            .await
            .unwrap()
            .enabled
    );
    assert!(
        !object_store
            .get_bucket_metadata(&bucket)
            .await
            .unwrap()
            .table_bucket_enabled()
    );
    object_store.delete_bucket(&bucket, &Default::default()).await.unwrap();
}

#[tokio::test]
#[serial_test::serial]
async fn cleanup_empty_table_bucket_reads_incarnation_after_publication_wait() {
    let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = format!("cleanup-recreated-{}", Uuid::new_v4().simple());
    let backend = TestTableCatalogObjectBackend::default();
    let catalog = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
        backend.clone(),
        crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
    );
    create_dropped_empty_tables_for_cleanup(&catalog, &backend, object_store.as_ref(), &bucket, 0).await;
    let original_incarnation = object_store.bucket_incarnation_id_from_disk(&bucket).await.unwrap();
    let publication_lock = crate::table_catalog::default_table_bucket_publication_lock_path();
    let guard = backend.acquire_write_lock(&bucket, &publication_lock).await.unwrap();
    let attempts = backend.write_lock_acquisition_count(&bucket, &publication_lock).await;
    let cleanup_bucket = bucket.clone();
    let cleanup_store = object_store.clone();
    let publication = TableCommitObjectBackend::trusted(backend.clone());
    let cleanup = tokio::spawn(async move {
        cleanup_empty_table_bucket_response(&catalog, &publication, cleanup_store.as_ref(), &cleanup_bucket).await
    });
    tokio::time::timeout(StdDuration::from_secs(5), async {
        while backend.write_lock_acquisition_count(&bucket, &publication_lock).await == attempts {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cleanup should wait for its publication lock");

    // Replace the real bucket while the in-memory publication backend holds cleanup at its lock boundary.
    object_store.delete_bucket(&bucket, &Default::default()).await.unwrap();
    object_store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .unwrap();
    enable_table_bucket_marker(object_store.as_ref(), &bucket).await.unwrap();
    let replacement_incarnation = object_store.bucket_incarnation_id_from_disk(&bucket).await.unwrap();
    assert_ne!(replacement_incarnation, original_incarnation);
    drop(guard);
    let response = tokio::time::timeout(StdDuration::from_secs(10), cleanup)
        .await
        .expect("cleanup should resume after publication becomes available")
        .unwrap()
        .expect("cleanup must use the incarnation observed while holding its publication lock");
    assert!(!response.enabled);
    assert_eq!(
        object_store.bucket_incarnation_id_from_disk(&bucket).await.unwrap(),
        replacement_incarnation
    );
    object_store.delete_bucket(&bucket, &Default::default()).await.unwrap();
}

#[tokio::test]
#[serial_test::serial]
async fn cleanup_empty_table_bucket_retries_metadata_delete_failures_without_removing_protection() {
    use crate::admin::storage_api::RUSTFS_META_BUCKET;
    use crate::table_catalog::{TableCatalogEntryState, TableCatalogObjectPaths};

    let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    for fail_after_delete in [false, true] {
        let bucket = format!("cleanup-retry-{}", Uuid::new_v4().simple());
        let backend = TestTableCatalogObjectBackend::content_addressed();
        let catalog = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
            backend.clone(),
            crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
        );
        let mut metadata_objects =
            create_dropped_empty_tables_for_cleanup(&catalog, &backend, object_store.as_ref(), &bucket, 3).await;
        metadata_objects.sort();
        let paths = TableCatalogObjectPaths::default();
        let index_prefix = paths.warehouse_index_entries_prefix(&bucket);
        let indexes = backend.list_objects(RUSTFS_META_BUCKET, &index_prefix).await.unwrap();
        assert!(indexes.len() >= metadata_objects.len());
        if fail_after_delete {
            backend.fail_after_next_delete(&bucket, &metadata_objects[1]).await;
        } else {
            backend.fail_delete_attempt(&bucket, &metadata_objects[1], 1).await;
        }

        let publication = TableCommitObjectBackend::trusted(backend.clone());
        let error = cleanup_empty_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("injected"));
        assert!(!backend.object_exists(&bucket, &metadata_objects[0]).await.unwrap());
        assert_eq!(backend.object_exists(&bucket, &metadata_objects[1]).await.unwrap(), !fail_after_delete);
        assert!(backend.object_exists(&bucket, &metadata_objects[2]).await.unwrap());
        assert_eq!(backend.list_objects(RUSTFS_META_BUCKET, &index_prefix).await.unwrap(), indexes);
        assert_eq!(
            catalog.get_table_bucket(&bucket).await.unwrap().unwrap().state,
            TableCatalogEntryState::Active
        );
        assert!(
            object_store
                .get_bucket_metadata(&bucket)
                .await
                .unwrap()
                .table_bucket_enabled()
        );

        let restarted = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
            backend.clone(),
            crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
        );
        let publication = TableCommitObjectBackend::trusted(backend.clone());
        assert!(
            !cleanup_empty_table_bucket_response(&restarted, &publication, object_store.as_ref(), &bucket)
                .await
                .unwrap()
                .enabled
        );
        assert!(backend.list_objects(&bucket, "").await.unwrap().is_empty());
        assert!(
            backend
                .list_objects(RUSTFS_META_BUCKET, &index_prefix)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            restarted.get_table_bucket(&bucket).await.unwrap().unwrap().state,
            TableCatalogEntryState::Deleted
        );
        assert!(
            !object_store
                .get_bucket_metadata(&bucket)
                .await
                .unwrap()
                .table_bucket_enabled()
        );
        object_store.delete_bucket(&bucket, &Default::default()).await.unwrap();
    }
}

#[tokio::test]
#[serial_test::serial]
async fn cleanup_empty_table_bucket_retries_partial_warehouse_index_deletion() {
    use crate::admin::storage_api::RUSTFS_META_BUCKET;
    use crate::table_catalog::{TableCatalogEntryState, TableCatalogObjectPaths};

    let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = format!("cleanup-index-retry-{}", Uuid::new_v4().simple());
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let catalog = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
        backend.clone(),
        crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
    );
    create_dropped_empty_tables_for_cleanup(&catalog, &backend, object_store.as_ref(), &bucket, 2).await;
    let index_prefix = TableCatalogObjectPaths::default().warehouse_index_entries_prefix(&bucket);
    let indexes = backend.list_objects(RUSTFS_META_BUCKET, &index_prefix).await.unwrap();
    assert!(indexes.len() >= 2);
    let last_index = indexes.last().unwrap();
    backend.fail_delete_attempt(RUSTFS_META_BUCKET, last_index, 1).await;

    let publication = TableCommitObjectBackend::trusted(backend.clone());
    let error = cleanup_empty_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("injected"));
    assert!(backend.list_objects(&bucket, "").await.unwrap().is_empty());
    assert_eq!(
        backend.list_objects(RUSTFS_META_BUCKET, &index_prefix).await.unwrap(),
        vec![last_index.clone()]
    );
    assert_eq!(
        catalog.get_table_bucket(&bucket).await.unwrap().unwrap().state,
        TableCatalogEntryState::Active
    );
    assert!(
        object_store
            .get_bucket_metadata(&bucket)
            .await
            .unwrap()
            .table_bucket_enabled()
    );

    let publication = TableCommitObjectBackend::trusted(backend.clone());
    assert!(
        !cleanup_empty_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket)
            .await
            .unwrap()
            .enabled
    );
    assert!(
        backend
            .list_objects(RUSTFS_META_BUCKET, &index_prefix)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        !object_store
            .get_bucket_metadata(&bucket)
            .await
            .unwrap()
            .table_bucket_enabled()
    );
    object_store.delete_bucket(&bucket, &Default::default()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn cleanup_empty_table_bucket_stops_before_delete_when_publication_lease_is_lost() {
    use crate::admin::storage_api::RUSTFS_META_BUCKET;
    use crate::table_catalog::test_support::RecordingLeaseClient;
    use crate::table_catalog::{TableCatalogEntryState, TableCatalogLockGuard, TableCatalogObjectPaths, TableCommitPublication};
    use rustfs_lock::LockClient;

    let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = format!("cleanup-lease-{}", Uuid::new_v4().simple());
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let catalog = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
        backend.clone(),
        crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
    );
    let metadata_objects = create_dropped_empty_tables_for_cleanup(&catalog, &backend, object_store.as_ref(), &bucket, 1).await;
    let index_prefix = TableCatalogObjectPaths::default().warehouse_index_entries_prefix(&bucket);
    let indexes = backend.list_objects(RUSTFS_META_BUCKET, &index_prefix).await.unwrap();
    let publication = TableCommitObjectBackend::trusted(backend.clone());
    TableCommitPublication::begin_table_bucket(&publication, &bucket)
        .await
        .unwrap();
    let client = Arc::new(RecordingLeaseClient {
        inner: rustfs_lock::LocalClient::with_manager(Arc::new(rustfs_lock::GlobalLockManager::Enabled(Arc::new(
            rustfs_lock::FastObjectLockManager::new(),
        )))),
        acquired: std::sync::Mutex::new(None),
    });
    let lock = rustfs_lock::NamespaceLockWrapper::new(
        rustfs_lock::NamespaceLock::with_clients_and_quorum(
            "cleanup-publication-fence".to_string(),
            vec![client.clone() as Arc<dyn LockClient>],
            1,
        ),
        rustfs_lock::ObjectKey::new(bucket.as_str(), "cleanup-publication-fence"),
        "cleanup-publication-owner".to_string(),
    );
    let guard = lock.get_read_lock(StdDuration::from_secs(5)).await.unwrap();
    let signal = guard.lock_lost_signal().unwrap();
    let lock_id = client.acquired.lock().unwrap().clone().unwrap();
    publication
        .publication
        .lock()
        .guards
        .push(Arc::new(parking_lot::Mutex::new(TableCatalogLockGuard::test_namespace(guard))));
    let mut cleanup = catalog
        .prepare_empty_table_bucket_cleanup(table_bucket_entry_from_metadata_marker(&bucket), &publication)
        .await
        .unwrap();
    let incarnation = object_store.bucket_incarnation_id_from_disk(&bucket).await.unwrap();
    let pause = backend.pause_next_delete(&bucket, &metadata_objects[0]).await;
    let operation = catalog.execute_empty_table_bucket_cleanup(&mut cleanup, incarnation);
    let interfere = async {
        tokio::time::timeout(StdDuration::from_secs(5), pause.wait_started())
            .await
            .unwrap();
        assert!(client.force_release(&lock_id).await.unwrap());
        tokio::time::timeout(StdDuration::from_secs(15), signal.notified())
            .await
            .expect("cleanup publication must observe lease loss");
        pause.release();
    };
    let (result, ()) = tokio::join!(operation, interfere);
    assert!(matches!(result, Err(crate::table_catalog::TableCatalogStoreError::Unavailable(_))));
    drop(cleanup);
    TableCommitPublication::complete(&publication);
    assert!(backend.object_exists(&bucket, &metadata_objects[0]).await.unwrap());
    assert_eq!(backend.list_objects(RUSTFS_META_BUCKET, &index_prefix).await.unwrap(), indexes);
    assert_eq!(
        catalog.get_table_bucket(&bucket).await.unwrap().unwrap().state,
        TableCatalogEntryState::Active
    );
    assert!(
        object_store
            .get_bucket_metadata(&bucket)
            .await
            .unwrap()
            .table_bucket_enabled()
    );

    let publication = TableCommitObjectBackend::trusted(backend.clone());
    assert!(
        !cleanup_empty_table_bucket_response(&catalog, &publication, object_store.as_ref(), &bucket)
            .await
            .unwrap()
            .enabled
    );
    assert!(!backend.object_exists(&bucket, &metadata_objects[0]).await.unwrap());
    assert!(
        !object_store
            .get_bucket_metadata(&bucket)
            .await
            .unwrap()
            .table_bucket_enabled()
    );
    object_store.delete_bucket(&bucket, &Default::default()).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn publication_deadline_first_fenced_metadata_put_finishes_after_budget() {
    use crate::table_catalog::{TableCatalogObjectBackend, TableCatalogPutPrecondition, TableCommitPublication};
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let publication = TableCommitObjectBackend::trusted(backend.clone());
    publication.begin_table_bucket("warehouse").await.unwrap();
    let key = "generated.metadata.json";
    let pause = backend.pause_next_put("warehouse", key).await;
    let worker = publication.clone();
    let put = tokio::spawn(async move {
        worker
            .put_object("warehouse", key, b"{}".to_vec(), TableCatalogPutPrecondition::IfAbsent)
            .await
    });
    pause.wait_started().await;
    tokio::time::advance(crate::storage_api::table::get_lock_acquire_timeout() + StdDuration::from_millis(1)).await;
    assert!(publication.holds_table_bucket("warehouse"));
    assert!(!put.is_finished());
    pause.release();
    put.await.unwrap().unwrap();
    publication
        .preparation
        .read(&publication, backend.object_metadata("warehouse", key))
        .await
        .unwrap()
        .unwrap();
    assert!(publication.holds_table_bucket("warehouse"));
    publication.complete();
}

#[tokio::test(start_paused = true)]
async fn publication_deadline_expired_create_removes_its_initial_metadata_file() {
    use crate::table_catalog::{
        ObjectTableCatalogStore, TableCatalogObjectBackend, TableCatalogObjectPaths, TableCatalogStore, TableCommitPublication,
        publication_preparation_timeout,
    };
    let backend = TestTableCatalogObjectBackend::content_addressed();
    let store = ObjectTableCatalogStore::new(backend.clone());
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace should parse");
    ensure_table_bucket_entry(&store, "warehouse", true)
        .await
        .expect("table bucket entry should be seeded");
    create_namespace_response(
        &store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("namespace should be created");
    let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "name": "events",
        "schema": {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]}
    }))
    .expect("create table request should parse");
    let publication = TableCommitObjectBackend::trusted(backend.clone());
    // Pause the registration inventory, which runs after the initial metadata file is written.
    let entry_path = TableCatalogObjectPaths::default().table_entry_path(
        "warehouse",
        &namespace,
        &crate::table_catalog::IdentifierSegment::parse("events").expect("table should parse"),
    );
    let pause = backend
        .pause_before_next_read(crate::admin::storage_api::RUSTFS_META_BUCKET, &entry_path)
        .await;
    let creating = {
        let store = store.clone();
        let publication = publication.clone();
        let namespace = namespace.clone();
        tokio::spawn(async move { create_table_response(&store, &publication, "warehouse", &namespace, request, true).await })
    };
    pause.wait_started().await;
    let metadata_files = |state: &crate::table_catalog::test_support::TestCatalogObjectState| {
        state
            .objects
            .keys()
            .filter(|(bucket, object)| bucket == "warehouse" && object.ends_with(".metadata.json"))
            .map(|(_, object)| object.clone())
            .collect::<Vec<_>>()
    };
    let written = metadata_files(&*backend.state.lock().await);
    assert_eq!(written.len(), 1, "the initial metadata file precedes registration");
    tokio::time::advance(publication_preparation_timeout() + StdDuration::from_millis(1)).await;
    let error = creating
        .await
        .unwrap()
        .expect_err("the expired preparation must refuse the create");
    assert_eq!(error.status_code(), Some(StatusCode::SERVICE_UNAVAILABLE));
    pause.release();
    assert!(
        metadata_files(&*backend.state.lock().await).is_empty(),
        "the unpublished metadata file is removed"
    );
    assert_eq!(
        backend
            .state
            .lock()
            .await
            .delete_attempts
            .get(&("warehouse".to_string(), written[0].clone())),
        Some(&1)
    );
    assert!(store.load_table("warehouse", "analytics", "events").await.unwrap().is_none());
    assert!(!publication.holds_table_bucket("warehouse"));
    // The bucket is writable again: nothing of the expired create remains to collide with.
    let _writer = backend
        .acquire_read_lock("warehouse", &crate::table_catalog::default_table_bucket_publication_lock_path())
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn publication_deadline_slow_head_clears_partial_http_preparation() {
    use crate::table_catalog::test_support::TestCatalogObjectPause;
    use crate::table_catalog::{TableCatalogObjectBackend, TableCommitPublication};
    let backend = TestTableCatalogObjectBackend::content_addressed();
    backend.seed_object("warehouse", "data/file.parquet", b"data".to_vec()).await;
    let publication = TableCommitObjectBackend::trusted(backend.clone());
    publication.object_exists("warehouse", "data/file.parquet").await.unwrap();
    publication.begin_table_bucket("warehouse").await.unwrap();
    let pause = TestCatalogObjectPause::default();
    backend
        .state
        .lock()
        .await
        .pause_metadata
        .insert(("warehouse".to_string(), "data/file.parquet".to_string()), pause.clone());
    let preparing = {
        let publication = publication.clone();
        tokio::spawn(async move { publication.prepare("warehouse", "analytics", "events").await })
    };
    pause.wait_started().await;
    tokio::time::advance(crate::storage_api::table::get_lock_acquire_timeout() + StdDuration::from_millis(1)).await;
    assert!(
        matches!(preparing.await.unwrap(), Err(crate::table_catalog::TableCatalogStoreError::Unavailable(message)) if message.contains("preparation deadline"))
    );
    assert!(!publication.holds_table_bucket("warehouse"));
    assert!(!publication.holds_table("warehouse", "analytics", "events"));
    assert!(publication.publication.lock().observed_objects.is_empty());
    assert!(backend.state.lock().await.put_attempts.is_empty());
    pause.release();
    let _writer = backend
        .acquire_read_lock("warehouse", &crate::table_catalog::default_table_bucket_publication_lock_path())
        .await
        .unwrap();
}

#[tokio::test]
#[serial_test::serial]
async fn directory_management_handlers_enforce_migration_permission_before_mutation() {
    temp_env::async_with_vars([
        (crate::table_catalog::ENV_TABLE_CATALOG_BACKING, Some("object")),
        ("RUSTFS_TABLE_CATALOG_DIRECTORY_INDEX", Some("true")),
        ("RUSTFS_TABLE_CATALOG_DIRECTORY_INDEX_FLEET_CONFIRMED", Some("true")),
    ], async {

    let (_temp_dir, _disks, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    object_store
        .make_bucket("warehouse", &MakeBucketOptions::default())
        .await
        .unwrap();
    rustfs_iam::store::object::ObjectStore::new(object_store.clone())
        .save_iam_config(
            serde_json::json!({"version": 1}),
            format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
        )
        .await
        .unwrap();
    let iam = rustfs_iam::build_iam_sys(object_store.clone()).await.unwrap();
    let access_key = "directory-upgrade-user";
    let secret_key = "directory-upgrade-secret";
    iam.create_user(
        access_key,
        &AddOrUpdateUserReq {
            secret_key: secret_key.to_string(),
            policy: None,
            status: AccountStatus::Enabled,
        },
    )
    .await
    .unwrap();
    let context = Arc::new(AppContext::new(
        object_store.clone(),
        Arc::new(RequestIam { handle: iam.clone() }),
        Arc::new(RequestKms),
    ));
    assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
        access_key: "directory-root".to_string(),
        secret_key: "directory-root-secret".to_string(),
        status: "on".to_string(),
        ..Default::default()
    }));
    let setup = table_catalog_handler_request(context.clone(), access_key, secret_key);
    let backend = table_catalog_backend_from_envelope(setup.envelope()).unwrap();
    let configured = table_catalog_store_from_backend(backend.clone()).unwrap();
    enable_table_bucket_marker(object_store.as_ref(), "warehouse").await.unwrap();
    ensure_table_bucket_entry(&configured, "warehouse", true).await.unwrap();

    for (name, policy, allowed) in [
        (
            "directory-maintenance",
            serde_json::json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:RunTableMaintenance"]}]}),
            false,
        ),
        (
            "directory-denied",
            serde_json::json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:*"]},{"Effect":"Deny","Action":["admin:MigrateTableCatalog"]}]}),
            false,
        ),
        (
            "directory-warehouse-denied",
            serde_json::json!({
                "Version":"2012-10-17",
                "Statement":[
                    {"Effect":"Allow","Action":["admin:*"],"Resource":"*"},
                    {"Effect":"Deny","Action":["admin:MigrateTableCatalog"],"Resource":"arn:aws:s3:::warehouse"}
                ]
            }),
            false,
        ),
        (
            "directory-migrator",
            serde_json::json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:MigrateTableCatalog"]}]}),
            true,
        ),
    ] {
        iam.set_policy(name, Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
            .await
            .unwrap();
        iam.policy_db_set(access_key, UserType::Reg, false, name).await.unwrap();
        for prefix in ["/iceberg/v1", "/_iceberg/v1"] {
            let mut router = matchit::Router::new();
            router
                .insert(format!("{prefix}/{{warehouse}}/catalog/directory"), ())
                .unwrap();
            let uri = format!("{prefix}/warehouse/catalog/directory");
            let directory_request = |method: Method| {
                table_catalog_request_builder(context.clone(), Some((access_key, secret_key)), method, &uri).build()
            };
            let request = directory_request(Method::DELETE);
            let matched = router.at(&uri).unwrap();
            let result = DisableTableDirectoryHandler {}.call(request, matched.params).await;
            if allowed {
                assert_eq!(result.unwrap().into_parts().0, StatusCode::OK);
            } else {
                assert_eq!(result.unwrap_err().code(), &S3ErrorCode::AccessDenied);
                let request = directory_request(Method::POST);
                let matched = router.at(&uri).unwrap();
                assert_eq!(
                    AdvanceTableDirectoryHandler {}
                        .call(request, matched.params)
                        .await
                        .unwrap_err()
                        .code(),
                    &S3ErrorCode::AccessDenied
                );
            }
            if allowed {
                for expected_phase in ["building", "ready"] {
                    let request = directory_request(Method::POST);
                    let matched = router.at(&uri).unwrap();
                    let response = AdvanceTableDirectoryHandler {}.call(request, matched.params).await.unwrap();
                    let (status, _, bytes) = response_parts(response).await;
                    assert_eq!(status, StatusCode::OK);
                    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                    assert_eq!(value["phase"], expected_phase);
                }
                let request = directory_request(Method::DELETE);
                let matched = router.at(&uri).unwrap();
                assert_eq!(
                    DisableTableDirectoryHandler {}.call(request, matched.params).await.unwrap().into_parts().0,
                    StatusCode::OK
                );
            }
            let object_catalog = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
            assert!(
                object_catalog
                    .table_directory_status("warehouse")
                    .await
                    .unwrap()
                    .phase
                    .is_none(),
                "denied requests and idempotent rollback must not activate a directory"
            );
        }
    }
    }).await;
}

/// An injected server slot that has not finished startup must fail closed
/// rather than fall back to the ambient process context.
#[tokio::test]
async fn envelope_helpers_fail_closed_on_an_empty_server_slot() {
    let request = TestRequest::new(http::Method::GET, "/rustfs/admin/v3/tables")
        .extension(ServerContextSlot::new())
        .build();
    let envelope = request.envelope();

    let backend = table_catalog_backend_from_envelope(envelope)
        .map(|_| ())
        .expect_err("empty slot has no context");
    assert_eq!(backend.message(), Some("request application context is not initialized"));
    assert_eq!(
        table_catalog_store_from_envelope(envelope)
            .map(|_| ())
            .expect_err("store needs a context")
            .message(),
        backend.message()
    );
    assert!(table_catalog_object_store_from_envelope(envelope).is_err());

    let enabled = table_bucket_enabled_from_envelope(envelope, "probe")
        .await
        .expect_err("empty slot has no store");
    assert_eq!(enabled.message(), Some("request object store is not initialized"));
    assert_eq!(
        ensure_table_bucket_enabled_from_envelope(envelope, "probe")
            .await
            .expect_err("ensure fails closed too")
            .message(),
        enabled.message()
    );
}
