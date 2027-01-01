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

//! The table data plane's share of S3 authorization, on the owned request: which object actions
//! map to table metadata actions, which ones need the publication fence, how table listings hide
//! unauthorized objects and seal their cursors, how catalog failures are answered, and how a
//! request reuses the table resolution and fences it already holds.
//!
//! Responsible for: `storage::authorization::table_data_plane` and the multipart authorization
//! functions' use of the publication fence, driven through `RequestEnvelope`.
//! Not responsible for: the table catalog's own storage, or the listing use cases that consume
//! the listing snapshot.
//! Upstream: the owned request fixture, the gating test stores, and the table catalog.
//! Downstream: `storage::authorization` and `storage::access_owned`.

use crate::storage::access_owned::object_commit::{
    CopySourceObject, authorize_complete_multipart_upload, authorize_upload_part_copy,
};
use crate::storage::access_owned::object_write::authorize_upload_part;
use crate::storage::authorization::tests::fixture::{request, server_context};
use crate::storage::authorization::{
    AuthorizationRequest, TABLE_DATA_PLANE_LIST_CURSOR_MAX_ENCODED_LEN, TableDataPlaneListAccess,
    TableDataPlaneListCursorPosition, TableDataPlaneListResource, TableDataPlanePublicationGuards,
    require_owned_reserved_table_object, retain_table_bucket_publication_guard, table_catalog_backend_for_data_plane,
    table_data_plane_admin_action, table_data_plane_content_mutation, table_data_plane_resource_for_request,
    table_publication_guard_error,
};
use crate::storage::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};
use http::Method;
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::S3ErrorCode;
use serial_test::serial;
use std::sync::Arc;

#[test]
fn table_data_plane_admin_action_maps_s3_object_operations() {
    assert_eq!(
        table_data_plane_admin_action(Action::S3Action(S3Action::GetObjectAction)),
        Some(rustfs_policy::policy::action::AdminAction::GetTableMetadataAction)
    );
    assert_eq!(
        table_data_plane_admin_action(Action::S3Action(S3Action::PutObjectAction)),
        Some(rustfs_policy::policy::action::AdminAction::SetTableMetadataAction)
    );
    assert_eq!(
        table_data_plane_admin_action(Action::S3Action(S3Action::PutObjectTaggingAction)),
        Some(rustfs_policy::policy::action::AdminAction::SetTableMetadataAction)
    );
    assert_eq!(
        table_data_plane_admin_action(Action::S3Action(S3Action::DeleteObjectAction)),
        Some(rustfs_policy::policy::action::AdminAction::SetTableMetadataAction)
    );
    assert_eq!(
        table_data_plane_admin_action(Action::S3Action(S3Action::GetObjectTaggingAction)),
        Some(rustfs_policy::policy::action::AdminAction::GetTableMetadataAction)
    );
    assert_eq!(table_data_plane_admin_action(Action::S3Action(S3Action::ListBucketAction)), None);
}

fn table_list_access(allowed: bool) -> TableDataPlaneListAccess {
    TableDataPlaneListAccess {
        bucket: "analytics".to_string(),
        principal_fingerprint: "principal".to_string(),
        snapshot_fingerprint: "snapshot".to_string(),
        cursor_key: [0x42; 32],
        resources: vec![TableDataPlaneListResource {
            resource: crate::table_catalog::TableDataPlaneResource {
                table_bucket: "analytics".to_string(),
                namespace: "sales".to_string(),
                table: "orders".to_string(),
                table_id: "table-id".to_string(),
                warehouse_object_prefix: "tables/table-id/".to_string(),
            },
            allowed,
        }],
    }
}

/// The listing authorization hands its table snapshot to the use case through the request it
/// was given.
#[test]
fn table_list_access_reaches_the_use_case_from_either_edge() {
    let access = TableDataPlaneListAccess::test_listing_fixture("bucket");

    let mut envelope = request(Method::GET).build();
    assert!(envelope.table_list_access().is_none());

    AuthorizationRequest::install_table_list_access(&mut envelope, access);

    assert!(envelope.table_list_access().is_some());
}

#[test]
fn table_list_access_hides_unauthorized_table_objects_and_reserved_metadata() {
    let denied = table_list_access(false);
    assert!(!denied.allows_object("tables/table-id/data/file.parquet"));
    assert!(
        !denied.allows_object(".rustfs-table/warehouses/default/namespaces/sales/tables/orders/metadata/00001.metadata.json")
    );
    assert!(!denied.allows_object(".rustfs-table/private/catalog.json"));
    assert!(denied.allows_object("ordinary/file.txt"));

    let allowed = table_list_access(true);
    assert!(allowed.allows_object("tables/table-id/data/file.parquet"));
    assert!(
        !allowed.allows_object(".rustfs-table/warehouses/default/namespaces/sales/tables/orders/metadata/00001.metadata.json")
    );
    assert!(!allowed.allows_object(".rustfs-table/private/catalog.json"));
}

#[test]
fn table_list_cursor_is_confidential_and_bound_to_the_request_snapshot() {
    let access = table_list_access(true);
    let marker = "tables/hidden/data/file.parquet";
    let token = access
        .encode_cursor(
            "ListObjectsV2",
            "tables/",
            Some("/"),
            1000,
            TableDataPlaneListCursorPosition {
                marker: Some(marker.to_string()),
                version_marker: None,
                common_prefix: None,
            },
        )
        .expect("cursor should encode");
    assert!(!token.contains(marker));
    let decoded = access
        .decode_cursor("ListObjectsV2", "tables/", Some("/"), 1000, &token)
        .expect("cursor should decode");
    assert_eq!(decoded.marker(), Some(marker));

    let mut changed = access.clone();
    changed.snapshot_fingerprint = "changed".to_string();
    assert!(
        changed
            .decode_cursor("ListObjectsV2", "tables/", Some("/"), 1000, &token)
            .is_err()
    );
    assert!(
        access
            .decode_cursor("ListObjectsV2", "other/", Some("/"), 1000, &token)
            .is_err()
    );
    let mut rotated_key = access.clone();
    rotated_key.cursor_key[0] ^= 1;
    assert!(
        rotated_key
            .decode_cursor("ListObjectsV2", "tables/", Some("/"), 1000, &token)
            .is_err()
    );
    assert!(
        access
            .decode_cursor(
                "ListObjectsV2",
                "tables/",
                Some("/"),
                1000,
                &"x".repeat(TABLE_DATA_PLANE_LIST_CURSOR_MAX_ENCODED_LEN + 1),
            )
            .is_err()
    );
}

#[test]
fn reserved_table_metadata_requires_an_active_table_owner() {
    let error = require_owned_reserved_table_object::<()>(
        ".rustfs-table/warehouses/default/namespaces/analytics/tables/events/metadata/00001.metadata.json",
        None,
    )
    .expect_err("unowned reserved metadata must fail closed");
    assert_eq!(error.code(), &S3ErrorCode::AccessDenied);

    assert!(
        require_owned_reserved_table_object("objects/data.parquet", None::<()>)
            .unwrap()
            .is_none()
    );
    assert!(
        require_owned_reserved_table_object(".rustfs-table/metadata.json", Some(()))
            .unwrap()
            .is_some()
    );
}

#[test]
fn table_data_plane_publication_guard_covers_content_mutations_only() {
    for action in [
        S3Action::PutObjectAction,
        S3Action::DeleteObjectAction,
        S3Action::DeleteObjectVersionAction,
        S3Action::RestoreObjectAction,
        S3Action::ReplicateObjectAction,
        S3Action::ReplicateDeleteAction,
        S3Action::PutObjectFanOutAction,
    ] {
        assert!(table_data_plane_content_mutation(Action::S3Action(action)));
    }
    for action in [
        S3Action::GetObjectAction,
        S3Action::PutObjectTaggingAction,
        S3Action::DeleteObjectTaggingAction,
        S3Action::ListBucketAction,
    ] {
        assert!(!table_data_plane_content_mutation(Action::S3Action(action)));
    }
}

/// The message `ApiError::error_code_to_message` writes for `ServiceUnavailable`.
const SERVICE_UNAVAILABLE_MESSAGE: &str = "The service is unavailable. Please retry.";
/// The message `ApiError::error_code_to_message` writes for `InternalError`.
const INTERNAL_ERROR_MESSAGE: &str = "We encountered an internal error, please try again.";

/// Whether the error carries a `Retry-After` response header, which is the only place the
/// gateway's error rendering (`gateway_handlers::error::handler_error`) takes it from.
fn carries_retry_after(err: &rustfs_s3_types::S3Error) -> bool {
    err.headers()
        .is_some_and(|headers| headers.contains_key(http::header::RETRY_AFTER))
}

#[test]
fn table_publication_guard_unavailable_errors_are_retryable() {
    use crate::table_catalog::TableCatalogStoreError;

    for message in [
        "failed to acquire catalog migration lock: Quorum not reached: required 2, achieved 1",
        "failed to acquire catalog migration lock: lock acquisition timed out after 5s",
        "peer unavailable",
        "",
    ] {
        let error = TableCatalogStoreError::Unavailable(message.to_string());
        let err = table_publication_guard_error(error);
        assert_eq!(err.code(), &S3ErrorCode::ServiceUnavailable, "{message}");
        assert_eq!(
            err.status_code().or_else(|| err.code().status_code()),
            Some(http::StatusCode::SERVICE_UNAVAILABLE)
        );
        assert_eq!(err.message(), Some(SERVICE_UNAVAILABLE_MESSAGE));
        assert!(!carries_retry_after(&err));
    }
}

#[test]
fn table_publication_guard_non_retryable_errors_stay_internal() {
    use crate::table_catalog::TableCatalogStoreError;

    let message = "temporarily unavailable: timeout: quorum not reached".to_string();
    for error in [
        TableCatalogStoreError::Internal(message.clone()),
        TableCatalogStoreError::Invalid(message.clone()),
        TableCatalogStoreError::Unsupported(message.clone()),
        TableCatalogStoreError::NotFound(message.clone()),
        TableCatalogStoreError::NamespaceNotFound(message.clone()),
        TableCatalogStoreError::TableNotFound(message.clone()),
        TableCatalogStoreError::AlreadyExists(message.clone()),
        TableCatalogStoreError::Conflict(message),
    ] {
        let err = table_publication_guard_error(error);
        assert_eq!(err.code(), &S3ErrorCode::InternalError);
        assert_eq!(
            err.status_code().or_else(|| err.code().status_code()),
            Some(http::StatusCode::INTERNAL_SERVER_ERROR)
        );
        assert_eq!(err.message(), Some(INTERNAL_ERROR_MESSAGE));
        assert!(!carries_retry_after(&err));
    }
}

#[tokio::test]
#[serial]
async fn table_data_plane_cold_lookup_does_not_wait_for_backup_while_holding_publication() {
    use crate::table_catalog::{TableCatalogObjectBackend as _, TableCatalogStore as _};
    let (_temp_dir, _disk_paths, object_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = "cold-authorization";
    object_store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create table bucket");
    let server_ctx = server_context(object_store.clone());
    let mut request_envelope = request(Method::PUT).server_context(&server_ctx).build();
    let backend = table_catalog_backend_for_data_plane(&request_envelope).expect("request backend");
    let catalog = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
        backend.clone(),
        crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
    );
    catalog
        .put_table_bucket(crate::table_catalog::TableBucketEntry {
            vector_bucket_binding: None,
            version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
            table_bucket: bucket.to_string(),
            catalog_type: crate::table_catalog::TABLE_BUCKET_CATALOG_TYPE.to_string(),
            warehouse_root: format!("s3://{bucket}/"),
            state: crate::table_catalog::TableCatalogEntryState::Active,
            properties: Default::default(),
            active_rename_id: None,
            created_at: None,
            updated_at: None,
        })
        .await
        .expect("newly enabled catalog entry");
    retain_table_bucket_publication_guard(&mut request_envelope, bucket)
        .await
        .expect("S3 owns publication first");
    let backup_guard = backend
        .acquire_write_lock(
            crate::admin::storage_api::RUSTFS_META_BUCKET,
            &crate::table_catalog::TableCatalogObjectPaths::default().catalog_backup_fence_lock_path(bucket),
        )
        .await
        .expect("backup owns its catalog fence");
    let resource = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        table_data_plane_resource_for_request(&mut request_envelope, bucket, "ordinary-object", true),
    )
    .await
    .expect("cold S3 lookup must not wait for the backup catalog fence")
    .expect("resolve newly enabled table bucket");
    assert!(resource.is_none());
    assert!(
        request_envelope
            .table_publication_guards()
            .expect("retained publication")
            .state
            .lock()
            .missing_resources
            .contains(&(bucket.to_string(), "ordinary-object".to_string()))
    );
    drop(backup_guard);
    drop(request_envelope);
    let mut read_request = request(Method::GET).server_context(&server_ctx).build();
    table_data_plane_resource_for_request(&mut read_request, bucket, "ordinary-object", true)
        .await
        .expect("unfenced reads retain normal index initialization");
    assert!(
        backend
            .read_object(
                crate::admin::storage_api::RUSTFS_META_BUCKET,
                &crate::table_catalog::TableCatalogObjectPaths::default().warehouse_index_state_path(bucket),
            )
            .await
            .expect("read initialized index marker")
            .is_some()
    );
}

#[tokio::test]
#[serial]
async fn multipart_parts_skip_table_publication_fence_but_completion_retains_it() {
    // Until the fleet is confirmed, completion takes the table-bucket fence as before.
    let _fleet = crate::storage::authorization::ordinary_bucket_write_gate_for_test(false);
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let server_ctx = server_context(Arc::clone(&store));
    let bucket = format!("multipart-table-fence-{}", uuid::Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("test bucket should be created");
    let policy_json = format!(
        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:GetObject","s3:PutObject"],"Resource":["arn:aws:s3:::{bucket}/*"]}}]}}"#
    );
    let mut metadata = (*crate::storage::get_bucket_metadata(&bucket)
        .await
        .expect("new bucket metadata should be cached"))
    .clone();
    metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("test bucket policy should parse"));
    metadata.policy_config_json = policy_json.into_bytes();
    crate::storage::storage_api::set_bucket_metadata(bucket.clone(), metadata)
        .await
        .expect("test bucket policy should be published");

    // UploadPart: upload id `upload-id`, part number 1.
    let mut part_req = request(Method::PUT).req_info().server_context(&server_ctx).build();
    authorize_upload_part(&mut part_req, &server_ctx, &bucket, "object")
        .await
        .expect("anonymous UploadPart should be authorized by the test policy");
    assert!(
        part_req.table_publication_guards().is_none(),
        "staged part data must not retain a table publication fence"
    );

    // UploadPartCopy: upload id `upload-id`, part number 2, source `{bucket}/source`.
    let mut copy_part_req = request(Method::PUT).req_info().server_context(&server_ctx).build();
    authorize_upload_part_copy(
        &mut copy_part_req,
        &server_ctx,
        &bucket,
        "object",
        Some(CopySourceObject {
            bucket: &bucket,
            key: "source",
            version_id: None,
        }),
    )
    .await
    .expect("anonymous UploadPartCopy should be authorized by the test policy");
    assert!(
        copy_part_req.table_publication_guards().is_none(),
        "staged copied part data must not retain a table publication fence"
    );

    // CompleteMultipartUpload: upload id `upload-id`, an empty part list, no `If-Match`.
    let mut complete_req = request(Method::POST).req_info().server_context(&server_ctx).build();
    authorize_complete_multipart_upload(&mut complete_req, &server_ctx, &bucket, "object", false)
        .await
        .expect("anonymous CompleteMultipartUpload should be authorized by the test policy");
    let bucket_fence = (bucket, crate::table_catalog::default_table_bucket_publication_lock_path());
    let guards = complete_req
        .table_publication_guards()
        .expect("completion should retain a table publication fence");
    assert!(guards.state.lock().keys.contains(&bucket_fence));
}

#[tokio::test]
async fn table_data_plane_request_reuses_table_resource_for_distinct_object_while_commit_waits() {
    let resource = crate::table_catalog::TableDataPlaneResource {
        table_bucket: "warehouse".to_string(),
        namespace: "analytics".to_string(),
        table: "events".to_string(),
        table_id: "table-id".to_string(),
        warehouse_object_prefix: "tables/table-id/".to_string(),
    };
    let cached_key = ("warehouse".to_string(), "tables/table-id/".to_string());
    let requested_key = ("warehouse".to_string(), "tables/table-id/data/part-00002.parquet".to_string());
    let retained = TableDataPlanePublicationGuards::default();
    retained.state.lock().resources.insert(cached_key, resource.clone());

    let publication_lock = Arc::new(tokio::sync::Mutex::new(()));
    let request_publication_guard = Arc::clone(&publication_lock).lock_owned().await;
    retained.state.lock().guards.push(Box::new(request_publication_guard));
    let mut req = request(Method::PUT).extension(retained.clone()).build();

    let catalog_lock = Arc::new(tokio::sync::Mutex::new(()));
    let commit_started = Arc::new(tokio::sync::Notify::new());
    let commit_catalog_lock = Arc::clone(&catalog_lock);
    let commit_publication_lock = Arc::clone(&publication_lock);
    let commit_started_signal = Arc::clone(&commit_started);
    let commit = tokio::spawn(async move {
        let _catalog_guard = commit_catalog_lock.lock().await;
        commit_started_signal.notify_one();
        let _publication_guard = commit_publication_lock.lock().await;
    });
    commit_started.notified().await;

    let resolved = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        table_data_plane_resource_for_request(&mut req, &requested_key.0, &requested_key.1, true),
    )
    .await
    .expect("cached table resolution must not wait for the catalog lock")
    .expect("cached table resolution should succeed");
    assert_eq!(resolved, Some(resource));

    retained.state.lock().guards.clear();
    tokio::time::timeout(std::time::Duration::from_secs(1), commit)
        .await
        .expect("commit should continue after the request releases its publication guard")
        .expect("commit task should join");
}

#[tokio::test]
async fn table_data_plane_request_reuses_reserved_warehouse_resource() {
    let resource = crate::table_catalog::TableDataPlaneResource {
        table_bucket: "warehouse".to_string(),
        namespace: "analytics".to_string(),
        table: "events".to_string(),
        table_id: "table-id".to_string(),
        warehouse_object_prefix: ".rustfs-table/custom-warehouse/events/".to_string(),
    };
    let retained = TableDataPlanePublicationGuards::default();
    retained.state.lock().resources.insert(
        (resource.table_bucket.clone(), resource.warehouse_object_prefix.clone()),
        resource.clone(),
    );
    let mut req = request(Method::GET).extension(retained).build();

    let resolved = table_data_plane_resource_for_request(
        &mut req,
        "warehouse",
        ".rustfs-table/custom-warehouse/events/data/part-00001.parquet",
        true,
    )
    .await
    .expect("a reserved-prefix warehouse object should use ordinary table resolution");

    assert_eq!(resolved, Some(resource));
}

#[tokio::test]
async fn table_data_plane_request_reuses_absence_while_bucket_publication_guard_is_held() {
    let key = ("warehouse".to_string(), "tables/new-table/data/file.parquet".to_string());
    let bucket_fence = (key.0.clone(), crate::table_catalog::default_table_bucket_publication_lock_path());
    let retained = TableDataPlanePublicationGuards::default();
    {
        let mut state = retained.state.lock();
        state.keys.insert(bucket_fence);
        state.missing_resources.insert(key.clone());
    }

    let publication_lock = Arc::new(tokio::sync::Mutex::new(()));
    let request_publication_guard = Arc::clone(&publication_lock).lock_owned().await;
    retained.state.lock().guards.push(Box::new(request_publication_guard));
    let mut req = request(Method::PUT).extension(retained.clone()).build();

    let commit_publication_lock = Arc::clone(&publication_lock);
    let commit = tokio::spawn(async move {
        let _publication_guard = commit_publication_lock.lock().await;
    });
    tokio::task::yield_now().await;

    let resolved = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        table_data_plane_resource_for_request(&mut req, &key.0, &key.1, true),
    )
    .await
    .expect("cached absence must not reread the catalog while publication waits")
    .expect("cached absence should resolve successfully");
    assert!(resolved.is_none());

    retained.state.lock().guards.clear();
    tokio::time::timeout(std::time::Duration::from_secs(1), commit)
        .await
        .expect("publication should continue after the request releases its bucket guard")
        .expect("publication task should join");
}

type TestCatalog = crate::table_catalog::ObjectTableCatalogStore<
    crate::table_catalog::EcStoreTableCatalogObjectBackend<crate::storage::storage_api::ECStore>,
>;
type TestPublication = crate::app::table_usecase::publication::TableCommitObjectBackend<
    crate::table_catalog::EcStoreTableCatalogObjectBackend<crate::storage::storage_api::ECStore>,
>;
use crate::app::table_usecase::bucket_config::{self as enablement, TableBucketEnablementContext};
use crate::table_catalog::TableCatalogEntryState::{Active, Enabling};
use crate::table_catalog::{TableCatalogObjectBackend as _, TableCatalogStore as _};

/// Creates a bucket whose persisted policy lets anonymous callers read and write objects.
async fn anonymous_writable_bucket(store: &Arc<crate::storage::storage_api::ECStore>, prefix: &str) -> String {
    let bucket = format!("{prefix}-{}", uuid::Uuid::new_v4().simple());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("test bucket should be created");
    let policy = format!(
        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:GetObject","s3:PutObject"],"Resource":["arn:aws:s3:::{bucket}/*"]}}]}}"#
    );
    store
        .update_bucket_metadata_config(
            &bucket,
            crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_POLICY_CONFIG,
            policy.into_bytes(),
        )
        .await
        .expect("test bucket policy should be published");
    bucket
}

/// Which of the ordinary-bucket write gate and the table-bucket publication fence a request holds.
fn retained_bucket_fences(guards: Option<&TableDataPlanePublicationGuards>, bucket: &str) -> (bool, bool) {
    guards.map_or((false, false), |guards| {
        let state = guards.state.lock();
        (
            state.keys.contains(&(
                bucket.to_string(),
                crate::storage::authorization::ORDINARY_BUCKET_WRITE_GATE_KEY.to_string(),
            )),
            state
                .keys
                .contains(&(bucket.to_string(), crate::table_catalog::default_table_bucket_publication_lock_path())),
        )
    })
}

/// Authorizes an anonymous CompleteMultipartUpload of `key`, which holds its admission until dropped.
async fn admit_write(
    server_ctx: &Arc<crate::storage::storage_api::runtime_sources_consumer::ServerContextSlot>,
    bucket: &str,
    key: &str,
) -> (crate::app::RequestEnvelope, rustfs_s3_types::S3Result<()>) {
    let mut req = request(Method::POST).req_info().server_context(server_ctx).build();
    let result = authorize_complete_multipart_upload(&mut req, server_ctx, bucket, key, false).await;
    (req, result)
}

fn table_catalog_for(store: &Arc<crate::storage::storage_api::ECStore>) -> (TestCatalog, TestPublication) {
    let backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new(Arc::clone(store));
    (TestCatalog::new(backend.clone()), TestPublication::preauthorized(backend))
}

async fn enable(
    context: &TableBucketEnablementContext,
    store: &Arc<crate::storage::storage_api::ECStore>,
    bucket: &str,
) -> rustfs_s3_types::S3Result<crate::app::table_usecase::TableBucketResponse> {
    let (catalog, publication) = table_catalog_for(store);
    enablement::enable_table_bucket_response(context, &catalog, &publication, bucket).await
}

async fn entry_state(catalog: &TestCatalog, bucket: &str) -> Option<crate::table_catalog::TableCatalogEntryState> {
    catalog
        .get_table_bucket(bucket)
        .await
        .expect("read entry")
        .map(|entry| entry.state)
}

async fn wait_for_entry_state(catalog: &TestCatalog, bucket: &str, state: crate::table_catalog::TableCatalogEntryState) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while entry_state(catalog, bucket).await != Some(state.clone()) {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the table bucket entry should become {state:?}"));
}

#[tokio::test]
#[serial]
async fn content_mutations_hold_the_gate_or_the_fence_by_fleet_setting_and_bucket_kind() {
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let server_ctx = server_context(Arc::clone(&store));
    let bucket = anonymous_writable_bucket(&store, "admission").await;
    for (gate_enabled, held) in [(true, (true, false)), (false, (false, true))] {
        let _fleet = crate::storage::authorization::ordinary_bucket_write_gate_for_test(gate_enabled);
        let (write, admitted) = admit_write(&server_ctx, &bucket, "object").await;
        admitted.expect("an ordinary bucket admits the write");
        assert_eq!(
            retained_bucket_fences(write.table_publication_guards(), &bucket),
            held,
            "gate: {gate_enabled}"
        );
    }

    // Until the fleet is confirmed, enablement takes the fence before the marker, so it waits for
    // a fenced ordinary write and fails without publishing anything.
    {
        let _fleet = crate::storage::authorization::ordinary_bucket_write_gate_for_test(false);
        let (_write, admitted) = admit_write(&server_ctx, &bucket, "object").await;
        admitted.expect("an ordinary bucket admits the write");
        let err = enable(&TableBucketEnablementContext::for_test(Arc::clone(&store), false), &store, &bucket)
            .await
            .expect_err("enablement must not publish the marker under a fenced ordinary write");
        assert_eq!(
            err.status_code().or_else(|| err.code().status_code()),
            Some(http::StatusCode::SERVICE_UNAVAILABLE)
        );
        assert!(!store.table_bucket_enabled(&bucket).await.expect("read table marker"));
    }

    // A node that admits ordinary writes under the fence may hold one it admitted before it
    // reloaded the marker; activation takes the fence exclusively, so it waits for that write.
    let fenced = anonymous_writable_bucket(&store, "enable-fenced").await;
    let (catalog, _) = table_catalog_for(&store);
    let context = TableBucketEnablementContext::for_test(Arc::clone(&store), false);
    {
        let _fleet = crate::storage::authorization::ordinary_bucket_write_gate_for_test(false);
        let (write, admitted) = admit_write(&server_ctx, &fenced, "object").await;
        admitted.expect("an ordinary bucket admits the write");
        enablement::enable_table_bucket_marker(store.as_ref(), &fenced)
            .await
            .expect("publish the table marker");
        catalog
            .ensure_table_bucket(crate::table_catalog::TableBucketEntry {
                state: Enabling,
                ..enablement::table_bucket_entry_from_metadata_marker(&fenced)
            })
            .await
            .expect("store an enabling entry");
        match enablement::complete_table_bucket_enablement(&context, &catalog, &fenced).await {
            enablement::TableBucketEnablement::Pending(detail) => assert!(detail.contains("publication fence"), "{detail}"),
            _ => panic!("activation must wait for the fenced write"),
        }
        drop(write);
    }
    assert!(matches!(
        enablement::complete_table_bucket_enablement(&context, &catalog, &fenced).await,
        enablement::TableBucketEnablement::Active
    ));

    // An enabling entry whose marker is gone, as a cancelled or failed enable can leave, is never
    // activated, because its drains waited for nothing.
    let unmarked = anonymous_writable_bucket(&store, "enable-unmarked").await;
    catalog
        .ensure_table_bucket(crate::table_catalog::TableBucketEntry {
            state: Enabling,
            ..enablement::table_bucket_entry_from_metadata_marker(&unmarked)
        })
        .await
        .expect("store an enabling entry");
    assert!(matches!(
        enablement::complete_table_bucket_enablement(&context, &catalog, &unmarked).await,
        enablement::TableBucketEnablement::Inactive
    ));
    catalog
        .put_table_bucket(crate::table_catalog::TableBucketEntry {
            state: crate::table_catalog::TableCatalogEntryState::Deleted,
            ..enablement::table_bucket_entry_from_metadata_marker(&unmarked)
        })
        .await
        .expect("retire the unmarked entry");

    // A table bucket's write holds the fence and never the gate.
    enablement::enable_table_bucket_marker(store.as_ref(), &bucket)
        .await
        .expect("publish the table marker");
    let (write, denied) = admit_write(&server_ctx, &bucket, "object").await;
    assert_eq!(
        denied.expect_err("a table bucket denies anonymous writes").code(),
        &S3ErrorCode::AccessDenied
    );
    assert_eq!(retained_bucket_fences(write.table_publication_guards(), &bucket), (false, true));
}

#[tokio::test]
#[serial]
async fn enablement_activates_only_after_earlier_ordinary_writes_finish_also_after_a_restart() {
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let server_ctx = server_context(Arc::clone(&store));
    let bucket = anonymous_writable_bucket(&store, "enable-pending").await;
    let (catalog, _) = table_catalog_for(&store);
    let context = TableBucketEnablementContext::for_test(Arc::clone(&store), false);
    let _requests = enablement::use_table_bucket_enablement_context_for_test(context.clone());
    let (mut inflight, admitted) = admit_write(&server_ctx, &bucket, "object").await;
    admitted.expect("an ordinary bucket admits the write");

    let response = enable(&context, &store, &bucket)
        .await
        .expect("an unfinished drain leaves enablement pending");
    assert!(response.enabled && response.enablement_pending);
    assert_eq!(entry_state(&catalog, &bucket).await, Some(Enabling));

    // Later writes take the table-bucket path rather than queue behind a drain that waits for the
    // earlier write; the reserved prefix is protected.
    let (drain_store, drain_bucket) = (Arc::clone(&store), bucket.clone());
    let drain = tokio::spawn(async move {
        let timeout = std::time::Duration::from_secs(30);
        crate::storage::authorization::drain_ordinary_bucket_writers_after_reload(&drain_store, &drain_bucket, timeout).await
    });
    tokio::task::yield_now().await;
    let (later, allowed) = tokio::time::timeout(std::time::Duration::from_secs(1), admit_write(&server_ctx, &bucket, "other"))
        .await
        .expect("a write admitted after the marker must not wait for the drain");
    drain.abort();
    allowed.expect("a pending table bucket accepts keys outside its catalog");
    assert_eq!(retained_bucket_fences(later.table_publication_guards(), &bucket), (false, true));
    drop(later);
    let (_, reserved) = admit_write(&server_ctx, &bucket, ".rustfs-table/warehouses/default/probe").await;
    assert_eq!(reserved.expect_err("the reserved prefix is protected").code(), &S3ErrorCode::AccessDenied);

    // The catalog is unusable, with a fixed reason, while the earlier write may still publish.
    let err = enablement::ensure_table_bucket_entry(&catalog, &bucket, true)
        .await
        .expect_err("a pending table bucket's catalog is unusable");
    assert_eq!(err.code(), &S3ErrorCode::ServiceUnavailable);
    assert!(err.to_string().contains("still being enabled"), "{err}");
    assert!(!err.to_string().contains("did not finish"), "{err}");

    // The earlier write keeps its decision when re-authorized instead of waiting for the drain.
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        authorize_complete_multipart_upload(&mut inflight, &server_ctx, &bucket, "object", false),
    )
    .await
    .expect("re-authorizing an admitted write must not wait for the drain it blocks");
    assert_eq!(retained_bucket_fences(inflight.table_publication_guards(), &bucket), (true, false));

    // The background completer activates the catalog once the write finishes.
    drop(inflight);
    wait_for_entry_state(&catalog, &bucket, Active).await;
    enablement::ensure_table_bucket_entry(&catalog, &bucket, true)
        .await
        .expect("an active table bucket's catalog is usable");

    // After a restart a node finds a marker and an enabling entry, but no completer.
    let restarted = anonymous_writable_bucket(&store, "enable-resume").await;
    let (inflight, admitted) = admit_write(&server_ctx, &restarted, "object").await;
    admitted.expect("an ordinary bucket admits the write");
    enablement::enable_table_bucket_marker(store.as_ref(), &restarted)
        .await
        .expect("publish the table marker");
    catalog
        .ensure_table_bucket(crate::table_catalog::TableBucketEntry {
            state: Enabling,
            ..enablement::table_bucket_entry_from_metadata_marker(&restarted)
        })
        .await
        .expect("store an enabling entry");
    enablement::spawn_pending_table_bucket_enablement_resume(context.clone());
    assert!(matches!(
        enablement::complete_table_bucket_enablement(&context, &catalog, &restarted).await,
        enablement::TableBucketEnablement::Pending(_)
    ));
    assert_eq!(entry_state(&catalog, &restarted).await, Some(Enabling));
    drop(inflight);
    wait_for_entry_state(&catalog, &restarted, Active).await;
}

#[tokio::test]
#[serial]
async fn cancelled_enablement_never_activates_a_later_one_before_its_own_drain() {
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let server_ctx = server_context(Arc::clone(&store));
    let context = TableBucketEnablementContext::for_test(Arc::clone(&store), false);
    let backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new(Arc::clone(&store));
    let configured = crate::table_catalog::ConfiguredTableCatalogStore::new_for_test(
        backend.clone(),
        crate::table_catalog::TableCatalogBackingMode::ObjectBacked,
    );
    let (catalog, _) = table_catalog_for(&store);
    let bucket = anonymous_writable_bucket(&store, "enable-cancel").await;
    let (first, admitted) = admit_write(&server_ctx, &bucket, "object").await;
    admitted.expect("an ordinary bucket admits the write");
    assert!(
        enable(&context, &store, &bucket)
            .await
            .expect("pending enablement")
            .enablement_pending
    );
    let stale = catalog
        .get_table_bucket_versioned(&bucket)
        .await
        .expect("read entry")
        .expect("entry")
        .1;

    // A failed delete reactivates its entry without a drain, so neither delete takes a pending
    // bucket, and cleanup, which does not drain either, refuses it too.
    let err = enablement::retire_table_bucket_entry_for_delete(
        &catalog,
        &TestPublication::preauthorized(backend.clone()),
        store.as_ref(),
        &bucket,
    )
    .await
    .expect_err("delete must refuse a pending table bucket");
    assert!(err.to_string().contains("still being enabled"), "{err}");
    enablement::refuse_bucket_delete_while_enabling(Arc::clone(&store), &bucket)
        .await
        .expect_err("S3 DeleteBucket must refuse a pending table bucket");
    enablement::cleanup_empty_table_bucket_response(
        &configured,
        &TestPublication::trusted(backend.clone()),
        store.as_ref(),
        &bucket,
    )
    .await
    .expect_err("cleanup must refuse a pending table bucket");

    // Disable cancels the enablement and clears the marker.
    let disabled = enablement::disable_table_bucket_response(
        &configured,
        &TestPublication::preauthorized(backend.clone()),
        store.as_ref(),
        &bucket,
    )
    .await
    .expect("disable a pending table bucket");
    assert!(!disabled.enabled);
    assert!(!store.table_bucket_enabled(&bucket).await.expect("read table marker"));

    // A write admitted while the bucket has no marker, then two concurrent enablements.
    let (second, admitted) = admit_write(&server_ctx, &bucket, "object").await;
    admitted.expect("an ordinary bucket admits the write");
    drop(first);
    let (a, b) = tokio::join!(enable(&context, &store, &bucket), enable(&context, &store, &bucket));
    assert!(a.expect("enable").enablement_pending && b.expect("enable").enablement_pending);

    // A completion that drained for the cancelled enablement must not activate this one,
    // and no completer does while the second write may still publish.
    assert!(
        !catalog
            .activate_enabling_table_bucket(&bucket, stale.as_deref(), None)
            .await
            .expect("activation attempt")
    );
    assert!(matches!(
        enablement::complete_table_bucket_enablement(&context, &catalog, &bucket).await,
        enablement::TableBucketEnablement::Pending(_)
    ));
    assert_eq!(entry_state(&catalog, &bucket).await, Some(Enabling));
    drop(second);
    wait_for_entry_state(&catalog, &bucket, Active).await;
}

#[tokio::test]
#[serial]
async fn dropped_enablement_request_is_still_finished() {
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let bucket = anonymous_writable_bucket(&store, "enable-cancel").await;
    let (catalog, _) = table_catalog_for(&store);
    let backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new(Arc::clone(&store));
    let path = crate::table_catalog::TableCatalogObjectPaths::default().table_bucket_entry_path(&bucket);
    // Permit the initial catalog lookup, but hold the entry write behind this reader.
    let guard = backend
        .acquire_read_lock(catalog.catalog_bucket(), &path)
        .await
        .expect("stall catalog publication");
    let context = TableBucketEnablementContext::for_test(Arc::clone(&store), false);
    // The entry write waits for the reader until the request is dropped.
    tokio::time::timeout(std::time::Duration::from_millis(500), enable(&context, &store, &bucket))
        .await
        .expect_err("the entry write must wait for the lock");
    drop(guard);
    wait_for_entry_state(&catalog, &bucket, Active).await;
}

#[tokio::test]
#[serial]
async fn enablement_for_a_deleted_bucket_stops_after_reload_failure() {
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let bucket = format!("enable-missing-{}", uuid::Uuid::new_v4().simple());
    let (catalog, _) = table_catalog_for(&store);
    let entry = crate::table_catalog::TableBucketEntry {
        state: Enabling,
        ..enablement::table_bucket_entry_from_metadata_marker(&bucket)
    };
    catalog
        .ensure_table_bucket(entry)
        .await
        .expect("leave only the catalog entry");
    let context = TableBucketEnablementContext::for_test(Arc::clone(&store), false);
    assert!(matches!(
        enablement::complete_table_bucket_enablement(&context, &catalog, &bucket).await,
        enablement::TableBucketEnablement::Inactive
    ));
    assert!(
        enablement::reclaim_pending_enablement(&store, &catalog, &bucket)
            .await
            .is_none()
    );
}

#[tokio::test]
#[serial]
async fn enablement_completer_deregisters_on_server_shutdown() {
    let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = anonymous_writable_bucket(&store, "enable-shutdown").await;
    let context = TableBucketEnablementContext::for_test(Arc::clone(&store), true);
    assert!(
        enable(&context, &store, &bucket)
            .await
            .expect("pending enable")
            .enablement_pending
    );
    assert!(enablement::has_enablement_completer(&store, &bucket));
    store.background_cancel_token().expect("instance shutdown token").cancel();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while enablement::has_enablement_completer(&store, &bucket) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("shutdown releases the pending registration");
}

#[tokio::test]
#[serial]
async fn enablement_stays_pending_while_peers_cannot_be_reached() {
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let bucket = anonymous_writable_bucket(&store, "enable-no-peers").await;
    let (catalog, publication) = table_catalog_for(&store);
    let context = TableBucketEnablementContext::for_test(Arc::clone(&store), true);
    let _requests = enablement::use_table_bucket_enablement_context_for_test(context.clone());
    assert!(
        enable(&context, &store, &bucket)
            .await
            .expect("pending enablement")
            .enablement_pending
    );
    let err = enablement::ensure_table_bucket_entry(&catalog, &bucket, true)
        .await
        .expect_err("no node may activate the catalog before every peer drained");
    assert_eq!(err.code(), &S3ErrorCode::ServiceUnavailable);
    assert_eq!(entry_state(&catalog, &bucket).await, Some(Enabling));
    enablement::disable_table_bucket_response(&catalog, &publication, store.as_ref(), &bucket)
        .await
        .expect("disable cancels the enablement");
}

/// A cancelled completer that is still registered suppresses the completer of a re-enablement.
#[tokio::test]
#[serial]
async fn a_stopping_completer_takes_over_an_enablement_that_started_meanwhile() {
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let bucket = anonymous_writable_bucket(&store, "enable-handoff").await;
    let (catalog, publication) = table_catalog_for(&store);
    let reclaim = || enablement::reclaim_pending_enablement(&store, &catalog, &bucket);
    assert!(reclaim().await.is_none(), "no entry");
    let entry = crate::table_catalog::TableBucketEntry {
        state: Enabling,
        ..enablement::table_bucket_entry_from_metadata_marker(&bucket)
    };
    catalog.ensure_table_bucket(entry).await.expect("store an enabling entry");
    assert!(reclaim().await.is_none(), "an entry without its marker has nothing to finish");
    enablement::enable_table_bucket_marker(store.as_ref(), &bucket)
        .await
        .expect("publish the table marker");
    let registration = reclaim().await.expect("the re-enablement has no other completer");
    assert!(reclaim().await.is_none(), "a replacement owns the slot");
    let task = tokio::spawn(async move {
        let _registration = registration;
        std::future::pending::<()>().await;
    });
    task.abort();
    assert!(task.await.expect_err("aborted completer").is_cancelled());
    assert!(reclaim().await.is_some(), "task drop must release the registration");
    enablement::disable_table_bucket_response(&catalog, &publication, store.as_ref(), &bucket)
        .await
        .expect("disable cancels the enablement");
    assert!(reclaim().await.is_none(), "a cancelled enablement has nothing to finish");
}

/// A publication whose fence is lost after `checks` more checks that it is still held.
#[derive(Clone)]
struct LosingPublication {
    inner: TestPublication,
    checks: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl crate::table_catalog::TableCatalogObjectBackend for LosingPublication {
    async fn read_object(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObject>> {
        self.inner.read_object(bucket, object).await
    }

    async fn object_exists(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<bool> {
        crate::table_catalog::TableCatalogObjectBackend::object_exists(&self.inner, bucket, object).await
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

    async fn acquire_write_lock(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::TableCatalogLockGuard> {
        self.inner.acquire_write_lock(bucket, object).await
    }

    async fn begin_table_bucket_commit_publication(&self, bucket: &str) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.inner.begin_table_bucket_commit_publication(bucket).await
    }

    fn table_bucket_commit_publication_is_held(&self, bucket: &str) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        let checks = self.checks.load(SeqCst);
        self.checks.store(checks.saturating_sub(1), SeqCst);
        checks > 0 && self.inner.table_bucket_commit_publication_is_held(bucket)
    }

    fn catalog_migration_read_permit_status(&self) -> Option<bool> {
        crate::table_catalog::TableCatalogObjectBackend::catalog_migration_read_permit_status(&self.inner)
    }

    fn table_commit_object_mutation_fence(&self) -> Option<crate::table_catalog::TableCatalogObjectMutationFence> {
        self.inner.table_commit_object_mutation_fence()
    }

    fn complete_table_commit_publication(&self) {
        self.inner.complete_table_commit_publication();
    }
}

fn retired_entry(bucket: &str) -> crate::table_catalog::TableBucketEntry {
    crate::table_catalog::TableBucketEntry {
        state: crate::table_catalog::TableCatalogEntryState::Deleted,
        ..enablement::table_bucket_entry_from_metadata_marker(bucket)
    }
}

/// Wherever an enablement loses its publication fence, a published marker must end with an active
/// entry without another request, and a bucket without one must stay an ordinary bucket.
#[tokio::test]
#[serial]
async fn enablement_recovers_from_losing_its_fence_at_any_point() {
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let server_ctx = server_context(Arc::clone(&store));
    let context = TableBucketEnablementContext::for_test(Arc::clone(&store), false);
    let (catalog, inner) = table_catalog_for(&store);
    let (mut published, mut unpublished) = (0, 0);
    for retired in [false, true] {
        for checks in 0..5 {
            let bucket = anonymous_writable_bucket(&store, "enable-fence-loss").await;
            if retired {
                catalog
                    .put_table_bucket(retired_entry(&bucket))
                    .await
                    .expect("store a retired entry");
            }
            let publication = LosingPublication {
                inner: TestPublication::preauthorized(inner.backend.clone()),
                checks: Arc::new(checks.into()),
            };
            let enabled = enablement::enable_table_bucket_response(&context, &catalog, &publication, &bucket).await;
            // The request ends here, and with it any lock it still holds.
            drop(publication);
            let marker = store
                .get_bucket_metadata_from_disk(&bucket)
                .await
                .expect("read persisted marker")
                .table_bucket_enabled();
            if marker {
                published += 1;
                wait_for_entry_state(&catalog, &bucket, Active).await;
            } else {
                unpublished += 1;
                enabled.expect_err("an enablement without a marker must fail");
                assert_ne!(entry_state(&catalog, &bucket).await, Some(Active));
            }
            let (write, admitted) = admit_write(&server_ctx, &bucket, "object").await;
            admitted.unwrap_or_else(|err| panic!("retired {retired}, {checks} checks, marker {marker}: {err}"));
            drop(write);
            // The next enable succeeds from every one of these states.
            let enabled = enable(&context, &store, &bucket).await.expect("enable again");
            assert!(enabled.enabled);
            wait_for_entry_state(&catalog, &bucket, Active).await;
        }
    }
    assert!(published > 0 && unpublished > 0, "both sides of the marker write must be covered");
}

#[tokio::test]
#[serial]
async fn enabling_a_missing_bucket_leaves_no_catalog_entry() {
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let bucket = format!("enable-absent-{}", uuid::Uuid::new_v4().simple());
    let context = TableBucketEnablementContext::for_test(Arc::clone(&store), false);
    enable(&context, &store, &bucket)
        .await
        .expect_err("a missing bucket cannot be enabled");
    assert_eq!(entry_state(&table_catalog_for(&store).0, &bucket).await, None);
}

/// A completion that starts before the marker drains nothing, so it must not count as the drain of
/// the marker that is published meanwhile.
#[tokio::test]
#[serial]
async fn completion_before_the_marker_does_not_activate() {
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let bucket = anonymous_writable_bucket(&store, "enable-early").await;
    let server_ctx = server_context(Arc::clone(&store));
    let (_write, admitted) = admit_write(&server_ctx, &bucket, "object").await;
    admitted.expect("an ordinary bucket admits the write");
    let (catalog, publication) = table_catalog_for(&store);
    let entry = crate::table_catalog::TableBucketEntry {
        state: Enabling,
        ..enablement::table_bucket_entry_from_metadata_marker(&bucket)
    };
    catalog.ensure_table_bucket(entry).await.expect("store an enabling entry");

    // The enable holds the fence, so a completion that got past its drain would wait here.
    use crate::table_catalog::TableCommitPublication as _;
    publication.begin_table_bucket(&bucket).await.expect("publication fence");
    let context = TableBucketEnablementContext::for_test(Arc::clone(&store), false);
    let early = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        enablement::complete_table_bucket_enablement(&context, &catalog, &bucket),
    )
    .await
    .expect("a completion without a marker must stop before it drains or takes the fence");
    assert!(matches!(early, enablement::TableBucketEnablement::Inactive));
    publication.complete();
}

/// A failed delete that also lost its fence leaves the marker with a retired entry.
#[tokio::test]
#[serial]
async fn startup_recovers_only_retired_table_buckets_with_a_persisted_marker() {
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let server_ctx = server_context(Arc::clone(&store));
    let context = TableBucketEnablementContext::for_test(Arc::clone(&store), false);
    let (catalog, _) = table_catalog_for(&store);
    let disabled = anonymous_writable_bucket(&store, "disabled").await;
    let interrupted = anonymous_writable_bucket(&store, "interrupted-delete").await;
    let _fleet = crate::storage::authorization::ordinary_bucket_write_gate_for_test(true);
    let (inflight, admitted) = admit_write(&server_ctx, &interrupted, "object").await;
    admitted.expect("ordinary write");
    enablement::enable_table_bucket_marker(&store, &interrupted)
        .await
        .expect("publish marker");
    for bucket in [&disabled, &interrupted] {
        catalog.put_table_bucket(retired_entry(bucket)).await.expect("retire");
    }

    assert!(
        enablement::table_bucket_response(&catalog, &interrupted, true)
            .await
            .expect("read configuration")
            .enablement_pending
    );
    enablement::spawn_pending_table_bucket_enablement_resume(context);
    wait_for_entry_state(&catalog, &interrupted, Enabling).await;
    drop(inflight);
    wait_for_entry_state(&catalog, &interrupted, Active).await;
    assert_eq!(
        entry_state(&catalog, &disabled).await,
        Some(crate::table_catalog::TableCatalogEntryState::Deleted)
    );
}

#[tokio::test]
#[serial]
async fn failed_delete_restore_is_repeated_under_a_new_fence() {
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let bucket = anonymous_writable_bucket(&store, "restore-retry").await;
    let context = TableBucketEnablementContext::for_test(Arc::clone(&store), false);
    enable(&context, &store, &bucket).await.expect("enable");
    let (catalog, inner) = table_catalog_for(&store);
    wait_for_entry_state(&catalog, &bucket, Active).await;
    catalog
        .put_table_bucket(retired_entry(&bucket))
        .await
        .expect("retire the entry");
    let publication = LosingPublication {
        inner,
        checks: Arc::new(1.into()),
    };
    enablement::restore_table_bucket_after_failed_delete(&catalog, &publication, store.as_ref(), &bucket, true)
        .await
        .expect_err("the restore lost its fence");
    assert_eq!(entry_state(&catalog, &bucket).await, retired_entry(&bucket).state.into());
    enablement::spawn_table_bucket_restore(context, bucket.clone());
    wait_for_entry_state(&catalog, &bucket, Active).await;

    // A disablement in between wins: the bucket stays an ordinary one.
    let (catalog, publication) = table_catalog_for(&store);
    enablement::disable_table_bucket_response(&catalog, &publication, store.as_ref(), &bucket)
        .await
        .expect("disable");
    let (catalog, publication) = table_catalog_for(&store);
    let restored = enablement::restore_table_bucket_after_failed_delete(&catalog, &publication, store.as_ref(), &bucket, false)
        .await
        .expect("nothing to restore");
    assert!(!restored.enabled);
    assert_eq!(entry_state(&catalog, &bucket).await, retired_entry(&bucket).state.into());
}

/// A failed enable can leave an entry without its marker. A completion that read that entry may
/// have drained nothing, so it must not activate the enablement that publishes the marker again.
#[tokio::test]
#[serial]
async fn re_enabling_an_entry_without_its_marker_invalidates_earlier_completions() {
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let bucket = anonymous_writable_bucket(&store, "enable-republish").await;
    let (catalog, publication) = table_catalog_for(&store);
    // The unreachable peers keep each enablement pending.
    let context = TableBucketEnablementContext::for_test(Arc::clone(&store), true);
    let version = async || {
        let entry = catalog.get_table_bucket_versioned(&bucket).await.expect("read entry");
        entry.expect("entry").1
    };
    let entry = crate::table_catalog::TableBucketEntry {
        state: Enabling,
        ..enablement::table_bucket_entry_from_metadata_marker(&bucket)
    };
    catalog.ensure_table_bucket(entry).await.expect("store an enabling entry");
    let unmarked = version().await;

    let response = enable(&context, &store, &bucket).await.expect("pending enablement");
    assert!(response.enablement_pending);
    let activated = catalog
        .activate_enabling_table_bucket(&bucket, unmarked.as_deref(), None)
        .await
        .expect("activation attempt");
    assert!(!activated, "the earlier completion drained before the marker");

    // Repeating a pending enable keeps its version, so it does not restart a running drain.
    let pending = version().await;
    enable(&context, &store, &bucket).await.expect("pending enablement");
    assert_eq!(version().await, pending);
    enablement::disable_table_bucket_response(&catalog, &publication, store.as_ref(), &bucket)
        .await
        .expect("disable cancels the enablement");
}

/// A backup or restore that queues for its fence while a completion holds that fence shared must
/// not block the completion, which would otherwise wait behind it for the same fence.
#[tokio::test]
#[serial]
async fn activation_does_not_wait_behind_a_queued_backup() {
    use crate::table_catalog::TableCommitPublication as _;
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let bucket = anonymous_writable_bucket(&store, "enable-backup").await;
    leave_enabling(&store, &bucket).await;
    let (catalog, publication) = table_catalog_for(&store);
    let entry = catalog.get_table_bucket(&bucket).await.expect("read entry").expect("entry");
    publication.begin_table_bucket(&bucket).await.expect("publication fence");

    let backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new(Arc::clone(&store));
    let backup_fence = crate::table_catalog::TableCatalogObjectPaths::default().catalog_backup_fence_lock_path(&bucket);
    let backup = tokio::spawn(async move {
        backend
            .acquire_write_lock(crate::admin::storage_api::RUSTFS_META_BUCKET, &backup_fence)
            .await
            .map(drop)
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(!backup.is_finished(), "the backup queues behind the completion");

    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        catalog.put_table_bucket_with_publication(entry, &publication),
    )
    .await
    .expect("publishing the enabling entry must not wait behind the queued backup")
    .expect("publish enabling entry");
    let version = catalog
        .get_table_bucket_versioned(&bucket)
        .await
        .expect("read entry")
        .expect("entry")
        .1;
    let activated = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        catalog.activate_enabling_table_bucket(&bucket, version.as_deref(), Some(&publication)),
    )
    .await
    .expect("activation must not wait behind the queued backup")
    .expect("activate");
    assert!(activated);
    publication.complete();
    backup.await.expect("join").expect("the backup takes its fence next");
}

/// Another node can enable a bucket without this node's cached metadata showing its marker.
#[tokio::test]
#[serial]
async fn delete_refuses_a_pending_table_bucket_whose_marker_is_not_cached() {
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let bucket = anonymous_writable_bucket(&store, "enable-uncached").await;
    let before = crate::storage::get_bucket_metadata(&bucket).await.expect("cached metadata");
    leave_enabling(&store, &bucket).await;
    crate::storage::storage_api::set_bucket_metadata(bucket.clone(), (*before).clone())
        .await
        .expect("restore the earlier cached metadata");
    assert!(!store.table_bucket_enabled(&bucket).await.expect("read cached marker"));
    enablement::refuse_bucket_delete_while_enabling(Arc::clone(&store), &bucket)
        .await
        .expect_err("S3 DeleteBucket must refuse a pending table bucket");

    let (catalog, publication) = table_catalog_for(&store);
    enablement::disable_table_bucket_response(&catalog, &publication, store.as_ref(), &bucket)
        .await
        .expect("disable cancels the enablement");
    enablement::refuse_bucket_delete_while_enabling(store, &bucket)
        .await
        .expect("a cancelled enablement does not block the delete");
}

/// The process default context is server A's, as in a process that hosts several servers.
#[tokio::test]
#[serial]
async fn catalog_requests_complete_enablement_with_their_own_server() {
    let server_a = crate::app::gating_test_env::shared_gating_ambient().await;
    let (_dir, _paths, store_b) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let server_b = server_context(Arc::clone(&store_b));
    assert!(!Arc::ptr_eq(&server_a.object_store(), &store_b));
    let req = request(Method::POST).server_context(&server_b).build();
    let catalog = crate::app::table_usecase::table_catalog_store_from_envelope(&req).expect("server B's catalog");

    // Server A has neither bucket, so it can complete neither enablement.
    for enabling in [false, true] {
        let bucket = anonymous_writable_bucket(&store_b, "enable-owner").await;
        if enabling {
            leave_enabling(&store_b, &bucket).await;
        } else {
            enablement::enable_table_bucket_marker(store_b.as_ref(), &bucket)
                .await
                .expect("publish the table marker");
        }
        let usable = enablement::ensure_table_bucket_entry(&catalog, &bucket, true).await;
        assert_eq!(usable.is_ok(), !enabling, "only a marker without an entry completes inline: {usable:?}");
        wait_for_entry_state(&table_catalog_for(&store_b).0, &bucket, Active).await;
    }
}

/// Publishes the table marker of `bucket` and stores its `Enabling` entry, with no completer.
async fn leave_enabling(store: &Arc<crate::storage::storage_api::ECStore>, bucket: &str) {
    enablement::enable_table_bucket_marker(store.as_ref(), bucket)
        .await
        .expect("publish the table marker");
    let entry = crate::table_catalog::TableBucketEntry {
        state: Enabling,
        ..enablement::table_bucket_entry_from_metadata_marker(bucket)
    };
    let (catalog, _) = table_catalog_for(store);
    catalog.ensure_table_bucket(entry).await.expect("store an enabling entry");
}

/// A write and a completer of server A's bucket must not hold up server B's bucket of that name.
#[tokio::test]
#[serial]
async fn same_named_buckets_of_two_servers_enable_independently() {
    let store_a = crate::app::gating_test_env::shared_gating_ambient().await.object_store();
    let (_dir, _paths, store_b) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let bucket = anonymous_writable_bucket(&store_b, "enable-twins").await;
    store_a
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create server A's bucket");
    let _write_a = crate::storage::authorization::hold_ordinary_bucket_write_gate_for_test(&store_a, &bucket).await;
    leave_enabling(&store_a, &bucket).await;
    leave_enabling(&store_b, &bucket).await;
    enablement::spawn_table_bucket_enablement_completer(
        TableBucketEnablementContext::for_test(Arc::clone(&store_a), false),
        bucket.clone(),
    );

    let req = request(Method::POST)
        .server_context(&server_context(Arc::clone(&store_b)))
        .build();
    let catalog = crate::app::table_usecase::table_catalog_store_from_envelope(&req).expect("server B's catalog");
    let pending = enablement::ensure_table_bucket_entry(&catalog, &bucket, true).await;
    assert_eq!(pending.expect_err("still enabling").code(), &S3ErrorCode::ServiceUnavailable);
    wait_for_entry_state(&table_catalog_for(&store_b).0, &bucket, Active).await;
    assert_eq!(entry_state(&table_catalog_for(&store_a).0, &bucket).await, Some(Enabling));
}

/// The process's topology and notification system are a single-node server's.
#[tokio::test]
#[serial]
async fn enablement_stays_pending_until_the_owning_servers_peers_confirm() {
    crate::app::gating_test_env::shared_gating_ambient().await;
    let (_dir, _paths, store, instance_ctx) = crate::app::gating_test_env::isolated_multi_pool_ecstore_with_context().await;
    let bucket = anonymous_writable_bucket(&store, "enable-own-peers").await;
    enablement::enable_table_bucket_marker(store.as_ref(), &bucket)
        .await
        .expect("publish the table marker");
    let mut topology = store.instance_endpoints().expect("the store's topology");
    let peer = "http://192.0.2.1:9000/disk".try_into().expect("a remote endpoint");
    topology.0[0].endpoints.as_mut().push(peer);
    instance_ctx.replace_endpoints(topology);

    let req = request(Method::POST)
        .server_context(&server_context(Arc::clone(&store)))
        .build();
    let catalog = crate::app::table_usecase::table_catalog_store_from_envelope(&req).expect("the server's catalog");
    let pending = enablement::ensure_table_bucket_entry(&catalog, &bucket, true).await;
    assert_eq!(pending.expect_err("a peer has not confirmed").code(), &S3ErrorCode::ServiceUnavailable);
    assert_eq!(entry_state(&table_catalog_for(&store).0, &bucket).await, Some(Enabling));
}

#[tokio::test]
#[serial]
async fn enablement_retries_resolve_the_replaced_notification_handle() {
    use crate::storage::storage_api::NotificationSys;
    use crate::storage::storage_api::runtime_sources_consumer::{AppContext, NotificationSystemInterface};

    #[derive(Default)]
    struct Peers(parking_lot::Mutex<Option<Arc<NotificationSys>>>);
    impl NotificationSystemInterface for Peers {
        fn handle(&self) -> Option<Arc<NotificationSys>> {
            self.0.lock().clone()
        }
    }

    let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
    let (_dir, _paths, store, instance) = crate::app::gating_test_env::isolated_multi_pool_ecstore_with_context().await;
    let bucket = anonymous_writable_bucket(&store, "enable-new-peers").await;
    leave_enabling(&store, &bucket).await;
    let (catalog, _) = table_catalog_for(&store);
    let peers = Arc::new(Peers::default());
    let app = AppContext::new(store.clone(), ambient.iam(), ambient.kms()).with_test_notification_system_interface(peers.clone());
    let local = store.instance_endpoints().expect("store topology");
    let mut remote = local.clone();
    remote.0[0]
        .endpoints
        .as_mut()
        .push("http://192.0.2.1:9000/disk".try_into().expect("remote endpoint"));
    instance.replace_endpoints(remote);
    let context = TableBucketEnablementContext::for_request(store.clone(), Some(&app));
    let attempt = || enablement::complete_table_bucket_enablement(&context, &catalog, &bucket);
    assert!(matches!(attempt().await, enablement::TableBucketEnablement::Pending(_)));

    // The replacement topology has no remote members. The old handle is
    // inconsistent and must never authorize activation.
    instance.replace_endpoints(local);
    let mut stale = NotificationSys::new(Default::default()).await;
    stale.peer_clients.push(None);
    *peers.0.lock() = Some(Arc::new(stale));
    assert!(matches!(attempt().await, enablement::TableBucketEnablement::Pending(_)));
    let current = NotificationSys::new(Default::default()).await;
    *peers.0.lock() = Some(Arc::new(current));
    assert!(matches!(attempt().await, enablement::TableBucketEnablement::Active));
    assert_eq!(entry_state(&catalog, &bucket).await, Some(Active));
}

#[tokio::test]
#[serial]
async fn failed_delete_restore_does_not_wait_for_ordinary_bucket_writes() {
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    let server_ctx = server_context(Arc::clone(&store));
    let bucket = anonymous_writable_bucket(&store, "restore-skips-drain").await;
    let (_inflight, admitted) = admit_write(&server_ctx, &bucket, "object").await;
    admitted.expect("an ordinary bucket admits the write");
    enablement::enable_table_bucket_marker(store.as_ref(), &bucket)
        .await
        .expect("publish the table marker");
    // The restore runs while the marker never left, so it has no ordinary-bucket write to wait for.
    let (catalog, publication) = table_catalog_for(&store);
    let restored = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        enablement::restore_table_bucket_after_failed_delete(&catalog, &publication, store.as_ref(), &bucket, true),
    )
    .await
    .expect("the restore must not wait for ordinary-bucket writes")
    .expect("the restore should succeed");
    assert!(restored.enabled);

    // An entry that was not active comes back enabling, so a completer drains it first.
    let retired = retired_entry(&bucket);
    catalog
        .put_table_bucket(retired.clone())
        .await
        .expect("store a retired entry");
    let (catalog, publication) = table_catalog_for(&store);
    enablement::restore_table_bucket_after_failed_delete(&catalog, &publication, store.as_ref(), &bucket, false)
        .await
        .expect("the restore should succeed");
    assert_eq!(entry_state(&catalog, &bucket).await, Some(Enabling));
    catalog.put_table_bucket(retired).await.expect("retire the entry again");
}
