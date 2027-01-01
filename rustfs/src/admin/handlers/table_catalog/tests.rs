// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

#[path = "tests/catalog_migration_scope.rs"]
mod catalog_migration_scope;
#[path = "tests/real_catalog_failures.rs"]
mod real_catalog_failures;

use super::*;
use crate::admin::operation::test_support::TestRequest;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, ServerContextSlot};
use crate::admin::storage_api::runtime::ECStore;
use crate::app::storage_api::table_usecase::ReqInfo;
use crate::app::table_usecase::tests::{create_dropped_empty_tables_for_cleanup, test_parquet_i32_bytes};
use crate::storage::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};
use crate::table_catalog::test_support::{
    TestCatalogObjectBackend as TestTableCatalogObjectBackend, TestCatalogPublishPause, TestTableCatalogStore,
    manifest_avro_bytes as test_manifest_avro_bytes, manifest_list_avro_bytes as test_manifest_list_avro_bytes,
    manifest_list_avro_entries as test_manifest_list_avro_entries,
};
use crate::table_catalog::{TableCatalogObjectBackend, TableCatalogStore};
use bytes::Bytes;
use datafusion::arrow::array::Int32Array;
use rustfs_iam::store::{Store as _, UserType};
use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
use rustfs_policy::{auth::get_new_credentials_with_metadata, policy::Policy};
use rustfs_s3_types::Body;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration as StdDuration;
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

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
fn table_catalog_handlers_require_table_admin_actions() {
    let src = table_catalog_handler_source();

    let config_block = operation_block(&src, "GetCatalogConfigHandler");
    assert!(config_block.contains("authorize_table_catalog_request(&req, AdminAction::GetTableCatalogAction).await?;"));
    assert!(config_block.contains("TableCatalogResource::warehouse(warehouse)"));
    assert!(
        config_block
            .contains("authorize_table_catalog_resource_request(&req, &resource, AdminAction::GetTableCatalogAction).await?")
    );
    assert!(
        src.contains("validate_admin_action_with_bucket_object_for_iam("),
        "catalog resource auth should pass namespace/table scope into IAM object matching"
    );

    for (handler, action) in [
        ("GetTableDirectoryHandler", "AdminAction::GetTableCatalogAction"),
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
    assert!(drop_table.contains("purge_table_in_store(&store, &caller, &warehouse, &namespace, &table, target.as_deref())"));
    assert!(drop_table.contains("caller.finish(result).await?;"));

    let load_table = operation_block(&src, "RestLoadTableHandler");
    assert!(load_table.contains("rest_table_snapshot_selection_from_query(req.uri())?"));
    assert!(load_table.contains("apply_rest_table_snapshot_selection(&mut response.metadata, snapshot_selection);"));

    let credentials = operation_block(&src, "RestLoadCredentialsHandler");
    assert!(credentials.contains("build_sensitive_json_response(StatusCode::OK, &response)"));
}

#[test]
fn enable_table_bucket_answers_accepted_while_enablement_is_pending() {
    let src = table_catalog_handler_source();
    let enable = operation_block(&src, "EnableTableBucketHandler");
    let context = enable
        .find("TableBucketEnablementContext::for_request(")
        .expect("enable should run with the server's enablement context");
    let response = enable
        .find("enable_table_bucket_response(&enablement, &store, &publication, &warehouse).await?;")
        .expect("enable should call the enablement use case");
    let pending = enable
        .find("let status = if response.enablement_pending {")
        .expect("enable should branch on a pending enablement");
    let accepted = enable[pending..]
        .find("StatusCode::ACCEPTED")
        .expect("a pending enablement answers 202");
    let ok = enable[pending..]
        .find("StatusCode::OK")
        .expect("a finished enablement answers 200");
    assert!(context < response && response < pending && accepted < ok);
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
fn create_view_handler_authorizes_explicit_warehouse_locations() {
    let src = table_catalog_handler_source();
    let block = operation_block(&src, "RestCreateViewHandler");
    assert!(
        block.contains("authorize_view_warehouse_location_for_principal(&req, &principal, &warehouse, location).await?;"),
        "RestCreateViewHandler must require ClaimTableLocation for an explicit view location"
    );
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

#[tokio::test]
#[serial_test::serial]
async fn catalog_backup_transfer_rejects_enabling_table_bucket_before_staging() {
    let bucket = format!("pending-transfer-{}", Uuid::new_v4().simple());
    let target = BackupTransferHandlerFixture::new(&bucket).await;
    let mut entry = table_bucket_entry_from_metadata_marker(&bucket);
    entry.state = crate::table_catalog::TableCatalogEntryState::Enabling;
    target.catalog.put_table_bucket(entry).await.expect("pending target");
    let before = target.inventory().await;
    for operation in ["import", "prepare"] {
        let request = target.operator_request(TABLE_CATALOG_PREFIX, operation, Vec::new());
        let result = if operation == "import" {
            call_catalog_backup_import_handler(request).await
        } else {
            call_catalog_backup_prepare_handler(request).await
        };
        let error = result.expect_err("pending target must be rejected before parsing the body");
        assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
        assert_eq!(target.inventory().await, before);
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

            // Restore may repair damaged catalog bytes through the same ETag CAS.
            let path = crate::table_catalog::TableCatalogObjectPaths::default().table_bucket_entry_path(&bucket);
            backend
                .put_object(
                    crate::admin::storage_api::RUSTFS_META_BUCKET,
                    &path,
                    b"damaged-target".to_vec(),
                    crate::table_catalog::TableCatalogPutPrecondition::Any,
                )
                .await
                .expect("damage the restore target");
            let repaired = call_catalog_restore_handler(request(serde_json::json!({
                "backup-id": backup.backup_id,
                "restore-id": "repair",
                "allow-replace": true
            })))
            .await
            .expect("repair a damaged entry");
            assert_eq!(repaired.into_parts().0, StatusCode::OK);
            assert_eq!(
                catalog.get_table_bucket(&bucket).await.expect("load repaired catalog"),
                Some(table_bucket_entry_from_metadata_marker(&bucket))
            );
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
            let metadata_objects = create_dropped_empty_tables_for_cleanup(&catalog, &backend, &object_store, &bucket, 2).await;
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

#[tokio::test]
async fn rest_idempotency_executor_handles_concurrency_transient_5xx_ttl_and_bucket_cleanup() {
    let catalog_backend = TestTableCatalogObjectBackend::content_addressed();
    let object_store = crate::table_catalog::ObjectTableCatalogStore::new(catalog_backend.clone());
    let configured_store = crate::table_catalog::ConfiguredTableCatalogStore::ObjectBacked(object_store.clone());
    let metadata_backend = TestTableCatalogObjectBackend::content_addressed();
    let namespace = crate::table_catalog::Namespace::parse("analytics").expect("namespace");
    ensure_table_bucket_entry(&configured_store, "warehouse", true)
        .await
        .expect("seed bucket");
    create_namespace_response(
        &configured_store,
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("seed namespace");

    // 1. Transient 5xx (503 Service Unavailable) must NOT be finalized; subsequent retry with the same key succeeds.
    let principal_scope_a =
        crate::table_catalog::compute_rest_idempotency_principal_scope(false, "principal-a", "principal-a", &[], None);
    let principal_scope_b =
        crate::table_catalog::compute_rest_idempotency_principal_scope(false, "principal-b", "principal-b", &[], None);
    let transient_key = "018f3e32-7c94-7a6b-9f10-111111111111".to_string();
    let body_json = serde_json::json!({
        "name": "retryable_events",
        "schema": {
            "type": "struct",
            "fields": [{ "id": 1, "name": "id", "required": true, "type": "long" }]
        }
    });
    let err = execute_rest_catalog_mutation(
        configured_store.clone(),
        RestMutationRequestDescriptor {
            operation_label: "table creation",
            idempotency_key: Some(transient_key.clone()),
            warehouse: "warehouse".to_string(),
            principal_scope: principal_scope_a.clone(),
            method: "POST",
            canonical_operation_path: "/namespaces/analytics/tables".to_string(),
            canonical_query: String::new(),
            body_for_fingerprint: Some(body_json.clone()),
            supervise_without_idempotency: true,
        },
        move |_store| async move {
            Err(iceberg_rest_error(
                ICEBERG_ERROR_REST,
                StatusCode::SERVICE_UNAVAILABLE,
                "injected transient storage outage",
            ))
        },
    )
    .await
    .expect_err("transient 503 must propagate");
    assert_eq!(err.status_code(), Some(StatusCode::SERVICE_UNAVAILABLE));

    let create_req = serde_json::from_value::<CreateTableRequest>(body_json.clone()).unwrap();
    let meta_for_retry = metadata_backend.clone();
    let ns_for_retry = namespace.clone();
    let recovered = execute_rest_catalog_mutation(
        configured_store.clone(),
        RestMutationRequestDescriptor {
            operation_label: "table creation",
            idempotency_key: Some(transient_key),
            warehouse: "warehouse".to_string(),
            principal_scope: principal_scope_a.clone(),
            method: "POST",
            canonical_operation_path: "/namespaces/analytics/tables".to_string(),
            canonical_query: String::new(),
            body_for_fingerprint: Some(body_json),
            supervise_without_idempotency: true,
        },
        move |store| async move {
            let commit_backend = TableCommitObjectBackend::preauthorized(meta_for_retry);
            let resp = create_table_response(&store, &commit_backend, "warehouse", &ns_for_retry, create_req, true).await?;
            RestMutationResponsePayload::from_serializable(&resp)
        },
    )
    .await
    .expect("retry after unfinalized 503 must execute and succeed");
    let (status, _, first_bytes) = response_parts(recovered).await;
    assert_eq!(status, StatusCode::OK);
    let first_json: serde_json::Value = serde_json::from_slice(&first_bytes).unwrap();

    // 2. Concurrent in-flight duplicate with the same Idempotency-Key waits on per-key lock and replays 200 (never 409).
    let concurrent_key = "550e8400-e29b-41d4-a716-222222222222".to_string();
    let concurrent_body = serde_json::json!({
        "name": "concurrent_orders",
        "schema": {
            "type": "struct",
            "fields": [{ "id": 1, "name": "id", "required": true, "type": "long" }]
        }
    });
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let started_clone = Arc::clone(&started);
    let release_clone = Arc::clone(&release);
    let meta_a = metadata_backend.clone();
    let ns_a = namespace.clone();
    let req_a = serde_json::from_value::<CreateTableRequest>(concurrent_body.clone()).unwrap();
    let body_a = concurrent_body.clone();
    let store_a = configured_store.clone();
    let key_a = concurrent_key.clone();
    let scope_for_a = principal_scope_a.clone();
    let inflight_a = tokio::spawn(async move {
        execute_rest_catalog_mutation(
            store_a,
            RestMutationRequestDescriptor {
                operation_label: "table creation",
                idempotency_key: Some(key_a),
                warehouse: "warehouse".to_string(),
                principal_scope: scope_for_a,
                method: "POST",
                canonical_operation_path: "/namespaces/analytics/tables".to_string(),
                canonical_query: String::new(),
                body_for_fingerprint: Some(body_a),
                supervise_without_idempotency: true,
            },
            move |store| async move {
                started_clone.notify_one();
                release_clone.notified().await;
                let commit_backend = TableCommitObjectBackend::preauthorized(meta_a);
                let resp = create_table_response(&store, &commit_backend, "warehouse", &ns_a, req_a, true).await?;
                RestMutationResponsePayload::from_serializable(&resp)
            },
        )
        .await
    });
    started.notified().await;

    let meta_b = metadata_backend;
    let ns_b = namespace.clone();
    let req_b = serde_json::from_value::<CreateTableRequest>(concurrent_body.clone()).unwrap();
    let body_b = concurrent_body;
    let store_b = configured_store.clone();
    let key_b = concurrent_key;
    let scope_for_b = principal_scope_a.clone();
    let inflight_b = tokio::spawn(async move {
        execute_rest_catalog_mutation(
            store_b,
            RestMutationRequestDescriptor {
                operation_label: "table creation",
                idempotency_key: Some(key_b),
                warehouse: "warehouse".to_string(),
                principal_scope: scope_for_b,
                method: "POST",
                canonical_operation_path: "/namespaces/analytics/tables".to_string(),
                canonical_query: String::new(),
                body_for_fingerprint: Some(body_b),
                supervise_without_idempotency: true,
            },
            move |store| async move {
                let commit_backend = TableCommitObjectBackend::preauthorized(meta_b);
                let resp = create_table_response(&store, &commit_backend, "warehouse", &ns_b, req_b, true).await?;
                RestMutationResponsePayload::from_serializable(&resp)
            },
        )
        .await
    });
    tokio::task::yield_now().await;
    release.notify_one();

    let resp_a = inflight_a.await.unwrap().expect("primary in-flight request succeeds");
    let resp_b = inflight_b
        .await
        .unwrap()
        .expect("concurrent duplicate retry must replay 200 instead of 409");
    let (_, _, bytes_a) = response_parts(resp_a).await;
    let (_, _, bytes_b) = response_parts(resp_b).await;
    let json_a: serde_json::Value = serde_json::from_slice(&bytes_a).unwrap();
    let json_b: serde_json::Value = serde_json::from_slice(&bytes_b).unwrap();
    assert_eq!(json_a["metadata"]["table-uuid"], json_b["metadata"]["table-uuid"]);
    assert_eq!(json_a["metadata-location"], json_b["metadata-location"]);

    // 3. Disconnect cancellation safety: aborting an in-flight non-staged create still completes cleanly in background.
    let disconnect_pause = TestCatalogPublishPause::default();
    let disconnect_store = Arc::new(TestTableCatalogStore {
        register_table_pause: Some(disconnect_pause.clone()),
        ..Default::default()
    });
    ensure_table_bucket_entry(disconnect_store.as_ref(), "warehouse", true)
        .await
        .unwrap();
    create_namespace_response(
        disconnect_store.as_ref(),
        "warehouse",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .unwrap();
    let disconnect_meta = TestTableCatalogObjectBackend::content_addressed();
    let disconnect_ns = namespace.clone();
    let disconnect_store_for_task = Arc::clone(&disconnect_store);
    let disconnected = tokio::spawn(async move {
        crate::admin::handlers::supervise_admin_mutation("table creation", async move {
            let commit_backend = TableCommitObjectBackend::preauthorized(disconnect_meta);
            create_table_response(
                disconnect_store_for_task.as_ref(),
                &commit_backend,
                "warehouse",
                &disconnect_ns,
                serde_json::from_value::<CreateTableRequest>(serde_json::json!({
                    "name": "disconnected_table",
                    "schema": { "type": "struct", "fields": [{ "id": 1, "name": "id", "required": true, "type": "long" }] }
                }))
                .unwrap(),
                true,
            )
            .await
        })
        .await
    });
    disconnect_pause.wait_started().await;
    disconnected.abort();
    assert!(disconnected.await.unwrap_err().is_cancelled());
    disconnect_pause.release();
    tokio::time::timeout(StdDuration::from_secs(5), async {
        while disconnect_store
            .load_table("warehouse", "analytics", "disconnected_table")
            .await
            .unwrap()
            .is_none()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("supervised table create finishes cleanly after client disconnect");

    // 4. TTL expiration: an expired receipt allows fresh execution under the same key.
    let ttl_key = "550e8400-e29b-41d4-a716-333333333333";
    let past = OffsetDateTime::now_utc()
        - time::Duration::seconds(crate::table_catalog::ICEBERG_REST_IDEMPOTENCY_KEY_LIFETIME_SECONDS + 10);
    let lease = crate::table_catalog::TableCatalogStore::acquire_rest_idempotency_lease(
        &object_store,
        "warehouse",
        &principal_scope_a,
        ttl_key,
        past.unix_timestamp(),
    )
    .await
    .unwrap();
    assert!(lease.active_receipt().is_none());
    let expired_receipt = crate::table_catalog::RestMutationIdempotencyReceipt::new_at(
        "warehouse".to_string(),
        principal_scope_a.clone(),
        ttl_key.to_string(),
        "a".repeat(64),
        past,
        crate::table_catalog::RestMutationReceiptOutcome::Completed,
    )
    .unwrap();
    crate::table_catalog::TableCatalogStore::finalize_rest_idempotency_receipt(&object_store, lease, expired_receipt)
        .await
        .unwrap();
    let reacquired = crate::table_catalog::TableCatalogStore::acquire_rest_idempotency_lease(
        &object_store,
        "warehouse",
        &principal_scope_a,
        ttl_key,
        OffsetDateTime::now_utc().unix_timestamp(),
    )
    .await
    .unwrap();
    assert!(
        reacquired.active_receipt().is_none(),
        "expired receipt must not block or replay after its 30-minute lifetime"
    );
    drop(reacquired);

    // 5. Cross-warehouse & cross-principal isolation: identical UUID Idempotency-Key in a second warehouse OR under a
    // second principal uses an isolated receipt slot (no cross-warehouse/cross-principal lock contention or 422 interference),
    // while cross-request reuse by the SAME principal in the same warehouse returns 422.
    ensure_table_bucket_entry(&configured_store, "warehouse-b", true)
        .await
        .expect("seed warehouse-b");
    create_namespace_response(
        &configured_store,
        "warehouse-b",
        CreateNamespaceRequest {
            namespace: vec!["analytics".to_string()],
            properties: BTreeMap::new(),
        },
        true,
    )
    .await
    .expect("seed warehouse-b namespace");
    let wh_b_body = serde_json::json!({
        "name": "warehouse_b_orders",
        "schema": {
            "type": "struct",
            "fields": [{ "id": 1, "name": "id", "required": true, "type": "long" }]
        }
    });
    let same_wh_mismatch = execute_rest_catalog_mutation(
        configured_store.clone(),
        RestMutationRequestDescriptor {
            operation_label: "table creation",
            idempotency_key: Some("550e8400-e29b-41d4-a716-222222222222".to_string()),
            warehouse: "warehouse".to_string(),
            principal_scope: principal_scope_a.clone(),
            method: "POST",
            canonical_operation_path: "/namespaces/analytics/tables".to_string(),
            canonical_query: String::new(),
            body_for_fingerprint: Some(wh_b_body.clone()),
            supervise_without_idempotency: true,
        },
        move |_store| async move { Ok(RestMutationResponsePayload::EmptyNoContent) },
    )
    .await
    .expect_err("reusing concurrent_key for a different table by the same principal in the same warehouse must return 422");
    assert_eq!(same_wh_mismatch.status_code(), Some(StatusCode::UNPROCESSABLE_ENTITY));

    let different_principal_same_wh = execute_rest_catalog_mutation(
        configured_store.clone(),
        RestMutationRequestDescriptor {
            operation_label: "namespace drop",
            idempotency_key: Some("550e8400-e29b-41d4-a716-222222222222".to_string()),
            warehouse: "warehouse".to_string(),
            principal_scope: principal_scope_b.clone(),
            method: "DELETE",
            canonical_operation_path: "/namespaces/nonexistent".to_string(),
            canonical_query: String::new(),
            body_for_fingerprint: None,
            supervise_without_idempotency: false,
        },
        move |_store| async move { Ok(RestMutationResponsePayload::EmptyNoContent) },
    )
    .await
    .expect("distinct principal using identical Idempotency-Key in the same warehouse must not hit 422");
    assert_eq!(different_principal_same_wh.into_parts().0, StatusCode::NO_CONTENT);

    let wh_b_req = serde_json::from_value::<CreateTableRequest>(wh_b_body.clone()).unwrap();
    let wh_b_meta = TestTableCatalogObjectBackend::content_addressed();
    let wh_b_ns = namespace.clone();
    let wh_b_resp = execute_rest_catalog_mutation(
        configured_store.clone(),
        RestMutationRequestDescriptor {
            operation_label: "table creation",
            idempotency_key: Some("550e8400-e29b-41d4-a716-222222222222".to_string()),
            warehouse: "warehouse-b".to_string(),
            principal_scope: principal_scope_a.clone(),
            method: "POST",
            canonical_operation_path: "/namespaces/analytics/tables".to_string(),
            canonical_query: String::new(),
            body_for_fingerprint: Some(wh_b_body),
            supervise_without_idempotency: true,
        },
        move |store| async move {
            let commit_backend = TableCommitObjectBackend::preauthorized(wh_b_meta);
            let resp = create_table_response(&store, &commit_backend, "warehouse-b", &wh_b_ns, wh_b_req, true).await?;
            RestMutationResponsePayload::from_serializable(&resp)
        },
    )
    .await
    .expect("identical Idempotency-Key in a different warehouse must succeed independently without 422");
    assert_eq!(wh_b_resp.into_parts().0, StatusCode::OK);

    // Defense-in-depth sensitive storage-credentials guard: if a mutation response ever contains non-empty
    // `storage-credentials`, execute_rest_catalog_mutation must emit Cache-Control: no-store, private AND refuse
    // to persist plaintext secrets in `.rustfs.meta`.
    let sensitive_key = "550e8400-e29b-41d4-a716-777777777777";
    let paths = crate::table_catalog::TableCatalogObjectPaths::default();
    let sensitive_path = paths.rest_idempotency_entry_path("warehouse", &principal_scope_a, sensitive_key);
    let sensitive_resp = execute_rest_catalog_mutation(
        configured_store.clone(),
        RestMutationRequestDescriptor {
            operation_label: "table creation",
            idempotency_key: Some(sensitive_key.to_string()),
            warehouse: "warehouse".to_string(),
            principal_scope: principal_scope_a.clone(),
            method: "POST",
            canonical_operation_path: "/namespaces/analytics/tables".to_string(),
            canonical_query: String::new(),
            body_for_fingerprint: Some(serde_json::json!({ "name": "vended_secret_test" })),
            supervise_without_idempotency: false,
        },
        move |_store| async move {
            Ok(RestMutationResponsePayload::Json(serde_json::json!({
                "metadata-location": "s3://warehouse/tables/t1/metadata/00000-init.metadata.json",
                "storage-credentials": [{
                    "prefix": "s3://warehouse/tables/t1/",
                    "config": { "s3.secret-access-key": "top-secret" }
                }]
            })))
        },
    )
    .await
    .expect("sensitive mutation response");
    let (sensitive_status, sensitive_headers, _) = response_parts(sensitive_resp).await;
    assert_eq!(sensitive_status, StatusCode::OK);
    assert_eq!(
        sensitive_headers
            .get(http::header::CACHE_CONTROL)
            .and_then(|val| val.to_str().ok()),
        Some("no-store, private"),
        "responses carrying storage-credentials must set Cache-Control: no-store, private"
    );
    assert!(
        catalog_backend
            .read_object(crate::admin::storage_api::RUSTFS_META_BUCKET, &sensitive_path)
            .await
            .unwrap()
            .is_none(),
        "responses carrying storage-credentials must never be persisted in plaintext receipts"
    );

    // 6. TOCTOU-safe TTL reaper & opportunistic write-path sweep:
    let ttl_path = paths.rest_idempotency_entry_path("warehouse", &principal_scope_a, ttl_key);
    assert!(
        catalog_backend
            .read_object(crate::admin::storage_api::RUSTFS_META_BUCKET, &ttl_path)
            .await
            .unwrap()
            .is_some()
    );
    let reaped_count = crate::table_catalog::TableCatalogStore::reap_expired_rest_idempotency_receipts(
        &configured_store,
        "warehouse",
        OffsetDateTime::now_utc().unix_timestamp(),
        16,
    )
    .await
    .unwrap();
    assert_eq!(reaped_count, 1, "expired receipt in warehouse must be reaped");
    assert!(
        catalog_backend
            .read_object(crate::admin::storage_api::RUSTFS_META_BUCKET, &ttl_path)
            .await
            .unwrap()
            .is_none()
    );

    // TOCTOU race check: unlocked pre-read observes an expired receipt, then a concurrent writer refreshes it
    // before the reaper acquires the per-key write lock — reaper must preserve the refreshed active receipt!
    let toctou_key = "550e8400-e29b-41d4-a716-444444444444";
    let toctou_path = paths.rest_idempotency_entry_path("warehouse", &principal_scope_a, toctou_key);
    let stale_lease = crate::table_catalog::TableCatalogStore::acquire_rest_idempotency_lease(
        &object_store,
        "warehouse",
        &principal_scope_a,
        toctou_key,
        past.unix_timestamp(),
    )
    .await
    .unwrap();
    let stale_receipt = crate::table_catalog::RestMutationIdempotencyReceipt::new_at(
        "warehouse".to_string(),
        principal_scope_a.clone(),
        toctou_key.to_string(),
        "d".repeat(64),
        past,
        crate::table_catalog::RestMutationReceiptOutcome::Completed,
    )
    .unwrap();
    crate::table_catalog::TableCatalogStore::finalize_rest_idempotency_receipt(&object_store, stale_lease, stale_receipt)
        .await
        .unwrap();

    let read_pause = catalog_backend
        .pause_next_read(crate::admin::storage_api::RUSTFS_META_BUCKET, &toctou_path)
        .await;
    let reaper_store = configured_store.clone();
    let reap_now = OffsetDateTime::now_utc().unix_timestamp();
    let reaper_task = tokio::spawn(async move {
        crate::table_catalog::TableCatalogStore::reap_expired_rest_idempotency_receipts(&reaper_store, "warehouse", reap_now, 16)
            .await
    });
    read_pause.wait_started().await;

    let refresh_now = OffsetDateTime::now_utc();
    let refresh_lease = crate::table_catalog::TableCatalogStore::acquire_rest_idempotency_lease(
        &object_store,
        "warehouse",
        &principal_scope_a,
        toctou_key,
        refresh_now.unix_timestamp(),
    )
    .await
    .unwrap();
    assert!(refresh_lease.active_receipt().is_none());
    let refreshed_receipt = crate::table_catalog::RestMutationIdempotencyReceipt::new_at(
        "warehouse".to_string(),
        principal_scope_a.clone(),
        toctou_key.to_string(),
        "e".repeat(64),
        refresh_now,
        crate::table_catalog::RestMutationReceiptOutcome::Completed,
    )
    .unwrap();
    crate::table_catalog::TableCatalogStore::finalize_rest_idempotency_receipt(
        &object_store,
        refresh_lease,
        refreshed_receipt.clone(),
    )
    .await
    .unwrap();
    read_pause.release();

    let toctou_reaped = reaper_task.await.unwrap().unwrap();
    assert_eq!(
        toctou_reaped, 0,
        "TOCTOU-safe reaper must not delete a concurrently refreshed active receipt"
    );
    let check_refreshed = crate::table_catalog::TableCatalogStore::acquire_rest_idempotency_lease(
        &object_store,
        "warehouse",
        &principal_scope_a,
        toctou_key,
        refresh_now.unix_timestamp(),
    )
    .await
    .unwrap();
    assert_eq!(check_refreshed.active_receipt(), Some(&refreshed_receipt));
    drop(check_refreshed);

    // Opportunistic write-path sweep: finalizing a new receipt when cooldown is clear reaps expired receipts automatically.
    let opp_expired_key = "550e8400-e29b-41d4-a716-555555555555";
    let opp_fresh_key = "550e8400-e29b-41d4-a716-666666666666";
    let opp_expired_path = paths.rest_idempotency_entry_path("warehouse-b", &principal_scope_a, opp_expired_key);
    let opp_fresh_path = paths.rest_idempotency_entry_path("warehouse-b", &principal_scope_b, opp_fresh_key);
    let opp_expired = crate::table_catalog::RestMutationIdempotencyReceipt::new_at(
        "warehouse-b".to_string(),
        principal_scope_a.clone(),
        opp_expired_key.to_string(),
        "f".repeat(64),
        past,
        crate::table_catalog::RestMutationReceiptOutcome::Completed,
    )
    .unwrap();
    catalog_backend
        .put_json(
            crate::admin::storage_api::RUSTFS_META_BUCKET,
            &opp_expired_path,
            serde_json::to_value(&opp_expired).unwrap(),
        )
        .await;
    catalog_backend.registration_cache.clear();
    let fresh_store_instance = crate::table_catalog::ObjectTableCatalogStore::new(catalog_backend.clone());
    let fresh_now = OffsetDateTime::now_utc();
    let opp_lease = crate::table_catalog::TableCatalogStore::acquire_rest_idempotency_lease(
        &fresh_store_instance,
        "warehouse-b",
        &principal_scope_b,
        opp_fresh_key,
        fresh_now.unix_timestamp(),
    )
    .await
    .unwrap();
    let opp_fresh = crate::table_catalog::RestMutationIdempotencyReceipt::new_at(
        "warehouse-b".to_string(),
        principal_scope_b.clone(),
        opp_fresh_key.to_string(),
        "1".repeat(64),
        fresh_now,
        crate::table_catalog::RestMutationReceiptOutcome::Completed,
    )
    .unwrap();
    crate::table_catalog::TableCatalogStore::finalize_rest_idempotency_receipt(&fresh_store_instance, opp_lease, opp_fresh)
        .await
        .unwrap();
    assert!(
        catalog_backend
            .read_object(crate::admin::storage_api::RUSTFS_META_BUCKET, &opp_expired_path)
            .await
            .unwrap()
            .is_none(),
        "opportunistic write-path sweep must reap expired receipts in the same warehouse"
    );
    assert!(
        catalog_backend
            .read_object(crate::admin::storage_api::RUSTFS_META_BUCKET, &opp_fresh_path)
            .await
            .unwrap()
            .is_some(),
        "opportunistic write-path sweep must preserve newly finalized active receipt"
    );

    // 7. Lock-order discipline (`Lock_Idem` ALWAYS outer) & post-unlock disablement purge:
    // (a) Verify zero bucket/catalog/migration locks are held when `purge_rest_idempotency_receipts` runs.
    drop_table_in_store(&configured_store, "warehouse", &namespace, "retryable_events")
        .await
        .unwrap();
    drop_table_in_store(&configured_store, "warehouse", &namespace, "concurrent_orders")
        .await
        .unwrap();
    drop_namespace_in_store(&configured_store, "warehouse", "analytics")
        .await
        .unwrap();
    let _ = first_json;
    let bucket_objects = catalog_backend
        .list_objects(crate::admin::storage_api::RUSTFS_META_BUCKET, &paths.table_bucket_entries_prefix())
        .await
        .unwrap();
    assert!(
        bucket_objects.iter().all(|key| !key.contains("rest-idempotency")),
        "REST idempotency receipts must never live under per-bucket catalog prefixes: {bucket_objects:?}"
    );
    let purge_list_pause = catalog_backend
        .pause_next_list_page(
            crate::admin::storage_api::RUSTFS_META_BUCKET,
            &paths.rest_idempotency_bucket_prefix("warehouse"),
        )
        .await;
    let disable_store_for_lock_check = configured_store.clone();
    let disable_task = tokio::spawn(async move {
        crate::table_catalog::TableCatalogStore::disable_empty_table_bucket(
            &disable_store_for_lock_check,
            table_bucket_entry_from_metadata_marker("warehouse"),
        )
        .await
    });
    purge_list_pause.wait_started().await;
    let held_during_purge = catalog_backend.currently_held_locks().await;
    assert!(
        held_during_purge.is_empty(),
        "all bucket, catalog, and migration locks MUST be released before rest-idempotency purge runs, found: {held_during_purge:?}"
    );
    purge_list_pause.release();
    disable_task.await.unwrap().expect("disable empty warehouse bucket");
    assert!(
        catalog_backend
            .list_objects(
                crate::admin::storage_api::RUSTFS_META_BUCKET,
                &paths.rest_idempotency_bucket_prefix("warehouse"),
            )
            .await
            .unwrap()
            .is_empty(),
        "disabling an empty table bucket must purge all REST idempotency receipts for that warehouse"
    );
    assert!(
        !catalog_backend
            .list_objects(
                crate::admin::storage_api::RUSTFS_META_BUCKET,
                &paths.rest_idempotency_bucket_prefix("warehouse-b"),
            )
            .await
            .unwrap()
            .is_empty(),
        "purging retired warehouse receipts must not touch active receipts in other warehouses"
    );

    // (b) Deterministic ABBA concurrency race: Task 1 holds `Lock_Idem(abba_key)` and pauses before acquiring
    // `Lock_Bucket("abba-wh")` (`create_namespace`), while Task 2 (`disable_empty_table_bucket("abba-wh")`)
    // acquires `Lock_Bucket("abba-wh")`, retires the bucket, releases `Lock_Bucket("abba-wh")`, and purges receipts.
    ensure_table_bucket_entry(&configured_store, "abba-wh", true)
        .await
        .expect("seed abba-wh");
    let abba_key = "550e8400-e29b-41d4-a716-888888888888";
    let abba_seed_lease = crate::table_catalog::TableCatalogStore::acquire_rest_idempotency_lease(
        &object_store,
        "abba-wh",
        &principal_scope_a,
        abba_key,
        past.unix_timestamp(),
    )
    .await
    .unwrap();
    let abba_seed_receipt = crate::table_catalog::RestMutationIdempotencyReceipt::new_at(
        "abba-wh".to_string(),
        principal_scope_a.clone(),
        abba_key.to_string(),
        "9".repeat(64),
        past,
        crate::table_catalog::RestMutationReceiptOutcome::Completed,
    )
    .unwrap();
    crate::table_catalog::TableCatalogStore::finalize_rest_idempotency_receipt(&object_store, abba_seed_lease, abba_seed_receipt)
        .await
        .unwrap();

    let idem_held_notify = Arc::new(tokio::sync::Notify::new());
    let idem_proceed_notify = Arc::new(tokio::sync::Notify::new());
    let idem_held_clone = Arc::clone(&idem_held_notify);
    let idem_proceed_clone = Arc::clone(&idem_proceed_notify);
    let abba_store_mutation = configured_store.clone();
    let abba_scope = principal_scope_a.clone();
    let abba_mutation_task = tokio::spawn(async move {
        execute_rest_catalog_mutation(
            abba_store_mutation,
            RestMutationRequestDescriptor {
                operation_label: "namespace creation",
                idempotency_key: Some(abba_key.to_string()),
                warehouse: "abba-wh".to_string(),
                principal_scope: abba_scope,
                method: "POST",
                canonical_operation_path: "/namespaces".to_string(),
                canonical_query: String::new(),
                body_for_fingerprint: Some(serde_json::json!({ "namespace": ["sales"] })),
                supervise_without_idempotency: false,
            },
            move |store| async move {
                idem_held_clone.notify_one();
                idem_proceed_clone.notified().await;
                let resp = create_namespace_response(
                    &store,
                    "abba-wh",
                    CreateNamespaceRequest {
                        namespace: vec!["sales".to_string()],
                        properties: BTreeMap::new(),
                    },
                    true,
                )
                .await?;
                RestMutationResponsePayload::from_serializable(&resp)
            },
        )
        .await
    });
    idem_held_notify.notified().await;

    let abba_purge_pause = catalog_backend
        .pause_next_list_page(
            crate::admin::storage_api::RUSTFS_META_BUCKET,
            &paths.rest_idempotency_bucket_prefix("abba-wh"),
        )
        .await;
    let abba_store_disable = configured_store.clone();
    let abba_disable_task = tokio::spawn(async move {
        crate::table_catalog::TableCatalogStore::disable_empty_table_bucket(
            &abba_store_disable,
            table_bucket_entry_from_metadata_marker("abba-wh"),
        )
        .await
    });
    // Wait until disablement has retired `abba-wh` and released `Lock_Bucket`, reaching post-unlock purge!
    tokio::time::timeout(StdDuration::from_secs(5), abba_purge_pause.wait_started())
        .await
        .expect("disable_empty_table_bucket must retire bucket without deadlocking on Lock_Idem");
    abba_purge_pause.release();
    idem_proceed_notify.notify_one();

    let (mut_outcome, dis_outcome) =
        tokio::time::timeout(StdDuration::from_secs(5), async { tokio::join!(abba_mutation_task, abba_disable_task) })
            .await
            .expect("concurrent keyed REST mutation and bucket disablement must never ABBA-deadlock");
    let mut_err = mut_outcome
        .unwrap()
        .expect_err("create_namespace after bucket retirement must fail cleanly");
    assert_eq!(mut_err.status_code(), Some(StatusCode::NOT_FOUND));
    dis_outcome.unwrap().expect("bucket disablement succeeds cleanly");
    assert!(
        catalog_backend
            .list_objects(
                crate::admin::storage_api::RUSTFS_META_BUCKET,
                &paths.rest_idempotency_bucket_prefix("abba-wh"),
            )
            .await
            .unwrap()
            .is_empty(),
        "post-unlock disablement purge must remove receipt cleanly once concurrent Lock_Idem holder finishes"
    );
}

#[tokio::test]
#[serial_test::serial]
async fn rest_catalog_mutation_handlers_honor_idempotency_key_across_all_advertised_endpoints() {
    temp_env::async_with_vars([
        (crate::table_catalog::ENV_TABLE_CATALOG_BACKING, Some("object")),
        (crate::table_catalog::ENV_TABLE_CATALOG_PUBLICATION_FENCE_FLEET_CONFIRMED, Some("true")),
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
        let admin_ak = "iceberg-idem-admin";
        let admin_sk = "iceberg-idem-admin-secret";
        let denied_ak = "iceberg-idem-denied";
        let denied_sk = "iceberg-idem-denied-secret";
        let catalog_only_ak = "iceberg-idem-catalog-only";
        let catalog_only_sk = "iceberg-idem-catalog-only-secret";
        let peer_admin_ak = "iceberg-idem-peer";
        let peer_admin_sk = "iceberg-idem-peer-secret";
        for (ak, sk) in [
            (admin_ak, admin_sk),
            (denied_ak, denied_sk),
            (catalog_only_ak, catalog_only_sk),
            (peer_admin_ak, peer_admin_sk),
        ] {
            iam.create_user(
                ak,
                &AddOrUpdateUserReq {
                    secret_key: sk.to_string(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .unwrap();
        }
        let allow_all = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [
                { "Effect": "Allow", "Action": ["admin:*"] },
                { "Effect": "Allow", "Action": ["s3:*"], "Resource": ["arn:aws:s3:::*"] }
            ]
        });
        let catalog_only_policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [
                { "Effect": "Allow", "Action": ["admin:*"] },
                { "Effect": "Deny", "Action": ["s3:*"], "Resource": ["arn:aws:s3:::*"] }
            ]
        });
        iam.set_policy("iceberg-all", Policy::parse_config(&serde_json::to_vec(&allow_all).unwrap()).unwrap())
            .await
            .unwrap();
        iam.set_policy(
            "iceberg-catalog-only",
            Policy::parse_config(&serde_json::to_vec(&catalog_only_policy).unwrap()).unwrap(),
        )
        .await
        .unwrap();
        iam.policy_db_set(admin_ak, UserType::Reg, false, "iceberg-all")
            .await
            .unwrap();
        iam.policy_db_set(peer_admin_ak, UserType::Reg, false, "iceberg-all")
            .await
            .unwrap();
        iam.policy_db_set(catalog_only_ak, UserType::Reg, false, "iceberg-catalog-only")
            .await
            .unwrap();

        let context = Arc::new(AppContext::new(
            object_store.clone(),
            Arc::new(RequestIam { handle: iam }),
            Arc::new(RequestKms),
        ));
        assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "iceberg-root".to_string(),
            secret_key: "iceberg-root-secret".to_string(),
            status: "on".to_string(),
            ..Default::default()
        }));

        let setup = table_catalog_handler_request(context.clone(), admin_ak, admin_sk);
        let backend = table_catalog_backend_from_envelope(setup.envelope()).unwrap();
        let ecstore_backend = backend.clone();
        let configured = table_catalog_store_from_backend(backend).unwrap();
        enable_table_bucket_marker(object_store.as_ref(), "warehouse").await.unwrap();
        ensure_table_bucket_entry(&configured, "warehouse", true).await.unwrap();

        let call_op = |op: &'static (dyn Operation + Sync),
                       route_pattern: &'static str,
                       method: Method,
                       uri: String,
                       creds: (&'static str, &'static str),
                       idem_headers: Vec<&'static str>,
                       body: Option<serde_json::Value>| {
            let ctx = context.clone();
            async move {
                let mut router = matchit::Router::new();
                router.insert(route_pattern, ()).unwrap();
                let mut builder = table_catalog_request_builder(ctx, Some(creds), method, &uri);
                for header_val in idem_headers {
                    builder = builder.header("idempotency-key", header_val);
                }
                if let Some(json_body) = body {
                    builder = builder.body(Bytes::from(serde_json::to_vec(&json_body).unwrap()));
                }
                let req = builder.build();
                let path = req.uri().path().to_string();
                let matched = router.at(&path).unwrap();
                op.call(req, matched.params).await
            }
        };

        // (a) Malformed & multi-valued Idempotency-Key headers -> 400 BadRequestException.
        for bad_headers in [
            vec!["not-a-uuid"],
            vec!["550e8400e29b41d4a716446655440000"],
            vec!["550e8400-e29b-41d4-a716-446655440001", "550e8400-e29b-41d4-a716-446655440002"],
        ] {
            let err = call_op(
                &CREATE_NAMESPACE_HANDLER,
                "/iceberg/v1/{warehouse}/namespaces",
                Method::POST,
                "/iceberg/v1/warehouse/namespaces".to_string(),
                (admin_ak, admin_sk),
                bad_headers,
                Some(serde_json::json!({ "namespace": ["bad_hdr"] })),
            )
            .await
            .expect_err("invalid Idempotency-Key header must fail");
            assert_eq!(err.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()));
            assert_eq!(err.status_code(), Some(StatusCode::BAD_REQUEST));
        }

        // Endpoint 1: CreateNamespace (UUIDv7) + cross-prefix /_iceberg/v1 replay + payload mismatch 422.
        let k_ns_create = "018f3e32-7c94-7a6b-9f10-000000000001";
        let r1 = call_op(
            &CREATE_NAMESPACE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces".to_string(),
            (admin_ak, admin_sk),
            vec![k_ns_create],
            Some(serde_json::json!({ "namespace": ["analytics"], "properties": { "owner": "team-a" } })),
        )
        .await
        .expect("CreateNamespace attempt 1");
        let (s1, _, b1) = response_parts(r1).await;
        assert_eq!(s1, StatusCode::OK);

        let r2 = call_op(
            &CREATE_NAMESPACE_HANDLER,
            "/_iceberg/v1/{warehouse}/namespaces",
            Method::POST,
            "/_iceberg/v1/warehouse/namespaces".to_string(),
            (admin_ak, admin_sk),
            vec![k_ns_create],
            Some(serde_json::json!({ "properties": { "owner": "team-a" }, "namespace": ["analytics"] })),
        )
        .await
        .expect("CreateNamespace replay with reordered JSON keys across /_iceberg/v1");
        let (s2, _, b2) = response_parts(r2).await;
        assert_eq!(s2, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&b1).unwrap(),
            serde_json::from_slice::<serde_json::Value>(&b2).unwrap()
        );

        let mismatch_ns = call_op(
            &CREATE_NAMESPACE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces".to_string(),
            (admin_ak, admin_sk),
            vec![k_ns_create],
            Some(serde_json::json!({ "namespace": ["other_ns"] })),
        )
        .await
        .expect_err("reusing key with different payload must return 422");
        assert_eq!(mismatch_ns.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_UNPROCESSABLE_ENTITY.into()));
        assert_eq!(mismatch_ns.status_code(), Some(StatusCode::UNPROCESSABLE_ENTITY));

        // Cross-principal collision isolation: a second authorized principal (`peer_admin_ak`) using the exact same
        // UUID `k_ns_create` for a DIFFERENT namespace in the same warehouse must succeed without cross-principal 422.
        let peer_ns_resp = call_op(
            &CREATE_NAMESPACE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces".to_string(),
            (peer_admin_ak, peer_admin_sk),
            vec![k_ns_create],
            Some(serde_json::json!({ "namespace": ["peer_analytics"] })),
        )
        .await
        .expect("distinct principal using identical Idempotency-Key for a different request must not hit 422");
        assert_eq!(peer_ns_resp.into_parts().0, StatusCode::OK);
        call_op(
            &DROP_NAMESPACE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}",
            Method::DELETE,
            "/iceberg/v1/warehouse/namespaces/peer_analytics".to_string(),
            (peer_admin_ak, peer_admin_sk),
            vec![],
            None,
        )
        .await
        .expect("cleanup peer_analytics namespace");

        // Endpoint 3: UpdateNamespaceProperties (UUIDv4 uppercase) replays exact `removed` array on retry.
        let k_ns_props = "550E8400-E29B-41D4-A716-000000000003";
        let p1 = call_op(
            &UPDATE_NAMESPACE_PROPERTIES_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/properties",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/properties".to_string(),
            (admin_ak, admin_sk),
            vec![k_ns_props],
            Some(serde_json::json!({ "removals": ["owner"], "updates": { "tier": "gold" } })),
        )
        .await
        .expect("UpdateNamespaceProperties attempt 1");
        let (_, _, pb1) = response_parts(p1).await;
        let pj1: serde_json::Value = serde_json::from_slice(&pb1).unwrap();
        assert_eq!(pj1["removed"], serde_json::json!(["owner"]));

        let p2 = call_op(
            &UPDATE_NAMESPACE_PROPERTIES_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/properties",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/properties".to_string(),
            (admin_ak, admin_sk),
            vec!["550e8400-e29b-41d4-a716-000000000003"],
            Some(serde_json::json!({ "updates": { "tier": "gold" }, "removals": ["owner"] })),
        )
        .await
        .expect("UpdateNamespaceProperties case-insensitive UUID replay");
        let (_, _, pb2) = response_parts(p2).await;
        assert_eq!(pj1, serde_json::from_slice::<serde_json::Value>(&pb2).unwrap());

        // Endpoint 4a: CreateTable (stage-create: false) — keyed replay returns 200; unauthorized caller gets 403; unkeyed duplicate returns 409!
        let k_tbl_create = "550e8400-e29b-41d4-a716-000000000004";
        let tbl_body = serde_json::json!({
            "name": "orders",
            "schema": {
                "type": "struct",
                "fields": [{ "id": 1, "name": "id", "required": true, "type": "long" }]
            }
        });
        let ct1 = call_op(
            &CREATE_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables".to_string(),
            (admin_ak, admin_sk),
            vec![k_tbl_create],
            Some(tbl_body.clone()),
        )
        .await
        .expect("CreateTable keyed attempt 1");
        let (_, _, ctb1) = response_parts(ct1).await;
        let ctj1: serde_json::Value = serde_json::from_slice(&ctb1).unwrap();

        // Authorization BEFORE replay: denied user must receive 403 AccessDenied, never cached 200!
        let denied_err = call_op(
            &CREATE_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables".to_string(),
            (denied_ak, denied_sk),
            vec![k_tbl_create],
            Some(tbl_body.clone()),
        )
        .await
        .expect_err("unauthorized caller must not replay receipt");
        assert_eq!(denied_err.code(), &S3ErrorCode::AccessDenied);

        let ct2 = call_op(
            &CREATE_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables".to_string(),
            (admin_ak, admin_sk),
            vec![k_tbl_create],
            Some(tbl_body.clone()),
        )
        .await
        .expect("CreateTable keyed retry must replay 200 instead of 409");
        let (_, _, ctb2) = response_parts(ct2).await;
        let ctj2: serde_json::Value = serde_json::from_slice(&ctb2).unwrap();
        assert_eq!(ctj1["metadata"]["table-uuid"], ctj2["metadata"]["table-uuid"]);
        assert_eq!(ctj1["metadata-location"], ctj2["metadata-location"]);

        // Unkeyed duplicate CreateTable strictly preserves 409 AlreadyExistsException (#3451 invariant)!
        let unkeyed_dup = call_op(
            &CREATE_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables".to_string(),
            (admin_ak, admin_sk),
            vec![],
            Some(tbl_body.clone()),
        )
        .await
        .expect_err("unkeyed duplicate CreateTable must return 409 AlreadyExistsException");
        assert_eq!(unkeyed_dup.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_ALREADY_EXISTS.into()));
        assert_eq!(unkeyed_dup.status_code(), Some(StatusCode::CONFLICT));

        // Deterministic terminal 409 under a fresh Idempotency-Key is finalized and replayed.
        let k_dup_409 = "550e8400-e29b-41d4-a716-000000000409";
        let dup_err1 = call_op(
            &CREATE_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables".to_string(),
            (admin_ak, admin_sk),
            vec![k_dup_409],
            Some(tbl_body.clone()),
        )
        .await
        .expect_err("first attempt with fresh key on existing table returns 409");
        assert_eq!(dup_err1.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_ALREADY_EXISTS.into()));
        let dup_err2 = call_op(
            &CREATE_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables".to_string(),
            (admin_ak, admin_sk),
            vec![k_dup_409],
            Some(tbl_body),
        )
        .await
        .expect_err("retrying finalized 409 replays 409");
        assert_eq!(dup_err2.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_ALREADY_EXISTS.into()));

        // Endpoint 4b + Endpoint 6: CreateTable (stage-create: true) + CommitTable (assert-create & standard commit + body key reconciliation).
        let k_staged = "550e8400-e29b-41d4-a716-000000000041";
        let staged_body = serde_json::json!({
            "name": "staged_ctas",
            "stage-create": true,
            "schema": {
                "type": "struct",
                "fields": [{ "id": 1, "name": "ts", "required": true, "type": "timestamp" }]
            }
        });
        let st1 = call_op(
            &CREATE_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables".to_string(),
            (admin_ak, admin_sk),
            vec![k_staged],
            Some(staged_body.clone()),
        )
        .await
        .expect("staged CreateTable attempt 1");
        let (_, _, stb1) = response_parts(st1).await;
        let stj1: serde_json::Value = serde_json::from_slice(&stb1).unwrap();
        let st2 = call_op(
            &CREATE_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables".to_string(),
            (admin_ak, admin_sk),
            vec![k_staged],
            Some(staged_body),
        )
        .await
        .expect("staged CreateTable replay preserves generated table-uuid");
        let (_, _, stb2) = response_parts(st2).await;
        let stj2: serde_json::Value = serde_json::from_slice(&stb2).unwrap();
        assert_eq!(stj1["metadata"]["table-uuid"], stj2["metadata"]["table-uuid"]);

        // Reusing stage-create key on CommitTable -> 422 UnprocessableEntityException.
        let staged_loc = stj1["metadata"]["location"].as_str().unwrap();
        let assert_create_body = serde_json::json!({
            "requirements": [{ "type": "assert-create" }],
            "updates": [
                { "action": "assign-uuid", "uuid": stj1["metadata"]["table-uuid"] },
                { "action": "upgrade-format-version", "format-version": 2 },
                {
                    "action": "add-schema",
                    "schema": {
                        "type": "struct",
                        "fields": [{ "id": 1, "name": "ts", "required": true, "type": "timestamp" }]
                    }
                },
                {
                    "action": "add-spec",
                    "spec": { "fields": [{ "source-id": 1, "name": "ts_day", "transform": "day" }] }
                },
                { "action": "set-default-spec", "spec-id": -1 },
                {
                    "action": "add-sort-order",
                    "sort-order": {
                        "fields": [{ "source-id": 1, "transform": "identity", "direction": "asc", "null-order": "nulls-last" }]
                    }
                },
                { "action": "set-default-sort-order", "sort-order-id": -1 },
                { "action": "set-current-schema", "schema-id": -1 },
                { "action": "set-location", "location": staged_loc }
            ]
        });
        let cross_op_422 = call_op(
            &COMMIT_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/staged_ctas".to_string(),
            (admin_ak, admin_sk),
            vec![k_staged],
            Some(assert_create_body.clone()),
        )
        .await
        .expect_err("reusing stage-create key on commitTable must return 422");
        assert_eq!(cross_op_422.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_UNPROCESSABLE_ENTITY.into()));

        let k_commit_create = "550e8400-e29b-41d4-a716-000000000006";
        let cm1 = call_op(
            &COMMIT_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/staged_ctas".to_string(),
            (admin_ak, admin_sk),
            vec![k_commit_create],
            Some(assert_create_body.clone()),
        )
        .await
        .expect("CommitTable assert-create with DuckDB ordering (#3426) succeeds");
        let (_, _, cmb1) = response_parts(cm1).await;
        let cm2 = call_op(
            &COMMIT_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/staged_ctas".to_string(),
            (admin_ak, admin_sk),
            vec![k_commit_create],
            Some(assert_create_body),
        )
        .await
        .expect("CommitTable assert-create retry replays 200 instead of 409 assert-create failure");
        let (_, _, cmb2) = response_parts(cm2).await;
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&cmb1).unwrap(),
            serde_json::from_slice::<serde_json::Value>(&cmb2).unwrap()
        );

        // Header-vs-body idempotency-key mismatch on CommitTable -> 400 BadRequestException; header-only populates CommitLogEntry.
        let bad_body_key = call_op(
            &COMMIT_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders".to_string(),
            (admin_ak, admin_sk),
            vec!["550e8400-e29b-41d4-a716-000000000061"],
            Some(serde_json::json!({
                "idempotency-key": "550e8400-e29b-41d4-a716-999999999999",
                "requirements": [],
                "updates": [{ "action": "set-properties", "updates": { "k": "v" } }]
            })),
        )
        .await
        .expect_err("header vs body idempotency-key mismatch must return 400");
        assert_eq!(bad_body_key.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()));

        let k_std_commit = "550e8400-e29b-41d4-a716-000000000062";
        call_op(
            &COMMIT_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders".to_string(),
            (admin_ak, admin_sk),
            vec![k_std_commit],
            Some(serde_json::json!({
                "requirements": [],
                "updates": [{ "action": "set-properties", "updates": { "owner": "duckdb" } }]
            })),
        )
        .await
        .expect("standard commit with header Idempotency-Key");
        let orders_entry = configured
            .load_table("warehouse", "analytics", "orders")
            .await
            .unwrap()
            .unwrap();
        let indexed_commit = configured
            .get_commit_by_idempotency_key("warehouse", &orders_entry.table_id, k_std_commit)
            .await
            .unwrap()
            .expect("header Idempotency-Key must populate commit-idempotency index");
        assert_eq!(indexed_commit.idempotency_key.as_deref(), Some(k_std_commit));

        // Legacy body-only non-UUID idempotency-key without header continues to work unchanged!
        call_op(
            &COMMIT_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders".to_string(),
            (admin_ak, admin_sk),
            vec![],
            Some(serde_json::json!({
                "idempotency-key": "legacy-request-a",
                "requirements": [],
                "updates": [{ "action": "set-properties", "updates": { "legacy": "true" } }]
            })),
        )
        .await
        .expect("legacy body-only non-UUID idempotency-key must remain backward compatible");

        // Sub-resource handlers on `orders` before rename:
        // (1) PutTableRefHandler (`PUT .../refs/{ref}` -> 200 OK RestCommitTableResponse),
        // (2) DeleteTableRefHandler (`DELETE .../refs/{ref}` -> 200 OK RestCommitTableResponse),
        // (3) UpdateTableMetadataLocationHandler (`PUT .../metadata-location` -> 200 OK TableMetadataLocationResponse),
        // plus end-to-end cross-warehouse Idempotency-Key isolation (`warehouse` vs `warehouse-two`).
        object_store
            .make_bucket("warehouse-two", &MakeBucketOptions::default())
            .await
            .unwrap();
        enable_table_bucket_marker(object_store.as_ref(), "warehouse-two")
            .await
            .unwrap();
        ensure_table_bucket_entry(&configured, "warehouse-two", true).await.unwrap();
        let cross_wh_ns = call_op(
            &CREATE_NAMESPACE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces",
            Method::POST,
            "/iceberg/v1/warehouse-two/namespaces".to_string(),
            (admin_ak, admin_sk),
            vec![k_ns_create],
            Some(serde_json::json!({ "namespace": ["finance"] })),
        )
        .await
        .expect("reusing CreateNamespace Idempotency-Key in a second warehouse must succeed independently");
        assert_eq!(cross_wh_ns.into_parts().0, StatusCode::OK);

        // Seed snapshot 10 on `orders` so ref put/delete handlers exercise real Iceberg ref commits.
        let orders_before_snap = configured
            .load_table("warehouse", "analytics", "orders")
            .await
            .unwrap()
            .unwrap();
        let snap_manifest_list_key = format!(
            "{}/metadata/snap-10.avro",
            orders_before_snap.warehouse_location.trim_start_matches("s3://warehouse/")
        );
        let snap_manifest_list_uri = format!("s3://warehouse/{snap_manifest_list_key}");
        crate::table_catalog::TableCatalogObjectBackend::put_object(
            &ecstore_backend,
            "warehouse",
            &snap_manifest_list_key,
            test_manifest_list_avro_bytes(&[], 1, 10),
            crate::table_catalog::TableCatalogPutPrecondition::Any,
        )
        .await
        .unwrap();
        call_op(
            &COMMIT_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders".to_string(),
            (admin_ak, admin_sk),
            vec![],
            Some(serde_json::json!({
                "requirements": [],
                "updates": [
                    {
                        "action": "add-snapshot",
                        "snapshot": {
                            "snapshot-id": 10,
                            "sequence-number": 1,
                            "timestamp-ms": 2000,
                            "manifest-list": snap_manifest_list_uri,
                            "summary": { "operation": "append" }
                        }
                    },
                    {
                        "action": "set-snapshot-ref",
                        "ref-name": "main",
                        "snapshot-id": 10,
                        "type": "branch"
                    }
                ]
            })),
        )
        .await
        .expect("seed snapshot 10 on orders");

        // Sub-resource 1: PutTableRefHandler (`PUT .../refs/{ref}` -> 200 OK).
        let k_put_ref = "550e8400-e29b-41d4-a716-000000000101";
        let put_ref_body = serde_json::json!({
            "snapshot-id": 10,
            "type": "tag",
            "expected-snapshot-id": null
        });
        let gen_before_put_ref = configured
            .load_table("warehouse", "analytics", "orders")
            .await
            .unwrap()
            .unwrap()
            .generation;
        let pr1 = call_op(
            &PUT_TABLE_REF_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            Method::PUT,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/refs/release_v1".to_string(),
            (admin_ak, admin_sk),
            vec![k_put_ref],
            Some(put_ref_body.clone()),
        )
        .await
        .expect("PutTableRefHandler attempt 1");
        let (prs1, _, prb1) = response_parts(pr1).await;
        assert_eq!(prs1, StatusCode::OK);
        let prj1: serde_json::Value = serde_json::from_slice(&prb1).unwrap();
        let gen_after_put_ref = configured
            .load_table("warehouse", "analytics", "orders")
            .await
            .unwrap()
            .unwrap()
            .generation;
        assert_eq!(gen_after_put_ref, gen_before_put_ref + 1);

        // Unauthorized caller on PutTableRefHandler gets 403 before replay.
        let pr_denied = call_op(
            &PUT_TABLE_REF_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            Method::PUT,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/refs/release_v1".to_string(),
            (denied_ak, denied_sk),
            vec![k_put_ref],
            Some(put_ref_body.clone()),
        )
        .await
        .expect_err("PutTableRefHandler must enforce authz before replay");
        assert_eq!(pr_denied.code(), &S3ErrorCode::AccessDenied);

        // Header-vs-body key mismatch on PutTableRefHandler -> 400 BadRequestException.
        let pr_bad_key = call_op(
            &PUT_TABLE_REF_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            Method::PUT,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/refs/release_v1".to_string(),
            (admin_ak, admin_sk),
            vec!["550e8400-e29b-41d4-a716-000000000199"],
            Some(serde_json::json!({
                "idempotency-key": "550e8400-e29b-41d4-a716-999999999999",
                "snapshot-id": 10,
                "type": "tag"
            })),
        )
        .await
        .expect_err("PutTableRefHandler header vs body idempotency-key mismatch must return 400");
        assert_eq!(pr_bad_key.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()));

        // Retry PutTableRefHandler with `expected-snapshot-id: null` (and matching body `idempotency-key`) replays 200 OK without 409 or extra commit.
        let pr2 = call_op(
            &PUT_TABLE_REF_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            Method::PUT,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/refs/release_v1".to_string(),
            (admin_ak, admin_sk),
            vec![k_put_ref],
            Some(serde_json::json!({
                "idempotency-key": k_put_ref,
                "snapshot-id": 10,
                "type": "tag",
                "expected-snapshot-id": null
            })),
        )
        .await
        .expect("PutTableRefHandler replay must return cached 200 OK instead of 409");
        let (prs2, _, prb2) = response_parts(pr2).await;
        assert_eq!(prs2, StatusCode::OK);
        assert_eq!(prj1, serde_json::from_slice::<serde_json::Value>(&prb2).unwrap());
        assert_eq!(
            configured
                .load_table("warehouse", "analytics", "orders")
                .await
                .unwrap()
                .unwrap()
                .generation,
            gen_after_put_ref,
            "PutTableRefHandler replay must not execute a second commit"
        );

        // Cross-principal privilege isolation on PutTableRefHandler:
        // `catalog_only_ak` holds catalog `admin:*` (so control-plane `CommitTableAction` passes) but is denied
        // S3 object `GetObject`/`PutObject` (checked inside `mutate` via `TableCommitObjectBackend::for_request`).
        // Sending the identical request + `Idempotency-Key` `k_put_ref` MUST NOT replay `admin_ak`'s 200 OK receipt!
        let pr_catalog_only = call_op(
            &PUT_TABLE_REF_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            Method::PUT,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/refs/release_v1".to_string(),
            (catalog_only_ak, catalog_only_sk),
            vec![k_put_ref],
            Some(put_ref_body.clone()),
        )
        .await
        .expect_err(
            "principal without S3 object permissions must fail with 403 instead of replaying another principal's receipt",
        );
        assert_eq!(pr_catalog_only.code(), &S3ErrorCode::AccessDenied);

        let pr_admin_after_denied = call_op(
            &PUT_TABLE_REF_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            Method::PUT,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/refs/release_v1".to_string(),
            (admin_ak, admin_sk),
            vec![k_put_ref],
            Some(put_ref_body.clone()),
        )
        .await
        .expect("original principal retrying k_put_ref after another principal's 403 must still replay 200 OK");
        assert_eq!(pr_admin_after_denied.into_parts().0, StatusCode::OK);

        // Reusing PutTableRefHandler key on different ref target or payload -> 422 UnprocessableEntityException.
        let pr_mismatch = call_op(
            &PUT_TABLE_REF_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            Method::PUT,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/refs/other_tag".to_string(),
            (admin_ak, admin_sk),
            vec![k_put_ref],
            Some(put_ref_body),
        )
        .await
        .expect_err("reusing PutTableRefHandler key for a different ref target must return 422");
        assert_eq!(pr_mismatch.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_UNPROCESSABLE_ENTITY.into()));

        // Sub-resource 2: DeleteTableRefHandler (`DELETE .../refs/{ref}` -> 200 OK RestCommitTableResponse).
        let k_del_ref = "550e8400-e29b-41d4-a716-000000000102";
        let del_ref_body = serde_json::json!({ "expected-snapshot-id": 10 });
        let dr1 = call_op(
            &DELETE_TABLE_REF_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            Method::DELETE,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/refs/release_v1".to_string(),
            (admin_ak, admin_sk),
            vec![k_del_ref],
            Some(del_ref_body.clone()),
        )
        .await
        .expect("DeleteTableRefHandler attempt 1");
        let (drs1, _, drb1) = response_parts(dr1).await;
        assert_eq!(drs1, StatusCode::OK);
        let drj1: serde_json::Value = serde_json::from_slice(&drb1).unwrap();
        assert!(drj1["metadata"]["refs"].get("release_v1").is_none());
        let gen_after_del_ref = configured
            .load_table("warehouse", "analytics", "orders")
            .await
            .unwrap()
            .unwrap()
            .generation;
        assert_eq!(gen_after_del_ref, gen_after_put_ref + 1);

        let dr_denied = call_op(
            &DELETE_TABLE_REF_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            Method::DELETE,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/refs/release_v1".to_string(),
            (denied_ak, denied_sk),
            vec![k_del_ref],
            Some(del_ref_body.clone()),
        )
        .await
        .expect_err("DeleteTableRefHandler must enforce authz before replay");
        assert_eq!(dr_denied.code(), &S3ErrorCode::AccessDenied);

        let dr2 = call_op(
            &DELETE_TABLE_REF_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            Method::DELETE,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/refs/release_v1".to_string(),
            (admin_ak, admin_sk),
            vec![k_del_ref],
            Some(del_ref_body),
        )
        .await
        .expect("DeleteTableRefHandler retry with expected-snapshot-id must replay 200 OK instead of 409");
        let (drs2, _, drb2) = response_parts(dr2).await;
        assert_eq!(drs2, StatusCode::OK);
        assert_eq!(drj1, serde_json::from_slice::<serde_json::Value>(&drb2).unwrap());
        assert_eq!(
            configured
                .load_table("warehouse", "analytics", "orders")
                .await
                .unwrap()
                .unwrap()
                .generation,
            gen_after_del_ref,
            "DeleteTableRefHandler replay must not execute a second commit"
        );

        // Optional-body equivalence on DeleteTableRefHandler: body `{"idempotency-key": K}` vs empty body `None` vs `{}` all replay 200 OK,
        // while reusing K with `{"expected-snapshot-id": 10}` returns 422.
        call_op(
            &PUT_TABLE_REF_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            Method::PUT,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/refs/feature_opt".to_string(),
            (admin_ak, admin_sk),
            vec![],
            Some(serde_json::json!({ "snapshot-id": 10, "type": "branch" })),
        )
        .await
        .expect("create feature_opt branch");
        let k_del_opt = "550e8400-e29b-41d4-a716-000000000103";
        let del_opt_resp_1 = call_op(
            &DELETE_TABLE_REF_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            Method::DELETE,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/refs/feature_opt".to_string(),
            (admin_ak, admin_sk),
            vec![k_del_opt],
            Some(serde_json::json!({ "idempotency-key": k_del_opt })),
        )
        .await
        .expect("DeleteTableRefHandler with body idempotency-key");
        let (_, _, del_opt_body_1) = response_parts(del_opt_resp_1).await;
        let gen_after_opt_del = configured
            .load_table("warehouse", "analytics", "orders")
            .await
            .unwrap()
            .unwrap()
            .generation;
        let del_opt_resp_2 = call_op(
            &DELETE_TABLE_REF_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            Method::DELETE,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/refs/feature_opt".to_string(),
            (admin_ak, admin_sk),
            vec![k_del_opt],
            None,
        )
        .await
        .expect("DeleteTableRefHandler empty-body retry replays 200 OK");
        let (_, _, del_opt_body_2) = response_parts(del_opt_resp_2).await;
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&del_opt_body_1).unwrap(),
            serde_json::from_slice::<serde_json::Value>(&del_opt_body_2).unwrap()
        );
        assert_eq!(
            configured
                .load_table("warehouse", "analytics", "orders")
                .await
                .unwrap()
                .unwrap()
                .generation,
            gen_after_opt_del
        );
        let del_opt_mismatch = call_op(
            &DELETE_TABLE_REF_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            Method::DELETE,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/refs/feature_opt".to_string(),
            (admin_ak, admin_sk),
            vec![k_del_opt],
            Some(serde_json::json!({ "expected-snapshot-id": 10 })),
        )
        .await
        .expect_err("DeleteTableRefHandler payload mismatch must return 422");
        assert_eq!(del_opt_mismatch.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_UNPROCESSABLE_ENTITY.into()));

        // Sub-resource 3: UpdateTableMetadataLocationHandler (`PUT .../metadata-location` -> 200 OK TableMetadataLocationResponse).
        let orders_pre_pointer = configured
            .load_table("warehouse", "analytics", "orders")
            .await
            .unwrap()
            .unwrap();
        let current_meta_obj = crate::table_catalog::TableCatalogObjectBackend::read_object(
            &ecstore_backend,
            "warehouse",
            &orders_pre_pointer.metadata_location,
        )
        .await
        .unwrap()
        .unwrap();
        let next_pointer_key = orders_pre_pointer
            .metadata_location
            .rsplit_once('/')
            .map(|(dir, _)| format!("{dir}/00099-pointer-update.metadata.json"))
            .unwrap();
        crate::table_catalog::TableCatalogObjectBackend::put_object(
            &ecstore_backend,
            "warehouse",
            &next_pointer_key,
            current_meta_obj.data,
            crate::table_catalog::TableCatalogPutPrecondition::Any,
        )
        .await
        .unwrap();
        let next_pointer_uri = table_metadata_location_for_client("warehouse", &next_pointer_key);
        let k_meta_loc = "550e8400-e29b-41d4-a716-000000000104";
        let meta_loc_body = serde_json::json!({
            "metadata-location": next_pointer_uri,
            "version-token": orders_pre_pointer.version_token
        });
        let ml1 = call_op(
            &UPDATE_TABLE_METADATA_LOCATION_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location",
            Method::PUT,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/metadata-location".to_string(),
            (admin_ak, admin_sk),
            vec![k_meta_loc],
            Some(meta_loc_body.clone()),
        )
        .await
        .expect("UpdateTableMetadataLocationHandler attempt 1");
        let (mls1, _, mlb1) = response_parts(ml1).await;
        assert_eq!(mls1, StatusCode::OK);
        let mlj1: serde_json::Value = serde_json::from_slice(&mlb1).unwrap();
        assert_eq!(mlj1["generation"], serde_json::Value::from(orders_pre_pointer.generation + 1));

        let ml_denied = call_op(
            &UPDATE_TABLE_METADATA_LOCATION_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location",
            Method::PUT,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/metadata-location".to_string(),
            (denied_ak, denied_sk),
            vec![k_meta_loc],
            Some(meta_loc_body.clone()),
        )
        .await
        .expect_err("UpdateTableMetadataLocationHandler must enforce authz before replay");
        assert_eq!(ml_denied.code(), &S3ErrorCode::AccessDenied);

        let ml_bad_key = call_op(
            &UPDATE_TABLE_METADATA_LOCATION_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location",
            Method::PUT,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/metadata-location".to_string(),
            (admin_ak, admin_sk),
            vec!["550e8400-e29b-41d4-a716-000000000198"],
            Some(serde_json::json!({
                "idempotency-key": "550e8400-e29b-41d4-a716-999999999999",
                "metadata-location": next_pointer_uri,
                "version-token": orders_pre_pointer.version_token
            })),
        )
        .await
        .expect_err("UpdateTableMetadataLocationHandler header vs body idempotency-key mismatch must return 400");
        assert_eq!(ml_bad_key.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_BAD_REQUEST.into()));

        // Retry UpdateTableMetadataLocationHandler with the now-stale `orders_pre_pointer.version_token` replays 200 OK instead of 409 CAS conflict!
        let ml2 = call_op(
            &UPDATE_TABLE_METADATA_LOCATION_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location",
            Method::PUT,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/metadata-location".to_string(),
            (admin_ak, admin_sk),
            vec![k_meta_loc],
            Some(meta_loc_body),
        )
        .await
        .expect("UpdateTableMetadataLocationHandler retry with stale version-token must replay cached 200 OK");
        let (mls2, _, mlb2) = response_parts(ml2).await;
        assert_eq!(mls2, StatusCode::OK);
        assert_eq!(mlj1, serde_json::from_slice::<serde_json::Value>(&mlb2).unwrap());
        assert_eq!(
            configured
                .load_table("warehouse", "analytics", "orders")
                .await
                .unwrap()
                .unwrap()
                .generation,
            orders_pre_pointer.generation + 1,
            "UpdateTableMetadataLocationHandler replay must not increment generation again"
        );

        let ml_mismatch = call_op(
            &UPDATE_TABLE_METADATA_LOCATION_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location",
            Method::PUT,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders/metadata-location".to_string(),
            (admin_ak, admin_sk),
            vec![k_meta_loc],
            Some(serde_json::json!({
                "metadata-location": next_pointer_uri,
                "version-token": "different-version-token"
            })),
        )
        .await
        .expect_err("UpdateTableMetadataLocationHandler payload mismatch must return 422");
        assert_eq!(ml_mismatch.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_UNPROCESSABLE_ENTITY.into()));

        // Endpoint 8: RenameTable -> 204 + replay 204 (instead of 404 NoSuchTableException).
        let k_rename = "550e8400-e29b-41d4-a716-000000000008";
        let rename_body = serde_json::json!({
            "source": { "namespace": ["analytics"], "name": "orders" },
            "destination": { "namespace": ["analytics"], "name": "orders_renamed" }
        });
        for _ in 0..2 {
            let rn = call_op(
                &RENAME_TABLE_HANDLER,
                "/iceberg/v1/{warehouse}/tables/rename",
                Method::POST,
                "/iceberg/v1/warehouse/tables/rename".to_string(),
                (admin_ak, admin_sk),
                vec![k_rename],
                Some(rename_body.clone()),
            )
            .await
            .expect("RenameTable attempt and replay");
            assert_eq!(rn.into_parts().0, StatusCode::NO_CONTENT);
        }

        // Endpoint 5: RegisterTable -> drop orders_renamed (unkeyed), then RegisterTable using its metadata-location + replay 200.
        let renamed_entry = configured
            .load_table("warehouse", "analytics", "orders_renamed")
            .await
            .unwrap()
            .unwrap();
        let register_meta_loc = table_metadata_location_for_client("warehouse", &renamed_entry.metadata_location);
        call_op(
            &DROP_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
            Method::DELETE,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders_renamed".to_string(),
            (admin_ak, admin_sk),
            vec![],
            None,
        )
        .await
        .expect("unkeyed drop before register");

        let k_register = "550e8400-e29b-41d4-a716-000000000005";
        let reg_body = serde_json::json!({
            "name": "orders",
            "metadata-location": register_meta_loc
        });
        let rg1 = call_op(
            &REGISTER_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/register",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/register".to_string(),
            (admin_ak, admin_sk),
            vec![k_register],
            Some(reg_body.clone()),
        )
        .await
        .expect("RegisterTable attempt 1");
        let (_, _, rgb1) = response_parts(rg1).await;

        // Cross-principal privilege isolation on RegisterTableHandler:
        // `catalog_only_ak` holds `admin:RegisterTable` on the namespace, so control-plane authorization succeeds,
        // while `TableCommitObjectBackend::for_request` denies reading `metadata-location` in S3 (`403 AccessDenied`).
        let rg_catalog_only = call_op(
            &REGISTER_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/register",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/register".to_string(),
            (catalog_only_ak, catalog_only_sk),
            vec![k_register],
            Some(reg_body.clone()),
        )
        .await
        .expect_err("RegisterTable with another principal's Idempotency-Key must enforce caller S3 permissions (403)");
        assert_eq!(rg_catalog_only.code(), &S3ErrorCode::AccessDenied);

        let rg2 = call_op(
            &REGISTER_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/register",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/register".to_string(),
            (admin_ak, admin_sk),
            vec![k_register],
            Some(reg_body),
        )
        .await
        .expect("RegisterTable replay 200");
        let (_, _, rgb2) = response_parts(rg2).await;
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&rgb1).unwrap(),
            serde_json::from_slice::<serde_json::Value>(&rgb2).unwrap()
        );

        // Endpoint 7: DropTable -> 204 + replay 204, query mismatch (`?purgeRequested=true`) -> 422, fresh `?purgeRequested=true` -> 204 + replay 204.
        let k_drop_tbl = "550e8400-e29b-41d4-a716-000000000007";
        for _ in 0..2 {
            let dt = call_op(
                &DROP_TABLE_HANDLER,
                "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
                Method::DELETE,
                "/iceberg/v1/warehouse/namespaces/analytics/tables/orders".to_string(),
                (admin_ak, admin_sk),
                vec![k_drop_tbl],
                None,
            )
            .await
            .expect("DropTable attempt and replay");
            assert_eq!(dt.into_parts().0, StatusCode::NO_CONTENT);
        }
        let purge_mismatch = call_op(
            &DROP_TABLE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
            Method::DELETE,
            "/iceberg/v1/warehouse/namespaces/analytics/tables/orders?purgeRequested=true".to_string(),
            (admin_ak, admin_sk),
            vec![k_drop_tbl],
            None,
        )
        .await
        .expect_err("reusing DropTable key with different purgeRequested query must return 422");
        assert_eq!(purge_mismatch.code(), &S3ErrorCode::Custom(ICEBERG_ERROR_UNPROCESSABLE_ENTITY.into()));

        let staged = configured.load_table("warehouse", "analytics", "staged_ctas").await.unwrap().unwrap();
        let staged_metadata = crate::table_catalog::TableCatalogObjectBackend::read_object(
            &ecstore_backend,
            "warehouse",
            &staged.metadata_location,
        )
        .await
        .unwrap()
        .unwrap();
        temp_env::async_with_vars(
            [(crate::table_catalog::ENV_TABLE_CATALOG_PUBLICATION_FENCE_FLEET_CONFIRMED, Some("false"))],
            async {
                for _ in 0..2 {
                    let unsupported = call_op(
                        &DROP_TABLE_HANDLER,
                        "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
                        Method::DELETE,
                        "/iceberg/v1/warehouse/namespaces/analytics/tables/staged_ctas?purgeRequested=true".to_string(),
                        (admin_ak, admin_sk),
                        vec!["550e8400-e29b-41d4-a716-000000000405"],
                        None,
                    )
                    .await
                    .expect_err("purge without fleet fencing must fail on the first call and replay");
                    assert_eq!(unsupported.status_code(), Some(StatusCode::NOT_ACCEPTABLE));
                    assert_eq!(unsupported.code(), &S3ErrorCode::Custom("UnsupportedOperationException".into()));
                }
            },
        )
        .await;
        let retained = configured.load_table("warehouse", "analytics", "staged_ctas").await.unwrap().unwrap();
        assert_eq!(retained.metadata_location, staged.metadata_location);
        let retained_metadata = crate::table_catalog::TableCatalogObjectBackend::read_object(
            &ecstore_backend,
            "warehouse",
            &retained.metadata_location,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(retained_metadata.data, staged_metadata.data);

        let k_purge = "550e8400-e29b-41d4-a716-000000000406";
        for _ in 0..2 {
            let purged = call_op(
                &DROP_TABLE_HANDLER,
                "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
                Method::DELETE,
                "/iceberg/v1/warehouse/namespaces/analytics/tables/staged_ctas?purgeRequested=true".to_string(),
                (admin_ak, admin_sk),
                vec![k_purge],
                None,
            )
            .await
            .expect("purgeRequested=true succeeds and replays");
            assert_eq!(purged.into_parts().0, StatusCode::NO_CONTENT);
        }

        // Endpoints 9, 10, 11: CreateView (200), ReplaceView (200), DropView (204).
        let k_view_create = "550e8400-e29b-41d4-a716-000000000009";
        let create_view_body = serde_json::json!({
            "name": "v_events",
            "schema": {
                "type": "struct",
                "schema-id": 0,
                "fields": [{ "id": 1, "name": "id", "required": true, "type": "long" }]
            },
            "view-version": {
                "version-id": 1,
                "timestamp-ms": 1000,
                "schema-id": 0,
                "summary": {},
                "default-namespace": ["analytics"],
                "representations": [{ "type": "sql", "sql": "SELECT 1 AS id", "dialect": "duckdb" }]
            }
        });
        let cv1 = call_op(
            &CREATE_VIEW_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/views",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/views".to_string(),
            (admin_ak, admin_sk),
            vec![k_view_create],
            Some(create_view_body.clone()),
        )
        .await
        .expect("CreateView attempt 1");
        let (_, _, cvb1) = response_parts(cv1).await;
        let cv2 = call_op(
            &CREATE_VIEW_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/views",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/views".to_string(),
            (admin_ak, admin_sk),
            vec![k_view_create],
            Some(create_view_body),
        )
        .await
        .expect("CreateView replay 200");
        let (_, _, cvb2) = response_parts(cv2).await;
        let cvj1: serde_json::Value = serde_json::from_slice(&cvb1).unwrap();
        assert_eq!(cvj1, serde_json::from_slice::<serde_json::Value>(&cvb2).unwrap());

        let k_view_replace = "550e8400-e29b-41d4-a716-000000000010";
        let replace_view_body = serde_json::json!({
            "requirements": [{ "type": "assert-view-uuid", "uuid": cvj1["metadata"]["view-uuid"] }],
            "updates": [{ "action": "set-properties", "updates": { "comment": "updated" } }]
        });
        let rv1 = call_op(
            &REPLACE_VIEW_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/views/{view}",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/views/v_events".to_string(),
            (admin_ak, admin_sk),
            vec![k_view_replace],
            Some(replace_view_body.clone()),
        )
        .await
        .expect("ReplaceView attempt 1");
        let (_, _, rvb1) = response_parts(rv1).await;
        let rv2 = call_op(
            &REPLACE_VIEW_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/views/{view}",
            Method::POST,
            "/iceberg/v1/warehouse/namespaces/analytics/views/v_events".to_string(),
            (admin_ak, admin_sk),
            vec![k_view_replace],
            Some(replace_view_body),
        )
        .await
        .expect("ReplaceView replay 200");
        let (_, _, rvb2) = response_parts(rv2).await;
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&rvb1).unwrap(),
            serde_json::from_slice::<serde_json::Value>(&rvb2).unwrap()
        );

        let k_view_drop = "550e8400-e29b-41d4-a716-000000000011";
        for _ in 0..2 {
            let dv = call_op(
                &DROP_VIEW_HANDLER,
                "/iceberg/v1/{warehouse}/namespaces/{namespace}/views/{view}",
                Method::DELETE,
                "/iceberg/v1/warehouse/namespaces/analytics/views/v_events".to_string(),
                (admin_ak, admin_sk),
                vec![k_view_drop],
                None,
            )
            .await
            .expect("DropView attempt and replay");
            assert_eq!(dv.into_parts().0, StatusCode::NO_CONTENT);
        }

        // Endpoint 2: DropNamespace -> 204 + replay 204 (instead of 404 NoSuchNamespaceException).
        let k_ns_drop = "550e8400-e29b-41d4-a716-000000000002";
        for _ in 0..2 {
            let dn = call_op(
                &DROP_NAMESPACE_HANDLER,
                "/iceberg/v1/{warehouse}/namespaces/{namespace}",
                Method::DELETE,
                "/iceberg/v1/warehouse/namespaces/analytics".to_string(),
                (admin_ak, admin_sk),
                vec![k_ns_drop],
                None,
            )
            .await
            .expect("DropNamespace attempt and replay");
            assert_eq!(dn.into_parts().0, StatusCode::NO_CONTENT);
        }

        // Real multi-pool ecstore reaper check: active receipts are preserved at current time,
        // and once expired, reaping `"warehouse"` removes its receipts under distributed NsLocks
        // without touching `"warehouse-two"`.
        let now_ts = time::OffsetDateTime::now_utc().unix_timestamp();
        assert_eq!(
            configured
                .reap_expired_rest_idempotency_receipts("warehouse", now_ts, 64)
                .await
                .expect("active receipts on real ecstore must not be reaped"),
            0
        );
        let future_ts = now_ts + crate::table_catalog::ICEBERG_REST_IDEMPOTENCY_KEY_LIFETIME_SECONDS + 60;
        let reaped_warehouse = configured
            .reap_expired_rest_idempotency_receipts("warehouse", future_ts, 64)
            .await
            .expect("expired receipts on real ecstore must be reaped cleanly");
        assert!(
            reaped_warehouse >= 10,
            "expected all expired warehouse receipts to be reaped, got {reaped_warehouse}"
        );
        assert_eq!(
            configured
                .reap_expired_rest_idempotency_receipts("warehouse", future_ts, 64)
                .await
                .expect("second reap pass on real ecstore must find zero remaining receipts"),
            0
        );

        // End-to-end DisableTableBucketHandler post-unlock purge on real multi-pool ecstore:
        // Drop `finance` in `warehouse-two` with a keyed request (leaving active receipts in `warehouse-two`),
        // invoke `DisableTableBucketHandler`, and verify all `warehouse-two` receipts are purged without deadlock.
        let wh_two_drop_ns = call_op(
            &DROP_NAMESPACE_HANDLER,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}",
            Method::DELETE,
            "/iceberg/v1/warehouse-two/namespaces/finance".to_string(),
            (admin_ak, admin_sk),
            vec![k_ns_drop],
            None,
        )
        .await
        .expect("drop finance namespace in warehouse-two");
        assert_eq!(wh_two_drop_ns.into_parts().0, StatusCode::NO_CONTENT);
        let paths = crate::table_catalog::TableCatalogObjectPaths::default();
        assert!(
            !crate::table_catalog::TableCatalogObjectBackend::list_objects(
                &ecstore_backend,
                crate::admin::storage_api::RUSTFS_META_BUCKET,
                &paths.rest_idempotency_bucket_prefix("warehouse-two"),
            )
            .await
            .unwrap()
            .is_empty(),
            "warehouse-two should have persisted receipts prior to DisableTableBucketHandler"
        );
        let disable_req = table_catalog_request_builder(
            context.clone(),
            Some((admin_ak, admin_sk)),
            Method::DELETE,
            "/iceberg/v1/buckets/warehouse-two",
        )
        .build();
        let disable_resp = call_disable_table_bucket_handler(disable_req)
            .await
            .expect("DisableTableBucketHandler on empty warehouse-two");
        assert_eq!(disable_resp.into_parts().0, StatusCode::OK);
        assert!(
            crate::table_catalog::TableCatalogObjectBackend::list_objects(
                &ecstore_backend,
                crate::admin::storage_api::RUSTFS_META_BUCKET,
                &paths.rest_idempotency_bucket_prefix("warehouse-two"),
            )
            .await
            .unwrap()
            .is_empty(),
            "DisableTableBucketHandler must purge warehouse-two REST idempotency receipts after releasing disablement locks"
        );
    })
    .await;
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
