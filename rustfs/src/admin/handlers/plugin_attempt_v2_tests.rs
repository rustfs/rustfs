// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0
//! Real handler, persisted IAM and four-disk storage; this is not a signed HTTP/S3 end-to-end test.
use super::*;
use crate::admin::handlers::plugin_delegation::Create as CreateDelegation;
use crate::admin::{
    runtime_sources::{AppContext, IamInterface, KmsInterface, ServerContextSlot},
    storage_api::{
        ECStore,
        contract::bucket::{BucketOperations as _, MakeBucketOptions},
        contract::object::ObjectIO as _,
    },
};
use crate::storage::storage_api::{StorageObjectOptions, StoragePutObjReader};
use rustfs_iam::{
    store::{
        MappedPolicy, Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    },
    sys::IamSys,
};
use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
use serde_json::{Value, json};
use std::sync::Arc;

const PARENT: &str = "cross-parent";
const BROKER: &str = "cross-broker";
const SECRET: &str = "cross-bucket-test-secret";
const ROOT: &str = "cross-root";
const ROOT_SECRET: &str = "cross-bucket-root-test-secret";

struct RequestIam(Arc<IamSys<ObjectStore>>);
impl IamInterface for RequestIam {
    fn handle(&self) -> Arc<IamSys<ObjectStore>> {
        self.0.clone()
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
struct Fixture {
    _root: tempfile::TempDir,
    store: Arc<ECStore>,
    iam: Arc<IamSys<ObjectStore>>,
    context: Arc<AppContext>,
    input_version: String,
}
impl Fixture {
    async fn new() -> Self {
        let root = tempfile::tempdir().expect("cross-bucket storage root");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(root.path())
            .disk_count(4)
            .build()
            .await;
        assert_eq!(env.disk_paths.len(), 4);
        let store = env.ecstore;
        for bucket in ["photos", "artifacts", "third"] {
            store
                .make_bucket(
                    bucket,
                    &MakeBucketOptions {
                        versioning_enabled: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("real versioned bucket");
        }
        let object = store
            .put_object(
                "photos",
                "input/photo.png",
                &mut StoragePutObjReader::from_vec(vec![0xA5; 273]),
                &StorageObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("real input version");
        let input_version = object.version_id.expect("exact input version").to_string();
        ObjectStore::new(store.clone())
            .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("persistent IAM format");
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.expect("real IAM");
        let context = Arc::new(AppContext::new(store.clone(), Arc::new(RequestIam(iam.clone())), Arc::new(RequestKms)));
        assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: ROOT.into(),
            secret_key: ROOT_SECRET.into(),
            status: "on".into(),
            ..Default::default()
        }));
        let fixture = Self {
            _root: root,
            store,
            iam,
            context,
            input_version,
        };
        fixture.user(PARENT, Self::parent_policy(true, false)).await;
        fixture
            .user(
                BROKER,
                json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Action":"admin:IssuePluginAttempt"}]}),
            )
            .await;
        fixture
    }
    fn parent_policy(output: bool, deny: bool) -> Value {
        let mut resources = vec!["arn:aws:s3:::photos/output/*", "arn:aws:s3:::third/output/*"];
        if output {
            resources.push("arn:aws:s3:::artifacts/output/*");
        }
        let mut statements = vec![
            json!({"Effect":"Allow","Action":"s3:GetObjectVersion","Resource":"arn:aws:s3:::photos/input/*"}),
            json!({"Effect":"Allow","Action":"s3:PutObject","Resource":resources}),
        ];
        if deny {
            statements.push(json!({"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::artifacts/*"}));
        }
        json!({"Version":"2012-10-17","Statement":statements})
    }
    async fn policy(&self, name: &str, value: Value) {
        let policy = Policy::parse_config(&serde_json::to_vec(&value).expect("policy JSON")).expect("real IAM policy");
        self.iam.set_policy(name, policy).await.expect("persist policy");
    }
    async fn user(&self, name: &str, policy: Value) {
        self.iam
            .create_user(
                name,
                &AddOrUpdateUserReq {
                    secret_key: SECRET.into(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create real user");
        self.policy(name, policy).await;
        self.iam
            .policy_db_set(name, UserType::Reg, false, name)
            .await
            .expect("attach actual IAM policy");
    }
    fn request_as(&self, access_key: &str, secret: Option<&str>, body: rustfs_s3_types::Body) -> AdminRequest {
        let slot = ServerContextSlot::new();
        assert!(slot.install(self.context.clone()));
        let mut extensions = http::Extensions::new();
        extensions.insert(slot);
        let request = crate::admin::operation::test_support::TestRequest::new(Method::POST, "/")
            .extensions(extensions)
            .body(body);
        match secret {
            Some(secret) => request.credentials(access_key, secret, None),
            None => request.credentials_without_secret(access_key, None),
        }
        .build()
    }
    fn v5(&self, method: Method, path: &str, user: &str, body: Option<&Value>) -> AdminRequest {
        let slot = ServerContextSlot::new();
        assert!(slot.install(self.context.clone()));
        let mut extensions = http::Extensions::new();
        extensions.insert(slot);
        let request = crate::admin::operation::test_support::TestRequest::new(method, path)
            .extensions(extensions)
            .credentials(user, SECRET, None);
        let mut req = match body {
            Some(value) => request
                .header("content-type", "application/json")
                .body(serde_json::to_vec(value).expect("JSON request")),
            None => request,
        }
        .build();
        req.install_req_info(crate::storage::req_info::ReqInfo {
            cred: Some(rustfs_credentials::Credentials {
                access_key: user.to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        });
        req
    }
    fn request(&self, body: &Value) -> AdminRequest {
        self.request_as(BROKER, Some(SECRET), serde_json::to_vec(body).expect("attempt JSON").into())
    }
    async fn issue(&self, record: &Delegation, body: &Value) -> S3Result<AdminResponse> {
        let mut router = matchit::Router::new();
        router.insert("/{id}", ()).expect("parameter route");
        let path = format!("/{}", record.id);
        Issue::Compatible
            .call(self.request(body), router.at(&path).expect("actual delegation ID").params)
            .await
    }
    async fn allowed(
        &self,
        credential: &rustfs_credentials::Credentials,
        action: S3Action,
        bucket: &str,
        object: &str,
        version: Option<&str>,
    ) -> bool {
        let conditions = version
            .map(|v| HashMap::from([("versionid".into(), vec![v.into()])]))
            .unwrap_or_default();
        self.iam
            .is_allowed(&Args {
                account: &credential.access_key,
                groups: &credential.groups,
                action: Action::S3Action(action),
                bucket,
                object,
                conditions: &conditions,
                claims: credential.claims_or_empty(),
                is_owner: false,
                deny_only: false,
            })
            .await
    }
}

async fn v5_value(response: AdminResponse) -> Value {
    let (status, headers, mut body) = response.into_parts();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[http::header::CACHE_CONTROL], "no-store");
    serde_json::from_slice(&body.store_all_limited(1 << 16).await.expect("bounded response")).expect("response JSON")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn plugin_delegations_v5_preserve_owner_revision_and_broker_separation() {
    use crate::admin::handlers::plugin_delegations_v5::PluginDelegationV5Handler::{Create, Get, Revoke};

    temp_env::async_with_vars(
        [
            ("RUSTFS_PLUGIN_BROKERS", Some(r#"{"cross-broker":"runner"}"#)),
            ("RUSTFS_SKIP_BACKGROUND_TASK", Some("1")),
        ],
        async {
            let fixture = Fixture::new().await;
            let mut policy = Fixture::parent_policy(true, false);
            policy["Statement"].as_array_mut().expect("statement array").push(json!({
            "Effect":"Allow", "Action":["admin:CreatePluginDelegation","admin:GetPluginDelegation","admin:RevokePluginDelegation"]
        }));
            fixture.policy(PARENT, policy.clone()).await;
            fixture.user("other-owner", policy).await;
            let expires = timestamp(i64::try_from(now().expect("clock")).expect("time") + 3600).expect("timestamp");
            let body = json!({"restrictions":{"deployment":"runner","bucket":"photos","inputPrefix":"input/",
            "outputBucket":"artifacts","outputPrefix":"output/","expireTime":expires}});
            let create = format!("/rustfs/admin/v5/pluginDelegations?requestId={}", uuid::Uuid::new_v4());
            let registering = || fixture.v5(Method::POST, &create, PARENT, Some(&body));
            let record = v5_value(Create.call(registering(), Params::new()).await.expect("create")).await;
            assert_eq!(record["owner"], format!("users/{PARENT}"));
            assert_eq!(record["restrictions"], body["restrictions"]);
            assert_eq!(
                record,
                v5_value(Create.call(registering(), Params::new()).await.expect("same receipt")).await
            );
            let path = format!("/rustfs/admin/v5/{}", record["name"].as_str().expect("resource name"));
            let read = || fixture.v5(Method::GET, &path, PARENT, None);
            assert_eq!(record, v5_value(Get.call(read(), Params::new()).await.expect("read")).await);
            for request in [
                fixture.v5(Method::GET, &path, "other-owner", None),
                fixture.v5(Method::GET, &path, PARENT, Some(&json!({}))),
                fixture.v5(Method::GET, &format!("{path}?view=FULL"), PARENT, None),
            ] {
                assert!(Get.call(request, Params::new()).await.is_err());
            }
            let run = uuid::Uuid::new_v4();
            let attempt = uuid::Uuid::new_v4();
            let prefix = format!("output/74656e616e74/{run}/{attempt}/");
            let issue_path = format!("{path}:issueAttempt");
            let input = json!({"tenant":"tenant","runId":run,"attemptId":attempt,"revision":record["revision"],
            "deployment":"runner","input":{"bucket":"photos","object":"input/photo.png","versionId":fixture.input_version},
            "outputBucket":"artifacts","outputPrefix":prefix,"ttl":"60s"});
            let issue = || fixture.v5(Method::POST, &issue_path, BROKER, Some(&input));
            assert!(
                Issue::V5
                    .call(fixture.v5(Method::POST, &issue_path, PARENT, Some(&input)), Params::new())
                    .await
                    .is_err()
            );
            let mut wrong = input.clone();
            wrong["input"]["versionId"] = json!("null");
            assert!(
                Issue::V5
                    .call(fixture.v5(Method::POST, &issue_path, BROKER, Some(&wrong)), Params::new())
                    .await
                    .is_err()
            );
            let issued = v5_value(Issue::V5.call(issue(), Params::new()).await.expect("broker grant")).await;
            assert_eq!(issued["delegation"], record["name"]);
            assert_eq!(issued["revision"], record["revision"]);
            assert!(issued["owner"].is_null() && issued["secretAccessKey"].as_str().is_some_and(|s| !s.is_empty()));
            let (credential, root) = check_admin_key_valid_with_context(
                issued["sessionToken"].as_str().expect("token"),
                issued["accessKeyId"].as_str().expect("access key"),
                Some(fixture.context.as_ref()),
            )
            .await
            .expect("stored temporary identity");
            assert!(!root && credential.is_temp());
            let can_read = || {
                fixture.allowed(
                    &credential,
                    S3Action::GetObjectVersionAction,
                    "photos",
                    "input/photo.png",
                    Some(&fixture.input_version),
                )
            };
            assert!(can_read().await);
            let revoke = format!("{path}:revoke");
            let revocation = json!({"revision":record["revision"],"requestId":uuid::Uuid::new_v4()});
            for request in [
                fixture.v5(Method::POST, &revoke, "other-owner", Some(&revocation)),
                fixture.v5(Method::POST, &revoke, PARENT, Some(&json!({"revision":"0".repeat(32)}))),
            ] {
                assert!(Revoke.call(request, Params::new()).await.is_err());
            }
            assert!(can_read().await);
            for _ in 0..2 {
                let request = fixture.v5(Method::POST, &revoke, PARENT, Some(&revocation));
                assert_eq!(
                    v5_value(Revoke.call(request, Params::new()).await.expect("idempotent revoke")).await,
                    json!({})
                );
            }
            assert!(!can_read().await);
            assert!(Get.call(read(), Params::new()).await.is_err());
            assert!(Issue::V5.call(issue(), Params::new()).await.is_err());
            assert!(Create.call(registering(), Params::new()).await.is_err());
        },
    )
    .await;
}

fn registration_body() -> Vec<u8> {
    serde_json::to_vec(&json!({"deployment":"runner","bucket":"photos","input_prefix":"input/",
        "output_prefix":"output/","expires_at_unix_seconds":now().expect("clock")+3600}))
    .expect("registration JSON")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn delegation_registration_authenticates_actual_signing_secret_before_snapshot() {
    temp_env::async_with_vars([("RUSTFS_SKIP_BACKGROUND_TASK", Some("1"))], async {
        let fixture = Fixture::new().await;
        fixture
            .policy(
                PARENT,
                json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Action":"admin:CreatePluginDelegation"}]}),
            )
            .await;
        let response = CreateDelegation
            .call(fixture.request_as(PARENT, Some(SECRET), registration_body().into()), Params::new())
            .await
            .expect("current signing owner can register");
        let (status, _, mut body) = response.into_parts();
        assert_eq!(status, StatusCode::OK);
        let record: Delegation =
            serde_json::from_slice(&body.store_all_limited(16384).await.expect("response body")).expect("delegation");
        assert!(
            fixture
                .iam
                .read_active_plugin_delegation_for_broker(&record.id, now().expect("clock"))
                .await
                .is_ok()
        );

        for secret in [None, Some("unrelated-fixture-signing-secret")] {
            assert!(
                CreateDelegation
                    .call(fixture.request_as(PARENT, secret, registration_body().into()), Params::new())
                    .await
                    .is_err(),
                "name authorization must not substitute for the request's signing secret"
            );
        }

        let mut replacement = fixture.iam.get_user(PARENT).await.expect("cached owner");
        replacement.credentials.secret_key = "replacement-fixture-signing-secret".into();
        ObjectStore::new(fixture.store.clone())
            .save_user_identity(PARENT, UserType::Reg, replacement, None)
            .await
            .expect("persist reset on another node without refreshing this cache");
        assert_eq!(
            fixture
                .iam
                .get_user(PARENT)
                .await
                .expect("stale peer owner")
                .credentials
                .secret_key,
            SECRET
        );
        let rejected = CreateDelegation
            .call(fixture.request_as(PARENT, Some(SECRET), registration_body().into()), Params::new())
            .await
            .expect_err("stale signing secret must not adopt the reset owner's epoch");
        assert_eq!(rejected.code(), &S3ErrorCode::NoSuchKey);
    })
    .await;
}

#[test]
#[serial_test::serial]
fn delegation_registration_keeps_request_snapshot_across_body_processing() {
    rustfs_test_utils::run_cascade_test(check_delegation_request_snapshot);
}

async fn check_delegation_request_snapshot() {
    temp_env::async_with_vars([("RUSTFS_SKIP_BACKGROUND_TASK", Some("1"))], async {
        let fixture = Fixture::new().await;
        fixture
            .policy(
                PARENT,
                json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Action":"admin:CreatePluginDelegation"}]}),
            )
            .await;
        let original = fixture.iam.get_user(PARENT).await.expect("owner");
        let store = ObjectStore::new(fixture.store.clone());
        for edit in ["rotate", "recreate-same-secret", "rotate-restore"] {
            store
                .save_user_identity(PARENT, UserType::Reg, original.clone(), None)
                .await
                .expect("reset fixture owner");
            let started = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let stream = futures_util::stream::once({
                let started = started.clone();
                let release = release.clone();
                async move {
                    started.notify_one();
                    release.notified().await;
                    Ok::<_, std::io::Error>(bytes::Bytes::from(registration_body()))
                }
            });
            let registering = CreateDelegation.call(
                fixture.request_as(PARENT, Some(SECRET), rustfs_s3_types::Body::from_stream(stream)),
                Params::new(),
            );
            let editing = async {
                started.notified().await;
                let mut next = original.clone();
                if edit == "recreate-same-secret" {
                    // A real deletion also removes the old owner's policy binding.
                    store.delete_shared_user(PARENT, None).await.expect("delete original owner");
                } else {
                    next.credentials.secret_key = "replacement-body-fixture-secret".into();
                }
                store
                    .save_user_identity(PARENT, UserType::Reg, next, None)
                    .await
                    .expect("edit after request authentication");
                if edit == "recreate-same-secret" {
                    store
                        .save_mapped_policy(PARENT, UserType::Reg, false, MappedPolicy::new(PARENT), None)
                        .await
                        .expect("restore the same grant for the replacement owner");
                } else if edit == "rotate-restore" {
                    store
                        .save_user_identity(PARENT, UserType::Reg, original.clone(), None)
                        .await
                        .expect("restore the same secret with a new epoch");
                }
                release.notify_one();
            };
            let (registered, ()) = tokio::time::timeout(Duration::from_secs(30), async { tokio::join!(registering, editing) })
                .await
                .expect("bounded handler interleaving");
            let error = registered.expect_err("registration cannot adopt authority changed after the request snapshot");
            assert_eq!(error.code(), &S3ErrorCode::AccessDenied, "{edit}");
            if edit == "recreate-same-secret" {
                CreateDelegation
                    .call(fixture.request_as(PARENT, Some(SECRET), registration_body().into()), Params::new())
                    .await
                    .expect("a fresh request can register for the replacement owner");
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn delegation_v2_persists_and_vends_with_real_parent_intersection() {
    temp_env::async_with_vars(
        [
            ("RUSTFS_PLUGIN_BROKERS", Some(r#"{"cross-broker":"runner"}"#)),
            ("RUSTFS_SKIP_BACKGROUND_TASK", Some("1")),
        ],
        async {
            let fixture = Fixture::new().await;
            let now = now().expect("clock");
            let legacy = json!({"deployment":"runner","bucket":"photos","input_prefix":"input/",
            "output_prefix":"output/","expires_at_unix_seconds":now+3600});
            let owner = fixture
                .iam
                .prepare_plugin_delegation_owner(PARENT, SECRET)
                .await
                .expect("current v1 owner");
            let v1 = fixture
                .iam
                .create_plugin_delegation(owner, serde_json::from_value(legacy.clone()).expect("v1"), now)
                .await
                .expect("persist legacy delegation");
            assert_eq!(v1.version, 1);
            assert_eq!(serde_json::to_value(&v1.restrictions).expect("v1 wire"), legacy);
            let mut v2 = legacy;
            v2["version"] = json!(2);
            v2["output_bucket"] = json!("artifacts");
            let owner = fixture
                .iam
                .prepare_plugin_delegation_owner(PARENT, SECRET)
                .await
                .expect("current v2 owner");
            let record = fixture
                .iam
                .create_plugin_delegation(owner, serde_json::from_value(v2.clone()).expect("v2"), now)
                .await
                .expect("persist v2 delegation");
            assert_eq!(record.version, 2);
            let loaded = fixture
                .iam
                .read_active_plugin_delegation(PARENT, &record.id, now)
                .await
                .expect("strict stored v2");
            assert!(loaded == record, "same persisted v2 identity");
            assert_eq!(serde_json::to_value(&loaded.restrictions).expect("v2 wire"), v2);
            // The record envelope and restriction profile cannot disagree on a persisted read.
            let path = format!("config/iam/plugin-delegations/v1/{}/record.json", record.id);
            let mut corrupt = serde_json::to_value(&record).expect("record JSON");
            corrupt["version"] = json!(1);
            ObjectStore::new(fixture.store.clone())
                .save_iam_config(corrupt, &path)
                .await
                .expect("inject incompatible stored version");
            assert!(
                fixture
                    .iam
                    .read_active_plugin_delegation(PARENT, &record.id, now)
                    .await
                    .is_err(),
                "mixed v1/v2 stored profiles fail closed"
            );
            ObjectStore::new(fixture.store.clone())
                .save_iam_config(&record, &path)
                .await
                .expect("restore exact stored record");
            let run = uuid::Uuid::new_v4();
            let attempt = uuid::Uuid::new_v4();
            let prefix = format!("output/74656e616e74/{run}/{attempt}/");
            let body = json!({"tenant":"tenant","run_id":run,"attempt_id":attempt,"revision":record.revision,
            "deployment":"runner","input_bucket":"photos","input_key":"input/photo.png","input_version":fixture.input_version,
            "output_bucket":"artifacts","output_prefix":prefix,"ttl_seconds":60});
            let loaded_v1 = fixture
                .iam
                .read_active_plugin_delegation(PARENT, &v1.id, now)
                .await
                .expect("read legacy record");
            assert!(loaded_v1 == v1, "legacy persistent identity");
            let mut legacy_body = body.clone();
            legacy_body["revision"] = json!(v1.revision);
            legacy_body["output_bucket"] = json!("photos");
            let legacy_response = fixture.issue(&v1, &legacy_body).await.expect("legacy same-bucket issuance");
            assert_eq!(legacy_response.into_parts().0, StatusCode::OK);
            let mut wrong = body.clone();
            wrong["output_bucket"] = json!("third");
            match fixture.issue(&record, &wrong).await {
                Err(error) => assert_eq!(error.code(), &S3ErrorCode::AccessDenied),
                Ok(_) => panic!("A03_CROSS_BUCKET_OUTPUT_BOUND"),
            }
            let response = fixture.issue(&record, &body).await.expect("actual v2 issuance");
            let (status, headers, mut issued_body) = response.into_parts();
            assert_eq!(status, StatusCode::OK);
            assert_eq!(headers[http::header::CACHE_CONTROL], "no-store");
            let issued: Value =
                serde_json::from_slice(&issued_body.store_all_limited(1 << 20).await.expect("issued body")).expect("issued JSON");
            let (credential, root) = check_admin_key_valid_with_context(
                issued["session_token"].as_str().expect("token"),
                issued["access_key_id"].as_str().expect("access key"),
                Some(fixture.context.as_ref()),
            )
            .await
            .expect("persisted actual temporary identity");
            assert!(!root && credential.is_temp());
            let output = format!("{prefix}image.png");
            for (action, bucket, object, version, expected) in [
                (
                    S3Action::GetObjectVersionAction,
                    "photos",
                    "input/photo.png",
                    Some(fixture.input_version.as_str()),
                    true,
                ),
                (
                    S3Action::GetObjectVersionAction,
                    "photos",
                    "input/photo.png",
                    Some("wrong-version"),
                    false,
                ),
                (S3Action::GetObjectAction, "photos", "input/photo.png", None, false),
                (S3Action::PutObjectAction, "artifacts", output.as_str(), None, true),
                (S3Action::PutObjectAction, "photos", output.as_str(), None, false),
                (S3Action::PutObjectAction, "third", output.as_str(), None, false),
                (S3Action::PutObjectAction, "artifacts", "output/other/image.png", None, false),
            ] {
                assert_eq!(
                    fixture.allowed(&credential, action, bucket, object, version).await,
                    expected,
                    "A03_CROSS_BUCKET_PARENT_INTERSECTION: bucket={bucket} object={object}"
                );
            }
            fixture.policy(PARENT, Fixture::parent_policy(true, true)).await;
            assert!(
                !fixture
                    .allowed(&credential, S3Action::PutObjectAction, "artifacts", &output, None)
                    .await,
                "explicit parent Deny remains effective"
            );
            fixture.policy(PARENT, Fixture::parent_policy(false, false)).await;
            assert!(
                !fixture
                    .allowed(&credential, S3Action::PutObjectAction, "artifacts", &output, None)
                    .await,
                "removing parent output permission remains effective"
            );
            assert!(
                fixture
                    .allowed(
                        &credential,
                        S3Action::GetObjectVersionAction,
                        "photos",
                        "input/photo.png",
                        Some(&fixture.input_version)
                    )
                    .await
            );
            fixture
                .iam
                .revoke_plugin_delegation(PARENT, &record.id)
                .await
                .expect("revoke v2");
            assert!(fixture.issue(&record, &body).await.is_err(), "revoked v2 cannot issue again");
            assert!(
                !fixture
                    .allowed(
                        &credential,
                        S3Action::GetObjectVersionAction,
                        "photos",
                        "input/photo.png",
                        Some(&fixture.input_version)
                    )
                    .await,
                "revocation also stops an already issued attempt"
            );
        },
    )
    .await;
}
