// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use crate::admin::runtime_sources::{AppContext, ServerContextSlot};
use proptest::prelude::*;
use rustfs_s3express::ExpressEngine;
use uuid::Uuid;

fn policy(action: &str) -> Value {
    json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":action,"Resource":"*"}]})
}

fn request(method: Method, path: &str, body: &str) -> TestRequest {
    TestRequest::new(method, format!("/rustfs/admin/v5/policies{path}").as_str())
        .header("content-type", "application/json")
        .body(body.to_owned())
}

#[test]
fn policy_documents_require_unambiguous_aws_fields() {
    let valid = policy("s3:GetObject");
    let parse = |input: &str| serde_json::from_str::<Document>(input).ok().and_then(|doc| doc.parse().ok());
    assert!(parse(&valid.to_string()).is_some());
    for invalid in [
        r#"{"version":"2012-10-17","Statement":[]}"#,
        r#"{"Version":"2012-10-17","Statement":[]}"#,
        r#"{"Statement":[{"Effect":"Allow","Action":"admin:GetPolicy"}]}"#,
        r#"{"Version":"2012-10-17","Statement":[["","Allow","s3:GetObject"]]}"#,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"admin:GetPolicy","NotAction":"admin:DeletePolicy"}]}"#,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*","NotResource":"*"}]}"#,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*","Effect":"Deny"}]}"#,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*","Condition":{"StringEquals":{"aws:username":"a","aws:username":"b"}}}]}"#,
    ] {
        assert!(parse(invalid).is_none());
    }
    let escaped = r#"{"Effect":"Allow","\u0045ffect":"Deny"}"#;
    assert!(serde_json::from_str::<Document>(escaped).is_err());
    let first: Document = serde_json::from_str(r#"{"A":0,"B":{"x":1,"y":2}}"#).unwrap();
    let second: Document = serde_json::from_str(r#"{"B":{"y":2,"x":1},"A":0}"#).unwrap();
    assert_eq!(first.0.to_string(), second.0.to_string());
}

#[tokio::test]
async fn policy_changes_reject_ambiguous_names_masks_and_bodies() {
    let etag = format!("\"{}\"", "a".repeat(64));
    let body = json!({"document":policy("admin:GetPolicy")}).to_string();
    for query in [
        "",
        "?policyId=",
        "?policyId=readonly",
        "?policyId=x&policyId=y",
        "?policyId=a%2Cb",
        "?policyId=..",
        "?policyId=a%00b",
        "?policyId=x&force=true",
        "?policyId=x&requestId=",
        "?policyId=x&requestId=abc",
        "?policyId=x&requestId=00000000-0000-0000-0000-000000000000",
    ] {
        assert!(parse_create(&mut request(Method::POST, query, &body).build()).await.is_err());
    }
    assert!(policy_id("a".repeat(255)).is_ok());
    assert!(policy_id("é".repeat(128)).is_err());
    let patch = json!({"name":"policies/a+%2F","etag":etag,"document":policy("admin:GetPolicy")}).to_string();
    let path = "/a+%252F?updateMask=document";
    let change = parse_update(&mut request(Method::PATCH, path, &patch).build()).await.unwrap();
    assert_eq!(change.id, "a+%2F");
    for uri in [
        "/b?updateMask=document",
        "/a+%252F",
        "/a+%252F?updateMask=etag",
        "/a+%252F?updateMask=document%2Cname",
        "/a+%252F?updateMask=document&updateMask=document",
    ] {
        assert!(parse_update(&mut request(Method::PATCH, uri, &patch).build()).await.is_err());
    }
    for invalid in [body, patch.replace("etag", "ETag"), patch.replace(&"a".repeat(64), "bad")] {
        assert!(
            parse_update(&mut request(Method::PATCH, path, &invalid).build())
                .await
                .is_err()
        );
    }
    let deletion = format!("/ops?etag=%22{}%22", "a".repeat(64));
    assert!(parse_delete(&request(Method::DELETE, &deletion, "{}").build()).is_err());
    assert!(parse_delete(&request(Method::DELETE, "/ops", "").build()).is_err());
    assert!(reply("ops", true, &json!({"etag":etag})).is_err());
    assert!(reply("ops", false, &json!({"etag":etag,"document":{}})).is_err());
}

proptest! {
    #[test]
    fn policy_document_and_query_refuse_duplicate_members(id in "[A-Za-z0-9]{1,32}") {
        let duplicate = format!(r#"{{"Statement":[{{"Sid":"{id}","Sid":"other"}}]}}"#);
        prop_assert!(serde_json::from_str::<Document>(&duplicate).is_err());
        let query = format!("policyId={id}&policyId=other");
        prop_assert!(parse_query::<CreateQuery>(Some(&query)).is_err());
        let name = policy_target_id(&format!("/rustfs/admin/v5/policies/{id}%252B")).unwrap();
        prop_assert_eq!(name, format!("{id}%2B"));
    }
}

async fn response(result: S3Result<AdminResponse>) -> Value {
    let (status, _, mut body) = result.unwrap().into_parts();
    assert_eq!(status, StatusCode::OK);
    serde_json::from_slice(&body.store_all_limited(4096).await.unwrap()).unwrap()
}

#[test]
#[serial_test::serial]
fn policy_mutations_require_current_grants_and_replay_only_the_original_revision() {
    use crate::app::express_usecase::{get_or_init_express_engine, publish_revocation_watermark};
    use rustfs_iam::store::{
        Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;

    // The Express engine is process-global. Keep its lifetime local to this ECStore.
    const CHILD: &str = "RUSTFS_TEST_ADMIN_V5_EXPRESS_POLICY_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let name = concat!(
            "admin::handlers::policies::mutations_v5::tests::",
            "policy_mutations_require_current_grants_and_replay_only_the_original_revision"
        );
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--test-threads=1", "--color=never"])
            .env(CHILD, "1")
            .env_remove("RUSTFS_ZONES")
            .env_remove("RUSTFS_ZONE_ID")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.lines().any(|line| line.starts_with("test result: ok. 1 passed;")),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    crate::app::gating_test_env::run_large_stack_test("conditional-policy", || async {
        let (_directory, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        ObjectStore::new(store.clone())
            .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .unwrap();
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.unwrap();
        let slot = ServerContextSlot::new();
        let app = Arc::new(AppContext::with_default_interfaces(
            store.clone(),
            iam.clone(),
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "policy-test-admin".into(),
            secret_key: "policy-root-fixture".into(),
            status: "on".into(),
            ..Default::default()
        }));
        let engine = get_or_init_express_engine(Some(&app)).await.unwrap();
        publish_revocation_watermark(&store, &engine).await.unwrap();
        assert!(slot.install(Arc::clone(&app)));
        let user = "policy-test-writer";
        let secret = "policy-writer-fixture";
        for id in [user, "policy-test-reader"] {
            iam.create_user(
                id,
                &AddOrUpdateUserReq {
                    secret_key: secret.into(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .unwrap();
        }
        for (name, action) in [
            ("inspect", "admin:GetPolicy"),
            ("write", "admin:CreatePolicy"),
            ("remove", "admin:DeletePolicy"),
        ] {
            iam.set_policy(name, Policy::parse_config(policy(action).to_string().as_bytes()).unwrap())
                .await
                .unwrap();
        }
        let key = Uuid::new_v4();
        let create = |action: &str| {
            let req = request(
                Method::POST,
                &format!("?policyId=example&requestId={key}"),
                &json!({"document":policy(action)}).to_string(),
            )
            .extension(slot.clone())
            .credentials(user, secret, None)
            .build();
            CreatePolicyV5Handler.call(req, Params::new())
        };
        let action = "s3:GetObject";
        iam.policy_db_set(user, UserType::Reg, false, "inspect").await.unwrap();
        assert_eq!(create(action).await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
        iam.policy_db_set(user, UserType::Reg, false, "write").await.unwrap();
        let (first, second) = tokio::join!(create(action), create(action));
        let created = response(first).await;
        assert_eq!(created, response(second).await);
        assert_eq!(engine.sessions.export_revocation_watermark().iam_min_epoch, 1);
        assert_eq!(created["name"], "policies/example");
        assert_eq!(created["builtIn"], false);
        assert!(created.get("document").is_none());
        assert_eq!(create("s3:PutObject").await.unwrap_err().code().as_str(), "RequestIdReused");
        let original = iam.policy_with_revision("example").await.unwrap().1.unwrap();
        assert_eq!(created["etag"], policy_etag(store.id, "example", original));
        let update_id = Uuid::new_v4();
        let update = || {
            let body = json!({"name":created["name"],"etag":created["etag"],"document":policy("s3:PutObject")});
            let req = request(
                Method::PATCH,
                &format!("/example?updateMask=document&requestId={update_id}"),
                &body.to_string(),
            )
            .extension(slot.clone())
            .credentials(user, secret, None)
            .build();
            UpdatePolicyV5Handler.call(req, Params::new())
        };
        let updated = response(update().await).await;
        assert_ne!(updated["etag"], created["etag"]);
        assert_eq!(updated, response(update().await).await);
        assert_eq!(engine.sessions.export_revocation_watermark().iam_min_epoch, 2);
        let del_id = Uuid::new_v4();
        let delete = |etag: &Value| {
            let query = serde_urlencoded::to_string([
                ("etag", etag.as_str().unwrap().to_string()),
                ("requestId", del_id.to_string()),
            ])
            .unwrap();
            let req = TestRequest::new(Method::DELETE, format!("/rustfs/admin/v5/policies/example?{query}").as_str())
                .extension(slot.clone())
                .credentials(user, secret, None)
                .build();
            DeletePolicyV5Handler.call(req, Params::new())
        };
        assert_eq!(delete(&updated["etag"]).await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
        iam.policy_db_set(user, UserType::Reg, false, "remove,example").await.unwrap();
        assert_eq!(update().await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
        assert_eq!(delete(&created["etag"]).await.unwrap_err().code().as_str(), "EtagMismatch");
        assert_eq!(delete(&updated["etag"]).await.unwrap_err().code().as_str(), "PolicyInUse");
        iam.policy_db_set(user, UserType::Reg, false, "remove").await.unwrap();
        assert_eq!(response(delete(&updated["etag"]).await).await, json!({}));
        iam.set_policy("example", Policy::parse_config(policy(action).to_string().as_bytes()).unwrap())
            .await
            .unwrap();
        let successor = iam.policy_with_revision("example").await.unwrap().1;
        assert_eq!(response(delete(&updated["etag"]).await).await, json!({}));
        assert_eq!(iam.policy_with_revision("example").await.unwrap().1, successor);
        assert_eq!(create(action).await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
        iam.policy_db_set(user, UserType::Reg, false, "write").await.unwrap();
        assert_eq!(response(create(action).await).await, created);
        assert_eq!(response(update().await).await, updated);
        assert_eq!(iam.policy_with_revision("example").await.unwrap().1, successor);
        let watermark = engine.sessions.export_revocation_watermark();
        assert_eq!((watermark.global_epoch, watermark.iam_min_epoch), (3, 3));
        assert!(watermark.principal_min_epoch.is_empty());
        check_scoped_revocations(&app, &slot, &engine, user).await;
    });
}

async fn check_scoped_revocations(app: &AppContext, slot: &Arc<ServerContextSlot>, engine: &ExpressEngine, user: &str) {
    use crate::admin::handlers::policies::bindings_v5::{
        PolicyBinding,
        edit::{ReplacePolicyBindingsV5Handler, revoke_express_binding},
    };
    use crate::admin::handlers::service_account::ServiceAccountWriteV5Handler as Service;
    use crate::app::express_usecase::sync_from_ecstore;
    use crate::storage::storage_api::ecstore_config::com;

    let root = app.action_credentials().get().unwrap();
    let request = |method, path: &str| {
        TestRequest::new(method, format!("/rustfs/admin/v5/{path}"))
            .credentials(&root.access_key, &root.secret_key, None)
            .extension(slot.clone())
    };
    let post = |path: &str, body: Value| {
        request(Method::POST, path)
            .header("content-type", "application/json")
            .body(body.to_string())
            .build()
    };
    let store = app.object_store();
    let iam = app.iam().handle();
    iam.create_group("team", vec![user.to_owned(), "policy-test-reader".to_owned()])
        .await
        .unwrap();
    iam.create_group("empty", vec![]).await.unwrap();
    for (kind, id, group, epoch) in [("users", user, false, 4), ("groups", "team", true, 5)] {
        let principal = format!("{kind}/{id}");
        let record = iam.policy_binding_record(id, group).await.unwrap();
        let etag = PolicyBinding::revision(store.id, &principal, &record);
        let replace = |tag: &str, key| {
            let body = json!({"principal":principal,"policies":["policies/inspect"],"etag":tag,"requestId":key});
            ReplacePolicyBindingsV5Handler.call(post("policyBindings:replace", body), Params::new())
        };
        let key = Uuid::new_v4();
        let updated = response(replace(&etag, key).await).await;
        assert_ne!(updated["etag"], etag);
        assert_eq!(response(replace(&etag, key).await).await, updated);
        let unchanged = response(replace(updated["etag"].as_str().unwrap(), Uuid::new_v4()).await).await;
        assert_eq!(unchanged, updated);
        let watermark = engine.sessions.export_revocation_watermark();
        assert_eq!(watermark.global_epoch, epoch);
        assert_eq!(watermark.principal_min_epoch.get(user), Some(&epoch));
        assert_eq!(watermark.iam_min_epoch, 3);
    }
    revoke_express_binding(app, "empty", true).await.unwrap();
    assert_eq!(engine.sessions.current_revocation_epoch(), 5);
    revoke_express_binding(app, "missing", true).await.unwrap();
    assert_eq!(engine.sessions.export_revocation_watermark().iam_min_epoch, 6);

    let body = json!({"parent":format!("users/{}", root.access_key),"accessKey":"svc-policy","secretKey":"create-fixture"});
    let created = response(Service::Create.call(post("serviceAccounts", body), Params::new()).await).await;
    assert_eq!(engine.sessions.current_revocation_epoch(), 6);
    let body = json!({"etag":created["etag"],"newSecretKey":"rotate-fixture"});
    let rotated = response(
        Service::RotateSecret
            .call(post("serviceAccounts/svc-policy:rotateSecret", body), Params::new())
            .await,
    )
    .await;
    let watermark = engine.sessions.export_revocation_watermark();
    assert_eq!(watermark.principal_min_epoch.get("svc-policy"), Some(&7));
    let path = format!("serviceAccounts/svc-policy?updateMask=enabled&requestId={}", Uuid::new_v4());
    let update = || {
        let req = request(Method::PATCH, &path)
            .header("content-type", "application/json")
            .body(json!({"name":"serviceAccounts/svc-policy","etag":rotated["etag"],"enabled":false}).to_string())
            .build();
        Service::Update.call(req, Params::new())
    };
    let disabled = response(update().await).await;
    assert_eq!(disabled["enabled"], false);
    assert_eq!(response(update().await).await, disabled);
    assert_eq!(engine.sessions.current_revocation_epoch(), 8);
    let query = serde_urlencoded::to_string([
        ("etag", disabled["etag"].as_str().unwrap().to_owned()),
        ("requestId", Uuid::new_v4().to_string()),
    ])
    .unwrap();
    let delete = || {
        Service::Delete.call(
            request(Method::DELETE, &format!("serviceAccounts/svc-policy?{query}")).build(),
            Params::new(),
        )
    };
    assert_eq!(response(delete().await).await, json!({}));
    assert_eq!(response(delete().await).await, json!({}));

    let peer = ExpressEngine::in_memory(store.id, "region".into(), "account".into(), b"test");
    sync_from_ecstore(&store, &peer).await.unwrap();
    let persisted = peer.sessions.export_revocation_watermark();
    assert_eq!((persisted.global_epoch, persisted.iam_min_epoch), (9, 6));
    assert_eq!(
        persisted.principal_min_epoch,
        std::collections::BTreeMap::from([
            (user.to_owned(), 5),
            ("policy-test-reader".to_owned(), 5),
            ("svc-policy".to_owned(), 9)
        ])
    );

    // IAM committed, but a failed publication must leave the request unconfirmed.
    com::save_config(store, ECStore::EXPRESS_REVOCATION_META_KEY, b"invalid".to_vec())
        .await
        .unwrap();
    let path = format!("policies?policyId=unconfirmed&requestId={}", Uuid::new_v4());
    let create = || CreatePolicyV5Handler.call(post(&path, json!({"document":policy("s3:GetObject")})), Params::new());
    assert_eq!(create().await.unwrap_err().code(), &S3ErrorCode::ServiceUnavailable);
    let revision = iam.policy_with_revision("unconfirmed").await.unwrap().1.unwrap();
    assert_eq!(create().await.unwrap_err().code(), &S3ErrorCode::ServiceUnavailable);
    assert_eq!(iam.policy_with_revision("unconfirmed").await.unwrap().1, Some(revision));
    assert_eq!(engine.sessions.current_revocation_epoch(), 10);
}
