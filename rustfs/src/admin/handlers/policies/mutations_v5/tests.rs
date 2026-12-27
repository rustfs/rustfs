// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use proptest::prelude::*;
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
        assert!(
            parse(&mut request(Method::POST, query, &body).build(), Method::POST)
                .await
                .is_err()
        );
    }
    assert!(policy_id("a".repeat(255)).is_ok());
    assert!(policy_id("é".repeat(128)).is_err());
    let patch = json!({"name":"policies/a+%2F","etag":etag,"document":policy("admin:GetPolicy")}).to_string();
    let path = "/a+%252F?updateMask=document";
    let change = parse(&mut request(Method::PATCH, path, &patch).build(), Method::PATCH)
        .await
        .unwrap();
    assert_eq!(change.id, "a+%2F");
    for uri in [
        "/b?updateMask=document",
        "/a+%252F",
        "/a+%252F?updateMask=etag",
        "/a+%252F?updateMask=document%2Cname",
        "/a+%252F?updateMask=document&updateMask=document",
    ] {
        assert!(
            parse(&mut request(Method::PATCH, uri, &patch).build(), Method::PATCH)
                .await
                .is_err()
        );
    }
    for invalid in [body, patch.replace("etag", "ETag"), patch.replace(&"a".repeat(64), "bad")] {
        assert!(
            parse(&mut request(Method::PATCH, path, &invalid).build(), Method::PATCH)
                .await
                .is_err()
        );
    }
    let deletion = format!("/ops?etag=%22{}%22", "a".repeat(64));
    assert!(
        parse(&mut request(Method::DELETE, &deletion, "{}").build(), Method::DELETE)
            .await
            .is_err()
    );
    assert!(
        parse(&mut request(Method::DELETE, "/ops", "").build(), Method::DELETE)
            .await
            .is_err()
    );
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
    use crate::app::context::{AppContext, IamHandle, KmsHandle, ServerContextSlot};
    use rustfs_iam::store::{
        Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;
    crate::app::gating_test_env::run_large_stack_test("conditional-policy", || async {
        let (_directory, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        ObjectStore::new(store.clone())
            .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .unwrap();
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.unwrap();
        let slot = ServerContextSlot::new();
        let app = Arc::new(AppContext::new(
            store.clone(),
            Arc::new(IamHandle::new(iam.clone())),
            Arc::new(KmsHandle::new(Arc::new(rustfs_kms::KmsServiceManager::new()))),
        ));
        assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "policy-test-admin".into(),
            secret_key: "policy-root-fixture".into(),
            status: "on".into(),
            ..Default::default()
        }));
        assert!(slot.install(app));
        let user = "policy-test-writer";
        let secret = "policy-writer-fixture";
        iam.create_user(
            user,
            &AddOrUpdateUserReq {
                secret_key: secret.into(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .unwrap();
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
    });
}
