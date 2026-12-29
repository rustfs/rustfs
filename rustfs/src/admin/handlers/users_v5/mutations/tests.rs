// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::super::UserCredentialV5Handler::{Create, Reset};
use super::super::{SetUserAccessV5Handler, access::matching_revision};
use super::{UserMutationV5Handler::*, *};
use crate::admin::operation::test_support::TestRequest;
use proptest::prelude::*;
use std::sync::Arc;
use uuid::Uuid;

fn status_request(path: &str, body: &str) -> AdminRequest {
    TestRequest::new(Method::POST, path)
        .header("content-type", "application/json")
        .body(body.to_owned())
        .build()
}

#[tokio::test]
async fn user_state_changes_require_exact_methods_signed_shapes_and_user_generations() {
    let deployment = Uuid::new_v4();
    let etag = user_etag(deployment, "target", [1; 16]);
    assert_ne!(etag, user_etag(deployment, "target", [2; 16]));
    assert_ne!(etag, user_etag(deployment, "other", [1; 16]));
    assert_ne!(etag, user_etag(Uuid::new_v4(), "target", [1; 16]));
    let key = Uuid::new_v4();
    for (operation, suffix) in [(Enable, ":enable"), (Disable, ":disable")] {
        let path = format!("/rustfs/admin/v5/users/a+%253A{suffix}");
        assert_eq!(user_action_id(&path, suffix).unwrap(), "a+%3A");
        let body = json!({"etag":etag, "requestId":key}).to_string();
        let parsed = status_condition(&mut status_request(&path, &body)).await.unwrap();
        assert_eq!(parsed.request_id, Some(key.to_string()));
        for invalid in [
            json!({"etag":etag,"requestId":null}),
            json!({"etag":etag,"requestId":Uuid::nil()}),
            json!({"etag":etag,"status":"enabled"}),
            json!({"etag":etag,"policies":[]}),
            json!({"etag":"*"}),
            json!({}),
            json!([etag]),
        ] {
            assert!(
                status_condition(&mut status_request(&path, &invalid.to_string()))
                    .await
                    .is_err()
            );
        }
        assert!(
            status_condition(&mut status_request(&format!("{path}?force=true"), &body))
                .await
                .is_err()
        );
        assert!(
            status_condition(&mut status_request(&path, &format!("{body}{}", " ".repeat(16 * 1024))))
                .await
                .is_err()
        );
        assert!(
            operation
                .reply("target", &json!({"etag":etag,"secretKey":"forbidden"}))
                .is_err()
        );
        assert!(operation.reply("target", &json!({})).is_err());
        for bad in ["", "%2e%2e", "a%2Fb", "bad%", "a%5Cb", "%00", &"x".repeat(256)] {
            assert!(user_action_id(&format!("/rustfs/admin/v5/users/{bad}{suffix}"), suffix).is_err());
        }
    }
    let query = format!("etag=%22{}%22", "a".repeat(64));
    let delete = |query: &str| TestRequest::new(Method::DELETE, format!("/rustfs/admin/v5/users/target?{query}").as_str());
    assert!(delete_condition(&delete(&query).build()).unwrap().request_id.is_none());
    for invalid in [
        String::new(),
        format!("{query}&{query}"),
        format!("{query}&force=true"),
        format!("{query}&requestId="),
        format!("{query}&requestId={key}&requestId={key}"),
        format!("{query}&requestId={}", Uuid::nil()),
    ] {
        assert!(delete_condition(&delete(&invalid).build()).is_err());
    }
    assert!(delete_condition(&delete(&query).body("{}").build()).is_err());
    assert!(Delete.reply("target", &json!({"etag":etag})).is_err());
    assert_eq!(write_error(IamError::UserInUse).status_code(), Some(StatusCode::PRECONDITION_FAILED));
}

proptest! {
    #[test]
    fn user_operations_reject_ambiguous_etags_and_encoded_actions(id in "[A-Za-z0-9]{1,24}") {
        let etag = format!("\"{}\"", "a".repeat(64));
        let field = serde_json::to_string(&etag).unwrap();
        let duplicate = format!(r#"{{"etag":{field},"etag":{field}}}"#);
        prop_assert!(serde_json::from_str::<Condition>(&duplicate).is_err());
        let path = format!("/rustfs/admin/v5/users/{id}%3Adisable");
        prop_assert!(user_action_id(&path, ":disable").is_err());
        prop_assert_eq!(user_action_id(&path, "").unwrap(), format!("{id}:disable"));
    }
}

async fn value(response: S3Result<AdminResponse>) -> Value {
    let (status, _, mut body) = response.unwrap().into_parts();
    assert_eq!(status, StatusCode::OK);
    serde_json::from_slice(&body.store_all_limited(4096).await.unwrap()).unwrap()
}

#[test]
#[serial_test::serial]
fn user_mutations_use_distinct_actions_and_never_replay_a_write_on_a_successor() {
    use crate::admin::runtime_sources::{AppContext, ServerContextSlot};
    use rustfs_iam::store::{
        Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_madmin::AddOrUpdateUserReq;
    use rustfs_policy::policy::Policy;
    crate::app::gating_test_env::run_large_stack_test("conditional-user", || async {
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
        let root = "user-test-admin";
        assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: root.into(),
            secret_key: "user-root-fixture".into(),
            status: "on".into(),
            ..Default::default()
        }));
        assert!(slot.install(app));
        let actor = "user-test-writer";
        let target = "user-test-target";
        let input = AddOrUpdateUserReq {
            secret_key: "writer-fixture-secret".into(),
            policy: None,
            status: AccountStatus::Enabled,
        };
        for user in [target, actor] {
            iam.create_user(user, &input).await.unwrap();
        }
        for (name, action) in [
            ("enable", "admin:EnableUser"),
            ("disable", "admin:DisableUser"),
            ("delete", "admin:DeleteUser"),
            ("create", "admin:CreateUser"),
            ("assign-group", "admin:AddUserToGroup"),
            ("assign-policy", "admin:AttachUserOrGroupPolicy"),
        ] {
            let policy = json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":action,"Resource":"*"}]});
            iam.set_policy(name, Policy::parse_config(policy.to_string().as_bytes()).unwrap())
                .await
                .unwrap();
        }
        let path = format!("/rustfs/admin/v5/users/{target}");
        let status = |etag: &str, suffix: &str, request_id: Uuid| {
            let body = json!({"etag":etag, "requestId":request_id});
            TestRequest::new(Method::POST, format!("{path}:{suffix}").as_str())
                .header("content-type", "application/json")
                .body(body.to_string())
                .extension(slot.clone())
                .credentials(actor, &input.secret_key, None)
                .build()
        };
        let tag = user_etag(store.id, target, iam.user_status_with_revision(target).await.unwrap().1.unwrap());
        let key = Uuid::new_v4();
        let disable = || Disable.call(status(&tag, "disable", key), Params::new());
        iam.policy_db_set(actor, UserType::Reg, false, "enable").await.unwrap();
        assert_eq!(disable().await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
        iam.policy_db_set(actor, UserType::Reg, false, "disable").await.unwrap();
        let (first, second) = tokio::join!(disable(), disable());
        let disabled = value(first).await;
        assert_eq!(disabled, value(second).await);
        assert_eq!(disabled["status"], "DISABLED");
        assert_eq!(disabled.as_object().unwrap().len(), 4);
        let current = disabled["etag"].as_str().unwrap();
        let same = Disable.call(status(current, "disable", Uuid::new_v4()), Params::new()).await;
        assert_eq!(value(same).await, disabled);
        let enable = || Enable.call(status(current, "enable", Uuid::new_v4()), Params::new());
        assert_eq!(enable().await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
        iam.policy_db_set(actor, UserType::Reg, false, "enable").await.unwrap();
        assert_eq!(disable().await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
        let enabled = value(enable().await).await;
        assert_eq!(enabled["status"], "ENABLED");
        assert_ne!(enabled["etag"], tag);
        assert_eq!(enable().await.unwrap_err().status_code(), Some(StatusCode::CONFLICT));
        let deletion = Uuid::new_v4();
        let delete = |id: &str, key: Uuid| {
            let query = serde_urlencoded::to_string([
                ("etag", enabled["etag"].as_str().unwrap().to_owned()),
                ("requestId", key.to_string()),
            ])
            .unwrap();
            let req = TestRequest::new(Method::DELETE, format!("/rustfs/admin/v5/users/{id}?{query}").as_str())
                .extension(slot.clone())
                .credentials(actor, &input.secret_key, None)
                .build();
            Delete.call(req, Params::new())
        };
        assert_eq!(delete(target, deletion).await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
        iam.policy_db_set(actor, UserType::Reg, false, "delete").await.unwrap();
        for protected in [root, actor, SITE_REPLICATOR_SERVICE_ACCOUNT] {
            assert_eq!(delete(protected, Uuid::new_v4()).await.unwrap_err().code(), &S3ErrorCode::InvalidArgument);
        }
        iam.policy_db_set(target, UserType::Reg, false, "readonly").await.unwrap();
        assert_eq!(delete(target, deletion).await.unwrap_err().code().as_str(), "UserInUse");
        iam.policy_db_set(target, UserType::Reg, false, "").await.unwrap();
        assert_eq!(value(delete(target, deletion).await).await, json!({}));
        iam.create_user(target, &input).await.unwrap();
        assert_eq!(value(delete(target, deletion).await).await, json!({}));
        assert_eq!(
            delete(target, Uuid::new_v4()).await.unwrap_err().status_code(),
            Some(StatusCode::CONFLICT)
        );
        assert_eq!(iam.get_user_info(target).await.unwrap().status, AccountStatus::Enabled);

        let fresh = "new-test-target";
        let key = Uuid::new_v4();
        let signed = |url: &str, body: Value| {
            TestRequest::new(Method::POST, url)
                .header("content-type", "application/json")
                .body(body.to_string())
                .extension(slot.clone())
                .credentials(actor, &input.secret_key, None)
                .build()
        };
        let create = |secret: &str| {
            let url = format!("/rustfs/admin/v5/users?userId={fresh}&requestId={key}");
            Create.call(signed(&url, json!({"secretKey":secret})), Params::new())
        };
        let initial = || create("initial-fixture");
        assert_eq!(initial().await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
        iam.policy_db_set(actor, UserType::Reg, false, "create").await.unwrap();
        let (first, second) = tokio::join!(initial(), initial());
        let created = value(first).await;
        assert_eq!(created, value(second).await);
        assert_eq!(created.as_object().unwrap().len(), 4);
        assert_eq!(created["name"], format!("users/{fresh}"));
        assert_eq!(create("other-fixture").await.unwrap_err().status_code(), Some(StatusCode::CONFLICT));
        let reset = || {
            let url = format!("/rustfs/admin/v5/users/{fresh}:resetSecret");
            let body = json!({"etag":created["etag"],"newSecretKey":"new-fixture"});
            Reset.call(signed(&url, body), Params::new())
        };
        iam.policy_db_set(actor, UserType::Reg, false, "delete").await.unwrap();
        assert_eq!(initial().await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
        assert_eq!(reset().await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
        iam.policy_db_set(actor, UserType::Reg, false, "create").await.unwrap();
        assert_eq!(
            value(reset().await).await,
            json!({"sessionsRevoked":true,"propagationState":"NOT_CONFIGURED"})
        );
        let rotated = iam.user_status_with_revision(fresh).await.unwrap();
        assert_eq!(reset().await.unwrap_err().status_code(), Some(StatusCode::CONFLICT));
        assert_eq!(created, value(initial().await).await);
        assert_eq!(iam.user_status_with_revision(fresh).await.unwrap(), rotated);
        assert!(iam.get_user(fresh).await.unwrap().credentials.secret_key == "new-fixture");

        let rotation_id = Uuid::new_v4();
        let conditional_reset = |secret: &str| {
            let url = format!("/rustfs/admin/v5/users/{fresh}:resetSecret");
            let body =
                json!({"etag":user_etag(store.id, fresh, rotated.1.unwrap()), "newSecretKey":secret,"requestId":rotation_id});
            Reset.call(signed(&url, body), Params::new())
        };
        let receipt = value(conditional_reset("rotated-fixture").await).await;
        let current = iam.user_status_with_revision(fresh).await.unwrap();
        assert_eq!(
            receipt,
            json!({"sessionsRevoked":true,"propagationState":"NOT_CONFIGURED","etag":user_etag(store.id, fresh, current.1.unwrap())})
        );
        assert_ne!(rotated, current);
        assert_eq!(value(conditional_reset("rotated-fixture").await).await, receipt);
        assert_eq!(
            conditional_reset("different-fixture").await.unwrap_err().status_code(),
            Some(StatusCode::CONFLICT)
        );
        assert_eq!(iam.user_status_with_revision(fresh).await.unwrap(), current);
        iam.policy_db_set(actor, UserType::Reg, false, "delete").await.unwrap();
        assert_eq!(
            conditional_reset("rotated-fixture").await.unwrap_err().status_code(),
            Some(StatusCode::FORBIDDEN)
        );

        let provisioned = "user-with-initial-access";
        iam.create_group("restricted", vec![]).await.unwrap();
        let url = format!("/rustfs/admin/v5/users?userId={provisioned}&requestId={}", Uuid::new_v4());
        let with_access = |groups: Value, policies: Value| {
            let body = json!({"secretKey":"access-fixture","initialAccess":{"groups":groups,"policies":policies}});
            Create.call(signed(&url, body), Params::new())
        };
        let assign = || with_access(json!(["groups/restricted"]), json!(["policies/enable"]));
        for grants in [
            "create",
            "create,assign-group",
            "create,assign-policy",
            "assign-group,assign-policy",
        ] {
            iam.policy_db_set(actor, UserType::Reg, false, grants).await.unwrap();
            assert_eq!(assign().await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
            assert!(iam.get_user(provisioned).await.is_none());
        }
        iam.policy_db_set(actor, UserType::Reg, false, "create,assign-group,assign-policy")
            .await
            .unwrap();
        let missing = with_access(json!(["groups/restricted", "groups/missing"]), json!(["policies/enable"])).await;
        assert_eq!(missing.unwrap_err().status_code(), Some(StatusCode::NOT_FOUND));
        assert!(iam.get_group_description("restricted").await.unwrap().members.is_empty());
        let granted = value(assign().await).await;
        assert_eq!(granted["name"], format!("users/{provisioned}"));
        assert_eq!(granted.as_object().unwrap().len(), 4);
        assert_eq!(iam.get_group_description("restricted").await.unwrap().members, [provisioned]);
        assert_eq!(iam.policy_binding_record(provisioned, false).await.unwrap().policies, ["enable"]);
        assert_eq!(value(assign().await).await, granted);
        let different = with_access(json!(["groups/restricted"]), json!(["policies/delete"])).await;
        assert_eq!(different.unwrap_err().status_code(), Some(StatusCode::CONFLICT));
        iam.policy_db_set(actor, UserType::Reg, false, "create,assign-group")
            .await
            .unwrap();
        assert_eq!(assign().await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
        assert_eq!(iam.policy_binding_record(provisioned, false).await.unwrap().policies, ["enable"]);

        let access = iam.user_access_record(provisioned).await.unwrap();
        let mut user = User::basic(provisioned.into(), AccountStatus::Enabled);
        user.etag = Some(granted["etag"].as_str().unwrap().to_owned());
        let original =
            matching_revision(store.id, &user, &["groups/restricted".into()], &["policies/enable".into()], &access).unwrap();
        let replace = |etag: &str, key: Uuid| {
            let url = format!("/rustfs/admin/v5/users/{provisioned}:setAccess");
            let body = json!({"etag":etag,"policies":["policies/disable"],"requestId":key});
            SetUserAccessV5Handler.call(signed(&url, body), Params::new())
        };
        let key = Uuid::new_v4();
        assert_eq!(replace(&original, key).await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
        iam.policy_db_set(actor, UserType::Reg, false, "assign-policy").await.unwrap();
        let replaced = value(replace(&original, key).await).await;
        assert_eq!(replaced["etag"], granted["etag"]);
        let changed = replaced["accessEtag"].as_str().unwrap();
        assert_ne!(changed, original);
        assert_eq!(value(replace(&original, key).await).await, replaced);
        assert_eq!(value(replace(changed, Uuid::new_v4()).await).await, replaced);
        assert_eq!(iam.policy_binding_record(provisioned, false).await.unwrap().policies, ["disable"]);
    });
}
