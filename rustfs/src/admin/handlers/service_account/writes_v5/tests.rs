// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use ServiceAccountWriteV5Handler as Handler;
use proptest::prelude::*;
use uuid::Uuid;

fn credentials(access: &str) -> StoredCredentials {
    StoredCredentials {
        access_key: access.into(),
        secret_key: "test-only-binding".into(),
        ..Default::default()
    }
}

async fn parse(method: Handler, path: &str, body: &str) -> S3Result<Input> {
    let verb = match method {
        Handler::Delete => Method::DELETE,
        Handler::Update => Method::PATCH,
        _ => Method::POST,
    };
    let path = format!("/rustfs/admin/v5/serviceAccounts{path}");
    let builder = TestRequest::new(verb, path).header("content-type", "application/json");
    let mut req = if body.is_empty() {
        builder.build()
    } else {
        builder.body(body.to_owned()).build()
    };
    let parsed = match method {
        Handler::Create => create_request(&mut req).await?,
        Handler::Issue => issue_request(&mut req).await?,
        Handler::Update => update_request(&mut req).await?,
        Handler::RotateSecret => rotation_request(&mut req).await?,
        Handler::Delete => delete_request(&req)?,
    };
    parsed.resolve(&credentials("root-fixture"), &credentials("alice"))
}

#[tokio::test]
async fn service_account_explicit_creation_and_one_time_issuance_are_disjoint() {
    let body = json!({"parent":"users/alice","secretKey":"secret-fixture"}).to_string();
    let query = format!("?requestId={}", Uuid::new_v4());
    let first = parse(Handler::Create, &query, &body).await.unwrap();
    let second = parse(Handler::Create, &query, &body).await.unwrap();
    assert_ne!(first.id, second.id);
    assert!(first.binding.is_some());
    assert_eq!(first.binding, second.binding);
    let changed = parse(Handler::Create, &query, &body.replace("secret-fixture", "other-fixture"))
        .await
        .unwrap();
    assert_ne!(first.binding, changed.binding);
    assert!(parse(Handler::Issue, "", &body).await.is_err());
    let issue = r#"{"parent":"users/alice"}"#;
    assert!(parse(Handler::Create, "", issue).await.is_err());
    assert!(parse(Handler::Issue, &query, issue).await.is_err());
    let issued = parse(Handler::Issue, "", issue).await.unwrap();
    assert!(issued.binding.is_none());
    assert!(matches!(issued.change, Change::Create { issue: true, .. }));
    for body in [
        r#"{"parent":"users/alice","accessKey":"example"}"#,
        r#"{"parent":"users/alice","secretKey":null}"#,
        r#"{"parent":"users/alice","policy":null}"#,
        r#"{"parent":"users/alice","policy":"{}"}"#,
        r#"{"parent":"users/alice","expiry":1}"#,
        r#"{"parent":"users/alice","requestId":"ignored"}"#,
        r#"{"parent":"users/alice","parent":"users/bob"}"#,
        r#"{"parent":"users/alice/more"}"#,
        r#"{"parent":"users/alice","displayName":"1-invalid"}"#,
    ] {
        assert!(parse(Handler::Issue, "", body).await.is_err());
    }
    for key in ["ab", "x/y", "abc,def", "root-fixture", &"x".repeat(129)] {
        let body = json!({"parent":"users/alice","accessKey":key,"secretKey":"secret-fixture"});
        assert!(parse(Handler::Create, "", &body.to_string()).await.is_err());
    }
}

#[tokio::test]
async fn service_account_patch_binds_mask_name_and_exact_generation() {
    let deployment = Uuid::new_v4();
    let etag = service_etag(deployment, "key", [7; 16]);
    assert_ne!(etag, service_etag(deployment, "other", [7; 16]));
    assert_ne!(etag, service_etag(deployment, "key", [8; 16]));
    assert_ne!(etag, service_etag(Uuid::new_v4(), "key", [7; 16]));
    let body = json!({"name":"serviceAccounts/key","etag":etag,"enabled":false,"description":"note"});
    let path = "/key?updateMask=description,enabled";
    assert!(parse(Handler::Update, path, &body.to_string()).await.is_ok());
    for mask in [
        "",
        "description",
        "enabled",
        "*,enabled",
        "description,enabled,enabled",
        "description,enabled,policy",
        "description,enabled,",
    ] {
        assert!(
            parse(Handler::Update, &format!("/key?updateMask={mask}"), &body.to_string())
                .await
                .is_err()
        );
    }
    for (key, value) in [
        ("etag", json!("bad")),
        ("parent", json!("users/someone")),
        ("enabled", Value::Null),
        ("name", json!("serviceAccounts/other")),
        ("newSecretKey", json!("fixture-secret")),
    ] {
        let mut changed = body.clone();
        changed[key] = value;
        assert!(parse(Handler::Update, path, &changed.to_string()).await.is_err());
    }
    let rotation = json!({"etag":etag,"newSecretKey":"next-fixture"}).to_string();
    assert!(parse(Handler::RotateSecret, "/key:rotateSecret", &rotation).await.is_ok());
    assert!(
        parse(Handler::RotateSecret, "/key:rotateSecret?requestId=bad", &rotation)
            .await
            .is_err()
    );
    assert!(
        parse(Handler::RotateSecret, "/key:rotateSecret", &body.to_string())
            .await
            .is_err()
    );
    let path = format!("/key?etag=%22{}%22", &etag[1..65]);
    assert!(parse(Handler::Delete, &path, "").await.is_ok());
    assert!(parse(Handler::Delete, &path, "{}").await.is_err());
    assert!(parse(Handler::Delete, "/key", "").await.is_err());
}

#[tokio::test]
async fn service_account_issuance_secret_is_absent_from_replay_and_ordinary_responses() {
    let summary = ServiceAccountSummary {
        access_key: "key".into(),
        parent_user: "alice".into(),
        enabled: true,
        implied_policy: true,
        expiration: None,
        name: None,
        description: None,
    };
    let receipt = Receipt {
        parent: "alice".into(),
        expiration: None,
        account: Some(Account {
            summary: summary.try_into().unwrap(),
            etag: service_etag(Uuid::new_v4(), "key", [8; 16]),
        }),
    };
    let saved = serde_json::to_value(&receipt).unwrap();
    assert!(!saved.to_string().contains("secret"));
    let replay: Receipt = serde_json::from_value(saved).unwrap();
    let (_, _, mut body) = replay.response(None).unwrap().into_parts();
    let ordinary: Value = serde_json::from_slice(&body.store_all_limited(4096).await.unwrap()).unwrap();
    assert_eq!(ordinary["name"], "serviceAccounts/key");
    assert!(ordinary.get("secretKey").is_none());
    let (_, headers, mut body) = receipt.response(Some("one-time-fixture")).unwrap().into_parts();
    assert_eq!(headers[http::header::CACHE_CONTROL], "no-store");
    let issued: Value = serde_json::from_slice(&body.store_all_limited(4096).await.unwrap()).unwrap();
    assert_eq!(issued, json!({"serviceAccount":ordinary,"secretKey":"one-time-fixture"}));
}

proptest! {
    #[test]
    fn service_account_action_strips_only_literal_suffix_and_decodes_once(id in "[a-zA-Z0-9]{3,32}"){
        let path=format!("/rustfs/admin/v5/serviceAccounts/{id}%252F%3ArotateSecret:rotateSecret");
        prop_assert_eq!(service_action_id(&path,":rotateSecret").unwrap(), format!("{id}%2F:rotateSecret"));
        let encoded=format!("/rustfs/admin/v5/serviceAccounts/{id}%3ArotateSecret");
        prop_assert!(service_action_id(&encoded,":rotateSecret").is_err());
        let escaped=format!("/rustfs/admin/v5/serviceAccounts/{id}%2Ftail:rotateSecret");
        prop_assert!(service_action_id(&escaped,":rotateSecret").is_err());
        let duplicate=format!(r#"{{"etag":"{id}","etag":"{id}"}}"#);
        prop_assert!(serde_json::from_str::<Receipt>(&duplicate).is_err());
    }
}

#[test]
#[serial_test::serial]
fn root_derived_service_account_write_authority_respects_opa_and_retains_builtin_access() {
    use crate::admin::auth::check_admin_key_valid_with_context;
    use crate::admin::runtime_sources::AppContext;
    use crate::app::gating_test_env::{isolated_multi_pool_ecstore, run_large_stack_test};
    use rustfs_iam::store::{Store as _, object::IAM_CONFIG_PREFIX};
    use rustfs_iam::sys::{IamSys, NewServiceAccountOpts, with_scoped_root_credentials};
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq, UpdateServiceAccountReq};
    use std::collections::HashMap;

    run_large_stack_test("sa-writes-v5-root-derived-opa", || async {
        let (_dir, _paths, store) = isolated_multi_pool_ecstore().await;
        rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
            .save_iam_config(json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
        let root = StoredCredentials {
            access_key: "sa-write-root".to_owned(),
            secret_key: "sa-write-root-secret-1234".to_owned(),
            status: "on".to_owned(),
            ..Default::default()
        };
        let app = Arc::new(AppContext::with_default_interfaces(
            Arc::clone(&store),
            Arc::clone(&iam),
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(app.publish_action_credentials(root.clone()));
        iam.create_user(
            "alice",
            &AddOrUpdateUserReq {
                secret_key: "alice-secret-1234".to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create alice");
        let (sa_cred, _) = with_scoped_root_credentials(
            Some(root.clone()),
            iam.new_service_account(
                &root.access_key,
                None,
                NewServiceAccountOpts {
                    access_key: "root-derived-sa".to_owned(),
                    secret_key: "root-derived-sa-secret-1234".to_owned(),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("create root-derived SA");
        let (sa_caller, is_owner) = check_admin_key_valid_with_context("", &sa_cred.access_key, Some(app.as_ref()))
            .await
            .expect("authenticate root-derived SA");
        assert!(is_owner);
        assert!(sa_caller.is_service_account());

        let make_create = |parent: &str| Input {
            id: "child-sa".to_owned(),
            etag: None,
            request_id: None,
            binding: None,
            change: Change::Create {
                parent: parent.to_owned(),
                opts: NewServiceAccountOpts {
                    access_key: "child-sa".to_owned(),
                    secret_key: "child-sa-secret-1234".to_owned(),
                    ..Default::default()
                },
                issue: false,
            },
        };
        let make_update = || Input {
            id: "existing-sa".to_owned(),
            etag: None,
            request_id: None,
            binding: None,
            change: Change::Update(UpdateServiceAccountReq {
                new_policy: None,
                new_secret_key: None,
                new_status: None,
                new_name: None,
                new_description: Some("updated".to_owned()),
                new_expiration: None,
            }),
        };
        let make_delete = || Input {
            id: "existing-sa".to_owned(),
            etag: None,
            request_id: None,
            binding: None,
            change: Change::Delete,
        };

        let make_authority = |action: AdminAction, caller: &StoredCredentials| Authority {
            action,
            iam: Arc::clone(&iam),
            caller: caller.clone(),
            root: root.clone(),
            owner: true,
            self_service: false,
            conditions: HashMap::new(),
        };

        // 1. OPA disabled: unrestricted root-owned SA retains full builtin access across
        //    self/root creation, delegated user creation, root-parented update, and delete.
        with_scoped_root_credentials(Some(root.clone()), async {
            make_authority(AdminAction::CreateServiceAccountAdminAction, &sa_caller)
                .authorize(&make_create(&root.access_key), None, None)
                .await
                .expect("root SA creates root SA when OPA is disabled");
            make_authority(AdminAction::CreateServiceAccountAdminAction, &sa_caller)
                .authorize(&make_create("alice"), None, None)
                .await
                .expect("root SA creates delegated SA when OPA is disabled");
            make_authority(AdminAction::UpdateServiceAccountAdminAction, &sa_caller)
                .authorize(&make_update(), Some(&root.access_key), None)
                .await
                .expect("root SA updates root SA when OPA is disabled");
            make_authority(AdminAction::RemoveServiceAccountAdminAction, &sa_caller)
                .authorize(&make_delete(), Some(&root.access_key), None)
                .await
                .expect("root SA deletes root SA when OPA is disabled");

            // 2. OPA fail-closed: direct root remains allowed, root-owned SA is denied everywhere.
            let _failed = IamSys::<rustfs_iam::store::object::ObjectStore>::set_policy_plugin_failed_for_test();
            make_authority(AdminAction::CreateServiceAccountAdminAction, &root)
                .authorize(&make_create(&root.access_key), None, None)
                .await
                .expect("direct root allowed when OPA fails closed");
            make_authority(AdminAction::CreateServiceAccountAdminAction, &root)
                .authorize(&make_create("alice"), None, None)
                .await
                .expect("direct root delegated create allowed when OPA fails closed");
            for (action, input, parent) in [
                (AdminAction::CreateServiceAccountAdminAction, make_create(&root.access_key), None),
                (AdminAction::CreateServiceAccountAdminAction, make_create("alice"), None),
                (
                    AdminAction::UpdateServiceAccountAdminAction,
                    make_update(),
                    Some(root.access_key.as_str()),
                ),
                (
                    AdminAction::RemoveServiceAccountAdminAction,
                    make_delete(),
                    Some(root.access_key.as_str()),
                ),
            ] {
                let err = make_authority(action, &sa_caller)
                    .authorize(&input, parent, None)
                    .await
                    .expect_err("root SA must not bypass OPA");
                assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            }
        })
        .await;
    });
}
