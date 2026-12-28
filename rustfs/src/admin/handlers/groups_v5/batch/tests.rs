// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::groups_v5::{group_etag, group_members};
use proptest::prelude::*;
use rustfs_s3_types::s3_error;
use serde_json::{Value, json};

fn delta(name: &str) -> Value {
    json!({
        "name": format!("groups/{name}"),
        "etag": group_etag(Uuid::nil(), name, [1; 16]),
        "add": ["users/beta", "users/alpha"],
        "remove": ["users/gamma"],
    })
}

fn normalize(input: Value) -> S3Result<[u8; 32]> {
    let mut body: Batch = serde_json::from_value(input).map_err(|_| s3_error!(InvalidArgument))?;
    body.normalize(|members| group_members(members, "root"))
}

#[test]
fn admission_checks_the_entire_batch_before_committing_any_group() {
    let request = |items: Vec<Value>| json!({"requestId": Uuid::new_v4(), "requests": items});
    assert!(normalize(request(vec![])).is_err());
    assert!(normalize(request(vec![delta("ok"), delta("ok")])).is_err());
    assert!(normalize(request((0..100).map(|id| delta(&id.to_string())).collect())).is_ok());
    assert!(normalize(request((0..101).map(|id| delta(&id.to_string())).collect())).is_err());
    for (field, bad) in [
        ("name", json!("users/wrong")),
        ("name", json!("groups/..")),
        ("name", json!("groups/other/path")),
        ("name", json!(format!("groups/{}", "é".repeat(128)))),
        ("add", json!(["users/alpha", "users/alpha"])),
        ("add", json!(["users/gamma"])),
        ("remove", json!(["users/root"])),
        ("remove", json!(["users/other/path"])),
        ("add", json!([format!("users/{}", "a".repeat(256))])),
        ("etag", json!("unquoted")),
        ("remove", Value::Null),
        ("unknown", json!(true)),
    ] {
        let mut invalid = delta("second");
        invalid[field] = bad;
        assert!(normalize(request(vec![delta("first"), invalid])).is_err(), "{field}");
    }
    let mut entry = delta("limit");
    entry["remove"] = json!([]);
    for count in [0, 1, 100, 101] {
        entry["add"] = json!((0..count).map(|i| format!("users/{i}")).collect::<Vec<_>>());
        assert_eq!(normalize(request(vec![entry.clone()])).is_ok(), matches!(count, 1 | 100));
    }
}

#[test]
fn replay_ignores_set_order_but_binds_versions_and_input_indices() {
    let body = json!({"requestId": Uuid::new_v4(), "requests": [delta("one"),delta("two")]});
    let digest = normalize(body.clone()).unwrap();
    let mut reordered = body.clone();
    reordered["requests"][0]["add"].as_array_mut().unwrap().reverse();
    assert_eq!(normalize(reordered.clone()).unwrap(), digest);
    reordered["requests"].as_array_mut().unwrap().reverse();
    assert_ne!(normalize(reordered).unwrap(), digest);
    let mut changed = body.clone();
    changed["requests"][0]["etag"] = json!(group_etag(Uuid::nil(), "one", [2; 16]));
    assert_ne!(normalize(changed).unwrap(), digest);
    for id in [json!(Uuid::nil()), json!("bad"), Value::Null] {
        let mut rejected = body.clone();
        rejected["requestId"] = id;
        assert!(normalize(rejected).is_err());
    }
}

proptest! {
    #[test]
    fn invalid_deltas_and_operation_aliases_are_never_admitted(suffix in "[A-Za-z0-9/%:._-]{1,30}") {
        let id = Uuid::new_v4();
        let mut body = json!({"requests":[delta("team")],"requestId":id});
        body["requests"][0][format!("extra{suffix}")] = json!(1);
        prop_assert!(normalize(body).is_err());
        let name = format!("{OPERATION_PREFIX}{id}");
        prop_assert_eq!(operation_id(&name),Some(id));
        let alias = format!("{name}{suffix}");
        prop_assert_eq!(operation_id(&alias),None);
    }

    #[test]
    fn parsing_untrusted_batches_never_accepts_invalid_sizes(input in proptest::collection::vec(any::<u8>(), 0..4096)) {
        if let Ok(mut batch) = serde_json::from_slice::<Batch>(&input)
            && batch.normalize(|members| group_members(members, "root")).is_ok()
        {
            prop_assert!((1..=100).contains(&batch.requests.len()));
            for delta in batch.requests {
                prop_assert!((1..=100).contains(&(delta.add.len()+delta.remove.len())));
            }
        }
    }
}

#[test]
#[serial_test::serial]
fn root_owned_service_account_owner_digest_changes_on_recreation() {
    use crate::admin::auth::check_admin_key_valid_with_context;
    use crate::admin::operation::test_support::TestRequest;
    use crate::admin::runtime_sources::{AppContext, ServerContextSlot};
    use crate::admin::storage_api::access::ReqInfo;
    use crate::app::gating_test_env::{isolated_multi_pool_ecstore, run_large_stack_test};
    use http::Method;
    use rustfs_credentials::Credentials;
    use rustfs_iam::store::{
        Store as _,
        object::{IAM_CONFIG_PREFIX, IAM_CONFIG_SERVICE_ACCOUNTS_PREFIX, ObjectStore},
    };
    use rustfs_iam::sys::{NewServiceAccountOpts, UpdateServiceAccountOpts, with_scoped_root_credentials};
    use rustfs_s3_types::S3ErrorCode;

    run_large_stack_test("groups-v5-batch-owner-root-sa", || async {
        let (_dir, _paths, store) = isolated_multi_pool_ecstore().await;
        let storage = ObjectStore::new(Arc::clone(&store));
        storage
            .save_iam_config(json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
        let root = Credentials {
            access_key: "batch-owner-root".to_owned(),
            secret_key: "batch-owner-root-secret-1234".to_owned(),
            status: "on".to_owned(),
            ..Default::default()
        };
        let app = Arc::new(AppContext::with_default_interfaces(
            Arc::clone(&store),
            Arc::clone(&iam),
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(app.publish_action_credentials(root.clone()));
        let slot = ServerContextSlot::new();
        assert!(slot.install(Arc::clone(&app)));

        // Direct root stays bound to caller_digest without requiring an IAM user entry.
        let root_req = TestRequest::new(Method::POST, "/rustfs/admin/v5/groups:batchModifyMembers")
            .extension(slot.clone())
            .extension(ReqInfo {
                cred: Some(root.clone()),
                is_owner: true,
                ..Default::default()
            })
            .build();
        assert_eq!(owner(&root_req).await.unwrap(), caller_digest(&root_req).unwrap());

        let sa_key = "root-batch-sa";
        let sa_secret = "root-batch-sa-secret-1234";
        let create_sa = || {
            with_scoped_root_credentials(
                Some(root.clone()),
                iam.new_service_account(
                    &root.access_key,
                    None,
                    NewServiceAccountOpts {
                        access_key: sa_key.to_owned(),
                        secret_key: sa_secret.to_owned(),
                        ..Default::default()
                    },
                ),
            )
        };
        create_sa().await.expect("create root SA");
        let (cred1, is_owner1) = check_admin_key_valid_with_context("", sa_key, Some(app.as_ref()))
            .await
            .expect("authenticate first root SA");
        assert!(is_owner1);
        assert!(cred1.is_service_account());
        assert!(!cred1.session_token.is_empty());
        let req1 = TestRequest::new(Method::POST, "/rustfs/admin/v5/groups:batchModifyMembers")
            .extension(slot.clone())
            .extension(ReqInfo {
                cred: Some(cred1),
                is_owner: is_owner1,
                ..Default::default()
            })
            .build();
        let first_owner = owner(&req1).await.expect("first root SA owner digest");
        assert_ne!(
            first_owner,
            caller_digest(&req1).unwrap(),
            "root SA owner digest must bind to its IAM generation/timestamp"
        );

        iam.update_service_account(
            sa_key,
            UpdateServiceAccountOpts {
                session_policy: None,
                secret_key: None,
                name: None,
                description: None,
                expiration: None,
                status: Some("off".to_owned()),
                parent_user: None,
                allow_site_replicator_account: false,
            },
        )
        .await
        .expect("disable root SA");
        assert!(matches!(iam.check_key(sa_key).await, Ok((Some(_), false))));
        let disabled = owner(&req1).await.err();

        iam.delete_service_account(sa_key, false).await.expect("delete root SA");
        assert!(matches!(iam.check_key(sa_key).await, Ok((None, false))));
        assert_eq!(
            owner(&req1).await.expect_err("deleted root SA must be rejected").code(),
            &S3ErrorCode::AccessDenied
        );

        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        create_sa().await.expect("recreate root SA with same key");
        let (cred2, is_owner2) = check_admin_key_valid_with_context("", sa_key, Some(app.as_ref()))
            .await
            .expect("authenticate recreated root SA");
        assert!(is_owner2);
        let req2 = TestRequest::new(Method::POST, "/rustfs/admin/v5/groups:batchModifyMembers")
            .extension(slot)
            .extension(ReqInfo {
                cred: Some(cred2),
                is_owner: is_owner2,
                ..Default::default()
            })
            .build();
        let second_owner = owner(&req2).await.expect("recreated root SA owner digest");
        assert_ne!(
            first_owner, second_owner,
            "recreating a root-owned SA with the same access key must change batch::owner"
        );

        // Force a cache miss with a persisted identity that cannot be decoded.
        iam.delete_service_account(sa_key, false)
            .await
            .expect("evict recreated root SA");
        let path = format!("{}{sa_key}/identity.json", *IAM_CONFIG_SERVICE_ACCOUNTS_PREFIX);
        storage
            .save_iam_config(json!({"version": "invalid"}), path)
            .await
            .expect("seed unreadable service account record");
        assert!(matches!(iam.check_key(sa_key).await, Err(rustfs_iam::error::Error::Io(_))));
        let unreadable = owner(&req2).await.err();
        assert_eq!(
            (disabled.as_ref().map(|err| err.code()), unreadable.as_ref().map(|err| err.code())),
            (Some(&S3ErrorCode::AccessDenied), Some(&S3ErrorCode::ServiceUnavailable)),
            "a disabled identity must be denied and a storage failure must remain retryable"
        );
    });
}
