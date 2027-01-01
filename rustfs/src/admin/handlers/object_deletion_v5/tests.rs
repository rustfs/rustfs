// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

fn parsed(body: Value) -> Option<Selection> {
    serde_json::from_slice::<Input>(&serde_json::to_vec(&body).unwrap())
        .ok()?
        .validate("deletion-test")
        .ok()
}

#[test]
fn deletion_never_expands_an_exact_key_or_a_selection() {
    let exact = json!({"scope":"EXACT","object":"photos","confirm":true,"allVersions":false});
    let Some(Selection::Items(items)) = parsed(exact.clone()) else {
        panic!("expected an exact selection")
    };
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].object, "photos");
    let mut all = exact.clone();
    all["allVersions"] = json!(true);
    assert!(matches!(parsed(all.clone()),Some(Selection::Scan{prefix,exact:true,versions:true}) if prefix=="photos"));
    all["versionId"] = json!("null");
    assert!(parsed(all).is_none());
    for (field, value) in [
        ("confirm", json!(false)),
        ("allVersions", Value::Null),
        ("versionId", Value::Null),
        ("prefix", json!("photos/")),
        ("bindingEtag", json!("old")),
        ("versionId", json!(Uuid::nil())),
    ] {
        let mut bad = exact.clone();
        bad[field] = value;
        assert!(parsed(bad).is_none());
    }
    let prefix = |value: &str| json!({"scope":"PREFIX","prefix":value,"confirm":true,"allVersions":false});
    for invalid in ["", "/", "///", "photos", "dir\n/"] {
        assert!(parsed(prefix(invalid)).is_none());
    }
    assert!(matches!(
        parsed(prefix("photos/")),
        Some(Selection::Scan {
            exact: false,
            versions: false,
            ..
        })
    ));
}

#[test]
fn deletion_selection_requires_distinct_named_items_and_enforces_the_limit() {
    let selected = |objects: Value| json!({"scope":"SELECTION","objects":objects,"allVersions":false,"confirm":true});
    for invalid in [
        json!([]),
        json!([["a"]]),
        json!([{"object":"a","versionId":null}]),
        json!([{"object":"a","bucket":"elsewhere"}]),
        json!([{"prefix":"a/"}]),
        json!([{"object":"a"},{"object":"a"}]),
    ] {
        assert!(parsed(selected(invalid)).is_none());
    }
    let mut items: Vec<Value> = (0..1000).map(|index| json!({"object":format!("item-{index}")})).collect();
    let good = selected(json!(items));
    assert!(matches!(parsed(good.clone()),Some(Selection::Items(items)) if items.len()==1000));
    let mut kv = good;
    kv["bindingEtag"] = json!("binding");
    assert!(parsed(kv).is_none());
    items.push(json!({"object":"extra"}));
    assert!(parsed(selected(json!(items))).is_none());
    for malformed in [
        r#"{"scope":"EXACT","object":"x","object":"y","confirm":true,"allVersions":false}"#,
        r#"{"scope":"SELECTION","objects":[{"object":"x","object":"y"}],"confirm":true,"allVersions":false}"#,
        r#"{"scope":"EXACT","scope":"PREFIX","object":"x","confirm":true,"allVersions":false}"#,
    ] {
        assert!(serde_json::from_str::<Input>(malformed).is_err());
    }
}

#[test]
fn kv_deletion_only_selects_exact_distinct_unversioned_keys() {
    let tag = format!("\"{}\"", "f".repeat(64));
    let make = |items: Value| json!({"scope":"SELECTION","objects":items,"bindingEtag":tag,"confirm":true,"allVersions":false});
    let original = "目录/中文+A%2F: live";
    let valid = make(json!([{"object":original},{"object":"raw/child"}]));
    assert!(matches!(parsed(valid.clone()),Some(Selection::Items(items)) if items.len()==2 && items[0].object==original));
    for key in ["", "/", "dir/", "/entry", "a//b", "a/../b", "a/./b", "a\u{0}b", "a\tb"] {
        assert!(parsed(make(json!([{"object":key}]))).is_none(), "{key:?}");
    }
    for items in [
        json!([{"object":"k","versionId":"null"}]),
        json!([{"object":"k","versionId":Uuid::new_v4()}]),
        json!([{"object":"k"},{"object":"k"}]),
        json!([{"object":"k","bucket":"elsewhere"}]),
        json!([{"object":"k"},{"prefix":"dir/"}]),
    ] {
        assert!(parsed(make(items)).is_none());
    }
    for (key, value) in [
        ("scope", json!("PREFIX")),
        ("scope", json!("EXACT")),
        ("bindingEtag", Value::Null),
        ("bindingEtag", json!("unquoted")),
        ("allVersions", json!(true)),
        ("confirm", json!(false)),
    ] {
        let mut bad = valid.clone();
        bad[key] = value;
        assert!(parsed(bad).is_none());
    }
}

proptest! {
    #[test]
    fn deletion_explicit_version_never_falls_back_to_current(id in ".{0,73}"){
        let body=json!({"scope":"EXACT","object":"a","versionId":id,"allVersions":false,"confirm":true});
        let valid=id=="null"||Uuid::parse_str(&id).is_ok_and(|v|!v.is_nil()&&v.to_string()==id);
        let result=parsed(body);
        prop_assert_eq!(result.is_some(),valid);
        if let Some(Selection::Items(items))=result{
            prop_assert_eq!(items[0].version_id.as_deref(),Some(id.as_str()));
        }
    }

    #[test]
    fn prefix_scope_never_covers_the_root(prefix in ".{0,75}"){
        if !prefix.ends_with('/')||prefix.trim_matches('/').is_empty(){
            let result=parsed(json!({"scope":"PREFIX","prefix":prefix,"confirm":true,"allVersions":true}));
            prop_assert!(result.is_none());
        }
    }
}

#[test]
fn object_deletion_expanded_results_are_not_input_indexed_in_either_order() {
    for items in [
        json!([{"object":"x"},{"prefix":"dir/"}]),
        json!([{"prefix":"dir/"},{"object":"x"}]),
    ] {
        let input = json!({"scope":"BATCH","items":items,"confirm":true,"allVersions":false});
        let Some(Selection::Batch(plan)) = parsed(input) else { panic!("expected batch") };
        assert!(matches!(batch_listing_grant(&plan), Some(Grant::Listing {prefix, versions:false}) if prefix == "dir/"));
    }
}

#[test]
fn object_deletion_batch_preserves_exact_keys_and_rejects_overlaps_before_planning() {
    let batch = |items: Value| json!({"scope":"BATCH","items":items,"confirm":true,"allVersions":false});
    let valid = batch(json!([{"object":"folder/","revision":"rev1"},{"object":"folder/a"},{"prefix":"other/"}]));
    let Some(Selection::Batch(plan)) = parsed(valid) else { panic!("expected batch") };
    assert!(matches!(&plan[0],BatchTarget::Key(item, Some(r)) if item.object=="folder/" && r=="rev1"));
    assert!(matches!(&plan[1],BatchTarget::Key(item, None) if item.object=="folder/a"));
    assert!(matches!(&plan[2],BatchTarget::Scan{prefix,exact:false,versions:false} if prefix=="other/"));
    for items in [
        json!([]),
        json!([{"prefix":"/"}]),
        json!([{"object":"a","prefix":"b/"}]),
        json!([{"prefix":"x/","revision":"x"}]),
        json!([{"object":"x","revision":null}]),
        json!([{"object":"x/a"},{"prefix":"x/"}]),
        json!([{"prefix":"x/y/"},{"prefix":"x/"}]),
        json!([{"object":"x/a"},{"object":"x/a"}]),
        json!([{"prefix":"root"}]),
    ] {
        assert!(parsed(batch(items)).is_none());
    }
}

proptest! {
    #[test]
    fn object_deletion_batch_never_promotes_a_key_to_a_prefix(key in ".{0,1050}") {
        let input=json!({"scope":"BATCH","items":[{"object":key}],"confirm":true,"allVersions":false});
        if let Some(selection)=parsed(input) {
            let Selection::Batch(mut items)=selection else {panic!("unexpected selection")};
            prop_assert_eq!(items.len(),1);
            let Some(BatchTarget::Key(item,None))=items.pop() else {panic!("unexpected scan")};
            prop_assert_eq!(item.object,key);
        }
    }
}

#[test]
fn object_deletion_force_requires_both_confirmations_and_a_non_root_prefix() {
    let force = json!({"scope":"PREFIX","prefix":"sub/","allVersions":true,"confirm":true,"confirmForce":true});
    assert!(matches!(
        parsed(force.clone()),
        Some(Selection::Scan {
            exact: false,
            versions: true,
            ..
        })
    ));
    for (field, value) in [
        ("confirm", json!(false)),
        ("confirmForce", json!(false)),
        ("confirmForce", Value::Null),
        ("allVersions", json!(false)),
        ("prefix", json!("/")),
        ("prefix", json!("")),
    ] {
        let mut request = force.clone();
        request[field] = value;
        assert!(parsed(request).is_none());
    }
}

#[test]
fn object_deletion_batch_multi_prefix_grant_authorizes_every_prefix() {
    use crate::admin::operation::test_support::TestRequest;
    use crate::admin::runtime_sources::{AppContext, ServerContextSlot, publish_test_app_context};
    use rustfs_iam::store::{
        Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;

    let input = json!({
        "scope": "BATCH",
        "items": [{"prefix": "alpha/"}, {"object": "exact-key"}, {"prefix": "beta/"}],
        "confirm": true,
        "allVersions": false
    });
    let Some(Selection::Batch(plan)) = parsed(input) else { panic!("expected multi-prefix batch") };
    let grant = batch_listing_grant(&plan).expect("multi-prefix listing grant");
    let roundtrip: Grant = serde_json::from_slice(&serde_json::to_vec(&grant).unwrap()).unwrap();
    assert!(matches!(
        &roundtrip,
        Grant::Listings(scopes)
            if scopes == &[
                ListingScope { prefix: "alpha/".to_owned(), versions: false },
                ListingScope { prefix: "beta/".to_owned(), versions: false },
            ]
    ));

    crate::app::gating_test_env::run_isolated_root_test("object-deletion-multi-prefix-grant", || async move {
        let dir = tempfile::tempdir().unwrap();
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(dir.path())
            .init_bucket_metadata(true)
            .build()
            .await;
        crate::admin::storage_api::runtime::bootstrap_ctx().set_endpoints(env.endpoint_pools.clone());
        env.make_bucket("deletion-test", false).await;
        ObjectStore::new(env.ecstore.clone())
            .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .unwrap();
        let iam = rustfs_iam::build_iam_sys(env.ecstore.clone()).await.unwrap();
        let user = "multi-prefix-deleter";
        let secret = Uuid::new_v4().to_string();
        let set_prefixes = |prefixes: &[&str]| {
            let iam = iam.clone();
            let prefixes = prefixes.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>();
            async move {
                let policy = json!({
                    "Version": "2012-10-17",
                    "Statement": [{
                        "Effect": "Allow",
                        "Action": ["s3:ListBucket"],
                        "Resource": ["arn:aws:s3:::deletion-test"],
                        "Condition": {"StringLike": {"s3:prefix": prefixes}}
                    }]
                });
                iam.set_policy(user, Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
                    .await
                    .unwrap();
            }
        };
        set_prefixes(&["alpha/*", "beta/*"]).await;
        iam.create_user(
            user,
            &AddOrUpdateUserReq {
                secret_key: secret.clone(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .unwrap();
        iam.policy_db_set(user, UserType::Reg, false, user).await.unwrap();
        let app = Arc::new(AppContext::with_default_interfaces(
            env.ecstore.clone(),
            iam.clone(),
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "test-deletion-root".to_owned(),
            secret_key: Uuid::new_v4().to_string(),
            status: "on".to_owned(),
            ..Default::default()
        }));
        publish_test_app_context(app.clone());
        let slot = ServerContextSlot::new();
        assert!(slot.install(app));

        let build_req = || {
            TestRequest::new(http::Method::GET, "/rustfs/admin/v5/operations/test")
                .extension(slot.clone())
                .credentials(user, &secret, None)
                .console_enabled(true)
                .build()
        };

        let mut req = build_req();
        authenticate_settings_request(&mut req).await.unwrap();
        let admitted = Selection::Batch(plan).grant(&req, "deletion-test").await.unwrap();
        admitted.authorize(&req, "deletion-test").await.unwrap();

        // Revoking list access on the second prefix must fail Grant::authorize.
        set_prefixes(&["alpha/*"]).await;
        let mut req = build_req();
        authenticate_settings_request(&mut req).await.unwrap();
        assert_eq!(
            admitted.authorize(&req, "deletion-test").await.unwrap_err().code(),
            &S3ErrorCode::AccessDenied
        );
    });
}
