// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

fn fixture() -> (Target, DeleteResidueInspection) {
    let target = Target {
        bucket: "residue-assets".into(),
        incarnation: Uuid::new_v4(),
        object: "subdir/exact + %2F/".into(),
        pool: format!("pools/{}", "a".repeat(64)),
        set: 1,
        transaction: Uuid::new_v4(),
    };
    let report = serde_json::from_value(json!({
        "bucket": target.bucket,
        "object": target.object,
        "pool": 2,
        "set": target.set,
        "incarnation": target.incarnation,
        "complete": true,
        "reason": "discard_eligible",
        "participants": [{"slot":0,"diskId":"private-drive","discovery":"complete"}],
        "transactions": [{
            "id": target.transaction,
            "copies": [
                {"slot":0,"state":"absent","backupPresent":false,"journalPresent":false},
                {"slot":1,"state":"legacy_ambiguous","backupPresent":true,"fingerprint":"private-copy"}
            ]
        }],
        "fingerprint": "f".repeat(64),
        "reclaimed": 0,
    }))
    .unwrap();
    (target, report)
}

#[test]
fn residue_list_hides_keys_and_internal_evidence_while_details_preserve_literal_keys() {
    let (target, report) = fixture();
    let summary = target.projection("opaque", &report, false);
    assert_eq!(
        summary,
        json!({
            "name":"deleteResidues/opaque", "pool":target.pool, "set":1,
            "reason":"DISCARD_ELIGIBLE", "discardable":true, "fingerprint":"f".repeat(64)
        })
    );
    let mut detail = target.projection("opaque", &report, true);
    assert_eq!(
        detail.as_object_mut().unwrap().remove("object"),
        Some(json!({
            "bucket":"residue-assets","object":"subdir/exact + %2F/"
        }))
    );
    assert_eq!(detail, summary);
}

#[test]
fn residue_progress_uses_static_reasons_and_never_grants_partial_discard() {
    let (target, mut report) = fixture();
    for (raw, reason) in [
        ("bucket_protected", "BUCKET_PROTECTED"),
        ("conflicting_history", "CONFLICTING_HISTORY"),
        ("unsafe_layout", "UNSAFE_LAYOUT"),
        ("current_object_present", "CURRENT_OBJECT_PRESENT"),
        ("no_legacy_residue", "NO_LEGACY_RESIDUE"),
        ("work_limit", "WORK_LIMIT"),
        ("incomplete", "INCOMPLETE"),
        ("unrecognized /data/path", "INCOMPLETE"),
    ] {
        report.reason = raw.into();
        let view = target.projection("opaque", &report, false);
        assert_eq!(view["reason"], reason);
        assert_eq!(view["discardable"], false);
        assert!(view.get("fingerprint").is_none());
    }
    report.reason = "discard_eligible".into();
    report.complete = false;
    assert!(fingerprint(&report).is_none());
    report.complete = true;
    report.fingerprint = Some("broken".into());
    assert!(fingerprint(&report).is_none());
    report.fingerprint = None;
    assert!(fingerprint(&report).is_none());
}

#[test]
fn residue_generation_excludes_replacements_and_new_bucket_incarnations() {
    let (target, mut report) = fixture();
    assert!(target.matches(&report, 2));
    assert!(!target.matches(&report, 1));
    report.set += 1;
    assert!(!target.matches(&report, 2));
    report.set -= 1;
    report.incarnation = Uuid::new_v4().to_string();
    assert!(!target.matches(&report, 2));
    report.incarnation = target.incarnation.to_string();
    report.object.push('x');
    assert!(!target.matches(&report, 2));
    report.object.pop();
    report.transactions[0].id = Uuid::new_v4().to_string();
    assert!(!target.matches(&report, 2));
    report.transactions.clear();
    assert!(!target.matches(&report, 2));
}

#[test]
fn physical_siblings_and_repeated_drives_have_one_representative() {
    let (target, mut report) = fixture();
    assert_eq!(representative(&report), Some((1, target.transaction)));
    let mut sibling = report.transactions[0].clone();
    let id = Uuid::new_v4();
    sibling.id = id.to_string();
    sibling.copies[0].journal_present = Some(true);
    report.transactions.push(sibling);
    assert_eq!(representative(&report), Some((0, id)));
    report.transactions.reverse();
    assert_eq!(representative(&report), Some((0, id)));
    report.transactions.clear();
    assert_eq!(representative(&report), None);
}

#[test]
fn residue_continuation_keeps_prior_incomplete_coverage_across_buckets() {
    let mut position = Position::default();
    let cursor = Uuid::new_v4();
    position.advance(Some(cursor), 1);
    assert_eq!(position.cursor, Some(cursor));
    assert_eq!(position.bucket, 0);
    let mut position: Position = serde_json::from_value(serde_json::to_value(position).unwrap()).unwrap();
    position.advance(None, 1);
    position.advance(None, 0);
    assert_eq!(position.bucket, 2);
    assert!(position.cursor.is_none());
    assert!(position.incomplete);
}

#[test]
fn delete_residue_inputs_reject_aliases_nulls_and_duplicate_selectors() {
    assert_eq!(bucket_filter(r#"bucket = "residue-assets""#).unwrap(), "residue-assets");
    for invalid in [
        "",
        "bucket=photos",
        "bucket=null",
        r#"bucket="foo/bar""#,
        r#"key="photos""#,
        r#"bucket="photos" OR true"#,
    ] {
        assert!(bucket_filter(invalid).is_err());
    }
    for invalid in [
        "bucket=photos",
        "filter=x&filter=y",
        "pageToken=a&pageToken=b",
        "pageSize=0&pageSize=1",
        "filter=%ff",
    ] {
        assert!(parse_query::<ListQuery>(Some(invalid)).is_err());
    }
    let proof = "0".repeat(64);
    assert!(serde_json::from_value::<Discard>(json!({"expectedFingerprint":proof})).is_ok());
    assert!(serde_json::from_value::<Discard>(json!({"expectedFingerprint":proof,"requestId":Uuid::new_v4()})).is_ok());
    for invalid in [
        json!({"fingerprint":proof}),
        json!({"expectedFingerprint":proof,"requestId":null}),
        json!({"expectedFingerprint":proof,"requestId":Uuid::nil()}),
        json!({"expectedFingerprint":proof,"force":true}),
        json!({"expectedFingerprint":proof,"bucket":"other-bucket"}),
    ] {
        assert!(serde_json::from_value::<Discard>(invalid).is_err());
    }
}

proptest! {
    #[test]
    fn delete_residue_fingerprint_and_filter_boundaries(value in ".{0,128}", width in 0..130usize) {
        prop_assert_eq!(valid_fingerprint(&"a".repeat(width)), width == 64);
        prop_assert!(!valid_fingerprint(&"A".repeat(width)));
        let q = format!("bucket={}", serde_json::to_string(&value).unwrap());
        if let Ok(bucket) = bucket_filter(&q) {
            prop_assert_eq!(bucket, value);
        }
        let extra = format!("{q} OR true");
        prop_assert!(bucket_filter(&extra).is_err());
    }
}

#[test]
#[serial_test::serial]
fn delete_residue_scope_follows_the_filter_and_sealed_object() {
    use crate::admin::operation::test_support::TestRequest;
    use crate::admin::runtime_sources::{AppContext, ServerContextSlot};
    use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
    use rustfs_iam::store::{
        Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;

    crate::app::gating_test_env::run_large_stack_test("residue-scope", || async {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        ObjectStore::new(store.clone())
            .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .unwrap();
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.unwrap();
        let user = "residue-operator";
        let input = AddOrUpdateUserReq {
            secret_key: Uuid::new_v4().to_string(),
            policy: None,
            status: AccountStatus::Enabled,
        };
        iam.create_user(user, &input).await.unwrap();
        let policy = json!({"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":"admin:Heal","Resource":"*"},
            {"Effect":"Deny","Action":"admin:Heal","Resource":["arn:aws:s3:::denied-bucket/*","arn:aws:s3:::residue-assets/private/*"]}
        ]});
        iam.set_policy(user, Policy::parse_config(policy.to_string().as_bytes()).unwrap())
            .await
            .unwrap();
        iam.policy_db_set(user, UserType::Reg, false, user).await.unwrap();
        let slot = ServerContextSlot::new();
        let app = Arc::new(AppContext::with_default_interfaces(
            store,
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "residue-fixture-root".into(),
            secret_key: Uuid::new_v4().to_string(),
            status: "on".into(),
            ..Default::default()
        }));
        assert!(slot.install(app));
        let request = |method, path: &'static str| {
            TestRequest::new(method, path)
                .header("host", "localhost")
                .extension(slot.clone())
                .credentials(user, &input.secret_key, None)
                .build()
        };
        let list = request(Method::GET, "/rustfs/admin/v5/deleteResidues?filter=bucket%3D%22denied-bucket%22");
        heal_caller(&list, AdminResourceScope::bucket("")).await.unwrap();
        let err = ListDeleteResiduesV5Handler.call(list, Params::new()).await.unwrap_err();
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

        let mut router = matchit::Router::new();
        router.insert("/{residue}", ()).unwrap();
        let (mut target, _) = fixture();
        target.object = "private/item".into();
        for (method, handler) in [
            (Method::GET, &GetDeleteResidueV5Handler as &dyn Operation),
            (Method::POST, &DiscardDeleteResidueV5Handler),
        ] {
            let req = request(method, "/rustfs/admin/v5/deleteResidues/opaque");
            heal_caller(&req, AdminResourceScope::bucket(&target.bucket)).await.unwrap();
            let encoded = format!("/{}", names(&req).unwrap().encode(&target).unwrap());
            let err = handler.call(req, router.at(&encoded).unwrap().params).await.unwrap_err();
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
        }
    });
}

#[test]
fn exact_observation_rejects_duplicate_and_ambiguous_targets() {
    let key = exact_object(Some("bucket=photos&object=a%2Fb%2Bc&pool=0&set=1")).unwrap();
    assert_eq!(key.object, "a/b+c");
    assert_eq!(key.pool, 0);
    assert_eq!(key.set, 1);
    for bad in [
        "bucket=photos&object=x&pool=1",
        "bucket=photos&object=a&object=b&pool=0&set=1",
        "bucket=photos&object=%2Fa&pool=0&set=0",
        "bucket=photos&object=a&pool=-1&set=1",
    ] {
        assert!(exact_object(Some(bad)).is_err(), "{bad}");
    }
}

proptest! {
    #[test]
    fn exact_residue_decodes_only_one_key(key in "[a-zA-Z0-9+%=]{1,120}", slot in 0usize..128) {
        let query = format!("bucket=photos&object={}&pool={slot}&set=1",urlencoding::encode(&key));
        let parsed = exact_object(Some(&query)).unwrap();
        prop_assert_eq!(parsed.object,key);
        prop_assert_eq!(parsed.pool,slot);
    }
}
