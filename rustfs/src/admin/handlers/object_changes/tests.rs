// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;
use rustfs_utils::http::{
    AMZ_OBJECT_LOCK_MODE_LOWER, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER, SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP,
    headers::AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER, insert_str,
};

fn protection(change: Value) -> Value {
    json!({"object":"allowed/key","requestId":Uuid::new_v4(),"bindCurrent":true,"change":change})
}

fn valid_protection(input: Value) -> bool {
    serde_json::from_value::<Protection>(input).is_ok_and(|value| Change::Protection(value).target("photos").is_ok())
}

#[test]
fn object_change_accepts_one_exact_lock_edit_and_one_condition() {
    assert!(valid_protection(protection(json!({"legalHoldEnabled":false}))));
    assert!(valid_protection(protection(json!({"clearRetention":true}))));
    assert!(valid_protection(protection(
        json!({"retention":{"mode":"GOVERNANCE","retainUntilTime":"2099-12-01T12:00:00Z"}})
    )));
    for change in [
        json!({}),
        json!({"clearRetention":false}),
        json!({"clearRetention":null}),
        json!({"legalHoldEnabled":true,"clearRetention":true}),
        json!({"retention":["GOVERNANCE","2099-12-01T12:00:00Z"]}),
        json!({"retention":{"mode":"COMPLIANCE","retainUntilTime":"yesterday"}}),
        json!({"retention":{"mode":"UNKNOWN","retainUntilTime":"2099-12-01T12:00:00Z"}}),
    ] {
        assert!(!valid_protection(protection(change.clone())), "{change}");
    }
    for extra in [
        json!({"bindCurrent":false}),
        json!({"bindCurrent":null}),
        json!({"revision":"mixed"}),
        json!({"versionId":null}),
        json!({"versionId":Uuid::nil()}),
        json!({"requestId":""}),
        json!({"bypassGovernanceRetention":true}),
    ] {
        let mut input = protection(json!({"legalHoldEnabled":true}));
        input.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        assert!(!valid_protection(input), "{extra}");
    }
    let mut input = protection(json!({"clearRetention":true}));
    input.as_object_mut().unwrap().remove("bindCurrent");
    assert!(!valid_protection(input.clone()));
    input["revision"] = json!("gen_817");
    input["bypassGovernanceRetention"] = json!(true);
    assert!(valid_protection(input));
}

#[test]
fn object_change_distinguishes_files_folders_and_explicit_overwrite() {
    let mut body = json!({"object":"a","kind":"FILE","requestId":Uuid::new_v4()});
    let parse = |input| {
        serde_json::from_value::<Empty>(input)
            .ok()
            .and_then(|value| Change::Empty(value).target("photos").ok())
    };
    assert_eq!(parse(body.clone()).unwrap().object, "a");
    body["object"] = json!("a/");
    assert!(parse(body.clone()).is_none());
    body["kind"] = json!("FOLDER");
    assert_eq!(parse(body.clone()).unwrap().object, "a/");
    body["ifNoneMatch"] = json!("*");
    assert!(parse(body.clone()).is_some());
    body["writePolicy"] = json!("OVERWRITE");
    assert!(parse(body.clone()).is_none());
    body.as_object_mut().unwrap().remove("ifNoneMatch");
    assert!(parse(body.clone()).is_some());
    for invalid in [json!(null), json!("REPLACE"), json!("")] {
        body["writePolicy"] = invalid;
        assert!(parse(body.clone()).is_none());
    }
}

#[test]
fn object_change_distinguishes_an_explicit_null_version_from_an_omitted_or_invalid_selector() {
    for version in [
        json!("null"),
        json!(Uuid::new_v4()),
        json!(null),
        json!(""),
        json!(Uuid::nil()),
        json!("current"),
    ] {
        let valid = version == "null" || version.as_str().and_then(canonical_id).is_some();
        let raw = json!({"object":"key","versionId":version,"requestId":Uuid::new_v4(),"headRevision":"new","revision":"old"});
        let accepted =
            serde_json::from_value::<Restore>(raw).is_ok_and(|restore| Change::Restore(restore).target("photos").is_ok());
        assert_eq!(accepted, valid);
    }
}

#[test]
fn protection_token_ignores_hidden_values_and_rejects_a_new_generation() {
    let edit: Protection = serde_json::from_value(protection(json!({"legalHoldEnabled":true}))).unwrap();
    let bucket = Uuid::new_v4();
    let mut info = StorageObjectInfo {
        data_dir: Some(Uuid::new_v4()),
        ..Default::default()
    };
    let token = edit.token(bucket, &info).unwrap();
    Arc::make_mut(&mut info.user_defined).insert(AMZ_OBJECT_LOCK_MODE_LOWER.to_owned(), "GOVERNANCE".to_owned());
    assert_eq!(edit.token(bucket, &info).unwrap(), token);
    insert_str(
        Arc::make_mut(&mut info.user_defined),
        SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP,
        "2026-12-01T12:00:00Z".to_owned(),
    );
    let updated = edit.token(bucket, &info).unwrap();
    assert_ne!(updated, token);
    info.data_dir = Some(Uuid::new_v4());
    assert_ne!(edit.token(bucket, &info).unwrap(), updated);
}

#[test]
fn object_recovery_never_infers_success_from_the_key_or_etag() {
    let attempt = Uuid::new_v4();
    let mut info = StorageObjectInfo {
        name: "key".into(),
        etag: Some("same".into()),
        ..Default::default()
    };
    let suffix = "admin-publication-id";
    assert!(verify_attempt(&info, suffix, attempt).is_err());
    insert_str(Arc::make_mut(&mut info.user_defined), suffix, attempt.to_string());
    verify_attempt(&info, suffix, attempt).expect("original publication");
    assert!(verify_attempt(&info, suffix, Uuid::new_v4()).is_err());
    assert!(verify_attempt(&info, "admin-protection-id", attempt).is_err());
    Arc::make_mut(&mut info.user_defined).insert("x-minio-internal-admin-publication-id".into(), Uuid::new_v4().to_string());
    assert!(verify_attempt(&info, suffix, attempt).is_err());
    assert_eq!(terminal_failure(&S3ErrorCode::PreconditionFailed), Some("PreconditionFailed"));
    assert_eq!(terminal_failure(&S3ErrorCode::ServiceUnavailable), None);
}

#[test]
#[serial_test::serial]
fn object_change_write_only_legal_hold_redacts_both_sections_and_preserves_explicit_denials() {
    use crate::admin::operation::test_support::TestRequest;
    use crate::admin::runtime_sources::{AppContext, ServerContextSlot};
    use crate::admin::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use rustfs_iam::store::{
        Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;

    crate::app::gating_test_env::run_large_stack_test("write-only-protection", || async {
        let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        store.make_bucket("photos", &MakeBucketOptions::default()).await.unwrap();
        ObjectStore::new(store.clone())
            .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .unwrap();
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.unwrap();
        let user = "hold-editor";
        let credentials = AddOrUpdateUserReq {
            secret_key: Uuid::new_v4().to_string(),
            policy: None,
            status: AccountStatus::Enabled,
        };
        iam.create_user(user, &credentials).await.unwrap();
        let policy = json!({"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":["s3:PutObjectLegalHold","s3:PutObject"],"Resource":"arn:aws:s3:::photos/allowed/*"},
            {"Effect":"Deny","Action":["s3:GetObject","s3:GetObjectRetention","s3:GetObjectLegalHold","s3:PutObjectRetention","s3:BypassGovernanceRetention"],"Resource":"arn:aws:s3:::photos/*"},
            {"Effect":"Deny","Action":"s3:PutObjectLegalHold","Resource":"arn:aws:s3:::photos/allowed/denied"}
        ]});
        iam.set_policy(user, Policy::parse_config(policy.to_string().as_bytes()).unwrap())
            .await
            .unwrap();
        iam.policy_db_set(user, UserType::Reg, false, user).await.unwrap();
        let app = Arc::new(AppContext::with_default_interfaces(
            store.clone(),
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "hold-test-root".into(),
            secret_key: Uuid::new_v4().to_string(),
            status: "on".into(),
            ..Default::default()
        }));
        let slot = ServerContextSlot::new();
        assert!(slot.install(app));
        let mut req = TestRequest::new(Method::POST, "/rustfs/admin/buckets/photos/objects:updateProtection")
            .extension(slot)
            .credentials(user, &credentials.secret_key, None)
            .build();
        authenticate_settings_request(&mut req).await.unwrap();
        let target = ObjectRef {
            bucket: "photos".into(),
            object: "allowed/key".into(),
            version_id: None,
        };
        let hold: Protection = serde_json::from_value(protection(json!({"legalHoldEnabled":true}))).unwrap();
        let write = hold
            .authorize(&req, &target)
            .await
            .expect("the selected edit alone is authorized");
        let mut opts = StorageObjectOptions::default();
        apply_bucket_generation_guard(&write, &target.bucket, &mut opts).unwrap();
        let denied = ObjectRef {
            object: "allowed/denied".to_owned(),
            ..target.clone()
        };
        let mut denied_input = protection(json!({"legalHoldEnabled":true}));
        denied_input["object"] = json!(&denied.object);
        let blocked: Protection = serde_json::from_value(denied_input).unwrap();
        assert!(matches!(blocked.authorize(&req, &denied).await, Err(e) if e.code() == &S3ErrorCode::AccessDenied));
        let clear: Protection = serde_json::from_value(protection(json!({"clearRetention":true}))).unwrap();
        assert!(matches!(clear.authorize(&req, &target).await, Err(e) if e.code() == &S3ErrorCode::AccessDenied));
        let ctx = Context {
            req,
            target,
            store,
            incarnation: opts.expected_bucket_incarnation_id.unwrap(),
        };
        let mut info = StorageObjectInfo::default();
        let metadata = Arc::make_mut(&mut info.user_defined);
        metadata.insert(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER.to_owned(), "ON".into());
        metadata.insert(AMZ_OBJECT_LOCK_MODE_LOWER.to_owned(), "COMPLIANCE".into());
        metadata.insert(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_owned(), "2099-12-01T12:00:00Z".into());
        let value = hold
            .render(&ctx, json!({"object":"allowed/key","revision":"opaque"}), Some(&info))
            .await
            .unwrap();
        assert_eq!(value["legalHold"], json!({"state":"PERMISSION_DENIED","canEdit":true}));
        assert_eq!(value["retention"], json!({"state":"PERMISSION_DENIED"}));
        assert!(value.get("legalHoldEnabled").is_none());
        assert!(value.get("retentionValue").is_none());
    });
}

proptest! {
    #[test]
    fn object_change_rejects_non_wildcard_creation_conditions(condition in ".{0,135}") {
        let raw = json!({"object":"a","kind":"FILE","ifNoneMatch":condition,"requestId":Uuid::new_v4()});
        let input: Empty = serde_json::from_value(raw).unwrap();
        prop_assert_eq!(input.validate().is_ok(), condition == "*");
    }

    #[test]
    fn object_change_never_treats_an_opaque_head_condition_as_a_version_id(value in ".{0,140}") {
        let raw = json!({"object":"key","versionId":value,"headRevision":"literal","requestId":Uuid::new_v4()});
        let input: Restore = serde_json::from_value(raw).unwrap();
        if Change::Restore(input).target("photos").is_ok() {
            prop_assert!(value == "null" || Uuid::try_parse(&value).is_ok_and(|id| !id.is_nil() && id.to_string() == value));
        }
    }
}
