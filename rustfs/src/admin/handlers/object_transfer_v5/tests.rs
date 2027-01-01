// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::MAX_RECORD_BYTES;
use proptest::prelude::*;

fn input() -> Value {
    json!({
        "source":{"bucket":"photos-old", "object":"年 +%2F/文档", "versionId":"null"},
        "destination":{"bucket":"photos-new", "object":"to/+ %2F"}, "mode":"MOVE"
    })
}

fn record() -> Receipt {
    Receipt {
        version: 1,
        key: Key {
            deployment: Uuid::new_v4(),
            owner: [255; 32],
            id: Uuid::new_v4(),
        },
        plan: serde_json::from_value(input()).unwrap(),
        size: 1,
        source_bucket: Uuid::new_v4(),
        destination_bucket: Uuid::new_v4(),
        source_revision: [128; 32],
        destination_body: None,
        destination_version: None,
        upload_id: None,
        state: State::Pending,
        created: OffsetDateTime::now_utc(),
        finished: None,
    }
}

#[test]
#[serial_test::serial]
fn object_transfer_denies_an_unauthorized_replay_while_the_attempt_is_locked() {
    use crate::admin::operation::test_support::TestRequest;
    use crate::admin::runtime_sources::{AppContext, ServerContextSlot};
    use crate::admin::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use rustfs_iam::store::{
        Store as _,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};

    crate::app::gating_test_env::run_large_stack_test("transfer-denied-replay", || async {
        let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        let plan: Plan = serde_json::from_value(input()).unwrap();
        for bucket in [&plan.source.bucket, &plan.destination.bucket] {
            store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        }
        ObjectStore::new(store.clone())
            .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .unwrap();
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.unwrap();
        let user = "transfer-no-access";
        let credentials = AddOrUpdateUserReq {
            secret_key: Uuid::new_v4().to_string(),
            policy: None,
            status: AccountStatus::Enabled,
        };
        iam.create_user(user, &credentials).await.unwrap();
        let app = Arc::new(AppContext::with_default_interfaces(
            store.clone(),
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "transfer-fixture-root".into(),
            secret_key: Uuid::new_v4().to_string(),
            status: "on".into(),
            ..Default::default()
        }));
        let slot = ServerContextSlot::new();
        assert!(slot.install(app));
        let id = Uuid::new_v4();
        let request = || {
            TestRequest::new(Method::POST, format!("/rustfs/admin/v5/objectTransfers?requestId={id}"))
                .header("content-type", "application/json")
                .extension(slot.clone())
                .credentials(user, &credentials.secret_key, None)
                .body(input().to_string())
                .build()
        };
        let mut original = request();
        authenticate_settings_request(&mut original).await.unwrap();
        let key = Key::new(&original, &store, id).unwrap();
        let replay = request();
        with_config_object_write_lock(store.clone(), key.lock(), move |_| async move {
            let error = CreateObjectTransferV5Handler.call(replay, Params::new()).await.unwrap_err();
            assert_eq!(error.code(), &S3ErrorCode::AccessDenied, "{error}");
            assert!(key.read(&store).await.unwrap().is_none());
        })
        .await
        .unwrap();
    });
}

#[test]
fn object_transfer_preserves_literal_keys_and_forbids_destination_selection_and_overwrite() {
    let plan: Plan = serde_json::from_value(input()).unwrap();
    plan.validate().unwrap();
    assert_eq!(
        plan.source.encoded_path(),
        "/photos-old/%E5%B9%B4%20%2B%252F/%E6%96%87%E6%A1%A3?versionId=null"
    );
    assert_eq!(plan.destination.encoded_path(), "/photos-new/to/%2B%20%252F");
    for key in ["overwrite", "endpoint", "forceDelete", "requestId"] {
        let mut value = input();
        value[key] = json!(true);
        assert!(serde_json::from_value::<Plan>(value).is_err());
    }
    for value in [
        json!({"versionId":null}),
        json!({"versionId":"null"}),
        json!({"versionId":Uuid::new_v4()}),
        json!({"object":"folder/"}),
    ] {
        let mut body = input();
        body["destination"]
            .as_object_mut()
            .unwrap()
            .extend(value.as_object().unwrap().clone());
        assert!(!serde_json::from_value::<Plan>(body).is_ok_and(|plan| plan.validate().is_ok()));
    }
    let mut body = input();
    body["destination"] = json!({"bucket":"photos-old","object":"年 +%2F/文档"});
    assert!(serde_json::from_value::<Plan>(body).unwrap().validate().is_err());
    for bad in [
        json!(["photos-old", "some-key"]),
        json!({"bucket":"photos-old","object":"test","versionId":null}),
    ] {
        let mut body = input();
        body["source"] = bad;
        assert!(serde_json::from_value::<Plan>(body).is_err());
    }
}

#[test]
fn object_transfer_binds_deployment_caller_id_and_all_input_fields() {
    let row = record();
    row.validate(row.key).unwrap();
    for key in [
        Key {
            deployment: Uuid::new_v4(),
            ..row.key
        },
        Key {
            owner: [1; 32],
            ..row.key
        },
        Key {
            id: Uuid::new_v4(),
            ..row.key
        },
    ] {
        assert_ne!(key.lock(), row.key.lock());
        assert!(row.validate(key).is_err());
    }
    for change in ["mode", "source", "destination", "etag"] {
        let mut changed = row.plan.clone();
        match change {
            "mode" => changed.mode = Mode::Copy,
            "source" => changed.source.version_id = None,
            "destination" => changed.destination.object.push(' '),
            _ => changed.expected_source_content_etag = Some("aabbcc".into()),
        }
        assert!(changed != row.plan);
    }
    let id = row.key.id;
    assert!(parse_query::<Query>(Some(&format!("requestId={id}&requestId={id}"))).is_err());
    assert!(parse_query::<Query>(Some(&format!("requestId={id}&overwrite=true"))).is_err());
    assert!(parse_query::<Query>(None).is_err());
}

#[test]
fn object_transfer_unbound_receipt_preserves_the_original_record_shape() {
    let row = record();
    let stored = serde_json::to_value(&row).unwrap();
    assert!(stored["plan"].is_object());
    assert!(stored["plan"].get("sourceRevision").is_none());
    assert!(stored["plan"].get("destinationBucketEtag").is_none());
    assert!(serde_json::from_value::<Receipt>(stored).unwrap() == row);
}

#[test]
fn object_transfer_receipt_fits_full_length_keys_and_round_trips_the_selected_generation() {
    let mut row = record();
    row.plan.source.bucket = "a".repeat(63);
    row.plan.destination.bucket = "b".repeat(63);
    row.plan.source.object = "a".repeat(1024);
    row.plan.destination.object = "字".repeat(341) + "+";
    row.plan.source.version_id = Some(Uuid::new_v4().to_string());
    row.plan.expected_source_content_etag = Some("\"".repeat(128));
    row.plan.source_revision = Some("a".repeat(64));
    row.plan.destination_bucket_etag = Some(format!("\"{}\"", "b".repeat(64)));
    row.size = 5 * 1024_u64.pow(4);
    row.upload_id = Some("a".repeat(128));
    row.destination_version = Some(Uuid::new_v4().to_string());
    row.destination_body = Some(Uuid::new_v4());
    row.state = State::DeleteUnconfirmed;
    row.finished = Some(row.created);
    let bytes = serde_json::to_vec(&row).unwrap();
    assert!(bytes.len() <= MAX_RECORD_BYTES, "{}", bytes.len());
    let decoded: Receipt = serde_json::from_slice(&bytes).unwrap();
    decoded.validate(row.key).unwrap();
    assert!(decoded == row);
}

#[test]
fn object_transfer_never_reports_an_unconfirmed_move_as_success_or_requests_another_copy() {
    let mut row = record();
    for state in [
        State::Pending,
        State::Publishing,
        State::Aborting,
        State::Copied,
        State::Deleting,
    ] {
        row.state = state;
        let op = row.render().unwrap();
        assert_eq!(op["done"], false);
        assert!(op.get("response").is_none() && op.get("error").is_none());
    }
    row.finished = Some(row.created);
    row.state = State::Retained;
    let op = row.render().unwrap();
    assert_eq!(op["done"], true);
    assert_eq!(op["metadata"]["state"], "PARTIAL");
    assert_eq!(op["response"]["state"], "COPIED_SOURCE_RETAINED");
    assert_eq!(op["response"]["steps"][0], json!({"step":"COPY","state":"SUCCEEDED"}));
    assert_eq!(op["response"]["steps"][1]["retryable"], false);
    assert_eq!(op["response"]["source"], input()["source"]);
    row.state = State::DeleteUnconfirmed;
    assert_eq!(row.render().unwrap()["response"]["state"], "COPIED_DELETE_UNCONFIRMED");
    row.state = State::Complete;
    assert_eq!(row.render().unwrap()["response"]["state"], "MOVED");
    row.plan.mode = Mode::Copy;
    assert_eq!(row.render().unwrap()["response"]["state"], "COPIED");
    for state in [State::Conflict, State::Failed, State::Unconfirmed] {
        row.state = state;
        let op = row.render().unwrap();
        assert_eq!(op["metadata"]["state"], "FAILED");
        assert!(op.get("response").is_none() && op.get("error").is_some());
    }
}

proptest! {
    #[test]
    fn object_transfer_never_treats_a_bad_version_as_current(version in ".{0,72}") {
        let mut body = input();
        body["source"]["versionId"] = json!(version);
        let accepted = serde_json::from_value::<Plan>(body).is_ok_and(|plan| plan.validate().is_ok());
        let expected = version == "null" || Uuid::parse_str(&version).is_ok_and(|id| !id.is_nil() && id.to_string() == version);
        prop_assert_eq!(accepted, expected);
    }

    #[test]
    fn object_transfer_part_ranges_fit_the_native_multipart_limits(size in prop_oneof![1u64..=5 * 1024_u64.pow(4), any::<u64>()]) {
        let max = 5 * 1024_u64.pow(3);
        match multipart::part_size(size) {
            Ok(chunk) => {
                prop_assert!((5 * 1024 * 1024..=max).contains(&chunk));
                prop_assert!(size.div_ceil(chunk) <= 10_000);
                prop_assert!(size <= max * 10_000);
            }
            Err(_) => prop_assert!(size > max * 10_000),
        }
    }
}

#[test]
fn transfer_binds_source_and_destination_conditions_without_treating_them_as_etags() {
    let base: Plan = serde_json::from_value(input()).expect("plain transfer");
    for field in ["sourceRevision", "destinationBucketEtag"] {
        let mut body = input();
        body[field] = json!("generation-1");
        let guarded: Plan = serde_json::from_value(body.clone()).expect("conditional transfer");
        guarded.validate().expect("opaque condition");
        assert!(guarded != base);
        assert_eq!(guarded.expected_source_content_etag, base.expected_source_content_etag);
        for malformed in [json!(null), json!(""), json!("a ".repeat(100)), json!(1)] {
            body[field] = malformed;
            assert!(!serde_json::from_value::<Plan>(body.clone()).is_ok_and(|plan| plan.validate().is_ok()));
        }
    }
}
