// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use crate::storage::storage_api::ecstore_bucket::metadata_sys::{
    init_bucket_metadata_sys,
    test_support::{isolated_store_over_temp_disks, open_store_over_temp_disks},
};
use proptest::prelude::*;
use serde_json::json;
use time::{Duration, OffsetDateTime};

fn node() -> String {
    format!("nodes/{}", "a".repeat(64))
}

fn prepare(value: Value) -> Option<Flush> {
    serde_json::from_value::<Request>(value)
        .ok()?
        .prepare(Uuid::from_u128(1), [1; 32], node())
        .ok()
}

#[tokio::test]
async fn flush_rejects_query_selectors_and_wrong_verb() {
    for (method, path) in [
        (Method::GET, "/rustfs/admin/v5/objectDataCache:flush"),
        (Method::POST, "/rustfs/admin/v5/objectDataCache:flush?bucket=alpha"),
    ] {
        let result = FlushObjectDataCacheV5Handler
            .call(TestRequest::new(method, path).build(), Params::new())
            .await;
        assert!(
            matches!(result, Err(error) if matches!(error.code(),rustfs_s3_types::S3ErrorCode::MethodNotAllowed|rustfs_s3_types::S3ErrorCode::InvalidArgument))
        );
    }
}

#[test]
fn flush_never_broadens_a_malformed_target() {
    assert!(matches!(Scope::parse("ALL"), Ok(Scope::All)));
    assert!(matches!(Scope::parse("buckets/alpha"),Ok(Scope::Bucket(bucket)) if bucket=="alpha"));
    assert!(
        matches!(Scope::parse("buckets/alpha/objects/logs%2F%252F+%20%E9%9B%AA"),Ok(Scope::Object(bucket,key)) if bucket=="alpha" && key=="logs/%2F+ 雪")
    );
    let limit = format!("buckets/alpha/objects/{}a", "%E9%9B%AA".repeat(341));
    assert!(Scope::parse(&limit).is_ok());
    assert!(Scope::parse(&(limit + "b")).is_err());
    for value in [
        json!({}),
        json!({"scope":null}),
        json!({"scope":"ALL","node":null}),
        json!({"scope":"ALL","node":""}),
        json!({"scope":"ALL","node":format!("nodes/{}","b".repeat(64))}),
        json!({"scope":"ALL","requestId":null}),
        json!({"scope":"ALL","requestId":Uuid::nil()}),
        json!({"scope":"ALL","bucket":"alpha"}),
        json!({"scope":{"all":true}}),
    ] {
        assert!(prepare(value).is_none());
    }
    assert!(serde_json::from_str::<Request>(r#"{"scope":"ALL","scope":"buckets/alpha"}"#).is_err());
    for bad in [
        "",
        "all",
        "ALL/",
        "buckets/",
        "buckets/ab",
        "buckets/alpha/",
        "buckets/alpha/objects",
        "buckets/alpha/objects/",
        "buckets/alpha/objects/one/two",
        "buckets/alpha/objects/%",
        "buckets/alpha/objects/%ZZ",
        "buckets/alpha/objects/%ff",
        "buckets/alpha/objects/%00",
        "buckets/alpha/objects/name?x",
        "buckets/alpha/objects/logs#prefix",
    ] {
        assert!(Scope::parse(bad).is_err(), "{bad}");
    }
}

#[tokio::test]
async fn flush_replay_preserves_original_node_and_checks_current_stats_authority() {
    let id = Uuid::new_v4();
    let body = json!({"scope":"buckets/alpha/objects/private+key","requestId":id});
    let flush = prepare(body.clone()).unwrap();
    let key = b"flush-scope-test-key".to_vec();
    let mut row = Receipt::new(&flush, Some(key.clone())).await.unwrap();
    assert!(
        matches!(row.scope(Some(key.clone())).await.unwrap(), Scope::Object(bucket, object) if bucket == "alpha" && object == "private+key")
    );
    let mut changed = serde_json::to_value(&row).unwrap();
    changed["digest"][0] = json!(changed["digest"][0].as_u64().unwrap() ^ 1);
    let rebound: Receipt = serde_json::from_value(changed).unwrap();
    assert!(rebound.scope(Some(key)).await.is_err());
    let now = OffsetDateTime::now_utc();
    assert_eq!(row.render(true, now).unwrap()["metadata"]["state"], "RUNNING");
    let uncertain = row.render(true, now + Duration::minutes(16)).unwrap();
    assert_eq!(uncertain["metadata"]["state"], "UNKNOWN");
    assert_eq!(uncertain["done"], false);
    assert!(uncertain.get("response").is_none());
    let other_node = serde_json::from_value::<Request>(body)
        .unwrap()
        .prepare(flush.key.deployment, flush.key.owner, format!("nodes/{}", "b".repeat(64)))
        .unwrap();
    row.matches(&other_node).unwrap();
    row.matches(&prepare(json!({"scope":"buckets/alpha/objects/private%2Bkey","requestId":id})).unwrap())
        .unwrap();
    for changed in [
        json!({"scope":"ALL","requestId":id}),
        json!({"scope":"buckets/alpha","requestId":id}),
        json!({"scope":"buckets/alpha/objects/private%20key","requestId":id}),
        json!({"scope":"buckets/alpha/objects/private+key","requestId":id,"node":node()}),
    ] {
        assert_eq!(
            row.matches(&prepare(changed).unwrap()).unwrap_err().status_code(),
            Some(StatusCode::CONFLICT)
        );
    }
    row.finish(Some(0));
    let operation = row.render(true, now).unwrap();
    assert_eq!(operation["name"], format!("operations/flush-object-data-cache-{id}"));
    assert_eq!(operation["metadata"]["target"], "objectDataCache");
    assert_eq!(operation["response"], json!({"name":"objectDataCache","node":node(),"entries":"0"}));
    assert_eq!(
        row.render(false, now).unwrap()["response"],
        json!({"name":"objectDataCache","node":node()})
    );
    assert!(!serde_json::to_string(&row).unwrap().contains("private"));
    assert!(!operation.to_string().contains("alpha"));
}

#[tokio::test]
async fn flush_uses_durable_admission_and_only_commits_its_own_revision() {
    let (dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let flush = serde_json::from_value::<Request>(json!({"scope":"ALL","node":node()}))
        .unwrap()
        .prepare(store.id, [4; 32], node())
        .unwrap();
    let key = flush.key;
    let mut fresh = Receipt::new(&flush, None).await.unwrap();
    let original = store.clone();
    let operation = with_config_object_write_lock(original.clone(), key.lock(), move |lock| async move {
        let revision = fresh.save(&original, &lock, None).await.unwrap();
        assert!(fresh.save(&original, &lock, None).await.is_err());
        let (pending, _) = key.read(&original).await.unwrap().unwrap();
        pending.matches(&flush).unwrap();
        assert_eq!(pending.render(true, OffsetDateTime::now_utc()).unwrap()["done"], false);
        fresh.finish(None);
        fresh.save(&original, &lock, Some(revision.clone())).await.unwrap();
        fresh.finish(Some(9));
        assert!(fresh.save(&original, &lock, Some(revision)).await.is_err());
        key.read(&original)
            .await
            .unwrap()
            .unwrap()
            .0
            .render(true, OffsetDateTime::now_utc())
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(operation["response"], json!({"name":"objectDataCache","node":node()}));
    let reopened = open_store_over_temp_disks(&dirs).await;
    init_bucket_metadata_sys(reopened.clone(), Vec::new()).await;
    let (receipt, _) = key.read(&reopened).await.unwrap().unwrap();
    assert_eq!(receipt.render(true, OffsetDateTime::now_utc()).unwrap(), operation);
    assert_eq!(list_ids(reopened.clone(), &key.owner, None, None).await.unwrap().0, vec![key.id]);
    assert!(Key { owner: [5; 32], ..key }.read(&reopened).await.unwrap().is_none());
    assert!(
        Key {
            deployment: Uuid::new_v4(),
            ..key
        }
        .read(&reopened)
        .await
        .is_err()
    );
}

proptest! {
    #[test]
    fn any_object_selector_stays_an_object(segment in ".{0,96}"){
        if let Ok(scope)=Scope::parse(&format!("buckets/alpha/objects/{segment}")){
            let Scope::Object(bucket,key)=scope else {panic!("object selector was broadened")};
            prop_assert_eq!(bucket,"alpha");
            prop_assert!(!segment.contains('/'));
            prop_assert!(!key.is_empty());
            prop_assert_eq!(key,percent_decode_str(&segment).decode_utf8().unwrap());
        }
    }
}
