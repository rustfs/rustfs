// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::{
    isolated_store_over_temp_disks, open_store_over_temp_disks,
};
use http::Method;
use proptest::prelude::*;
use serde_json::json;

fn scope(id: Uuid) -> Scope {
    Scope {
        buckets: vec!["private-example-bucket".into()],
        prefix: Some("private-prefix/".into()),
        all_buckets: false,
        request_id: Some(id.to_string()),
    }
}

fn snapshot(id: Uuid, state: RekeyJobState, failed: u64) -> RekeyJobSnapshot {
    RekeyJobSnapshot {
        job_id: id.to_string(),
        state,
        buckets: vec!["private-example-bucket".to_owned()],
        current_bucket: None,
        scanned: u64::MAX,
        rewrapped: 0,
        already_current: 0,
        not_applicable: 0,
        failed,
    }
}

#[tokio::test]
async fn rekey_never_infers_all_buckets_from_absent_empty_or_ambiguous_input() {
    let request = |body: Value| {
        TestRequest::new(Method::POST, "/rustfs/admin/v5/kms:rekey")
            .header("content-type", "application/json")
            .body(body.to_string())
            .build()
    };
    for (value, valid) in [
        (json!({}), false),
        (json!({"allBuckets":true}), false),
        (json!({"buckets":[]}), false),
        (json!({"buckets":[],"allBuckets":false}), false),
        (json!({"buckets":[],"allBuckets":true}), true),
        (json!({"buckets":["test-one"],"allBuckets":true}), false),
        (json!({"buckets":["test-one"],"allBuckets":false}), true),
        (json!({"buckets":["test-one","test-two"],"prefix":"path/"}), true),
        (json!({"buckets":["test-one","test-one"]}), false),
        (json!({"buckets":["bad/name"]}), false),
        (json!({"buckets":["test-one"],"prefix":null}), false),
        (json!({"buckets":["test-one"],"prefix":"a\0b"}), false),
        (json!({"buckets":["test-one"],"requestId":null}), false),
        (json!({"buckets":["test-one"],"requestId":Uuid::nil()}), false),
        (json!({"buckets":["test-one"],"requestId":Uuid::new_v4()}), true),
        (json!({"buckets":["test-one"],"unknown":true}), false),
    ] {
        let mut req = request(value);
        let result = read_limited_json_body::<Scope>(&mut req, 16 * 1024)
            .await
            .and_then(|input| Record::new(Uuid::new_v4(), [4; 32], &input));
        assert_eq!(result.is_ok(), valid);
    }
    let mut req = TestRequest::new(Method::POST, "/rustfs/admin/v5/kms:rekey?allBuckets=true")
        .header("content-type", "application/json")
        .body(r#"{"buckets":[],"allBuckets":true}"#)
        .build();
    assert!(read_limited_json_body::<Scope>(&mut req, 16 * 1024).await.is_err());
    for raw in [
        r#"{"buckets":[],"buckets":["test-one"],"allBuckets":true}"#,
        r#"{"buckets":[],"allBuckets":false,"allBuckets":true}"#,
    ] {
        assert!(serde_json::from_str::<Scope>(raw).is_err());
    }
}

#[test]
fn rekey_receipts_bind_caller_deployment_and_explicit_scope_without_storing_names() {
    let deployment = Uuid::new_v4();
    let token = Uuid::new_v4();
    let mut input = scope(token);
    let new = |deployment, owner, input: &Scope| Record::new(deployment, [owner; 32], input).unwrap();
    let first = new(deployment, 1, &input);
    assert_eq!(first.id, new(deployment, 1, &input).id);
    assert_ne!(first.id, new(deployment, 2, &input).id);
    assert_ne!(first.id, new(Uuid::new_v4(), 1, &input).id);
    let disk = serde_json::to_string(&first).unwrap();
    assert!(!disk.contains("private-example-bucket") && !disk.contains("private-prefix/"));
    assert!(first.operation([2; 32]).is_err());
    for input in [
        Scope {
            prefix: Some("other/".into()),
            ..scope(token)
        },
        Scope {
            buckets: vec![],
            all_buckets: true,
            ..scope(token)
        },
        Scope {
            buckets: vec!["test-two".into()],
            ..scope(token)
        },
    ] {
        let other = new(deployment, 1, &input);
        assert_eq!(first.id, other.id);
        assert_eq!(first.matches(&other).unwrap_err().code().as_str(), "RequestIdReused");
    }
    input.request_id = None;
    assert_ne!(new(deployment, 1, &input).id, new(deployment, 1, &input).id);
}

#[test]
fn terminal_rekey_views_match_the_live_protocol_and_reject_other_generations() {
    for (state, failed) in [
        (RekeyJobState::Completed, 0),
        (RekeyJobState::Completed, 3),
        (RekeyJobState::Cancelled, 0),
    ] {
        let mut record = Record::new(Uuid::new_v4(), [8; 32], &scope(Uuid::new_v4())).unwrap();
        assert!(record.complete(&snapshot(Uuid::new_v4(), state, failed)).is_err());
        assert!(record.complete(&snapshot(record.id, RekeyJobState::Running, 0)).is_err());
        let live = snapshot(record.id, state, failed);
        record.complete(&live).unwrap();
        let saved = record.operation([8; 32]).unwrap();
        assert_eq!(saved, live_rekey(&live));
        assert!(saved["done"] == true && saved["metadata"]["cancelable"] == false);
        if state == RekeyJobState::Cancelled {
            assert_eq!(saved["error"]["code"], 1);
            assert!(saved.get("response").is_none());
        } else {
            assert_eq!(saved["response"]["progress"]["completed"], u64::MAX.to_string());
            assert_eq!(saved["metadata"]["state"], if failed == 0 { "SUCCEEDED" } else { "PARTIAL" });
        }
        assert!(record.complete(&live).is_err());
    }
}

#[tokio::test]
async fn rekey_reopens_admitted_and_terminal_records_without_restarting_the_worker() {
    let (dirs, store) = isolated_store_over_temp_disks().await;
    let id = Uuid::new_v4();
    let record = Record::new(store.id, [5; 32], &scope(id)).unwrap();
    let admit = |store: Arc<ECStore>, record: Record| {
        with_config_object_write_lock(store.clone(), record.lock(), move |lock| async move { record.admit(&store, &lock).await })
    };
    let rev = admit(store.clone(), record.clone()).await.unwrap().unwrap();
    assert!(admit(store.clone(), record.clone()).await.unwrap().is_err());
    drop(store);
    let reopened = open_store_over_temp_disks(&dirs).await;
    let (pending, readback) = Record::read(&reopened, record.id).await.unwrap().unwrap();
    assert_eq!(readback, rev);
    pending
        .matches(&Record::new(reopened.id, [5; 32], &scope(id)).unwrap())
        .unwrap();
    let unknown = pending.operation([5; 32]).unwrap();
    assert_eq!(unknown["metadata"]["state"], "UNKNOWN");
    assert_eq!(unknown["metadata"]["cancelable"], false);
    assert_eq!(unknown["done"], false);
    assert!(unknown.get("response").is_none());
    let finished = snapshot(record.id, RekeyJobState::Completed, 3);
    pending.finish(reopened.clone(), rev.clone(), &finished).await.unwrap();
    assert!(
        record
            .clone()
            .finish(reopened.clone(), rev, &snapshot(record.id, RekeyJobState::Completed, 0))
            .await
            .is_err()
    );
    drop(reopened);
    let reopened = open_store_over_temp_disks(&dirs).await;
    let (terminal, _) = Record::read(&reopened, record.id).await.unwrap().unwrap();
    assert_eq!(terminal.operation([5; 32]).unwrap(), live_rekey(&finished));
    assert!(terminal.operation([4; 32]).is_err());
}

proptest! {
    #[test]
    fn rekey_prefix_bound_counts_utf8_bytes(length in 0usize..600, extra in 0usize..4) {
        let mut input=scope(Uuid::new_v4());
        input.prefix=Some("桶".repeat(length)+&"x".repeat(extra));
        prop_assert_eq!(input.validate().is_ok(),length*3+extra<=1024);
    }
}
