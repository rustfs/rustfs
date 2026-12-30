// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;
use rustfs_s3_types::s3_error;

fn body() -> Value {
    json!({"reason":"reset stale usage view","etag":format!("\"{}\"", "a".repeat(64)),"requestId":Uuid::new_v4(),"validateOnly":false})
}

fn prepare(body: Value, kind: Kind) -> Option<Reset> {
    serde_json::from_value::<Request>(body)
        .ok()?
        .prepare(kind, Uuid::from_u128(1), [2; 32])
        .ok()
}

#[tokio::test]
async fn scanner_resets_reject_reads_and_query_overrides_before_admission() {
    use crate::admin::operation::test_support::TestRequest;
    for handler in [&ResetScannerCycleV5Handler as &dyn Operation, &ResetScannerUsageV5Handler] {
        for (method, path) in [
            (Method::GET, "/rustfs/admin/v5/scanner:resetCycle"),
            (Method::POST, "/rustfs/admin/v5/scanner:resetUsage?validateOnly=true"),
        ] {
            let req = TestRequest::new(method, path).build();
            let result = handler.call(req, Params::new()).await;
            assert!(
                matches!(result,Err(error) if matches!(error.code(),rustfs_s3_types::S3ErrorCode::MethodNotAllowed|rustfs_s3_types::S3ErrorCode::InvalidArgument))
            );
        }
    }
}

#[test]
fn scanner_reset_requests_require_method_specific_fields_and_canonical_values() {
    let mut usage = body();
    assert!(prepare(usage.clone(), Kind::Usage).is_some());
    assert!(prepare(usage.clone(), Kind::Cycle).is_none());
    for (field, value) in [
        ("etag", json!("abc")),
        ("reason", json!("  ")),
        ("reason", json!("bad\nvalue")),
        ("reason", json!("另".repeat(171))),
        ("requestId", json!(Uuid::nil())),
        ("requestId", Value::Null),
        ("validateOnly", Value::Null),
        ("validateOnly", json!("true")),
        ("mode", json!("full-rebuild")),
    ] {
        let mut invalid = usage.clone();
        invalid[field] = value;
        assert!(prepare(invalid, Kind::Usage).is_none(), "{field}");
    }
    usage.as_object_mut().unwrap().remove("validateOnly");
    assert!(prepare(usage.clone(), Kind::Usage).is_none());
    assert!(prepare(usage.clone(), Kind::Cycle).is_some());
    usage.as_object_mut().unwrap().remove("requestId");
    usage["reason"] = json!("x".repeat(512));
    assert!(prepare(usage, Kind::Cycle).is_some());
    assert!(serde_json::from_str::<Request>(r#"{"etag":"","reason":"a","reason":"b"}"#).is_err());
}

#[test]
fn scanner_reset_receipt_binds_owner_action_generation_and_input_without_storing_reason() {
    let payload = body();
    let usage = prepare(payload.clone(), Kind::Usage).unwrap();
    let row = Receipt::new(&usage);
    let encoded = serde_json::to_string(&row).unwrap();
    assert!(!encoded.contains("reset stale usage view"));
    let mut restored: Receipt = serde_json::from_str(&encoded).unwrap();
    let admitted = restored.replay(&usage).unwrap();
    assert_eq!(admitted["done"], false);
    assert!(admitted.get("response").is_none() && admitted.get("error").is_none());
    for (field, value) in [
        ("etag", json!(format!("\"{}\"", "b".repeat(64)))),
        ("reason", json!("changed")),
        ("validateOnly", json!(true)),
    ] {
        let mut different = payload.clone();
        different[field] = value;
        let other = prepare(different, Kind::Usage).unwrap();
        assert!(other.key == usage.key);
        assert!(restored.replay(&other).is_err());
    }
    let id = Uuid::try_parse(payload["requestId"].as_str().unwrap()).unwrap();
    assert!(Key::derive(Uuid::from_u128(1), [2; 32], Kind::Cycle, id) != usage.key);
    assert!(Key::derive(Uuid::from_u128(1), [3; 32], Kind::Usage, id) != usage.key);
    assert!(Key::derive(Uuid::from_u128(2), [2; 32], Kind::Usage, id) != usage.key);
    restored.finish(Ok(Outcome::Usage));
    let result = restored.replay(&usage).unwrap();
    assert_eq!(result["name"], admitted["name"]);
    assert_eq!(result["response"]["state"], "COMPLETED");
    assert_eq!(result["done"], true);
    assert!(result.get("error").is_none());
    assert!(!result.to_string().contains("reset stale usage view"));
}

#[test]
fn scanner_usage_receipt_replays_the_actual_fence_and_rejects_unrelated_paths() {
    let usage = prepare(body(), Kind::Usage).unwrap();
    let mut row = Receipt::new(&usage);
    let reset = json!({"status":"reset","mode":"full-rebuild","usage_state":"bootstrap-pending",
        "leader_epoch":42,"next_cycle":101,"reset_paths":["buckets/.usage.v2.json","buckets/.usage.json.bkp"]});
    row.finish(Ok(Outcome::UsageReset(serde_json::from_value(reset.clone()).unwrap())));
    let mut stored = serde_json::to_value(&row).unwrap();
    assert_eq!(stored["version"], 2);
    let restored: Receipt = serde_json::from_value(stored.clone()).unwrap();
    restored.validate(usage.key).unwrap();
    let result = restored.replay(&usage).unwrap();
    assert_eq!(result["response"]["reset"], reset);
    assert_eq!(result["response"]["state"], "COMPLETED");
    stored["outcome"]["UsageReset"]["reset_paths"][1] = json!("other");
    assert!(
        serde_json::from_value::<Receipt>(stored)
            .unwrap()
            .validate(usage.key)
            .is_err()
    );
}

#[test]
fn scanner_usage_preview_is_not_a_committed_recovery_intent() {
    let mut payload = body();
    payload["validateOnly"] = json!(true);
    let reset = prepare(payload, Kind::Usage).unwrap();
    let preview = Receipt::new(&reset).preview().unwrap();
    assert_eq!(preview["metadata"]["validateOnly"], true);
    assert_eq!(preview["response"]["state"], "VALIDATED");
    assert_ne!(reset.key.intent(false), reset.key.intent(true));
    let stored = reset.key.intent(false);
    assert!(Key::from_intent(Uuid::from_u128(1), [2; 32], &stored) == Some(reset.key));
    assert!(Key::from_intent(Uuid::from_u128(1), [2; 32], &reset.key.intent(true)).is_none());
    assert!(Key::from_intent(Uuid::from_u128(2), [2; 32], &stored).is_none());
    assert!(Key::from_intent(Uuid::from_u128(1), [3; 32], &stored).is_none());
}

#[test]
fn scanner_cycle_receipt_keeps_only_required_fields_and_sanitizes_failure() {
    let mut payload = body();
    payload.as_object_mut().unwrap().remove("validateOnly");
    let cycle = prepare(payload, Kind::Cycle).unwrap();
    let mut row = Receipt::new(&cycle);
    row.finish(Ok(Outcome::cycle(
        json!({"state":"DISABLED","etag":cycle.etag,"cycleId":"27","sampleTime":"2026-01-01T00:00:00Z"}),
    )));
    let result = row.render().unwrap();
    assert_eq!(result["response"], json!({"name":"scanner","state":"DISABLED","etag":cycle.etag}));
    let mut failure = Receipt::new(&cycle);
    failure.finish(Err(s3_error!(ServiceUnavailable, "private storage details")));
    let failed = failure.render().unwrap();
    assert!(failed.get("response").is_none());
    assert_eq!(failed["error"]["code"], 14);
    assert!(!failed.to_string().contains("private storage details"));
}

proptest! {
    #[test]
    fn scanner_reset_strict_reason_and_intent_bounds(raw in ".{0,540}"){
        let mut payload=body();
        payload["reason"]=json!(raw);
        prop_assert_eq!(prepare(payload,Kind::Usage).is_some(),!raw.trim().is_empty()&&raw.len()<=512&&!raw.chars().any(char::is_control));
        if let Some(key)=Key::from_intent(Uuid::from_u128(1),[2;32],&raw){
            prop_assert_eq!(key.intent(false),raw);
        }
    }
}
