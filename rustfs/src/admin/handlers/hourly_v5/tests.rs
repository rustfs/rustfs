// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use rustfs_s3_types::s3_error;
use serde_json::{Value, json};

#[tokio::test]
async fn hourly_reads_and_updates_require_a_caller() {
    use crate::admin::operation::test_support::TestRequest;
    use http::Method;

    let path = "/rustfs/admin/v5/buckets/images/hourlyLifecycle";
    let mut router = matchit::Router::new();
    router
        .insert("/rustfs/admin/v5/buckets/{bucket}/hourlyLifecycle", ())
        .expect("route");
    for method in [Method::GET, Method::PATCH] {
        let request = TestRequest::new(method.clone(), path).build();
        let params = router.at(path).expect("bucket").params;
        let result = if method == Method::GET {
            GetHourlyLifecycleV5Handler.call(request, params).await
        } else {
            UpdateHourlyLifecycleV5Handler.call(request, params).await
        };
        assert_eq!(result.expect_err("unsigned").code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);
    }
}

fn input(rules: Value) -> Value {
    json!({"name":name("images"),"etag":etag(Uuid::new_v4()),"rules":rules})
}

fn change(body: Value) -> S3Result<Change> {
    let resource: Resource = serde_json::from_value(body).map_err(|_| s3_error!(InvalidArgument))?;
    Change::new("images".to_owned(), resource)
}

#[test]
fn v4_expiration_filters_round_trip_without_changing_the_selection() {
    let revision = Uuid::new_v4();
    let current: HourlyLifecycleConfiguration = serde_json::from_value(json!({
        "version":1,"revision":revision,"rules":[
            {"id":"temporary","hours":3,"status":"Enabled","filter":{"prefix":"temp/+%/",
                "tags":[{"key":"kind","value":"image"}],"objectSizeGreaterThan":0,"objectSizeLessThan":9007199254740991_i64}},
            {"id":"off","hours":24,"status":"Disabled"}
        ]
    }))
    .expect("hourly sidecar");
    let projected = json!(Resource::from_config("images", current.clone()));
    assert_eq!(
        projected,
        json!({"name":"buckets/images/hourlyLifecycle","etag":etag(revision),"rules":[
            {"id":"temporary","enabled":true,"expireHours":3,"prefix":"temp/+%/","tags":[{"key":"kind","value":"image"}],
              "objectSizeGreaterThan":"0","objectSizeLessThan":"9007199254740991"},
            {"id":"off","enabled":false,"expireHours":24}
        ]})
    );
    let updated = change(projected).expect("roundtrip");
    assert_eq!(updated.update.rules, current.rules);
    assert_eq!(updated.update.version, current.version);
    assert!(change(input(json!([]))).expect("clear hourly").update.rules.is_empty());
}

#[test]
fn unsupported_actions_invalid_filters_and_partial_updates_are_rejected() {
    let rule = json!({"id":"tmp","enabled":true,"expireHours":2});
    for invalid in [
        json!({"tier":"cold"}),
        json!({"transitionHours":3}),
        json!({"expireHours":0}),
        json!({"expireHours":2147483648_u32}),
        json!({"prefix":null}),
        json!({"tags":[["key","value"]]}),
        json!({"tags":[{"key":"a","value":"1"},{"key":"a","value":"2"}]}),
        json!({"objectSizeLessThan":"9007199254740992"}),
        json!({"objectSizeGreaterThan":"-1"}),
        json!({"objectSizeLessThan":"4","objectSizeGreaterThan":"8"}),
        json!({"objectSizeLessThan":3}),
        json!({"status":"Enabled"}),
        json!({"hours":1}),
    ] {
        let mut candidate = rule.clone();
        candidate
            .as_object_mut()
            .expect("rule")
            .extend(invalid.as_object().expect("field").clone());
        assert!(change(input(json!([candidate]))).is_err(), "{invalid}");
    }
    assert!(change(input(json!([rule, rule]))).is_err());
    assert!(change(input(json!([["tmp", true, 2]]))).is_err());
    assert!(change(input(json!([{"id":"x","enabled":true}]))).is_err());
    let mut copied = input(json!([rule]));
    copied["name"] = json!("buckets/other/hourlyLifecycle");
    assert!(change(copied).is_err());
    for etag in ["", "stale", "\"\"", "\"a\"b\"", "*"] {
        let mut body = input(json!([]));
        body["etag"] = json!(etag);
        assert!(change(body).is_err(), "{etag}");
    }
}

#[test]
fn update_only_accepts_the_rules_mask_and_canonical_optional_request_id() {
    let id = Uuid::new_v4();
    assert_eq!(update_query(Some("updateMask=rules")).expect("mask"), None);
    assert_eq!(
        update_query(Some(&format!("requestId={id}&updateMask=rules"))).expect("request ID"),
        Some(id)
    );
    for invalid in [
        "",
        "updateMask=rules,standard",
        "updateMask=rules&updateMask=rules",
        "updateMask=prefix",
        "updateMask=*",
        "updateMask=rules&requestId=",
        "updateMask=rules&requestId=invalid",
        "updateMask=rules&extra=true",
    ] {
        assert!(update_query(Some(invalid)).is_err(), "{invalid}");
    }
}

#[test]
fn admission_is_bound_to_the_original_bucket_revision_caller_and_rules() {
    let id = Uuid::new_v4();
    let document = input(json!([{"id":"tmp","enabled":true,"expireHours":3}]));
    let mut change = change(document).expect("valid change");
    let original = receipt::binding("caller-a", id, &change).expect("binding");
    assert_ne!(original, receipt::binding("caller-b", id, &change).expect("other caller"));
    assert_ne!(
        original,
        receipt::binding("caller-a", Uuid::new_v4(), &change).expect("same name, new bucket")
    );
    let old = std::mem::replace(&mut change.etag, etag(Uuid::new_v4()));
    assert_ne!(original, receipt::binding("caller-a", id, &change).expect("other etag"));
    change.etag = old;
    change.update.rules[0].hours += 1;
    assert_ne!(original, receipt::binding("caller-a", id, &change).expect("other rule"));
}

proptest::proptest! {
    #[test]
    fn rule_shapes_cannot_bypass_native_bounds(hours in 0..=u32::MAX, prefix in "[a-z/]{0,20}") {
        let proposal = change(input(json!([{"id":"expire","enabled":true,"expireHours":hours,"prefix":prefix}])));
        proptest::prop_assert_eq!(proposal.is_ok(), (1..=i32::MAX.unsigned_abs()).contains(&hours));
    }

    #[test]
    fn malformed_lifecycle_docs_do_not_become_partial_updates(bytes in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..512)) {
        if let Ok(resource) = serde_json::from_slice::<Resource>(&bytes)
            && let Ok(change) = Change::new("images".to_owned(), resource) {
            proptest::prop_assert!(change.update.validate().is_ok());
        }
    }
}
