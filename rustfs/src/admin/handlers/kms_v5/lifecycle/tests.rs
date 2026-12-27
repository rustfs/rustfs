// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use http::Method;
use proptest::prelude::*;
use rustfs_kms::{KeyReference, KeyReferenceKind};

#[test]
fn disable_requires_complete_new_write_coverage_but_not_a_historical_object_scan() {
    let clean = KeyImpactReport::configuration_layer("one");
    assert!(!referenced("one", &clean).expect("configuration checked"));
    assert!(clean.coverage.not_scanned.contains(&ReferenceScope::ObjectEnvelopes));
    assert!(referenced("other", &clean).is_err());

    for scope in [ReferenceScope::ServiceDefaultKey, ReferenceScope::BucketDefaultEncryption] {
        let mut partial = clean.clone();
        partial.coverage.scanned.retain(|current| *current != scope);
        assert!(referenced("one", &partial).is_err());
    }
    let mut observed = clean.clone();
    observed.completeness = ReferenceCompleteness::ObservedOnly;
    assert!(referenced("one", &observed).is_err());

    for kind in [
        KeyReferenceKind::BucketDefaultEncryption,
        KeyReferenceKind::ServiceDefaultKey,
        KeyReferenceKind::UnreadableResource,
        KeyReferenceKind::UnreadableSource,
    ] {
        let mut report = clean.clone();
        report.push_reference(KeyReference {
            kind,
            id: "source".into(),
            detail: "private".into(),
        });
        if report.completeness == ReferenceCompleteness::Exact {
            assert!(referenced("one", &report).expect("known reference"));
        } else {
            assert!(referenced("one", &report).is_err());
        }
    }
}

#[tokio::test]
async fn state_change_requires_a_revision_and_rejects_query_parameters_and_other_fields() {
    let etag = format!("\"{}\"", "a".repeat(64));
    for handler in [KeyLifecycleV5Handler::Enable, KeyLifecycleV5Handler::Disable] {
        let (_, suffix, _, _) = handler.details();
        let path = format!("/rustfs/admin/v5/kmsKeys/a%2Fb%2520{suffix}");
        assert_eq!(key_id(path.strip_suffix(suffix).expect("action")).expect("key"), "a/b%20");
        for (query, body, valid) in [
            ("", json!({"etag":etag}), true),
            ("", json!({"etag":etag,"requestId":"b953f371-9337-485b-88e7-55ea90ba3143"}), true),
            ("?requestId=b953f371-9337-485b-88e7-55ea90ba3143", json!({"etag":etag}), false),
            ("", json!({"etag":etag,"requestId":null}), false),
            ("", json!({"etag":etag,"requestId":"bad"}), false),
            ("", json!({"etag":"wrong"}), false),
            ("", json!({"etag":etag,"enabled":true}), false),
            ("", json!({}), false),
        ] {
            let mut req = TestRequest::new(Method::POST, format!("{path}{query}"))
                .header("content-type", "application/json")
                .body(body.to_string())
                .build();
            assert_eq!(
                read_limited_json_body::<StateChange>(&mut req, 16 * 1024)
                    .await
                    .and_then(|change| revision(&change.etag))
                    .is_ok(),
                valid
            );
        }
    }
}

proptest! {
    #[test]
    fn state_change_never_accepts_an_unquoted_or_noncanonical_revision(input in ".{0,70}") {
        if let Ok(body)=serde_json::from_value::<StateChange>(json!({"etag":input}))
            && revision(&body.etag).is_ok() {
            prop_assert_eq!(input.len(),66);
            prop_assert!(input.starts_with('"') && input.ends_with('"'));
            prop_assert!(input[1..65].bytes().all(|v|v.is_ascii_digit() || (b'a'..=b'f').contains(&v)));
        }
    }
}

#[tokio::test]
async fn only_schedule_accepts_a_required_integer_window_and_never_accepts_immediate_deletion() {
    let schedule = KeyLifecycleV5Handler::ScheduleDeletion;
    let cancel = KeyLifecycleV5Handler::CancelDeletion;
    let etag = format!("\"{}\"", "b".repeat(64));
    for (handler, body, expected) in [
        (
            schedule,
            json!({"etag":etag,"pendingWindowInDays":7}),
            Some(KeyStateEdit::ScheduleDeletion(7)),
        ),
        (
            schedule,
            json!({"etag":etag,"pendingWindowInDays":30}),
            Some(KeyStateEdit::ScheduleDeletion(30)),
        ),
        (schedule, json!({"etag":etag,"pendingWindowInDays":6}), None),
        (schedule, json!({"etag":etag,"pendingWindowInDays":31}), None),
        (schedule, json!({"etag":etag,"pendingWindowInDays":"7"}), None),
        (schedule, json!({"etag":etag,"pendingWindowInDays":7.0}), None),
        (schedule, json!({"etag":etag,"pendingWindowInDays":7,"forceImmediate":true}), None),
        (schedule, json!({"etag":etag,"pendingWindowInDays":7,"confirmKeyId":"a"}), None),
        (schedule, json!({"etag":etag}), None),
        (cancel, json!({"etag":etag}), Some(KeyStateEdit::CancelDeletion)),
        (cancel, json!({"etag":etag,"pendingWindowInDays":7}), None),
    ] {
        let (_, suffix, _, _) = handler.details();
        let mut req = TestRequest::new(Method::POST, format!("/rustfs/admin/v5/kmsKeys/a{suffix}"))
            .header("content-type", "application/json")
            .body(body.to_string())
            .build();
        let result = read_lifecycle_change(handler, &mut req).await.ok().map(|(edit, _)| edit);
        assert_eq!(result, expected);
    }
}

#[test]
fn scheduled_deletion_reports_bounded_impact_without_provider_details() {
    let mut report = KeyImpactReport::configuration_layer("key");
    for i in 0..1001 {
        report.push_reference(KeyReference {
            kind: KeyReferenceKind::BucketDefaultEncryption,
            id: format!("bucket-{i}"),
            detail: "provider diagnostic".into(),
        });
    }
    let view = scheduled_impact(report);
    assert_eq!(view["completeness"], "observed-only");
    assert_eq!(view["references"].as_array().expect("references").len(), 1000);
    assert!(view["references"][0].get("detail").is_none());
}
