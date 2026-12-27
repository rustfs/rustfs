// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::super::user_etag;
use super::*;
use crate::admin::operation::test_support::TestRequest;
use proptest::prelude::*;
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn reset_user_mfa_requires_a_named_limited_body_and_the_exact_mfa_etag() {
    let path = "/rustfs/admin/v5/users/example:resetMfa";
    let deployment = Uuid::new_v4();
    let current = etag(&user_etag(deployment, "example", [1; 16]), EnrollmentRevision::Absent);
    assert!(valid_etag(&current));
    for stale in [
        etag(&user_etag(Uuid::new_v4(), "example", [1; 16]), EnrollmentRevision::Absent),
        etag(&user_etag(deployment, "different", [1; 16]), EnrollmentRevision::Absent),
        etag(&user_etag(deployment, "example", [2; 16]), EnrollmentRevision::Absent),
        etag(&user_etag(deployment, "example", [1; 16]), EnrollmentRevision::Stored([3; 16])),
        user_etag(deployment, "example", [1; 16]),
    ] {
        assert_ne!(stale, current);
    }
    let request = |path: &str, body: String| {
        TestRequest::new(Method::POST, path)
            .header("content-type", "application/json")
            .body(body)
            .build()
    };
    let body = json!({"etag":current,"reason":"中".repeat(170)+"ok"}).to_string();
    let valid = read_limited_json_body::<ResetRequest>(&mut request(path, body.clone()), 16 * 1024)
        .await
        .unwrap();
    assert_eq!(valid.checked().unwrap(), current);
    for invalid in [
        json!({"etag":current}),
        json!({"reason":"authorized"}),
        json!({"etag":current,"reason":"authorized","requestId":Uuid::new_v4()}),
        json!([current, "authorized"]),
    ] {
        assert!(
            read_limited_json_body::<ResetRequest>(&mut request(path, invalid.to_string()), 16 * 1024)
                .await
                .is_err()
        );
    }
    assert!(
        read_limited_json_body::<ResetRequest>(&mut request(&format!("{path}?force=true"), body.clone()), 16 * 1024)
            .await
            .is_err()
    );
    assert!(
        read_limited_json_body::<ResetRequest>(&mut request(path, body + &" ".repeat(16 * 1024)), 16 * 1024)
            .await
            .is_err()
    );
    for reason in ["".into(), "   ".into(), "one\ntwo".into(), "x\0".into(), "中".repeat(171)] {
        assert!(
            ResetRequest {
                etag: current.clone(),
                reason
            }
            .checked()
            .is_err()
        );
    }
    assert!(
        ResetRequest {
            etag: "invalid".into(),
            reason: "authorized".into()
        }
        .checked()
        .is_err()
    );
}

proptest! {
    #[test]
    fn reset_user_mfa_rejects_duplicate_reason_and_escaped_verbs(id in "[A-Za-z0-9]{1,24}") {
        let input=format!(r#"{{"etag":"x","reason":"{id}","reason":"{id}"}}"#);
        prop_assert!(serde_json::from_str::<ResetRequest>(&input).is_err());
        let path=format!("/rustfs/admin/v5/users/{id}%3AresetMfa");
        prop_assert!(user_action_id(&path,":resetMfa").is_err());
    }
}
