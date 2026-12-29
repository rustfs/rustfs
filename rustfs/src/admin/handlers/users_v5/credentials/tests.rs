// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use proptest::prelude::*;
use uuid::Uuid;

fn request(path: &str, body: &str) -> AdminRequest {
    TestRequest::new(Method::POST, path)
        .header("content-type", "application/json")
        .body(body.to_owned())
        .build()
}

#[tokio::test]
async fn user_credentials_reject_query_secrets_malformed_initial_access_and_mixed_mutations() {
    for name in ["a".repeat(250), format!("{}a", "用".repeat(83))] {
        assert!(create_query(Some(&format!("userId={name}"))).is_ok());
        assert!(create_query(Some(&format!("userId={name}x"))).is_err());
    }
    assert_eq!(create_query(Some("userId=one%2B%252F")).unwrap().user_id, "one+%2F");
    for invalid in [
        "",
        "userId=",
        "userId=a",
        "userId=abc&userId=def",
        "userId=one%2Ftwo",
        "userId=abc&secretKey=test",
        "userId=abc&status=enabled",
        "userId=abc&requestId=x&requestId=y",
        "userId=x%ffyz",
        "userId=has%2Ccomma",
    ] {
        assert!(create_query(Some(invalid)).is_err());
    }
    let path = "/rustfs/admin/v5/users?userId=test";
    for body in [
        r#"["secret-fixture"]"#,
        r#"{"secretKey":"fixture-1","secretKey":"fixture-2"}"#,
        r#"{"secretKey":"fixture-1","status":"disabled"}"#,
        r#"{"secretKey":"fixture-1","initialAccess":{"groups":null}}"#,
        r#"{"secretKey":"fixture-1","initialAccess":{"groups":[],"groups":[]}}"#,
        r#"{"secretKey":"fixture-1","initialAccess":{"policy":"policies/admin"}}"#,
        r#"{"secretKey":"fixture-1","initialAccess":[["groups/admin"]]}"#,
        r#"{"secretKey":"fixture-1","initialAccess":null}"#,
        r#"{"secretKey":"fixture-1","requestId":null}"#,
        r#"{"secretKey":null}"#,
    ] {
        assert!(
            read_json_body_with_validated_query::<CreateBody>(&mut request(path, body), MAX_BYTES)
                .await
                .is_err()
        );
    }
    let mut body = r#"{"secretKey":"fixture-1"}"#.to_owned();
    body.push_str(&" ".repeat(MAX_BYTES - body.len()));
    assert!(
        read_json_body_with_validated_query::<CreateBody>(&mut request(path, &body), MAX_BYTES)
            .await
            .is_ok()
    );
    body.push(' ');
    assert!(
        read_json_body_with_validated_query::<CreateBody>(&mut request(path, &body), MAX_BYTES)
            .await
            .is_err()
    );
    let reset = "/rustfs/admin/v5/users/test:resetSecret";
    let etag = user_etag(Uuid::new_v4(), "test", [1; 16]);
    let valid = json!({"etag":etag,"newSecretKey":"fixture-1"}).to_string();
    assert!(
        read_limited_json_body::<ResetBody>(&mut request(reset, &valid), MAX_BYTES)
            .await
            .is_ok()
    );
    assert!(
        read_limited_json_body::<ResetBody>(&mut request(&format!("{reset}?requestId=x"), &valid), MAX_BYTES)
            .await
            .is_err()
    );
    let id = Uuid::new_v4().to_string();
    let retry = json!({"etag":etag,"newSecretKey":"fixture-1","requestId":id}).to_string();
    let parsed = read_limited_json_body::<ResetBody>(&mut request(reset, &retry), MAX_BYTES)
        .await
        .unwrap();
    assert_eq!(parsed.request_id, Some(id));
    for rejected in [Value::Null, json!(Uuid::nil()), json!("00000000-0000-4000-A000-000000000000")] {
        let invalid = json!({"etag":etag,"newSecretKey":"fixture-1","requestId":rejected}).to_string();
        assert!(
            read_limited_json_body::<ResetBody>(&mut request(reset, &invalid), MAX_BYTES)
                .await
                .is_err()
        );
    }
    for field in ["requestId", "status", "groups", "policies", "secretKey"] {
        let body = json!({"etag":etag,"newSecretKey":"fixture-1",(field):"forbidden"}).to_string();
        assert!(
            read_limited_json_body::<ResetBody>(&mut request(reset, &body), MAX_BYTES)
                .await
                .is_err()
        );
    }
}

#[test]
fn initial_access_is_explicit_nonempty_and_namespaced() {
    for access in [
        json!({}),
        json!({"groups":[],"policies":[]}),
        json!({"groups":["admins"]}),
        json!({"policies":["groups/owner"]}),
        json!({"groups":["groups/../users"]}),
        json!({"groups":["groups/test","groups/test"]}),
        json!({"policies":["policies/read,write"]}),
        json!({"policies":["policies/read","policies/read"]}),
        json!({"groups":[format!("groups/{}","a".repeat(256))]}),
        json!({"groups":(0..101).map(|i|format!("groups/g{i}")).collect::<Vec<_>>()}),
    ] {
        let mut parsed: InitialAccess = serde_json::from_value(access).unwrap();
        assert!(parsed.normalize().is_err());
    }
    let body = json!({"secretKey":"fixture-1","initialAccess":{"groups":["groups/z","groups/a"],"policies":["policies/write"]}});
    let mut selected = serde_json::from_value::<CreateBody>(body).unwrap().initial_access.unwrap();
    selected.normalize().unwrap();
    assert_eq!(selected.groups, ["a", "z"]);
    assert_eq!(selected.policies, ["write"]);
}

#[tokio::test]
async fn user_credential_receipts_bind_the_secret_and_only_return_public_fields() {
    let original = secret_binding(b"fixture-key", "fixture-a").unwrap();
    assert_eq!(original, secret_binding(b"fixture-key", "fixture-a").unwrap());
    assert_ne!(original, secret_binding(b"fixture-key", "fixture-b").unwrap());
    assert_ne!(original, secret_binding(b"second-key", "fixture-a").unwrap());
    assert!(secret_binding(b"", "fixture-a").is_err());
    assert!(created("target", &json!({"secretKey":"fixture-a"})).is_err());
    let etag = user_etag(Uuid::new_v4(), "target", [3; 16]);
    assert!(created("target", &json!(etag)).is_err());
    assert!(created("target", &json!({"etag":"invalid"})).is_err());
    assert!(created("target", &json!({"etag":etag,"secretKey":"fixture-a"})).is_err());
    let (status, _, mut body) = created("target", &json!({"etag":etag})).unwrap().into_parts();
    assert_eq!(status, StatusCode::OK);
    let value: Value = serde_json::from_slice(&body.store_all_limited(4096).await.unwrap()).unwrap();
    assert_eq!(value, json!({"name":"users/target","accessKey":"target","status":"ENABLED","etag":etag}));
    assert_eq!(
        password_change(None),
        json!({"sessionsRevoked":false,"propagationState":"NOT_CONFIGURED"})
    );
    for revoked in [0, 2] {
        assert_eq!(
            password_change(Some(revoked)),
            json!({"sessionsRevoked":true,"propagationState":"NOT_CONFIGURED"})
        );
    }
}

proptest! {
    #[test]
    fn initial_access_rejects_duplicate_names_and_nested_paths(id in "[a-zA-Z0-9]{1,32}") {
        let group=format!("groups/{id}");
        let mut duplicate=InitialAccess{groups:vec![group.clone(),group],..Default::default()};
        prop_assert!(duplicate.normalize().is_err());
        let mut nested=InitialAccess{policies:vec![format!("policies/{id}/x")],..Default::default()};
        prop_assert!(nested.normalize().is_err());
    }

    #[test]
    fn user_credential_requests_reject_ambiguous_identity_and_duplicate_secret_fields(name in "[A-Za-z0-9]{3,64}") {
        let duplicate = format!("userId={name}&userId={name}");
        prop_assert!(create_query(Some(&duplicate)).is_err());
        let body = format!(r#"{{"newSecretKey":"{name}","newSecretKey":"{name}","etag":"x"}}"#);
        prop_assert!(serde_json::from_str::<ResetBody>(&body).is_err());
        let escaped = format!("/rustfs/admin/v5/users/{name}%3AresetSecret");
        prop_assert!(user_action_id(&escaped, ":resetSecret").is_err());
    }
}
