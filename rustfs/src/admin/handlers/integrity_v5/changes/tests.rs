// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

#[test]
fn audit_scope_has_no_implicit_migration_and_versions_need_an_exact_key() {
    let version = "faac7230-91a4-4b90-bd86-9c06008bb266";
    for value in [
        json!({"mode":"AUDIT"}),
        json!({"mode":"AUDIT","prefix":"images/"}),
        json!({"mode":"AUDIT","prefix":"logs/a + %.txt","versionId":"null"}),
        json!({"mode":"AUDIT","prefix":"images/a","versionId":version}),
        json!({"mode":"AUDIT","prefix":"é".repeat(512)}),
    ] {
        assert!(serde_json::from_value::<Create>(value).unwrap().change().is_ok());
    }
    for value in [
        json!({"mode":"MIGRATE"}),
        json!({"mode":"AUDIT","versionId":"null"}),
        json!({"mode":"AUDIT","prefix":"folder/","versionId":"null"}),
        json!({"mode":"AUDIT","prefix":"file","versionId":Uuid::nil()}),
        json!({"mode":"AUDIT","prefix":"file","versionId":version.to_ascii_uppercase()}),
        json!({"mode":"AUDIT","prefix":"é".repeat(513)}),
        json!({"mode":"AUDIT","prefix":"bad\0key"}),
    ] {
        assert!(serde_json::from_value::<Create>(value).unwrap().change().is_err());
    }
}

#[test]
fn request_id_location_and_control_fields_are_strict() {
    let id = Uuid::new_v4();
    let query = format!("requestId={id}");
    assert_eq!(create_query(Some(&query)).unwrap(), Some(id));
    assert_eq!(create_query(None).unwrap(), None);
    assert!(create_query(Some(&format!("{query}&{query}"))).is_err());
    for raw in ["versionId=null", "requestId=", "requestId=wrong", "prefix=x", "requestId=%FF"] {
        assert!(create_query(Some(raw)).is_err());
    }
    for raw in [
        r#"{"mode":"AUDIT","requestId":"x"}"#,
        r#"{"mode":"AUDIT","prefix":null}"#,
        r#"{"mode":"AUDIT","versionId":null}"#,
        r#"{"mode":"AUDIT","mode":"AUDIT"}"#,
        r#"{"mode":"AUDIT","targetKey":"other"}"#,
    ] {
        assert!(serde_json::from_str::<Create>(raw).is_err());
    }
    for raw in [
        r#"{"etag":"x","requestId":null}"#,
        r#"{"etag":"x","etag":"x"}"#,
        r#"{"etag":"x","bucket":"bucket"}"#,
        r#"{}"#,
    ] {
        assert!(serde_json::from_str::<Control>(raw).is_err());
    }
}

#[test]
fn retry_path_is_scoped_by_deployment_subject_and_action() {
    let deployment = Uuid::new_v4();
    let request = Uuid::new_v4();
    let job = Uuid::new_v4();
    let change = |action| Change::Control {
        id: job,
        etag: format!("\"{}\"", "a".repeat(64)),
        action,
    };
    let pause = change(service::JobControl::Pause);
    let path = pause.path(deployment, &[1; 32], request).unwrap();
    assert_eq!(path, pause.path(deployment, &[1; 32], request).unwrap());
    assert!(pause.path(Uuid::nil(), &[1; 32], request).is_err());
    assert_ne!(path, pause.path(Uuid::new_v4(), &[1; 32], request).unwrap());
    assert_ne!(path, pause.path(deployment, &[2; 32], request).unwrap());
    for action in [service::JobControl::Resume, service::JobControl::Cancel] {
        assert_ne!(path, change(action).path(deployment, &[1; 32], request).unwrap());
    }
}

proptest! {
    #[test]
    fn version_selectors_and_json_reject_malformed_input(key in ".{0,30}", selector in ".{0,40}", raw in prop::collection::vec(any::<u8>(),0..512)) {
        let parsed = Create { mode:"AUDIT".into(),prefix:key.clone(),version_id:Some(selector.clone()) }.change();
        let canonical = selector == "null" || Uuid::parse_str(&selector).is_ok_and(|id| !id.is_nil() && id.to_string() == selector);
        prop_assert_eq!(parsed.is_ok(), !key.is_empty() && !key.ends_with('/') && !key.contains('\0') && canonical);
        if let Ok(body) = serde_json::from_slice::<Create>(&raw) {
            prop_assert!(body.change().is_err() || serde_json::from_slice::<Value>(&raw).unwrap()["mode"] == "AUDIT");
        }
    }
}
