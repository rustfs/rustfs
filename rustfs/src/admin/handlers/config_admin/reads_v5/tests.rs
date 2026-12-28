// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use proptest::prelude::*;
use serde_json::json;

fn kv(key: &str, value: &str) -> KV {
    KV {
        key: key.to_owned(),
        value: value.to_owned(),
        hidden_if_empty: false,
    }
}

#[test]
fn config_schema_uses_registered_fields_and_application_policy() {
    for name in defaults().unwrap().keys() {
        let shape = schema(name).unwrap();
        assert_eq!(shape.name, format!("configSchemas/{name}"));
        assert!(!shape.fields.is_empty());
        assert!(shape.fields.windows(2).all(|fields| fields[0].key < fields[1].key));
        if let Some(spec) = config_target_spec(name) {
            for secret in spec.secret_fields {
                if let Some(field) = shape.fields.iter().find(|field| field.key == *secret) {
                    assert!(field.sensitive);
                }
            }
        }
    }
    let scanner = schema(SCANNER_SUB_SYS).unwrap();
    let speed = scanner.fields.iter().find(|f| f.key == SCANNER_SPEED).unwrap();
    assert_eq!(
        speed.choices.as_deref(),
        Some(["fastest", "fast", "default", "slow", "slowest"].as_slice())
    );
    assert!(!speed.restart_required);
    assert_eq!(scanner.fields.iter().find(|f| f.key == SCANNER_CYCLE).unwrap().kind, "seconds");
    let openid = schema(IDENTITY_OPENID_SUB_SYS).unwrap();
    let secret = openid.fields.iter().find(|field| field.key == OIDC_CLIENT_SECRET).unwrap();
    assert!(secret.sensitive && secret.restart_required);
    assert!(schema("unknown-subsystem").is_err());
    assert!(schema("notify_webhook:primary").is_err());
}

#[test]
fn config_section_withholds_secrets_unknown_values_and_embedded_credentials() {
    let id = "notify_webhook:primary";
    let schema = schema(NOTIFY_WEBHOOK_SUB_SYS).unwrap();
    let mut kvs = KVS(vec![
        kv(ENABLE_KEY, "on"),
        kv(WEBHOOK_CLIENT_KEY, ""),
        kv(WEBHOOK_AUTH_TOKEN, "sample-sensitive-value"),
        kv(WEBHOOK_ENDPOINT, "https://name:pass@webhook.example.invalid/path?value=sample"),
        kv("future_setting", "opaque-future-secret"),
    ]);
    let deployment = Uuid::new_v4();
    let generation = Uuid::new_v4();
    let project = |id: &str, kvs: &KVS, generation| {
        serde_json::to_value(section(id, kvs, &schema, deployment, Some(generation), b"unit-test").unwrap()).unwrap()
    };
    let before = project(id, &kvs, generation);
    assert_eq!(before["name"], "configSections/notify_webhook:primary");
    assert_eq!(before["values"], json!({"enable":"on"}));
    assert_eq!(before["secretKeys"], json!([WEBHOOK_AUTH_TOKEN, WEBHOOK_ENDPOINT]));
    assert!(crate::admin::handlers::admin_v5::valid_etag(before["etag"].as_str().unwrap()));
    for unknown in [
        "sample-sensitive-value",
        "name:pass",
        "opaque-future-secret",
        "future_setting",
        "*redacted*",
    ] {
        assert!(!before.to_string().contains(unknown));
    }
    kvs.0.reverse();
    assert_eq!(before, project(id, &kvs, generation));
    assert_ne!(before["etag"], project(id, &kvs, Uuid::new_v4())["etag"]);
    assert_ne!(before["etag"], project("notify_webhook:secondary", &kvs, generation)["etag"]);
    set_kvs_value(&mut kvs, WEBHOOK_AUTH_TOKEN, "a-different-value".to_owned());
    let changed = project(id, &kvs, generation);
    assert_ne!(before["etag"], changed["etag"]);
    assert_eq!(before["values"], changed["values"]);
    set_kvs_value(&mut kvs, WEBHOOK_ENDPOINT, "https://user:pass@host:invalid".to_owned());
    assert!(project(id, &kvs, generation)["values"].get(WEBHOOK_ENDPOINT).is_none());
    set_kvs_value(&mut kvs, WEBHOOK_ENDPOINT, "https://webhook.example.invalid/notify".to_owned());
    assert_eq!(
        project(id, &kvs, generation)["values"][WEBHOOK_ENDPOINT],
        "https://webhook.example.invalid/notify"
    );
    kvs.0.push(kv(ENABLE_KEY, "off"));
    assert!(section(id, &kvs, &schema, deployment, None, b"unit-test").is_err());
}

#[test]
fn configuration_selectors_are_unambiguous() {
    assert_eq!(selector("scanner").unwrap(), (SCANNER_SUB_SYS, DEFAULT_DELIMITER));
    assert_eq!(selector("notify_webhook:one+two").unwrap(), (NOTIFY_WEBHOOK_SUB_SYS, "one+two"));
    for malformed in [
        "",
        "..",
        "/",
        "scanner:main",
        "notify_webhook:",
        "notify_webhook:_",
        "notify_webhook:default",
        "notify_webhook:a b",
        "notify_webhook:one/two",
        "notify_webhook:..",
    ] {
        assert!(selector(malformed).is_err());
    }
}

#[tokio::test]
async fn config_reads_reject_writes_and_unsigned_requests() {
    for (path, handler) in [
        ("/rustfs/admin/v5/configSections/scanner", &GetConfigSectionV5Handler as &dyn Operation),
        ("/rustfs/admin/v5/configSchemas/scanner", &GetConfigSchemaV5Handler),
        ("/rustfs/admin/v5/configRevisions", &ListConfigRevisionsV5Handler),
    ] {
        for (method, expected) in [
            (Method::GET, S3ErrorCode::AccessDenied),
            (Method::POST, S3ErrorCode::MethodNotAllowed),
        ] {
            let result = handler.call(TestRequest::new(method, path).build(), Params::new()).await;
            assert!(matches!(result,Err(error) if error.code()==&expected));
        }
    }
}

proptest! {
    #[test]
    fn accepted_config_selectors_round_trip(raw in ".{0,100}") {
        if let Ok((system,target))=selector(&raw){
            prop_assert_eq!(format_scope(system,target),raw);
        }
    }
}
