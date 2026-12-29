// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use KmsServiceV5Handler::{ClearCache, Reload, Start, Stop};
use proptest::prelude::*;
use rustfs_kms::{KmsBackend, KmsConfig, KmsConfigSummary};

fn parse(method: KmsServiceV5Handler, value: Value) -> S3Result<Input> {
    let mut input: Input = serde_json::from_value(value).map_err(|_| invalid())?;
    input.validate(method)?;
    Ok(input)
}

fn publication_fixture() -> KmsAdminSnapshot {
    let config = KmsConfig::local("/private/keys".into()).with_default_key("test-sensitive-key".into());
    KmsAdminSnapshot {
        revision: Uuid::new_v4(),
        config_revision: Uuid::new_v4(),
        status: KmsServiceStatus::Running,
        backend: Some(KmsBackend::Local),
        cache_enabled: true,
        configuration: Some(KmsConfigSummary::from(&config)),
        service: None,
    }
}

#[test]
fn service_control_inputs_are_disjoint_and_never_treat_a_null_key_as_a_full_clear() {
    let token = etag(Uuid::new_v4());
    for method in [Start, ClearCache] {
        assert!(parse(method, json!({})).is_ok());
        assert!(parse(method, json!({"etag":token})).is_err());
        assert!(parse(method, json!({"requestId":Uuid::new_v4()})).is_ok());
    }
    for method in [Stop, Reload] {
        assert!(parse(method, json!({})).is_err());
        assert!(parse(method, json!({"etag":token})).is_ok());
        assert!(parse(method, json!({"etag":token,"key":"original"})).is_err());
        assert!(parse(method, json!({"etag":"bad"})).is_err());
    }
    for method in [Start, Stop, Reload, ClearCache] {
        for field in ["force", "unlockProof", "configuration", "credentials"] {
            let mut value = json!({field:"unhandled"});
            if matches!(method, Stop | Reload) {
                value["etag"] = json!(token);
            }
            assert!(parse(method, value).is_err());
        }
        assert!(parse(method, json!({"requestId":null})).is_err());
        assert!(parse(method, json!({"requestId":"not-a-uuid"})).is_err());
    }
    assert!(parse(Start, json!({"key":"original"})).is_err());
    assert!(parse(ClearCache, json!({"key":null})).is_err());
    for id in ["", " ", ".", "..", "ab\u{0000}cd", &"x".repeat(2049)] {
        assert!(parse(ClearCache, json!({"key":id})).is_err());
    }
    let scoped = parse(ClearCache, json!({"key":"a/%2Fb"})).expect("raw ID");
    assert_eq!(scoped.key.as_deref(), Some("a/%2Fb"));
}

#[test]
fn forced_start_requires_a_revision_request_id_and_a_running_service() {
    let snapshot = publication_fixture();
    let revision = etag(snapshot.revision);
    let id = Uuid::new_v4();
    let start = parse(Start, json!({"force":true,"etag":revision,"requestId":id})).expect("guarded restart");
    assert!(Start.preflight(&start, &snapshot).is_err());
    assert!(parse(Start, json!({"force":true,"requestId":id})).is_err());
    assert!(parse(Start, json!({"force":true,"etag":revision})).is_err());
    assert!(parse(Start, json!({"force":null})).is_err());
    assert!(parse(Start, json!({"force":false})).is_ok());
    for method in [Stop, Reload, ClearCache] {
        assert!(parse(method, json!({"force":true,"etag":revision,"requestId":id})).is_err());
    }
    let old = parse(Start, json!({"requestId":id})).expect("original start");
    assert!(serde_json::to_value(old).unwrap().get("force").is_none());
}

#[test]
fn reload_operation_reconstructs_exact_request_and_never_returns_config_or_provider_errors() {
    let snapshot = publication_fixture();
    let input = parse(Reload, json!({"etag":etag(snapshot.revision)})).expect("reload");
    assert!(input.request_id.is_some());
    let done = reload_operation(&input, &snapshot, Ok(()), true).expect("operation");
    assert_eq!(done["done"], true);
    assert_eq!(done["metadata"]["state"], "SUCCEEDED");
    assert_eq!(
        done["response"],
        json!({"name":"kms","state":"RUNNING","provider":"local","etag":etag(snapshot.revision)})
    );
    let partial = reload_operation(&input, &snapshot, Ok(()), false).expect("partial operation");
    let mut expected = done.clone();
    expected["metadata"]["state"] = json!("PARTIAL");
    assert_eq!(partial, expected);
    let resource = done["name"].as_str().expect("resource");
    let raw = resource.strip_prefix("operations/reload-kms-").expect("reload name");
    let reconstructed = Input::from_reload_name(raw).expect("input");
    assert_eq!(
        serde_json::to_value(&input).expect("input"),
        serde_json::to_value(reconstructed).expect("read")
    );
    let other = parse(Reload, json!({"etag":etag(Uuid::new_v4()),"requestId":input.request_id})).expect("other");
    assert_ne!(other.reload_name().expect("name"), resource);
    let failed =
        reload_operation(&input, &snapshot, Err(KmsError::backend_error("sensitive failure")), false).expect("operation");
    assert_eq!(failed["name"], done["name"]);
    assert_eq!(failed["metadata"]["state"], "FAILED");
    assert_eq!(failed["error"]["code"], 14);
    assert_eq!(failed["error"]["details"], json!([]));
    assert!(failed.get("response").is_none());
    assert!(!failed.to_string().contains("sensitive"));
}

#[test]
fn service_controls_compare_the_service_revision_instead_of_the_configuration_revision() {
    let mut snapshot = publication_fixture();
    let input = parse(Reload, json!({"etag":etag(snapshot.config_revision)})).expect("valid token");
    for method in [Stop, Reload] {
        let error = method.preflight(&input, &snapshot).expect_err("different revision");
        assert_eq!(error.code().as_str(), "EtagMismatch");
    }
    snapshot.status = KmsServiceStatus::Configured;
    assert!(Start.preflight(&Input::default(), &snapshot).is_ok());
    assert!(ClearCache.preflight(&Input::default(), &snapshot).is_err());
    snapshot.backend = None;
    snapshot.status = KmsServiceStatus::NotConfigured;
    assert!(Start.preflight(&Input::default(), &snapshot).is_err());
    let current = parse(Reload, json!({"etag":etag(snapshot.revision)})).expect("recovery");
    assert!(Reload.preflight(&current, &snapshot).is_ok());
}

proptest! {
    #[test]
    fn reload_name_and_cache_scope_are_strict(raw in ".{0,150}") {
        if let Ok(input)=Input::from_reload_name(&raw) {
            prop_assert_eq!(input.reload_name().expect("canonical"),format!("operations/reload-kms-{raw}"));
        }
        let parsed=parse(ClearCache,json!({"key":raw}));
        prop_assert_eq!(parsed.is_ok(),valid_id(&raw));
    }
}
