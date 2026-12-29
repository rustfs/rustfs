// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::plugins_instances::REDACTED_SECRET_VALUE;
use proptest::prelude::*;
use serde_json::json;

const ID: &str = "builtin:webhook:notify:primary";

fn request(token: &str) -> Value {
    json!({
        "plugin":"plugins/builtin:webhook",
        "keyValues":[{"key":"endpoint","value":"https://example.test/notify"}],
        "secrets":[{"key":"auth_token","value":token}]
    })
}

fn create(data: Value) -> S3Result<Edit> {
    let body = serde_json::from_value(data).map_err(|_| invalid())?;
    Target::resolve(ID.to_owned())?.create(body)
}

fn update(mask: &str, data: Value) -> S3Result<Edit> {
    let body = serde_json::from_value(data).map_err(|_| invalid())?;
    Target::resolve(ID.to_owned())?.update(mask, body)
}

#[test]
fn plugin_writes_v5_authenticate_before_decoding_queries_or_bodies() {
    let source = include_str!("../writes_v5.rs");
    let registry = include_str!("../../admin_v5.rs");
    for handler in [
        "CreatePluginInstanceV5Handler",
        "UpdatePluginInstanceV5Handler",
        "DeletePluginInstanceV5Handler",
    ] {
        let method = source.split_once(&format!("impl Operation for {handler}")).unwrap().1;
        let body = method
            .split_once("S3Result<AdminResponse> {")
            .unwrap()
            .1
            .split_once("\n    }")
            .unwrap()
            .0;
        assert!(body.trim_start().starts_with("let app = authorize(&mut req).await?;"));
        let (_, after_gate) = body.split_once("Target::authorized(").unwrap();
        if handler != "DeletePluginInstanceV5Handler" {
            assert!(after_gate.contains("read_json_body_with_validated_query("));
        }
        assert!(registry.contains(&format!("AdminOperation(&{handler})")));
    }
    assert!(source.contains("require_action(req, \"\", AdminAction::SetBucketTargetAction)"));
    let parser = include_str!("request.rs");
    assert!(parser.contains("require_action(req, &target.id, AdminAction::SetBucketTargetAction)"));
}

#[test]
fn plugin_writes_v5_install_only_canonical_builtin_target_instances() {
    for id in [ID, "builtin:webhook:audit:primary"] {
        let target = Target::resolve(id.to_owned()).unwrap();
        assert!(target.create(serde_json::from_value(request("example")).unwrap()).is_ok());
    }
    for id in [
        "builtin:webhook:notify:Primary",
        "builtin:webhook:notify:_",
        "builtin:webhook:notify:..",
        "builtin:webhook:notify:a/b",
        "builtin:webhook:fake:primary",
        "not-installed:notify:primary",
    ] {
        assert!(Target::resolve(id.to_owned()).is_err());
    }
    let path = "/rustfs/admin/v5/pluginInstances/builtin%3Awebhook%3Anotify%3Agroup%2B%2520";
    assert_eq!(request::path_id(path).unwrap(), "builtin:webhook:notify:group+%20");
    assert!(request::path_id(&format!("{path}%")).is_err());
    let mut data = request("example");
    data["plugin"] = json!("plugins/builtin:kafka");
    assert!(create(data).is_err());
}

#[test]
fn plugin_writes_v5_separate_manifest_secrets_from_public_settings() {
    assert!(create(request(REDACTED_SECRET_VALUE)).is_err());
    for (name, tags) in [
        ("secrets", json!([{"key":"endpoint","value":"https://example.test"}])),
        ("secrets", json!([{"key":"auth_token","value":"a"},{"key":"auth_token","value":"b"}])),
        ("keyValues", json!([{"key":"unknown","value":"test"}])),
        ("keyValues", json!([{"key":"auth_token","value":"test"}])),
        ("keyValues", json!([{"key":"enable","value":"off"}])),
        ("keyValues", json!([{"key":"endpoint","value":"https://example.test/?token=1"}])),
        ("keyValues", json!([{"key":"endpoint","value":REDACTED_SECRET_VALUE}])),
        ("keyValues", json!([{"key":"endpoint","value":"test","ignored":true}])),
        ("keyValues", json!([["endpoint", "test"]])),
        ("secrets", Value::Null),
        ("secrets", json!([])),
    ] {
        let mut data = request("example");
        data[name] = tags;
        assert!(create(data).is_err());
    }
    let mut data = request("example");
    data.as_object_mut().unwrap().remove("secrets");
    data["keyValues"] = json!([{"key":"auth_token","value":"test"}]);
    assert!(create(data).is_err());
}

#[test]
fn plugin_writes_v5_require_exact_mask_and_resource_generation() {
    let etag = format!("\"{}\"", "a".repeat(64));
    let mut data = request("example");
    data.as_object_mut().unwrap().remove("plugin");
    data["name"] = json!(format!("pluginInstances/{ID}"));
    data["etag"] = json!(etag);
    assert!(update("keyValues,secrets", data.clone()).is_ok());
    assert!(update("secrets,keyValues", data.clone()).is_ok());
    for mask in ["keyValues", "secrets", "secrets,secrets", "*", "", "keyValues,secrets,extra"] {
        assert!(update(mask, data.clone()).is_err());
    }
    data.as_object_mut().unwrap().remove("secrets");
    data["keyValues"] = json!([{"key":"auth_token","value":REDACTED_SECRET_VALUE}]);
    assert!(update("keyValues", data.clone()).is_ok());
    data["name"] = json!("pluginInstances/builtin:webhook:notify:another");
    assert!(update("keyValues", data.clone()).is_err());
    data["name"] = json!(format!("pluginInstances/{ID}"));
    data["etag"] = json!("*");
    assert!(update("keyValues", data).is_err());
    assert!(Edit::delete(etag).is_ok());
    assert!(Edit::delete("*".to_owned()).is_err());
    for query in [
        "instanceId=a&instanceId=b",
        "instanceId=a&requestId=",
        "instanceId=a&force=true",
    ] {
        assert!(parse_query::<CreateQuery>(Some(query)).is_err());
    }
}

#[test]
fn plugin_writes_v5_bind_secret_changes_and_reapply_read_restrictions() {
    let first = create(request("first")).unwrap();
    let second = create(request("second")).unwrap();
    let digest = first.binding(ID, b"test-key").unwrap();
    assert_ne!(digest, second.binding(ID, b"test-key").unwrap());
    assert_ne!(digest, first.binding("other", b"test-key").unwrap());
    assert_ne!(digest, first.binding(ID, b"other-key").unwrap());
    let mut projection = json!({"name":"pluginInstances/x","keyValues":[{"key":"endpoint","value":"example"}]});
    let original = projection.clone();
    restrict(&mut projection, true);
    assert_eq!(projection, original);
    restrict(&mut projection, false);
    assert_eq!(projection, json!({"name":"pluginInstances/x","keyValues":[]}));
    restrict(&mut projection, true);
    assert_eq!(projection["keyValues"], json!([]));
    let mut empty = json!({});
    restrict(&mut empty, false);
    assert_eq!(empty, json!({}));
}

proptest! {
    #[test]
    fn plugin_writes_v5_reject_noncanonical_paths_and_duplicate_secrets(suffix in "[a-z0-9]{0,64}") {
        let raw=format!("/rustfs/admin/v5/pluginInstances/{ID}%2F{suffix}");
        prop_assert!(Target::resolve(request::path_id(&raw).unwrap()).is_err());
        let mut data=request("first");
        data["secrets"].as_array_mut().unwrap().push(json!({"key":"auth_token","value":suffix}));
        prop_assert!(create(data).is_err());
    }
}
