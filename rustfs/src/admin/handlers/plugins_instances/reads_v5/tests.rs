// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::plugins_instances::REDACTED_SECRET_VALUE;
use proptest::prelude::*;
use rustfs_config::{WEBHOOK_AUTH_TOKEN, WEBHOOK_ENDPOINT, notify::NOTIFY_WEBHOOK_SUB_SYS, server_config::KVS};
use serde_json::json;

fn instance() -> TargetInstanceReadModel {
    let mut config = KVS::new();
    config.insert(WEBHOOK_ENDPOINT.to_owned(), "https://example.test/receive".to_owned());
    config.insert(WEBHOOK_AUTH_TOKEN.to_owned(), "private-sample".to_owned());
    TargetInstanceReadModel {
        canonical_id: "builtin:webhook:notify:primary".to_owned(),
        plugin_id: "builtin:webhook".to_owned(),
        domain: TargetDomain::Notify,
        subsystem: NOTIFY_WEBHOOK_SUB_SYS.to_owned(),
        account_id: "primary".to_owned(),
        service: "webhook".to_owned(),
        status: "offline".to_owned(),
        health_state: "offline".to_owned(),
        health_reason: "not_loaded_in_runtime".to_owned(),
        runtime_present: false,
        has_env_default: false,
        source: TargetEndpointSource::Config,
        enabled: true,
        config,
    }
}

#[test]
fn plugin_reads_v5_require_authorization_before_selecting_any_rows() {
    let source = include_str!("../reads_v5.rs");
    for (handler, gate) in [
        ("ListExtensionsV5Handler", "catalog_access(&req).await?"),
        ("ListPluginsV5Handler", "catalog_access(&req).await?"),
        ("ListExtensionInstancesV5Handler", "instance_access(&mut req).await?"),
        ("ListPluginInstancesV5Handler", "instance_access(&mut req).await?"),
        ("GetPluginInstanceV5Handler", "instance_access(&mut req).await?"),
    ] {
        let method = source.split_once(&format!("impl Operation for {handler}")).unwrap().1;
        assert!(
            method
                .split_once("S3Result<AdminResponse> {")
                .unwrap()
                .1
                .trim_start()
                .trim_start_matches("let app = ")
                .starts_with(gate)
        );
    }
    assert!(source.contains("AdminAction::ServerInfoAdminAction"));
    assert!(source.contains("AdminAction::GetBucketTargetAction"));
    assert!(source.contains("AdminResourceScope::bucket(id)"));
    assert_eq!(source.matches("refresh_persisted_module_switches_from(").count(), 1);
    assert!(!source.contains("health_snapshots_for_targets("));
}

#[test]
fn plugin_reads_v5_use_only_the_registered_builtin_contracts() {
    let plugins = catalog_items("plugins", builtin_target_extension_schemas()).unwrap();
    let extensions = catalog_items("extensions", builtin_extension_schemas()).unwrap();
    assert!(extensions.len() > plugins.len());
    for (id, plugin) in &plugins {
        assert!(id.starts_with("builtin:") && !id.contains("example"));
        let extension = &extensions[id];
        assert_eq!(plugin.version, extension.version);
        assert_eq!(plugin.capabilities, extension.capabilities);
    }
    assert!(
        extensions
            .keys()
            .all(|id| id.starts_with("builtin:") && !id.contains("example"))
    );
    let item = &plugins["builtin:webhook"];
    assert_eq!(
        serde_json::to_value(item).unwrap(),
        json!({
            "name":"plugins/builtin:webhook","version":item.version,"capabilities":["target.audit.v1","target.notify.v1"]
        })
    );
}

#[test]
fn golden_v5_extension_instance() {
    let view = ExtensionInstance::from(instance());
    assert_eq!(
        serde_json::to_value(&view).unwrap(),
        json!({
            "name":"extensionInstances/builtin:webhook:notify:primary","extension":"extensions/builtin:webhook","state":"UNKNOWN"
        })
    );
    crate::admin::handlers::assert_v5_golden("extension_instance.json", &view);
}

#[test]
fn plugin_reads_v5_bind_effective_settings_and_redact_before_serializing() {
    let original = instance();
    let project = |row, generation| PluginInstance::project(row, generation, b"test-only").unwrap();
    let view = project(original.clone(), None);
    assert_eq!(
        serde_json::to_value(&view).unwrap(),
        json!({
            "name":"pluginInstances/builtin:webhook:notify:primary",
            "plugin":"plugins/builtin:webhook",
            "keyValues":[{"key":WEBHOOK_AUTH_TOKEN,"value":REDACTED_SECRET_VALUE},{"key":WEBHOOK_ENDPOINT,"value":"https://example.test/receive"}],
            "state":"UNKNOWN","etag":view.etag
        })
    );
    assert_eq!(view.etag.len(), 66);
    assert_ne!(view.etag, project(original.clone(), Some(Uuid::new_v4())).etag);
    let mut changed = original.clone();
    changed.source = TargetEndpointSource::Env;
    assert_ne!(view.etag, project(changed.clone(), None).etag);
    changed.source = TargetEndpointSource::Config;
    changed.config.0.reverse();
    assert_eq!(view.etag, project(changed.clone(), None).etag);
    changed
        .config
        .insert(WEBHOOK_AUTH_TOKEN.to_owned(), "replaced-private-sample".to_owned());
    let revised = project(changed, None);
    assert_ne!(view.etag, revised.etag);
    assert!(!serde_json::to_string(&revised).unwrap().contains("private-sample"));
    let mut switched = original;
    switched.enabled = false;
    switched
        .config
        .insert(WEBHOOK_ENDPOINT.to_owned(), "https://example.test/receive?private-sample".to_owned());
    switched.config.insert("unregistered".to_owned(), "private-sample".to_owned());
    let masked = project(switched, None);
    assert_eq!(masked.state, "DISABLED");
    assert_eq!(masked.key_values.len(), 1);
    assert!(!serde_json::to_string(&masked).unwrap().contains("private-sample"));
}

#[test]
fn plugin_reads_v5_selectors_are_typed_and_names_are_collection_scoped() {
    for expression in [
        r#"domain = "NOTIFY""#,
        r#"source = "CONFIG""#,
        r#"state = "UNKNOWN""#,
        r#"service = "webhook""#,
    ] {
        assert!(Predicate::parse(expression).unwrap().matches(&instance()));
    }
    assert!(!Predicate::parse(r#"domain = "AUDIT""#).unwrap().matches(&instance()));
    for raw in [
        "state=UNKNOWN",
        r#"state = "ONLINE""#,
        r#"source = "OTHER""#,
        r#"service = """#,
        r#"domain = "NOTIFY" AND enabled = true"#,
    ] {
        assert!(Predicate::parse(raw).is_err());
    }
    for query in [
        "pageToken=one&pageToken=two",
        "pageSize=-2",
        "pageSize=4&pageSize=4",
        "filter=%ff",
        "view=DETAIL",
        "filter=untyped",
        "filter=name%3D%22plugins%2Fother%22",
    ] {
        assert!(selection("pluginInstances", Some(query)).is_err());
    }
    assert!(selection("pluginInstances", Some("filter=domain%3D%22AUDIT%22")).is_ok());
    assert!(selection("plugins", Some("filter=domain%3D%22AUDIT%22")).is_err());
    assert_eq!(instance_domain("builtin:webhook:notify:primary +%站"), Some(PluginContractDomain::Notify));
    for id in [
        "builtin:webhook:other:x",
        "builtin:webhook:notify:",
        "builtin:webhook:notify:a/b",
        "builtin:webhook:notify:..",
        ":audit:x",
    ] {
        assert!(instance_domain(id).is_none());
    }
}
proptest! {
    #[test]
    fn plugin_reads_v5_reject_unquoted_and_trailing_filter_input(raw in "[a-zA-Z0-9_-]{0,120}") {
        for key in ["domain","source","state","service"]{
            let unquoted=format!("{key} = {raw}");
            let malformed=format!(r#"{key} = "{raw}" extra"#);
            prop_assert!(Predicate::parse(&unquoted).is_err());
            prop_assert!(Predicate::parse(&malformed).is_err());
        }
    }
}
