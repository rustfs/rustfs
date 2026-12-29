// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::admin_v5::{v5_json, v5_revision};
use super::*;
use crate::admin::storage_api::config::{
    read_admin_server_config_snapshot, read_optional_admin_server_config, save_admin_config, save_admin_server_config,
};
use crate::module_switches::{
    is_audit_module_enabled, is_notify_module_enabled, set_audit_module_enabled, set_notify_module_enabled,
};
use crate::server::module_switch::{
    PersistedModuleSwitches, current_persisted_module_switches, persisted_module_switches_configured,
    set_persisted_module_switches,
};
use rustfs_config::audit::AUDIT_WEBHOOK_SUB_SYS;
use rustfs_config::notify::NOTIFY_WEBHOOK_SUB_SYS;
use rustfs_config::server_config::{Config as ServerConfig, KVS};
use rustfs_config::{ENABLE_KEY, WEBHOOK_AUTH_TOKEN, WEBHOOK_ENDPOINT};
use serde_json::{Value, json};

const AUDIT: &str = "/rustfs/admin/v5/auditTargets";
const NOTIFY: &str = "/rustfs/admin/v5/notificationTargets";
const TARGETS: [(&str, &str); 2] = [(AUDIT, "auditTargets"), (NOTIFY, "notificationTargets")];
const AUTHORITY: &str = "localhost:9001";
const READER: &str = "info-unrelated";
const BOTH: &str = "storage-allowed";
const INCLUDE: &str = "includeModuleState=true";
const ENDPOINT: &str = "http://127.0.0.1:9/private-route";
const TOKEN: &str = "private-target-token";
const INVALID: &str = "invalid-private-setting";

// The legacy notification inventory refreshes the shared switch cache.
struct RestoreSwitches {
    persisted: PersistedModuleSwitches,
    configured: bool,
    audit: bool,
    notify: bool,
}

impl RestoreSwitches {
    fn capture() -> Self {
        Self {
            persisted: current_persisted_module_switches(),
            configured: persisted_module_switches_configured(),
            audit: is_audit_module_enabled(),
            notify: is_notify_module_enabled(),
        }
    }
}

impl Drop for RestoreSwitches {
    fn drop(&mut self) {
        set_persisted_module_switches(self.persisted, self.configured);
        set_audit_module_enabled(self.audit);
        set_notify_module_enabled(self.notify);
    }
}

fn policy(statements: Value) -> Policy {
    let doc = json!({"Version":"2012-10-17","Statement":statements});
    Policy::parse_config(&serde_json::to_vec(&doc).unwrap()).unwrap()
}

fn request(path: &str, key: &str, query: &str) -> HttpRequest<Empty<Bytes>> {
    let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
    signed(path, query, AUTHORITY, key, secret, Signed::Header)
}

fn checked(result: (StatusCode, HeaderMap, Bytes), status: StatusCode) -> Value {
    let wire = String::from_utf8_lossy(&result.2);
    for private in ["127.0.0.1", "private-route", TOKEN, INVALID, WEBHOOK_AUTH_TOKEN] {
        assert!(!wire.contains(private), "target response disclosed a private value");
    }
    v5_json(result, status)
}

fn targets(entries: &[(&str, &str)]) -> ServerConfig {
    let mut config = ServerConfig::new();
    for subsystem in [AUDIT_WEBHOOK_SUB_SYS, NOTIFY_WEBHOOK_SUB_SYS] {
        for &(id, enabled) in entries {
            let mut kvs = KVS::new();
            kvs.insert(ENABLE_KEY.to_owned(), enabled.to_owned());
            kvs.insert(WEBHOOK_ENDPOINT.to_owned(), ENDPOINT.to_owned());
            kvs.insert(WEBHOOK_AUTH_TOKEN.to_owned(), TOKEN.to_owned());
            config.0.entry(subsystem.to_owned()).or_default().insert(id.to_owned(), kvs);
        }
    }
    config
}

#[test]
#[serial_test::serial]
fn admin_v5_targets_authorize_each_inventory_and_optional_module_even_when_empty() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-target-permissions", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let read = json!({"Effect":"Allow","Action":"admin:GetBucketTarget"});
        let info = json!({"Effect":"Allow","Action":"admin:ServerInfo"});
        for (key, statements) in [
            (READER, json!([read])),
            (BOTH, json!([read, info])),
            ("info-denied", json!([read, info, {"Effect":"Deny","Action":"admin:ServerInfo"}])),
            ("storage-denied", json!([read, info, {"Effect":"Deny","Action":"admin:GetBucketTarget"}])),
            (
                "quota-writer",
                json!([{"Effect":"Allow","Action":"admin:GetBucketTarget","Resource":"arn:aws:s3:::one-bucket"}]),
            ),
        ] {
            iam.set_policy(key, policy(statements)).await.unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |path: &str, key: &str, query: &str| answer(edge.clone(), request(path, key, query));
        let _restore = RestoreSwitches::capture();
        set_audit_module_enabled(true);
        set_notify_module_enabled(false);
        assert!(
            read_optional_admin_server_config(env.ecstore.clone())
                .await
                .unwrap()
                .is_none()
        );
        for (path, field) in TARGETS {
            for key in ["info-allowed", "info-no-policy", "storage-denied", "quota-writer"] {
                let error = checked(get(path, key, INCLUDE).await, StatusCode::FORBIDDEN);
                assert_eq!(error.as_object().unwrap().len(), 1);
            }
            let bad = signed(path, "", AUTHORITY, READER, "wrong-secret", Signed::Header);
            checked(answer(edge.clone(), bad).await, StatusCode::UNAUTHORIZED);
            for query in ["", "includeModuleState=false"] {
                assert_eq!(checked(get(path, BOTH, query).await, StatusCode::OK), json!({(field):[]}));
            }
            for key in [READER, "info-denied"] {
                let list = checked(get(path, key, INCLUDE).await, StatusCode::OK);
                assert_eq!(list[field], json!([]));
                assert_eq!(list["moduleStatus"]["state"], "PERMISSION_DENIED");
                assert!(list.get("moduleEnabled").is_none());
            }
            let list = checked(get(path, BOTH, INCLUDE).await, StatusCode::OK);
            assert_eq!(list[field], json!([]));
            assert_eq!(list["moduleStatus"]["state"], "AVAILABLE");
            assert_eq!(list["moduleEnabled"], path == AUDIT);
            for query in [
                "unknown=x",
                "includeModuleState=1",
                "pageSize=-1",
                "filter=status",
                "view=basic",
            ] {
                checked(get(path, BOTH, query).await, StatusCode::BAD_REQUEST);
            }
            let mut repeated = request(path, BOTH, INCLUDE);
            *repeated.uri_mut() = format!("{path}?{INCLUDE}&includeModuleState=false").parse().unwrap();
            checked(answer(edge.clone(), repeated).await, StatusCode::BAD_REQUEST);
        }
        for query in ["view=ARN", "view=FULL"] {
            checked(get(AUDIT, BOTH, query).await, StatusCode::BAD_REQUEST);
        }
        let arns = checked(get(NOTIFY, READER, "view=ARN").await, StatusCode::OK);
        assert_eq!(arns, json!({"notificationTargets":[]}));
        // Only authorized callers who ask for the optional section may observe a broken switch file.
        save_admin_config(env.ecstore.clone(), "config/module_switches.json", INVALID.as_bytes().to_vec())
            .await
            .unwrap();
        for (path, field) in TARGETS {
            assert_eq!(checked(get(path, BOTH, "").await, StatusCode::OK), json!({(field):[]}));
            for (key, state) in [(READER, "PERMISSION_DENIED"), (BOTH, "UNAVAILABLE")] {
                let list = checked(get(path, key, INCLUDE).await, StatusCode::OK);
                assert_eq!(list[field], json!([]));
                assert_eq!(list["moduleStatus"]["state"], state);
                assert!(list.get("moduleEnabled").is_none());
            }
        }
        assert!(is_audit_module_enabled() && !is_notify_module_enabled());
        assert!(
            read_optional_admin_server_config(env.ecstore.clone())
                .await
                .unwrap()
                .is_none()
        );
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_target_subscriptions_enforce_bucket_scoped_target_denies() {
    use crate::admin::storage_api::bucket::metadata::BUCKET_NOTIFICATION_CONFIG;
    use crate::app::storage_api::bucket::metadata_sys;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-target-subscription-scope", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        save_admin_server_config(env.ecstore.clone(), &targets(&[("primary", "off")]))
            .await
            .unwrap();
        let xml = br#"<NotificationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
            <QueueConfiguration><Id>photos</Id><Queue>arn:rustfs:sqs:us-east-1:primary:webhook</Queue>
            <Event>s3:ObjectCreated:Put</Event></QueueConfiguration>
        </NotificationConfiguration>"#;
        for bucket in ["notify-hidden", "notify-visible"] {
            env.make_bucket(bucket, false).await;
            env.ecstore
                .update_bucket_metadata_config(bucket, BUCKET_NOTIFICATION_CONFIG, xml.to_vec())
                .await
                .unwrap();
        }
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let statements = json!([
            {"Effect":"Allow","Action":"admin:GetBucketTarget","Resource":"*"},
            {"Effect":"Allow","Action":["s3:ListBucket","s3:GetBucketNotification"],"Resource":"arn:aws:s3:::notify-*"},
            {"Effect":"Deny","Action":"admin:GetBucketTarget","Resource":"arn:aws:s3:::notify-hidden"}
        ]);
        iam.set_policy(READER, policy(statements)).await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let path = "/rustfs/admin/v5/notificationTargets/webhook:primary/subscriptions";
        let get = |key: &str, query: &str| answer(edge.clone(), request(path, key, query));

        let owner = checked(get(ROOT, "").await, StatusCode::OK);
        assert_eq!(owner["subscriptions"].as_array().unwrap().len(), 2);
        assert_eq!(owner["subscriptions"][0]["bucket"], "notify-hidden");
        let reader = checked(get(READER, "pageSize=1").await, StatusCode::OK);
        assert_eq!(reader["subscriptions"], json!([owner["subscriptions"][1]]));
        assert_eq!(reader["subscriptions"][0]["bucket"], "notify-visible");
        assert!(reader.get("nextPageToken").is_none());
        let hidden = checked(get(READER, "filter=bucket%20%3D%20%22notify-hidden%22").await, StatusCode::OK);
        assert_eq!(hidden, json!({"subscriptions":[]}));
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_targets_redact_configuration_and_isolate_failure_without_probing() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-target-projection", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        let settings = targets(&[("active", "on"), ("disabled", "off"), ("invalid", INVALID)]);
        save_admin_server_config(env.ecstore.clone(), &settings).await.unwrap();
        let generation = || read_admin_server_config_snapshot(env.ecstore.clone());
        let before = generation().await.unwrap().generation().unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |path: &str, query: &str| answer(edge.clone(), request(path, ROOT, query));

        for (path, field) in TARGETS {
            let value = checked(get(path, "").await, StatusCode::OK);
            assert_eq!(value.as_object().unwrap().len(), 1);
            let rows = value[field].as_array().unwrap();
            assert_eq!(rows.len(), 3);
            for (row, (id, enabled, state)) in rows.iter().zip([
                ("active", true, "UNKNOWN"),
                ("disabled", false, "DISABLED"),
                ("invalid", false, "ERROR"),
            ]) {
                let mut expected = json!({
                    "name":format!("{field}/webhook:{id}"),"kind":"webhook","source":"CONFIG",
                    "enabled":enabled,"state":state,"settings":{},"etag":v5_revision(&row["etag"])
                });
                if path == NOTIFY {
                    expected["arn"] = json!(format!("arn:rustfs:sqs:us-east-1:{id}:webhook"));
                }
                if state == "ERROR" {
                    expected["lastError"] = json!({"field":"enabled","reason":"CONFIGURATION_INVALID"});
                }
                assert_eq!(row, &expected);
            }
            if path == NOTIFY {
                assert_eq!(checked(get(path, "view=FULL").await, StatusCode::OK), value);
                checked(get(path, "view=ARN").await, StatusCode::SERVICE_UNAVAILABLE);
            }
        }
        assert_eq!(generation().await.unwrap().generation(), Some(before));

        // The old inventory uses a strict parser and skips disabled destinations.
        save_admin_server_config(env.ecstore.clone(), &targets(&[("active", "on"), ("disabled", "off")]))
            .await
            .unwrap();
        checked(get(NOTIFY, "view=ARN").await, StatusCode::SERVICE_UNAVAILABLE);
        let _restore = RestoreSwitches::capture();
        for (path, field) in [
            ("/rustfs/admin/v3/audit/target/list", "audit_endpoints"),
            ("/rustfs/admin/v3/target/list", "notification_endpoints"),
        ] {
            let (status, _, bytes) = get(path, "").await;
            assert_eq!(status, StatusCode::OK);
            let legacy: Value = serde_json::from_slice(&bytes).unwrap();
            let endpoints = legacy[field].as_array().unwrap();
            assert!(
                endpoints
                    .iter()
                    .any(|row| row["account_id"] == "active" && row["service"] == "webhook")
            );
            assert!(!endpoints.iter().any(|row| row["account_id"] == "disabled"));
        }

        save_admin_config(env.ecstore.clone(), "config/config.json", INVALID.as_bytes().to_vec())
            .await
            .unwrap();
        for (path, _) in TARGETS {
            checked(get(path, "").await, StatusCode::SERVICE_UNAVAILABLE);
            checked(answer(edge.clone(), request(path, "info-no-policy", "")).await, StatusCode::FORBIDDEN);
        }
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_targets_scope_the_directory_and_cursors_to_the_serving_instance() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-target-cursors", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        iam.set_policy(READER, policy(json!([{"Effect":"Allow","Action":"admin:GetBucketTarget"}])))
            .await
            .unwrap();
        let (_peer_dir, peer_store, peer_slot) = isolated_admin_peer().await;
        for (store, local) in [(&env.ecstore, "local-only"), (&peer_store, "peer-only")] {
            let config = targets(&[("match-b", "off"), (local, "off"), ("match-a", "off")]);
            save_admin_server_config(store.clone(), &config).await.unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let peer = assemble_s3_stack(&config, None, assembly(peer_slot)).unwrap();
        let get = |path: &str, key: &str, query: &str| answer(edge.clone(), request(path, key, query));
        let filter = "filter=name%20%3A%20%22MATCH-%22";
        let mut continuations = Vec::new();
        for (path, field) in TARGETS {
            let local = checked(get(path, READER, "").await, StatusCode::OK);
            let remote = checked(answer(peer.clone(), request(path, ROOT, "")).await, StatusCode::OK);
            let limited = checked(get(path, READER, INCLUDE).await, StatusCode::OK);
            assert_eq!(limited[field], local[field]);
            assert_eq!(limited["moduleStatus"]["state"], "PERMISSION_DENIED");
            assert!(limited.get("moduleEnabled").is_none());
            assert!(local.to_string().contains("local-only") && !local.to_string().contains("peer-only"));
            assert!(remote.to_string().contains("peer-only") && !remote.to_string().contains("local-only"));
            checked(answer(peer.clone(), request(path, READER, "")).await, StatusCode::FORBIDDEN);
            let first = checked(get(path, ROOT, &format!("{filter}&pageSize=1")).await, StatusCode::OK);
            assert_eq!(first[field].as_array().unwrap().len(), 1);
            assert_eq!(first[field][0]["name"], format!("{field}/webhook:match-a"));
            let token = first["nextPageToken"].as_str().unwrap();
            let next = format!("{filter}&pageSize=5&pageToken={token}");
            let last = checked(get(path, ROOT, &next).await, StatusCode::OK);
            assert_eq!(last[field].as_array().unwrap().len(), 1);
            assert_eq!(last[field][0]["name"], format!("{field}/webhook:match-b"));
            assert!(last.get("nextPageToken").is_none());
            for result in [
                get(path, READER, &next).await,
                answer(peer.clone(), request(path, ROOT, &next)).await,
                get(path, ROOT, &format!("{next}&{INCLUDE}")).await,
                get(path, ROOT, &format!("pageToken={token}")).await,
                get(if path == AUDIT { NOTIFY } else { AUDIT }, ROOT, &next).await,
            ] {
                let error = checked(result, StatusCode::BAD_REQUEST);
                assert_eq!(error["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");
            }
            if path == NOTIFY {
                let arns = checked(get(path, ROOT, "view=ARN").await, StatusCode::OK);
                assert_eq!(arns, json!({"notificationTargets":[]}));
                checked(get(path, ROOT, &format!("{next}&view=ARN")).await, StatusCode::BAD_REQUEST);
            }
            let reader_page = checked(get(path, READER, "pageSize=1").await, StatusCode::OK);
            continuations.push((path, format!("pageToken={}", reader_page["nextPageToken"].as_str().unwrap())));
        }
        iam.set_policy(READER, policy(json!([{"Effect":"Deny","Action":"admin:GetBucketTarget"}])))
            .await
            .unwrap();
        for (path, next) in continuations {
            checked(get(path, READER, &next).await, StatusCode::FORBIDDEN);
        }
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_plugin_reads_apply_the_same_instance_denies_and_preserve_saved_secrets() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-plugin-reads", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        let _restore = RestoreSwitches::capture();
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let read = json!({"Effect":"Allow","Action":"admin:GetBucketTarget","Resource":"*"});
        let deny =
            json!({"Effect":"Deny","Action":"admin:GetBucketTarget","Resource":"arn:aws:s3:::builtin:webhook:notify:private"});
        iam.set_policy(READER, policy(json!([read, deny]))).await.unwrap();
        iam.set_policy(BOTH, policy(json!([{"Effect":"Allow","Action":"admin:ServerInfo","Resource":"*"}])))
            .await
            .unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = false;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |path: &str, key: &str, query: &str| answer(edge.clone(), request(path, key, query));
        for (path, field) in [
            ("/rustfs/admin/v5/extensions", "extensions"),
            ("/rustfs/admin/v5/plugins", "plugins"),
        ] {
            checked(get(path, READER, "").await, StatusCode::FORBIDDEN);
            let first = checked(get(path, BOTH, "pageSize=1").await, StatusCode::OK);
            assert_eq!(first[field].as_array().unwrap().len(), 1);
            assert!(first["nextPageToken"].is_string());
        }
        let plugins = "/rustfs/admin/v5/pluginInstances";
        let extensions = "/rustfs/admin/v5/extensionInstances";
        for path in [plugins, extensions] {
            checked(get(path, BOTH, "").await, StatusCode::FORBIDDEN);
            checked(get(path, READER, "pageSize=-1").await, StatusCode::BAD_REQUEST);
        }
        assert!(
            read_optional_admin_server_config(env.ecstore.clone())
                .await
                .unwrap()
                .is_none()
        );
        save_admin_server_config(env.ecstore.clone(), &targets(&[("public", "on"), ("private", "off")]))
            .await
            .unwrap();
        let generation = || read_admin_server_config_snapshot(env.ecstore.clone());
        let before = generation().await.unwrap().generation().unwrap();
        for (path, field) in [(plugins, "pluginInstances"), (extensions, "extensionInstances")] {
            let page = v5_json(get(path, READER, "").await, StatusCode::OK);
            let rows = page[field].as_array().unwrap();
            assert_eq!(rows.len(), 3);
            assert!(
                rows.iter()
                    .any(|row| row["name"] == format!("{field}/builtin:webhook:audit:private"))
            );
            assert!(!page.to_string().contains("builtin:webhook:notify:private"));
            assert!(!page.to_string().contains(TOKEN));
            let notify = v5_json(get(path, READER, "filter=domain%3D%22NOTIFY%22").await, StatusCode::OK);
            assert_eq!(notify[field].as_array().unwrap().len(), 1);
            assert_eq!(notify[field][0]["name"], format!("{field}/builtin:webhook:notify:public"));
        }
        let private = format!("{plugins}/builtin:webhook:notify:private");
        let public = format!("{plugins}/builtin:webhook:notify:public");
        checked(get(&private, READER, "").await, StatusCode::FORBIDDEN);
        checked(get(&public, BOTH, "").await, StatusCode::FORBIDDEN);
        checked(get(&public, READER, "pageSize=1").await, StatusCode::BAD_REQUEST);
        let detail = v5_json(get(&public, READER, "").await, StatusCode::OK);
        assert!(!detail.to_string().contains(TOKEN));
        assert!(
            detail["keyValues"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["key"] == WEBHOOK_AUTH_TOKEN && item["value"] == "***redacted***")
        );
        let saved = v5_json(get(plugins, READER, "filter=state%3D%22UNKNOWN%22").await, StatusCode::OK);
        assert!(saved["pluginInstances"].as_array().unwrap().contains(&detail));
        assert_eq!(generation().await.unwrap().generation(), Some(before));
    });
}
