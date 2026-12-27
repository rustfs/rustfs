// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::admin_v5::v5_json;
use super::*;
use crate::admin::storage_api::config::{read_admin_config, save_admin_config};
use crate::module_switches::{
    is_audit_module_enabled, is_notify_module_enabled, set_audit_module_enabled, set_notify_module_enabled,
};
use crate::storage_api::server::module_switch::Error as StorageError;
use http::header::HOST;
use rustfs_config::{ENV_AUDIT_ENABLE, ENV_NOTIFY_ENABLE};
use serde_json::json;

const PATH: &str = "/rustfs/admin/v5/moduleSwitches";
const AUTHORITY: &str = "localhost:9001";
const CONFIG: &str = "config/module_switches.json";
const WITHOUT_OVERRIDES: [(&str, Option<&str>); 2] = [(ENV_NOTIFY_ENABLE, None), (ENV_AUDIT_ENABLE, None)];

struct PublishedSwitches {
    notify: bool,
    audit: bool,
}

impl PublishedSwitches {
    fn disable() -> Self {
        let previous = Self {
            notify: is_notify_module_enabled(),
            audit: is_audit_module_enabled(),
        };
        set_notify_module_enabled(false);
        set_audit_module_enabled(false);
        previous
    }
}

impl Drop for PublishedSwitches {
    fn drop(&mut self) {
        set_notify_module_enabled(self.notify);
        set_audit_module_enabled(self.audit);
    }
}

#[test]
#[serial_test::serial]
fn admin_v5_switches_require_server_info_and_check_update_separately() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-switch-auth", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |key, query| answer(edge.clone(), signed(PATH, query, AUTHORITY, key, USER_SECRET, Signed::Header));

        for key in ["info-no-policy", "info-unrelated", "info-denied"] {
            let denied = v5_json(get(key, "").await, StatusCode::FORBIDDEN);
            assert!(denied.get("switches").is_none() && denied.get("etag").is_none());
        }
        let bad = signed(PATH, "", AUTHORITY, "info-allowed", "wrong-secret", Signed::Header);
        v5_json(answer(edge.clone(), bad).await, StatusCode::UNAUTHORIZED);
        v5_json(get("info-allowed", "refresh=true").await, StatusCode::BAD_REQUEST);
        for (method, status) in [
            (Method::PUT, StatusCode::METHOD_NOT_ALLOWED),
            (Method::PATCH, StatusCode::BAD_REQUEST),
        ] {
            let headers = HeaderMap::from_iter([(HOST, HeaderValue::from_static(AUTHORITY))]);
            let request = signed_request_with_headers(Signed::Header, method, PATH, "", ROOT, ROOT_SECRET, headers);
            v5_json(answer(edge.clone(), request).await, status);
        }

        for (client, peer, status) in [
            ("10.8.7.6:7890", "203.0.113.9:4567", StatusCode::OK),
            ("203.0.113.9:7890", "10.8.7.6:4567", StatusCode::FORBIDDEN),
        ] {
            let mut request = signed(PATH, "", AUTHORITY, "info-proxy", USER_SECRET, Signed::Header);
            request.extensions_mut().insert(Some(RemoteAddr(peer.parse().unwrap())));
            request
                .extensions_mut()
                .insert(rustfs_trusted_proxies::ClientInfo::direct(client.parse().unwrap()));
            v5_json(answer(edge.clone(), request).await, status);
        }

        let _restore = PublishedSwitches::disable();
        temp_env::async_with_vars(WITHOUT_OVERRIDES, async {
            let viewer = v5_json(get("info-allowed", "").await, StatusCode::OK);
            assert_eq!(viewer["name"], "moduleSwitches");
            assert!(viewer.get("reloadState").is_none());
            assert!(
                viewer["etag"]
                    .as_str()
                    .is_some_and(|tag| tag.starts_with('"') && tag.ends_with('"'))
            );
            assert_eq!(
                viewer["switches"],
                json!([
                    {"module":"NOTIFY","source":"DEFAULT","enabled":false,"canUpdate":false,"reason":"PERMISSION_DENIED"},
                    {"module":"AUDIT","source":"DEFAULT","enabled":false,"canUpdate":false,"reason":"PERMISSION_DENIED"}
                ])
            );

            let patch = json!({
                "name":"moduleSwitches","etag":viewer["etag"],"switches":[{"module":"NOTIFY","enabled":true}]
            });
            let mut request = crate::server::gateway_handlers::test_support::signed_body_request(
                Method::PATCH,
                PATH,
                "updateMask=switches",
                "info-allowed",
                USER_SECRET,
                Bytes::from(serde_json::to_vec(&patch).unwrap()),
            );
            request
                .headers_mut()
                .insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
            v5_json(answer(edge.clone(), request).await, StatusCode::FORBIDDEN);
            assert_eq!(v5_json(get("info-allowed", "").await, StatusCode::OK), viewer);

            for (policy_name, statements, status, can_update) in [
                (
                    "switch-update-only",
                    json!([{"Effect":"Allow","Action":"admin:ConfigUpdate"}]),
                    StatusCode::FORBIDDEN,
                    false,
                ),
                (
                    "switch-editor",
                    json!([{"Effect":"Allow","Action":["admin:ServerInfo","admin:ConfigUpdate"]}]),
                    StatusCode::OK,
                    true,
                ),
                (
                    "switch-denied",
                    json!([
                        {"Effect":"Allow","Action":["admin:ServerInfo","admin:ConfigUpdate"]},
                        {"Effect":"Deny","Action":"admin:ConfigUpdate"}
                    ]),
                    StatusCode::OK,
                    false,
                ),
            ] {
                let doc = json!({"Version":"2012-10-17","Statement":statements});
                iam.set_policy(policy_name, Policy::parse_config(&serde_json::to_vec(&doc).unwrap()).unwrap())
                    .await
                    .unwrap();
                iam.policy_db_set("info-no-policy", UserType::Reg, false, policy_name)
                    .await
                    .unwrap();
                let body = v5_json(get("info-no-policy", "").await, status);
                if status == StatusCode::OK {
                    assert_eq!(body["etag"], viewer["etag"]);
                    for switch in body["switches"].as_array().unwrap() {
                        assert_eq!(switch["canUpdate"], can_update);
                        assert_eq!(switch.get("reason").is_none(), can_update);
                    }
                }
            }
            assert!(matches!(
                read_admin_config(env.ecstore.clone(), CONFIG).await,
                Err(StorageError::ConfigNotFound)
            ));
        })
        .await;
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_switches_observe_runtime_and_persistence_without_refreshing() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-switch-state", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let read = || answer(edge.clone(), signed(PATH, "", AUTHORITY, ROOT, ROOT_SECRET, Signed::Header));
        let _restore = PublishedSwitches::disable();

        let expected = br#"{"notify_enabled":true,"audit_enabled":false,"private":"not-for-display"}"#;
        let save = |data| save_admin_config(env.ecstore.clone(), CONFIG, data);
        let latest = temp_env::async_with_vars(WITHOUT_OVERRIDES, async {
            let before = crate::server::current_module_switch_snapshot();
            let absent = v5_json(read().await, StatusCode::OK);
            save(expected.to_vec()).await.unwrap();
            let value = v5_json(read().await, StatusCode::OK);
            assert_ne!(value["etag"], absent["etag"]);
            assert_eq!(value["switches"], json!([
                {"module":"NOTIFY","source":"UNKNOWN","enabled":false,"persistedEnabled":true,"canUpdate":false,"reason":"RUNTIME_MISMATCH"},
                {"module":"AUDIT","source":"CONSOLE","enabled":false,"persistedEnabled":false,"canUpdate":true}
            ]));
            assert!(!value.to_string().contains("not-for-display"));
            assert_eq!(value, v5_json(read().await, StatusCode::OK));
            assert_eq!(crate::server::current_module_switch_snapshot(), before);
            assert!(!is_notify_module_enabled());
            assert_eq!(read_admin_config(env.ecstore.clone(), CONFIG).await.unwrap(), expected);

            // Even an identical rewrite must advance the object generation.
            save(expected.to_vec()).await.unwrap();
            let rewritten = v5_json(read().await, StatusCode::OK);
            assert_ne!(rewritten["etag"], value["etag"]);
            assert_eq!(rewritten["switches"], value["switches"]);

            set_notify_module_enabled(true);
            let active = v5_json(read().await, StatusCode::OK);
            assert_eq!(active["etag"], rewritten["etag"]);
            assert_eq!(active["switches"][0], json!({
                "module":"NOTIFY","source":"CONSOLE","enabled":true,"persistedEnabled":true,"canUpdate":true
            }));
            set_notify_module_enabled(false);
            rewritten
        }).await;

        let overrides = [
            (ENV_NOTIFY_ENABLE, Some("off")),
            (ENV_AUDIT_ENABLE, Some("invalid-private-value")),
        ];
        let controlled = temp_env::async_with_vars(overrides, async { v5_json(read().await, StatusCode::OK) }).await;
        assert_eq!(controlled["etag"], latest["etag"]);
        assert_eq!(
            controlled["switches"],
            json!([
                {"module":"NOTIFY","source":"ENV","enabled":false,"persistedEnabled":true,"canUpdate":false,"reason":"ENVIRONMENT_OVERRIDE"},
                {"module":"AUDIT","source":"UNKNOWN","enabled":false,"persistedEnabled":false,"canUpdate":false,"reason":"INVALID_ENVIRONMENT"}
            ])
        );
        assert!(!controlled.to_string().contains("invalid-private-value"));

        for bytes in [Vec::new(), br#"{"notify_enabled":"invalid-secret"}"#.to_vec()] {
            save(bytes).await.unwrap();
            let unavailable = v5_json(read().await, StatusCode::SERVICE_UNAVAILABLE);
            assert!(!unavailable.to_string().contains("invalid-secret"));
            assert!(unavailable.get("switches").is_none() && unavailable.get("etag").is_none());
            let denied = signed(PATH, "", AUTHORITY, "info-no-policy", USER_SECRET, Signed::Header);
            v5_json(answer(edge.clone(), denied).await, StatusCode::FORBIDDEN);
        }
    });
}
