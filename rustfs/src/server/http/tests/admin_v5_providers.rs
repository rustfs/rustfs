// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::{v5_json, v5_revision};
use super::*;
use crate::admin::storage_api::config::{read_optional_admin_server_config, save_admin_config};
use rustfs_config::ENABLE_KEY;
use rustfs_config::oidc::{
    ENV_IDENTITY_OPENID_CONFIG_URL, IDENTITY_OPENID_SUB_SYS, OIDC_ALLOWED_GROUPS, OIDC_CLIENT_ID, OIDC_CLIENT_SECRET,
    OIDC_CONFIG_URL, OIDC_DISPLAY_NAME, OIDC_HIDE_FROM_UI, OIDC_ISSUER, OIDC_REDIRECT_URI, OIDC_REDIRECT_URI_DYNAMIC,
    OIDC_ROLE_POLICY,
};
use rustfs_config::server_config::{Config as ServerConfig, KVS};
use serde_json::{Value, json};

const COLLECTION: &str = "/rustfs/admin/v5/identityProviders";
const LDAP: &str = "/rustfs/admin/v5/identityProviders/ldap%3Asame";
const OIDC: &str = "/rustfs/admin/v5/identityProviders/oidc%3Asame";
const CONFIG_PATH: &str = "config/config.json";
const AUTHORITY: &str = "localhost:9001";
const READER: &str = "info-allowed";

fn request(key: &str, path: &str, query: &str) -> HttpRequest<Empty<Bytes>> {
    let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
    signed(path, query, AUTHORITY, key, secret, Signed::Header)
}

fn checked(result: (StatusCode, HeaderMap, Bytes), status: StatusCode) -> Value {
    let body = String::from_utf8_lossy(&result.2);
    for private in [
        "private-",
        "127.0.0.1",
        "lookup_bind",
        "clientSecret",
        "clientId",
        "client_secret",
        "rolePolicy",
        "issuer",
    ] {
        assert!(!body.contains(private), "provider response contained private configuration");
    }
    v5_json(result, status)
}

fn ldap_config(ids: &[&str]) -> ServerConfig {
    let mut config = ServerConfig::new();
    let instances = config.0.entry("identity_ldap".into()).or_default();
    for &id in ids {
        let mut kvs = KVS::new();
        kvs.insert(ENABLE_KEY.into(), "on".into());
        kvs.insert("lookup_bind_password".into(), "private-password".into());
        kvs.insert("lookup_bind_dn".into(), "private-dn".into());
        kvs.insert("server_addr".into(), "private-address".into());
        instances.insert(id.to_owned(), kvs);
    }
    config
}

fn configured_providers() -> ServerConfig {
    let mut config = ldap_config(&["same", "team +%组", "_"]);
    let instances = config.0.entry(IDENTITY_OPENID_SUB_SYS.to_owned()).or_default();
    for (id, display) in [("_", "Default"), ("same", "Disabled"), ("env-w10", "Persisted")] {
        let mut kvs = KVS::new();
        for (key, value) in [
            (ENABLE_KEY, "off"),
            (OIDC_DISPLAY_NAME, display),
            (OIDC_CLIENT_SECRET, "private-secret"),
            (OIDC_CLIENT_ID, "private-client"),
            (OIDC_CONFIG_URL, "http://127.0.0.1:9/private-discovery"),
            (OIDC_REDIRECT_URI, "https://private-callback.invalid"),
            (OIDC_ISSUER, "private-issuer"),
            (OIDC_ALLOWED_GROUPS, "private-group"),
            (OIDC_ROLE_POLICY, "private-policy"),
            (OIDC_HIDE_FROM_UI, "true"),
            (OIDC_REDIRECT_URI_DYNAMIC, "false"),
        ] {
            kvs.insert(key.into(), value.into());
        }
        instances.insert(id.to_owned(), kvs);
    }
    config
}

#[test]
#[serial_test::serial]
fn admin_v5_providers_distinguish_absent_and_broken_configuration_after_authorization() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-providers-auth", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |key: &str, path: &str, query: &str| answer(edge.clone(), request(key, path, query));
        for path in [COLLECTION, LDAP, OIDC] {
            for key in ["info-unrelated", "info-no-policy", "info-denied", "info-proxy"] {
                checked(get(key, path, "").await, StatusCode::FORBIDDEN);
            }
            let bad_signature = signed(path, "", AUTHORITY, READER, "wrong-secret", Signed::Header);
            checked(answer(edge.clone(), bad_signature).await, StatusCode::UNAUTHORIZED);
        }
        assert_eq!(
            checked(get(READER, COLLECTION, "providerType=LDAP").await, StatusCode::OK),
            json!({"identityProviders":[]})
        );
        checked(get(READER, LDAP, "").await, StatusCode::NOT_FOUND);
        for query in [
            "providerType=openid",
            "providerType=",
            "pageSize=-1",
            "filter=unsupported",
            "view=FULL",
        ] {
            checked(get(READER, COLLECTION, query).await, StatusCode::BAD_REQUEST);
        }
        let mut duplicate = request(READER, COLLECTION, "providerType=OIDC");
        *duplicate.uri_mut() = format!("{COLLECTION}?providerType=OIDC&providerType=LDAP").parse().unwrap();
        checked(answer(edge.clone(), duplicate).await, StatusCode::BAD_REQUEST);
        for query in ["view=BASIC", "providerType=LDAP", "pageSize=1"] {
            checked(get(READER, LDAP, query).await, StatusCode::BAD_REQUEST);
        }
        for key in ["same", "ldap%3A", "other%3Asame", "ldap%3A.."] {
            checked(get(READER, &format!("{COLLECTION}/{key}"), "").await, StatusCode::BAD_REQUEST);
        }
        assert!(
            read_optional_admin_server_config(env.ecstore.clone())
                .await
                .unwrap()
                .is_none()
        );
        save_admin_config(env.ecstore.clone(), CONFIG_PATH, b"private-broken-config".to_vec())
            .await
            .unwrap();
        for path in [COLLECTION, OIDC, LDAP] {
            checked(get(READER, path, "").await, StatusCode::SERVICE_UNAVAILABLE);
            checked(get("info-denied", path, "").await, StatusCode::FORBIDDEN);
        }
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_providers_return_only_effective_public_fields_and_exact_typed_names() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-providers-projection", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |path: &str, query: &str| answer(edge.clone(), request(READER, path, query));
        temp_env::async_with_vars(
            [
                (ENV_IDENTITY_OPENID_CONFIG_URL, None),
                ("RUSTFS_IDENTITY_OPENID_CONFIG_URL_same", None),
                ("RUSTFS_IDENTITY_OPENID_CONFIG_URL_env-w10", Some("http://127.0.0.1:9/private-override")),
                ("RUSTFS_IDENTITY_OPENID_ENABLE_env-w10", Some("on")),
                ("RUSTFS_IDENTITY_OPENID_CLIENT_SECRET_env-w10", Some("")),
                ("RUSTFS_IDENTITY_OPENID_DISPLAY_NAME_env-w10", Some("SSO")),
                ("RUSTFS_IDENTITY_OPENID_HIDE_FROM_UI_env-w10", Some("off")),
                ("RUSTFS_IDENTITY_OPENID_REDIRECT_URI_DYNAMIC_env-w10", Some("on")),
            ],
            async {
                let override_path = "/rustfs/admin/v5/identityProviders/oidc%3Aenv-w10";
                let mut from_env = checked(get(override_path, "").await, StatusCode::OK);
                let initial_revision = v5_revision(&from_env["etag"]).to_owned();
                assert_eq!(from_env, json!({
                    "name":"identityProviders/oidc:env-w10","providerType":"OIDC","enabled":true,"credentialsConfigured":false,
                    "etag":initial_revision,"settings":{"source":"ENV","displayName":"SSO","hideFromUi":false,"redirectUriDynamic":true}
                }));
                assert!(read_optional_admin_server_config(env.ecstore.clone()).await.unwrap().is_none());
                // The legacy KVS form preserves the LDAP subsystem alongside native OIDC.
                save_admin_config(env.ecstore.clone(), CONFIG_PATH, configured_providers().marshal().unwrap()).await.unwrap();
                let read = || read_optional_admin_server_config(env.ecstore.clone());
                let before = read().await.unwrap().unwrap().generation.unwrap();
                let refreshed = checked(get(override_path, "").await, StatusCode::OK);
                // A config generation change invalidates the revision even for a stable environment override.
                assert_ne!(v5_revision(&refreshed["etag"]), initial_revision);
                from_env["etag"] = refreshed["etag"].clone();
                assert_eq!(refreshed, from_env);
                let oidc = checked(get(OIDC, "").await, StatusCode::OK);
                assert_eq!(oidc, json!({
                    "name":"identityProviders/oidc:same","providerType":"OIDC","enabled":false,"credentialsConfigured":true,
                    "etag":v5_revision(&oidc["etag"]),"settings":{"source":"PERSISTED","displayName":"Disabled","hideFromUi":true,"redirectUriDynamic":false}
                }));
                let ldap = checked(get(LDAP, "").await, StatusCode::OK);
                assert_eq!(ldap, json!({
                    "name":"identityProviders/ldap:same","providerType":"LDAP","enabled":true,"credentialsConfigured":true,
                    "etag":v5_revision(&ldap["etag"]),"settings":{}
                }));
                checked(get("/rustfs/admin/v5/identityProviders/ldap%3ASame", "").await, StatusCode::NOT_FOUND);
                let special = checked(get("/rustfs/admin/v5/identityProviders/ldap%3Ateam%20%2B%25%E7%BB%84", "").await, StatusCode::OK);
                assert_eq!(special["name"], "identityProviders/ldap:team +%组");
                let default = checked(get("/rustfs/admin/v5/identityProviders/oidc%3Adefault", "").await, StatusCode::OK);
                assert_eq!(default["settings"]["displayName"], "Default");
                let ldap_default = checked(get("/rustfs/admin/v5/identityProviders/ldap%3A_", "").await, StatusCode::OK);
                assert_eq!(ldap_default["name"], "identityProviders/ldap:_");
                let all = checked(get(COLLECTION, "").await, StatusCode::OK);
                let rows = all["identityProviders"].as_array().unwrap();
                assert!(rows.contains(&ldap) && rows.contains(&oidc) && rows.contains(&from_env));
                let filtered = checked(get(COLLECTION, "providerType=OIDC").await, StatusCode::OK);
                let rows = filtered["identityProviders"].as_array().unwrap();
                assert!(rows.contains(&oidc) && rows.iter().all(|row| row["providerType"] == "OIDC"));
                assert_eq!(read().await.unwrap().unwrap().generation, Some(before));
            },
        ).await;
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_providers_scope_continuations_to_type_actor_and_serving_instance() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-providers-cursors", || async {
        let (local, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let (_peer_dir, peer_store, peer_slot) = isolated_admin_peer().await;
        for (store, id) in [(&local.ecstore, "local"), (&peer_store, "peer")] {
            save_admin_config(store.clone(), CONFIG_PATH, ldap_config(&[id, "same"]).marshal().unwrap())
                .await
                .unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let peer = assemble_s3_stack(&config, None, assembly(peer_slot)).unwrap();
        let list = |key: &str, query: &str| answer(edge.clone(), request(key, COLLECTION, query));
        let first = checked(list(READER, "pageSize=1&providerType=LDAP").await, StatusCode::OK);
        assert_eq!(first["identityProviders"][0]["name"], "identityProviders/ldap:local");
        let token = first["nextPageToken"].as_str().unwrap();
        let next = format!("pageSize=5&pageToken={token}&providerType=LDAP");
        let last = checked(list(READER, &next).await, StatusCode::OK);
        assert_eq!(last["identityProviders"][0]["name"], "identityProviders/ldap:same");
        assert!(last.get("nextPageToken").is_none());
        let peer_page = checked(
            answer(peer.clone(), request(READER, COLLECTION, "providerType=LDAP")).await,
            StatusCode::OK,
        );
        assert_eq!(peer_page["identityProviders"][0]["name"], "identityProviders/ldap:peer");
        for result in [
            list(ROOT, &next).await,
            list(READER, &format!("pageToken={token}")).await,
            list(READER, &format!("pageToken={token}&providerType=OIDC")).await,
            answer(peer.clone(), request(READER, COLLECTION, &next)).await,
        ] {
            let error = checked(result, StatusCode::BAD_REQUEST);
            assert_eq!(error["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");
        }
        let deny =
            Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"admin:ServerInfo"}]}"#)
                .unwrap();
        iam.set_policy(READER, deny).await.unwrap();
        checked(list(READER, &next).await, StatusCode::FORBIDDEN);
        checked(answer(edge.clone(), request(READER, LDAP, "")).await, StatusCode::FORBIDDEN);
    });
}
