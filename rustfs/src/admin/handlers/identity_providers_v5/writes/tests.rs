// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use http::Method;
use proptest::prelude::*;
use rustfs_iam::oidc::persisted_provider_secret;
use uuid::Uuid;

fn create(enabled: bool) -> Change {
    Change::Create(serde_json::from_value(json!({
        "providerType":"OIDC",
        "settings":{"configUrl":"https://idp.example.com/.well-known/openid-configuration","clientId":"client","displayName":"Team","enabled":enabled},
        "credentials":"test-only-secret"
    })).unwrap())
}

fn etag() -> String {
    format!("\"{}\"", "a".repeat(64))
}

fn patch(fields: Value) -> Update {
    let mut body = json!({"name":"identityProviders/oidc:corp","etag":etag()});
    body.as_object_mut().unwrap().extend(fields.as_object().unwrap().clone());
    serde_json::from_value(body).unwrap()
}

#[test]
fn oidc_partial_updates_preserve_secrets_and_require_disabled_deletion() {
    let mut original = Config::new();
    original
        .0
        .entry("unrelated".into())
        .or_default()
        .insert("other".into(), Default::default());
    let config = configure("corp", create(true), &original).unwrap();
    assert!(configure("corp", create(true), &config).is_err());
    assert!(configure("corp", Change::Delete(etag()), &config).is_err());
    for fields in [
        json!({"settings":{"configUrl":"https://other.example.com/discovery"}}),
        json!({"settings":{"clientId":"another"}}),
        json!({"settings":{"issuer":"https://different.example.com"}}),
        json!({"credentials":"  "}),
    ] {
        assert!(configure("corp", Change::Update(patch(fields)), &config).is_err());
    }
    let change = patch(json!({"settings":{"hideFromUi":true},"enabled":false}));
    change.validate("corp", "enabled,settings").unwrap();
    for mask in [
        "",
        "settings",
        "enabled",
        "settings,enabled,settings",
        "settings,enabled,credentials",
        "enabled,settings,",
    ] {
        assert!(change.validate("corp", mask).is_err());
    }
    assert!(change.validate("other", "enabled,settings").is_err());
    let changed = configure("corp", Change::Update(change), &config).unwrap();
    let next = load_oidc_config_snapshot(Some(&changed));
    let row = next.providers().iter().find(|provider| provider.config.id == "corp").unwrap();
    assert!(!row.config.enabled);
    assert!(row.config.hide_from_ui);
    assert_eq!(row.config.display_name, "Team");
    assert_eq!(persisted_provider_secret(&changed, "corp").as_deref(), Some("test-only-secret"));
    assert_eq!(changed.0["unrelated"], original.0["unrelated"]);
    let new_secret = patch(json!({"settings":{"clientId":"replacement"},"credentials":"new-test-only-secret"}));
    let replaced = configure("corp", Change::Update(new_secret), &changed).unwrap();
    assert_eq!(persisted_provider_secret(&replaced, "corp").as_deref(), Some("new-test-only-secret"));
    let removed = configure("corp", Change::Delete(etag()), &replaced).unwrap();
    assert!(
        !load_oidc_config_snapshot(Some(&removed))
            .providers()
            .iter()
            .any(|entry| entry.config.id == "corp")
    );
    assert!(configure("corp", Change::Update(patch(json!({"enabled":true}))), &removed).is_err());
}

#[test]
fn oidc_revisions_and_receipt_bindings_cover_hidden_changes_without_echo() {
    let config = configure("corp", create(false), &Config::new()).unwrap();
    let mut revision = Revision {
        deployment: Uuid::new_v4(),
        generation: Some(Uuid::new_v4()),
        key: b"test-only",
    };
    let row = |rev: &Revision<'_>, cfg: &Config| current_provider(cfg, "oidc:corp", rev).unwrap();
    let projected = row(&revision, &config);
    let original = projected.etag.as_ref().unwrap();
    assert!(valid_etag(original));
    let rendered = serde_json::to_string(&projected).unwrap();
    for secret in ["test-only-secret", "idp.example.com", "clientId", "clientSecret"] {
        assert!(!rendered.contains(secret));
    }
    let a = Change::Update(patch(json!({"credentials":"first"})));
    let b = Change::Update(patch(json!({"credentials":"second"})));
    assert_ne!(
        binding(revision.key, b"receipt", &a).unwrap(),
        binding(revision.key, b"receipt", &b).unwrap()
    );
    let changed = configure("corp", a, &config).unwrap();
    assert_ne!(row(&revision, &changed).etag, projected.etag);
    revision.generation = Some(Uuid::new_v4());
    assert_ne!(row(&revision, &config).etag, projected.etag);
    assert_ne!(
        row(
            &Revision {
                deployment: Uuid::new_v4(),
                ..revision
            },
            &config
        )
        .etag,
        row(&revision, &config).etag
    );
}

#[test]
fn oidc_revoke_defaults_to_the_signer_parent_and_never_accepts_an_empty_selector() {
    let body = |principal: Option<&str>, reason: &str| {
        let mut object = json!({"etag":etag(),"reason":reason});
        if let Some(name) = principal {
            object["principal"] = json!(name);
        }
        serde_json::from_value::<Revoke>(object).unwrap()
    };
    assert_eq!(body(None, "maintenance").target("account").unwrap(), "account");
    assert_eq!(body(Some("users/other"), "maintenance").target("account").unwrap(), "other");
    for principal in ["", "someone", "users/", "users/../other", "groups/other"] {
        assert!(body(Some(principal), "ok").target("account").is_err());
    }
    for bad in [" ", "bad\nreason", &"x".repeat(257)] {
        assert!(body(None, bad).target("account").is_err());
    }
}

#[test]
fn oidc_revoke_tokens_publishes_only_removed_sessions_once() {
    // Keep the process-wide Express engine and synthetic IAM credentials local to this store.
    const CHILD: &str = "RUSTFS_TEST_ADMIN_V5_EXPRESS_OIDC_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let name = concat!(
            "admin::handlers::identity_providers_v5::writes::tests::",
            "oidc_revoke_tokens_publishes_only_removed_sessions_once"
        );
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--test-threads=1", "--color=never"])
            .env(CHILD, "1")
            .env_remove("RUSTFS_ZONES")
            .env_remove("RUSTFS_ZONE_ID")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.lines().any(|line| line.starts_with("test result: ok. 1 passed;")),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    crate::app::gating_test_env::run_large_stack_test("oidc-express-revoke", check_oidc_revocation);
}

async fn check_oidc_revocation() {
    use super::super::GetIdentityProviderV5Handler;
    use crate::admin::runtime_sources::ServerContextSlot;
    use crate::admin::storage_api::config::save_admin_server_config;
    use crate::admin::storage_api::runtime::ECStore;
    use crate::app::express_usecase::{get_or_init_express_engine, publish_revocation_watermark, sync_from_ecstore};
    use crate::storage::storage_api::ecstore_config::com;
    use rustfs_iam::store::{
        Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_s3express::ExpressEngine;
    use std::collections::HashMap;

    async fn response(result: S3Result<AdminResponse>) -> Value {
        let (status, _, mut body) = result.expect("OIDC handler").into_parts();
        assert_eq!(status, StatusCode::OK);
        serde_json::from_slice(&body.store_all_limited(4096).await.unwrap()).unwrap()
    }

    rustfs_credentials::init_global_action_credentials(None, None).unwrap();
    let root = rustfs_credentials::get_global_action_cred().unwrap();
    let (_directory, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    let storage = ObjectStore::new(store.clone());
    storage
        .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
        .await
        .unwrap();
    let iam = rustfs_iam::build_iam_sys(store.clone()).await.unwrap();
    let app = Arc::new(AppContext::with_default_interfaces(
        store.clone(),
        iam.clone(),
        Arc::new(rustfs_kms::KmsServiceManager::new()),
    ));
    assert!(app.publish_action_credentials(root.clone()));
    let engine = get_or_init_express_engine(Some(&app)).await.unwrap();
    publish_revocation_watermark(&store, &engine).await.unwrap();
    let slot = ServerContextSlot::new();
    assert!(slot.install(app));
    let config = configure("corp", create(false), &Config::new()).unwrap();
    save_admin_server_config(store.clone(), &config).await.unwrap();
    let request = |method, suffix: &str| {
        TestRequest::new(method, format!("/rustfs/admin/v5/identityProviders/oidc:corp{suffix}"))
            .credentials(&root.access_key, &root.secret_key, None)
            .extension(slot.clone())
    };
    let provider = response(
        GetIdentityProviderV5Handler
            .call(request(Method::GET, "").build(), Params::new())
            .await,
    )
    .await;
    let revoke = |parent: &str, id: Uuid| {
        let body = json!({"principal":format!("users/{parent}"),"etag":provider["etag"],"reason":"test","requestId":id});
        let req = request(Method::POST, ":revokeTokens")
            .header("content-type", "application/json")
            .body(body.to_string())
            .build();
        IdentityProviderWriteV5Handler::RevokeTokens.call(req, Params::new())
    };
    let issue = async |provider: &str, parent: &str| {
        let expiration = time::OffsetDateTime::now_utc() + time::Duration::hours(1);
        let claims = HashMap::from([
            ("iss".into(), json!("rustfs-oidc")),
            ("oidc_provider".into(), json!(provider)),
            ("sub".into(), json!(parent)),
            ("parent".into(), json!(parent)),
            ("exp".into(), json!(expiration.unix_timestamp())),
        ]);
        let mut session = rustfs_policy::auth::get_new_credentials_with_metadata(&claims, &root.secret_key).unwrap();
        session.parent_user = parent.into();
        iam.set_temp_user(&session.access_key, &session, None).await.unwrap();
        session.access_key
    };
    let first = issue("corp", "alice").await;
    let second = issue("corp", "alice").await;
    let other_provider = issue("partner", "alice").await;
    let other_parent = issue("corp", "bob").await;
    let removed = async |key: &str| matches!(storage.load_user_identity(key, UserType::Sts).await, Err(err) if rustfs_iam::error::is_err_no_such_user(&err));
    let id = Uuid::new_v4();
    let accepted = response(revoke("alice", id).await).await;
    assert_eq!(accepted, json!({"accepted":true}));
    assert!(removed(&first).await && removed(&second).await);
    assert!(storage.load_user_identity(&other_parent, UserType::Sts).await.is_ok());
    let remaining = iam.list_sts_accounts("alice").await.unwrap();
    assert!(remaining.len() == 1 && remaining[0].access_key == other_provider);
    let watermark = engine.sessions.export_revocation_watermark();
    assert_eq!((watermark.global_epoch, watermark.iam_min_epoch), (1, 0));
    assert!(watermark.principal_min_epoch == std::collections::BTreeMap::from([(first, 1), (second, 1)]));

    assert_eq!(response(revoke("alice", Uuid::new_v4()).await).await, accepted);
    assert_eq!(engine.sessions.current_revocation_epoch(), 1);
    // A replay must return the old receipt without selecting newly issued sessions.
    let successor = issue("corp", "alice").await;
    assert_eq!(response(revoke("alice", id).await).await, accepted);
    assert!(storage.load_user_identity(&successor, UserType::Sts).await.is_ok());
    assert_eq!(engine.sessions.current_revocation_epoch(), 1);
    let peer = ExpressEngine::in_memory(store.id, "region".into(), "account".into(), b"test");
    sync_from_ecstore(&store, &peer).await.unwrap();
    let persisted = peer.sessions.export_revocation_watermark();
    assert_eq!((persisted.global_epoch, persisted.iam_min_epoch), (1, 0));
    assert!(persisted.principal_min_epoch == watermark.principal_min_epoch);

    // IAM committed, but failed publication must not seal a successful receipt.
    com::save_config(store, ECStore::EXPRESS_REVOCATION_META_KEY, b"invalid".to_vec())
        .await
        .unwrap();
    let failed = Uuid::new_v4();
    for _ in 0..2 {
        assert_eq!(revoke("bob", failed).await.unwrap_err().code(), &S3ErrorCode::ServiceUnavailable);
        assert!(removed(&other_parent).await);
        assert!(storage.load_user_identity(&other_provider, UserType::Sts).await.is_ok());
    }
}

#[tokio::test]
async fn oidc_typed_requests_reject_ambiguous_or_unsupported_input() {
    let root = "/rustfs/admin/v5/identityProviders";
    for body in [
        r#"{"providerType":"LDAP","settings":{"enabled":true}}"#,
        r#"{"providerType":"OIDC","settings":{"clientSecret":"not-a-setting"}}"#,
        r#"{"providerType":"OIDC","settings":{"enabled":true,"en\u0061bled":false}}"#,
        r#"{"providerType":"OIDC","settings":{"clientId":null}}"#,
        r#"{"providerType":"OIDC","settings":{"allowedGroups":["one,two"]}}"#,
        r#"{"providerType":"OIDC","settings":{"enabled":true},"credentials":null}"#,
        r#"{"providerType":"OIDC","settings":[]}"#,
        r#"{"providerType":"OIDC","settings":{}}"#,
    ] {
        let mut req = TestRequest::new(Method::POST, format!("{root}?providerId=corp"))
            .header("content-type", "application/json")
            .body(body.to_owned())
            .build();
        assert!(create_request(&mut req).await.is_err());
    }
    let action = ":revokeTokens";
    let path = |segment: &str| format!("{root}/{segment}{action}");
    assert_eq!(provider_id(&path("oidc%3Acorp"), action).unwrap(), "corp");
    for id in [
        "oidc:_",
        "oidc:",
        "ldap:example",
        "corp",
        "oidc:bad%2Fid",
        "oidc%253Acorp",
        "oidc:corp:revokeTokens",
    ] {
        assert!(provider_id(&path(id), action).is_err());
    }
    assert!(checked_id(&"a".repeat(255)).is_ok());
    assert!(checked_id(&"a".repeat(256)).is_err());
}

proptest! {
    #[test]
    fn oidc_setting_names_do_not_accept_credential_aliases(raw in ".{0,96}") {
        let body=json!({"providerType":"OIDC","settings":{(raw.clone()):"example"}});
        if serde_json::from_value::<Create>(body).is_ok() {
            prop_assert!(matches!(raw.as_str(), "clientId"|"issuer"|"displayName"|"configUrl"|"redirectUri"|"claimName"|"claimPrefix"|"rolePolicy"|"groupsClaim"|"allowedGroupsClaim"|"rolesClaim"|"emailClaim"|"usernameClaim"));
        }
    }
}
