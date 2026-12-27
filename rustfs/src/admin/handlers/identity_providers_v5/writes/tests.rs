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
