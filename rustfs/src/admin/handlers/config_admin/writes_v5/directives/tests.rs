// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use proptest::prelude::*;

fn edit(mode: Mode, text: &str) -> Update {
    Update {
        mode,
        directives: text.into(),
        etag: format!("\"{}\"", "a".repeat(64)),
        request_id: None,
    }
}
fn provider() -> ServerConfig {
    let mut before = ServerConfig::new();
    let mut kvs = defaults().unwrap()[IDENTITY_OPENID_SUB_SYS].clone();
    set_kvs_value(&mut kvs, OIDC_CONFIG_URL, "https://issuer.invalid/discovery".into());
    set_kvs_value(&mut kvs, OIDC_CLIENT_SECRET, "fixture-not-for-output".into());
    before
        .0
        .entry(IDENTITY_OPENID_SUB_SYS.into())
        .or_default()
        .insert("work".into(), kvs);
    before
}

#[test]
fn scoped_exports_cannot_replace_secrets_or_reuse_them_at_another_issuer() {
    let before = provider();
    for selector in [None, Some(parse_config_selector("identity_openid:work").unwrap())] {
        let text = render(before.clone(), selector).unwrap();
        assert!(text.contains(REDACTED_VALUE));
        assert!(!text.contains("fixture-not-for-output"));
        for mode in [Mode::Replace, Mode::Set] {
            assert!(edit(mode, &text).parse().is_err());
        }
    }
    let update = edit(Mode::Set, "identity_openid:work config_url=https://other.invalid");
    assert!(update.candidate(&before, &update.etag, &update.parse().unwrap()).is_err());
    for key in [
        "access_key",
        "account-key",
        "secret",
        "api_key",
        "connection_string",
        "dsn",
        "session_token",
        "auth_header",
    ] {
        assert!(sensitive(key, "credential"));
    }
    assert!(sensitive("endpoint", "https://user:pass@example.invalid/path"));
}

#[test]
fn revision_fences_all_targets_and_receipts_bind_the_mode_and_content() {
    let deployment = Uuid::new_v4();
    let observed = revision(deployment, None, b"key").unwrap();
    let current = revision(deployment, Some(Uuid::new_v4()), b"key").unwrap();
    assert_ne!(observed, current);
    assert_ne!(observed, revision(Uuid::new_v4(), None, b"key").unwrap());
    let mut update = edit(Mode::Set, "scanner cycle=61");
    update.etag = observed;
    let prior = provider();
    let directives = update.parse().unwrap();
    let changed = update.candidate(&prior, &update.etag, &directives).unwrap();
    assert_eq!(
        changed
            .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
            .unwrap()
            .get(SCANNER_CYCLE),
        "61"
    );
    assert!(matches!(update.candidate(&changed,&current,&directives),Err(err) if err.code().as_str()=="EtagMismatch"));
    let binding = update.binding(b"key").unwrap();
    assert_eq!(binding, update.binding(b"key").unwrap());
    update.mode = Mode::Replace;
    assert_ne!(binding, update.binding(b"key").unwrap());
    update.mode = Mode::Set;
    update.directives = "scanner cycle=62".into();
    assert_ne!(binding, update.binding(b"key").unwrap());
    let reply = ResultView {
        federation: true,
        restart_required: true,
    };
    let saved = serde_json::to_value(reply).unwrap();
    assert_eq!(saved, json!({"federation":true,"restart_required":true}));
    let replay = ResultView::saved(saved).unwrap();
    assert!(replay.federation && replay.restart_required);
}

#[test]
fn delete_and_replace_preserve_their_scope_and_reject_ambiguous_inputs() {
    let before = provider();
    let delete = edit(Mode::Delete, "identity_openid:work");
    let next = delete.candidate(&before, &delete.etag, &delete.parse().unwrap()).unwrap();
    assert!(next.0.get(IDENTITY_OPENID_SUB_SYS).is_none_or(|s| !s.contains_key("work")));
    let multi = "scanner cycle=61\nstorage_class standard=EC:2";
    assert!(edit(Mode::Set, multi).parse().is_err());
    let replace = edit(Mode::Replace, multi);
    let next = replace.candidate(&before, &replace.etag, &replace.parse().unwrap()).unwrap();
    assert!(next.0.get(IDENTITY_OPENID_SUB_SYS).is_none_or(|s| !s.contains_key("work")));
    for query in ["key=one&key=two", "key=%GG", "other=key"] {
        assert!(parse_query::<Query>(Some(query)).is_err());
    }
    for extra in [
        json!({"requestId":null}),
        json!({"requestId":"bad"}),
        json!({"unexpected":true}),
    ] {
        let mut body = json!({"mode":"SET","directives":"scanner cycle=61","etag":replace.etag});
        body.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        assert!(serde_json::from_value::<Update>(body).is_err());
    }
    let delete_url = edit(Mode::Delete, "identity_openid:work config_url");
    assert!(matches!(
        delete_url.candidate(&before, &delete_url.etag, &delete_url.parse().unwrap()),
        Err(err) if err.code() == &S3ErrorCode::InvalidArgument
    ));
}

#[test]
fn non_editable_target_and_ldap_subsystems_are_rejected_omitted_and_preserved_on_replace() {
    let mut before = provider();
    let mut audit = defaults().unwrap()["audit_webhook"].clone();
    set_kvs_value(&mut audit, "endpoint", "https://audit.invalid/hook".into());
    set_kvs_value(&mut audit, "auth_token", "audit-secret".into());
    before
        .0
        .entry("audit_webhook".into())
        .or_default()
        .insert("ops".into(), audit.clone());
    let mut notify = defaults().unwrap()["notify_webhook"].clone();
    set_kvs_value(&mut notify, "endpoint", "https://notify.invalid/hook".into());
    before
        .0
        .entry("notify_webhook".into())
        .or_default()
        .insert("events".into(), notify.clone());
    let mut ldap = KVS::new();
    set_kvs_value(&mut ldap, "server_addr", "ldaps://ldap.invalid:636".into());
    before
        .0
        .entry("identity_ldap".into())
        .or_default()
        .insert(DEFAULT_DELIMITER.into(), ldap.clone());

    for (mode, directive) in [
        (Mode::Set, "audit_webhook:ops endpoint=https://evil.invalid"),
        (Mode::Delete, "audit_webhook:ops"),
        (Mode::Replace, "audit_webhook:ops endpoint=https://evil.invalid"),
        (Mode::Set, "notify_webhook:events endpoint=https://evil.invalid"),
        (Mode::Delete, "notify_webhook:events"),
        (Mode::Replace, "notify_webhook:events endpoint=https://evil.invalid"),
        (Mode::Set, "identity_ldap server_addr=ldaps://evil.invalid:636"),
        (Mode::Delete, "identity_ldap"),
        (Mode::Replace, "identity_ldap server_addr=ldaps://evil.invalid:636"),
    ] {
        let err = edit(mode, directive).parse().expect_err(directive);
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "{directive}");
    }

    for selector in ["audit_webhook", "audit_webhook:ops", "notify_webhook:events", "identity_ldap"] {
        let err = render(before.clone(), Some(parse_config_selector(selector).unwrap())).expect_err(selector);
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "{selector}");
    }

    let exported = render(before.clone(), None).unwrap();
    assert!(exported.contains("identity_openid:work"));
    for forbidden in [
        "audit_webhook",
        "notify_webhook",
        "identity_ldap",
        "audit.invalid",
        "notify.invalid",
        "ldap.invalid",
    ] {
        assert!(!exported.contains(forbidden), "GET directives must omit {forbidden}: {exported}");
    }

    let replace = edit(Mode::Replace, "scanner cycle=61");
    let next = replace.candidate(&before, &replace.etag, &replace.parse().unwrap()).unwrap();
    assert_eq!(next.0.get("audit_webhook").and_then(|m| m.get("ops")), Some(&audit));
    assert_eq!(next.0.get("notify_webhook").and_then(|m| m.get("events")), Some(&notify));
    assert_eq!(next.0.get("identity_ldap").and_then(|m| m.get(DEFAULT_DELIMITER)), Some(&ldap));
    assert!(next.0.get(IDENTITY_OPENID_SUB_SYS).is_none_or(|s| !s.contains_key("work")));
}

#[tokio::test]
async fn unsigned_directives_are_denied_before_parsing_or_storage() {
    for (method, handler) in [
        (Method::GET, &GetConfigurationDirectivesHandler as &dyn Operation),
        (Method::PUT, &UpdateConfigurationDirectivesHandler),
    ] {
        let req = TestRequest::new(method, "/rustfs/admin/v5/configuration/directives").build();
        assert!(matches!(handler.call(req,Params::new()).await,Err(err) if err.code()==&S3ErrorCode::AccessDenied));
    }
}

proptest! {
    #[test]
    fn arbitrary_inputs_cannot_admit_empty_or_masked_writes(input in ".{0,128}",delete in any::<bool>()){
        let update=edit(if delete{Mode::Delete}else{Mode::Set},&input);
        if let Ok(directives)=update.parse(){
            prop_assert!(!directives.is_empty());
            prop_assert!(config_update_sub_system(&directives).is_ok());
            for d in directives{for e in d.entries{prop_assert_ne!(e.value.as_deref(),Some(REDACTED_VALUE));}}
        }
    }
}
