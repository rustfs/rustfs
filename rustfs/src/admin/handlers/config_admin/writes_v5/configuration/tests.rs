// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use proptest::prelude::*;

fn etag() -> String {
    format!("\"{}\"", "c".repeat(64))
}

fn patch(entries: Value) -> S3Result<BTreeMap<String, Edit>> {
    let input =
        serde_json::from_value(json!({"name":"configuration","sections":entries,"etag":etag()})).map_err(|_| invalid())?;
    edit_list(input, "sections")
}

fn provider() -> ServerConfig {
    let mut kvs = defaults().unwrap()[IDENTITY_OPENID_SUB_SYS].clone();
    set_kvs_value(&mut kvs, OIDC_CONFIG_URL, "https://issuer.invalid/discovery".into());
    set_kvs_value(&mut kvs, OIDC_CLIENT_SECRET, "existing-sensitive-value".into());
    set_kvs_value(&mut kvs, OIDC_CLIENT_ID, "existing".into());
    let mut config = ServerConfig::new();
    config
        .0
        .entry(IDENTITY_OPENID_SUB_SYS.into())
        .or_default()
        .insert("primary".into(), kvs);
    config
}

#[test]
fn configuration_merges_edits_before_federation_authorization() {
    let before = provider();
    let batch = patch(json!([
        {"section":"configSections/scanner","values":{"speed":"fast"}},
        {"section":"configSections/identity_openid:primary","values":{"client_id":"existing"}}
    ]))
    .unwrap();
    let after = restore::merged(&before, &batch).unwrap();
    assert_eq!(after.0[SCANNER_SUB_SYS][DEFAULT_DELIMITER].get(SCANNER_SPEED), "fast");
    assert_eq!(after.0[IDENTITY_OPENID_SUB_SYS], before.0[IDENTITY_OPENID_SUB_SYS]);
    let batch = patch(json!([{"section":"configSections/identity_openid:primary","values":{"client_id":"changed"}}])).unwrap();
    let after = restore::merged(&before, &batch).unwrap();
    assert_ne!(after.0[IDENTITY_OPENID_SUB_SYS], before.0[IDENTITY_OPENID_SUB_SYS]);
    assert_eq!(
        after.0[IDENTITY_OPENID_SUB_SYS]["primary"].get(OIDC_CLIENT_SECRET),
        "existing-sensitive-value"
    );
    let url =
        patch(json!([{"section":"configSections/identity_openid:primary","values":{"config_url":"https://new.invalid/config"}}]))
            .unwrap();
    assert!(restore::merged(&before, &url).is_err());
}

#[test]
fn configuration_rejects_the_whole_batch_on_any_invalid_scope_or_secret() {
    let first = json!({"section":"configSections/scanner","values":{"speed":"slow"}});
    for second in [
        first.clone(),
        json!({"section":"configSections/notify_webhook:name","values":{"endpoint":"https://example.invalid"}}),
        json!({"section":"configSections/audit_webhook:name","values":{"enable":"on"}}),
        json!({"section":"configSections/identity_openid:primary","values":{"client_secret":"sensitive"}}),
        json!({"section":"configSections/identity_openid:primary","values":{},"secrets":{"client_secret":"*redacted*"}}),
        json!({"section":"configSections/identity_openid:primary","values":{},"secrets":{"client_secret":""}}),
        json!({"section":"configSections/identity_openid:primary","values":{},"secrets":null}),
        json!({"section":"configSections/identity_openid:primary","values":{},"now":true}),
    ] {
        assert!(patch(json!([first, second])).is_err());
    }
    let entry = r#"{"section":"configSections/scanner","values":{"speed":"fast","sp\u0065ed":"slow"}}"#;
    assert!(serde_json::from_str::<SectionInput>(entry).is_err());
    let input = serde_json::from_value(json!({"name":"configuration","sections":[first],"etag":etag()})).unwrap();
    assert!(edit_list(input, "*").is_err());
}

#[test]
fn restored_configuration_compares_effective_values_and_rejects_dedicated_targets() {
    let before = provider();
    let snapshot = encode_config_history_snapshot(&before).unwrap();
    let decoded = decode_config_history_snapshot(&snapshot).unwrap();
    let after = restore::validated(&before, decoded).unwrap();
    assert_eq!(before.0[IDENTITY_OPENID_SUB_SYS], after.0[IDENTITY_OPENID_SUB_SYS]);
    let mut reordered = before.clone();
    reordered
        .0
        .get_mut(IDENTITY_OPENID_SUB_SYS)
        .unwrap()
        .get_mut("primary")
        .unwrap()
        .0
        .reverse();
    assert_eq!(restore::validated(&before, reordered).unwrap(), before);
    let mut bad = before.clone();
    bad.0
        .entry("notify_webhook".into())
        .or_default()
        .insert("unauthorized-scope".into(), KVS::default());
    assert!(restore::validated(&before, bad).is_err());
    let mut invalid = before.clone();
    set_kvs_value(
        invalid
            .0
            .get_mut(SCANNER_SUB_SYS)
            .unwrap()
            .get_mut(DEFAULT_DELIMITER)
            .unwrap(),
        SCANNER_SPEED,
        "invalid".into(),
    );
    assert!(restore::validated(&before, invalid).is_err());
}

#[test]
fn purging_configuration_history_requires_distinct_exact_names_and_confirmation() {
    let a = Uuid::new_v4();
    let b = Uuid::new_v4();
    let first = format!("configRevisions/{a}");
    let second = format!("configRevisions/{b}");
    let parse = |revisions: Value, confirm: bool| {
        purge_ids(&serde_json::from_value(json!({"revisions":revisions,"etag":etag(),"confirm":confirm})).unwrap())
    };
    assert_eq!(parse(json!([second, first]), true).unwrap(), BTreeSet::from([a, b]));
    for invalid in [
        json!([]),
        json!(["all"]),
        json!(["configRevisions/*"]),
        json!([first, first]),
        json!([a]),
        json!([format!("configRevisions/{a}/unrelated")]),
    ] {
        assert!(parse(invalid, true).is_err());
    }
    assert!(parse(json!([second]), false).is_err());
    let too_many = (0..101)
        .map(|_| format!("configRevisions/{}", Uuid::new_v4()))
        .collect::<Vec<_>>();
    assert!(parse(json!(too_many), true).is_err());
}

#[tokio::test]
async fn unsigned_configuration_requests_cannot_read_or_mutate() {
    for (method, path, handler) in [
        (
            Method::GET,
            "/rustfs/admin/v5/configuration",
            &GetConfigurationV5Handler as &dyn Operation,
        ),
        (Method::PATCH, "/rustfs/admin/v5/configuration", &UpdateConfigurationV5Handler),
        (Method::POST, "/rustfs/admin/v5/configRevisions:purge", &PurgeConfigRevisionsV5Handler),
        (
            Method::POST,
            "/rustfs/admin/v5/configRevisions/invalid:restore",
            &RestoreConfigRevisionV5Handler,
        ),
    ] {
        let reply = handler.call(TestRequest::new(method, path).build(), Params::new()).await;
        assert!(matches!(reply,Err(error) if error.code()==&S3ErrorCode::AccessDenied));
    }
}

proptest! {
    #[test]
    fn accepted_purge_revision_names_are_canonical(id in ".{0,96}"){
        let input=Purge{etag:etag(),revisions:vec![id.clone()],confirm:true,request_id:None};
        if let Ok(ids)=purge_ids(&input){
            prop_assert_eq!(ids.len(),1);
            prop_assert_eq!(id,format!("configRevisions/{}",ids.first().unwrap()));
        }
    }
}
