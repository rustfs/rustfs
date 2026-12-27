// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;
use serde_json::json;

const SCANNER: &str = "/rustfs/admin/v5/configSections/scanner";
const PROVIDER: &str = "/rustfs/admin/v5/configSections/identity_openid%3Aprimary";
const PROVIDER_NAME: &str = "configSections/identity_openid:primary";

fn etag() -> String {
    format!("\"{}\"", "a".repeat(64))
}

fn provider() -> ServerConfig {
    let mut config = ServerConfig::new();
    let mut kvs = defaults().unwrap()[IDENTITY_OPENID_SUB_SYS].clone();
    set_kvs_value(&mut kvs, OIDC_CONFIG_URL, "https://issuer.invalid/config".into());
    set_kvs_value(&mut kvs, OIDC_CLIENT_ID, "existing".into());
    set_kvs_value(&mut kvs, OIDC_CLIENT_SECRET, "existing-sensitive-value".into());
    set_kvs_value(&mut kvs, "future", "retain".into());
    config
        .0
        .entry(IDENTITY_OPENID_SUB_SYS.into())
        .or_default()
        .insert("primary".into(), kvs);
    config
}

fn patch(path: &str, mask: &str, body: Value) -> S3Result<Edit> {
    Edit::patch(path, mask, serde_json::from_value(body).map_err(|_| invalid())?)
}

fn reset(path: &str, keys: Value) -> S3Result<Edit> {
    let body = serde_json::from_value(json!({"etag":etag(),"keys":keys})).map_err(|_| invalid())?;
    Edit::reset(&format!("{path}:reset"), body)
}

#[test]
fn config_patch_changes_only_selected_keys_and_keeps_omitted_credentials() {
    let before = provider();
    let edit = patch(
        PROVIDER,
        "values.client_id",
        json!({"name": PROVIDER_NAME,"etag":etag(),"values":{"client_id":"updated"}}),
    )
    .unwrap();
    let after = edit.apply(&before).unwrap();
    let mut expected = before.clone();
    set_kvs_value(
        expected
            .0
            .get_mut(IDENTITY_OPENID_SUB_SYS)
            .unwrap()
            .get_mut("primary")
            .unwrap(),
        OIDC_CLIENT_ID,
        "updated".into(),
    );
    assert_eq!(after, expected);
    assert_eq!(edit.apply(&after).unwrap(), after);
    let clear = reset(PROVIDER, json!(["client_secret"])).unwrap();
    let cleared = clear.apply(&after).unwrap();
    let target = clear.kvs(&cleared).unwrap();
    assert!(target.get(OIDC_CLIENT_SECRET).is_empty());
    assert_eq!(target.get(OIDC_CLIENT_ID), "updated");
    assert_eq!(target.get("future"), "retain");
    // Provider persistence requires its discovery URL. Clearing just this
    // field must not cause the rest of the provider to disappear.
    let reset_url = reset(PROVIDER, json!(["config_url"])).unwrap();
    let removed = reset_url.apply(&before).unwrap();
    assert!(reset_url.validate_provider(&before, &removed).is_err());
}

#[test]
fn config_patch_enforces_typed_fields_and_binds_paths_to_the_payload() {
    let body = json!({"name":"configSections/scanner","etag":etag(),"values":{"speed":"slow"}});
    let edit = patch(SCANNER, "values.speed", body.clone()).unwrap();
    let before = ServerConfig::new();
    let changed = edit.apply(&before).unwrap();
    assert_eq!(edit.kvs(&changed).unwrap().get(SCANNER_SPEED), "slow");
    let clear = reset(SCANNER, json!(["speed"])).unwrap();
    assert_eq!(clear.apply(&changed).unwrap(), before);
    for mask in [
        "",
        "*",
        "speed",
        "values",
        "values.speed,values.speed",
        "values.speed,secrets.client_secret",
        "secrets.speed",
    ] {
        assert!(patch(SCANNER, mask, body.clone()).is_err(), "{mask}");
    }
    for fields in [
        json!({"speed":"arbitrary"}),
        json!({"speed":12}),
        json!({"speed":null}),
        json!({"delay":"NaN"}),
        json!({"cycle":"-1"}),
        json!({"unknown":"any"}),
    ] {
        let key = fields.as_object().unwrap().keys().next().unwrap();
        assert!(
            patch(
                SCANNER,
                &format!("values.{key}"),
                json!({"name":"configSections/scanner","etag":etag(),"values":fields})
            )
            .is_err()
        );
    }
    assert!(patch(PROVIDER, "values.speed", body.clone()).is_err());
    assert!(patch("/rustfs/admin/v5/configSections/scanner%2Fother", "values.speed", body.clone()).is_err());
    let mut mismatched = body;
    mismatched["etag"] = json!("bad");
    assert!(patch(SCANNER, "values.speed", mismatched).is_err());
    assert!(reset(SCANNER, json!([])).is_err());
    assert!(reset(SCANNER, json!(["speed", "speed"])).is_err());
    assert!(reset(SCANNER, json!(["*"])).is_err());
    assert!(reset(SCANNER, json!(["unknown"])).is_err());
}

#[test]
fn config_secret_rotation_requires_write_only_fields_and_never_accepts_a_mask() {
    let rotate = |value: &str| {
        patch(
            PROVIDER,
            "secrets.client_secret",
            json!({"name":PROVIDER_NAME,"etag":etag(),"secrets":{"client_secret":value}}),
        )
    };
    for forbidden in [
        "",
        " ",
        REDACTED_VALUE,
        "***redacted***",
        "[REDACTED]",
        "********",
        "••••",
        "line\nbreak",
    ] {
        assert!(rotate(forbidden).is_err());
    }
    assert!(
        patch(
            PROVIDER,
            "values.client_secret",
            json!({"name":PROVIDER_NAME,"etag":etag(),"values":{"client_secret":"private"}})
        )
        .is_err()
    );
    assert!(
        patch(
            PROVIDER,
            "secrets.client_id",
            json!({"name":PROVIDER_NAME,"etag":etag(),"secrets":{"client_id":"public"}})
        )
        .is_err()
    );
    let old = provider();
    let same = rotate("existing-sensitive-value").unwrap();
    assert_eq!(same.apply(&old).unwrap(), old);
    let edit = rotate("replacement").unwrap();
    let after = edit.apply(&old).unwrap();
    assert_eq!(edit.kvs(&after).unwrap().get(OIDC_CLIENT_SECRET), "replacement");
    assert_ne!(edit.binding(b"test-key").unwrap(), same.binding(b"test-key").unwrap());
    assert_ne!(edit.binding(b"test-key").unwrap(), edit.binding(b"other-key").unwrap());
}

#[test]
fn config_json_rejects_invalid_explicit_maps_and_duplicate_keys() {
    for object in [
        r#"null"#,
        r#"{}"#,
        r#"[]"#,
        r#"{"a":42}"#,
        r#"{"a":"first","\u0061":"second"}"#,
    ] {
        for group in ["values", "secrets"] {
            let body = format!(r#"{{"name":"configSections/scanner","etag":"revision","{group}":{object}}}"#);
            assert!(serde_json::from_str::<Patch>(&body).is_err());
        }
    }
    for value in [
        json!({"etag":etag()}),
        json!({"etag":etag(),"keys":null}),
        json!({"etag":etag(),"keys":["speed"],"requestId":null}),
    ] {
        assert!(serde_json::from_value::<Reset>(value).is_err());
    }
    for query in [
        "updateMask=x&updateMask=y",
        "updateMask=x&requestId=bad",
        "updateMask=x&extra=y",
    ] {
        assert!(parse_query::<PatchQuery>(Some(query)).is_err());
    }
}

#[test]
fn parity_reset_is_an_explicit_storage_class_change() {
    let before = ServerConfig::new();
    let path = "/rustfs/admin/v5/configSections/storage_class";
    let standard = reset(path, json!([CLASS_STANDARD])).unwrap().storage_check(&before);
    assert!(standard.explicit_standard && !standard.explicit_rrs);
    let rrs = reset(path, json!([CLASS_RRS])).unwrap().storage_check(&before);
    assert!(!rrs.explicit_standard && rrs.explicit_rrs);
}

#[test]
fn persisted_response_only_acknowledges_confirmed_dynamic_reload() {
    for applied in [false, true] {
        let receipt = Outcome {
            federation: false,
            applied,
            section: json!({"name":"configSections/scanner"}),
        };
        let (status, headers, _) = receipt.respond().unwrap().into_parts();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers.get(CONFIG_APPLIED_HEADER).is_some(), applied);
    }
}

proptest! {
    #[test]
    fn only_an_exact_patch_mask_can_select_a_known_field(mask in ".{0,100}"){
        let body=json!({"name":"configSections/scanner","etag":etag(),"values":{"speed":"slow"}});
        prop_assert_eq!(patch(SCANNER,&mask,body).is_ok(),mask=="values.speed");
    }

    #[test]
    fn untrusted_maps_cannot_produce_empty_or_duplicate_selections(raw in prop::collection::vec(any::<u8>(),0..512)){
        if let Ok(body)=serde_json::from_slice::<Patch>(&raw)
            && let Ok(edit)=Edit::patch(SCANNER,"values.speed",body)
        {
            prop_assert_eq!(edit.changes.len(),1);
            prop_assert!(edit.changes.contains_key(SCANNER_SPEED));
        }
    }
}

#[test]
fn changing_discovery_endpoint_cannot_reuse_an_omitted_secret() {
    let old = provider();
    let mut body = json!({"name":PROVIDER_NAME,"etag":etag(),"values":{"config_url":"https://new.invalid/config"}});
    let edit = patch(PROVIDER, "values.config_url", body.clone()).unwrap();
    let after = edit.apply(&old).unwrap();
    assert!(edit.validate_provider(&old, &after).is_err());
    body["secrets"] = json!({"client_secret":"replacement"});
    let rotation = patch(PROVIDER, "values.config_url,secrets.client_secret", body).unwrap();
    let after = rotation.apply(&old).unwrap();
    rotation.validate_provider(&old, &after).unwrap();
}

#[test]
fn generic_config_preflight_rejects_targets_and_unpersisted_comments() {
    for subsystem in [
        "notify_webhook",
        "notify_webhook:primary",
        "audit_webhook",
        "audit_webhook:primary",
    ] {
        let path = format!("/rustfs/admin/v5/configSections/{subsystem}");
        assert!(reset(&path, json!(["endpoint"])).is_err());
        let body =
            json!({"name":format!("configSections/{subsystem}"),"etag":etag(),"values":{"endpoint":"https://webhook.invalid"}});
        assert!(patch(&path, "values.endpoint", body).is_err());
    }
    let body = json!({"name":"configSections/scanner","etag":etag(),"values":{"comment":"not stored"}});
    assert!(patch(SCANNER, "values.comment", body).is_err());
    assert!(reset(SCANNER, json!(["comment"])).is_err());
}
