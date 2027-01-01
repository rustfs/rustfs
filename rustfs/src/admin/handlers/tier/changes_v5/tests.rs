// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn example() -> Value {
    json!({"source":{"provider":"s3","endpoint":"https://example.invalid","bucket":"cold","prefix":"remote/","region":"us-east-1","options":{"storageClass":"STANDARD"}},
           "credentials":{"accessKey":"test-key","secretKey":"unit-test-placeholder"}})
}

#[test]
fn tier_force_is_explicit_and_bound_to_the_request_receipt() {
    let mut payload = example();
    let ordinary: Create = serde_json::from_value(payload.clone()).unwrap();
    assert!(ordinary.force.is_none());
    assert!(serde_json::to_value(&ordinary).unwrap().get("force").is_none());
    payload["force"] = json!(true);
    let forced: Create = serde_json::from_value(payload.clone()).unwrap();
    assert_eq!(forced.force, Some(true));
    assert_ne!(digest(&ordinary).unwrap(), digest(&forced).unwrap());
    for invalid in [json!(null), json!("true"), json!(1)] {
        payload["force"] = invalid;
        assert!(serde_json::from_value::<Create>(payload.clone()).is_err());
    }
}

#[test]
fn tier_changes_keep_both_keys_out_of_response_and_reject_userinfo_or_mixed_credentials() {
    let input: Create = serde_json::from_value(example()).unwrap();
    let row = input.config("COLD").unwrap();
    let visible = render(&row, None);
    assert_eq!(visible["name"], "tiers/COLD");
    assert_eq!(visible["state"], "VALIDATED");
    assert_eq!(visible["source"], example()["source"]);
    assert!(visible.get("etag").is_none());
    assert!(!visible.to_string().contains("test-key"));
    assert!(!visible.to_string().contains("unit-test-placeholder"));
    for endpoint in [
        "https://user@example.invalid",
        "https://example.invalid?credential=hidden",
        "https://example.invalid#fragment",
    ] {
        let mut input = example();
        input["source"]["endpoint"] = json!(endpoint);
        assert!(serde_json::from_value::<Create>(input).unwrap().config("COLD").is_err());
    }
    let mut input = example();
    input["credentials"]["creds"] = json!("mixed");
    assert!(serde_json::from_value::<Create>(input).unwrap().config("COLD").is_err());
}

#[test]
fn tier_change_revision_is_bound_to_name_deployment_and_write_generation() {
    let deployment = Uuid::new_v4();
    let rows = vec![serde_json::from_value::<Create>(example()).unwrap().config("COLD").unwrap()];
    let stamp = [1; 32];
    let tag = tier_etag(deployment, "COLD", stamp);
    assert!(valid_etag(&tag));
    assert_eq!(verify(&rows, deployment, stamp, "tiers/COLD", &tag).unwrap(), 0);
    assert!(verify(&rows, deployment, stamp, "tiers/OTHER", &tag).is_err());
    assert!(verify(&rows, deployment, [2; 32], "tiers/COLD", &tag).is_err());
    assert!(verify(&rows, Uuid::new_v4(), stamp, "tiers/COLD", &tag).is_err());
    assert!(validate_refs(&[]).is_err());
    let row = || Reference {
        name: "tiers/COLD".into(),
        etag: tag.clone(),
    };
    assert!(validate_refs(&[row(), row()]).is_err());
    assert!(validate_refs(&[row()]).is_ok());
}

#[test]
fn tier_update_binds_the_mask_and_never_reuses_secrets_across_destinations() {
    let sample = example();
    let config = serde_json::from_value::<Create>(sample.clone())
        .unwrap()
        .config("COLD")
        .unwrap();
    let mut update =
        json!({"name":"tiers/COLD","etag":tier_etag(Uuid::new_v4(),"COLD",[1;32]),"credentials":sample["credentials"]});
    let request: Update = serde_json::from_value(update.clone()).unwrap();
    assert!(request.validate("COLD", "credentials").is_ok());
    for mask in ["", "credentials,credentials", "source", "credentials,extra"] {
        assert!(request.validate("COLD", mask).is_err());
    }
    assert!(request.validate("ANOTHER", "credentials").is_err());
    assert!(request.edit(&config).is_ok());
    update["source"] = sample["source"].clone();
    update["source"]["endpoint"] = json!("https://different.invalid");
    assert!(
        serde_json::from_value::<Update>(update.clone())
            .unwrap()
            .edit(&config)
            .is_err()
    );
    update["source"] = Value::Null;
    assert!(serde_json::from_value::<Update>(update).is_err());
}

#[test]
fn tier_replay_requires_the_original_request_and_preserves_unconfirmed_state() {
    let key = receipt::Key::new(Uuid::new_v4(), [4; 32], Uuid::new_v4());
    let record = receipt::Record::new(key, MethodKind::Delete, [3; 32]);
    let query = record.replay(MethodKind::Delete, [3; 32]).unwrap();
    assert_eq!(query["done"], false);
    assert!(query["response"].is_null());
    assert!(record.replay(MethodKind::Clear, [3; 32]).is_err());
    assert!(record.replay(MethodKind::Delete, [8; 32]).is_err());
    assert!(!serde_json::to_string(&record).unwrap().contains("secretKey"));
}

proptest::proptest! {
    #[test]
    fn tier_mutation_inputs_do_not_accept_unknown_secret_fields(field in "[a-z]{1,20}") {
        let mut input=example();
        input["credentials"][format!("extra_{field}")]=json!("forbidden");
        proptest::prop_assert!(serde_json::from_value::<Create>(input).is_err());
    }
}

#[test]
fn tier_delete_force_is_explicit_and_bound_to_the_request_receipt() {
    let refs = vec![Reference {
        name: "tiers/WARM".to_owned(),
        etag: "tag".to_owned(),
    }];
    let ordinary = parse_query::<DeleteQuery>(Some("etag=tag")).unwrap();
    let forced = parse_query::<DeleteQuery>(Some("etag=tag&force=true")).unwrap();
    assert!(!ordinary.force);
    assert!(forced.force);
    assert_eq!(removal_digest(&refs, false).unwrap(), digest(&refs).unwrap());
    assert_ne!(removal_digest(&refs, true).unwrap(), digest(&refs).unwrap());
    for query in ["etag=tag&force=1", "etag=tag&force=maybe", "etag=tag&force=false&force=true"] {
        assert!(parse_query::<DeleteQuery>(Some(query)).is_err());
    }
}
