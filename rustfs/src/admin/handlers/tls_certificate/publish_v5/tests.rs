// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

fn input() -> Input {
    Input {
        resource_id: tls_publish::RESOURCE.into(),
        expected_target_revision: format!("bootstrap-{}", "ab".repeat(32)),
        issuance_id: Uuid::new_v4().to_string(),
        upload: format!("uploads/tls-certificate-{}", Uuid::new_v4()),
        request_id: None,
    }
}

fn media_for(input: &Input) -> Value {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let pair = rcgen::generate_simple_self_signed(vec!["server.example".to_string()]).expect("temporary identity");
    json!({
        "schema_version":tls_publish::SCHEMA,"resource_id":input.resource_id,
        "expected_target_revision":input.expected_target_revision,"issuance_id":input.issuance_id,
        "certificate_pem":pair.cert.pem(),"private_key_pem":pair.signing_key.serialize_pem(),
    })
}

#[test]
fn publication_requires_its_original_issuance_revision_target_and_key_pair() {
    let input = input();
    let generation = Uuid::new_v4();
    let media = media_for(&input);
    let decode = |value: &Value| media::decode(&input, &serde_json::to_vec(value).unwrap(), generation);
    assert_eq!(decode(&media).expect("matching media").reserved_revision, Some(generation));
    let other = media_for(&input);
    for (field, value) in [
        ("resource_id", json!("another-server")),
        ("expected_target_revision", json!(Uuid::new_v4())),
        ("issuance_id", json!(Uuid::new_v4())),
        ("schema_version", json!("unknown")),
        ("reserved_revision", json!(Uuid::new_v4())),
        ("private_key_pem", other["private_key_pem"].clone()),
        (
            "certificate_pem",
            json!(format!(
                "{}{}",
                media["certificate_pem"].as_str().unwrap(),
                other["certificate_pem"].as_str().unwrap()
            )),
        ),
    ] {
        let mut changed = media.clone();
        changed[field] = value;
        assert!(decode(&changed).is_err(), "unexpected acceptance for {field}");
    }
}

#[test]
fn upload_and_request_id_binding_rejects_wrong_purpose_or_an_ambiguous_id() {
    let mut input = input();
    let (upload, id) = input.ids().expect("implicit receipt");
    assert_eq!(upload, id);
    let request = Uuid::new_v4();
    input.request_id = Some(request.to_string());
    assert_eq!(input.ids().unwrap(), (upload, request));
    let mut serialized = serde_json::to_value(&input).unwrap();
    serialized["requestId"] = Value::Null;
    assert!(serde_json::from_value::<Input>(serialized.clone()).is_err());
    serialized["requestId"] = json!(request);
    serialized["privateKeyPem"] = json!("forbidden");
    assert!(serde_json::from_value::<Input>(serialized).is_err());
    for prefix in ["", "kms-restore-", "bucket-metadata-"] {
        input.upload = format!("uploads/{prefix}{upload}");
        assert!(input.ids().is_err());
    }
    input.upload = format!("uploads/tls-certificate-{upload}");
    input.issuance_id = Uuid::nil().to_string();
    assert!(input.ids().is_err());
    input.issuance_id = request.to_string();
    input.expected_target_revision = "bootstrap-0".to_string();
    assert!(input.ids().is_err());
}

#[test]
fn a_lost_publication_needs_the_reserved_generation_the_issuance_and_listener_observation() {
    let input = input();
    let mut receipt = Receipt::new(Uuid::new_v4(), [2; 32], input.ids().unwrap().1, input);
    let mut state = tls_publish::CertificateState {
        schema_version: tls_publish::SCHEMA,
        resource_id: tls_publish::RESOURCE,
        target_revision: receipt.input.expected_target_revision.clone(),
        certificate_fingerprint: "bc".repeat(32),
        not_after_unix: 2_000_000_000,
        last_issuance_id: None,
        observed_certificate_fingerprint: None,
    };
    assert!(receipt.observe(&state) == Outcome::Admitted);
    assert_eq!(receipt.operation().unwrap()["metadata"]["state"], "UNKNOWN");
    state.target_revision = receipt.generation.to_string();
    state.last_issuance_id = Some(Uuid::new_v4());
    assert!(receipt.observe(&state) == Outcome::Conflict);
    state.last_issuance_id = Some(Uuid::parse_str(&receipt.input.issuance_id).unwrap());
    receipt.outcome = receipt.observe(&state);
    let pending = receipt.operation().unwrap();
    assert_eq!(pending["done"], false);
    assert_eq!(pending["metadata"]["state"], "RUNNING");
    assert!(pending.get("response").is_none());
    state.observed_certificate_fingerprint = Some("af".repeat(32));
    assert!(receipt.observe(&state) == Outcome::Reloading);
    state.observed_certificate_fingerprint = Some(state.certificate_fingerprint.clone());
    receipt.outcome = receipt.observe(&state);
    let observed = receipt.operation().unwrap();
    assert_eq!(observed["response"], certificate_view(&state).unwrap());
    assert_eq!(observed["done"], true);
    assert_eq!(observed["metadata"]["cancelable"], false);
    assert!(!observed.to_string().contains(&receipt.input.issuance_id));
    assert!(!observed.to_string().contains(&receipt.input.upload));
    let saved = serde_json::to_string(&receipt).unwrap();
    assert!(!saved.contains("pem") && !saved.contains("PRIVATE KEY"));
    state.target_revision = Uuid::new_v4().to_string();
    receipt.outcome = receipt.observe(&state);
    let superseded = receipt.operation().unwrap();
    assert_eq!(superseded["error"]["code"], 10);
    assert!(superseded.get("response").is_none());
}

proptest! {
    #[test]
    fn arbitrary_upload_bytes_do_not_form_a_bound_publication(data in prop::collection::vec(any::<u8>(), 0..4096)) {
        prop_assert!(media::decode(&input(),&data,Uuid::new_v4()).is_err());
    }
}
