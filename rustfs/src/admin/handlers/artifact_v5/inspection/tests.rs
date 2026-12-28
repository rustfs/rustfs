// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

fn request(count: usize) -> Value {
    let targets: Vec<_> = (0..count)
        .map(|i| json!({"bucket":"diagnostics","object":format!("objects/key-{i}")}))
        .collect();
    json!({"targets":targets,"encryptionKeyRef":format!("uploads/inspection-public-key-{}",Uuid::new_v4())})
}

fn accepted(input: Value) -> bool {
    serde_json::from_value::<Input>(input).is_ok_and(|body| body.validate().is_ok())
}

#[test]
fn inspection_archive_requires_one_to_sixteen_unique_exact_objects_and_an_owned_key_reference() {
    assert!(!accepted(request(0)));
    assert!(accepted(request(1)));
    assert!(accepted(request(16)));
    assert!(!accepted(request(17)));
    for key in ["", "/absolute", "prefix/", "../outside", "inside/../outside", "other\\path"] {
        let mut value = request(1);
        value["targets"][0]["object"] = json!(key);
        assert!(!accepted(value));
    }
    for field in ["prefix", "recursive", "path", "publicKeyPem"] {
        let mut value = request(1);
        value["targets"][0][field] = json!("forbidden");
        assert!(!accepted(value));
    }
    let mut value = request(2);
    value["targets"][1] = value["targets"][0].clone();
    assert!(!accepted(value.clone()));
    value["targets"][1]["versionId"] = json!(Uuid::new_v4());
    assert!(accepted(value.clone()));
    value["targets"][1]["versionId"] = Value::Null;
    assert!(!accepted(value.clone()));
    value["targets"][1]["versionId"] = json!("null");
    assert!(accepted(value.clone()));
    value["targets"][1] = json!(["diagnostics", "objects/file"]);
    assert!(!accepted(value));
    for name in [
        "file:///tmp/key.pem".to_string(),
        format!("uploads/{}", Uuid::new_v4()),
        format!("uploads/tls-certificate-{}", Uuid::new_v4()),
        format!("uploads/kms-restore-{}", Uuid::new_v4()),
        format!("uploads/inspection-public-key-{}/extra", Uuid::new_v4()),
    ] {
        let mut value = request(1);
        value["encryptionKeyRef"] = json!(name);
        assert!(!accepted(value));
    }
}

#[test]
fn inspection_archive_replay_preserves_order_requested_version_and_recipient() {
    let mut input = serde_json::from_value::<Input>(request(2)).unwrap();
    let key = input.validate().unwrap();
    let binding = Binding {
        key_upload: key,
        deployment: Uuid::new_v4(),
        targets: input
            .targets
            .iter()
            .map(|t| Bound {
                target: t.0.clone(),
                incarnation: Uuid::new_v4(),
                version: Some(Uuid::new_v4()),
                revision: "ab".repeat(32),
            })
            .collect(),
    };
    assert!(binding.valid());
    assert!(binding.matches(key, &input.targets));
    assert!(!binding.matches(Uuid::new_v4(), &input.targets));
    input.targets.swap(0, 1);
    assert!(!binding.matches(key, &input.targets));
    input.targets.swap(0, 1);
    input.targets[0].0.version_id = Some(Uuid::new_v4().to_string());
    assert!(!binding.matches(key, &input.targets));
    let record = Artifact {
        source: Source::Inspection { inspection: binding },
        size: 42,
        sha256: "bc".repeat(32),
        created: OffsetDateTime::now_utc(),
        retired: false,
    };
    let id = Uuid::new_v4();
    let operation = record.operation_value(id).unwrap();
    assert_eq!(operation["name"], format!("operations/create-inspection-archive-{id}"));
    assert_eq!(operation["response"]["name"], format!("artifacts/inspection-archive-{id}"));
    assert_eq!(
        operation["response"]["mediaType"],
        crate::admin::handlers::inspect_archive::INSPECT_ARCHIVE_CONTENT_TYPE
    );
    let wire = operation.to_string();
    for forbidden in ["objects/key-", "diagnostics", &key.to_string()] {
        assert!(!wire.contains(forbidden));
    }
}

proptest! {
    #[test]
    fn inspection_archive_rejects_an_unbound_public_key_reference(value in ".{0,200}") {
        let mut input=request(1);
        input["encryptionKeyRef"]=json!(format!("local/{value}"));
        prop_assert!(!accepted(input));
    }
}
