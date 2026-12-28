// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

fn attempt() -> Attempt {
    Attempt {
        deployment: Uuid::new_v4(),
        owner: [1; 32],
        id: Uuid::new_v4(),
    }
}

#[test]
fn rotation_receipt_rejects_other_identities_keys_and_generations() {
    let key = attempt();
    let saved = Record::new(key, "one".into(), [2; 32]);
    assert!(saved.matches(&saved).is_ok());
    assert!(saved.matches(&Record::new(key, "one".into(), [3; 32])).is_err());
    assert!(saved.matches(&Record::new(key, "two".into(), [2; 32])).is_err());
    assert!(saved.validate(Attempt { owner: [2; 32], ..key }).is_err());
    assert!(
        saved
            .validate(Attempt {
                deployment: Uuid::new_v4(),
                ..key
            })
            .is_err()
    );
    assert!(
        saved
            .validate(Attempt {
                id: Uuid::new_v4(),
                ..key
            })
            .is_err()
    );
    let mut corrupt = saved;
    corrupt.finish(Outcome::Committed([2; 32]));
    assert!(corrupt.validate(key).is_err());
}

#[test]
fn rotation_exposes_a_minimal_terminal_key_and_never_reports_an_unconfirmed_write_as_done() {
    let key = attempt();
    let mut saved = Record::new(key, "key%2F1".into(), [2; 32]);
    let pending = saved.operation().expect("running");
    assert_eq!(pending["metadata"]["state"], "RUNNING");
    assert_eq!(pending["done"], false);
    saved.finish(Outcome::Unknown);
    let unknown = saved.reply().expect("unconfirmed");
    assert_eq!(unknown["metadata"]["state"], "UNKNOWN");
    assert_eq!(unknown["done"], false);
    assert!(unknown.get("response").is_none() && unknown.get("error").is_none());
    let mut success = Record::new(key, "key%2F1".into(), [2; 32]);
    success.finish(Outcome::Committed([3; 32]));
    let roundtrip: Record = serde_json::from_slice(&serde_json::to_vec(&success).expect("serialize")).expect("read");
    let operation = roundtrip.reply().expect("completed");
    assert_eq!(operation["done"], true);
    assert_eq!(operation["metadata"]["state"], "SUCCEEDED");
    assert_eq!(operation["metadata"]["target"], "kmsKeys/key%252F1");
    assert_eq!(operation["name"], format!("operations/rotate-kms-key-{}", key.id));
    assert_eq!(
        operation["response"],
        json!({"name":"kmsKeys/key%252F1","state":"ENABLED","etag":revision_etag(&[3;32])})
    );
    assert!(operation.get("error").is_none());
}

#[test]
fn rotation_baseline_refusal_is_terminal_without_resolving_an_earlier_lost_reply() {
    let mut first = Record::new(attempt(), "one".into(), [1; 32]);
    first.finish(rotation_error(&KmsError::io_error("lost reply")));
    let mut second = Record::new(attempt(), "one".into(), [1; 32]);
    second.finish(rotation_error(&KmsError::baseline_version_lost("one", 1)));

    let saved: Record = serde_json::from_slice(&serde_json::to_vec(&second).expect("serialize")).expect("read receipt");
    assert_eq!(saved.reply().expect_err("refused before write").code().as_str(), "PreconditionFailed");
    let refused = saved.operation().expect("refusal");
    assert_eq!(refused["done"], true);
    assert_eq!(refused["metadata"]["state"], "FAILED");
    assert_eq!(refused["error"]["code"], 9);
    assert!(refused.get("response").is_none());
    let unresolved = first.reply().expect("lost receipt");
    assert_eq!(unresolved["done"], false);
    assert_eq!(unresolved["metadata"]["state"], "UNKNOWN");
    assert!(unresolved.get("error").is_none() && unresolved.get("response").is_none());
}

#[test]
fn rotation_failures_keep_the_original_status_and_only_expose_rpc_codes() {
    for (outcome, code) in [
        (Outcome::Conflict, 10),
        (Outcome::Missing, 5),
        (Outcome::Denied, 7),
        (Outcome::Rejected, 9),
        (Outcome::Invalid, 3),
    ] {
        let mut record = Record::new(attempt(), "one".into(), [1; 32]);
        record.finish(outcome);
        assert!(record.reply().is_err());
        let operation = record.operation().expect("failed operation");
        assert_eq!(operation["done"], true);
        assert_eq!(operation["metadata"]["state"], "FAILED");
        assert_eq!(operation["error"]["code"], code);
        assert_eq!(operation["error"]["details"], json!([]));
        assert!(operation.get("response").is_none());
    }
}

#[test]
fn rotation_requires_a_canonical_revision_and_rejects_unknown_body_fields() {
    let etag = revision_etag(&[2; 32]);
    for body in [json!({"etag":etag}), json!({"etag":etag,"requestId":Uuid::new_v4()})] {
        let request: Rotate = serde_json::from_value(body).expect("valid request");
        assert_eq!(revision(&request.etag).expect("revision"), [2; 32]);
    }
    for body in [
        json!({}),
        json!({"etag":etag,"requestId":null}),
        json!({"etag":etag,"requestId":"bad"}),
        json!({"etag":etag,"version":7}),
    ] {
        assert!(serde_json::from_value::<Rotate>(body).is_err());
    }
}

proptest! {
    #[test]
    fn rotation_record_rejects_any_other_owner(owner in any::<[u8;32]>()){
        let key=attempt();
        let record=Record::new(key,"key".to_owned(),[9;32]);
        prop_assert_eq!(record.validate(Attempt{owner,..key}).is_ok(),owner==key.owner);
    }
}
