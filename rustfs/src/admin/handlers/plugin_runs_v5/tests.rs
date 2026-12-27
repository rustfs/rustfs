// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

#[test]
fn create_requires_a_named_versioned_object_and_never_accepts_caller_authority() {
    let valid = json!({"idempotencyKey":"admit-1","object":{"bucket":"photos","object":"in/test","versionId":"v1"}});
    let input = serde_json::from_value::<Create>(valid.clone()).unwrap();
    assert_eq!(input.object.version_id, "v1");
    for invalid in [
        json!({"bucket":"photos","object":"in/test"}),
        json!({"bucket":"photos","object":"in/test","versionId":null}),
        json!({"bucket":"photos","object":"in/test","versionId":"v1","user":"other"}),
        json!(["photos", "in/test", "v1"]),
    ] {
        let mut value = valid.clone();
        value["object"] = invalid;
        assert!(serde_json::from_value::<Create>(value).is_err());
    }
    for key in ["accessKey", "delegation", "actualSignerAccessKey", "instanceId", "requestId"] {
        let mut value = valid.clone();
        value[key] = json!("override");
        assert!(serde_json::from_value::<Create>(value).is_err());
    }
    assert!(
        serde_json::from_str::<Create>(
            r#"{"idempotencyKey":"x","object":{"bucket":"a","object":"k","versionId":"v1","versionId":"v2"}}"#
        )
        .is_err()
    );
    assert!(parse_query::<CreateQuery>(Some("instanceId=x&instanceId=y")).is_err());
    assert!(parse_query::<EventsQuery>(Some("filter=state")).is_err());
}

#[test]
fn replay_deadlines_preserve_exact_instants_and_cancellation_cannot_choose_an_epoch() {
    assert_eq!(deadline_micros("1970-01-01T01:00:01.000123+01:00").unwrap(), 1_000_123);
    for raw in ["1970-01-01T00:00:00Z", "2030-01-01T00:00:00.0000001Z", "not-a-time"] {
        assert!(deadline_micros(raw).is_err());
    }
    assert!(serde_json::from_str::<Cancel>(r#"{}"#).is_ok());
    for raw in [r#"{"epoch":4}"#, r#"{"requestId":null}"#, r#"{"runId":"x"}"#] {
        assert!(serde_json::from_str::<Cancel>(raw).is_err());
    }
    assert_eq!(state_filter(Some("state = \"RETRY_WAIT\"")).unwrap(), Some(State::RetryWait));
    for raw in [
        "state = RUNNING",
        "state = \"running\"",
        "state = \"RUNNING\" trailing",
        "state={\"QUEUED\":null}",
        "key = \"FAILED\"",
    ] {
        assert!(state_filter(Some(raw)).is_err());
    }
}

proptest! {
    #[test]
    fn only_canonical_non_nil_run_identifiers_are_accepted(raw in ".{0,72}") {
        if let Ok(id) = parse_id(&raw) {
            prop_assert!(!id.is_nil());
            prop_assert_eq!(id.to_string(),raw);
        }
    }

    #[test]
    fn state_filters_require_one_supported_quoted_name(raw in ".{0,100}") {
        if let Ok(Some(value))=state_filter(Some(&raw)) {
            let expression = format!("state = {}",serde_json::to_string(&value).unwrap());
            prop_assert_eq!(state_filter(Some(&expression)).unwrap(),Some(value));
        }
    }
}
