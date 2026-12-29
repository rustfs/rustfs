// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::*;
use proptest::prelude::*;
use serde_json::{Value, json};

fn node(local: bool) -> Target {
    let host = if local { "node-a" } else { "node-b" };
    Target {
        id: mrf::node_id(host),
        host: host.to_owned(),
        local,
    }
}

fn page() -> MrfRevisionPage {
    MrfRevisionPage {
        owner: Uuid::from_u128(8),
        generation: 12,
        rows: vec![MrfRevisionRow {
            id: Uuid::from_u128(2),
            state: "LEGACY_GENERATION_UNKNOWN".into(),
            revision: "a".repeat(64),
            bucket_incarnation_id: Some(Uuid::from_u128(7)),
        }],
        next_cursor: Some(Uuid::from_u128(2)),
    }
}

#[test]
fn owner_selection_rejects_ambiguous_local_targets_and_wildcard_actions() {
    let nodes = [node(false), node(true)];
    assert_eq!(target(&nodes, None).expect("local").id, nodes[1].id);
    assert_eq!(target(&nodes, Some(&nodes[0].id)).expect("selected").id, nodes[0].id);
    for name in ["-", "", &"a".repeat(64)] {
        assert!(target(&nodes, Some(name)).is_err());
    }
    assert!(target(&nodes[..1], None).is_err());
    assert!(target(&[node(true), node(true)], None).is_err());
}

#[test]
fn revisions_must_match_the_signed_page_and_selected_view() {
    let mut first = page();
    assert!(valid_page(&first, None, 1, true));
    assert!(!valid_page(&first, None, 1, false));
    assert!(!valid_page(&first, None, 0, true));
    assert!(!valid_page(&first, first.next_cursor, 1, true));
    first.next_cursor = Some(Uuid::from_u128(3));
    assert!(!valid_page(&first, None, 1, true));
    first.next_cursor = None;
    first.rows[0].revision = "A".repeat(64);
    assert!(!valid_page(&first, None, 1, true));
    first.rows[0].revision = "b".repeat(64);
    first.rows[0].state = "ACTIVE".into();
    assert!(valid_page(&first, None, 1, false));
    first.rows.push(first.rows[0].clone());
    assert!(!valid_page(&first, None, 2, false));
}

#[test]
fn filtered_pages_continue_without_reusing_stale_owner_or_generation() {
    let node = node(true);
    let mut rows = Vec::new();
    let position = consume_page(&node, page(), None, Some("BUCKET_INCARNATION_CHANGED"), &mut rows)
        .expect("filtered page")
        .expect("more");
    assert_eq!(position.after, Uuid::from_u128(2));
    assert!(rows.is_empty());
    let mut next = page();
    next.rows[0].id = Uuid::from_u128(3);
    next.next_cursor = None;
    for (owner, generation) in [(Uuid::from_u128(9), 12), (next.owner, 13)] {
        let changed = MrfRevisionPage {
            owner,
            generation,
            ..next.clone()
        };
        let Err(error) = consume_page(&node, changed, Some(&position), None, &mut rows) else {
            panic!("accepted a page from a different owner or generation");
        };
        assert_eq!(error.code().as_str(), "InvalidPageToken");
        assert!(rows.is_empty());
    }
    assert!(
        consume_page(&node, next, Some(&position), None, &mut rows)
            .expect("same owner generation")
            .is_none()
    );
    let name = format!("nodes/{}/healResponsibilities/{}", node.id, Uuid::from_u128(3));
    assert_eq!(
        serde_json::to_value(&rows[0]).expect("compact view"),
        json!({
            "name":name,"node":format!("nodes/{}",node.id),"state":"LEGACY_GENERATION_UNKNOWN",
            "revision":"a".repeat(64),"bucketIncarnationId":Uuid::from_u128(7)
        })
    );
}

#[test]
fn filters_are_single_exact_states_and_query_parameters_do_not_repeat() {
    assert_eq!(filter_state(r#"state = "ACTIVE""#).expect("active"), "ACTIVE");
    for raw in [
        "active",
        "state=ACTIVE",
        "state = null",
        "state = \"UNKNOWN\"",
        "node = \"ACTIVE\"",
        "state=\"ACTIVE\" AND true",
    ] {
        assert!(filter_state(raw).is_err(), "{raw}");
    }
    for raw in [
        "pageSize=1&pageSize=2",
        "pageToken=a&pageToken=b",
        "view=active",
        "filter=%zz",
        "filter=x&filter=y",
    ] {
        assert!(parse_query::<Query>(Some(raw)).is_err(), "{raw}");
    }
}

fn guard(input: Value, action: Disposition) -> S3Result<(String, Guard)> {
    serde_json::from_value::<ActionBody>(input)
        .map_err(|_| invalid())?
        .guard(action, Uuid::from_u128(2))
}

#[test]
fn refresh_and_recheck_require_different_generation_evidence() {
    let mut input = json!({"expectedRevision":"b".repeat(64)});
    let (revision, refresh) = guard(input.clone(), Disposition::Refresh).expect("unobserved generation");
    assert!(refresh.expected_bucket_incarnation_id.is_none());
    assert_eq!(revision, "b".repeat(64));
    assert!(refresh.request_id.is_some_and(|id| id.get_version_num() == 4));
    assert!(guard(input.clone(), Disposition::Recheck).is_err());
    input["expectedBucketIncarnationId"] = json!(Uuid::from_u128(1));
    input["requestId"] = json!(Uuid::new_v4());
    let (_, recheck) = guard(input.clone(), Disposition::Recheck).expect("known generation");
    assert_eq!(json!(recheck.request_id), input["requestId"]);
    for (field, value) in [
        ("expectedRevision", json!("b".repeat(63))),
        ("expectedRevision", json!("A".repeat(64))),
        ("expectedBucketIncarnationId", json!(Uuid::nil())),
        ("requestId", json!(Uuid::from_u128(1))),
        ("requestId", Value::Null),
        ("actor", json!("client")),
        ("reason", json!("unused")),
        ("acknowledgeBucketIncarnationMismatch", json!(false)),
    ] {
        let mut bad = input.clone();
        bad[field] = value;
        assert!(guard(bad, Disposition::Recheck).is_err(), "{field}");
    }
}

#[test]
fn risk_fields_never_acknowledge_an_unstated_source_or_generation_change() {
    let input = json!({"expectedRevision":"b".repeat(64),"expectedBucketIncarnationId":Uuid::new_v4(),
        "acknowledgeUnverifiedDataRisk":true,"reason":"confirmed","reference":"ref"});
    let (_, risk) = guard(input.clone(), Disposition::AcceptUnverifiedRisk).expect("acknowledged");
    assert_eq!(risk.acknowledge_bucket_incarnation_mismatch, Some(false));
    assert_eq!(risk.acknowledge_unknown_source_incarnation, Some(false));
    for (field, value) in [
        ("acknowledgeUnverifiedDataRisk", json!(false)),
        ("acknowledgeUnknownSourceIncarnation", Value::Null),
        ("reason", json!(" ")),
        ("reason", json!("读".repeat(342))),
        ("reference", json!("x".repeat(257))),
    ] {
        let mut bad = input.clone();
        bad[field] = value;
        assert!(guard(bad, Disposition::AcceptUnverifiedRisk).is_err(), "{field}");
    }
    let mut explicit = input;
    explicit["acknowledgeUnknownSourceIncarnation"] = json!(true);
    explicit["acknowledgeBucketIncarnationMismatch"] = json!(true);
    let (_, confirmed) = guard(explicit, Disposition::AcceptUnverifiedRisk).expect("two explicit confirmations");
    assert_eq!(confirmed.acknowledge_bucket_incarnation_mismatch, Some(true));
    assert_eq!(confirmed.acknowledge_unknown_source_incarnation, Some(true));
}

proptest! {
    #[test]
    fn only_canonical_non_nil_ids_and_known_states_are_accepted(raw in ".{0,96}") {
        if let Ok(id) = canonical_id(&raw) {
            prop_assert!(!id.is_nil());
            prop_assert_eq!(id.to_string(), raw.clone());
        }
        let quoted = serde_json::to_string(&raw).expect("JSON string");
        let predicate = format!("state = {quoted}");
        prop_assert_eq!(filter_state(&predicate).is_ok(), STATES.contains(&raw.as_str()));
        let input = json!({"expectedRevision": &raw});
        prop_assert_eq!(guard(input, Disposition::Refresh).is_ok(), mrf::valid_revision(&raw));
    }
}

#[test]
fn diagnostic_observations_require_one_exact_request_identity() {
    let id = Uuid::new_v4();
    let request = Uuid::new_v4();
    assert!(matches!(observation_request("view=DETAIL", id).unwrap(), MrfOperation::Get {id: value} if value == id));
    assert!(matches!(observation_request("view=DIAGNOSTICS", id).unwrap(), MrfOperation::Diagnostics {id: value} if value == id));
    assert!(matches!(observation_request(&format!("view=RECEIPT&requestId={request}"), id).unwrap(),
        MrfOperation::Receipt { id: value, request_id } if value==id && request_id==request));
    for raw in [
        "view=RECEIPT",
        "view=DETAIL&requestId=123",
        "view=RECEIPT&request_id=a",
        "view=RECEIPT&requestId=00000000-0000-0000-0000-000000000000",
        "view=DETAIL&view=DIAGNOSTICS",
    ] {
        assert!(observation_request(raw, id).is_err(), "{raw}");
    }
}
