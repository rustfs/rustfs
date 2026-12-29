// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;
use serde_json::{Value, json};

fn data() -> Value {
    json!({"version":2,"runs":[{"run_id":Uuid::from_u128(2),"instance_id":Uuid::from_u128(3),
        "origin_run_id":null,"state":"QUEUED","epoch":0,"created_at_unix_micros":123}],"next_cursor":null})
}

#[test]
fn a_projection_is_bound_to_its_run_and_requires_the_pinned_instance() {
    let id = Uuid::from_u128(2);
    let page: Page = serde_json::from_value(data()).unwrap();
    assert_eq!(page.single(id).unwrap().instance_id, Uuid::from_u128(3));
    for (field, invalid) in [
        ("run_id", json!(Uuid::from_u128(7))),
        ("instance_id", json!(Uuid::nil())),
        ("origin_run_id", json!(id)),
        ("origin_run_id", json!(Uuid::nil())),
        ("epoch", json!(-1)),
    ] {
        let mut value = data();
        value["runs"][0][field] = invalid;
        let page: Page = serde_json::from_value(value).unwrap();
        assert!(page.single(id).is_err(), "{field}");
    }
    for field in ["instance_id", "origin_run_id"] {
        let mut value = data();
        value["runs"][0].as_object_mut().unwrap().remove(field);
        assert!(serde_json::from_value::<Page>(value).is_err());
    }
    let mut value = data();
    value["runs"][0]["result_manifest"] = json!({});
    assert!(serde_json::from_value::<Page>(value).is_err());
}

#[test]
fn run_pages_check_filter_order_and_last_row_cursor_even_at_equal_times() {
    let mut value = data();
    let mut second = value["runs"][0].clone();
    let id = Uuid::from_u128(1);
    second["run_id"] = json!(id);
    value["runs"].as_array_mut().unwrap().push(second);
    let cursor = RunPageCursor {
        created_at_unix_micros: 123,
        run_id: id,
    };
    value["next_cursor"] = json!(cursor);
    let page: Page = serde_json::from_value(value).unwrap();
    assert!(page.validate(2, None, Some(State::Queued)).is_ok());
    assert!(page.validate(2, None, Some(State::Running)).is_err());
    assert!(page.validate(2, Some(cursor), None).is_err());
    assert!(page.validate(1, None, None).is_err());
    assert!(page.validate(3, None, None).is_err());
}

proptest! {
    #[test]
    fn history_seek_uses_the_row_id_instead_of_wall_clock(a in 1i64..i64::MAX, b in 0i64..i64::MAX) {
        let id=Uuid::from_u128(5);
        let page: Events = serde_json::from_value(json!({"version":2,"run_id":id,"next_after":b,
            "events":[{"id":a,"state":"QUEUED","created_at_unix_micros":10},{"id":b,"state":"RUNNING","created_at_unix_micros":9}]})).unwrap();
        prop_assert_eq!(page.validate(id,None,2).is_ok(),b>a);
        prop_assert!(page.validate(id,Some(a),2).is_err());
        prop_assert!(page.validate(Uuid::from_u128(6),None,2).is_err());
    }

    #[test]
    fn run_projection_denies_unbounded_or_malformed_values(raw in prop::collection::vec(any::<u8>(), 0..1024)) {
        if let Ok(page)=serde_json::from_slice::<Page>(&raw)
            && page.validate(1,None,None).is_ok(){
            prop_assert_eq!(page.version,2);
            prop_assert!(page.runs.len()<=1);
        }
    }
}
