// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;
use rustfs_s3_types::S3ErrorCode;

fn pool(c: char) -> String {
    format!("pools/{}", c.to_string().repeat(64))
}

fn etag() -> String {
    format!("\"{}\"", "1".repeat(64))
}

fn task() -> String {
    format!("decommissions/{}", "a".repeat(64))
}

fn snapshot(state: Option<&str>) -> Inventory {
    let names = vec![pool('c'), pool('a'), pool('b')];
    let mut pools: Vec<_> = names.iter().map(|name| json!({"name": name})).collect();
    if let Some(state) = state {
        pools[1]["decommission"] = json!({
            "name":task(), "pools":[names[1]], "etag":etag(), "progress":{"state":state},
        });
    }
    Inventory {
        names,
        pools,
        generation: 1,
        etag: etag(),
        decommission_available: true,
    }
}

#[test]
fn decommission_start_resolves_the_entire_ordered_set_before_admission() {
    let mut start = Start {
        pools: vec![pool('b'), pool('c')],
        etag: etag(),
    };
    let mut current = snapshot(None);
    start.validate().unwrap();
    assert_eq!(start.sources(&current).unwrap(), [2, 0]);
    current.etag = format!("\"{}\"", "2".repeat(64));
    assert_eq!(start.sources(&current).unwrap_err().code().as_str(), "EtagMismatch");
    current.etag = etag();
    start.pools.push(pool('d'));
    assert_eq!(start.sources(&current).unwrap_err().code(), &S3ErrorCode::NoSuchResource);
    start.pools[2] = pool('a');
    assert_eq!(start.sources(&current).unwrap_err().code(), &S3ErrorCode::OperationAborted);
    start.pools[2] = pool('b');
    assert!(start.validate().is_err());
    start.pools.clear();
    assert!(start.validate().is_err());
}

#[test]
fn decommission_stop_and_clear_require_an_unambiguous_generation_in_the_right_state() {
    let cancel = Change::Cancel {
        name: task(),
        etag: etag(),
    };
    let clear = Change::Clear {
        name: task(),
        etag: etag(),
    };
    for state in ["QUEUED", "RUNNING", "COMPLETE", "FAILED", "CANCELLED", "UNKNOWN"] {
        let rows = snapshot(Some(state));
        assert_eq!(cancel.target(&rows).ok(), matches!(state, "QUEUED" | "RUNNING").then_some(1));
        assert_eq!(clear.target(&rows).ok(), matches!(state, "CANCELLED" | "FAILED").then_some(1));
    }
    let mut rows = snapshot(Some("RUNNING"));
    rows.pools[1]["decommission"]["etag"] = json!("changed");
    assert_eq!(cancel.target(&rows).unwrap_err().code().as_str(), "EtagMismatch");
    rows.pools[1]["decommission"]["name"] = json!("decommissions/another");
    assert_eq!(cancel.target(&rows).unwrap_err().code(), &S3ErrorCode::NoSuchResource);
    let mut rows = snapshot(Some("FAILED"));
    rows.pools[0] = rows.pools[1].clone();
    assert_eq!(clear.target(&rows).unwrap_err().code(), &S3ErrorCode::ServiceUnavailable);
}

#[test]
fn decommission_accepts_only_the_documented_request_id_location() {
    let id = uuid::Uuid::new_v4().to_string();
    let query = format!("requestId={id}");
    assert_eq!(parse_query::<CreateQuery>(Some(&query)).unwrap().request_id.as_ref(), Some(&id));
    for bad in [format!("{query}&{query}"), "by-id=true".into(), "requestId=".into()] {
        assert!(parse_query::<CreateQuery>(Some(&bad)).is_err());
    }
    assert!(serde_json::from_value::<Start>(json!({"pools":[pool('b')],"etag":etag(),"requestId":id})).is_err());
    assert!(serde_json::from_value::<Control>(json!({"etag":etag(),"requestId":id})).is_ok());
    for bad in [json!(null), json!(""), json!("wrong")] {
        assert!(serde_json::from_value::<Control>(json!({"etag":etag(),"requestId":bad})).is_err());
    }
    assert!(serde_json::from_value::<Control>(json!({"etag":etag(),"force":true})).is_err());
}

proptest! {
    #[test]
    fn decommission_rejects_noncanonical_pool_selectors(suffix in ".{1,32}") {
        let input = Start { pools: vec![format!("{}{suffix}", pool('c'))], etag: etag() };
        prop_assert!(input.validate().is_err());
    }
}
