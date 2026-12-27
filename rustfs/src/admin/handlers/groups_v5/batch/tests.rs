// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::groups_v5::{group_etag, group_members};
use proptest::prelude::*;
use rustfs_s3_types::s3_error;
use serde_json::{Value, json};

fn delta(name: &str) -> Value {
    json!({
        "name": format!("groups/{name}"),
        "etag": group_etag(Uuid::nil(), name, [1; 16]),
        "add": ["users/beta", "users/alpha"],
        "remove": ["users/gamma"],
    })
}

fn normalize(input: Value) -> S3Result<[u8; 32]> {
    let mut body: Batch = serde_json::from_value(input).map_err(|_| s3_error!(InvalidArgument))?;
    body.normalize(|members| group_members(members, "root"))
}

#[test]
fn admission_checks_the_entire_batch_before_committing_any_group() {
    let request = |items: Vec<Value>| json!({"requestId": Uuid::new_v4(), "requests": items});
    assert!(normalize(request(vec![])).is_err());
    assert!(normalize(request(vec![delta("ok"), delta("ok")])).is_err());
    assert!(normalize(request((0..100).map(|id| delta(&id.to_string())).collect())).is_ok());
    assert!(normalize(request((0..101).map(|id| delta(&id.to_string())).collect())).is_err());
    for (field, bad) in [
        ("name", json!("users/wrong")),
        ("name", json!("groups/..")),
        ("name", json!("groups/other/path")),
        ("name", json!(format!("groups/{}", "é".repeat(128)))),
        ("add", json!(["users/alpha", "users/alpha"])),
        ("add", json!(["users/gamma"])),
        ("remove", json!(["users/root"])),
        ("remove", json!(["users/other/path"])),
        ("add", json!([format!("users/{}", "a".repeat(256))])),
        ("etag", json!("unquoted")),
        ("remove", Value::Null),
        ("unknown", json!(true)),
    ] {
        let mut invalid = delta("second");
        invalid[field] = bad;
        assert!(normalize(request(vec![delta("first"), invalid])).is_err(), "{field}");
    }
    let mut entry = delta("limit");
    entry["remove"] = json!([]);
    for count in [0, 1, 100, 101] {
        entry["add"] = json!((0..count).map(|i| format!("users/{i}")).collect::<Vec<_>>());
        assert_eq!(normalize(request(vec![entry.clone()])).is_ok(), matches!(count, 1 | 100));
    }
}

#[test]
fn replay_ignores_set_order_but_binds_versions_and_input_indices() {
    let body = json!({"requestId": Uuid::new_v4(), "requests": [delta("one"),delta("two")]});
    let digest = normalize(body.clone()).unwrap();
    let mut reordered = body.clone();
    reordered["requests"][0]["add"].as_array_mut().unwrap().reverse();
    assert_eq!(normalize(reordered.clone()).unwrap(), digest);
    reordered["requests"].as_array_mut().unwrap().reverse();
    assert_ne!(normalize(reordered).unwrap(), digest);
    let mut changed = body.clone();
    changed["requests"][0]["etag"] = json!(group_etag(Uuid::nil(), "one", [2; 16]));
    assert_ne!(normalize(changed).unwrap(), digest);
    for id in [json!(Uuid::nil()), json!("bad"), Value::Null] {
        let mut rejected = body.clone();
        rejected["requestId"] = id;
        assert!(normalize(rejected).is_err());
    }
}

proptest! {
    #[test]
    fn invalid_deltas_and_operation_aliases_are_never_admitted(suffix in "[A-Za-z0-9/%:._-]{1,30}") {
        let id = Uuid::new_v4();
        let mut body = json!({"requests":[delta("team")],"requestId":id});
        body["requests"][0][format!("extra{suffix}")] = json!(1);
        prop_assert!(normalize(body).is_err());
        let name = format!("{OPERATION_PREFIX}{id}");
        prop_assert_eq!(operation_id(&name),Some(id));
        let alias = format!("{name}{suffix}");
        prop_assert_eq!(operation_id(&alias),None);
    }

    #[test]
    fn parsing_untrusted_batches_never_accepts_invalid_sizes(input in proptest::collection::vec(any::<u8>(), 0..4096)) {
        if let Ok(mut batch) = serde_json::from_slice::<Batch>(&input)
            && batch.normalize(|members| group_members(members, "root")).is_ok()
        {
            prop_assert!((1..=100).contains(&batch.requests.len()));
            for delta in batch.requests {
                prop_assert!((1..=100).contains(&(delta.add.len()+delta.remove.len())));
            }
        }
    }
}
