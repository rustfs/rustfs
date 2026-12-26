// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::storage_api::bucket::quota::BucketQuota;
use proptest::prelude::*;

fn plan(buckets: Vec<String>) -> Plan {
    Plan {
        buckets,
        target_protocol: QUOTA_RESERVATION_PROTOCOL_V2,
        validate_only: true,
        request_id: None,
    }
}

fn legacy_snapshot() -> BucketQuotaSnapshot {
    let mut config = BucketQuota::new(Some(1024));
    config.reservation_protocol = None;
    BucketQuotaSnapshot {
        config,
        bucket_incarnation: Uuid::new_v4(),
        quota_revision: OffsetDateTime::UNIX_EPOCH,
        used_bytes: None,
        reserved_bytes: None,
    }
}

fn selected(bucket: String, snapshot: &BucketQuotaSnapshot) -> Entry {
    let mut entry = Entry {
        bucket,
        outcome: Outcome::Pending,
        binding: None,
    };
    entry.outcome = entry.classify(snapshot, None);
    entry
}

fn receipt(entries: Vec<Entry>) -> Receipt {
    Receipt {
        version: 1,
        key: Key {
            deployment: Uuid::new_v4(),
            owner: [7; 32],
            id: Uuid::new_v4(),
        },
        entries,
        created: OffsetDateTime::now_utc(),
        finished: None,
    }
}

#[test]
fn migration_requires_a_unique_explicit_selection_and_known_target() {
    let id = Uuid::new_v4();
    let mut request = json!({"buckets":["alpha","bravo"],"targetProtocol":2,"validateOnly":true,"requestId":id});
    let parsed: Plan = serde_json::from_value(request.clone()).expect("ordered plan");
    assert_eq!(parsed.id().expect("requestId"), id);
    for field in ["buckets", "targetProtocol", "validateOnly", "requestId"] {
        let mut invalid = request.clone();
        invalid[field] = Value::Null;
        assert!(serde_json::from_value::<Plan>(invalid).is_err());
    }
    for field in ["buckets", "targetProtocol", "validateOnly"] {
        let mut invalid = request.clone();
        invalid.as_object_mut().expect("object").remove(field);
        assert!(serde_json::from_value::<Plan>(invalid).is_err());
    }
    for invalid in [
        json!([]),
        json!(["alpha", "alpha"]),
        json!(["*"]),
        json!(["-"]),
        json!(["alpha/beta"]),
    ] {
        request["buckets"] = invalid;
        assert!(serde_json::from_value::<Plan>(request.clone()).expect("plan").id().is_err());
    }
    for (field, invalid) in [
        ("targetProtocol", json!(1)),
        ("targetProtocol", json!(3)),
        ("requestId", json!(Uuid::nil())),
    ] {
        let mut request = json!({"buckets":["alpha"],"targetProtocol":2,"validateOnly":false});
        request[field] = invalid;
        assert!(serde_json::from_value::<Plan>(request).expect("plan").id().is_err());
    }
}

proptest! {
    #[test]
    fn migration_rejects_unknown_fields_and_invalid_bucket_selectors(
        field in "x[a-z]{0,18}", selector in "[a-z]{1,20}[/ *?][a-z]{1,20}"
    ) {
        let mut input = json!({"buckets":["alpha"], "targetProtocol":2, "validateOnly":true});
        input[field] = json!(true);
        prop_assert!(serde_json::from_value::<Plan>(input).is_err());
        prop_assert!(plan(vec![selector]).id().is_err());
    }
}

#[test]
fn migration_selects_only_legacy_limits_and_does_not_upgrade_v1() {
    let mut snapshot = legacy_snapshot();
    let first = selected("alpha".to_owned(), &snapshot);
    assert!(first.outcome == Outcome::Pending);
    let first = first.binding.expect("eligible legacy quota");
    assert_eq!(first.incarnation, snapshot.bucket_incarnation);
    snapshot.bucket_incarnation = Uuid::new_v4();
    let second = selected("alpha".to_owned(), &snapshot).binding.expect("replacement");
    assert_ne!(first.etag, second.etag);
    assert_ne!(first.marker, second.marker);
    let mut future = BucketQuota::new(Some(1024));
    future.reservation_protocol = Some(3);
    for (config, outcome) in [
        (BucketQuota::default(), Outcome::NoQuota),
        (BucketQuota::new(Some(1024)), Outcome::AlreadyDurable),
        (BucketQuota::new_sharded(1024), Outcome::AlreadyDurable),
        (future, Outcome::UnsupportedProtocol),
    ] {
        snapshot.config = config;
        let row = selected("alpha".to_owned(), &snapshot);
        assert!(row.outcome == outcome);
        assert!(row.binding.is_none());
    }
}

#[test]
fn preview_reports_ordered_outcomes_without_returning_internal_bindings() {
    let mut row = receipt(vec![
        selected("alpha".to_owned(), &legacy_snapshot()),
        Entry {
            bucket: "bravo".to_owned(),
            outcome: Outcome::AccessDenied,
            binding: None,
        },
        Entry {
            bucket: "charlie".to_owned(),
            outcome: Outcome::NoQuota,
            binding: None,
        },
    ]);
    let preview = row.render(true).expect("preview");
    assert_eq!(preview["name"], format!("operations/validate-quota-protocol-{}", row.key.id));
    assert_eq!(preview["done"], true);
    assert_eq!(preview["metadata"]["buckets"][0]["outcome"], "WOULD_MIGRATE");
    assert_eq!(preview["metadata"]["state"], "PARTIAL");
    assert_eq!(
        preview["response"],
        json!({"completed":"2","failed":"1","failures":[{"field":"buckets[1]","reason":"ACCESS_DENIED"}]})
    );
    let running = row.render(false).expect("admitted");
    assert_eq!(running["done"], false);
    assert_eq!(running["metadata"]["buckets"][0]["outcome"], "PENDING");
    assert!(running.get("response").is_none());
    row.entries[0].outcome = Outcome::Migrated;
    row.finished = Some(OffsetDateTime::now_utc());
    let completed = row.render(false).expect("terminal");
    assert_eq!(completed["name"], format!("operations/migrate-quota-protocol-{}", row.key.id));
    assert_eq!(completed["metadata"]["buckets"][0]["outcome"], "MIGRATED");
    assert_eq!(completed["response"], preview["response"]);
    let binding = row.entries[0].binding.as_ref().expect("pending target");
    for value in [preview, running, completed] {
        let encoded = value.to_string();
        assert!(!encoded.contains(&binding.incarnation.to_string()));
        assert!(!encoded.contains(&binding.marker.to_string()));
        assert!(!encoded.contains("etag"));
    }
}

#[test]
fn incomplete_or_misbound_progress_cannot_resume() {
    let mut row = receipt(vec![selected("alpha".to_owned(), &legacy_snapshot())]);
    let key = row.key;
    row.validate(key).expect("valid pending entry");
    for invalid in [
        Key { owner: [9; 32], ..key },
        Key {
            deployment: Uuid::new_v4(),
            ..key
        },
        Key {
            id: Uuid::new_v4(),
            ..key
        },
    ] {
        assert!(row.validate(invalid).is_err());
    }
    row.finished = Some(OffsetDateTime::now_utc());
    assert!(row.validate(key).is_err());
    row.finished = None;
    row.entries[0].binding.as_mut().expect("binding").incarnation = Uuid::nil();
    assert!(row.validate(key).is_err());
    row.entries[0].binding.as_mut().expect("binding").legacy_created = Some(row.created);
    row.validate(key).expect("legacy metadata is bound by creation time");
    row.entries[0].binding = None;
    assert!(row.validate(key).is_err());
}

#[test]
fn a_thousand_max_length_names_fit_the_request_and_persistent_record_bounds() {
    let buckets = (0..MAX_BUCKETS).map(|i| format!("b{i:062}")).collect::<Vec<_>>();
    let request = json!({"buckets":buckets,"targetProtocol":2,"validateOnly":false,"requestId":Uuid::new_v4()});
    assert!(request.to_string().len() <= MAX_BODY);
    let mut plan: Plan = serde_json::from_value(request).expect("maximum plan");
    plan.id().expect("valid maximum");
    plan.buckets.push("extra".to_owned());
    assert!(plan.id().is_err());
    let snapshot = legacy_snapshot();
    let row = receipt(buckets.into_iter().map(|name| selected(name, &snapshot)).collect());
    let bytes = serde_json::to_vec(&row).expect("max receipt");
    assert!(bytes.len() > 4096 && bytes.len() <= receipt::MAX_RECEIPT);
    let persisted: Receipt = serde_json::from_slice(&bytes).expect("stored receipt");
    persisted.validate(row.key).expect("intact receipt");
    assert!(row == persisted);
}
