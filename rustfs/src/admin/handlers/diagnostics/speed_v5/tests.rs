// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;
use rustfs_madmin::Disk;
use serde_json::json;

fn request() -> Request {
    Request {
        kind: Kind::Net,
        concurrency: 1,
        target: None,
        duration: "3s".into(),
    }
}

#[test]
fn speed_test_accepts_only_supported_probes_and_bounded_input() {
    let valid = json!({"kind":"NET","duration":"30.000000000s","concurrency":1,"target":"peer-1"});
    let plan = serde_json::from_value::<Request>(valid.clone()).unwrap().validate().unwrap();
    assert_eq!(plan.nanos, 30_000_000_000);
    assert_eq!(plan.target.as_deref(), Some("peer-1"));
    for (field, value) in [
        ("kind", json!("OBJECT")),
        ("kind", json!("SITE")),
        ("kind", json!("ALL")),
        ("kind", json!("DRIVE")),
        ("target", Value::Null),
        ("target", json!("peer-01")),
        ("target", json!("peer-0")),
        ("target", json!("peer-2/other")),
        ("target", json!("http://example.invalid")),
        ("concurrency", json!(2)),
        ("concurrency", json!(0)),
        ("concurrency", json!(1.0)),
        ("requestId", json!(Uuid::new_v4())),
    ] {
        let mut bad = valid.clone();
        bad[field] = value;
        assert!(
            serde_json::from_value::<Request>(bad)
                .ok()
                .and_then(|input| input.validate().ok())
                .is_none(),
            "{field}"
        );
    }
    for raw in [
        "0s",
        "30.000000001s",
        "31s",
        "+1s",
        "1.s",
        "1e0s",
        "1.0000000000s",
        "01s",
        " 1s",
        "𝟏s",
        "-0.1s",
    ] {
        assert!(duration_ns(raw).is_none(), "{raw}");
    }
    for raw in ["requestId=abc&requestId=def", "unknown=f", "requestId=%FF", "requestId"] {
        assert!(parse_query::<Query>(Some(raw)).is_err(), "{raw}");
    }
    assert!(serde_json::from_str::<Request>(r#"{"kind":"DRIVE","duration":"3s","concurrency":1,"kind":"NET"}"#).is_err());
}

#[test]
fn speed_test_does_not_convert_capacity_or_missing_samples_to_throughput() {
    let elapsed = Duration::from_millis(10);
    let mut disk = Disk {
        state: "ok".into(),
        total_space: 1 << 40,
        used_space: 1 << 38,
        ..Default::default()
    };
    assert!(Sample::drive(&[], elapsed).is_none());
    assert!(Sample::drive(std::slice::from_ref(&disk), Duration::ZERO).is_none());
    let unknown = Sample::drive(std::slice::from_ref(&disk), elapsed).unwrap();
    assert_eq!(unknown.nanos, 10_000_000);
    assert_eq!(unknown.bytes_per_second, None);
    disk.read_throughput = 4.0;
    disk.write_throughput = 12.0;
    let observed = Sample::drive(&[disk.clone(), disk.clone()], elapsed).unwrap();
    assert_eq!(observed.bytes_per_second, Some(32));
    disk.read_throughput = f64::NAN;
    assert_eq!(Sample::drive(std::slice::from_ref(&disk), elapsed).unwrap().bytes_per_second, None);
    disk.state = "offline".into();
    assert!(Sample::drive(&[disk], elapsed).is_none());
    assert!(Sample::network(0, elapsed).is_none());
    assert!(Sample::network(1, Duration::ZERO).is_none());
    assert!(Sample::network(NETWORK_PROBE_MAX_BYTES + 1, elapsed).is_none());
    assert_eq!(Sample::network(400, elapsed).unwrap().bytes_per_second, Some(40_000));
}

proptest! {
    #[test]
    fn speed_test_duration_and_peer_selectors_are_canonical(raw in "(?s).{0,100}") {
        if let Some(nanos) = duration_ns(&raw) {
            prop_assert!((1..=30_000_000_000).contains(&nanos));
            let normalized = format!("{}.{:09}s",nanos/1_000_000_000,nanos%1_000_000_000);
            prop_assert_eq!(duration_ns(&normalized), Some(nanos));
        }
        if (Request {target: Some(raw.clone()), ..request()}).validate().is_ok() {
            let index = raw.strip_prefix("peer-").unwrap().parse::<u32>().unwrap();
            prop_assert!(index > 0);
            prop_assert_eq!(raw, format!("peer-{}",index));
        }
    }
}
