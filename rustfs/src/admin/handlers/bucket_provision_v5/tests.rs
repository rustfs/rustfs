// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;
use serde_json::json;

fn input() -> Value {
    json!({
        "bucket":"setup-photos", "requestId":Uuid::new_v4(),
        "versioning":true, "objectLock":true, "retention":{"mode":"GOVERNANCE","days":30},
        "quota":{"limitBytes":"9007199254740993","reservationProtocol":2}
    })
}

#[test]
fn validates_every_option_before_admission() {
    let plan: Plan = serde_json::from_value(input()).unwrap();
    let (lock, quota) = plan.settings().unwrap();
    assert_eq!(lock.unwrap().rule.unwrap().default_retention.unwrap().days, Some(30));
    let quota = quota.unwrap();
    assert_eq!(quota.quota, Some(9_007_199_254_740_993));
    assert_eq!(quota.reservation_protocol, Some(2));
    for (field, value) in [
        ("versioning", json!(false)),
        ("objectLock", json!(false)),
        ("bucket", json!("INVALID_BUCKET")),
        ("retention", json!({"mode":"GOVERNANCE","days":3,"years":1})),
        ("retention", json!({"mode":"COMPLIANCE","days":0})),
        ("retention", json!({"mode":"COMPLIANCE","years":101})),
        ("retention", json!({"mode":"GOVERNANCE"})),
        ("quota", json!({"limitBytes":"00"})),
        ("quota", json!({"limitBytes":"1","reservationProtocol":3})),
        ("quota", json!({"limitBytes":"18446744073709551616"})),
    ] {
        let mut invalid = input();
        invalid[field] = value;
        assert!(serde_json::from_value::<Plan>(invalid).unwrap().settings().is_err(), "{field}");
    }
    for (field, value) in [
        ("retention", json!(null)),
        ("retention", json!(["GOVERNANCE", 30])),
        ("quota", json!(null)),
        ("quota", json!(["4096", 1])),
        ("quota", json!({"limitBytes":33})),
        ("quota", json!({"limitBytes":"1","reservationProtocol":null})),
        ("quota", json!({"limitBytes":"1","other":true})),
        ("force", json!(true)),
    ] {
        let mut invalid = input();
        invalid[field] = value;
        assert!(serde_json::from_value::<Plan>(invalid).is_err(), "{field}");
    }
}

#[test]
fn creation_and_resume_use_distinct_canonical_operation_names() {
    let key = Uuid::new_v4();
    for (prefix, resume) in [("provision-bucket", false), ("resume-bucket-provisioning", true)] {
        let name = format!("{prefix}-{key}");
        assert_eq!(receipt::parse_name(&name), Some((resume, key)));
        assert!(receipt::parse_name(&format!("{name}/extra")).is_none());
        assert!(receipt::parse_name(&format!("{prefix}-{}", Uuid::nil())).is_none());
    }
}

proptest! {
    #[test]
    fn provision_quota_accepts_only_positive_lossless_counts(value in ".{0,35}") {
        let mut raw = input();
        raw["quota"]["limitBytes"] = json!(value);
        let plan:Plan = serde_json::from_value(raw).unwrap();
        let expected = value.parse::<u64>().ok().filter(|n| *n > 0 && n.to_string() == value);
        let actual = plan.settings().ok().and_then(|(_,q)| q).and_then(|q|q.quota);
        prop_assert_eq!(actual, expected);
    }

    #[test]
    fn malformed_operation_names_are_never_normalized(name in ".{0,100}") {
        if let Some((resume, key)) = receipt::parse_name(&name) {
            let prefix = if resume {"resume-bucket-provisioning"} else {"provision-bucket"};
            prop_assert_eq!(name, format!("{prefix}-{key}"));
        }
    }
}
