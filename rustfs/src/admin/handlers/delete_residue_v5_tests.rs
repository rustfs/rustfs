// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

fn fixture() -> (Target, DeleteResidueInspection) {
    let target = Target {
        bucket: "residue-assets".into(),
        incarnation: Uuid::new_v4(),
        object: "subdir/exact + %2F/".into(),
        pool: format!("pools/{}", "a".repeat(64)),
        set: 1,
        transaction: Uuid::new_v4(),
    };
    let report = serde_json::from_value(json!({
        "bucket": target.bucket,
        "object": target.object,
        "pool": 2,
        "set": target.set,
        "incarnation": target.incarnation,
        "complete": true,
        "reason": "discard_eligible",
        "participants": [{"slot":0,"diskId":"private-drive","discovery":"complete"}],
        "transactions": [{
            "id": target.transaction,
            "copies": [
                {"slot":0,"state":"absent","backupPresent":false,"journalPresent":false},
                {"slot":1,"state":"legacy_ambiguous","backupPresent":true,"fingerprint":"private-copy"}
            ]
        }],
        "fingerprint": "f".repeat(64),
        "reclaimed": 0,
    }))
    .unwrap();
    (target, report)
}

#[test]
fn residue_list_hides_keys_and_internal_evidence_while_details_preserve_literal_keys() {
    let (target, report) = fixture();
    let summary = target.projection("opaque", &report, false);
    assert_eq!(
        summary,
        json!({
            "name":"deleteResidues/opaque", "pool":target.pool, "set":1,
            "reason":"DISCARD_ELIGIBLE", "discardable":true, "fingerprint":"f".repeat(64)
        })
    );
    let mut detail = target.projection("opaque", &report, true);
    assert_eq!(
        detail.as_object_mut().unwrap().remove("object"),
        Some(json!({
            "bucket":"residue-assets","object":"subdir/exact + %2F/"
        }))
    );
    assert_eq!(detail, summary);
}

#[test]
fn residue_progress_uses_static_reasons_and_never_grants_partial_discard() {
    let (target, mut report) = fixture();
    for (raw, reason) in [
        ("bucket_protected", "BUCKET_PROTECTED"),
        ("conflicting_history", "CONFLICTING_HISTORY"),
        ("unsafe_layout", "UNSAFE_LAYOUT"),
        ("current_object_present", "CURRENT_OBJECT_PRESENT"),
        ("no_legacy_residue", "NO_LEGACY_RESIDUE"),
        ("work_limit", "WORK_LIMIT"),
        ("incomplete", "INCOMPLETE"),
        ("unrecognized /data/path", "INCOMPLETE"),
    ] {
        report.reason = raw.into();
        let view = target.projection("opaque", &report, false);
        assert_eq!(view["reason"], reason);
        assert_eq!(view["discardable"], false);
        assert!(view.get("fingerprint").is_none());
    }
    report.reason = "discard_eligible".into();
    report.complete = false;
    assert!(fingerprint(&report).is_none());
    report.complete = true;
    report.fingerprint = Some("broken".into());
    assert!(fingerprint(&report).is_none());
    report.fingerprint = None;
    assert!(fingerprint(&report).is_none());
}

#[test]
fn residue_generation_excludes_replacements_and_new_bucket_incarnations() {
    let (target, mut report) = fixture();
    assert!(target.matches(&report, 2));
    assert!(!target.matches(&report, 1));
    report.set += 1;
    assert!(!target.matches(&report, 2));
    report.set -= 1;
    report.incarnation = Uuid::new_v4().to_string();
    assert!(!target.matches(&report, 2));
    report.incarnation = target.incarnation.to_string();
    report.object.push('x');
    assert!(!target.matches(&report, 2));
    report.object.pop();
    report.transactions[0].id = Uuid::new_v4().to_string();
    assert!(!target.matches(&report, 2));
    report.transactions.clear();
    assert!(!target.matches(&report, 2));
}

#[test]
fn physical_siblings_and_repeated_drives_have_one_representative() {
    let (target, mut report) = fixture();
    assert_eq!(representative(&report), Some((1, target.transaction)));
    let mut sibling = report.transactions[0].clone();
    let id = Uuid::new_v4();
    sibling.id = id.to_string();
    sibling.copies[0].journal_present = Some(true);
    report.transactions.push(sibling);
    assert_eq!(representative(&report), Some((0, id)));
    report.transactions.reverse();
    assert_eq!(representative(&report), Some((0, id)));
    report.transactions.clear();
    assert_eq!(representative(&report), None);
}

#[test]
fn residue_continuation_keeps_prior_incomplete_coverage_across_buckets() {
    let mut position = Position::default();
    let cursor = Uuid::new_v4();
    position.advance(Some(cursor), 1);
    assert_eq!(position.cursor, Some(cursor));
    assert_eq!(position.bucket, 0);
    let mut position: Position = serde_json::from_value(serde_json::to_value(position).unwrap()).unwrap();
    position.advance(None, 1);
    position.advance(None, 0);
    assert_eq!(position.bucket, 2);
    assert!(position.cursor.is_none());
    assert!(position.incomplete);
}

#[test]
fn delete_residue_inputs_reject_aliases_nulls_and_duplicate_selectors() {
    assert_eq!(bucket_filter(r#"bucket = "residue-assets""#).unwrap(), "residue-assets");
    for invalid in [
        "",
        "bucket=photos",
        "bucket=null",
        r#"bucket="foo/bar""#,
        r#"key="photos""#,
        r#"bucket="photos" OR true"#,
    ] {
        assert!(bucket_filter(invalid).is_err());
    }
    for invalid in [
        "bucket=photos",
        "filter=x&filter=y",
        "pageToken=a&pageToken=b",
        "pageSize=0&pageSize=1",
        "filter=%ff",
    ] {
        assert!(parse_query::<ListQuery>(Some(invalid)).is_err());
    }
    let proof = "0".repeat(64);
    assert!(serde_json::from_value::<Discard>(json!({"expectedFingerprint":proof})).is_ok());
    assert!(serde_json::from_value::<Discard>(json!({"expectedFingerprint":proof,"requestId":Uuid::new_v4()})).is_ok());
    for invalid in [
        json!({"fingerprint":proof}),
        json!({"expectedFingerprint":proof,"requestId":null}),
        json!({"expectedFingerprint":proof,"requestId":Uuid::nil()}),
        json!({"expectedFingerprint":proof,"force":true}),
        json!({"expectedFingerprint":proof,"bucket":"other-bucket"}),
    ] {
        assert!(serde_json::from_value::<Discard>(invalid).is_err());
    }
}

proptest! {
    #[test]
    fn delete_residue_fingerprint_and_filter_boundaries(value in ".{0,128}", width in 0..130usize) {
        prop_assert_eq!(valid_fingerprint(&"a".repeat(width)), width == 64);
        prop_assert!(!valid_fingerprint(&"A".repeat(width)));
        let q = format!("bucket={}", serde_json::to_string(&value).unwrap());
        if let Ok(bucket) = bucket_filter(&q) {
            prop_assert_eq!(bucket, value);
        }
        let extra = format!("{q} OR true");
        prop_assert!(bucket_filter(&extra).is_err());
    }
}
