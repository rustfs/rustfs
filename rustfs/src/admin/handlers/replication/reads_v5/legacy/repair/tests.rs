// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

fn request() -> Repair {
    Repair {
        plan_id: "opaque".into(),
        etag: "\"original\"".into(),
        validate_only: true,
        request_id: None,
    }
}

#[test]
fn legacy_repair_never_retargets_a_decoded_plan() {
    let repair = request();
    let query = repair
        .checked_selection("source".into(), "a +%2F:汉字".into(), &repair.etag)
        .unwrap();
    assert_eq!(query.bucket, "source");
    assert_eq!(query.prefix, "a +%2F:汉字");
    assert!(repair.checked_selection("source".into(), "a".into(), "\"changed\"").is_err());
    assert!(
        repair
            .checked_selection("buckets/source".into(), "a".into(), &repair.etag)
            .is_err()
    );
    for field in ["bucket", "prefix", "versionId", "target", "force"] {
        let mut body = json!({"planId":"opaque","etag":"\"original\"","validateOnly":false});
        body[field] = json!("override");
        assert!(serde_json::from_value::<Repair>(body).is_err());
    }
}

#[test]
fn matching_a_repair_requires_the_previewed_key_version_target_tags_and_configuration() {
    let mut row = BucketMetadata::new("source");
    let stamp = Stamp::new(&row);
    let version = Uuid::new_v4();
    let key = "a +%2F:漢字";
    let arn = "arn:rustfs:replication::site:target";
    let tag_revision = [4u8; 32];
    let report = json!({"tags":"repair_candidate","target_version_id":version});
    let mut candidate = Candidate {
        key: key.into(),
        version,
        arn: arn.into(),
        approval: digest(&(key, version, arn, tag_revision, &report)).unwrap(),
    };
    assert!(candidate.matches(&stamp, &row, Some(tag_revision), &report));
    assert!(!candidate.matches(&stamp, &row, None, &report));
    assert!(!candidate.matches(&stamp, &row, Some([7; 32]), &report));
    assert!(!candidate.matches(&stamp, &row, Some(tag_revision), &json!({"tags":"equal"})));
    candidate.key = key.replace("%2F", "/");
    assert!(!candidate.matches(&stamp, &row, Some(tag_revision), &report));
    candidate.key = key.into();
    candidate.version = Uuid::new_v4();
    assert!(!candidate.matches(&stamp, &row, Some(tag_revision), &report));
    candidate.version = version;
    candidate.arn.push('2');
    assert!(!candidate.matches(&stamp, &row, Some(tag_revision), &report));
    candidate.arn = arn.into();
    row.bucket_targets_config_json = b"changed target".to_vec();
    assert!(!candidate.matches(&stamp, &row, Some(tag_revision), &report));
    row.bucket_targets_config_json.clear();
    row.bucket_incarnation_id = Uuid::new_v4();
    assert!(!candidate.matches(&stamp, &row, Some(tag_revision), &report));
}

#[test]
fn legacy_repair_checkpoint_replay_counts_interrupted_requests_without_resending() {
    let key = Key {
        id: Uuid::new_v4(),
        owner: [9; 32],
        deployment: Uuid::new_v4(),
    };
    let mut row = Receipt {
        version: 1,
        key,
        incarnation: Uuid::new_v4(),
        binding: [3; 32],
        bucket: "source".into(),
        prefix: "a +".into(),
        total: 3,
        completed: 1,
        failed: 0,
        uncertain: 0,
        created: OffsetDateTime::now_utc(),
        finished: None,
    };
    assert!(row.validate(key).is_ok());
    assert_eq!(row.render(false).unwrap()["done"], false);
    row.interrupt();
    assert!(row.validate(key).is_ok());
    let rendered = row.render(false).unwrap();
    assert_eq!(rendered["metadata"]["state"], "PARTIAL");
    assert_eq!(rendered["response"]["completed"], "1");
    assert_eq!(rendered["response"]["failed"], "2");
    assert_eq!(rendered["response"]["failures"][0]["reason"], "REPAIR_UNCONFIRMED");
    row.failed = usize::MAX;
    assert!(row.validate(key).is_err());
}

proptest! {
    #[test]
    fn a_legacy_request_cannot_override_the_preview_with_untrusted_fields(field in "override[a-z]{0,16}") {
        let mut body=json!({"planId":"opaque","etag":"\"old\"","validateOnly":true});
        body[field]=json!(true);
        prop_assert!(serde_json::from_value::<Repair>(body).is_err());
    }
}
