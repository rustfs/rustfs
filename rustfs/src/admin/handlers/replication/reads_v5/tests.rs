// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

#[test]
fn bucket_and_target_selectors_use_the_same_exact_owner() {
    let arn = "arn:minio:replication::id:dest";
    let name = format!("buckets/source/replicationTargets/{arn}");
    let expected = Selection {
        bucket: Some("source".into()),
        target: Some(arn.into()),
    };
    assert_eq!(Selection::parse(Some("source"), Some(arn)).unwrap(), expected);
    assert_eq!(Selection::parse(None, Some(&name)).unwrap(), expected);
    assert_eq!(Selection::parse(Some("buckets/source"), Some(&name)).unwrap(), expected);
    assert!(Selection::parse(Some("other"), Some(&name)).is_err());
    assert!(Selection::parse(Some("buckets/source/sub"), None).is_err());
    assert!(Selection::parse(None, Some("arn:rustfs:replication::legacy:dest")).is_ok());
    for invalid in [
        "",
        "arn:minio:ilm::id:dest",
        "arn:minio:replication:::dest",
        "arn:other:replication::id:dest",
        "arn:minio:replication::id:dest/x",
    ] {
        assert!(Selection::parse(None, Some(invalid)).is_err(), "{invalid}");
    }
}

#[test]
fn a_recreated_source_or_rebound_target_invalidates_the_read_scope() {
    let mut row = BucketMetadata::new("source");
    let before = Stamp::new(&row);
    row.bucket_incarnation_id = Uuid::new_v4();
    let recreated = Stamp::new(&row);
    assert_ne!(before, recreated);
    row.bucket_targets_config_json = vec![1, 2, 3];
    let rebound = Stamp::new(&row);
    assert_ne!(recreated, rebound);
    row.replication_config_updated_at = time::OffsetDateTime::now_utc();
    assert_ne!(rebound, Stamp::new(&row));
}

proptest! {
    #[test]
    fn malformed_resource_names_never_reduce_to_an_unscoped_read(raw in ".{0,90}"){
        let target=format!("buckets/source/replicationTargets/arn:minio:replication::id:dest/{raw}");
        prop_assert!(Selection::parse(None,Some(&target)).is_err());
        let bucket=format!("buckets/source/{raw}");
        prop_assert!(bucket_id(&bucket).is_err());
    }
}
