// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

#[test]
fn bucket_mode_markers_preserve_the_legacy_wire_format_and_reset_behavior() {
    let marker = Uuid::new_v4();
    for mode in ["strict", "file-sync", "relaxed", "none"] {
        let bytes = Section::Durability.encode(Some(mode), Some(marker)).unwrap();
        let old_reader = serde_json::from_slice::<BucketDurabilityConfig>(&bytes).unwrap();
        assert_eq!(old_reader.normalized_mode().as_deref(), Some(mode));
        assert_eq!(Section::Durability.decode(&bytes).unwrap(), (Some(mode.into()), Some(marker)));
        if mode == "file-sync" {
            let wire: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(wire["mode"], "strict");
            assert_eq!(wire["file_sync"], true);
        }
    }
    for algo in ["md5", "xxh3"] {
        let bytes = Section::Etag.encode(Some(algo), Some(marker)).unwrap();
        let old_reader = serde_json::from_slice::<BucketEtagConfig>(&bytes).unwrap();
        assert_eq!(old_reader.normalized_algorithm().as_deref(), Some(algo));
        assert_eq!(Section::Etag.decode(&bytes).unwrap(), (Some(algo.into()), Some(marker)));
    }
    for section in [Section::Etag, Section::Durability] {
        assert!(section.encode(None, None).unwrap().is_empty());
        assert_eq!(section.decode(&[]).unwrap(), (None, None));
        let reset = section.encode(None, Some(marker)).unwrap();
        assert_eq!(section.decode(&reset).unwrap(), (None, Some(marker)));
        assert!(
            serde_json::from_slice::<BucketEtagConfig>(&reset)
                .unwrap()
                .normalized_algorithm()
                .is_none()
        );
        assert!(
            serde_json::from_slice::<BucketDurabilityConfig>(&reset)
                .unwrap()
                .normalized_mode()
                .is_none()
        );
        for invalid in [
            b"broken".as_slice(),
            br#"{"algorithm":"sha256","mode":"unknown"}"#,
            br#"{"rustfs_mode_commit":false}"#,
        ] {
            assert!(section.decode(invalid).is_err());
        }
    }
}

#[test]
fn bucket_mode_revisions_bind_scope_effective_value_and_incarnation() {
    let instance = Uuid::new_v4();
    let now = OffsetDateTime::now_utc();
    let name = Section::Durability.name("photos");
    let etag = revision_etag(&name, instance, &[], now, "strict");
    assert!(valid_etag(&etag));
    for other in [
        revision_etag(&Section::Etag.name("photos"), instance, &[], now, "strict"),
        revision_etag(&Section::Durability.name("logs"), instance, &[], now, "strict"),
        revision_etag(&name, Uuid::new_v4(), &[], now, "strict"),
        revision_etag(&name, instance, b"other", now, "strict"),
        revision_etag(&name, instance, &[], now + time::Duration::nanoseconds(1), "strict"),
        revision_etag(&name, instance, &[], now, "relaxed"),
    ] {
        assert_ne!(etag, other);
    }
}

#[test]
fn bucket_mode_mutations_reject_extra_actions_and_ambiguous_input() {
    assert_eq!(update_query(Some("updateMask=mode")).unwrap(), None);
    for query in [
        None,
        Some("updateMask=mode,ec"),
        Some("updateMask=algorithm"),
        Some("updateMask=mode&updateMask=mode"),
        Some("updateMask=mode&requestId="),
        Some("updateMask=mode&force=true"),
    ] {
        assert!(update_query(query).is_err());
    }
    for body in [
        r#"{"etag":"tag","name":"x","mode":"strict","ec":4}"#,
        r#"{"etag":"tag","name":"x","mode":"strict","mode":"none"}"#,
        r#"{"etag":"tag","name":"x","mode":null}"#,
        r#"{"etag":"tag","name":"x","mode":"strict","requestId":"wrong-location"}"#,
    ] {
        assert!(serde_json::from_str::<Update>(body).is_err());
    }
    for body in [r#"{"etag":"x","requestId":null}"#, r#"{"etag":"x","mode":"strict"}"#] {
        assert!(serde_json::from_str::<Reset>(body).is_err());
    }
}

#[test]
fn bucket_mode_receipts_are_bound_to_the_original_edit_and_identity() {
    let mut change = Change {
        section: Section::Durability,
        bucket: "photos".into(),
        etag: "revision".into(),
        mode: Some("strict".into()),
    };
    let cluster = Uuid::new_v4();
    let caller = [21; 32];
    let id = Uuid::new_v4();
    let incarnation = Uuid::new_v4();
    let path = change.receipt_path(cluster, &caller, id).unwrap();
    let binding = change.binding(&path, incarnation).unwrap();
    assert_ne!(path, change.receipt_path(Uuid::new_v4(), &caller, id).unwrap());
    assert_ne!(path, change.receipt_path(cluster, &[22; 32], id).unwrap());
    assert_ne!(path, change.receipt_path(cluster, &caller, Uuid::new_v4()).unwrap());
    assert_ne!(binding, change.binding(&path, Uuid::new_v4()).unwrap());
    change.mode = Some("none".into());
    assert_ne!(binding, change.binding(&path, incarnation).unwrap());
    change.mode = None;
    assert_ne!(path, change.receipt_path(cluster, &caller, id).unwrap());
    change.section = Section::Etag;
    assert_ne!(path, change.receipt_path(cluster, &caller, id).unwrap());
}

proptest! {
    #[test]
    fn bucket_write_modes_are_canonical_and_legacy_off_is_read_only(input in ".{0,24}") {
        let expected = matches!(input.as_str(), "strict" | "file-sync" | "relaxed" | "none");
        prop_assert_eq!(Section::Durability.validate_mode(&input).is_ok(), expected);
        prop_assert_eq!(Section::Etag.validate_mode(&input).is_ok(), matches!(input.as_str(), "md5" | "xxh3"));
    }

    #[test]
    fn bucket_mode_request_ids_are_strict_on_update_and_reset(raw in "[A-Za-z0-9_-]{0,50}") {
        let query = format!("updateMask=mode&requestId={raw}");
        let reset:Reset = serde_json::from_value(json!({"etag":"revision","requestId":raw})).unwrap();
        let expected = crate::admin::handlers::upload_v5::canonical_id(&raw).is_some();
        prop_assert_eq!(update_query(Some(&query)).is_ok(),expected);
        prop_assert_eq!(request_id(reset.request_id.as_deref()).is_ok(),expected);
    }
}
