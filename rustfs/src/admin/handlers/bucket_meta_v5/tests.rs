// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;
use rustfs_s3_types::S3ErrorCode;
use std::io::{Cursor, Write as _};
use zip::{ZipWriter, write::SimpleFileOptions};

const TAGS: &[u8] = b"<Tagging><TagSet><Tag><Key>stage</Key><Value>ok</Value></Tag></TagSet></Tagging>";

fn zip(members: &[(&str, &[u8])]) -> Vec<u8> {
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    for (name, data) in members {
        writer.start_file(*name, SimpleFileOptions::default()).unwrap();
        writer.write_all(data).unwrap();
    }
    writer.finish().unwrap().into_inner()
}

#[test]
fn only_the_canonical_upload_and_matching_preview_shape_are_accepted() {
    let name = format!("uploads/bucket-metadata-{}", Uuid::new_v4());
    let preview = json!({"upload":name,"validateOnly":true});
    let apply = json!({"upload":name,"validateOnly":false,"planId":"d".repeat(64)});
    for request in [preview, apply] {
        assert!(serde_json::from_value::<Import>(request).unwrap().upload_id().is_ok());
    }
    for invalid in [
        json!({"upload":name,"validateOnly":false}),
        json!({"upload":name,"validateOnly":true,"planId":"d".repeat(64)}),
        json!({"upload":name,"validateOnly":false,"planId":"D".repeat(64)}),
        json!({"upload":name,"validateOnly":true,"planId":null}),
        json!({"upload":name,"validateOnly":true,"force":true}),
        json!({"upload":format!("uploads/{}",Uuid::new_v4()),"validateOnly":true}),
    ] {
        assert!(serde_json::from_value::<Import>(invalid).map_or(true, |request| request.upload_id().is_err()));
    }
}

#[test]
fn scoped_upload_accepts_only_the_bound_bucket_before_planning() {
    let one = Backup::decode(&zip(&[("alpha/tagging.xml", TAGS)])).unwrap();
    let both = Backup::decode(&zip(&[("zulu/tagging.xml", TAGS), ("alpha/tagging.xml", TAGS)])).unwrap();
    validate_upload_scope(None, &both).unwrap();
    validate_upload_scope(Some("alpha"), &one).unwrap();
    for (bucket, rows) in [("zulu", &one), ("alpha", &both), ("zulu", &both)] {
        let err = validate_upload_scope(Some(bucket), rows).unwrap_err();
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }
}

#[test]
fn restore_validates_all_members_and_honors_existing_object_lock() {
    for invalid in [
        zip(&[("alpha/tagging.xml", TAGS), ("beta/unrecognized.xml", TAGS)]),
        zip(&[("alpha/tagging.xml", TAGS), ("_diagnostic-manifest.json", b"{}")]),
        zip(&[("alpha/tagging.xml", TAGS), ("beta/tagging.xml", b"<not-tags")]),
        zip(&[
            ("alpha/tagging.xml", TAGS),
            ("beta/quota.json", br#"{"reservation_protocol":27,"quota":1}"#),
        ]),
        zip(&[
            ("alpha/tagging.xml", TAGS),
            (
                "beta/versioning.xml",
                b"<VersioningConfiguration><Status>Bad</Status></VersioningConfiguration>",
            ),
        ]),
        zip(&[("alpha/no/tagging.xml", TAGS)]),
        zip(&[("alpha/tagging.xml", b"")]),
        zip(&[]),
    ] {
        assert!(Backup::decode(&invalid).is_err());
    }
    let mut row = BucketMetadata::new("alpha");
    row.lock_enabled = true;
    let suspended = b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>";
    let backup = Backup::decode(&zip(&[("alpha/versioning.xml", suspended)])).unwrap();
    assert!(backup[0].changes(Some(&row)).is_err());
    let backup = Backup::decode(&zip(&[("alpha/tagging.xml", TAGS)])).unwrap();
    let changes = backup[0].changes(Some(&row)).unwrap();
    assert_eq!(changes.files, vec![("tagging.xml", TAGS.to_vec())]);
    assert_eq!(changes.hooks.len(), 1);
}

/// A site whose setting is newer than the archive answers that all went well, and ignores an item with the time of the archive.
#[test]
fn an_imported_setting_is_sent_with_the_time_at_which_it_was_stored() {
    let backup = Backup::decode(&zip(&[("alpha/tagging.xml", TAGS)])).unwrap();
    let hook = || backup[0].changes(None).unwrap().hooks.remove(0);
    let stored_at = OffsetDateTime::now_utc() + time::Duration::minutes(5);
    let imported = |written, lifecycle| ImportedMetadata { written, lifecycle };
    let written = vec![("policy.json", OffsetDateTime::UNIX_EPOCH), ("tagging.xml", stored_at)];
    let item = Changes::stamped(hook(), &imported(written, None)).unwrap();
    assert_eq!((item.r#type.as_str(), item.updated_at), ("tags", Some(stored_at)));
    assert!(
        Changes::stamped(hook(), &imported(vec![("policy.json", stored_at)], None)).is_none(),
        "the time of the archive does not count"
    );

    // The expiry rules have a time of their own, and the archive has an old one.
    let rules = |at: &str| {
        format!(
            "<LifecycleConfiguration><ExpiryUpdatedAt>{at}</ExpiryUpdatedAt><Rule><ID>e</ID><Status>Enabled</Status>\
<Filter><Prefix></Prefix></Filter><Expiration><Days>3</Days></Expiration></Rule></LifecycleConfiguration>"
        )
    };
    let backup = Backup::decode(&zip(&[("alpha/lifecycle.xml", rules("2026-01-01T00:00:00Z").as_bytes())])).unwrap();
    let hook = || backup[0].changes(None).unwrap().hooks.remove(0);
    let stored = crate::admin::storage_api::bucket::utils::deserialize(rules("2027-01-01T00:00:00Z").as_bytes()).unwrap();
    let item = Changes::stamped(hook(), &imported(vec![("lifecycle.xml", stored_at)], Some(stored))).unwrap();
    assert_eq!(item.updated_at, Some(stored_at));
    assert_eq!(item.expiry_updated_at, Some(time::macros::datetime!(2027-01-01 00:00 UTC)));
    assert!(item.expiry_lc_config.unwrap().contains("2027-01-01T00:00:00"));
    assert!(Changes::stamped(hook(), &imported(vec![("lifecycle.xml", stored_at)], None)).is_none());
}

#[test]
fn restore_never_binds_source_secrets_or_repair_authorities() {
    let path = "alpha/bucket-targets.json";
    let encode = |secret: &str, token: Option<&str>, bucket: &str| {
        let target = json!({"targets":[{
            "sourcebucket":bucket,
            "credentials":{"accessKey":"public-id","secretKey":secret,"sessionToken":token},
            "replicaRepairEndpoint":{"origin":"https://remote.invalid"},
            "unrecognizedField":"not-persisted"
        }]});
        zip(&[(path, &serde_json::to_vec(&target).unwrap())])
    };
    for input in [
        encode("fixture", None, "alpha"),
        encode("", Some("fixture"), "alpha"),
        encode("", None, "other"),
    ] {
        assert!(Backup::decode(&input).is_err());
    }
    let rows = Backup::decode(&encode("", None, "alpha")).unwrap();
    let bytes = &rows[0].metadata.bucket_targets_config_json;
    let text = std::str::from_utf8(bytes).unwrap();
    assert!(text.contains("public-id"));
    assert!(!text.contains("remote.invalid") && !text.contains("not-persisted"));
}

fn key() -> Key {
    Key {
        deployment: Uuid::new_v4(),
        owner: [9; 32],
        id: Uuid::new_v4(),
    }
}

#[test]
fn plans_are_bound_to_the_principal_archive_and_destination_but_not_the_request_id() {
    let key = key();
    let upload = Uuid::new_v4();
    let revision = Uuid::new_v4();
    let rows = Backup::decode(&zip(&[("zulu/tagging.xml", TAGS), ("alpha/tagging.xml", TAGS)])).unwrap();
    let mut targets: Vec<_> = rows.into_iter().map(|backup| Target { backup, revision: None }).collect();
    assert_eq!(targets[0].backup.metadata.name, "alpha");
    let original = plan_digest(key, upload, revision, "a", &targets).unwrap();
    assert!(valid_plan(&original));
    assert_eq!(
        original,
        plan_digest(
            Key {
                id: Uuid::new_v4(),
                ..key
            },
            upload,
            revision,
            "a",
            &targets
        )
        .unwrap()
    );
    for changed in [
        plan_digest(Key { owner: [7; 32], ..key }, upload, revision, "a", &targets),
        plan_digest(
            Key {
                deployment: Uuid::new_v4(),
                ..key
            },
            upload,
            revision,
            "a",
            &targets,
        ),
        plan_digest(key, Uuid::new_v4(), revision, "a", &targets),
        plan_digest(key, upload, Uuid::new_v4(), "a", &targets),
        plan_digest(key, upload, revision, "b", &targets),
    ] {
        assert_ne!(original, changed.unwrap());
    }
    targets[0].revision = Some([3; 32]);
    let existing = plan_digest(key, upload, revision, "a", &targets).unwrap();
    assert_ne!(existing, original);
    targets[0].revision = Some([4; 32]);
    assert_ne!(existing, plan_digest(key, upload, revision, "a", &targets).unwrap());
}

#[test]
fn interrupted_import_never_claims_success_for_uncertain_buckets() {
    let mut row = Receipt {
        key: key(),
        version: 1,
        upload: Uuid::new_v4(),
        plan: "a".repeat(64),
        entries: vec![
            ("alpha".into(), Outcome::Applied),
            ("bravo".into(), Outcome::Pending),
            ("echo".into(), Outcome::Failed),
        ],
        created: OffsetDateTime::now_utc(),
        finished: None,
    };
    assert_eq!(row.render(false).unwrap()["done"], false);
    row.interrupt();
    let operation = row.render(false).unwrap();
    assert_eq!(operation["metadata"]["state"], "PARTIAL");
    assert_eq!(operation["response"]["applied"], "1");
    assert_eq!(operation["response"]["failed"], "1");
    assert_eq!(operation["response"]["unconfirmed"], "1");
    row.interrupt();
    assert_eq!(operation["response"], row.render(false).unwrap()["response"]);
}

proptest! {
    #[test]
    fn arbitrary_metadata_bytes_are_never_treated_as_an_empty_plan(bytes in proptest::collection::vec(any::<u8>(),0..4096)) {
        if let Ok(rows)=Backup::decode(&bytes) {
            prop_assert!(!rows.is_empty() && rows.len()<=MAX_BUCKETS);
        }
    }

    #[test]
    fn malformed_plan_ids_never_authorize_writes(value in "[a-f0-9]{0,63}|[a-f0-9]{65,96}|[A-Z]{64}") {
        prop_assert!(!valid_plan(&value));
    }
}
