// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;
use std::io::{Cursor, Write as _};
use zip::{ZipWriter, write::SimpleFileOptions};

fn zip(name: &str, bytes: &[u8]) -> Vec<u8> {
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    writer.start_file(name, SimpleFileOptions::default()).unwrap();
    writer.write_all(bytes).unwrap();
    writer.finish().unwrap().into_inner()
}

fn preview() -> Receipt {
    let now = OffsetDateTime::now_utc();
    let key = Key {
        deployment: Uuid::new_v4(),
        owner: [17; 32],
        id: Uuid::new_v4(),
    };
    Receipt {
        key,
        upload: Uuid::new_v4(),
        revision: Uuid::new_v4(),
        sha256: "b".repeat(64),
        plan: format!("{}{}", key.id.simple(), Uuid::new_v4().simple()),
        validate_only: true,
        worker: Uuid::new_v4(),
        entries: vec![
            (Category::Policies, Outcome::Skipped),
            (Category::Users, Outcome::Skipped),
            (Category::Groups, Outcome::Skipped),
        ],
        created: now,
        updated: now,
    }
}

#[tokio::test]
async fn iam_import_confirms_express_revocation_before_advancing_to_the_next_row() {
    for outcome in [Outcome::Applied, Outcome::Unconfirmed] {
        let mut published = false;
        let confirmed = confirm_change((outcome, true), async {
            published = true;
            Ok(())
        })
        .await;
        assert!(published);
        assert!(confirmed == outcome);
        assert!(confirm_change((outcome, true), async { Err(unavailable()) }).await == Outcome::Unconfirmed);
    }
    for outcome in [Outcome::Failed, Outcome::Unconfirmed] {
        let rejected = confirm_change((outcome, false), async { panic!("rejected rows have no IAM change") }).await;
        assert!(rejected == outcome);
    }
}

#[test]
fn iam_import_claim_needs_the_exact_successful_preview() {
    let mut prior = preview();
    let mut request: Receipt = serde_json::from_value(serde_json::to_value(&prior).unwrap()).unwrap();
    request.key.id = Uuid::new_v4();
    request.validate_only = false;
    assert!(prior.confirms(&request));
    let view = prior.render().unwrap();
    assert_eq!(view["response"]["skipped"], "3");
    assert_eq!(view["response"]["applied"], "0");
    assert_eq!(view["response"]["planId"], prior.plan);
    assert!(view["metadata"]["validateOnly"].as_bool().unwrap());
    let original = request.key;
    request.key.owner = [12; 32];
    assert!(!prior.confirms(&request));
    request.key = original;
    request.key.deployment = Uuid::new_v4();
    assert!(!prior.confirms(&request));
    request.key = original;
    request.upload = Uuid::new_v4();
    assert!(!prior.confirms(&request));
    request.upload = prior.upload;
    request.revision = Uuid::new_v4();
    assert!(!prior.confirms(&request));
    request.revision = prior.revision;
    request.sha256 = "a".repeat(64);
    assert!(!prior.confirms(&request));
    request.sha256.clone_from(&prior.sha256);
    request.plan = "e".repeat(64);
    assert!(!prior.confirms(&request));
    request.plan.clone_from(&prior.plan);
    assert!(prior.confirms(&request));
    prior.entries[2].1 = Outcome::Failed;
    request.entries[2].1 = Outcome::Failed;
    assert!(!prior.confirms(&request));
    assert!(prior.render().unwrap()["response"].get("planId").is_none());
}

#[test]
fn iam_import_rejects_non_iam_uploads_and_invalid_plan_shapes() {
    let id = Uuid::new_v4();
    let upload = format!("uploads/{id}");
    let good = Import {
        upload: upload.clone(),
        validate_only: true,
        plan_id: None,
    };
    assert_eq!(good.upload_id().unwrap(), id);
    assert_eq!(operation_id(&format!("{PREFIX}{id}")), Some(id));
    assert!(operation_id(&format!("{PREFIX}{id}/extra")).is_none());
    for invalid in [
        json!({"upload":upload,"validateOnly":false}),
        json!({"upload":upload,"validateOnly":false,"planId":"bad"}),
        json!({"upload":upload,"validateOnly":true,"planId":null}),
        json!({"upload":upload,"validateOnly":true,"planId":"a".repeat(64)}),
        json!({"upload":upload,"validateOnly":true,"requestId":id}),
        json!({"upload":format!("uploads/bucket-metadata-{id}"),"validateOnly":true}),
        json!({"upload":format!("https://example.invalid/{upload}"),"validateOnly":true}),
    ] {
        assert!(
            serde_json::from_value::<Import>(invalid)
                .ok()
                .and_then(|input| input.upload_id().ok())
                .is_none()
        );
    }
}

#[test]
fn iam_import_decodes_legacy_members_once_and_rejects_ambiguous_maps() {
    let record = r#"{"secretKey":"local-archive-fixture","status":"enabled"}"#;
    let name = "iam-assets/users.json";
    let raw = format!(r#"{{"alice":{record}}}"#);
    assert_eq!(archive::parse(&zip(name, raw.as_bytes())).unwrap().len(), 1);
    for file in [
        "users.json",
        "../iam-assets/users.json",
        "iam-assets/../users.json",
        "iam-assets/unknown.json",
    ] {
        assert!(archive::parse(&zip(file, raw.as_bytes())).is_err());
    }
    for invalid in [
        format!(r#"{{"alice":{record},"alice":{record}}}"#),
        format!("{raw}{{}}"),
        "[]".into(),
        "null".into(),
        r#"{"alice":{"secretKey":false}}"#.into(),
    ] {
        assert!(archive::parse(&zip(name, invalid.as_bytes())).is_err());
    }
    assert!(archive::parse(b"not a ZIP").is_err());
}

#[tokio::test]
async fn iam_import_retry_observes_only_its_claim_before_the_writer_finishes() {
    use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
    use tokio::time::{Duration, timeout};

    let (_dirs, store) = isolated_store_over_temp_disks().await;
    let mut row = preview();
    row.key.deployment = store.id;
    row.key.id = Uuid::new_v4();
    row.validate_only = false;
    for (_, state) in &mut row.entries {
        *state = Outcome::Pending;
    }
    let key = row.key;
    let other = Key { owner: [42; 32], ..key };
    let published = receipt::PUBLISHED.notified();
    let unrelated = receipt::PUBLISHED.notified();
    assert!(key.load(&store).await.unwrap().is_none());
    let target = store.clone();
    with_config_object_write_lock(store, format!("admin-v5/iam-import-test/{}", key.id), move |guard| async move {
        // Both retries missed the initial read. Publication precedes the
        // first poll of either waiter, and the writer still holds the lock.
        row.save(&target, &guard, None).await.unwrap();
        let observed = timeout(Duration::from_secs(5), key.wait_for_claim(&target, published))
            .await
            .expect("retry must not wait for execution")
            .unwrap();
        assert!(observed == row);
        assert!(
            timeout(Duration::from_millis(100), other.wait_for_claim(&target, unrelated))
                .await
                .is_err()
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn iam_import_claim_survives_reopen_and_never_retries_an_in_flight_item() {
    use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::{
        isolated_store_over_temp_disks, open_store_over_temp_disks,
    };
    let (dirs, store) = isolated_store_over_temp_disks().await;
    let mut row = preview();
    row.key.deployment = store.id;
    row.validate_only = false;
    row.key.id = Uuid::new_v4();
    row.entries[0].1 = Outcome::Applied;
    row.entries[1].1 = Outcome::Applying;
    row.entries[2].1 = Outcome::Pending;
    let key = row.key;
    let target = store.clone();
    with_config_object_write_lock(store.clone(), format!("admin-v5/iam-import-test/{}", key.id), move |guard| async move {
        row.save(&target, &guard, None).await.unwrap();
        assert!(row.save(&target, &guard, None).await.is_err());
    })
    .await
    .unwrap();
    drop(store);
    let cold = open_store_over_temp_disks(&dirs).await;
    let mut stored = key.load(&cold).await.unwrap().unwrap().0;
    let upper = stored.completed();
    assert_eq!(upper, 1);
    stored.interrupt();
    let first = stored.render().unwrap();
    assert_eq!(first["metadata"]["state"], "PARTIAL");
    assert_eq!(first["response"]["applied"], "1");
    assert_eq!(first["response"]["unconfirmed"], "1");
    assert_eq!(first["response"]["skipped"], "1");
    assert_eq!(stored.results(upper, None).len(), 1);
    let page = stored.results(stored.completed(), Some("UNCONFIRMED"));
    assert_eq!(page.len(), 1);
    assert_eq!(page[0]["target"], "users");
    assert_eq!(page[0]["inputIndex"], 1);
    assert_eq!(page[0]["retryable"], false);
    stored.interrupt();
    assert_eq!(first, stored.render().unwrap());
}

proptest! {
    #[test]
    fn iam_import_plan_and_upload_are_exact_resources(suffix in ".{1,128}", bytes in prop::collection::vec(any::<u8>(),0..512)) {
        let id=Uuid::new_v4();
        let invalid=Import{upload:format!("uploads/{id}{suffix}"),validate_only:true,plan_id:None};
        prop_assert!(invalid.upload_id().is_err());
        let invalid_plan = format!("{}{suffix}", "1".repeat(64));
        prop_assert!(preview_id(&invalid_plan).is_none());
        let _=archive::parse(&bytes);
        let _=archive::parse(&zip("iam-assets/users.json",&bytes));
    }
}
