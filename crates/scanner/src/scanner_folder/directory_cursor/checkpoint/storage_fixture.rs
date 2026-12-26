// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::*;

impl DirectoryCheckpoint {
    pub(crate) async fn wide_storage_fixture(info: &DataUsageCacheInfo) -> [Self; 2] {
        Self::storage_fixture(info, 300_000, [121_034, 121_035]).await
    }

    pub(crate) async fn storage_fixture(info: &DataUsageCacheInfo, width: usize, completed: [usize; 2]) -> [Self; 2] {
        let scope = Scope {
            bucket: info.name.clone(),
            source: info.source.expect("fixture source"),
            identity: info.scan_identity.expect("fixture identity"),
            progress: info.scan_progress.expect("fixture coverage plan"),
            mode: 0,
            prefixes: None,
            watch: None,
        };
        let slot = Saved::default();
        let endpoint = info.scan_directory_source.clone().expect("fixture physical source");
        let physical = Physical {
            endpoint: endpoint.clone(),
            device: 1,
            inode: 2,
            changed: (123, 0),
            modified: SystemTime::UNIX_EPOCH,
        };
        let mut recorder = Recorder::new(slot.clone(), &info.name, scope, endpoint, Some(physical), None, None);
        recorder.entries_read = u64::try_from(width).expect("fixture width");
        let mut work = DirectoryWork {
            compacted: true,
            ..Default::default()
        };
        for i in 0..width {
            work.names.add(format!("obj-{i:06}"));
            work.names.flush_full().await.expect("record real immutable name page");
        }
        work.names.finish();
        completed.map(|objects| {
            work.names.seek_after(Some(&format!("obj-{:06}", objects - 1)));
            work.compacted_total.objects = objects;
            work.compacted_total.size = objects * 1024;
            work.measured_at = info
                .last_update
                .and_then(crate::data_usage_define::scan_measurement_time_millis);
            recorder.save(&work);
            slot.lock()
                .expect("fixture slot")
                .take()
                .expect("sealed directory checkpoint")
        })
    }
}

#[derive(Serialize, Deserialize)]
struct LegacyCheckpoint {
    version: u8,
    parent: String,
    scope: Scope,
    physical: Option<Physical>,
    pages: Vec<NamePage>,
    anchor: Option<native_io::DirectoryAnchor>,
    entries_read: u64,
    sealed: bool,
    part: Option<String>,
    metadata: bool,
    aggregate: Option<Aggregate>,
    endpoint: String,
    digest: [u8; 32],
}

fn checkpoint_info() -> DataUsageCacheInfo {
    let plan = crate::DataUsageScanPlanDigest([1; 32]);
    DataUsageCacheInfo {
        name: "bucket".into(),
        source: Some(DataUsageCacheSource::new(0, 0)),
        scan_identity: Some(DataUsageScanIdentity {
            version: crate::data_usage_define::DATA_USAGE_SCAN_CHECKPOINT_VERSION,
            bucket_incarnation: uuid::Uuid::from_u128(1),
            set_layout: crate::DataUsageScanPlanDigest([7; 32]),
            publication_epoch: 0,
            tier_registry_generation: 1,
            scan_mode: rustfs_heal_contracts::heal_channel::HealScanMode::Normal,
        }),
        scan_progress: Some(DataUsageScanProgress {
            started_plan: plan,
            requested_plan: plan,
        }),
        scan_directory_source: Some("disk-a".into()),
        last_update: Some(SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(10)),
        ..Default::default()
    }
}

#[tokio::test]
async fn display_progress_measurement_metadata_keeps_version_one_checkpoint_compatibility() {
    let info = checkpoint_info();
    let [checkpoint, _] = DirectoryCheckpoint::storage_fixture(&info, 4, [2, 3]).await;
    assert_eq!(checkpoint.measured_at, Some(10_000));
    let bytes = rmp_serde::to_vec(&checkpoint).expect("encode additive named checkpoint");
    let legacy: LegacyCheckpoint = rmp_serde::from_slice(&bytes).expect("version-one reader ignores measurement metadata");
    let old_bytes = rmp_serde::to_vec(&legacy).expect("encode legacy positional checkpoint");
    let recovered: DirectoryCheckpoint = rmp_serde::from_slice(&old_bytes).expect("new reader accepts legacy receipt");
    assert_eq!(recovered.measured_at, None);
    assert_eq!(
        rmp_serde::to_vec(&recovered).expect("encode receipt without measurement metadata"),
        old_bytes,
        "receipts without diagnostic metadata keep the compact legacy encoding"
    );
    assert!(
        recovered.is_bound_to(&info),
        "diagnostic metadata must not change the version-one coverage checksum"
    );
    let (listing, compacted) = recovered.scheduling_progress(&info);
    assert!(listing.is_some(), "valid receipt proves listing progress");
    let compacted = compacted.expect("valid receipt proves compacted progress");
    let (display, value, _) = recovered
        .display_usage(&info)
        .expect("same validated receipt provides display usage");
    assert!(compacted.extends(&display) && display.extends(&compacted));
    assert_eq!(value.objects, 2);
    let covered = "bucket/obj-000001/nested";
    assert!(recovered.covers_bound_path(&info, covered));
    assert!(!recovered.covers_bound_path(&info, "bucket/obj-000002/nested"));
    assert!(!recovered.covers_bound_path(&info, "bucket-sibling/obj-000001"));
    let other_incarnation = DataUsageCacheInfo {
        scan_identity: info.scan_identity.map(|identity| DataUsageScanIdentity {
            bucket_incarnation: uuid::Uuid::from_u128(2),
            ..identity
        }),
        ..info.clone()
    };
    assert!(!recovered.covers_bound_path(&other_incarnation, covered));

    let mut damaged = recovered;
    damaged.digest[0] ^= 1;
    assert!(matches!(damaged.scheduling_progress(&info), (None, None)));
    assert!(!damaged.covers_bound_path(&info, covered));
    assert!(damaged.display_usage(&info).is_none());
    assert!(
        damaged.downgrade_after_mutation(&info).is_none(),
        "a mutation must not re-sign a damaged receipt"
    );
}

#[tokio::test]
async fn directory_birth_keeps_version_one_checkpoint_compatibility() {
    let info = checkpoint_info();
    let [mut checkpoint, _] = DirectoryCheckpoint::storage_fixture(&info, 4, [2, 3]).await;
    checkpoint.birth = Some(SystemTime::UNIX_EPOCH + std::time::Duration::from_nanos(1_234_567_891));
    let bytes = rmp_serde::to_vec(&checkpoint).expect("encode listing with its creation time");
    let current: DirectoryCheckpoint = rmp_serde::from_slice(&bytes).expect("current reader");
    assert_eq!(current.birth, checkpoint.birth);
    assert!(current.is_bound_to(&info));

    // An older reader keeps the receipt but still requires identical times.
    let legacy: LegacyCheckpoint = rmp_serde::from_slice(&bytes).expect("version-one reader ignores the creation time");
    let old_bytes = rmp_serde::to_vec(&legacy).expect("encode legacy checkpoint");
    let recovered: DirectoryCheckpoint = rmp_serde::from_slice(&old_bytes).expect("current reader accepts a legacy receipt");
    assert!(recovered.is_bound_to(&info), "the creation time must not change the coverage checksum");

    let mut current = checkpoint.physical.clone().expect("fixture source");
    current.changed.0 += 1;
    let birth = checkpoint.birth;
    let adopt = |receipt: &DirectoryCheckpoint, current: &Physical, birth| {
        receipt
            .listed_before_mutation("bucket", &checkpoint.scope, current, birth)
            .is_some()
    };
    assert!(adopt(&checkpoint, &current, birth));
    assert!(
        !adopt(&recovered, &current, birth),
        "a legacy receipt cannot identify a changed directory"
    );
    assert!(!adopt(&recovered, &current, None), "two unknown creation times are not a match");
    assert!(!adopt(&checkpoint, &current, None));
    assert!(
        !adopt(&checkpoint, &current, Some(SystemTime::UNIX_EPOCH)),
        "a reused inode has another creation time"
    );
    let mut other = checkpoint.scope.clone();
    other.watch = Some([1; 32]);
    assert!(
        checkpoint.listed_before_mutation("bucket", &other, &current, birth).is_none(),
        "another writer watch cannot adopt the counts"
    );
    current.inode += 1;
    assert!(!adopt(&checkpoint, &current, birth));
}

#[tokio::test]
async fn fresh_circular_revalidation_cannot_reuse_a_changed_listing() {
    let info = checkpoint_info();
    let [mut previous, _] = DirectoryCheckpoint::storage_fixture(&info, 4, [2, 3]).await;
    let birth = Some(SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(2));
    previous.birth = birth;
    let plan = crate::DataUsageScanPlanDigest([2; 32]);
    let progress = DataUsageScanProgress {
        started_plan: plan,
        requested_plan: plan,
    };
    let mut fresh = previous
        .restart_at_counted_child(&info, progress, None)
        .expect("a clean sweep may retain an unchanged listing");
    assert!(fresh.is_circular());
    assert!(fresh.aggregate.is_none(), "a clean sweep must not carry the old subtotal");
    assert!(
        fresh.restore_allowed("bucket", &fresh.scope, &previous.physical, birth),
        "unchanged membership may still be reused"
    );
    let mut changed = previous.physical.expect("fixture physical directory");
    changed.modified += std::time::Duration::from_secs(2);
    assert!(
        fresh
            .listed_before_mutation("bucket", &fresh.scope, &changed, birth)
            .is_none(),
        "a directory already changed at entry must be listed again by the clean sweep"
    );
    fresh.birth = birth;
    assert!(
        fresh
            .listed_before_mutation("bucket", &fresh.scope, &changed, birth)
            .is_none(),
        "recording the directory birth during the first turn cannot make an empty circular subtotal resumable after mutation"
    );
}

#[tokio::test]
async fn durable_progress_checks_unordered_paths_and_each_replica() {
    let mut cache = crate::DataUsageCache {
        info: checkpoint_info(),
        ..Default::default()
    };
    let [earlier, later] = DirectoryCheckpoint::storage_fixture(&cache.info, 4, [2, 3]).await;
    let receipt = |parent: &str, endpoint: &str| {
        let mut receipt = earlier.clone();
        receipt.parent = parent.to_owned();
        receipt.endpoint = endpoint.to_owned();
        receipt.physical.as_mut().expect("fixture source").endpoint = receipt.endpoint.clone();
        receipt.digest = receipt.checksum(receipt.manifest()).expect("fixture checksum");
        receipt
    };
    let covered = receipt("bucket/obj-000000/child", "disk-a");
    let uncovered = receipt("bucket/obj-000003/child", "disk-a");
    let replica = receipt("bucket", "disk-b");
    cache.info.scan_directory_work = vec![uncovered.clone(), replica.clone(), covered, earlier];
    let before = cache.durable_scan_progress();

    cache.info.scan_directory_work = vec![uncovered, later, replica];
    assert!(
        cache.durable_scan_progress().advanced_from(&before),
        "the advanced root still covers a removed descendant and retains the other replica"
    );
    let unrelated = cache.info.scan_directory_work.remove(0);
    assert!(
        !cache.durable_scan_progress().advanced_from(&before),
        "the root frontier does not cover every sibling directory"
    );
    cache.info.scan_directory_work.pop();
    cache.info.scan_directory_work.push(unrelated);
    assert!(
        !cache.durable_scan_progress().advanced_from(&before),
        "the root on one replica cannot replace the same path on another"
    );
}

#[tokio::test]
async fn a_new_writer_generation_reuses_only_the_position_and_membership() {
    let mut info = checkpoint_info();
    let [checkpoint, _] = DirectoryCheckpoint::storage_fixture(&info, 5, [2, 3]).await;
    let plan = crate::DataUsageScanPlanDigest([9; 32]);
    let fresh_plan = DataUsageScanProgress {
        started_plan: plan,
        requested_plan: plan,
    };
    let mut damaged = checkpoint.clone();
    damaged.digest[0] ^= 1;
    assert!(damaged.restart_at_counted_child(&info, fresh_plan, None).is_none());
    let mut fresh = checkpoint.restart_at_counted_child(&info, fresh_plan, None).unwrap();
    assert!(fresh.aggregate.is_none());
    assert!(fresh.measured_at.is_none());
    assert!(!fresh.revalidation_retry_used());
    assert!(!fresh.is_bound_to(&info));
    info.scan_progress = Some(fresh_plan);
    let encoded = rmp_serde::to_vec(&fresh).unwrap();
    assert_eq!(rmp_serde::from_slice::<LegacyCheckpoint>(&encoded).unwrap().version, 2);
    fresh = rmp_serde::from_slice(&encoded).unwrap();
    assert!(fresh.is_bound_to(&info));
    assert!(!fresh.covers_bound_path(&info, "bucket/obj-000000"));
    let mut last = None;
    for (through, expected) in [
        (2, [false, false, true, false, false]),
        (4, [false, false, true, true, true]),
        (0, [true, false, true, true, true]),
        (1, [true; 5]),
    ] {
        fresh.aggregate = Some(Aggregate {
            through: format!("obj-{through:06}"),
            value: DataUsageEntry::default(),
        });
        fresh.digest = fresh.checksum(fresh.manifest()).unwrap();
        let progress = fresh.progress(&info).unwrap();
        if let Some(prior) = last {
            assert!(progress.extends(&prior));
            assert!(!prior.extends(&progress));
        }
        for (i, covered) in expected.into_iter().enumerate() {
            let path = format!("bucket/obj-{i:06}/nested");
            assert_eq!(progress.covers(&path), covered);
            assert_eq!(fresh.covers_bound_path(&info, &path), covered);
        }
        last = Some(progress);
    }
    let next_plan = crate::DataUsageScanPlanDigest([10; 32]);
    let next = fresh
        .restart_at_counted_child(
            &info,
            DataUsageScanProgress {
                started_plan: next_plan,
                requested_plan: next_plan,
            },
            None,
        )
        .unwrap();
    assert!(
        next.aggregate.is_none(),
        "a second writer replacement must discard the first replacement's measurements"
    );
    assert_eq!(next.pivot, fresh.aggregate.as_ref().map(|done| done.through.clone()));
    let next: DirectoryCheckpoint = rmp_serde::from_slice(&rmp_serde::to_vec_named(&next).unwrap()).unwrap();
    assert!(next.revalidation_retry_used());
    info.scan_progress = Some(DataUsageScanProgress {
        started_plan: next_plan,
        requested_plan: next_plan,
    });
    assert!(next.is_bound_to(&info));
    info.scan_progress = Some(fresh_plan);
    fresh.pivot = Some("obj-000002".into());
    assert!(!fresh.is_bound_to(&info), "the checksum must bind the pivot");
}
