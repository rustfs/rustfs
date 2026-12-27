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
        let mut recorder = Recorder::new(slot.clone(), &info.name, scope, endpoint, Some(physical), None);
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
async fn durable_maintenance_rewind_does_not_replace_unrelated_directory_work() {
    let mut cache = crate::DataUsageCache {
        info: checkpoint_info(),
        ..Default::default()
    };
    let [earlier, later] = DirectoryCheckpoint::storage_fixture(&cache.info, 4, [1, 3]).await;
    let [different_manifest, _] = DirectoryCheckpoint::storage_fixture(&cache.info, 5, [1, 3]).await;
    let mut rewound = earlier;
    rewound
        .maintenance_revisit
        .record(crate::data_usage_define::MaintenancePolicies {
            lifecycle: crate::data_usage_define::MaintenancePolicy::Active(crate::DataUsageScanPlanDigest([10; 32])),
            ..Default::default()
        });
    let on_path_and_source = |mut receipt: DirectoryCheckpoint, parent: &str, endpoint: &str| {
        receipt.parent = parent.to_owned();
        receipt.endpoint = endpoint.to_owned();
        receipt.physical.as_mut().expect("fixture physical source").endpoint = endpoint.to_owned();
        receipt.digest = receipt.checksum(receipt.manifest()).expect("fixture checksum");
        receipt
    };
    let peer = on_path_and_source(later.clone(), "bucket", "disk-b");
    let sibling = on_path_and_source(later.clone(), "bucket/obj-000003", "disk-a");
    cache.info.scan_directory_work = vec![later.clone(), peer.clone(), sibling.clone()];
    let before = cache.durable_scan_progress();

    cache.info.scan_directory_work = vec![rewound.clone(), peer.clone(), sibling.clone()];
    assert!(cache.durable_scan_progress().advanced_from(&before));
    cache.info.scan_directory_work.pop();
    assert!(!cache.durable_scan_progress().advanced_from(&before), "cannot discard a sibling");
    cache.info.scan_directory_work = vec![rewound.clone(), sibling.clone()];
    assert!(!cache.durable_scan_progress().advanced_from(&before), "cannot discard another replica");
    let mut wrong_listing = different_manifest;
    wrong_listing.maintenance_revisit = rewound.maintenance_revisit;
    cache.info.scan_directory_work = vec![wrong_listing, peer, sibling];
    assert!(!cache.durable_scan_progress().advanced_from(&before), "cannot change the sealed listing");

    let make_page = |parent: &str| {
        let mut page = crate::raw_page_index::RawEnumerationPageIndex::new(parent, 2).expect("fixture raw page");
        let generation = page.generation().expect("generation");
        page.ingest_partial_owner_entries(vec!["one".to_owned(), "two".to_owned()], 2, generation)
            .expect("record the interrupted child");
        page.commit_building_page(page.generation().expect("updated generation"))
            .expect("commit the interrupted child");
        page
    };
    let mut prior = cache.clone();
    prior.info.scan_directory_work = vec![on_path_and_source(later, "bucket/prefix", "disk-a")];
    cache.info.scan_directory_work = vec![on_path_and_source(rewound, "bucket/prefix", "disk-a")];
    prior.info.scan_raw_enumeration_page_index = Some(make_page("bucket/prefix/obj-000002"));
    assert!(
        cache.durable_scan_progress().advanced_from(&prior.durable_scan_progress()),
        "the old in-flight child of the rewound directory can be revisited from scratch"
    );
    prior.info.scan_raw_enumeration_page_index = Some(make_page("bucket/prefix-other/obj-000002"));
    assert!(
        !cache.durable_scan_progress().advanced_from(&prior.durable_scan_progress()),
        "a rewind may not discard a raw cursor outside the rewound subtree"
    );
}

#[tokio::test]
async fn durable_maintenance_rewind_accepts_recounted_compacted_child_at_same_position() {
    use crate::data_usage_define::{DataUsageScanPlanDigest, MaintenancePolicies, MaintenancePolicy};
    use crate::raw_page_index::RawEnumerationPageIndex;

    let mut info = checkpoint_info();
    info.scan_progress.as_mut().expect("fixture sweep").requested_plan = DataUsageScanPlanDigest([2; 32]);
    let policies = |value| MaintenancePolicies {
        lifecycle: MaintenancePolicy::Active(DataUsageScanPlanDigest([value; 32])),
        ..Default::default()
    };
    assert!(info.scan_maintenance_revisit.record(policies(3)));
    let [mut counted, _] = DirectoryCheckpoint::storage_fixture(&info, 9, [6, 6]).await;
    counted.parent = "bucket/b".to_owned();
    assert!(counted.maintenance_revisit.record(policies(3)));
    counted.digest = counted.checksum(counted.manifest()).expect("sign compacted child");

    let raw = |parent| {
        let mut index = RawEnumerationPageIndex::new(parent, 1).expect("fixture raw page");
        index
            .ingest_partial_owner_entries(["entry".to_owned()], 1, 0)
            .expect("stage raw entry");
        index
            .commit_building_page(index.generation().expect("staged generation"))
            .expect("commit raw page");
        index
    };
    info.scan_directory_work.push(counted.clone());
    info.scan_raw_enumeration_page_index = Some(raw("bucket/b/obj-000006"));
    info.scan_raw_enumeration_path_page_indexes.push(raw("bucket/z"));
    let mut cache = crate::DataUsageCache {
        info,
        ..Default::default()
    };
    cache.replace("bucket", "", DataUsageEntry::default());
    cache.replace(
        "bucket/a",
        "bucket",
        DataUsageEntry {
            objects: 1,
            ..Default::default()
        },
    );
    cache
        .seal_scan_frontier(Some("bucket/a"))
        .expect("seal earlier linked prefix");
    assert_eq!(cache.validated_scan_frontier(), Some("bucket/a"));
    let before = cache.durable_scan_progress();

    assert!(cache.info.scan_maintenance_revisit.record(policies(4)));
    cache.seal_scan_frontier(None).expect("partway through the compacted child");
    assert!(counted.maintenance_revisit.record(policies(4)));
    let mut listing_only = counted.clone();
    listing_only.aggregate = None;
    listing_only.digest = listing_only
        .checksum(listing_only.manifest())
        .expect("sign listing without subtotal");
    cache.info.scan_directory_work = vec![listing_only];
    assert!(
        !cache.durable_scan_progress().advanced_from(&before),
        "a sealed listing alone is not counted work"
    );

    // Reusing an earlier sibling and retaining raw positions is not work
    // inside the compacted directory. A listing without a subtotal must
    // not replace a counted receipt even when those other positions match.
    cache.info.scan_directory_work[0].clone_from(&counted);
    cache.info.scan_directory_work[0].aggregate = None;
    cache.info.scan_directory_work[0].digest = cache.info.scan_directory_work[0]
        .checksum(cache.info.scan_directory_work[0].manifest())
        .expect("sign listing without subtotal");
    cache.info.scan_raw_enumeration_page_index = Some(raw("bucket/b/obj-000006"));
    cache.seal_scan_frontier(Some("bucket/a")).expect("reseal reused sibling");
    assert!(
        !cache.durable_scan_progress().advanced_from(&before),
        "unchanged enumeration and reused linked coverage cannot replace a subtotal"
    );
    cache.info.scan_raw_enumeration_page_index = None;
    cache.seal_scan_frontier(None).expect("partway through the compacted child");

    assert_eq!(counted.display_usage(&cache.info).expect("six counted children").1.objects, 6);
    cache.info.scan_directory_work = vec![counted];
    let after = cache.durable_scan_progress();
    assert!(
        after.advanced_from(&before),
        "recounting to the same position under a new policy is durable work"
    );
    assert!(!after.advanced_from(&after), "the same subtotal does not earn a second turn");
    assert!(!before.advanced_from(&after), "the old policy cannot replace the new pass");

    cache.info.scan_raw_enumeration_path_page_indexes.clear();
    assert!(
        !cache.durable_scan_progress().advanced_from(&before),
        "the compacted rewind must not discard unrelated raw progress"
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
