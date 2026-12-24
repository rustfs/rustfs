// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::storage_api::scan::{BucketOperations as _, MakeBucketOptions};

#[tokio::test]
#[serial_test::serial]
async fn changed_pool_membership_epoch_and_tier_reject_obsolete_coverage() {
    let (directory, store) = crate::scanner_io::tests::setup_local_scanner_store(2, 1).await;
    let bucket = "structural-coverage";
    store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
    let mut sources = Vec::new();
    let mut identities = Vec::new();
    for pool in &store.pools {
        let set = &pool.disk_set[0];
        sources.push(DataUsageCacheSource::new(set.pool_index, set.set_index));
        identities.push(
            scanner_bucket_checkpoint_identity(set, bucket, 5, 7, HealScanMode::Normal)
                .await
                .unwrap()
                .unwrap(),
        );
    }
    assert_eq!(sources.len(), 2);
    assert_ne!(sources[0], sources[1]);
    assert_eq!(identities[0].bucket_incarnation, identities[1].bucket_incarnation);
    assert_ne!(identities[0].set_layout, identities[1].set_layout);

    let roots = [
        completed_root_cache(bucket, 2, 10, sources[0]),
        completed_root_cache(bucket, 3, 20, sources[1]),
    ];
    let first = HashSet::from([sources[0]]);
    let both = HashSet::from([sources[0], sources[1]]);
    let buckets = [bucket.to_owned()];
    let publish = |roots: &[DataUsageCache], expected| completed_usage_for_scope(roots, expected, &buckets, &[], true, false);
    assert_eq!(publish(&roots[..1], &first).unwrap().0.objects_total_count, 2);
    assert!(publish(&roots[..1], &both).is_none(), "the added pool has yet to report");
    assert_eq!(publish(&roots, &both).unwrap().0.objects_total_count, 5);
    assert!(
        publish(&roots, &first).is_none(),
        "the retired pool must not contribute its previous objects"
    );

    let mut checkpoint = DataUsageCache {
        info: DataUsageCacheInfo {
            name: bucket.to_owned(),
            source: Some(sources[0]),
            next_cycle: 8,
            leader_epoch: 11,
            last_update: Some(SystemTime::now()),
            snapshot_complete: true,
            scan_identity: Some(identities[0]),
            scan_plan_digest: Some(TEST_PLAN_DIGEST),
            scan_coverage_digest: Some(TEST_COVERAGE_DIGEST),
            tier_registry_generation: Some(7),
            cache_key_format: DATA_USAGE_CACHE_KEY_FORMAT,
            ..Default::default()
        },
        ..Default::default()
    };
    checkpoint.replace(
        bucket,
        "",
        DataUsageEntry {
            objects: 2,
            size: 32,
            ..Default::default()
        },
    );
    let epoch = crate::DataUsageScanIdentity {
        publication_epoch: 6,
        ..identities[0]
    };
    let tier = crate::DataUsageScanIdentity {
        tier_registry_generation: 8,
        ..identities[0]
    };
    for (label, source, identity) in [
        ("original", sources[0], identities[0]),
        ("replaced layout", sources[0], identities[1]),
        ("changed source", sources[1], identities[0]),
        ("movement epoch", sources[0], epoch),
        ("tier generation", sources[0], tier),
    ] {
        let mut candidate = checkpoint.clone();
        let options = DataUsageCacheReuseOptions {
            require_source: true,
            tier_registry_generation: Some(identity.tier_registry_generation),
            checkpoint_identity: Some(identity),
            checkpoint_plan_digest: Some(TEST_COVERAGE_DIGEST),
            completed_checkpoint_cycle_floor: Some(ScannerPublicationFloor::Published(7)),
            has_active_lifecycle: false,
        };
        let state =
            current_cache_root_or_prepare_with_generation(&mut candidate, bucket, source, 9, 12, TEST_PLAN_DIGEST, options);
        assert_eq!(matches!(state, DataUsageCacheScanState::Current(_)), label == "original", "{label}");
    }
    drop(store);
    let path = directory.path().to_owned();
    directory.close().expect("remove both formatted pools");
    assert!(!path.exists());
    println!(
        "usage_assertion: {}",
        serde_json::json!({"case_id":"USAGE-15","assertion_id":"USAGE-15-A01","status":"PASS",
            "evidence":{"formatted_pool_sources":sources,"published_objects":[2,5],"rejected_obsolete_membership":["expansion","decommission"],
                "rejected_checkpoint_inputs":["replaced layout","changed source","movement epoch","tier generation"]}})
    );
    println!(
        "usage_cleanup: {}",
        serde_json::json!({"case_id":"USAGE-15","status":"PASS","removed_pools":2})
    );
}
