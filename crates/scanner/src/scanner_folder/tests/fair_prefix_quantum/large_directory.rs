// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::*;

#[tokio::test]
#[serial]
async fn hundred_thousand_real_objects_and_a_nested_wide_directory_resume_from_disk() {
    const WIDE: usize = 100_000;
    const NESTED: usize = 2_048;
    const ENTRIES_PER_ROUND: u64 = 16_384;

    let files = tempfile::tempdir().expect("wide directory fixture");
    let root = files.path().join("disk");
    let mut cache = seed_flat_bucket(&root, 0).await;
    let bucket = root.join("bucket");
    tokio::task::spawn_blocking(move || {
        for (prefix, count, first) in [("wide", WIDE, 1), ("wide/deep", NESTED, WIDE + 1)] {
            let directory = bucket.join(prefix);
            std::fs::create_dir_all(&directory).unwrap();
            for offset in 0..count {
                let name = format!("key-{offset:06}");
                let object = format!("{prefix}/{name}");
                let path = directory.join(name);
                std::fs::create_dir(&path).unwrap();
                let version = Uuid::from_u128((first + offset) as u128);
                std::fs::write(path.join("xl.meta"), metadata_for_object_version("bucket", &object, Some(version))).unwrap();
            }
        }
        assert_eq!(std::fs::read_dir(bucket.join("wide")).unwrap().count(), WIDE + 1);
        assert_eq!(std::fs::read_dir(bucket.join("wide/deep")).unwrap().count(), NESTED);
    })
    .await
    .expect("seed physical objects");

    let (checkpoint_dir, backend) = crate::scanner_io::tests::setup_local_scanner_store(1, 1).await;
    let set = backend.pools[0].disk_set[0].clone();
    // The checkpoint set admits only saves for the live generation of the bucket.
    backend.make_bucket("bucket", &MakeBucketOptions::default()).await.unwrap();
    let bucket_incarnation = set.bucket_incarnation_id_from_disk("bucket").await.unwrap();
    cache.info.scan_identity = cache.info.scan_identity.map(|identity| crate::DataUsageScanIdentity {
        bucket_incarnation,
        ..identity
    });
    let epoch = crate::ScannerConfigObjectDelete::scanner_data_usage_movement_generation(set.as_ref())
        .await
        .unwrap();
    let name = format!("bucket/{}", crate::DATA_USAGE_CACHE_NAME);
    let mut revision = DataUsageCache::default()
        .load_with_revisions(set.clone(), &name)
        .await
        .unwrap();
    let mut wide_progress = Vec::new();
    let mut serialized = Vec::new();
    let mut page_bytes = Vec::new();
    #[cfg(target_os = "linux")]
    let mut peak_resident_bytes = Vec::new();
    let mut finished = false;
    let budget = ScannerCycleBudgetConfig {
        max_entries: Some(ENTRIES_PER_ROUND),
        max_objects: Some(ENTRIES_PER_ROUND),
        ..Default::default()
    };
    for _ in 0..32 {
        let round = scan_one_restart_round(&root, cache, budget).await;
        assert!(round.observed_entries <= ENTRIES_PER_ROUND);
        round
            .outcome
            .save_with_revisions_for_epoch(set.clone(), &name, &revision, epoch, CancellationToken::new())
            .await
            .unwrap();
        cache = DataUsageCache::default();
        revision = cache.load_with_revisions(set.clone(), &name).await.unwrap();
        serialized.push(cache.marshal_msg().unwrap().len());
        page_bytes.push(DataUsageCache::committed_page_bytes_for_test(set.clone(), &name, &revision).await);
        #[cfg(target_os = "linux")]
        {
            let status = std::fs::read_to_string("/proc/self/status").expect("Linux process memory counters");
            let peak = status
                .lines()
                .find_map(|line| line.strip_prefix("VmHWM:"))
                .expect("peak resident memory");
            let kib = peak.trim().strip_suffix(" kB").unwrap().parse::<u64>().unwrap();
            peak_resident_bytes.push(kib * 1024);
        }
        if let Some(index) = cache.validated_raw_enumeration_page_index_for_parent("bucket/wide")
            && let Some(position) = index.durable_progress()
        {
            let entries = position.committed_entries();
            if wide_progress.last().is_none_or(|previous| entries > *previous) {
                wide_progress.push(entries);
            }
        }
        if round.finished {
            finished = true;
            break;
        }
    }
    assert!(finished && cache.info.snapshot_complete);
    assert!(
        wide_progress.len() >= 2 && wide_progress[1] > 0,
        "durable raw coverage: {wide_progress:?}"
    );
    let expected = WIDE + NESTED;
    let totals = cache
        .checked_flatten_complete_scope("bucket")
        .expect("complete persisted bucket");
    assert_eq!((totals.objects, totals.versions, totals.size), (expected, expected, expected));
    assert!(page_bytes.iter().flatten().count() >= 2, "at least two paged roots must be measured");
    drop(set);
    drop(backend);
    let roots = [files.path().to_owned(), checkpoint_dir.path().to_owned()];
    files.close().unwrap();
    checkpoint_dir.close().unwrap();
    assert!(roots.iter().all(|path| !path.exists()));
    println!(
        "usage_assertion: {}",
        serde_json::json!({"case_id":"USAGE-06","assertion_id":"USAGE-06-A01","status":"PASS","evidence":{"wide_objects":WIDE,"nested_objects":NESTED,"durable_frontier_entries":wide_progress,"checkpoint_wire_bytes_by_round":serialized,"certified_objects":totals.objects,"certified_versions":totals.versions,"certified_bytes":totals.size}})
    );
    #[cfg(target_os = "linux")]
    {
        // The fixed-size acceptance workload runs in a 4 GiB, swap-free scope on the SSD fleet.
        const MEMORY_LIMIT: u64 = 4 * 1024 * 1024 * 1024;
        assert!(peak_resident_bytes.iter().all(|&peak| peak > 0 && peak < MEMORY_LIMIT));
        println!(
            "usage_assertion: {}",
            serde_json::json!({"case_id":"USAGE-06","assertion_id":"USAGE-06-A02","status":"PASS","evidence":{"peak_resident_bytes_by_round":peak_resident_bytes,"memory_limit_bytes":MEMORY_LIMIT,"live_and_retained_page_bytes_by_round":page_bytes,"max_retained_multiple":2,"certified_objects":totals.objects,"certified_versions":totals.versions,"certified_bytes":totals.size}})
        );
    }
    println!(
        "usage_cleanup: {}",
        serde_json::json!({"case_id":"USAGE-06","status":"PASS","fixtures_removed":true})
    );
}
