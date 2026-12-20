// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.
use super::*;

const BUCKET: &str = "a-watch-long";

async fn put(store: &ECStore, bucket: &str, object: &str, bytes: usize) {
    let mut reader = ScannerPutObjReader::from_vec(vec![7; bytes]);
    store
        .put_object(bucket, object, &mut reader, &ScannerObjectOptions::default())
        .await
        .expect("fixture PUT");
    wait_for_namespace_commit_tails(store).await;
}

async fn run(
    store: &Arc<ECStore>,
    cohort: Arc<StdMutex<ScannerServiceCohort>>,
    cycle: u64,
    max_objects: Option<u64>,
) -> (ScannerCycleResult, Option<DataUsageInfo>, DataUsageCache) {
    let owner = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &owner,
        ScannerCycleBudgetConfig {
            max_objects,
            ..Default::default()
        },
    );
    // These cycles persist real bucket checkpoints and source caches. Keep
    // the production drain window after the object budget stops walking.
    budget.use_production_drain_grace_for_tests();
    let (updates, mut receiver) = mpsc::channel(1);
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        nsscanner_with_storage_status_scoped(
            store.as_ref(),
            ScannerCycleRequest {
                owner_ctx: owner,
                ctx: budget.token(),
                budget,
                updates,
                want_cycle: cycle,
                leader_epoch: 11,
                scan_mode: HealScanMode::Normal,
                scan_scope: ScannerBucketScanScope::default(),
                persisted_usage_baseline: None,
                completed_bucket_baseline: Ok(None),
                observed_usage_candidate: None,
                requires_full_scan: true,
                service_cohort: Some(cohort),
                resolved_scope_observer: None,
                post_walk_hook: None,
                post_walk_gate: None,
                peer_observations: None,
            },
        ),
    )
    .await
    .expect("bounded cycle")
    .expect("scanner cycle");
    let usage = receiver.recv().await;
    assert!(receiver.recv().await.is_none());
    let mut cache = DataUsageCache::default();
    cache
        .load(store.pools[0].disk_set[0].clone(), &path_join_buf(&[BUCKET, DATA_USAGE_CACHE_NAME]))
        .await
        .expect("durable bucket checkpoint");
    (result, usage, cache)
}

#[tokio::test]
#[serial]
async fn durable_watch_start_survives_three_cycles_and_unrelated_bucket_writes() {
    let (dir, store) = setup_local_scanner_store(1, 1).await;
    clear_dirty_usage_buckets_for_tests();
    store
        .make_bucket(BUCKET, &MakeBucketOptions::default())
        .await
        .expect("long bucket");
    store
        .make_bucket("z-unrelated", &MakeBucketOptions::default())
        .await
        .expect("unrelated bucket");
    for index in 0..9 {
        put(&store, BUCKET, &format!("prefix-{index:02}/object"), 16).await;
    }
    let cohort = Arc::new(StdMutex::new(ScannerServiceCohort::default()));
    let (first_result, _, first) = run(&store, cohort.clone(), 1, Some(2)).await;
    assert!(
        first.has_scan_position(),
        "the first cycle must persist a position: status={:?}, snapshot_complete={}",
        first_result.status,
        first.info.snapshot_complete
    );
    let first_watch = first.info.scan_usage_watch.clone().expect("real storage watch in checkpoint");
    let first_plan = first.info.scan_progress.expect("durable starting plan").started_plan;
    for cycle in 2..=3 {
        // This bucket fits one turn; only the target bucket needs a resumed
        // sweep. Every overwrite still advances the real producer revision.
        let before_write = store.scanner_namespace_mutation_generation();
        put(&store, "z-unrelated", "changing-object", 32).await;
        assert!(store.scanner_namespace_mutation_generation() > before_write);
        let (_, _, continued) = run(&store, cohort.clone(), cycle, Some(2)).await;
        assert!(!continued.info.snapshot_complete, "the long bucket must really span three cycles");
        let progress = continued.info.scan_progress.expect("continued plan");
        assert_eq!(progress.started_plan, first_plan);
        assert_eq!(progress.requested_plan, first_plan, "unrelated writes cannot invalidate coverage");
        assert_eq!(
            continued.info.scan_usage_watch.as_ref().map(|proof| proof.digest()),
            Some(first_watch.digest())
        );
        assert!(first_watch.verify_with_store(store.as_ref()).await);
    }
    let (result, usage, completed) = run(&store, cohort, 4, None).await;
    assert_eq!(
        result.status,
        ScannerCycleStatus::Complete,
        "the fourth cycle must certify the continued watch: target_complete={}",
        completed.info.snapshot_complete
    );
    assert!(completed.info.snapshot_complete);
    assert!(completed.completed_bucket_observation().is_none());
    let root = completed.checked_flatten_complete_scope(BUCKET).expect("full bucket");
    assert_eq!(root.objects, 9);
    assert_eq!(root.size, 9 * 16);
    assert!(result.usage_watch_proofs().iter().any(|proof| proof.bucket == BUCKET));
    let usage = usage.expect("complete certified usage");
    assert!(usage.buckets_usage[BUCKET].usage_certification.is_some());
    assert!(!usage.usage_snapshot_pending_buckets.iter().any(|bucket| bucket == BUCKET));
    println!(
        "usage_assertion: {}",
        serde_json::json!({
            "case_id": "USAGE-02", "assertion_id": "USAGE-02-A02", "status": "PASS",
            "evidence": {"expected_producer_owners": first_watch.peers.len(), "physical_sources": 1, "continued_cycles": [1, 2, 3], "certified_cycle": 4, "objects": root.objects, "bytes": root.size, "watch_digest": first_watch.digest().0, "certification": usage.buckets_usage[BUCKET].usage_certification, "scope": "single-ECStore; no claim for another-node assertion A01"}
        })
    );
    drop(store);
    let path = dir.path().to_path_buf();
    dir.close().expect("remove usage-watch fixture");
    assert!(!path.exists());
    println!(
        "usage_cleanup: {}",
        serde_json::json!({"case_id": "USAGE-02", "status": "PASS", "fixture_removed": true})
    );
}

#[tokio::test]
#[serial]
async fn changed_watch_during_resume_preserves_an_observation_then_requires_a_fresh_sweep() {
    let (dir, store) = setup_local_scanner_store(1, 1).await;
    clear_dirty_usage_buckets_for_tests();
    store
        .make_bucket(BUCKET, &MakeBucketOptions::default())
        .await
        .expect("long bucket");
    for index in 0..6 {
        put(&store, BUCKET, &format!("prefix-{index:02}/object"), 16).await;
    }
    let cohort = Arc::new(StdMutex::new(ScannerServiceCohort::default()));
    let (first_result, _, first) = run(&store, cohort.clone(), 1, Some(2)).await;
    assert!(
        first.has_scan_position(),
        "the first cycle must persist a position: status={:?}, snapshot_complete={}",
        first_result.status,
        first.info.snapshot_complete
    );
    let scanned = first
        .checked_flatten(&format!("{BUCKET}/prefix-00"))
        .expect("the changed range was actually scanned before the checkpoint");
    assert_eq!(scanned.objects, 1);
    assert_eq!(scanned.size, 16);
    let watch = first.info.scan_usage_watch.clone().expect("starting watch");
    let before_mutation = store.scanner_namespace_mutation_generation();
    put(&store, BUCKET, "prefix-00/object", 64).await;
    let later_start = store.scanner_namespace_mutation_generation();
    assert!(
        later_start > before_mutation,
        "the real overwrite changed the physical producer generation"
    );
    record_dirty_usage_bucket(BUCKET);
    let dirty_generation = dirty_usage_buckets_for_tests()[BUCKET];
    assert!(!watch.verify_with_store(store.as_ref()).await, "actual PUT invalidates original revision");
    let (result, _, mixed) = run(&store, cohort.clone(), 2, None).await;
    let later_post = store.scanner_namespace_mutation_generation();
    assert_eq!(
        later_start, later_post,
        "later-cycle start/post equality cannot hide the earlier inter-cycle overwrite"
    );
    assert!(!mixed.info.snapshot_complete);
    assert!(!mixed.info.lkg_snapshot_complete);
    assert!(!mixed.has_scan_position());
    assert!(mixed.completed_bucket_observation().is_some());
    assert!(result.usage_watch_proofs().iter().all(|proof| proof.bucket != BUCKET));
    assert!(!result.has_dirty_usage_to_acknowledge());
    assert!(result.clear_verified_usage().is_empty());
    assert_eq!(
        dirty_usage_buckets_for_tests()[BUCKET],
        dirty_generation,
        "mixed EOF cannot clear pending work"
    );
    let (_, _, fresh) = run(&store, cohort, 3, None).await;
    assert!(fresh.info.snapshot_complete);
    assert!(fresh.completed_bucket_observation().is_none());
    let root = fresh.checked_flatten_complete_scope(BUCKET).expect("fresh full bucket");
    assert_eq!(root.objects, 6);
    assert_eq!(root.size, 5 * 16 + 64);
    println!(
        "usage_assertion: {}",
        serde_json::json!({
            "case_id": "USAGE-03", "assertion_id": "USAGE-03-A02", "status": "PASS",
            "evidence": {"scanned_object_bytes": scanned.size, "overwritten_bytes": 64, "before_mutation_generation": before_mutation, "later_start_generation": later_start, "later_post_generation": later_post}
        })
    );
    println!(
        "usage_assertion: {}",
        serde_json::json!({
            "case_id": "USAGE-03", "assertion_id": "USAGE-03-A03", "status": "PASS",
            "evidence": {"mixed_primary_complete": mixed.info.snapshot_complete, "mixed_lkg_complete": mixed.info.lkg_snapshot_complete, "mixed_ack_candidates": 0, "retained_dirty_generation": dirty_generation, "fresh_objects": root.objects, "fresh_bytes": root.size}
        })
    );
    clear_dirty_usage_buckets_for_tests();
    drop(store);
    let path = dir.path().to_path_buf();
    dir.close().expect("remove inter-cycle overwrite fixture");
    assert!(!path.exists());
    println!(
        "usage_cleanup: {}",
        serde_json::json!({"case_id": "USAGE-03", "status": "PASS", "fixture_removed": true})
    );
}

#[tokio::test]
#[serial]
async fn missing_producer_watch_keeps_the_strict_mutation_fallback() {
    let (dir, store) = setup_local_scanner_store(1, 1).await;
    clear_dirty_usage_buckets_for_tests();
    for bucket in [BUCKET, "z-unrelated"] {
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
    }
    for index in 0..6 {
        put(&store, BUCKET, &format!("prefix-{index:02}/object"), 16).await;
    }
    let cohort = Arc::new(StdMutex::new(ScannerServiceCohort::default()));
    let (_, _, partial) = run(&store, cohort.clone(), 1, Some(2)).await;
    assert!(partial.has_scan_position());
    let proof = partial
        .info
        .scan_usage_watch
        .expect("the first checkpoint has a producer watch");
    assert!(proof.verify_with_store(&store).await);
    // Retire only the producer token. The coordinator still has its original checkpoint and cohort.
    assert!(
        ScannerUsageWatchReleaseGuard::new(Some(store.clone()), vec![proof.clone()])
            .finish()
            .await
    );
    assert!(!proof.verify_with_store(&store).await);
    let before = store.scanner_namespace_mutation_generation();
    put(&store, "z-unrelated", "changed", 32).await;
    let after = store.scanner_namespace_mutation_generation();
    assert!(after > before);
    record_dirty_usage_bucket(BUCKET);
    let generation = dirty_usage_buckets_for_tests()[BUCKET];
    let (result, _, mixed) = run(&store, cohort.clone(), 2, None).await;
    assert!(mixed.completed_bucket_observation().is_some());
    assert!(!mixed.info.snapshot_complete);
    assert!(!mixed.has_scan_position());
    assert!(result.usage_watch_proofs().iter().all(|proof| proof.bucket != BUCKET));
    assert!(!result.has_dirty_usage_to_acknowledge());
    assert_eq!(dirty_usage_buckets_for_tests()[BUCKET], generation);
    let (_, _, fresh) = run(&store, cohort, 3, None).await;
    let counts = fresh
        .checked_flatten_complete_scope(BUCKET)
        .expect("subsequent complete fresh scan");
    assert_eq!((counts.objects, counts.size), (6, 96));
    let evidence = serde_json::json!({
        "starting_owners": proof.peers.len(), "unrelated_mutation_generation": [before, after],
        "retained_dirty_generation": generation, "fresh_objects": counts.objects, "fresh_bytes": counts.size,
    });
    clear_dirty_usage_buckets_for_tests();
    drop(store);
    let path = dir.path().to_path_buf();
    dir.close().expect("remove missing-watch fixture");
    assert!(!path.exists());
    println!(
        "usage_assertion: {}",
        serde_json::json!({"case_id":"USAGE-12","assertion_id":"USAGE-12-A01","status":"PASS","evidence":evidence})
    );
    println!(
        "usage_cleanup: {}",
        serde_json::json!({"case_id":"USAGE-12","status":"PASS","fixture_removed":true})
    );
}

#[tokio::test]
#[serial]
async fn cold_prefix_advances_durably_while_another_prefix_is_being_overwritten() {
    let (dir, store) = setup_local_scanner_store(1, 1).await;
    clear_dirty_usage_buckets_for_tests();
    store.make_bucket(BUCKET, &MakeBucketOptions::default()).await.unwrap();
    for index in 0..12 {
        put(&store, BUCKET, &format!("cold/range-{index:02}/object"), 16).await;
    }
    put(&store, BUCKET, "hot/object", 16).await;
    let cohort = Arc::new(StdMutex::new(ScannerServiceCohort::default()));
    let stop = CancellationToken::new();
    let (writes, mut observed) = tokio::sync::watch::channel(0_u64);
    let writer = async {
        let mut sequence = 0_u64;
        while !stop.is_cancelled() {
            sequence += 1;
            put(&store, BUCKET, "hot/object", 16 + (sequence % 2) as usize).await;
            writes.send_replace(sequence);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        sequence
    };
    let walk = async {
        let _stop = stop.clone().drop_guard();
        observed.changed().await.unwrap();
        let mut cold = Vec::new();
        let mut during = Vec::new();
        for cycle in 1..=3 {
            let before = *observed.borrow();
            let (_, _, persisted) = run(&store, cohort.clone(), cycle, Some(3)).await;
            let after = *observed.borrow();
            assert!(after > before, "the hot prefix must be overwritten during each bounded scan");
            assert!(persisted.has_scan_position());
            assert!(!persisted.info.snapshot_complete);
            let objects = persisted
                .checked_flatten(&format!("{BUCKET}/cold"))
                .map_or(0, |entry| entry.objects);
            assert!(
                cold.last().is_none_or(|previous| objects > *previous),
                "cold coverage {cold:?} then {objects}"
            );
            cold.push(objects);
            during.push(after - before);
        }
        (cold, during)
    };
    let (writes, (cold, during)) = tokio::join!(writer, walk);
    record_dirty_usage_bucket(BUCKET);
    let dirty_generation = dirty_usage_buckets_for_tests()[BUCKET];
    let (result, _, mixed) = run(&store, cohort.clone(), 4, None).await;
    let observation = mixed.completed_bucket_observation().expect("persisted mixed bucket result");
    assert_eq!(observation.entry.objects, 13);
    assert!(observation.entry.children.is_empty());
    assert!(!mixed.info.snapshot_complete);
    assert!(!result.has_dirty_usage_to_acknowledge());
    assert!(result.clear_verified_usage().is_empty());
    assert_eq!(dirty_usage_buckets_for_tests()[BUCKET], dirty_generation);
    let (_, _, fresh) = run(&store, cohort, 5, None).await;
    assert!(fresh.info.snapshot_complete);
    let exact = fresh.checked_flatten_complete_scope(BUCKET).unwrap();
    assert_eq!((exact.objects, exact.size), (13, 13 * 16 + (writes % 2) as usize));
    clear_dirty_usage_buckets_for_tests();
    drop(store);
    let path = dir.path().to_path_buf();
    dir.close().expect("remove hot and cold prefixes");
    assert!(!path.exists());
    println!(
        "usage_assertion: {}",
        serde_json::json!({"case_id":"USAGE-04","assertion_id":"USAGE-04-A02","status":"PASS","evidence":{"durable_cold_objects":cold,"hot_overwrites_during_each_scan":during}})
    );
    println!(
        "usage_assertion: {}",
        serde_json::json!({"case_id":"USAGE-04","assertion_id":"USAGE-04-A03","status":"PASS","evidence":{"mixed_bucket_objects":observation.entry.objects,"prefix_entries":observation.entry.children.len(),"retained_dirty_generation":dirty_generation,"fresh_objects":exact.objects}})
    );
    println!(
        "usage_cleanup: {}",
        serde_json::json!({"case_id":"USAGE-04","status":"PASS","fixture_removed":true})
    );
}

#[tokio::test]
#[serial]
async fn graceful_owner_cancel_saves_partial_checkpoint_and_resumes_under_next_leader_epoch() {
    use crate::storage_api::owner::{EcstoreLocalPublicationPause, EcstoreLocalPublicationStage};

    let (dir, store) = setup_local_scanner_store(1, 1).await;
    clear_dirty_usage_buckets_for_tests();
    store
        .make_bucket(BUCKET, &MakeBucketOptions::default())
        .await
        .expect("long bucket");
    for index in 0..8 {
        put(&store, BUCKET, &format!("prefix-{index:02}/object"), 16).await;
    }

    let set = store.pools[0].disk_set[0].clone();
    let disk = scanner_set_disk_inventory(&set).await.pop().expect("local scanner disk");
    let mut pause = EcstoreLocalPublicationPause::install(
        &disk,
        BUCKET,
        &format!("prefix-02/object/{STORAGE_FORMAT_FILE}"),
        EcstoreLocalPublicationStage::MetadataReadAfterOpen,
    )
    .expect("pause mid-walk after scanning prefix-00 and prefix-01");

    let cohort_epoch_11 = Arc::new(StdMutex::new(ScannerServiceCohort::default()));
    let owner = CancellationToken::new();
    let budget_1 = ScannerCycleBudget::new_with_progress_tracking(&owner, ScannerCycleBudgetConfig::default());
    budget_1.use_production_drain_grace_for_tests();
    let (updates_1, mut receiver_1) = mpsc::channel(1);
    let store_1 = Arc::clone(&store);
    let owner_1 = owner.clone();
    let budget_1_task = Arc::clone(&budget_1);
    let scan_task = AbortOnDropHandle::new(tokio::spawn(async move {
        nsscanner_with_storage_status_scoped(
            store_1.as_ref(),
            ScannerCycleRequest {
                owner_ctx: owner_1,
                ctx: budget_1_task.token(),
                budget: budget_1_task,
                updates: updates_1,
                want_cycle: 1,
                leader_epoch: 11,
                scan_mode: HealScanMode::Normal,
                scan_scope: ScannerBucketScanScope::default(),
                persisted_usage_baseline: None,
                completed_bucket_baseline: Ok(None),
                observed_usage_candidate: None,
                requires_full_scan: true,
                service_cohort: Some(cohort_epoch_11),
                resolved_scope_observer: None,
                post_walk_hook: None,
                post_walk_gate: None,
                peer_observations: None,
            },
        )
        .await
    }));

    tokio::time::timeout(Duration::from_secs(30), pause.entered())
        .await
        .expect("scanner must reach prefix-02 after forward progress")
        .expect("pause barrier must stay installed");
    assert!(
        budget_1.progress().0 >= 2,
        "prefix-00 and prefix-01 must be scanned before graceful cancellation"
    );

    // Simulate rolling leader restart (SIGTERM cancels owner_ctx while bucket lock is still held).
    owner.cancel();
    drop(pause);

    tokio::time::timeout(Duration::from_secs(60), scan_task)
        .await
        .expect("graceful cancel must finish within drain grace")
        .expect("cycle 1 task must not panic")
        .expect("cycle 1 must return status");
    while receiver_1.recv().await.is_some() {}

    let cache_name = path_join_buf(&[BUCKET, DATA_USAGE_CACHE_NAME]);
    let mut first = DataUsageCache::default();
    first
        .load(set.clone(), &cache_name)
        .await
        .expect("graceful cancel must persist the partial bucket checkpoint");
    assert!(!first.info.snapshot_complete);
    assert!(
        first.has_scan_position(),
        "graceful owner cancel with forward progress must retain a durable cursor"
    );
    assert_eq!(first.info.leader_epoch, 11);
    let first_watch = first
        .info
        .scan_usage_watch
        .clone()
        .expect("starting usage watch must be saved in the partial checkpoint");
    let first_plan = first.info.scan_progress.expect("durable starting plan").started_plan;

    // Leader failover to epoch 12 with a brand-new cohort (minting a fresh watch_id/token).
    let cohort_epoch_12 = Arc::new(StdMutex::new(ScannerServiceCohort::default()));
    let owner_2 = CancellationToken::new();
    let budget_2 = ScannerCycleBudget::new_with_progress_tracking(
        &owner_2,
        ScannerCycleBudgetConfig {
            max_objects: Some(2),
            ..Default::default()
        },
    );
    budget_2.use_production_drain_grace_for_tests();
    let (updates_2, mut receiver_2) = mpsc::channel(1);
    tokio::time::timeout(
        Duration::from_secs(60),
        nsscanner_with_storage_status_scoped(
            store.as_ref(),
            ScannerCycleRequest {
                owner_ctx: owner_2,
                ctx: budget_2.token(),
                budget: Arc::clone(&budget_2),
                updates: updates_2,
                want_cycle: 2,
                leader_epoch: 12,
                scan_mode: HealScanMode::Normal,
                scan_scope: ScannerBucketScanScope::default(),
                persisted_usage_baseline: None,
                completed_bucket_baseline: Ok(None),
                observed_usage_candidate: None,
                requires_full_scan: true,
                service_cohort: Some(Arc::clone(&cohort_epoch_12)),
                resolved_scope_observer: None,
                post_walk_hook: None,
                post_walk_gate: None,
                peer_observations: None,
            },
        ),
    )
    .await
    .expect("cycle 2 must finish")
    .expect("cycle 2 must succeed");
    while receiver_2.recv().await.is_some() {}

    let mut continued = DataUsageCache::default();
    continued.load(set.clone(), &cache_name).await.expect("cycle 2 checkpoint");
    assert!(!continued.info.snapshot_complete);
    assert!(continued.has_scan_position());
    assert_eq!(continued.info.leader_epoch, 12);
    let progress = continued.info.scan_progress.expect("continued plan");
    assert_eq!(progress.started_plan, first_plan);
    assert_eq!(
        progress.requested_plan, first_plan,
        "a fresh leader watch token must keep the stable coverage plan without mixed_coverage"
    );
    assert_eq!(
        continued.info.scan_usage_watch.as_ref().map(|proof| proof.digest()),
        Some(first_watch.digest()),
        "resumed sweep must retain its original starting usage-watch proof"
    );

    let owner_3 = CancellationToken::new();
    let budget_3 = ScannerCycleBudget::new_with_progress_tracking(&owner_3, ScannerCycleBudgetConfig::default());
    budget_3.use_production_drain_grace_for_tests();
    let (updates_3, mut receiver_3) = mpsc::channel(1);
    let result_3 = tokio::time::timeout(
        Duration::from_secs(60),
        nsscanner_with_storage_status_scoped(
            store.as_ref(),
            ScannerCycleRequest {
                owner_ctx: owner_3,
                ctx: budget_3.token(),
                budget: Arc::clone(&budget_3),
                updates: updates_3,
                want_cycle: 3,
                leader_epoch: 12,
                scan_mode: HealScanMode::Normal,
                scan_scope: ScannerBucketScanScope::default(),
                persisted_usage_baseline: None,
                completed_bucket_baseline: Ok(None),
                observed_usage_candidate: None,
                requires_full_scan: true,
                service_cohort: Some(cohort_epoch_12),
                resolved_scope_observer: None,
                post_walk_hook: None,
                post_walk_gate: None,
                peer_observations: None,
            },
        ),
    )
    .await
    .expect("cycle 3 must finish")
    .expect("cycle 3 must succeed");
    let usage_3 = receiver_3.recv().await.expect("cycle 3 must publish complete usage");
    assert!(receiver_3.recv().await.is_none());
    assert_eq!(result_3.status, ScannerCycleStatus::Complete);
    assert_eq!(usage_3.buckets_usage[BUCKET].objects_count, 8);
    assert_eq!(usage_3.buckets_usage[BUCKET].size, 8 * 16);
    assert!(
        budget_2.progress().0 + budget_3.progress().0 < 8,
        "resumed sweep under leader_epoch + 1 must skip objects scanned before shutdown: cycle2={}, cycle3={}",
        budget_2.progress().0,
        budget_3.progress().0
    );

    clear_dirty_usage_buckets_for_tests();
    drop(disk);
    drop(set);
    drop(store);
    let path = dir.path().to_path_buf();
    dir.close().expect("remove graceful cancel checkpoint fixture");
    assert!(!path.exists());
}

#[tokio::test]
#[serial]
async fn peer_watch_token_rotation_keeps_stable_coverage_plan_and_resumes_cursor() {
    let (dir, store) = setup_local_scanner_store(1, 1).await;
    clear_dirty_usage_buckets_for_tests();
    store
        .make_bucket(BUCKET, &MakeBucketOptions::default())
        .await
        .expect("long bucket");
    for index in 0..6 {
        put(&store, BUCKET, &format!("prefix-{index:02}/object"), 16).await;
    }

    let set = store.pools[0].disk_set[0].clone();
    let cache_name = path_join_buf(&[BUCKET, DATA_USAGE_CACHE_NAME]);
    let cohort_epoch_11 = Arc::new(StdMutex::new(ScannerServiceCohort::default()));
    let (_, _, first) = run(&store, cohort_epoch_11, 1, Some(2)).await;
    assert!(!first.info.snapshot_complete);
    assert!(first.has_scan_position());
    let first_watch = first
        .info
        .scan_usage_watch
        .clone()
        .expect("starting usage watch must be saved in the partial checkpoint");
    let first_plan = first.info.scan_progress.expect("durable starting plan").started_plan;

    // Simulate a peer restart rotating the producer watch session/token while bucket
    // structure and policy remain unchanged.
    store.invalidate_scanner_usage_watches();
    assert!(!first_watch.verify_with_store(store.as_ref()).await);

    let cohort_epoch_12 = Arc::new(StdMutex::new(ScannerServiceCohort::default()));
    let owner_2 = CancellationToken::new();
    let budget_2 = ScannerCycleBudget::new_with_progress_tracking(
        &owner_2,
        ScannerCycleBudgetConfig {
            max_objects: Some(2),
            ..Default::default()
        },
    );
    budget_2.use_production_drain_grace_for_tests();
    let (updates_2, mut receiver_2) = mpsc::channel(1);
    tokio::time::timeout(
        Duration::from_secs(60),
        nsscanner_with_storage_status_scoped(
            store.as_ref(),
            ScannerCycleRequest {
                owner_ctx: owner_2,
                ctx: budget_2.token(),
                budget: Arc::clone(&budget_2),
                updates: updates_2,
                want_cycle: 2,
                leader_epoch: 12,
                scan_mode: HealScanMode::Normal,
                scan_scope: ScannerBucketScanScope::default(),
                persisted_usage_baseline: None,
                completed_bucket_baseline: Ok(None),
                observed_usage_candidate: None,
                requires_full_scan: true,
                service_cohort: Some(Arc::clone(&cohort_epoch_12)),
                resolved_scope_observer: None,
                post_walk_hook: None,
                post_walk_gate: None,
                peer_observations: None,
            },
        ),
    )
    .await
    .expect("cycle 2 must finish")
    .expect("cycle 2 must succeed");
    while receiver_2.recv().await.is_some() {}

    let mut continued = DataUsageCache::default();
    continued.load(set.clone(), &cache_name).await.expect("cycle 2 checkpoint");
    assert!(!continued.info.snapshot_complete);
    assert!(continued.has_scan_position());
    assert_eq!(continued.info.leader_epoch, 12);
    let progress = continued.info.scan_progress.expect("continued plan");
    assert_eq!(progress.started_plan, first_plan);
    assert_eq!(
        progress.requested_plan, first_plan,
        "rotating ephemeral watch_id/coverage_epoch must not mark the resumed sweep mixed_coverage"
    );
    assert_eq!(
        continued.info.scan_usage_watch.as_ref().map(|proof| proof.digest()),
        Some(first_watch.digest()),
        "resumed sweep must retain its original starting usage-watch proof for EOF verification"
    );
    assert!(
        continued.checked_flatten(&format!("{BUCKET}/prefix-02")).is_some(),
        "resumed sweep must advance past prefixes already scanned before watch rotation"
    );

    // Reaching EOF with an invalidated starting watch must record an observation rather than
    // falsely certifying a sweep that bridged a peer restart.
    let owner_3 = CancellationToken::new();
    let budget_3 = ScannerCycleBudget::new_with_progress_tracking(&owner_3, ScannerCycleBudgetConfig::default());
    budget_3.use_production_drain_grace_for_tests();
    let (updates_3, mut receiver_3) = mpsc::channel(1);
    tokio::time::timeout(
        Duration::from_secs(60),
        nsscanner_with_storage_status_scoped(
            store.as_ref(),
            ScannerCycleRequest {
                owner_ctx: owner_3,
                ctx: budget_3.token(),
                budget: Arc::clone(&budget_3),
                updates: updates_3,
                want_cycle: 3,
                leader_epoch: 12,
                scan_mode: HealScanMode::Normal,
                scan_scope: ScannerBucketScanScope::default(),
                persisted_usage_baseline: None,
                completed_bucket_baseline: Ok(None),
                observed_usage_candidate: None,
                requires_full_scan: true,
                service_cohort: Some(Arc::clone(&cohort_epoch_12)),
                resolved_scope_observer: None,
                post_walk_hook: None,
                post_walk_gate: None,
                peer_observations: None,
            },
        ),
    )
    .await
    .expect("cycle 3 must finish")
    .expect("cycle 3 must succeed");
    while receiver_3.recv().await.is_some() {}

    let mut observed = DataUsageCache::default();
    observed.load(set.clone(), &cache_name).await.expect("cycle 3 observation");
    assert!(!observed.info.snapshot_complete);
    assert!(!observed.has_scan_position());
    let observation = observed
        .completed_bucket_observation()
        .expect("resumed EOF after peer restart must retain a completed bucket observation");
    assert_eq!(observation.entry.objects, 6);
    assert_eq!(observation.entry.size, 6 * 16);

    // The next fresh sweep certifies under the new unbroken watch.
    let owner_4 = CancellationToken::new();
    let budget_4 = ScannerCycleBudget::new_with_progress_tracking(&owner_4, ScannerCycleBudgetConfig::default());
    budget_4.use_production_drain_grace_for_tests();
    let (updates_4, mut receiver_4) = mpsc::channel(1);
    let result_4 = tokio::time::timeout(
        Duration::from_secs(60),
        nsscanner_with_storage_status_scoped(
            store.as_ref(),
            ScannerCycleRequest {
                owner_ctx: owner_4,
                ctx: budget_4.token(),
                budget: Arc::clone(&budget_4),
                updates: updates_4,
                want_cycle: 4,
                leader_epoch: 12,
                scan_mode: HealScanMode::Normal,
                scan_scope: ScannerBucketScanScope::default(),
                persisted_usage_baseline: None,
                completed_bucket_baseline: Ok(None),
                observed_usage_candidate: None,
                requires_full_scan: true,
                service_cohort: Some(cohort_epoch_12),
                resolved_scope_observer: None,
                post_walk_hook: None,
                post_walk_gate: None,
                peer_observations: None,
            },
        ),
    )
    .await
    .expect("cycle 4 must finish")
    .expect("cycle 4 must succeed");
    let usage_4 = receiver_4.recv().await.expect("cycle 4 must publish complete usage");
    assert!(receiver_4.recv().await.is_none());
    assert_eq!(result_4.status, ScannerCycleStatus::Complete);
    assert_eq!(usage_4.buckets_usage[BUCKET].objects_count, 6);
    assert_eq!(usage_4.buckets_usage[BUCKET].size, 6 * 16);

    clear_dirty_usage_buckets_for_tests();
    drop(set);
    drop(store);
    let path = dir.path().to_path_buf();
    dir.close().expect("remove watch rotation fixture");
    assert!(!path.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn wide_compacted_directory_resumes_past_odd_and_even_cycles_under_live_writes() {
    // Charge progress and exercise real drain deadlines without sleeping between 10,040 directories.
    fn wide_budget(owner: &CancellationToken) -> Arc<ScannerCycleBudget> {
        let mut budget = ScannerCycleBudget::new_with_progress_tracking(owner, ScannerCycleBudgetConfig::default());
        Arc::get_mut(&mut budget).expect("fresh cycle budget").unpaced_for_tests = true;
        budget.use_production_drain_grace_for_tests();
        budget
    }

    let (dir, store) = setup_local_scanner_store(1, 1).await;
    clear_dirty_usage_buckets_for_tests();

    // Match issue #10677: a bucket with a compacted wide directory (>10,000 child dirs)
    // alongside smaller buckets, receiving live S3 writes during every scanner cycle.
    const WIDE_BUCKET: &str = "loki";
    const WIDE_CHILDREN: usize = 10_040;
    const OBJECT_STRIDE: usize = 100;
    const SLICE_OBJECTS: u64 = 22;

    for small in ["small-a", "small-b", "small-c"] {
        store
            .make_bucket(small, &MakeBucketOptions::default())
            .await
            .expect("small bucket");
        put(&store, small, "item", 16).await;
    }
    store
        .make_bucket(WIDE_BUCKET, &MakeBucketOptions::default())
        .await
        .expect("wide bucket");
    let mut seeded_objects = 0u64;
    for idx in (0..WIDE_CHILDREN).step_by(OBJECT_STRIDE) {
        put(&store, WIDE_BUCKET, &format!("fake/{idx:05}/chunk"), 16).await;
        seeded_objects += 1;
    }
    let disk_root = store.pools[0].disk_set[0].disks.read().await[0]
        .as_ref()
        .expect("local disk")
        .path()
        .to_path_buf();
    let fake_root = disk_root.join(WIDE_BUCKET).join("fake");
    tokio::task::spawn_blocking(move || {
        for idx in 0..WIDE_CHILDREN {
            if idx % OBJECT_STRIDE == 0 {
                continue;
            }
            std::fs::create_dir_all(fake_root.join(format!("{idx:05}"))).expect("seed child dir");
        }
    })
    .await
    .expect("seed wide directory");

    let set = store.pools[0].disk_set[0].clone();
    let cache_name = path_join_buf(&[WIDE_BUCKET, DATA_USAGE_CACHE_NAME]);
    let cohort = Arc::new(StdMutex::new(ScannerServiceCohort::default()));

    let mut starting_plan = None;
    let mut previous_through: Option<String> = None;
    let mut compacted_cycles = 0usize;
    let mut partial_cycles = 0usize;
    let mut live_writes = 0u64;
    let mut reached_eof = false;
    let mut last_cycle = 0u64;

    for cycle in 1..=10 {
        last_cycle = cycle;
        let owner = CancellationToken::new();
        let budget = wide_budget(&owner);

        // Once the cycle has scanned into `loki/fake`, inject a live S3 write into an
        // existing child directory (invalidating the bucket watch without modifying
        // `fake/`'s own directory stamp) and fire a runtime cycle deadline.
        let watcher_budget = Arc::clone(&budget);
        let watcher_store = Arc::clone(&store);
        let watcher = tokio::spawn(async move {
            let mut wrote = false;
            loop {
                if watcher_budget.token().is_cancelled() {
                    return wrote;
                }
                let scanned = watcher_budget.progress().0;
                if !wrote && scanned >= 6 {
                    put(&watcher_store, WIDE_BUCKET, &format!("fake/09900/live-chunk-{cycle}"), 16).await;
                    wrote = true;
                }
                if scanned >= SLICE_OBJECTS {
                    watcher_budget.cancel_for_runtime();
                    return wrote;
                }
                tokio::time::sleep(Duration::from_micros(200)).await;
            }
        });

        let (updates, mut receiver) = mpsc::channel(1);
        let cycle_result = tokio::time::timeout(
            Duration::from_secs(60),
            nsscanner_with_storage_status_scoped(
                store.as_ref(),
                ScannerCycleRequest {
                    owner_ctx: owner,
                    ctx: budget.token(),
                    budget: Arc::clone(&budget),
                    updates,
                    want_cycle: cycle,
                    leader_epoch: 21,
                    scan_mode: HealScanMode::Normal,
                    scan_scope: ScannerBucketScanScope::default(),
                    persisted_usage_baseline: None,
                    completed_bucket_baseline: Ok(None),
                    observed_usage_candidate: None,
                    requires_full_scan: true,
                    service_cohort: Some(Arc::clone(&cohort)),
                    resolved_scope_observer: None,
                    post_walk_hook: None,
                    post_walk_gate: None,
                    peer_observations: None,
                },
            ),
        )
        .await
        .expect("bounded wide cycle")
        .expect("scanner cycle");
        while receiver.recv().await.is_some() {}
        budget.token().cancel();
        let cycle_wrote = watcher.await.expect("watcher task");
        if cycle_wrote {
            live_writes += 1;
        }

        let mut cache = DataUsageCache::default();
        cache.load(set.clone(), &cache_name).await.expect("wide bucket cache");

        if !cache.has_scan_position() {
            assert!(
                !cache.info.snapshot_complete,
                "a sweep that experienced live writes must record an observation, never falsely certify"
            );
            let observation = cache.completed_bucket_observation().unwrap_or_else(|| {
                panic!(
                    "completed mixed sweep must record a bucket observation: cycle={cycle}, status={:?}, reason={:?}, \
                     budget_progress={:?}, cycle_wrote={cycle_wrote}, next_cycle={}, partial_cycles={partial_cycles}, \
                     progress={:?}, failed_objects={}, size_reconciliation={}, observations={:?}, flattened={:?}",
                    cycle_result.status,
                    budget.reason(),
                    budget.progress(),
                    cache.info.next_cycle,
                    cache.info.scan_progress,
                    cache.info.failed_objects.len(),
                    cache.info.size_reconciliation.len(),
                    cache.info.scan_bucket_observations.keys().collect::<Vec<_>>(),
                    cache
                        .checked_flatten_complete_scope(WIDE_BUCKET)
                        .map(|e| (e.objects, e.failed_objects)),
                )
            });
            assert!(
                observation.entry.objects >= usize::try_from(seeded_objects).expect("seeded"),
                "observed count {} must include all {seeded_objects} seeded objects",
                observation.entry.objects
            );
            reached_eof = true;
            break;
        }

        partial_cycles += 1;
        let progress = cache.info.scan_progress.expect("in-progress sweep plan");
        let first_plan = *starting_plan.get_or_insert(progress.started_plan);
        assert_eq!(progress.started_plan, first_plan, "cycle {cycle} lost its started_plan");
        if cycle >= 2 {
            assert_ne!(
                progress.requested_plan, first_plan,
                "cycle {cycle} (odd/even) must stay mixed once live writes invalidated the starting watch"
            );
        }

        if let Some(fake_cp) = cache
            .info
            .scan_directory_work
            .iter()
            .find(|cp| cp.parent() == format!("{WIDE_BUCKET}/fake"))
        {
            compacted_cycles += 1;
            let cp_json = serde_json::to_value(fake_cp).expect("serialize checkpoint");
            let through = cp_json["aggregate"]["through"]
                .as_str()
                .expect("compacted aggregate.through")
                .to_owned();
            if let Some(prev) = &previous_through {
                assert!(through > *prev, "cycle {cycle} must resume monotonically past {prev}, got {through}");
            }
            previous_through = Some(through);
        } else {
            assert_eq!(
                cycle, 1,
                "cycle {cycle} must retain the compacted {WIDE_BUCKET}/fake directory checkpoint"
            );
            assert!(
                cache.validated_scan_frontier().is_some(),
                "cycle 1 must persist a validated frontier before compacted directory checkpoints begin"
            );
        }
    }

    assert!(reached_eof, "wide directory sweep must reach EOF instead of oscillating every 2 cycles");
    assert!(
        compacted_cycles >= 3,
        "regression test must advance the compacted fake/ checkpoint across >= 3 odd/even cycles, got {compacted_cycles}"
    );
    assert!(
        partial_cycles >= 4,
        "regression test must exercise >= 4 partial cycles (odd + even transitions), got {partial_cycles}"
    );
    assert!(live_writes >= 4, "live writes must occur during cycles, got {live_writes}");

    // Now stop live writes and run one quiet cycle: it must certify the exact object count.
    let quiet_owner = CancellationToken::new();
    let quiet_budget = wide_budget(&quiet_owner);
    let (updates, mut receiver) = mpsc::channel(1);
    let quiet_result = tokio::time::timeout(
        Duration::from_secs(60),
        nsscanner_with_storage_status_scoped(
            store.as_ref(),
            ScannerCycleRequest {
                owner_ctx: quiet_owner,
                ctx: quiet_budget.token(),
                budget: quiet_budget,
                updates,
                want_cycle: last_cycle + 1,
                leader_epoch: 21,
                scan_mode: HealScanMode::Normal,
                scan_scope: ScannerBucketScanScope::default(),
                persisted_usage_baseline: None,
                completed_bucket_baseline: Ok(None),
                observed_usage_candidate: None,
                requires_full_scan: true,
                service_cohort: Some(cohort),
                resolved_scope_observer: None,
                post_walk_hook: None,
                post_walk_gate: None,
                peer_observations: None,
            },
        ),
    )
    .await
    .expect("quiet cycle")
    .expect("quiet scanner cycle");
    let usage = receiver.recv().await.expect("quiet cycle must publish certified usage");
    assert!(receiver.recv().await.is_none());
    assert_eq!(quiet_result.status, ScannerCycleStatus::Complete);
    assert_eq!(usage.buckets_usage[WIDE_BUCKET].objects_count, seeded_objects + live_writes);

    clear_dirty_usage_buckets_for_tests();
    drop(set);
    drop(store);
    let path = dir.path().to_path_buf();
    dir.close().expect("remove wide directory fixture");
    assert!(!path.exists());
}
