// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;

const CYCLE: u64 = 31;
const EPOCH: u64 = 7;
const RETIRED: &str = "retirement-generation";
const LIVE: &str = "retirement-survivor";

async fn close_fixture(directory: tempfile::TempDir, store: Arc<ECStore>) {
    store.background_cancel_token().expect("fixture shutdown token").cancel();
    tokio::time::timeout(Duration::from_secs(30), async {
        for pool in &store.pools {
            pool.stop_endpoint_monitor_for_test().await;
        }
    })
    .await
    .expect("endpoint monitors must stop before removing fixture disks");
    wait_for_namespace_commit_tails(&store).await;
    drop(store);
    let path = directory.path().to_path_buf();
    directory.close().expect("remove source retirement fixture");
    assert!(!path.exists());
}

async fn run_turn(
    set: &Arc<SetDisks>,
    buckets: &[BucketInfo],
    continuation: Option<ScannerSourceTurnContinuation>,
    failures: ScannerBucketFailureState,
) -> Result<Option<DataUsageCache>> {
    let owner = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(&owner, ScannerCycleBudgetConfig::default());
    budget.use_production_drain_grace_for_tests();
    let epoch = scanner_publication_epoch(set.clone())
        .await
        .expect("fixture publication epoch");
    let tier_generation = crate::runtime_tier_registry_for_cycle(CYCLE, EPOCH).await.generation;
    let (updates, mut receiver) = mpsc::channel(2);
    set.clone()
        .nsscanner_cache_turn(
            budget.token(),
            budget,
            ScannerSourceTurnRequest {
                scan_plan: ScannerBucketScanPlan {
                    owner_ctx: owner,
                    usage_watch_store: None,
                    service_cohort: None,
                    buckets: buckets.to_vec(),
                    all_buckets: Arc::new(buckets.to_vec()),
                    scope: ScannerBucketScanScope::default(),
                    digest: DataUsageScanPlanDigest([31; 32]),
                    bucket_coverage_digest: DataUsageScanPlanDigest([32; 32]),
                    checkpoint_coverage_digest: DataUsageScanPlanDigest([33; 32]),
                    checkpoint_maintenance_coverage_digest: None,
                    checkpoint_coverage_tracks_all_producers: false,
                    local_activity_dirty_usage_generation: None,
                    completed_checkpoint_cycle_floor: None,
                    requires_full_scan: true,
                    execution_digest: DataUsageScanPlanDigest([34; 32]),
                    leader_epoch: EPOCH,
                    tier_registry_generation: tier_generation,
                    publication_epoch: Some(epoch),
                    dirty_usage_buckets: Arc::new(HashMap::new()),
                    bucket_failures: failures,
                    bucket_completions: None,
                    pending_maintenance_work: Arc::new(AtomicBool::new(false)),
                    cache_cycle_floor: Arc::new(AtomicU64::new(CYCLE)),
                    cold_zero_walk_reuse_observed: Arc::new(AtomicBool::new(false)),
                    segment_invalidation_proof: None,
                },
                continuation,
            },
            updates,
            CYCLE,
            HealScanMode::Normal,
        )
        .await?;
    let cache = receiver.recv().await;
    assert!(receiver.recv().await.is_none(), "one source turn emits at most one cache");
    Ok(cache)
}

async fn completed_source(store: &Arc<ECStore>) -> (Vec<BucketInfo>, DataUsageCache) {
    for bucket in [RETIRED, LIVE] {
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create source bucket");
    }
    store
        .put_object(
            LIVE,
            "surviving-object",
            &mut ScannerPutObjReader::from_vec(vec![7; 13]),
            &ScannerObjectOptions::default(),
        )
        .await
        .expect("persist unrelated source data");
    wait_for_namespace_commit_tails(store).await;
    let buckets = vec![bucket_info(RETIRED), bucket_info(LIVE)];
    let cache = run_turn(&store.pools[0].disk_set[0], &buckets, None, ScannerBucketFailureState::default())
        .await
        .expect("first real source turn")
        .expect("complete source snapshot");
    assert!(cache.info.snapshot_complete, "the continuation starts from actual completed worker roots");
    assert_eq!(cache.find(LIVE).expect("live bucket root").size, 13);
    (buckets, cache)
}

fn continuation(cache: DataUsageCache) -> ScannerSourceTurnContinuation {
    let completed_buckets = cache
        .find(DATA_USAGE_ROOT)
        .expect("actual source root")
        .children
        .iter()
        .cloned()
        .collect();
    ScannerSourceTurnContinuation {
        cache,
        completed_buckets,
    }
}

async fn assert_retired_source_turn_discards_only_deleted_generation_and_retains_pending_work() {
    let (directory, store) = setup_local_scanner_store(1, 4).await;
    let (buckets, before) = completed_source(&store).await;
    let set = &store.pools[0].disk_set[0];
    let identity = before.info.scan_bucket_incarnations[RETIRED];
    assert!(
        !set.is_bucket_generation_retired(RETIRED, identity)
            .await
            .expect("live generation proof")
    );
    store
        .delete_bucket(RETIRED, &DeleteBucketOptions::default())
        .await
        .expect("delete empty generation");
    wait_for_namespace_commit_tails(&store).await;
    assert!(
        set.is_bucket_generation_retired(RETIRED, identity)
            .await
            .expect("durable retirement proof")
    );
    let failures = ScannerBucketFailureState::default();
    let after = run_turn(set, &buckets, Some(continuation(before)), failures.clone())
        .await
        .expect("retirement must not fail the unrelated source turn")
        .expect("pending source snapshot");
    assert!(!after.info.snapshot_complete, "an old plan cannot certify a deleted name as empty");
    assert!(after.find(RETIRED).is_none(), "retired values must leave the cache");
    assert!(!after.info.scan_bucket_incarnations.contains_key(RETIRED));
    assert_eq!(
        (
            after.find(LIVE).expect("surviving bucket").objects,
            after.find(LIVE).expect("surviving bucket").size
        ),
        (1, 13)
    );
    assert!(failures.hard.lock().await.is_empty(), "confirmed retirement is not a worker failure");
    assert!(
        failures.partial.lock().await.contains(RETIRED),
        "responsibility remains until namespace replanning"
    );
    close_fixture(directory, store).await;
}

async fn assert_recreated_source_turn_rescans_successor_without_old_value_or_identity() {
    let (directory, store) = setup_local_scanner_store(1, 4).await;
    let (buckets, before) = completed_source(&store).await;
    let old_identity = before.info.scan_bucket_incarnations[RETIRED];
    store
        .delete_bucket(RETIRED, &DeleteBucketOptions::default())
        .await
        .expect("retire predecessor");
    store
        .make_bucket(RETIRED, &MakeBucketOptions::default())
        .await
        .expect("create successor");
    for (key, size) in [("new-first", 11), ("new-second", 17)] {
        store
            .put_object(
                RETIRED,
                key,
                &mut ScannerPutObjReader::from_vec(vec![8; size]),
                &ScannerObjectOptions::default(),
            )
            .await
            .expect("successor object");
    }
    wait_for_namespace_commit_tails(&store).await;
    let set = &store.pools[0].disk_set[0];
    let new_identity = set
        .bucket_incarnation_id_from_disk(RETIRED)
        .await
        .expect("successor identity");
    assert_ne!(old_identity, new_identity);
    let after = run_turn(set, &buckets, Some(continuation(before)), ScannerBucketFailureState::default())
        .await
        .expect("successor must be independently rescanned")
        .expect("successor snapshot");
    assert!(after.info.snapshot_complete);
    let successor = after.find(RETIRED).expect("new bucket value");
    assert_eq!((successor.objects, successor.size), (2, 28));
    assert_eq!(after.info.scan_bucket_incarnations[RETIRED], new_identity);
    assert_eq!(after.find(LIVE).expect("unrelated bucket").size, 13);
    close_fixture(directory, store).await;
}

async fn assert_missing_retirement_proof_and_foreign_source_fences_cannot_clear_completion() {
    let (directory, store) = setup_local_scanner_store(1, 4).await;
    let (buckets, before) = completed_source(&store).await;
    let set = &store.pools[0].disk_set[0];
    assert!(!scanner_bucket_generation_is_retired(set, RETIRED, None).await);
    assert!(!scanner_bucket_generation_is_retired(set, RETIRED, Some(Uuid::nil())).await);
    for field in ["bucket", "source", "cycle", "epoch", "plan", "tier"] {
        let mut old = before.clone();
        match field {
            "bucket" => {
                old.info.scan_bucket_incarnations.insert(RETIRED.to_string(), Uuid::new_v4());
            }
            "source" => old.info.source = Some(DataUsageCacheSource::new(9, 9)),
            "cycle" => old.info.next_cycle += 1,
            "epoch" => old.info.leader_epoch += 1,
            "plan" => old.info.scan_plan_digest = Some(DataUsageScanPlanDigest([99; 32])),
            "tier" => old.info.tier_registry_generation = Some(u64::MAX),
            _ => unreachable!("enumerated source fence"),
        }
        let error = run_turn(set, &buckets, Some(continuation(old)), ScannerBucketFailureState::default())
            .await
            .expect_err("unconfirmed identity changes cannot retire completed work");
        assert!(error.to_string().contains("identity"), "{field}: {error}");
    }
    close_fixture(directory, store).await;
}

async fn assert_missing_directories_and_unreadable_retirement_proof_remain_unconfirmed() {
    let (directory, store) = setup_local_scanner_store(1, 4).await;
    let (buckets, before) = completed_source(&store).await;
    let set = &store.pools[0].disk_set[0];
    let identity = before.info.scan_bucket_incarnations[RETIRED];
    // A single lost volume is recoverable and cannot prove bucket deletion.
    tokio::fs::remove_dir_all(directory.path().join("pool0-disk0").join(RETIRED))
        .await
        .expect("remove only this fixture's empty volume");
    assert!(!scanner_bucket_generation_is_retired(set, RETIRED, Some(identity)).await);
    store
        .delete_bucket(RETIRED, &DeleteBucketOptions::default())
        .await
        .expect("retire empty generation");
    save_config(
        store.clone(),
        &format!("bucket-retirements/{RETIRED}/{identity}.json"),
        b"invalid-retirement-record".to_vec(),
    )
    .await
    .expect("write malformed task-owned proof");
    assert!(set.is_bucket_generation_retired(RETIRED, identity).await.is_err());
    assert!(!scanner_bucket_generation_is_retired(set, RETIRED, Some(identity)).await);
    let error = run_turn(set, &buckets, Some(continuation(before)), ScannerBucketFailureState::default())
        .await
        .expect_err("an unreadable retirement must preserve failed completion validation");
    assert!(error.to_string().contains("identity"));
    close_fixture(directory, store).await;
}

#[tokio::test]
#[serial]
async fn retired_source_turn_discards_only_deleted_generation_and_retains_pending_work() {
    assert_retired_source_turn_discards_only_deleted_generation_and_retains_pending_work().await;
}

#[tokio::test]
#[serial]
async fn recreated_source_turn_rescans_successor_without_old_value_or_identity() {
    assert_recreated_source_turn_rescans_successor_without_old_value_or_identity().await;
}

#[tokio::test]
#[serial]
async fn missing_retirement_proof_and_foreign_source_fences_cannot_clear_completion() {
    assert_missing_retirement_proof_and_foreign_source_fences_cannot_clear_completion().await;
}

#[tokio::test]
#[serial]
async fn missing_directories_and_unreadable_retirement_proof_remain_unconfirmed() {
    assert_missing_directories_and_unreadable_retirement_proof_remain_unconfirmed().await;
}

#[tokio::test]
#[serial]
async fn intermediate_source_turn_continuation_skips_carried_set_snapshot_publish() {
    let (directory, store) = setup_local_scanner_store(1, 4).await;
    clear_dirty_usage_buckets_for_tests();
    let short_bucket = "turn-short";
    let long_bucket = "turn-long";
    for bucket in [short_bucket, long_bucket] {
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create fixture bucket");
    }
    store
        .put_object(
            short_bucket,
            "p0/object",
            &mut ScannerPutObjReader::from_vec(vec![7; 11]),
            &ScannerObjectOptions::default(),
        )
        .await
        .expect("short bucket object");
    for index in 0..6 {
        store
            .put_object(
                long_bucket,
                &format!("p{index:02}/object"),
                &mut ScannerPutObjReader::from_vec(vec![7; 16]),
                &ScannerObjectOptions::default(),
            )
            .await
            .expect("long bucket object");
    }
    wait_for_namespace_commit_tails(&store).await;

    let set = store.pools[0].disk_set[0].clone();
    let buckets = vec![bucket_info(short_bucket), bucket_info(long_bucket)];
    let first = run_turn(&set, &buckets, None, ScannerBucketFailureState::default())
        .await
        .expect("cycle 1 source turn")
        .expect("cycle 1 certified set snapshot");
    assert!(first.info.snapshot_complete);
    assert_eq!(first.info.next_cycle, CYCLE);

    let owner = CancellationToken::new();
    let parent_budget = ScannerCycleBudget::new_with_progress_tracking(
        &owner,
        ScannerCycleBudgetConfig {
            bucket_quantum: Some(crate::scanner_budget::ScannerBucketQuantum {
                max_objects: Some(2),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    parent_budget.use_production_drain_grace_for_tests();
    let epoch = scanner_publication_epoch(set.clone())
        .await
        .expect("fixture publication epoch");
    let next_cycle = CYCLE + 1;
    let tier_generation = crate::runtime_tier_registry_for_cycle(next_cycle, EPOCH).await.generation;
    let failures = ScannerBucketFailureState::default();
    let dirty_buckets = Arc::new(HashMap::from([(long_bucket.to_string(), 1_u64)]));

    let (source_budget, source_token) = parent_budget.for_source(&owner);
    let (updates, mut receiver) = mpsc::channel(2);
    let receipt = set
        .clone()
        .nsscanner_cache_turn(
            source_token,
            source_budget,
            ScannerSourceTurnRequest {
                scan_plan: ScannerBucketScanPlan {
                    owner_ctx: owner.clone(),
                    usage_watch_store: None,
                    service_cohort: None,
                    buckets: buckets.clone(),
                    all_buckets: Arc::new(buckets.clone()),
                    scope: ScannerBucketScanScope::default(),
                    digest: DataUsageScanPlanDigest([31; 32]),
                    bucket_coverage_digest: DataUsageScanPlanDigest([32; 32]),
                    checkpoint_coverage_digest: DataUsageScanPlanDigest([33; 32]),
                    checkpoint_maintenance_coverage_digest: None,
                    checkpoint_coverage_tracks_all_producers: false,
                    local_activity_dirty_usage_generation: None,
                    completed_checkpoint_cycle_floor: None,
                    requires_full_scan: true,
                    execution_digest: DataUsageScanPlanDigest([34; 32]),
                    leader_epoch: EPOCH,
                    tier_registry_generation: tier_generation,
                    publication_epoch: Some(epoch),
                    dirty_usage_buckets: Arc::clone(&dirty_buckets),
                    bucket_failures: failures.clone(),
                    bucket_completions: None,
                    pending_maintenance_work: Arc::new(AtomicBool::new(false)),
                    cache_cycle_floor: Arc::new(AtomicU64::new(next_cycle)),
                    cold_zero_walk_reuse_observed: Arc::new(AtomicBool::new(false)),
                    segment_invalidation_proof: None,
                },
                continuation: None,
            },
            updates,
            next_cycle,
            HealScanMode::Normal,
        )
        .await
        .expect("intermediate source turn must succeed");

    let mut continuation = receipt
        .continuation
        .expect("quantum-limited turn with remaining buckets must yield a continuation");
    assert!(
        receiver.try_recv().is_err(),
        "intermediate continuation turn must not publish a set snapshot"
    );
    assert!(
        failures.partial_carried.lock().await.is_empty(),
        "intermediate continuation turn must not carry partial bucket values"
    );
    assert!(
        continuation.cache.info.scan_bucket_service.is_some(),
        "intermediate continuation must carry the settled service ledger in memory"
    );
    let mut persisted_between_turns = DataUsageCache::default();
    persisted_between_turns
        .load(set.clone(), DATA_USAGE_CACHE_NAME)
        .await
        .expect("load set cache after intermediate turn");
    assert_eq!(
        persisted_between_turns.info.next_cycle, CYCLE,
        "intermediate continuation turn must not overwrite the on-disk set cache"
    );

    let mut final_cache = None;
    for _ in 0..8 {
        let (source_budget, source_token) = parent_budget.for_source(&owner);
        let (updates, mut receiver) = mpsc::channel(2);
        let receipt = set
            .clone()
            .nsscanner_cache_turn(
                source_token,
                source_budget,
                ScannerSourceTurnRequest {
                    scan_plan: ScannerBucketScanPlan {
                        owner_ctx: owner.clone(),
                        usage_watch_store: None,
                        service_cohort: None,
                        buckets: buckets.clone(),
                        all_buckets: Arc::new(buckets.clone()),
                        scope: ScannerBucketScanScope::default(),
                        digest: DataUsageScanPlanDigest([31; 32]),
                        bucket_coverage_digest: DataUsageScanPlanDigest([32; 32]),
                        checkpoint_coverage_digest: DataUsageScanPlanDigest([33; 32]),
                        checkpoint_maintenance_coverage_digest: None,
                        checkpoint_coverage_tracks_all_producers: false,
                        local_activity_dirty_usage_generation: None,
                        completed_checkpoint_cycle_floor: None,
                        requires_full_scan: true,
                        execution_digest: DataUsageScanPlanDigest([34; 32]),
                        leader_epoch: EPOCH,
                        tier_registry_generation: tier_generation,
                        publication_epoch: Some(epoch),
                        dirty_usage_buckets: Arc::clone(&dirty_buckets),
                        bucket_failures: failures.clone(),
                        bucket_completions: None,
                        pending_maintenance_work: Arc::new(AtomicBool::new(false)),
                        cache_cycle_floor: Arc::new(AtomicU64::new(next_cycle)),
                        cold_zero_walk_reuse_observed: Arc::new(AtomicBool::new(false)),
                        segment_invalidation_proof: None,
                    },
                    continuation: Some(continuation),
                },
                updates,
                next_cycle,
                HealScanMode::Normal,
            )
            .await
            .expect("continued source turn must succeed");
        match receipt.continuation {
            Some(next) => {
                assert!(receiver.try_recv().is_err());
                continuation = next;
            }
            None => {
                final_cache = receiver.recv().await;
                assert!(receiver.recv().await.is_none());
                break;
            }
        }
    }

    let final_cache = final_cache.expect("final turn must publish the completed set snapshot");
    assert!(final_cache.info.snapshot_complete);
    assert_eq!(final_cache.info.next_cycle, next_cycle);
    assert_eq!(final_cache.find(short_bucket).expect("short bucket").objects, 1);
    assert_eq!(final_cache.find(long_bucket).expect("long bucket").objects, 6);
    assert!(failures.partial_carried.lock().await.is_empty());

    let mut persisted_final = DataUsageCache::default();
    persisted_final
        .load(set, DATA_USAGE_CACHE_NAME)
        .await
        .expect("load final set cache");
    assert!(persisted_final.info.snapshot_complete);
    assert_eq!(persisted_final.info.next_cycle, next_cycle);

    clear_dirty_usage_buckets_for_tests();
    close_fixture(directory, store).await;
}

pub(crate) async fn assert_source_turn_retirement_contract() -> serde_json::Value {
    assert_retired_source_turn_discards_only_deleted_generation_and_retains_pending_work().await;
    assert_recreated_source_turn_rescans_successor_without_old_value_or_identity().await;
    assert_missing_retirement_proof_and_foreign_source_fences_cannot_clear_completion().await;
    assert_missing_directories_and_unreadable_retirement_proof_remain_unconfirmed().await;
    clear_dirty_usage_buckets_for_tests();
    serde_json::json!({
        "completed_source_turn_retired_generation_removed": true,
        "unrelated_source_value_retained": true,
        "deleted_name_responsibility_retained_until_replanning": true,
        "successor_independently_scanned": {"objects": 2, "bytes": 28},
        "missing_directories_and_unreadable_retirement_fail_closed": true,
        "source_cycle_epoch_plan_tier_fences_preserved": true,
        "fixtures_removed": true,
    })
}

#[tokio::test]
#[serial]
async fn bucket_deleted_between_walk_and_save_does_not_leave_the_source_incomplete() {
    let (directory, store) = setup_local_scanner_store(1, 4).await;
    for bucket in [RETIRED, LIVE] {
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create source bucket");
    }
    wait_for_namespace_commit_tails(&store).await;
    let buckets = vec![bucket_info(RETIRED), bucket_info(LIVE)];
    let failures = ScannerBucketFailureState::default();
    super::bucket_deletion_fence::delete_before_fence(&store, RETIRED);

    let after = run_turn(&store.pools[0].disk_set[0], &buckets, None, failures.clone())
        .await
        .expect("a deletion must not fail the source turn")
        .expect("source snapshot");

    assert!(super::bucket_deletion_fence::deletion_happened(), "the save must reach its fence");
    assert!(
        after.info.snapshot_complete,
        "both walks finished; the deletion supersedes the cycle by itself"
    );
    assert!(failures.hard.lock().await.is_empty(), "a rejected save is not a worker failure");
    assert!(failures.partial.lock().await.is_empty(), "a finished walk owes no other sweep");
    wait_for_namespace_commit_tails(&store).await;
    for drive in 0..4 {
        let prefix = directory
            .path()
            .join(format!("pool0-disk{drive}"))
            .join(RUSTFS_META_BUCKET)
            .join(BUCKET_META_PREFIX)
            .join(RETIRED);
        assert!(!prefix.exists(), "the rejected save must leave nothing in {}", prefix.display());
    }
    close_fixture(directory, store).await;
}
