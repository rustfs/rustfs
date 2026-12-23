// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A bucket sweep interrupted by the cycle budget resumes from its checkpoint
//! in a later cycle even after an event that changes the reuse identity but
//! not the namespace. The event here is a maintenance publication; a
//! coordinator restart is the same case for the coverage identity, but a
//! process cannot change its own instance id in a test. The other buckets
//! are walked again; the sweep in progress is not restarted as mixed
//! coverage (rustfs/rustfs#8494).

use super::*;

const HOT_OBJECTS: [&str; 6] = ["p0/a", "p1/b", "p2/c", "p3/d", "p4/e", "p5/f"];
const LEADER_EPOCH: u64 = 11;

#[test]
fn completed_checkpoint_reuse_requires_unpublished_unchanged_coverage() {
    let source = DataUsageCacheSource::new(0, 0);
    let plan = DataUsageScanPlanDigest([1; 32]);
    let coverage = DataUsageScanPlanDigest([2; 32]);
    let identity = crate::DataUsageScanIdentity {
        version: 1,
        bucket_incarnation: Uuid::new_v4(),
        set_layout: DataUsageScanPlanDigest([3; 32]),
        publication_epoch: 1,
        tier_registry_generation: 2,
        scan_mode: HealScanMode::Normal,
    };
    let mut saved = DataUsageCache {
        info: DataUsageCacheInfo {
            name: "completed".to_string(),
            next_cycle: 8,
            leader_epoch: 11,
            last_update: Some(SystemTime::now()),
            source: Some(source),
            snapshot_complete: true,
            scan_plan_digest: Some(plan),
            scan_coverage_digest: Some(coverage),
            scan_identity: Some(identity),
            tier_registry_generation: Some(2),
            cache_key_format: DATA_USAGE_CACHE_KEY_FORMAT,
            ..Default::default()
        },
        ..Default::default()
    };
    saved.replace(
        "completed",
        "",
        DataUsageEntry {
            objects: 3,
            size: 48,
            ..Default::default()
        },
    );
    for case in [
        "unpublished",
        "same_cycle_handoff",
        "bootstrap_cycle_zero",
        "published_cycle_zero",
        "published",
        "missing_floor",
        "restart",
        "mutation",
        "legacy",
        "newer_cycle",
        "newer_leader",
        "same_leader",
        "tier",
        "incarnation",
        "source",
        "deep",
        "corrupt",
        "partial",
    ] {
        let mut cache = saved.clone();
        let mut options = DataUsageCacheReuseOptions {
            require_source: true,
            tier_registry_generation: Some(2),
            checkpoint_identity: Some(identity),
            checkpoint_plan_digest: Some(coverage),
            completed_checkpoint_cycle_floor: Some(ScannerPublicationFloor::Published(7)),
            has_active_lifecycle: false,
        };
        match case {
            "published" => options.completed_checkpoint_cycle_floor = Some(ScannerPublicationFloor::Published(8)),
            "missing_floor" => options.completed_checkpoint_cycle_floor = None,
            "restart" => cache.info.scan_plan_digest = Some(DataUsageScanPlanDigest([4; 32])),
            "mutation" => cache.info.scan_coverage_digest = Some(DataUsageScanPlanDigest([4; 32])),
            "legacy" => cache.info.scan_coverage_digest = None,
            "bootstrap_cycle_zero" | "published_cycle_zero" => {
                cache.info.next_cycle = 0;
                options.completed_checkpoint_cycle_floor = Some(if case == "bootstrap_cycle_zero" {
                    ScannerPublicationFloor::Bootstrap
                } else {
                    ScannerPublicationFloor::Published(0)
                });
            }
            "same_cycle_handoff" => cache.info.next_cycle = 9,
            "newer_cycle" => cache.info.next_cycle = 10,
            "newer_leader" => cache.info.leader_epoch = 13,
            "same_leader" => cache.info.leader_epoch = 12,
            "tier" => options.tier_registry_generation = Some(3),
            "incarnation" => options.checkpoint_identity.as_mut().expect("identity").bucket_incarnation = Uuid::new_v4(),
            "source" => cache.info.source = Some(DataUsageCacheSource::new(1, 0)),
            "deep" => options.checkpoint_identity.as_mut().expect("identity").scan_mode = HealScanMode::Deep,
            "corrupt" => cache.cache.clear(),
            "partial" => cache.info.scan_resume_after = Some("completed/a".to_string()),
            "unpublished" => {}
            _ => unreachable!("all fixture cases are handled"),
        }
        let saved_cycle = cache.info.next_cycle;
        let next_cycle = if saved_cycle == 0 { 0 } else { 9 };
        let state = current_cache_root_or_prepare_with_generation(&mut cache, "completed", source, next_cycle, 12, plan, options);
        let adopt = matches!(case, "unpublished" | "same_cycle_handoff" | "bootstrap_cycle_zero");
        assert_eq!(matches!(state, DataUsageCacheScanState::Current(_)), adopt, "{case}");
        if adopt {
            assert_eq!(
                cache.info.next_cycle, saved_cycle,
                "adoption must not extend the saved receipt's lifetime"
            );
            let DataUsageCacheScanState::Current(root) = state else { unreachable!() };
            assert_eq!(root.entry.objects, 3);
        }
    }
}

#[test]
fn completed_checkpoint_floor_requires_an_authoritative_baseline() {
    let source = DataUsageCacheSource::new(0, 0);
    let sources = HashSet::from([source]);
    let baseline: serde_json::Value =
        serde_json::from_slice(&complete_usage_baseline(source, DataUsageScanPlanDigest([1; 32]), 7, 11))
            .expect("complete baseline");
    for case in [
        "complete",
        "bootstrap",
        "observational",
        "partial",
        "incomplete",
        "legacy",
        "no_cycle",
    ] {
        let mut value = baseline.clone();
        match case {
            "bootstrap" => {
                value = serde_json::to_value(crate::scanner::scanner_usage_bootstrap_marker(SystemTime::now(), Some(11)))
                    .expect("bootstrap marker");
            }
            "observational" => value["usage_snapshot_observational"] = true.into(),
            "partial" => value["usage_snapshot_partial"] = true.into(),
            "incomplete" => value["usage_snapshot_complete"] = false.into(),
            "legacy" => value["scanner_epoch"] = serde_json::Value::Null,
            "no_cycle" => value["scanner_cycle"] = serde_json::Value::Null,
            "complete" => {}
            _ => unreachable!("all fixture cases are handled"),
        }
        let bytes = serde_json::to_vec(&value).expect("baseline fixture");
        assert_eq!(
            completed_checkpoint_cycle_floor(Some(&bytes), &sources, 9, 12),
            match case {
                "complete" => Some(ScannerPublicationFloor::Published(7)),
                "bootstrap" => Some(ScannerPublicationFloor::Bootstrap),
                _ => None,
            },
            "{case}"
        );
    }
    assert_eq!(completed_checkpoint_cycle_floor(None, &sources, 9, 12), None);
    assert_eq!(completed_checkpoint_cycle_floor(Some(b"invalid"), &sources, 9, 12), None);
}

#[test]
fn completed_checkpoint_floor_accepts_leader_fenced_and_expanded_baselines() {
    let pool0 = DataUsageCacheSource::new(0, 0);
    let pool1 = DataUsageCacheSource::new(1, 0);
    let single_pool = HashSet::from([pool0]);
    let expanded_pools = HashSet::from([pool0, pool1]);
    let foreign_pool = HashSet::from([pool1]);

    // Leader handoff fencing (`leadership.rs`) advances `usage.scanner_epoch`
    // while leaving each `usage_snapshot_set_states[i].scanner_epoch` at the
    // original publication epoch (11 <= 25 <= 30).
    let mut fenced: DataUsageInfo =
        serde_json::from_slice(&complete_usage_baseline(pool0, DataUsageScanPlanDigest([1; 32]), 7, 11))
            .expect("complete baseline");
    fenced.scanner_epoch = Some(25);
    let fenced_bytes = serde_json::to_vec(&fenced).expect("fenced baseline");
    assert_eq!(
        completed_checkpoint_cycle_floor(Some(&fenced_bytes), &single_pool, 9, 30),
        Some(ScannerPublicationFloor::Published(7)),
        "leader-fenced authoritative baseline must remain a valid cycle floor"
    );
    assert_eq!(
        completed_checkpoint_cycle_floor(Some(&fenced_bytes), &expanded_pools, 9, 30),
        Some(ScannerPublicationFloor::Published(7)),
        "hot-expanded topology must preserve the pre-expansion authoritative cycle floor"
    );
    assert_eq!(
        completed_checkpoint_cycle_floor(Some(&fenced_bytes), &single_pool, 9, 24),
        None,
        "fenced epoch ahead of the active leader must still fail closed"
    );
    assert_eq!(
        completed_checkpoint_cycle_floor(Some(&fenced_bytes), &foreign_pool, 9, 30),
        None,
        "baseline referencing a source outside the current topology must fail closed"
    );

    // Torn set state with set_epoch > fenced_epoch must fail closed.
    let mut torn_epoch = fenced.clone();
    torn_epoch.usage_snapshot_set_states[0].scanner_epoch = Some(26);
    let torn_bytes = serde_json::to_vec(&torn_epoch).expect("torn epoch baseline");
    assert_eq!(
        completed_checkpoint_cycle_floor(Some(&torn_bytes), &single_pool, 9, 30),
        None,
        "set epoch ahead of fenced baseline epoch must fail closed"
    );

    // Mixed set epochs across pools must fail closed.
    let mut mixed_sets = fenced;
    let mut second_state = mixed_sets.usage_snapshot_set_states[0].clone();
    second_state.pool_index = 1;
    second_state.scanner_epoch = Some(12);
    mixed_sets.usage_snapshot_set_states.push(second_state);
    let mixed_bytes = serde_json::to_vec(&mixed_sets).expect("mixed set epochs baseline");
    assert_eq!(
        completed_checkpoint_cycle_floor(Some(&mixed_bytes), &expanded_pools, 9, 30),
        None,
        "inconsistent set epochs in one baseline snapshot must fail closed"
    );

    // An authoritative empty-namespace snapshot (`empty_namespace_usage_candidate`)
    // has no `usage_snapshot_set_states` entries and zero bucket/object counts.
    let empty_namespace = DataUsageInfo {
        last_update: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(10)),
        scanner_cycle: Some(1),
        scanner_epoch: Some(25),
        usage_snapshot_complete: true,
        usage_snapshot_converged: Some(true),
        ..Default::default()
    };
    let empty_bytes = serde_json::to_vec(&empty_namespace).expect("empty namespace baseline");
    assert_eq!(
        completed_checkpoint_cycle_floor(Some(&empty_bytes), &single_pool, 9, 30),
        Some(ScannerPublicationFloor::Published(1)),
        "authoritative empty-namespace baseline must remain a valid cycle floor"
    );
    let mut malformed_empty = empty_namespace;
    malformed_empty.objects_total_count = 1;
    let malformed_empty_bytes = serde_json::to_vec(&malformed_empty).expect("malformed empty baseline");
    assert_eq!(
        completed_checkpoint_cycle_floor(Some(&malformed_empty_bytes), &single_pool, 9, 30),
        None,
        "empty-set-states baseline with non-zero counts must fail closed"
    );
}

#[test]
fn completed_checkpoint_floor_rejects_omitted_sets_and_pins_downstream_gates() {
    use rustfs_scanner_metrics::usage_candidate::ScannerUsageCandidateOutcome;

    let plan = DataUsageScanPlanDigest([5; 32]);
    let coverage = DataUsageScanPlanDigest([6; 32]);
    let set_0_0 = DataUsageCacheSource::new(0, 0);
    let set_0_1 = DataUsageCacheSource::new(0, 1);
    let set_1_0 = DataUsageCacheSource::new(1, 0);
    let set_1_1 = DataUsageCacheSource::new(1, 1);

    let make_snapshot = |sources: &[DataUsageCacheSource]| -> DataUsageInfo {
        let mut usage: DataUsageInfo =
            serde_json::from_slice(&complete_usage_baseline(sources[0], plan, 7, 11)).expect("complete baseline");
        usage.usage_snapshot_set_states = sources
            .iter()
            .map(|source| rustfs_data_usage::DataUsageSnapshotSetState {
                pool_index: u64::try_from(source.pool_index).expect("pool index"),
                set_index: u64::try_from(source.set_index).expect("set index"),
                scanner_cycle: Some(7),
                scanner_epoch: Some(11),
                scan_plan_digest: Some(plan.0),
                complete: true,
                tombstone: false,
                observation_only: false,
                segment_invalidation_proof: None,
            })
            .collect();
        usage
    };

    // Unchanged 1-pool, 2-set topology: removing either set record from a
    // previously complete two-set snapshot violates the complete-pool prefix
    // invariant and must fail closed.
    let two_set_pool = HashSet::from([set_0_0, set_0_1]);
    let complete_two_set = make_snapshot(&[set_0_0, set_0_1]);
    let complete_two_set_bytes = serde_json::to_vec(&complete_two_set).expect("two-set snapshot");
    assert_eq!(
        completed_checkpoint_cycle_floor(Some(&complete_two_set_bytes), &two_set_pool, 9, 12),
        Some(ScannerPublicationFloor::Published(7))
    );
    for (label, remaining) in [("missing (0, 1)", set_0_0), ("missing (0, 0)", set_0_1)] {
        let mut stripped = complete_two_set.clone();
        stripped.usage_snapshot_set_states.retain(|state| {
            (state.pool_index, state.set_index)
                == (
                    u64::try_from(remaining.pool_index).expect("pool"),
                    u64::try_from(remaining.set_index).expect("set"),
                )
        });
        let stripped_bytes = serde_json::to_vec(&stripped).expect("stripped two-set snapshot");
        assert_eq!(
            completed_checkpoint_cycle_floor(Some(&stripped_bytes), &two_set_pool, 9, 12),
            None,
            "unchanged two-set pool snapshot {label} must fail closed"
        );
    }

    // 2-pool, 2-set-per-pool topology: a complete pool-0 baseline is accepted,
    // whereas omitting any set within pool 0 or pool 1 (or omitting pool 0) fails closed.
    let four_sets = HashSet::from([set_0_0, set_0_1, set_1_0, set_1_1]);
    assert_eq!(
        completed_checkpoint_cycle_floor(Some(&complete_two_set_bytes), &four_sets, 9, 12),
        Some(ScannerPublicationFloor::Published(7)),
        "complete pre-expansion pool-0 baseline must remain valid after adding pool 1"
    );
    for (label, subset) in [
        ("missing (0, 1) in pre-expansion pool 0", &[set_0_0][..]),
        ("missing (1, 1) in expanded pool 1", &[set_0_0, set_0_1, set_1_0][..]),
        ("missing leading pool 0", &[set_1_0, set_1_1][..]),
    ] {
        let bytes = serde_json::to_vec(&make_snapshot(subset)).expect("subset snapshot");
        assert_eq!(
            completed_checkpoint_cycle_floor(Some(&bytes), &four_sets, 9, 12),
            None,
            "{label} must fail closed"
        );
    }

    // 2-pool, 1-set-per-pool topology `{(0, 0), (1, 0)}`:
    // - Removing leading `(0, 0)` fails closed (`None`).
    // - A valid 1-pool pre-expansion baseline `[(0, 0)]` and a 2-pool snapshot
    //   with trailing `(1, 0)` removed share the same `DataUsageInfo` set-state
    //   shape and yield only a numeric cycle floor (`Published(7)`). Pin every
    //   downstream gate to prove `(1, 0)` can never be skipped or certified
    //   from that subset baseline.
    let two_pools = HashSet::from([set_0_0, set_1_0]);
    let complete_two_pool = make_snapshot(&[set_0_0, set_1_0]);
    let mut missing_leading = complete_two_pool.clone();
    missing_leading
        .usage_snapshot_set_states
        .retain(|state| state.pool_index == 1);
    let missing_leading_bytes = serde_json::to_vec(&missing_leading).expect("missing pool 0");
    assert_eq!(
        completed_checkpoint_cycle_floor(Some(&missing_leading_bytes), &two_pools, 9, 12),
        None,
        "2-pool snapshot with leading pool 0 removed must fail closed"
    );

    let pre_expansion_bytes = Bytes::from(serde_json::to_vec(&make_snapshot(&[set_0_0])).expect("pre-expansion baseline"));
    let mut trailing_removed = complete_two_pool;
    trailing_removed
        .usage_snapshot_set_states
        .retain(|state| state.pool_index == 0);
    let trailing_removed_bytes =
        Bytes::from(serde_json::to_vec(&trailing_removed).expect("2-pool snapshot missing trailing pool 1"));

    for (label, subset_bytes) in [
        ("pre-expansion 1-pool baseline", &pre_expansion_bytes),
        ("2-pool snapshot with trailing pool 1 removed", &trailing_removed_bytes),
    ] {
        assert_eq!(
            completed_checkpoint_cycle_floor(Some(subset_bytes.as_ref()), &two_pools, 9, 11),
            Some(ScannerPublicationFloor::Published(7)),
            "{label} provides only the numeric cycle floor"
        );
        let rejection = validate_scanner_cache_baseline_plan_digest(ScannerCacheBaselineProof {
            authoritative_data: Some(subset_bytes),
            observed_candidate_data: None,
            expected_sources: &two_pools,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest: plan,
        })
        .expect_err("subset baseline must not authorize scoped-scan source skipping");
        assert_eq!(rejection.authoritative, ScannerBaselineRejection::SourceCount, "{label}");
    }

    let bucket = "photos".to_string();
    let buckets = vec![bucket.clone()];
    let incarnation = Uuid::from_u128(0x10677);
    let make_root = |source: DataUsageCacheSource, complete: bool| {
        let mut root = DataUsageCache {
            info: DataUsageCacheInfo {
                name: DATA_USAGE_ROOT.to_string(),
                next_cycle: 8,
                leader_epoch: 11,
                last_update: complete.then_some(SystemTime::UNIX_EPOCH + Duration::from_secs(20)),
                source: Some(source),
                snapshot_complete: complete,
                scan_plan_digest: Some(plan),
                scan_coverage_digest: Some(coverage),
                scan_bucket_incarnations: HashMap::from([(bucket.clone(), incarnation)]),
                scan_bucket_value_origins: if complete {
                    HashMap::from([(
                        bucket.clone(),
                        crate::DataUsageBucketValueOrigin {
                            epoch: 11,
                            cycle: 8,
                            completed_at: SystemTime::UNIX_EPOCH + Duration::from_secs(20),
                            carried: false,
                        },
                    )])
                } else {
                    HashMap::new()
                },
                cache_key_format: DATA_USAGE_CACHE_KEY_FORMAT,
                ..Default::default()
            },
            ..Default::default()
        };
        if complete {
            root.replace(
                &bucket,
                DATA_USAGE_ROOT,
                DataUsageEntry {
                    objects: 3,
                    size: 30,
                    tier_accounting_proof: Some(rustfs_data_usage::TierAccountingProof {
                        logical_total: 30,
                        logical_known: 30,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            );
        }
        root
    };

    let scope = ScannerSnapshotScope {
        sources: &two_pools,
        buckets: &buckets,
        identity: ScannerSnapshotIdentity {
            cycle: 8,
            leader_epoch: 11,
            plan_digest: plan,
            coverage_digest: coverage,
            tier_registry_generation: None,
        },
    };
    let pool0_root = make_root(set_0_0, true);
    assert_eq!(
        cache::completed_usage_candidate(std::slice::from_ref(&pool0_root), &scope, &[], true, false).err(),
        Some(ScannerUsageCandidateOutcome::IncompleteSets),
        "authoritative snapshot aggregation must reject results missing a current source"
    );

    let baseline_info: DataUsageInfo = serde_json::from_slice(&trailing_removed_bytes).expect("subset baseline info");
    let completions = HashMap::from([(set_0_0, HashMap::from([(bucket.clone(), incarnation)]))]);
    let publication_sources = vec![
        rustfs_data_usage::CertifiedBucketsSource {
            pool_index: 0,
            set_index: 0,
            layout: [1; 32],
        },
        rustfs_data_usage::CertifiedBucketsSource {
            pool_index: 1,
            set_index: 0,
            layout: [2; 32],
        },
    ];
    assert!(
        cache::certified_buckets_candidate(
            std::slice::from_ref(&pool0_root),
            &scope,
            &completions,
            &HashSet::new(),
            &baseline_info,
            cache::CertifiedBucketPublicationScope {
                sources: publication_sources.clone(),
                movement_generation: 0,
            },
            &[],
        )
        .is_none(),
        "sidecar certification must fail closed when a current source result is missing"
    );
    let pool1_incomplete = make_root(set_1_0, false);
    if let Some(sidecar) = cache::certified_buckets_candidate(
        &[pool0_root, pool1_incomplete],
        &scope,
        &completions,
        &HashSet::new(),
        &baseline_info,
        cache::CertifiedBucketPublicationScope {
            sources: publication_sources,
            movement_generation: 0,
        },
        &[],
    ) {
        assert!(
            !sidecar.buckets_usage.contains_key(&bucket),
            "bucket missing completion in source (1, 0) must never be emitted as certified"
        );
    }
}

#[tokio::test]
#[serial]
async fn subset_cycle_floor_cannot_skip_or_certify_missing_current_source() {
    let (_temp_dir, store) = setup_local_scanner_store(2, 1).await;
    clear_dirty_usage_buckets_for_tests();
    let cold_bucket = "subset-floor-cold";
    let dirty_bucket = "subset-floor-dirty";
    for bucket in [cold_bucket, dirty_bucket] {
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("fixture bucket");
    }
    for (pool_idx, key) in [(0, "cold-pool0"), (1, "cold-pool1")] {
        let mut reader = ScannerPutObjReader::from_vec(vec![7; 16]);
        store.pools[pool_idx].disk_set[0]
            .put_object(cold_bucket, key, &mut reader, &ScannerObjectOptions::default())
            .await
            .expect("cold pool object");
    }
    let mut dirty_reader = ScannerPutObjReader::from_vec(vec![9; 16]);
    store.pools[0].disk_set[0]
        .put_object(dirty_bucket, "dirty-pool0", &mut dirty_reader, &ScannerObjectOptions::default())
        .await
        .expect("dirty pool0 object");
    wait_for_namespace_commit_tails(store.as_ref()).await;

    // Produce a genuine complete 2-pool snapshot so its `scan_plan_digest`
    // matches the live 2-pool topology, then tamper it by stripping source
    // `(1, 0)` and under-reporting `cold_bucket` without pool 1's object.
    let (seed_result, seed_usage, _) = run_full_cycle_at_epoch(&store, 7, LEADER_EPOCH, None, None, true).await;
    assert_eq!(seed_result.status, ScannerCycleStatus::Complete);
    let mut tampered = seed_usage.expect("seed 2-pool snapshot");
    assert_eq!(tampered.usage_snapshot_set_states.len(), 2);
    tampered.usage_snapshot_set_states.retain(|state| state.pool_index == 0);
    tampered.objects_total_count = 2;
    tampered.objects_total_size = 32;
    if let Some(cold_usage) = tampered.buckets_usage.get_mut(cold_bucket) {
        cold_usage.objects_count = 1;
        cold_usage.size = 16;
    }
    let tampered_bytes = Bytes::from(serde_json::to_vec(&tampered).expect("tampered subset baseline"));
    let expected_sources = HashSet::from([DataUsageCacheSource::new(0, 0), DataUsageCacheSource::new(1, 0)]);
    assert_eq!(
        completed_checkpoint_cycle_floor(Some(tampered_bytes.as_ref()), &expected_sources, 8, LEADER_EPOCH + 1),
        Some(ScannerPublicationFloor::Published(7)),
        "trailing-pool omission shares the 1-pool pre-expansion shape for the numeric floor"
    );

    // Mark only `dirty_bucket` dirty and request a non-full (`requires_full_scan = false`)
    // cycle under a new leader epoch with `max_objects = Some(1)` so only one
    // source can walk one object: scoped skipping must be rejected and no
    // bucket or snapshot may be certified while `(1, 0)` remains unfinished.
    clear_dirty_usage_buckets_for_tests();
    record_dirty_usage_bucket(dirty_bucket);
    let run_with_tampered_baseline = |cycle: u64, leader_epoch: u64, max_objects: Option<u64>| {
        let store = Arc::clone(&store);
        let baseline_bytes = tampered_bytes.clone();
        async move {
            let ctx = CancellationToken::new();
            let budget = ScannerCycleBudget::new_with_progress_tracking(
                &ctx,
                ScannerCycleBudgetConfig {
                    max_objects,
                    ..Default::default()
                },
            );
            budget.use_production_drain_grace_for_tests();
            let (updates, mut receiver) = mpsc::channel(1);
            let (scope_tx, scope_rx) = tokio::sync::oneshot::channel();
            let result = tokio::time::timeout(
                Duration::from_secs(60),
                nsscanner_with_storage_status_scoped(
                    store.as_ref(),
                    ScannerCycleRequest {
                        owner_ctx: ctx.clone(),
                        ctx: budget.token(),
                        budget: Arc::clone(&budget),
                        updates,
                        want_cycle: cycle,
                        leader_epoch,
                        scan_mode: HealScanMode::Normal,
                        scan_scope: ScannerBucketScanScope::default(),
                        persisted_usage_baseline: Some(baseline_bytes.clone()),
                        completed_bucket_baseline: Ok(Some(baseline_bytes)),
                        observed_usage_candidate: None,
                        requires_full_scan: false,
                        service_cohort: None,
                        resolved_scope_observer: Some(scope_tx),
                        post_walk_hook: None,
                        post_walk_gate: None,
                        peer_observations: None,
                    },
                ),
            )
            .await
            .expect("cycle within deadline")
            .expect("cycle succeeds");
            let resolved_scope = scope_rx.await.expect("resolved scan scope");
            let snapshot = receiver.recv().await;
            (result, resolved_scope, snapshot)
        }
    };

    let (bounded_result, bounded_scope, bounded_snapshot) = run_with_tampered_baseline(8, LEADER_EPOCH + 1, Some(1)).await;
    assert!(
        bounded_scope.selected_buckets_for_tests().is_none(),
        "subset baseline missing (1, 0) must fall back to a full all-bucket, all-source walk"
    );
    assert_eq!(bounded_result.scope_fallback, Some(ScannerScopeFallbackReason::BaselineUnavailable));
    assert_eq!(bounded_result.status, ScannerCycleStatus::Incomplete);
    assert!(
        !bounded_result.certified_bucket_update,
        "a bucket cannot be certified while current source (1, 0) has not completed"
    );
    if let Some(partial) = bounded_snapshot {
        assert!(
            !partial.is_complete_bucket_usage_snapshot()
                || partial.usage_snapshot_partial
                || partial.usage_snapshot_observational
        );
    }

    // Running to completion without any new mutation must retain the dirty hint
    // from the incomplete cycle, scan `(1, 0)`, recover `cold-pool1` even
    // though `cold_bucket` was not dirty, and certify only with both sources present.
    assert!(
        dirty_usage_buckets_for_tests().contains_key(dirty_bucket),
        "incomplete cycle must retain dirty responsibility without minting a new mutation"
    );
    let (full_result, full_scope, full_snapshot) = run_with_tampered_baseline(9, LEADER_EPOCH + 2, None).await;
    assert!(full_scope.selected_buckets_for_tests().is_none());
    assert_eq!(full_result.scope_fallback, Some(ScannerScopeFallbackReason::BaselineUnavailable));
    assert_eq!(full_result.status, ScannerCycleStatus::Complete);
    let certified = full_snapshot.expect("complete 2-pool snapshot");
    let published_sources = certified
        .usage_snapshot_set_states
        .iter()
        .map(|state| (state.pool_index, state.set_index))
        .collect::<BTreeSet<_>>();
    assert_eq!(published_sources, BTreeSet::from([(0, 0), (1, 0)]));
    assert_eq!(certified.objects_total_count, 3);
    assert_eq!(
        certified.buckets_usage[cold_bucket].objects_count, 2,
        "missing source (1, 0) must be walked rather than skipped via the subset baseline"
    );
    assert_eq!(
        certified.buckets_usage[cold_bucket].usage_value_state,
        Some(rustfs_data_usage::BucketUsageValueState::Certified)
    );
    assert_eq!(
        certified.buckets_usage[dirty_bucket].usage_value_state,
        Some(rustfs_data_usage::BucketUsageValueState::Certified)
    );
    clear_dirty_usage_buckets_for_tests();
}

async fn put_fixture_object(store: &Arc<ECStore>, bucket: &str, object: &str) {
    let mut reader = ScannerPutObjReader::from_vec(vec![7; 16]);
    store
        .put_object(bucket, object, &mut reader, &ScannerObjectOptions::default())
        .await
        .expect("fixture object should persist");
}

async fn run_full_cycle(
    store: &Arc<ECStore>,
    cycle: u64,
    max_objects: Option<u64>,
    baseline: Option<&DataUsageInfo>,
) -> (ScannerCycleResult, Option<DataUsageInfo>, Arc<ScannerCycleBudget>) {
    let baseline = baseline
        .map(|snapshot| Bytes::from(serde_json::to_vec(snapshot).expect("the actual candidate must encode as a baseline")));
    run_full_cycle_at_epoch(store, cycle, LEADER_EPOCH, max_objects, baseline, true).await
}

async fn run_full_cycle_at_epoch(
    store: &Arc<ECStore>,
    cycle: u64,
    leader_epoch: u64,
    max_objects: Option<u64>,
    persisted_usage_baseline: Option<Bytes>,
    requires_full_scan: bool,
) -> (ScannerCycleResult, Option<DataUsageInfo>, Arc<ScannerCycleBudget>) {
    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &ctx,
        ScannerCycleBudgetConfig {
            max_objects,
            ..Default::default()
        },
    );
    // Checkpoints and source-cache commits use real storage in this fixture.
    budget.use_production_drain_grace_for_tests();
    let (updates, mut receiver) = mpsc::channel(1);
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        nsscanner_with_storage_status_scoped(
            store.as_ref(),
            ScannerCycleRequest {
                owner_ctx: ctx.clone(),
                ctx: budget.token(),
                budget: Arc::clone(&budget),
                updates,
                want_cycle: cycle,
                leader_epoch,
                scan_mode: HealScanMode::Normal,
                scan_scope: ScannerBucketScanScope::default(),
                persisted_usage_baseline,
                completed_bucket_baseline: Ok(None),
                observed_usage_candidate: None,
                requires_full_scan,
                service_cohort: None,
                resolved_scope_observer: None,
                post_walk_hook: None,
                post_walk_gate: None,
                peer_observations: None,
            },
        ),
    )
    .await
    .expect("cycle should finish within the test deadline")
    .expect("cycle should succeed");
    let snapshot = receiver.recv().await;
    assert!(receiver.recv().await.is_none(), "a cycle publishes at most one terminal snapshot");
    (result, snapshot, budget)
}

#[tokio::test]
#[serial]
async fn checkpoint_small_budget_accumulates_completed_buckets_across_leaders() {
    let (_temp_dir, store) = setup_local_scanner_store(1, 1).await;
    clear_dirty_usage_buckets_for_tests();
    let names = ["bounded-a", "bounded-b", "bounded-c", "bounded-d"];
    for bucket in names {
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bounded fixture bucket");
        for object in ["a", "b", "c"] {
            put_fixture_object(&store, bucket, object).await;
        }
        record_dirty_usage_bucket(bucket);
    }
    wait_for_namespace_commit_tails(store.as_ref()).await;
    let baseline = Bytes::from(
        serde_json::to_vec(&crate::scanner::scanner_usage_bootstrap_marker(SystemTime::now(), Some(LEADER_EPOCH)))
            .expect("bootstrap baseline"),
    );
    let mut observations = Vec::new();
    for cycle in 1..=20 {
        let (result, usage, budget) =
            run_full_cycle_at_epoch(&store, cycle, LEADER_EPOCH + cycle, Some(2), Some(baseline.clone()), true).await;
        observations.push((cycle, result.status, budget.progress()));
        if result.status == ScannerCycleStatus::Complete {
            let usage = usage.expect("completed bounded sweep publishes usage");
            assert_eq!(usage.objects_total_count, 12);
            assert_eq!(usage.usage_snapshot_converged, Some(true));
            for bucket in names {
                assert_eq!(usage.buckets_usage[bucket].objects_count, 3);
            }
            clear_dirty_usage_buckets_for_tests();
            return;
        }
    }
    panic!("fixed budget must accumulate the completed buckets: {observations:?}");
}

#[tokio::test]
#[serial]
async fn checkpoint_small_budget_accumulates_across_process_restarts() {
    const ROOT_ENV: &str = "RUSTFS_CHECKPOINT_RESTART_ROOT";
    const CYCLE_ENV: &str = "RUSTFS_CHECKPOINT_RESTART_CYCLE";
    const TEST_NAME: &str =
        "scanner_io::tests::checkpoint_coverage_identity::checkpoint_small_budget_accumulates_across_process_restarts";
    let names = ["restart-a", "restart-b", "restart-c", "restart-d"];
    if let Some(root) = std::env::var_os(ROOT_ENV) {
        let root = std::path::PathBuf::from(root);
        let cycle: u64 = std::env::var(CYCLE_ENV)
            .expect("worker cycle")
            .parse()
            .expect("numeric cycle");
        let store = open_local_scanner_store(&root, 1, 1, true).await;
        let registry = scanner_set_disk_inventory(&store.pools[0].disk_set[0])
            .await
            .into_iter()
            .map(Some)
            .collect::<Vec<_>>();
        let previous = rustfs_heal::heal::consume_read_only_scanner_handoff("test-node", &registry)
            .await
            .expect("consume previous receipt");
        if let Some(previous) = previous {
            assert!(crate::restore_scanner_checkpoint_instance_id(&previous));
        }
        if cycle == 0 {
            for bucket in names {
                store
                    .make_bucket(bucket, &MakeBucketOptions::default())
                    .await
                    .expect("fixture bucket");
                for object in ["a", "b", "c"] {
                    put_fixture_object(&store, bucket, object).await;
                }
            }
            wait_for_namespace_commit_tails(store.as_ref()).await;
            rustfs_heal::heal::clear_unclean_shutdown_markers().await;
            return;
        }
        let mutation_path = root.join("mutate.json");
        let mutated = root.join("mutated");
        if mutation_path.exists() && !mutated.exists() {
            let mutation: serde_json::Value =
                serde_json::from_slice(&tokio::fs::read(&mutation_path).await.expect("mutation request")).expect("mutation JSON");
            let bucket = mutation["bucket"].as_str().expect("mutation bucket");
            assert!(names.contains(&bucket));
            put_fixture_object(&store, bucket, "after-checkpoint").await;
            wait_for_namespace_commit_tails(store.as_ref()).await;
            assert!(store.scanner_namespace_mutation_generation() > 0 || !crate::scanner_process_was_read_only());
            if mutation["clean"] == true {
                rustfs_heal::heal::clear_unclean_shutdown_markers().await;
            }
            tokio::fs::write(&mutated, b"committed").await.expect("mutation receipt");
            let report = serde_json::json!({"instance": scanner_activity_epoch(), "mutated": true});
            tokio::fs::write(
                root.join(format!("round-{cycle}.json")),
                serde_json::to_vec(&report).expect("writer report"),
            )
            .await
            .expect("writer report file");
            return;
        }
        let baseline = if root.join("published.json").exists() {
            Bytes::from(tokio::fs::read(root.join("published.json")).await.expect("published floor"))
        } else {
            Bytes::from(
                serde_json::to_vec(&crate::scanner::scanner_usage_bootstrap_marker(SystemTime::now(), Some(LEADER_EPOCH)))
                    .expect("bootstrap baseline"),
            )
        };
        let (result, usage, budget) =
            run_full_cycle_at_epoch(&store, cycle, LEADER_EPOCH + cycle, Some(2), Some(baseline), true).await;
        let complete = result.status == ScannerCycleStatus::Complete;
        if complete {
            let usage = usage.expect("complete sweep must publish");
            let mutation: Option<serde_json::Value> = if mutated.exists() {
                Some(
                    serde_json::from_slice(&tokio::fs::read(&mutation_path).await.expect("mutation request"))
                        .expect("mutation JSON"),
                )
            } else {
                None
            };
            assert_eq!(usage.objects_total_count, if mutation.is_some() { 13 } else { 12 });
            assert_eq!(usage.usage_snapshot_converged, Some(true));
            for bucket in names {
                let expected = if mutation.as_ref().is_some_and(|mutation| mutation["bucket"] == bucket) {
                    4
                } else {
                    3
                };
                assert_eq!(usage.buckets_usage[bucket].objects_count, expected, "{bucket}");
            }
            tokio::fs::write(root.join("published.json"), serde_json::to_vec(&usage).expect("complete usage"))
                .await
                .expect("published baseline");
        }
        let mut completed_buckets = Vec::new();
        for bucket in names {
            let mut cache = DataUsageCache::default();
            if cache
                .load(store.pools[0].disk_set[0].clone(), &path_join_buf(&[bucket, DATA_USAGE_CACHE_NAME]))
                .await
                .is_ok()
                && cache.info.snapshot_complete
                && !cache.has_scan_position()
            {
                completed_buckets.push(bucket);
            }
        }
        assert_eq!(
            store.scanner_namespace_mutation_generation(),
            0,
            "scanner must not mint namespace mutations"
        );
        assert!(
            crate::scanner_process_was_read_only(),
            "a scanner-only process must be eligible for a read-only handoff"
        );
        rustfs_heal::heal::save_read_only_scanner_handoff("test-node", crate::scanner_checkpoint_instance_id())
            .await
            .expect("persist read-only handoff");
        let report = serde_json::json!({
            "instance": scanner_activity_epoch(), "checkpoint_instance": crate::scanner_checkpoint_instance_id(),
            "complete": complete, "objects_processed": budget.progress().0, "completed_buckets": completed_buckets,
        });
        tokio::fs::write(
            root.join(format!("round-{cycle}.json")),
            serde_json::to_vec(&report).expect("worker report"),
        )
        .await
        .expect("worker report file");
        return;
    }
    for scenario in ["quiet", "clean-writer", "crashed-writer"] {
        let root = tempfile::tempdir().expect("restart fixture root");
        let mut instances = HashSet::new();
        let mut observations = Vec::new();
        let mut injected = false;
        let mut complete = false;
        let mut before_mutation = None;
        let mut expect_fresh = false;
        for cycle in 0..=40 {
            let log_path = root.path().join(format!("round-{cycle}.log"));
            let output = std::fs::File::create(&log_path).expect("worker log");
            let mut child = std::process::Command::new(std::env::current_exe().expect("test executable"))
                .args(["--exact", TEST_NAME, "--nocapture"])
                .env(ROOT_ENV, root.path())
                .env(CYCLE_ENV, cycle.to_string())
                .env("RUST_MIN_STACK", "4194304")
                .stdout(output.try_clone().expect("worker stdout"))
                .stderr(output)
                .spawn()
                .expect("restart worker");
            let status = tokio::time::timeout(Duration::from_secs(75), async {
                loop {
                    if let Some(status) = child.try_wait().expect("worker status") {
                        break status;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                child.kill().expect("stop expired worker");
                child.wait().expect("reap expired worker");
                panic!("{scenario} round {cycle} exceeded its deadline");
            });
            assert!(
                status.success(),
                "{scenario} round {cycle}: {}",
                std::fs::read_to_string(log_path).expect("worker diagnostics")
            );
            if cycle == 0 {
                continue;
            }
            let report: serde_json::Value = serde_json::from_slice(
                &tokio::fs::read(root.path().join(format!("round-{cycle}.json")))
                    .await
                    .expect("worker report file"),
            )
            .expect("worker report JSON");
            assert!(instances.insert(report["instance"].as_str().expect("process identity").to_owned()));
            if report["mutated"] == true {
                expect_fresh = true;
                continue;
            }
            if expect_fresh {
                assert_ne!(
                    before_mutation.as_ref(),
                    Some(&report["checkpoint_instance"]),
                    "writer must invalidate continuity"
                );
                assert_eq!(report["complete"], false, "old completed roots must not hide the mutation");
                expect_fresh = false;
            }
            if scenario != "quiet" && !injected && !report["completed_buckets"].as_array().expect("completed buckets").is_empty()
            {
                assert_eq!(report["complete"], false, "mutation must precede global publication");
                let mutation = serde_json::json!({"bucket": report["completed_buckets"][0], "clean": scenario == "clean-writer"});
                tokio::fs::write(root.path().join("mutate.json"), serde_json::to_vec(&mutation).expect("mutation request"))
                    .await
                    .expect("mutation request file");
                before_mutation = Some(report["checkpoint_instance"].clone());
                injected = true;
            }
            if report["complete"] == true {
                assert!(cycle > 1);
                assert!(scenario == "quiet" || injected);
                complete = true;
                eprintln!("{scenario}: exact convergence in {cycle} bounded fresh processes");
                break;
            }
            observations.push(report);
        }
        assert!(complete, "{scenario}: fixed budget did not converge in 40 restarts: {observations:?}");
    }
}

#[tokio::test]
#[serial]
async fn checkpoint_resumes_across_maintenance_and_full_scan_requests() {
    let (_temp_dir, store) = setup_local_scanner_store(1, 1).await;
    clear_dirty_usage_buckets_for_tests();
    for bucket in ["hot-bucket", "idle-bucket"] {
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
    }
    for object in HOT_OBJECTS {
        put_fixture_object(&store, "hot-bucket", object).await;
    }
    put_fixture_object(&store, "idle-bucket", "p0/a").await;
    record_dirty_usage_bucket("hot-bucket");
    record_dirty_usage_bucket("idle-bucket");
    wait_for_namespace_commit_tails(store.as_ref()).await;

    // Cycle 1: a quiet full walk certifies both buckets.
    let (result, first, _) = run_full_cycle(&store, 1, None, None).await;
    assert_eq!(result.status, ScannerCycleStatus::Complete, "the first cycle must publish");
    let first = first.expect("a complete cycle publishes");
    assert_eq!(first.usage_snapshot_converged, Some(true));
    assert_eq!(first.buckets_usage["hot-bucket"].objects_count, 6);
    let first_hot_certification = first.buckets_usage["hot-bucket"]
        .usage_certification
        .expect("the first complete hot-bucket value must be certified");
    assert!(result.clear_verified_usage().is_empty());
    assert!(dirty_usage_buckets_for_tests().is_empty());

    // Cycle 2: the budget interrupts the hot bucket. The first cycle's
    // equally aged buckets run in shuffled order, which determines whether
    // the idle bucket runs before this stop. Only that order can finish the
    // set by carrying the hot bucket's previously certified value.
    for object in ["p6/g", "p7/h"] {
        put_fixture_object(&store, "hot-bucket", object).await;
    }
    record_dirty_usage_bucket("hot-bucket");
    wait_for_namespace_commit_tails(store.as_ref()).await;
    let pending_generation = dirty_usage_buckets_for_tests()["hot-bucket"];
    let (result, second, budget) = run_full_cycle(&store, 2, Some(3), Some(&first)).await;
    match result.status {
        ScannerCycleStatus::Complete => {
            let second = second.expect("a carried complete cycle must publish its candidate");
            assert!(second.is_complete_bucket_usage_snapshot());
            assert!(!second.usage_snapshot_observational);
            assert_eq!(second.scanner_cycle, Some(2));
            assert_eq!(second.usage_snapshot_converged, Some(false));
            assert_eq!(second.usage_snapshot_pending_buckets, vec!["hot-bucket".to_string()]);
            assert_eq!(second.usage_snapshot_pending_bucket_count, 1);
            assert_eq!(result.pending_dirty_usage_buckets(), 1);
            let carried = &second.buckets_usage["hot-bucket"];
            assert_eq!(carried.objects_count, 6);
            assert_eq!(carried.size, 6 * 16);
            assert_eq!(carried.usage_value_state, Some(rustfs_data_usage::BucketUsageValueState::Carried));
            assert_eq!(
                carried.usage_certification,
                Some(first_hot_certification),
                "the original value certification must survive carrying unchanged"
            );
            assert_eq!(second.buckets_usage["idle-bucket"].objects_count, 1);
            assert_eq!(second.buckets_usage["idle-bucket"].size, 16);
            assert_eq!(second.objects_total_count, 7);
            assert_eq!(second.objects_total_size, 7 * 16);
        }
        ScannerCycleStatus::Incomplete => assert!(
            second.is_none_or(|candidate| {
                candidate.usage_snapshot_observational && !candidate.is_complete_bucket_usage_snapshot()
            }),
            "unserved bucket work cannot produce a complete canonical candidate"
        ),
        status => panic!("the quiet budget-stopped cycle cannot be {status:?}"),
    }
    assert!(budget.budget_elapsed());
    assert!(result.clear_verified_usage().is_empty());
    assert_eq!(
        dirty_usage_buckets_for_tests().get("hot-bucket"),
        Some(&pending_generation),
        "the interrupted sweep must retain its exact dirty responsibility"
    );
    let set = Arc::clone(&store.pools[0].disk_set[0]);
    let mut checkpoint = DataUsageCache::default();
    checkpoint
        .load(Arc::clone(&set), &path_join_buf(&["hot-bucket", DATA_USAGE_CACHE_NAME]))
        .await
        .expect("the interrupted sweep should leave a bucket cache");
    assert!(!checkpoint.info.snapshot_complete);
    assert!(checkpoint.has_scan_position(), "the interrupted sweep must keep a durable position");
    let started_plan = checkpoint
        .info
        .scan_progress
        .expect("the interrupted sweep records its coverage plan")
        .started_plan;

    // A maintenance publication between the cycles changes the reuse
    // identity (finished results are walked again) but not the coverage
    // identity (a sweep in progress keeps its plan).
    let before = crate::scanner::probe_scanner_activity(store.as_ref(), false)
        .await
        .expect("the fixture activity should be observable");
    record_scanner_maintenance_change("idle-bucket");
    let after = crate::scanner::probe_scanner_activity(store.as_ref(), false)
        .await
        .expect("the fixture activity should be observable");
    assert_ne!(
        crate::scanner::scanner_activity_structural_digest(&before, crate::scanner::LOCAL_SCANNER_ACTIVITY_NODE),
        crate::scanner::scanner_activity_structural_digest(&after, crate::scanner::LOCAL_SCANNER_ACTIVITY_NODE),
        "a maintenance publication invalidates reusable results"
    );
    assert_eq!(
        crate::scanner::scanner_activity_coverage_digest(&before, crate::scanner::LOCAL_SCANNER_ACTIVITY_NODE),
        crate::scanner::scanner_activity_coverage_digest(&after, crate::scanner::LOCAL_SCANNER_ACTIVITY_NODE),
        "a maintenance publication keeps the coverage plan"
    );

    // Cycle 3 does not force full work and lacks a baseline for prefix reuse.
    // Its full traversal resumes and certifies without reading all nine objects.
    let (result, third, budget) = run_full_cycle_at_epoch(&store, 3, LEADER_EPOCH, None, None, false).await;
    assert_eq!(result.status, ScannerCycleStatus::Complete, "the resumed cycle must publish");
    let third = third.expect("a complete cycle publishes");
    assert_eq!(result.pending_dirty_usage_buckets(), 0);
    assert_eq!(third.usage_snapshot_converged, Some(true));
    assert_eq!(third.buckets_usage["hot-bucket"].objects_count, 8);
    assert_eq!(third.buckets_usage["idle-bucket"].objects_count, 1);
    assert!(
        budget.progress().0 < 9,
        "the resumed sweep must not restart from the first object: {} objects read",
        budget.progress().0
    );
    let mut completed = DataUsageCache::default();
    completed
        .load(set, &path_join_buf(&["hot-bucket", DATA_USAGE_CACHE_NAME]))
        .await
        .expect("the certified bucket cache should load");
    assert!(completed.info.snapshot_complete);
    assert!(completed.info.scan_progress.is_none());
    assert_ne!(
        completed.info.scan_plan_digest,
        Some(started_plan),
        "a complete cache is current under the reuse plan, not the coverage plan"
    );
    assert!(result.clear_verified_usage().is_empty());
    assert!(dirty_usage_buckets_for_tests().is_empty());
    clear_dirty_usage_buckets_for_tests();
}

#[tokio::test]
#[serial]
async fn remote_checkpoint_resumes_across_restart_and_maintenance_identity_changes() {
    use tokio::io::AsyncReadExt;

    #[derive(serde::Deserialize)]
    struct Envelope {
        payload: Vec<u8>,
    }
    #[derive(Debug, serde::Deserialize)]
    struct Progress {
        objects_scanned: u64,
    }
    #[derive(Debug, serde::Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum FrameResult {
        Progress,
        Complete(serde::de::IgnoredAny),
        Partial,
        NamespaceNotFound,
        CycleAhead(serde::de::IgnoredAny),
        Error(serde::de::IgnoredAny),
    }
    #[derive(Debug, serde::Deserialize)]
    struct Frame {
        progress: Progress,
        result: FrameResult,
    }
    #[derive(serde::Serialize)]
    struct WorkerRequest<'a> {
        version: u16,
        request_id: uuid::Uuid,
        server_epoch: uuid::Uuid,
        session_id: uuid::Uuid,
        session_sequence: u64,
        bucket: &'a str,
        next_cycle: u64,
        leader_epoch: u64,
        scan_plan_digest: DataUsageScanPlanDigest,
        checkpoint_plan_digest: DataUsageScanPlanDigest,
        skip_healing: bool,
        scan_mode: HealScanMode,
        budget: serde_json::Value,
    }
    let (_temp_dir, store) = setup_local_scanner_store(1, 1).await;
    select_test_rpc_store(&store);
    rustfs_credentials::set_global_rpc_secret("remote-checkpoint-test-secret".to_string()).expect("test RPC secret");
    let set = store.pools[0].disk_set[0].clone();
    let disk = scanner_set_disk_inventory(&set).await.pop().expect("local worker disk");

    for (index, restart) in [true, false].into_iter().enumerate() {
        let bucket = if restart {
            "remote-checkpoint-restart"
        } else {
            "remote-checkpoint-maintenance"
        };
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("remote bucket");
        for object in HOT_OBJECTS {
            put_fixture_object(&store, bucket, object).await;
        }
        wait_for_namespace_commit_tails(store.as_ref()).await;
        let cache_name = path_join_buf(&[bucket, DATA_USAGE_CACHE_NAME]);
        let before = if restart {
            std::collections::BTreeMap::from([(
                "<local>".to_string(),
                crate::scanner::scanner_node_activity_for_tests("instance-before", 0, 0, false),
            )])
        } else {
            crate::scanner::probe_scanner_activity(store.as_ref(), false)
                .await
                .expect("activity before maintenance")
        };
        let coverage = DataUsageScanPlanDigest(crate::scanner::scanner_activity_coverage_digest(
            &before,
            crate::scanner::LOCAL_SCANNER_ACTIVITY_NODE,
        ));
        let reuse = DataUsageScanPlanDigest(crate::scanner::scanner_activity_structural_digest(
            &before,
            crate::scanner::LOCAL_SCANNER_ACTIVITY_NODE,
        ));
        let cycle = 100 + u64::try_from(index).expect("fixture index") * 4;
        for step in 0..4_u64 {
            let resumed = step > 0;
            let activity = if resumed && restart {
                std::collections::BTreeMap::from([(
                    "<local>".to_string(),
                    crate::scanner::scanner_node_activity_for_tests("instance-after", 0, 0, false),
                )])
            } else if resumed {
                if step == 1 {
                    record_scanner_maintenance_change(bucket);
                }
                crate::scanner::probe_scanner_activity(store.as_ref(), false)
                    .await
                    .expect("activity after maintenance")
            } else {
                before.clone()
            };
            let requested_reuse = DataUsageScanPlanDigest(crate::scanner::scanner_activity_structural_digest(
                &activity,
                crate::scanner::LOCAL_SCANNER_ACTIVITY_NODE,
            ));
            assert_eq!(
                coverage,
                DataUsageScanPlanDigest(crate::scanner::scanner_activity_coverage_digest(
                    &activity,
                    crate::scanner::LOCAL_SCANNER_ACTIVITY_NODE
                ))
            );
            if resumed {
                assert_ne!(reuse, requested_reuse, "the event must invalidate completed cache reuse");
            }
            let next_cycle = cycle + step;
            let leader_epoch = LEADER_EPOCH + next_cycle;
            if step >= 2 {
                let baseline = if step == 2 {
                    serde_json::to_vec(&crate::scanner::scanner_usage_bootstrap_marker(SystemTime::now(), Some(leader_epoch)))
                        .expect("bootstrap baseline")
                } else {
                    complete_usage_baseline(DataUsageCacheSource::new(0, 0), requested_reuse, cycle + 1, leader_epoch - 2)
                        .to_vec()
                };
                save_config(store.clone(), crate::DATA_USAGE_OBJ_NAME_PATH.as_str(), baseline)
                    .await
                    .expect("authoritative aggregate floor");
            }
            save_config(
                store.clone(),
                DATA_USAGE_BLOOM_NAME_PATH.as_str(),
                crate::scanner::encode_scanner_cycle_fence_for_test(next_cycle, leader_epoch),
            )
            .await
            .expect("remote request cycle fence");
            let body = WorkerRequest {
                version: crate::storage_api::owner::NS_SCANNER_PROTOCOL_VERSION,
                request_id: uuid::Uuid::new_v4(),
                server_epoch: uuid::Uuid::new_v4(),
                session_id: uuid::Uuid::new_v4(),
                session_sequence: 0,
                bucket,
                next_cycle,
                leader_epoch,
                scan_plan_digest: requested_reuse,
                checkpoint_plan_digest: coverage,
                skip_healing: true,
                scan_mode: HealScanMode::Normal,
                budget: serde_json::json!({"max_objects": if step == 1 { None } else { Some(2_u64) }}),
            };
            let body = rmp_serde::to_vec_named(&body).expect("remote worker request body");
            let request = crate::decode_remote_scanner_request(&body).expect("remote worker decodes coverage identity");
            let mut response = Vec::new();
            tokio::time::timeout(
                Duration::from_secs(60),
                crate::serve_remote_scanner_request(disk.clone(), request, &mut response, CancellationToken::new()),
            )
            .await
            .expect("bounded remote worker")
            .expect("remote worker stream");
            let mut frames = response.as_slice();
            let mut terminal: Option<Frame> = None;
            while !frames.is_empty() {
                let length = usize::try_from(frames.read_u32().await.expect("frame length")).expect("frame size");
                let envelope: Envelope = rmp_serde::from_slice(&frames[..length]).expect("response envelope");
                terminal = Some(rmp_serde::from_slice(&envelope.payload).expect("response frame"));
                frames = &frames[length..];
            }
            let terminal = terminal.expect("terminal worker response");
            let mut cache = DataUsageCache::default();
            cache
                .load(set.clone(), &cache_name)
                .await
                .expect("durable remote worker cache");
            if step == 1 || step == 2 {
                assert!(matches!(terminal.result, FrameResult::Complete(_)), "step {step}: {terminal:?}");
                assert!(
                    cache.info.snapshot_complete,
                    "a resumed remote sweep must complete without mixed coverage"
                );
                assert!(cache.info.scan_progress.is_none());
                assert_eq!(cache.info.scan_plan_digest, Some(requested_reuse));
                assert_eq!(cache.flatten(cache.find(bucket).expect("bucket root")).objects, 6);
                if step == 2 {
                    assert_eq!(terminal.progress.objects_scanned, 0);
                    assert_eq!(cache.info.next_cycle, cycle + 1, "reuse must not renew the completed receipt");
                }
            } else {
                assert!(matches!(terminal.result, FrameResult::Partial), "step {step}: {terminal:?}");
                assert!(!cache.info.snapshot_complete);
                assert!(cache.has_scan_position(), "budget must leave real checkpoint progress");
                let progress = cache.info.scan_progress.expect("interrupted worker records coverage");
                assert_eq!(progress.started_plan, coverage);
                assert_eq!(progress.requested_plan, coverage);
            }
        }
    }
}

#[test]
fn unpublished_completion_does_not_short_circuit_active_lifecycle_buckets() {
    let source = DataUsageCacheSource::new(0, 0);
    let plan = DataUsageScanPlanDigest([1; 32]);
    let coverage = DataUsageScanPlanDigest([2; 32]);
    let identity = crate::DataUsageScanIdentity {
        version: 1,
        bucket_incarnation: Uuid::new_v4(),
        set_layout: DataUsageScanPlanDigest([3; 32]),
        publication_epoch: 1,
        tier_registry_generation: 2,
        scan_mode: HealScanMode::Normal,
    };
    let active_lifecycle = Arc::new(rustfs_gateway_types::persistence::PersistedLifecycleConfiguration {
        rules: vec![rustfs_gateway_types::persistence::PersistedLifecycleRule {
            id: Some("expire-all".to_string()),
            status: "Enabled".to_string(),
            expiration: Some(rustfs_gateway_types::persistence::PersistedLifecycleExpiration {
                days: Some(1),
                ..Default::default()
            }),
            abort_incomplete_multipart_upload: None,
            del_marker_expiration: None,
            filter: None,
            noncurrent_version_expiration: None,
            noncurrent_version_transitions: None,
            prefix: None,
            transitions: None,
        }],
        ..Default::default()
    });
    let active_hourly = Arc::new(rustfs_lifecycle::HourlyLifecycleConfiguration {
        version: 1,
        revision: Uuid::new_v4(),
        rules: vec![rustfs_lifecycle::HourlyLifecycleRule {
            id: "hourly-1h".to_string(),
            status: rustfs_lifecycle::HourlyLifecycleStatus::Enabled,
            hours: 1,
            filter: rustfs_lifecycle::HourlyLifecycleFilter {
                prefix: Some("logs/".to_string()),
                ..Default::default()
            },
        }],
    });
    let mut base = DataUsageCache {
        info: DataUsageCacheInfo {
            name: "ilm-bucket".to_string(),
            next_cycle: 8,
            leader_epoch: 11,
            last_update: Some(SystemTime::now()),
            source: Some(source),
            snapshot_complete: true,
            scan_plan_digest: Some(plan),
            scan_coverage_digest: Some(coverage),
            scan_identity: Some(identity),
            tier_registry_generation: Some(2),
            cache_key_format: DATA_USAGE_CACHE_KEY_FORMAT,
            ..Default::default()
        },
        ..Default::default()
    };
    base.replace(
        "ilm-bucket",
        "",
        DataUsageEntry {
            objects: 3,
            size: 48,
            ..Default::default()
        },
    );

    let options = DataUsageCacheReuseOptions {
        require_source: true,
        tier_registry_generation: Some(2),
        checkpoint_identity: Some(identity),
        checkpoint_plan_digest: Some(coverage),
        completed_checkpoint_cycle_floor: Some(ScannerPublicationFloor::Published(7)),
        has_active_lifecycle: false,
    };

    for (label, with_lifecycle, with_hourly, option_has_active_lifecycle) in [
        ("standard_lifecycle", Some(active_lifecycle), None, false),
        ("hourly_lifecycle", None, Some(active_hourly), false),
        ("reloaded_hourly_lifecycle_via_option", None, None, true),
    ] {
        let mut case_options = options;
        case_options.has_active_lifecycle = option_has_active_lifecycle;

        let mut handoff_cache = base.clone();
        handoff_cache.info.lifecycle = with_lifecycle.clone();
        handoff_cache.info.hourly_lifecycle = with_hourly.clone();
        let handoff =
            current_cache_root_or_prepare_with_generation(&mut handoff_cache, "ilm-bucket", source, 9, 12, plan, case_options);
        assert!(
            matches!(handoff, DataUsageCacheScanState::Prepared { .. }),
            "{label}: unpublished completion across leader handoff must not short-circuit active ILM"
        );

        let mut same_cycle_cache = base.clone();
        same_cycle_cache.info.lifecycle = with_lifecycle;
        same_cycle_cache.info.hourly_lifecycle = with_hourly;
        let same_cycle =
            current_cache_root_or_prepare_with_generation(&mut same_cycle_cache, "ilm-bucket", source, 8, 11, plan, case_options);
        assert!(
            matches!(same_cycle, DataUsageCacheScanState::Current(_)),
            "{label}: same-cycle same-leader retry must reuse current snapshot without thrashing"
        );
    }
}
