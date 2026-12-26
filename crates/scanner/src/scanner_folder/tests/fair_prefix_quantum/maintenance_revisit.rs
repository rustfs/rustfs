// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::*;

tokio::task_local! {
    static RULE_EVALUATIONS: std::cell::RefCell<Vec<String>>;
}

pub(in crate::scanner_folder) fn record_rule_evaluation(object: &str) {
    let _ = RULE_EVALUATIONS.try_with(|seen| seen.borrow_mut().push(object.to_owned()));
}

fn rule_evaluations(object: &str) -> usize {
    RULE_EVALUATIONS.with(|seen| seen.borrow().iter().filter(|name| name.as_str() == object).count())
}

#[tokio::test]
#[serial]
async fn maintenance_rewind_counts_as_durable_progress_once() {
    let temp = tempfile::tempdir().expect("fixture directory");
    for compact in [false, true] {
        let disk_root = temp.path().join(compact.to_string());
        let walk = async {
            let mut cache = seed_flat_bucket(&disk_root, 40).await;
            cache.info.lifecycle = Some(keep_everything_rule());
            let config = ScannerCycleBudgetConfig {
                max_objects: Some(6),
                ..Default::default()
            };
            for _ in 0..2 {
                let round = scan_one_restart_round(&disk_root, cache, config).await;
                assert!(!round.finished);
                cache = round.outcome;
            }
            let compacted_objects = |cache: &DataUsageCache| {
                cache
                    .info
                    .scan_directory_work
                    .iter()
                    .find(|receipt| receipt.parent() == "bucket")
                    .and_then(|receipt| receipt.display_usage(&cache.info))
                    .map_or(0, |(_, usage, _)| usage.objects)
            };
            let previous_objects = compacted_objects(&cache);
            let previous_frontier = cache.validated_scan_frontier().map(str::to_owned);
            let previous = cache.durable_scan_progress();
            cache.info.scan_progress.as_mut().expect("active sweep").requested_plan = crate::DataUsageScanPlanDigest([90; 32]);
            let result = scan_one_restart_round(
                &disk_root,
                cache,
                ScannerCycleBudgetConfig {
                    max_objects: Some(2),
                    ..Default::default()
                },
            )
            .await;
            assert!(!result.finished);
            if compact {
                assert!(previous_objects > 6, "fixture must hold a later subtotal");
                assert!(compacted_objects(&result.outcome) < previous_objects);
            } else {
                let before = previous_frontier.as_deref().expect("old linked frontier");
                let after = result.outcome.validated_scan_frontier().expect("rewound linked frontier");
                assert!(
                    after != before && crate::data_usage_define::scan_frontier_covers_path(after, before),
                    "the new frontier {after} must precede {before}"
                );
            }
            let rewound = result.outcome.durable_scan_progress();
            assert!(
                rewound.advanced_from(&previous),
                "compact={compact}: the saved rewind must earn a turn and survive shutdown: {previous:?} -> {rewound:?}"
            );
            assert!(!previous.advanced_from(&rewound), "a pre-rewind position cannot displace the revisit");
            assert!(!rewound.advanced_from(&rewound), "the same rewind cannot earn a second turn");
        };
        if compact {
            crate::scanner_folder::TEST_FORCE_COMPACTION_WIDTH.scope(16, walk).await;
        } else {
            walk.await;
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial]
async fn late_mutation_keeps_a_compacted_revisit_without_a_linked_frontier() {
    use super::super::checkpoint_fixture::write_checkpoint_object;
    let temp = tempfile::tempdir().expect("fixture directory");
    let root = temp.path().join("disk");
    let walk = async {
        let mut cache = seed_flat_bucket(&root, 40).await;
        cache.info.lifecycle = Some(keep_everything_rule());
        let first = scan_one_restart_round(
            &root,
            cache,
            ScannerCycleBudgetConfig {
                max_objects: Some(6),
                ..Default::default()
            },
        )
        .await;
        assert!(!first.finished);
        assert!(!first.outcome.info.scan_directory_work.is_empty());
        assert!(first.outcome.validated_scan_frontier().is_none());
        assert_eq!(rule_evaluations("object-0000"), 1);
        write_checkpoint_object(&root, "object-0000", &[(Some(Uuid::from_u128(1)), 11)]).await;
        let bucket = root.join("bucket");
        let second = BEFORE_VERIFY_CURRENT_HOOK
            .scope(
                std::cell::RefCell::new(Some((
                    "bucket".to_owned(),
                    Box::new(move || {
                        std::fs::File::open(bucket)
                            .expect("open fixture bucket")
                            .set_modified(std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000))
                            .expect("change directory stamp at verification");
                    }),
                ))),
                scan_one_restart_round(&root, first.outcome, Default::default()),
            )
            .await;
        assert!(!second.finished);
        assert_eq!(rule_evaluations("object-0000"), 1, "the pre-mutation subtotal was reused");
        assert!(second.outcome.completed_bucket_observation().is_none());
        assert!(second.outcome.has_validated_directory_position());
        let third = scan_one_restart_round(&root, second.outcome, Default::default()).await;
        let observed = third
            .outcome
            .completed_bucket_observation()
            .expect("the mixed revisit completed");
        assert_eq!((observed.entry.objects, observed.entry.size), (40, 50));
        assert_eq!(rule_evaluations("object-0000"), 2);
    };
    crate::scanner_folder::TEST_FORCE_COMPACTION_WIDTH
        .scope(16, RULE_EVALUATIONS.scope(Default::default(), walk))
        .await;
}

/// Active rules revisit the counted prefix once when a sweep becomes mixed.
/// Every later turn, in this process or another, continues from there.
#[tokio::test]
#[serial]
async fn mixed_sweep_revisits_active_maintenance_rules_once() {
    use super::super::checkpoint_fixture::write_checkpoint_object;
    const WIDTH: usize = 40;
    let lifecycle = keep_everything_rule();
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    let temp = tempfile::tempdir().expect("fixture directory");
    for (compact, restart, write_every_turn) in [
        (false, false, true),
        (false, true, true),
        (true, false, true),
        (true, true, true),
        (false, true, false),
        (true, true, false),
    ] {
        let case = format!("compact={compact} restart={restart} write_every_turn={write_every_turn}");
        let disk_root = temp.path().join(&case);
        let walk = async {
            let mut cache = seed_flat_bucket(&disk_root, WIDTH).await;
            cache.info.lifecycle = Some(lifecycle.clone());
            assert!(has_active_maintenance_rules(&cache.info, ""));
            let kept = open_fixture_disk(&disk_root).await;
            let mut observed = None;
            for turn in 0..14_u8 {
                if turn == 1 {
                    // Counted before the sweep became mixed, then overwritten.
                    write_checkpoint_object(&disk_root, "object-0000", &[(Some(Uuid::from_u128(1)), 11)]).await;
                }
                if turn == 1 || (turn > 1 && write_every_turn) {
                    let progress = cache.info.scan_progress.as_mut().expect("active sweep");
                    progress.requested_plan = crate::DataUsageScanPlanDigest([100 + turn; 32]);
                }
                let disk = if restart {
                    open_fixture_disk(&disk_root).await
                } else {
                    kept.clone()
                };
                let parent = CancellationToken::new();
                let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, config);
                let result = scan_data_folder(
                    budget.token(),
                    budget,
                    vec![disk.clone()],
                    disk,
                    cache,
                    None,
                    HealScanMode::Normal,
                    SCANNER_SLEEPER.clone(),
                )
                .await;
                let Err(ScannerError::PartialCache(partial)) = result else {
                    panic!("{case}: turn {turn} must not certify a mixed sweep: {result:?}");
                };
                cache = DataUsageCache::unmarshal(&partial.marshal_msg().expect("persist partial")).expect("reload partial");
                assert_eq!(
                    cache.info.scan_maintenance_revisited,
                    turn > 0 && cache.has_scan_position(),
                    "{case}: turn {turn}"
                );
                if let Some(observation) = cache.completed_bucket_observation() {
                    observed = Some((observation.entry.objects, observation.entry.size));
                    break;
                }
            }
            assert_eq!(observed, Some((WIDTH, WIDTH + 10)), "{case}: the sweep must finish and see the overwrite");
        };
        if compact {
            crate::scanner_folder::TEST_FORCE_COMPACTION_WIDTH.scope(16, walk).await;
        } else {
            walk.await;
        }
    }
}

fn keep_everything_rule() -> Arc<rustfs_gateway_types::persistence::PersistedLifecycleConfiguration> {
    use rustfs_gateway_types::persistence::{
        PersistedLifecycleConfiguration, PersistedLifecycleExpiration, PersistedLifecycleFilter, PersistedLifecycleRule,
    };
    Arc::new(PersistedLifecycleConfiguration {
        rules: vec![PersistedLifecycleRule {
            id: Some("keep".to_string()),
            status: "Enabled".to_string(),
            filter: Some(PersistedLifecycleFilter::default()),
            expiration: Some(PersistedLifecycleExpiration {
                days: Some(3650),
                ..Default::default()
            }),
            abort_incomplete_multipart_upload: None,
            del_marker_expiration: None,
            noncurrent_version_expiration: None,
            noncurrent_version_transitions: None,
            prefix: None,
            transitions: None,
        }],
        ..Default::default()
    })
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial]
async fn linked_maintenance_keeps_late_mutation_pending_after_reusing_an_earlier_child() {
    use super::super::checkpoint_fixture::write_checkpoint_object;
    let temp = tempfile::tempdir().expect("fixture directory");
    let root = temp.path().join("disk");
    RULE_EVALUATIONS
        .scope(Default::default(), async {
            let mut cache = seed_flat_bucket(&root, 0).await;
            cache.info.lifecycle = Some(keep_everything_rule());
            let registry = crate::runtime_tier_registry_for_cycle(cache.info.next_cycle, cache.info.leader_epoch).await;
            cache
                .info
                .scan_identity
                .as_mut()
                .expect("fixture identity")
                .tier_registry_generation = registry.generation;
            cache.info.tier_registry_generation = Some(registry.generation);
            write_checkpoint_object(&root, "a/0000", &[(Some(Uuid::from_u128(1)), 1)]).await;
            for index in 0..12_u128 {
                write_checkpoint_object(&root, &format!("z/{index:04}"), &[(Some(Uuid::from_u128(index + 2)), 1)]).await;
            }
            let config = ScannerCycleBudgetConfig {
                max_objects: Some(6),
                ..Default::default()
            };
            let first = scan_one_restart_round(&root, cache, config).await;
            assert!(!first.finished);
            assert!(first.outcome.validated_scan_frontier().is_some());
            assert!(!crate::scanner_folder::is_mixed_sweep(&first.outcome.info));
            assert_eq!(rule_evaluations("a/0000"), 1);
            write_checkpoint_object(&root, "a/0000", &[(Some(Uuid::from_u128(1)), 11)]).await;
            let marker = root.join("bucket/transient-empty-directory");
            let second = BEFORE_VERIFY_CURRENT_HOOK
                .scope(
                    std::cell::RefCell::new(Some((
                        "bucket".to_owned(),
                        Box::new(move || std::fs::create_dir(marker).expect("change the stamp after reusing the earlier child")),
                    ))),
                    scan_one_restart_round(&root, first.outcome, Default::default()),
                )
                .await;
            assert!(!second.finished);
            assert_eq!(rule_evaluations("a/0000"), 1, "the earlier child was already reused");
            assert!(second.outcome.completed_bucket_observation().is_none());
            let mut cache = second.outcome;
            assert!(cache.validated_scan_frontier().is_some(), "the next turn must adopt the revisit");
            assert_eq!(
                cache.prepare_bucket_checkpoint(
                    "bucket",
                    cache.info.next_cycle + 1,
                    cache.info.leader_epoch,
                    cache.info.source.expect("fixture source"),
                    cache.info.scan_progress.expect("revisit plan").requested_plan,
                    cache.info.scan_identity.expect("fixture identity"),
                ),
                crate::data_usage_define::DataUsageCachePrepareOutcome::Reused,
            );
            assert!(crate::scanner_folder::is_mixed_sweep(&cache.info));
            let third = scan_one_restart_round(&root, cache, Default::default()).await;
            assert!(!third.finished, "the revisit is still a mixed sweep");
            let observed = third
                .outcome
                .completed_bucket_observation()
                .expect("completed mixed observation");
            assert_eq!((observed.entry.objects, observed.entry.size), (13, 23));
            assert_eq!(rule_evaluations("a/0000"), 2);
        })
        .await;
}

/// The deadline of the first mixed turn can fall before the walk reaches a
/// directory that already holds a subtotal from before the change.
#[tokio::test]
#[serial]
async fn maintenance_revisit_reaches_a_directory_after_an_earlier_deadline() {
    use super::super::checkpoint_fixture::write_checkpoint_object;
    let temp = tempfile::tempdir().expect("fixture directory");
    let root = temp.path().join("disk");
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    let walk = crate::scanner_folder::TEST_FORCE_COMPACTION_WIDTH.scope(16, async {
        let mut cache = seed_flat_bucket(&root, 0).await;
        cache.info.lifecycle = Some(keep_everything_rule());
        for index in 0..10_u128 {
            write_checkpoint_object(&root, &format!("a/{index:04}"), &[(Some(Uuid::from_u128(index + 1)), 1)]).await;
        }
        for index in 0..40_u128 {
            write_checkpoint_object(&root, &format!("w/{index:04}"), &[(Some(Uuid::from_u128(index + 100)), 1)]).await;
        }
        let covered = |cache: &DataUsageCache| {
            cache
                .info
                .scan_directory_work
                .iter()
                .any(|work| work.covers_bound_path(&cache.info, "bucket/w/0000"))
        };
        for _ in 0..8 {
            cache = scan_one_restart_round(&root, cache, config).await.outcome;
            if covered(&cache) {
                break;
            }
        }
        assert!(covered(&cache), "the later directory must hold a subtotal");
        write_checkpoint_object(&root, "w/0000", &[(Some(Uuid::from_u128(100)), 11)]).await;
        cache.info.scan_progress.as_mut().expect("active sweep").requested_plan = crate::DataUsageScanPlanDigest([90; 32]);
        assert!(rule_evaluations("w/0000") > 0);
        RULE_EVALUATIONS.with(|seen| seen.take());
        // Earlier siblings are counted again while a compacted directory is active.
        for _ in 0..40 {
            cache = scan_one_restart_round(&root, cache, config).await.outcome;
            if let Some(observation) = cache.completed_bucket_observation() {
                assert_eq!((observation.entry.objects, observation.entry.size), (50, 60));
                // The object at a budget boundary is evaluated again by the next turn.
                let evaluated = rule_evaluations("w/0000");
                assert!(
                    (1..=2).contains(&evaluated),
                    "one more pass after the change, evaluated {evaluated} times"
                );
                return;
            }
        }
        panic!("the mixed sweep did not finish");
    });
    RULE_EVALUATIONS.scope(Default::default(), walk).await;
}

/// Each replica owns its position, so each owes its own revisit.
#[tokio::test]
#[serial]
async fn maintenance_revisit_is_owed_by_each_replica() {
    use super::super::checkpoint_fixture::write_checkpoint_object;
    let temp = tempfile::tempdir().expect("fixture directory");
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    for compact in [false, true] {
        let a = temp.path().join(format!("a-{compact}"));
        let b = temp.path().join(format!("b-{compact}"));
        let walk = async {
            let mut cache = seed_flat_bucket(&a, 40).await;
            seed_flat_bucket(&b, 40).await;
            cache.info.lifecycle = Some(keep_everything_rule());
            cache = scan_one_replica_round(&a, Some(&b), cache, config).await.outcome;
            cache = scan_one_replica_round(&b, Some(&a), cache, config).await.outcome;
            for root in [&a, &b] {
                write_checkpoint_object(root, "object-0000", &[(Some(Uuid::from_u128(1)), 11)]).await;
            }
            cache.info.scan_progress.as_mut().expect("active sweep").requested_plan = crate::DataUsageScanPlanDigest([90; 32]);
            assert_eq!(
                rule_evaluations("object-0000"),
                2,
                "compact={compact}: both replicas counted it before the change"
            );
            cache = scan_one_replica_round(&a, Some(&b), cache, config).await.outcome;
            assert_eq!(
                rule_evaluations("object-0000"),
                3,
                "compact={compact}: the first replica owes its own pass"
            );
            for _ in 0..14 {
                cache = scan_one_replica_round(&b, Some(&a), cache, config).await.outcome;
                if let Some(observation) = cache.completed_bucket_observation() {
                    assert_eq!((observation.entry.objects, observation.entry.size), (40, 50), "compact={compact}");
                    assert_eq!(
                        rule_evaluations("object-0000"),
                        4,
                        "compact={compact}: each replica applies the rules once more"
                    );
                    return;
                }
            }
            panic!("compact={compact}: the second replica did not finish");
        };
        let walk = RULE_EVALUATIONS.scope(Default::default(), walk);
        if compact {
            crate::scanner_folder::TEST_FORCE_COMPACTION_WIDTH.scope(16, walk).await;
        } else {
            walk.await;
        }
    }
}
