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
async fn maintenance_revisit_zero_work_keeps_the_saved_checkpoint() {
    use rustfs_concurrency::adaptive::NodeAdmission;

    let temp = tempfile::tempdir().expect("fixture directory");
    let root = temp.path().join("disk");
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    let mut cache = seed_flat_bucket(&root, 24).await;
    cache.info.lifecycle = Some(keep_everything_rule());
    for _ in 0..2 {
        cache = scan_one_restart_round(&root, cache, config).await.outcome;
    }
    cache.info.scan_progress.as_mut().expect("active sweep").requested_plan = crate::DataUsageScanPlanDigest([91; 32]);
    let frontier = cache.validated_scan_frontier().expect("saved frontier").to_owned();
    assert!(!cache.info.scan_directory_work.is_empty(), "fixture must carry a saved listing");
    let before = cache.durable_scan_progress();
    let before_objects = cache.checked_flatten("bucket").expect("saved tree").objects;
    let before_revisit = cache.info.scan_maintenance_revisit;

    let disk = open_fixture_disk(&root).await;
    let scan = |cache, config| {
        let budget = ScannerCycleBudget::new_with_progress_tracking(&CancellationToken::new(), config);
        scan_data_folder(
            budget.token(),
            budget,
            vec![disk.clone()],
            disk.clone(),
            cache,
            None,
            HealScanMode::Normal,
            SCANNER_SLEEPER.clone(),
        )
    };
    for resource_deferred in [false, true] {
        let stopped = if resource_deferred {
            let gate = NodeAdmission::new(std::num::NonZeroU16::MIN);
            crate::workload_admission::TEST_SCANNER_NODE_ADMISSION
                .scope(gate, scan(cache.clone(), config))
                .await
        } else {
            scan(
                cache.clone(),
                ScannerCycleBudgetConfig {
                    max_directories: Some(0),
                    ..Default::default()
                },
            )
            .await
        };
        let Err(ScannerError::PartialCache(paused)) = stopped else {
            panic!("interruption must preserve the saved checkpoint: {stopped:?}");
        };
        assert_eq!(paused.info.scan_resource_deferred, resource_deferred);
        assert_eq!(paused.validated_scan_frontier(), Some(frontier.as_str()), "no work ran");
        assert_eq!(paused.checked_flatten("bucket").expect("saved tree retained").objects, before_objects);
        assert_eq!(paused.info.scan_maintenance_revisit, before_revisit);
        assert!(!paused.durable_scan_progress().advanced_from(&before), "no turn credit");
        let round = scan_one_restart_round(&root, *paused, config).await;
        assert!(round.outcome.info.scan_maintenance_revisit.rewinds() > before_revisit.rewinds());
        assert!(round.outcome.durable_scan_progress().advanced_from(&before));
    }
}

#[tokio::test]
#[serial]
async fn maintenance_revisit_keeps_the_reused_prefix_when_the_next_child_stops() {
    use super::super::checkpoint_fixture::write_checkpoint_object;

    let temp = tempfile::tempdir().expect("fixture directory");
    let root = temp.path().join("disk");
    let mut cache = seed_flat_bucket(&root, 0).await;
    write_checkpoint_object(&root, "a/0000", &[(Some(Uuid::from_u128(1)), 1)]).await;
    for index in 0..16_u128 {
        write_checkpoint_object(&root, &format!("b/{index:04}"), &[(Some(Uuid::from_u128(index + 2)), 1)]).await;
    }
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    cache = scan_one_restart_round(&root, cache, config).await.outcome;
    let mut policy = (*keep_everything_rule()).clone();
    policy.rules[0].filter.as_mut().expect("fixture filter").prefix = Some("b/".into());
    cache.info.lifecycle = Some(Arc::new(policy));
    cache.info.scan_progress.as_mut().expect("active sweep").requested_plan = crate::DataUsageScanPlanDigest([92; 32]);
    assert!(
        cache
            .validated_scan_frontier()
            .expect("saved frontier")
            .starts_with("bucket/b/")
    );
    let before = cache.durable_scan_progress();

    let partial = scan_one_restart_round(
        &root,
        cache,
        ScannerCycleBudgetConfig {
            max_directories: Some(2),
            ..Default::default()
        },
    )
    .await;
    assert!(!partial.finished);
    assert_eq!(
        partial.outcome.validated_scan_frontier(),
        Some("bucket/a"),
        "reused coverage precedes the stopped child"
    );
    let paused = partial.outcome.durable_scan_progress();
    assert!(paused.advanced_from(&before), "the rewind must be persistable");
    let resumed = scan_one_restart_round(&root, partial.outcome, config).await;
    assert!(
        resumed.outcome.durable_scan_progress().advanced_from(&paused),
        "resume must earn the next turn"
    );
}

#[tokio::test]
#[serial]
async fn maintenance_revisit_compacted_zero_work_retains_subtotal() {
    use super::super::checkpoint_fixture::write_checkpoint_object;

    let temp = tempfile::tempdir().expect("fixture directory");
    let root = temp.path().join("disk");
    crate::scanner_folder::TEST_FORCE_COMPACTION_WIDTH
        .scope(16, async {
            let mut cache = seed_flat_bucket(&root, 0).await;
            write_checkpoint_object(&root, "a/0000", &[(None, 1)]).await;
            for index in 0..40 {
                write_checkpoint_object(&root, &format!("b/{index:04}"), &[(None, 1)]).await;
            }
            let subtotal = |cache: &DataUsageCache| {
                cache
                    .info
                    .scan_directory_work
                    .iter()
                    .find(|receipt| receipt.parent() == "bucket/b")
                    .and_then(|receipt| receipt.display_usage(&cache.info))
                    .map(|(_, usage, _)| usage.objects)
            };
            let disk = open_fixture_disk(&root).await;
            let scan = |cache, config| {
                let budget = ScannerCycleBudget::new_with_progress_tracking(&CancellationToken::new(), config);
                scan_data_folder(
                    budget.token(),
                    budget,
                    vec![disk.clone()],
                    disk.clone(),
                    cache,
                    None,
                    HealScanMode::Normal,
                    SCANNER_SLEEPER.clone(),
                )
            };
            let config = ScannerCycleBudgetConfig {
                max_objects: Some(6),
                ..Default::default()
            };
            for _ in 0..5 {
                let Err(ScannerError::PartialCache(partial)) = scan(cache, config).await else {
                    panic!("the fixture must stop inside b");
                };
                cache = *partial;
                if subtotal(&cache).is_some_and(|objects| objects > 2) {
                    break;
                }
            }
            let saved = subtotal(&cache)
                .filter(|&objects| objects > 2)
                .expect("b has a compacted subtotal");
            assert_eq!(cache.checked_flatten("bucket/a").expect("completed sibling").objects, 1);
            cache
                .seal_scan_frontier(Some("bucket/a"))
                .expect("seal the completed sibling");

            let mut policy = (*keep_everything_rule()).clone();
            policy.rules[0].filter.as_mut().expect("fixture filter").prefix = Some("b/".into());
            cache.info.lifecycle = Some(Arc::new(policy));
            cache.info.scan_progress.as_mut().expect("active sweep").requested_plan = crate::DataUsageScanPlanDigest([97; 32]);
            let before = cache.durable_scan_progress();
            let Err(ScannerError::PartialCache(paused)) = scan(
                cache,
                ScannerCycleBudgetConfig {
                    max_directories: Some(2),
                    ..Default::default()
                },
            )
            .await
            else {
                panic!("the second turn must stop before b counts any children");
            };
            assert_eq!(subtotal(&paused), Some(saved), "a no-work rewind must not erase the subtotal");
            assert!(!paused.durable_scan_progress().advanced_from(&before));
            let Err(ScannerError::PartialCache(resumed)) = scan(
                *paused,
                ScannerCycleBudgetConfig {
                    max_objects: Some(2),
                    ..Default::default()
                },
            )
            .await
            else {
                panic!("the next turn must resume the pending revisit");
            };
            assert_eq!(subtotal(&resumed), Some(1), "the warm resume must recount from the start of b");
            assert!(resumed.durable_scan_progress().advanced_from(&before));
        })
        .await;
}

#[tokio::test]
async fn maintenance_revisit_can_replace_an_active_raw_only_position_once() {
    fn raw(parent: &str) -> RawEnumerationPageIndex {
        let mut index = RawEnumerationPageIndex::new(parent, 1).expect("page owner");
        index
            .ingest_partial_owner_entries(["entry".to_owned()], 1, 0)
            .expect("stage an entry");
        index
            .commit_building_page(index.generation().expect("staged generation"))
            .expect("commit the raw page");
        index
    }

    let temp = tempfile::tempdir().expect("fixture directory");
    let mut cache = seed_flat_bucket(&temp.path().join("disk"), 0).await;
    cache.info.scan_directory_source = Some("active".into());
    cache.info.scan_raw_enumeration_page_index = Some(raw("bucket/b"));
    let policies = |value| MaintenancePolicies {
        lifecycle: MaintenancePolicy::Active(crate::DataUsageScanPlanDigest([value; 32])),
        ..Default::default()
    };
    assert!(cache.info.scan_maintenance_revisit.record(policies(1)));
    let before = cache.durable_scan_progress();
    assert!(cache.info.scan_maintenance_revisit.record(policies(2)));
    assert!(
        !cache.durable_scan_progress().advanced_from(&before),
        "the unchanged old raw page is not a new rewind"
    );
    cache.info.scan_raw_enumeration_page_index = Some(raw("bucket/a"));
    let rewound = cache.durable_scan_progress();
    assert!(
        rewound.advanced_from(&before),
        "new raw work on the same source earns a turn without a frontier"
    );
    assert!(!rewound.advanced_from(&rewound), "same receipt is not a second turn");
    assert!(!before.advanced_from(&rewound), "the old receipt cannot replace the new pass");
    cache.info.scan_directory_source = Some("other".into());
    assert!(
        !cache.durable_scan_progress().advanced_from(&before),
        "raw pages on another source cannot replace the old pass"
    );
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

#[tokio::test]
#[serial]
async fn maintenance_revisit_rewinds_for_a_second_policy_in_the_same_sweep() {
    let temp = tempfile::tempdir().expect("fixture directory");
    for compact in [false, true] {
        let root = temp.path().join(compact.to_string());
        let walk = async {
            let mut cache = seed_flat_bucket(&root, 40).await;
            let initial = keep_everything_rule();
            cache.info.lifecycle = Some(initial.clone());
            let config = ScannerCycleBudgetConfig {
                max_objects: Some(6),
                ..Default::default()
            };
            cache = scan_one_restart_round(&root, cache, config).await.outcome;
            cache.info.scan_progress.as_mut().expect("active sweep").requested_plan = crate::DataUsageScanPlanDigest([90; 32]);
            cache = scan_one_restart_round(&root, cache, config).await.outcome;
            cache = scan_one_restart_round(&root, cache, config).await.outcome;
            assert_eq!(rule_evaluations("object-0000"), 2, "the first mixed pass evaluated the early prefix once");
            let before = cache.durable_scan_progress();

            let mut changed = (*initial).clone();
            let mut rule = changed.rules[0].clone();
            rule.id = Some("new-early-prefix".into());
            rule.filter.as_mut().expect("fixture filter").prefix = Some("object-0000".into());
            changed.rules.push(rule);
            cache.info.lifecycle = Some(Arc::new(changed));
            cache = scan_one_restart_round(
                &root,
                cache,
                ScannerCycleBudgetConfig {
                    max_objects: Some(2),
                    ..Default::default()
                },
            )
            .await
            .outcome;
            assert_eq!(
                rule_evaluations("object-0000"),
                3,
                "the new policy must evaluate the early prefix in this sweep"
            );
            let after = cache.durable_scan_progress();
            assert!(after.advanced_from(&before), "the second rewind can be saved");
            assert!(!before.advanced_from(&after), "a pre-rewind position cannot replace the new pass");

            for turn in 0..12 {
                cache.info.scan_progress.as_mut().expect("active sweep").requested_plan =
                    crate::DataUsageScanPlanDigest([100 + turn; 32]);
                cache = scan_one_restart_round(&root, cache, config).await.outcome;
                if cache.completed_bucket_observation().is_some() {
                    assert_eq!(rule_evaluations("object-0000"), 3, "unchanged rules must not rewind again");
                    return;
                }
            }
            panic!("compact={compact}: the second revisit did not finish");
        };
        let walk = RULE_EVALUATIONS.scope(Default::default(), walk);
        if compact {
            TEST_FORCE_COMPACTION_WIDTH.scope(16, walk).await;
        } else {
            walk.await;
        }
    }
}

#[test]
fn maintenance_lifecycle_fingerprint_preserves_legacy_dates() {
    use rustfs_gateway_types::persistence::parse_lifecycle_legacy_dates;

    let fingerprint = |expiry: &str, transition: &str| {
        let xml = format!(
            "<LifecycleConfiguration><Rule><ID>expiry</ID><Status>Enabled</Status>             <Expiration><Date>{expiry}</Date></Expiration>             <Transition><Date>{transition}</Date><StorageClass>WARM</StorageClass></Transition>             </Rule></LifecycleConfiguration>"
        );
        let cache = DataUsageCacheInfo {
            lifecycle: Some(Arc::new(parse_lifecycle_legacy_dates(xml.as_bytes()).expect("read stored rules"))),
            ..Default::default()
        };
        let digest = maintenance_policies(&cache, Default::default()).lifecycle;
        assert!(
            matches!(digest, MaintenancePolicy::Active(_)),
            "fingerprint legacy dates: {expiry}, {transition}"
        );
        digest
    };

    let utc = "2099-01-01t00:00:00.123456Z";
    let offset = "2099-01-01t00:00:00.123456+09:00";
    assert_ne!(fingerprint(utc, utc), fingerprint(offset, utc));
    assert_ne!(fingerprint(utc, utc), fingerprint(utc, offset));
    assert_ne!(fingerprint(utc, offset), fingerprint(offset, utc));
    assert_ne!(fingerprint(utc, utc), fingerprint("2099-01-01t00:00:00.123457Z", utc));
}

#[tokio::test]
#[serial]
async fn maintenance_revisit_bounds_recovery_rewinds_across_restarts() {
    let temp = tempfile::tempdir().expect("fixture directory");
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    let unavailable = MaintenanceUnavailable {
        lifecycle: true,
        ..Default::default()
    };
    for compact in [false, true] {
        let root = temp.path().join(compact.to_string());
        let walk = async {
            let mut cache = seed_flat_bucket(&root, 40).await;
            let policy = keep_everything_rule();
            cache.info.lifecycle = Some(policy.clone());
            cache = scan_one_restart_round(&root, cache, config).await.outcome;
            cache.info.scan_progress.as_mut().expect("active sweep").requested_plan = crate::DataUsageScanPlanDigest([90; 32]);
            cache = scan_one_restart_round(&root, cache, config).await.outcome;

            let before = cache.durable_scan_progress();
            cache.info.lifecycle = None;
            cache = scan_one_replica_round_with_policy_reads(&root, None, cache, config, unavailable)
                .await
                .outcome;
            assert!(
                cache.durable_scan_progress().advanced_from(&before),
                "a failed policy read does not rewind or stop accounting"
            );
            assert_eq!(rule_evaluations("object-0000"), 2);

            cache.info.lifecycle = Some(policy.clone());
            cache = scan_one_restart_round(&root, cache, config).await.outcome;
            assert_eq!(rule_evaluations("object-0000"), 3, "the first recovery revisits unchecked coverage");

            cache.info.lifecycle = None;
            cache = scan_one_replica_round_with_policy_reads(&root, None, cache, config, unavailable)
                .await
                .outcome;
            cache.info.lifecycle = Some(policy.clone());
            cache = scan_one_restart_round(&root, cache, config).await.outcome;
            assert_eq!(
                rule_evaluations("object-0000"),
                3,
                "another recovery of the same policy cannot rewind the sweep"
            );

            let mut changed = (*policy).clone();
            changed.rules[0].id = Some("new-policy".into());
            let changed = Arc::new(changed);
            cache.info.lifecycle = Some(changed.clone());
            cache = scan_one_restart_round(&root, cache, config).await.outcome;
            assert_eq!(rule_evaluations("object-0000"), 4, "actual policy changes still get a revisit");

            for turn in 0..12 {
                let reads = if turn % 2 == 0 {
                    cache.info.lifecycle = None;
                    unavailable
                } else {
                    cache.info.lifecycle = Some(changed.clone());
                    MaintenanceUnavailable::default()
                };
                cache = scan_one_replica_round_with_policy_reads(&root, None, cache, config, reads)
                    .await
                    .outcome;
                if let Some(observation) = cache.completed_bucket_observation() {
                    assert_eq!(observation.entry.objects, 40);
                    assert_eq!(rule_evaluations("object-0000"), 4, "repeated failures must not restart the new pass");
                    return;
                }
            }
            panic!("compact={compact}: repeated policy read failures kept the mixed sweep open");
        };
        let walk = RULE_EVALUATIONS.scope(Default::default(), walk);
        if compact {
            TEST_FORCE_COMPACTION_WIDTH.scope(16, walk).await;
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
                    !cache.info.scan_maintenance_revisit.is_empty(),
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
            let before = first.outcome.durable_scan_progress();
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
            let after = second.outcome.durable_scan_progress();
            assert!(
                after.advanced_from(&before),
                "the late revisit must survive the shutdown progress check: {before:?} -> {after:?}"
            );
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
            cache = scan_one_replica_round(&b, Some(&a), cache, config).await.outcome;
            assert_eq!(rule_evaluations("object-0000"), 4, "each replica has applied the first policy");

            let mut updated = (*keep_everything_rule()).clone();
            updated.rules[0].id = Some("updated-policy".into());
            cache.info.lifecycle = Some(Arc::new(updated));
            cache = scan_one_replica_round(&a, Some(&b), cache, config).await.outcome;
            assert_eq!(rule_evaluations("object-0000"), 5, "the first replica must revisit under the new policy");
            for _ in 0..14 {
                cache = scan_one_replica_round(&b, Some(&a), cache, config).await.outcome;
                if let Some(observation) = cache.completed_bucket_observation() {
                    assert_eq!((observation.entry.objects, observation.entry.size), (40, 50), "compact={compact}");
                    assert_eq!(
                        rule_evaluations("object-0000"),
                        6,
                        "compact={compact}: each replica applies the new rules once more"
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
