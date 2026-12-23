// Copyright 2026 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::*;
use rustfs_utils::path::path_join_buf;

#[tokio::test]
#[serial]
async fn exhausted_budget_still_proves_peer_movement_without_namespace_authority() {
    let (_temp_dir, store) = setup_scanner_cycle_store_with_pool_count(true, 2).await;
    let pending = ecstore_hold_namespace_commit(store.as_ref());
    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default());
    budget.cancel_for_runtime();
    let generation = store.scanner_data_movement_generation();
    let result = ScannerCycleResult::new(ScannerCycleStatus::Incomplete, None).with_remote_publication_lease_targets(vec![(
        "peer".into(),
        "session".into(),
        generation,
    )]);
    let plan = ScannerCyclePublicationPlan::for_result(&result);
    let calls = AtomicUsize::new(0);

    let proof = plan
        .await_leases(&ctx, &budget, 352, |observational| {
            calls.fetch_add(1, Ordering::Relaxed);
            store.acquire_scanner_publication_lease_with_purpose(generation, Duration::from_secs(60), observational)
        })
        .await;
    let ScannerPublicationProofWait::Ready((token, admitted_generation)) = proof else {
        panic!("a stopped walk must still prove peer movement while the leader context is alive");
    };
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(!ctx.is_cancelled());
    store
        .validate_scanner_publication_lease_with_purpose(token, admitted_generation, true)
        .await
        .expect("progress must retain a movement-only lease");
    assert!(
        store
            .validate_scanner_publication_lease_with_purpose(token, admitted_generation, false)
            .await
            .is_err(),
        "the lease must not authorize an authoritative snapshot"
    );
    assert!(store.release_scanner_publication_lease(token).await);

    let stale = plan
        .await_leases(&ctx, &budget, 352, |observational| {
            store.acquire_scanner_publication_lease_with_purpose(generation + 1, Duration::from_secs(60), observational)
        })
        .await;
    assert!(matches!(stale, ScannerPublicationProofWait::Rejected(_)));
    drop(pending);

    store.pool_meta.write().await.pools[0].decommission = Some(crate::storage_api::owner::EcstorePoolDecommissionInfo {
        failed: true,
        ..Default::default()
    });
    assert!(store.scanner_data_movement_pause_status().await.paused);
    let current_generation = store.scanner_data_movement_generation();
    let moving = plan
        .await_leases(&ctx, &budget, 352, |observational| {
            store.acquire_scanner_publication_lease_with_purpose(current_generation, Duration::from_secs(60), observational)
        })
        .await;
    assert!(
        matches!(moving, ScannerPublicationProofWait::Rejected(error) if error.to_string().contains("blocked by data movement"))
    );
}

#[tokio::test]
async fn emitted_updates_keep_owner_authority_during_budget_drain() {
    for (status, expected_plan) in [
        (ScannerCycleStatus::Complete, ScannerCyclePublicationPlan::Authoritative),
        (ScannerCycleStatus::Incomplete, ScannerCyclePublicationPlan::Observational),
        (ScannerCycleStatus::Superseded, ScannerCyclePublicationPlan::Observational),
        (
            ScannerCycleStatus::Deferred(ScannerCycleDeferReason::ActivityBaselineUnavailable),
            ScannerCyclePublicationPlan::Observational,
        ),
        (
            ScannerCycleStatus::Deferred(ScannerCycleDeferReason::DataMovement),
            ScannerCyclePublicationPlan::Authoritative,
        ),
    ] {
        let result = ScannerCycleResult::new(status, None).with_usage_update_emitted(true);
        let plan = ScannerCyclePublicationPlan::for_result(&result);
        assert_eq!(plan, expected_plan);
        let ctx = CancellationToken::new();
        let budget = ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default());
        let ready = plan
            .await_leases(&ctx, &budget, 352, |observational| async move { Ok::<_, String>(observational) })
            .await;
        assert!(matches!(ready, ScannerPublicationProofWait::Ready(observational) if observational == plan.is_observational()));
        budget.cancel_for_runtime();
        let calls = AtomicUsize::new(0);
        let drained = plan
            .await_leases(&ctx, &budget, 352, |_| {
                calls.fetch_add(1, Ordering::Relaxed);
                async { Ok::<(), String>(()) }
            })
            .await;
        assert!(matches!(drained, ScannerPublicationProofWait::Ready(())));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        ctx.cancel();
        let cancelled = plan
            .await_leases(&ctx, &budget, 352, |_| async { Ok::<(), String>(()) })
            .await;
        assert!(matches!(cancelled, ScannerPublicationProofWait::Cancelled));
    }
}

#[tokio::test]
async fn progress_proof_honors_parent_cancellation() {
    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default());
    ctx.cancel();
    let calls = AtomicUsize::new(0);
    let proof = ScannerCyclePublicationPlan::ProgressOnly
        .await_leases(&ctx, &budget, 352, |_| {
            calls.fetch_add(1, Ordering::Relaxed);
            async { Ok::<_, String>(()) }
        })
        .await;
    assert!(matches!(proof, ScannerPublicationProofWait::Cancelled));
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn progress_proof_is_bounded_without_a_runtime_budget() {
    for stalled in [false, true] {
        let ctx = CancellationToken::new();
        let budget = ScannerCycleBudget::new(
            &ctx,
            ScannerCycleBudgetConfig {
                max_objects: Some(1),
                ..Default::default()
            },
        );
        budget.record_object_scanned();
        assert!(budget.budget_elapsed());
        let calls = AtomicUsize::new(0);
        let started = Instant::now();
        let proof = ScannerCyclePublicationPlan::ProgressOnly
            .await_leases(&ctx, &budget, 352, |_| {
                calls.fetch_add(1, Ordering::Relaxed);
                async move {
                    if stalled {
                        std::future::pending::<()>().await;
                    }
                    Err::<(), _>("scanner publication lease capacity is exhausted")
                }
            })
            .await;
        assert!(matches!(proof, ScannerPublicationProofWait::Cancelled));
        assert!(calls.load(Ordering::Relaxed) > 0);
        assert_eq!(started.elapsed(), SCANNER_LOCK_LOSS_SHUTDOWN_TIMEOUT);
        assert!(!ctx.is_cancelled());
    }
}

#[tokio::test]
#[serial]
async fn coordinator_persists_budget_progress_without_usage_or_dirty_acknowledgement() {
    assert_coordinator_partial_progress(false, None, false).await;
}

#[tokio::test]
#[serial]
async fn coordinator_preserves_checkpoint_when_bucket_identity_is_unavailable() {
    assert_coordinator_partial_progress(false, None, true).await;
}

#[tokio::test]
#[serial]
async fn coordinator_persists_mixed_plan_observation_without_canonical_usage_or_dirty_acknowledgement() {
    assert_coordinator_partial_progress(true, None, false).await;
}

#[tokio::test]
#[serial]
async fn coordinator_partial_progress_requires_successful_cycle_state_save() {
    for after_commit in [false, true] {
        assert_coordinator_partial_progress(true, Some(after_commit), false).await;
    }
}

async fn assert_coordinator_partial_progress(resume_mixed_plan: bool, fail_cycle_save: Option<bool>, block_identity_read: bool) {
    crate::scanner_io::clear_dirty_usage_buckets_for_tests();
    let (_temp_dir, store) = setup_scanner_cycle_store().await;
    let bucket = "scanner-budget-progress";
    store
        .make_bucket(bucket, &crate::storage_api::scan::MakeBucketOptions::default())
        .await
        .expect("fixture bucket");
    for object in ["first", "second", "third"] {
        store.pools[0].disk_set[0]
            .put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(b"value".to_vec()),
                &ObjectOptions {
                    write_completion: WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("fixture object");
    }
    crate::scanner_io::record_dirty_usage_bucket(bucket);
    let dirty_before = crate::scanner_io::dirty_usage_buckets_for_tests();
    let baseline = read_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str())
        .await
        .expect("usage baseline");
    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &ctx,
        ScannerCycleBudgetConfig {
            max_objects: Some(1),
            ..Default::default()
        },
    );
    let mut cycle = CurrentCycle {
        next: 352,
        ..Default::default()
    };
    let mut revision = DataUsageCacheRevision::Missing;
    let outcome = run_data_scanner_cycle_with_budget(
        &ctx,
        &store,
        &mut cycle,
        &mut revision,
        1,
        Arc::clone(&budget),
        ScannerCycleScheduling {
            requires_full_scan: true,
            service_cohort: None,
            scope_retry: None,
        },
    )
    .await;
    assert!(matches!(outcome, ScannerCycleOutcome::Partial));
    assert_eq!(budget.reason(), Some(ScannerCycleBudgetReason::Objects));
    let report = global_metrics().report().await;
    assert_eq!(report.last_cycle_partial_reason, "objects");
    assert_eq!(report.last_cycle_partial_stage.as_deref(), Some("object_budget"));
    assert!(budget.progress().0 > 0);
    assert!(budget.cycle_state_persisted());
    assert_eq!(cycle.next, 353);
    assert!(cycle.cycle_completed.is_empty());
    assert!(matches!(revision, DataUsageCacheRevision::Etag(_)));
    let state = read_config(store.clone(), &DATA_USAGE_BLOOM_NAME_PATH)
        .await
        .expect("durable cycle progress");
    let (persisted, epoch) = decode_scanner_cycle_state(&state).expect("valid cycle state");
    assert_eq!(persisted.next, 353);
    assert_eq!(epoch, 1);
    assert_eq!(
        read_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str())
            .await
            .expect("unchanged root"),
        baseline
    );
    assert!(
        read_config(store.clone(), DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str())
            .await
            .is_err()
    );
    assert_eq!(crate::scanner_io::dirty_usage_buckets_for_tests(), dirty_before);

    if block_identity_read {
        let set = store.pools[0].disk_set[0].clone();
        let cache_name = path_join_buf(&[bucket, DATA_USAGE_CACHE_NAME]);
        let mut checkpoint = DataUsageCache::default();
        let revisions = checkpoint
            .load_with_revisions(set.clone(), &cache_name)
            .await
            .expect("load the saved checkpoint before blocking its identity read");
        assert!(checkpoint.info.scan_identity.is_some());
        assert!(checkpoint.has_scan_position());
        let before = serde_json::to_value(&checkpoint).expect("serialize the existing checkpoint");
        let identity_key = path_join_buf(&[crate::BUCKET_META_PREFIX, bucket, ".bucket-incarnation"]);
        let lock = store
            .new_ns_lock(RUSTFS_META_BUCKET, &identity_key)
            .await
            .expect("bucket identity object lock");
        let guard = lock
            .get_write_lock(Duration::from_secs(30))
            .await
            .expect("hold the identity sidecar unavailable to scanner reads");
        let blocked_budget = ScannerCycleBudget::new_with_progress_tracking(
            &ctx,
            ScannerCycleBudgetConfig {
                max_objects: Some(1),
                ..Default::default()
            },
        );
        let blocked_outcome = tokio::time::timeout(
            Duration::from_secs(60),
            run_data_scanner_cycle_with_budget(
                &ctx,
                &store,
                &mut cycle,
                &mut revision,
                1,
                Arc::clone(&blocked_budget),
                ScannerCycleScheduling {
                    requires_full_scan: true,
                    service_cohort: None,
                    scope_retry: None,
                },
            ),
        )
        .await
        .expect("blocked identity reads must finish within the existing acquisition bounds");
        assert_eq!(
            blocked_outcome,
            ScannerCycleOutcome::Failed,
            "no verified bucket work must not publish a cycle"
        );
        assert_eq!(blocked_budget.progress().0, 0, "unverified identity must not start a legacy rebuild");
        let after_revisions = checkpoint
            .load_with_revisions(set, &cache_name)
            .await
            .expect("reload the retained checkpoint while only the identity object is locked");
        assert_eq!(after_revisions, revisions, "unavailable identity must not overwrite saved progress");
        assert_eq!(serde_json::to_value(&checkpoint).expect("serialize retained checkpoint"), before);
        assert_eq!(crate::scanner_io::dirty_usage_buckets_for_tests(), dirty_before);
        drop(guard);

        let recovery_budget = ScannerCycleBudget::new_with_progress_tracking(
            &ctx,
            ScannerCycleBudgetConfig {
                max_objects: Some(1),
                ..Default::default()
            },
        );
        let recovered = run_data_scanner_cycle_with_budget(
            &ctx,
            &store,
            &mut cycle,
            &mut revision,
            1,
            Arc::clone(&recovery_budget),
            ScannerCycleScheduling {
                requires_full_scan: true,
                service_cohort: None,
                scope_retry: None,
            },
        )
        .await;
        assert_eq!(
            recovered,
            ScannerCycleOutcome::Partial,
            "the same checkpoint must resume after identity reads recover"
        );
        assert_eq!(recovery_budget.progress().0, 1);
        checkpoint
            .load(store.pools[0].disk_set[0].clone(), &cache_name)
            .await
            .expect("reload resumed progress");
        assert!(checkpoint.info.scan_identity.is_some());
        assert!(checkpoint.has_scan_position());
        assert_eq!(crate::scanner_io::dirty_usage_buckets_for_tests(), dirty_before);
    }

    if resume_mixed_plan {
        let set = store.pools[0].disk_set[0].clone();
        let cache_name = path_join_buf(&[bucket, DATA_USAGE_CACHE_NAME]);
        let mut checkpoint = DataUsageCache::default();
        let revisions = checkpoint
            .load_with_revisions(set.clone(), &cache_name)
            .await
            .expect("load the bounded sweep's durable checkpoint");
        assert!(
            checkpoint.info.scan_checkpoint.is_some()
                || checkpoint.info.scan_resume_after.is_some()
                || checkpoint.info.scan_raw_enumeration_cursor.is_some()
                || checkpoint.info.scan_raw_enumeration_page_index.is_some()
                || checkpoint.info.scan_coverage_receipt.is_some(),
            "bounded sweep must retain a durable position: {:?}",
            checkpoint.info
        );
        let progress = checkpoint.info.scan_progress.as_mut().expect("bounded sweep has a plan");
        // A restarted process requests a new plan while retaining the old prefix.
        progress.started_plan.0[0] ^= 1;
        let epoch = checkpoint.info.scan_identity.expect("checkpoint identity").publication_epoch;
        checkpoint
            .save_with_revisions_for_epoch(set.clone(), &cache_name, &revisions, epoch, CancellationToken::new())
            .await
            .expect("persist a prefix from a different process plan");

        let tail_budget = ScannerCycleBudget::new_with_progress_tracking(&ctx, ScannerCycleBudgetConfig::default());
        // A committed-then-failed write is confirmed from durable state by the
        // save itself, so only an uncommitted fault that outlives every bounded
        // retry makes the cycle-state save fail.
        let failure_guard = fail_cycle_save.map(|after_commit| {
            if after_commit {
                super::cycle_persist_failure::fail_next_save(1, true)
            } else {
                super::cycle_persist_failure::fail_saves(1, false, SCANNER_PERSIST_CAS_RETRIES + 1)
            }
        });
        use tracing::instrument::WithSubscriber as _;
        let error_log = tempfile::NamedTempFile::new().expect("error log");
        let subscriber = tracing_subscriber::fmt()
            .json()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::ERROR)
            .with_writer(error_log.reopen().expect("error log writer"))
            .finish();
        let _interest_guard = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        let tail_outcome = run_data_scanner_cycle_with_budget(
            &ctx,
            &store,
            &mut cycle,
            &mut revision,
            1,
            Arc::clone(&tail_budget),
            ScannerCycleScheduling {
                requires_full_scan: true,
                service_cohort: None,
                scope_retry: None,
            },
        )
        .with_subscriber(subscriber)
        .await;
        let error_events = std::fs::read_to_string(error_log.path()).expect("read error log");
        let event = error_events
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("JSON error event"))
            .find(|event| event["fields"]["state"] == "incomplete" && event["fields"]["cycle"] == 353)
            .expect("unbudgeted incomplete observation should be visible at error level");
        assert_eq!(event["fields"]["leader_epoch"], 1);
        assert_eq!(event["fields"]["partial_stage"], "mixed_plan_recertification_pending");
        let report = global_metrics().report().await;
        assert_eq!(report.last_cycle_partial_reason, "incomplete_coverage");
        assert_eq!(report.last_cycle_partial_source, "usage");
        assert!(
            !report.pacing_pressure.last_cycle_budget_limited,
            "incomplete coverage must not trigger cycle_budget pacing pressure"
        );
        if fail_cycle_save == Some(false) {
            assert_eq!(report.last_cycle_partial_stage.as_deref(), Some("cycle_state_not_durable"));
        } else {
            assert_eq!(report.last_cycle_partial_stage.as_deref(), Some("mixed_plan_recertification_pending"));
        }
        assert!(!tail_budget.budget_elapsed(), "this is not the budget-exhaustion fast path");
        checkpoint.load(set, &cache_name).await.expect("reload the saved mixed tail");
        assert!(!checkpoint.info.snapshot_complete);
        assert!(checkpoint.info.scan_checkpoint.is_none());
        assert!(checkpoint.info.scan_resume_after.is_none());
        let progress = checkpoint
            .info
            .scan_progress
            .expect("a fresh verification sweep is still required");
        assert_eq!(progress.started_plan, progress.requested_plan);
        assert_eq!(
            read_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str())
                .await
                .expect("root retained"),
            baseline
        );
        let observed: DataUsageInfo = serde_json::from_slice(
            &read_config(store.clone(), DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str())
                .await
                .expect("a complete mixed traversal persists its diagnostic companion"),
        )
        .expect("valid observed usage JSON");
        assert!(!observed.usage_snapshot_complete);
        assert!(observed.usage_snapshot_partial);
        assert!(!observed.buckets_usage.contains_key(bucket), "mixed data has no eligible primary value");
        let companion = &observed.usage_snapshot_bucket_observations[bucket];
        assert_eq!(companion.usage.objects_count, 3);
        assert_eq!(companion.usage.size, 15);
        assert_eq!(
            companion.usage.usage_value_state,
            Some(rustfs_data_usage::BucketUsageValueState::Observed)
        );
        assert!(companion.usage.usage_certification.is_none());
        assert_eq!(companion.sources.len(), 1);
        assert_eq!(crate::scanner_io::dirty_usage_buckets_for_tests(), dirty_before);
        if let Some(after_commit) = fail_cycle_save {
            assert!(super::cycle_persist_failure::take_failure(1).is_none(), "injected fault must have fired");
            let state = read_config(store, &DATA_USAGE_BLOOM_NAME_PATH)
                .await
                .expect("last durable cycle");
            let durable_next = decode_scanner_cycle_state(&state)
                .expect("cycle after failed acknowledgement")
                .0
                .next;
            if after_commit {
                // The write committed before the error surfaced; the save
                // confirms it from durable state under the same epoch.
                assert_eq!(tail_outcome, ScannerCycleOutcome::Partial);
                assert!(tail_budget.cycle_state_persisted());
                assert_eq!(durable_next, 354);
            } else {
                // Every bounded retry failed: progress stays unacknowledged
                // and the durable cycle does not move.
                assert_eq!(tail_outcome, ScannerCycleOutcome::StatePersistenceFailed);
                assert!(!tail_budget.cycle_state_persisted());
                assert_eq!(durable_next, 353);
            }
            drop(failure_guard);
            global_metrics().set_cycle(None).await;
            crate::scanner_io::clear_dirty_usage_buckets_for_tests();
            return;
        }
        assert_eq!(
            tail_outcome,
            ScannerCycleOutcome::Partial,
            "saved recovery progress is not a usage-save failure"
        );
        assert_eq!(cycle.next, 354);
        assert!(cycle.cycle_completed.is_empty());
        assert!(tail_budget.cycle_state_persisted());
        let state = read_config(store.clone(), &DATA_USAGE_BLOOM_NAME_PATH)
            .await
            .expect("durable tail cycle");
        assert_eq!(decode_scanner_cycle_state(&state).expect("tail cycle state").0.next, 354);

        let verification = run_data_scanner_cycle_with_budget(
            &ctx,
            &store,
            &mut cycle,
            &mut revision,
            1,
            ScannerCycleBudget::new_with_progress_tracking(&ctx, ScannerCycleBudgetConfig::default()),
            ScannerCycleScheduling {
                requires_full_scan: true,
                service_cohort: None,
                scope_retry: None,
            },
        )
        .await;
        assert_eq!(verification, ScannerCycleOutcome::Completed, "only the fresh sweep certifies usage");
        let usage: DataUsageInfo = serde_json::from_slice(
            &read_config(store, DATA_USAGE_OBJ_NAME_PATH.as_str())
                .await
                .expect("verified root"),
        )
        .expect("verified usage JSON");
        assert_eq!((usage.objects_total_count, usage.objects_total_size), (3, 15));
        assert!(!crate::scanner_io::dirty_usage_buckets_pending());
    }
    global_metrics().set_cycle(None).await;
    crate::scanner_io::clear_dirty_usage_buckets_for_tests();
}

#[test]
fn partial_diagnostics_keep_the_activity_fence_distinct_from_checkpoint_progress() {
    let observation =
        ScannerCycleResult::new(ScannerCycleStatus::Deferred(ScannerCycleDeferReason::ActivityBaselineUnavailable), None)
            .with_usage_update_emitted(true);
    assert_eq!(
        partial_cycle_diagnostic(&observation),
        ("activity_unverified_observation", "activity_baseline_unverified")
    );
    let checkpoint = ScannerCycleResult::new(ScannerCycleStatus::Incomplete, None).with_partial_bucket_progress(true);
    assert_eq!(
        partial_cycle_diagnostic(&checkpoint),
        ("saved_bucket_progress", "bucket_checkpoint_saved")
    );
}

#[test]
fn partial_progress_does_not_mask_missing_updates_or_persistence_failure() {
    for (persisted, expected) in [
        (DataUsagePersistOutcome::NoUpdate, ScannerCycleOutcome::Partial),
        (DataUsagePersistOutcome::Failed, ScannerCycleOutcome::Failed),
        (DataUsagePersistOutcome::Current, ScannerCycleOutcome::Failed),
        (
            DataUsagePersistOutcome::Deferred(ScannerCycleDeferReason::DataMovement),
            ScannerCycleOutcome::Deferred(ScannerCycleDeferReason::DataMovement),
        ),
    ] {
        let result = ScannerCycleResult::new(ScannerCycleStatus::Incomplete, None).with_partial_bucket_progress(true);
        assert_eq!(scanner_cycle_completion_outcome_for_result(&result, persisted), expected);
    }
    for result in [
        ScannerCycleResult::new(ScannerCycleStatus::Incomplete, None),
        ScannerCycleResult::new(ScannerCycleStatus::Incomplete, None)
            .with_partial_bucket_progress(true)
            .with_usage_update_emitted(true),
        ScannerCycleResult::new(ScannerCycleStatus::Complete, None).with_partial_bucket_progress(true),
    ] {
        assert_eq!(
            scanner_cycle_completion_outcome_for_result(&result, DataUsagePersistOutcome::NoUpdate),
            ScannerCycleOutcome::Failed,
            "partial progress cannot stand in for an expected root update: {result:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn usage_budget_all_count_stops_share_one_bounded_drain() {
    let mut observed = Vec::new();
    for config in [
        ScannerCycleBudgetConfig {
            max_objects: Some(1),
            ..Default::default()
        },
        ScannerCycleBudgetConfig {
            max_directories: Some(0),
            ..Default::default()
        },
        ScannerCycleBudgetConfig {
            max_entries: Some(1),
            ..Default::default()
        },
    ] {
        let ctx = CancellationToken::new();
        let budget = ScannerCycleBudget::new(&ctx, config);
        budget.record_object_scanned();
        budget.try_start_directory();
        budget.try_charge_raw_entry(1, 1);
        assert!(budget.budget_elapsed());
        let started = Instant::now();
        // Entering a later finalize phase must consume the original window.
        tokio::time::advance(SCANNER_LOCK_LOSS_SHUTDOWN_TIMEOUT / 2).await;
        let first_reason = budget.reason();
        budget.cancel_for_runtime();
        assert_eq!(budget.reason(), first_reason, "a later budget phase must retain the first stop");
        let (result, lease) = tokio::join!(
            await_scanner_cycle_with_budget_fence(&ctx, &budget, std::future::pending::<()>(), std::future::pending(),),
            ScannerCyclePublicationPlan::Authoritative
                .await_leases(&ctx, &budget, 352, |_| { std::future::pending::<Result<(), String>>() }),
        );
        assert_eq!(result, ScannerCycleWaitOutcome::Deadline { worker_stopped: false });
        assert!(matches!(lease, ScannerPublicationProofWait::Cancelled));
        assert_eq!(started.elapsed(), SCANNER_LOCK_LOSS_SHUTDOWN_TIMEOUT);
        assert!(ctx.is_cancelled());
        observed.push(serde_json::json!({
            "first_stop": format!("{first_reason:?}"),
            "drain_milliseconds": started.elapsed().as_millis(),
            "grace_milliseconds": SCANNER_LOCK_LOSS_SHUTDOWN_TIMEOUT.as_millis(),
            "lease_cancelled": matches!(lease, ScannerPublicationProofWait::Cancelled),
        }));
    }
    println!(
        "usage_assertion: {}",
        serde_json::json!({
            "case_id": "USAGE-13", "assertion_id": "USAGE-13-A01", "status": "PASS",
            "evidence": {"observed_count_stops": observed},
        })
    );
    println!(
        "usage_cleanup: {}",
        serde_json::json!({"case_id": "USAGE-13", "status": "PASS", "scope": "process-local virtual clock"})
    );
}

#[tokio::test(start_paused = true)]
async fn usage_budget_count_drain_completion_keeps_cycle_owner() {
    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new(
        &ctx,
        ScannerCycleBudgetConfig {
            max_objects: Some(1),
            ..Default::default()
        },
    );
    budget.record_object_scanned();
    let result = await_scanner_cycle_with_budget_fence(&ctx, &budget, std::future::ready(17), std::future::pending()).await;
    assert_eq!(result, ScannerCycleWaitOutcome::Completed(17));
    assert!(!ctx.is_cancelled(), "a cooperative count stop does not force a new epoch");
}

#[tokio::test(start_paused = true)]
async fn usage_budget_lease_phase_cannot_extend_prior_drain() {
    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new(
        &ctx,
        ScannerCycleBudgetConfig {
            max_objects: Some(1),
            ..Default::default()
        },
    );
    budget.record_object_scanned();
    let started = Instant::now();
    tokio::time::advance(SCANNER_LOCK_LOSS_SHUTDOWN_TIMEOUT / 2).await;
    let result = ScannerCyclePublicationPlan::Authoritative
        .await_leases(&ctx, &budget, 352, |_| std::future::pending::<Result<(), String>>())
        .await;
    assert!(matches!(result, ScannerPublicationProofWait::Cancelled));
    assert_eq!(started.elapsed(), SCANNER_LOCK_LOSS_SHUTDOWN_TIMEOUT);
}

#[tokio::test(start_paused = true)]
async fn usage_budget_lock_loss_during_drain_cannot_restart_grace() {
    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new(
        &ctx,
        ScannerCycleBudgetConfig {
            max_objects: Some(1),
            ..Default::default()
        },
    );
    budget.record_object_scanned();
    let started = Instant::now();
    let result = await_scanner_cycle_with_budget_fence(
        &ctx,
        &budget,
        std::future::pending::<()>(),
        tokio::time::sleep(SCANNER_LOCK_LOSS_SHUTDOWN_TIMEOUT / 2),
    )
    .await;
    assert_eq!(result, ScannerCycleWaitOutcome::LockLost);
    assert_eq!(started.elapsed(), SCANNER_LOCK_LOSS_SHUTDOWN_TIMEOUT);
    assert!(ctx.is_cancelled());
}

#[tokio::test]
async fn usage_display_projection_and_invalid_partial_never_enter_persistence() {
    for observational in [false, true] {
        for projection in [false, true] {
            let store = Arc::new(MemoryConfigStore::default());
            let mut candidate = complete_usage_with_bucket_count(Some(std::time::SystemTime::now()), 1);
            let baseline = serde_json::to_vec(&candidate).expect("baseline encodes");
            save_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str(), baseline)
                .await
                .expect("seed canonical baseline");
            let before = store.objects.lock().await.clone();
            candidate.usage_snapshot_admin_projection = projection;
            candidate.usage_snapshot_observational = observational;
            if !projection {
                candidate.usage_snapshot_complete = false;
                candidate.usage_snapshot_partial = true;
                candidate.usage_snapshot_set_states.clear();
            }
            let (sender, receiver) = mpsc::channel(1);
            sender.send(candidate).await.expect("enqueue forbidden candidate");
            drop(sender);
            let outcome = store_data_usage_in_backend_with_outcome(CancellationToken::new(), store.clone(), receiver).await;
            assert_eq!(outcome, DataUsagePersistOutcome::Failed);
            assert_eq!(
                *store.objects.lock().await,
                before,
                "neither canonical nor observed storage accepts display or malformed values"
            );
        }
    }
}

#[tokio::test]
async fn cancelled_owner_after_ack_barrier_never_polls_a_new_ack() {
    let owner = CancellationToken::new();
    let polls = AtomicUsize::new(0);
    // Models ownership lost while the already-durable cycle waited at ack_send.
    owner.cancel();
    let result = await_scanner_dirty_ack_with_owner(&owner, async {
        polls.fetch_add(1, Ordering::Relaxed);
        false
    })
    .await;
    assert_eq!(result, None);
    assert_eq!(polls.load(Ordering::Relaxed), 0, "a cancelled owner cannot begin another ACK operation");
}

#[tokio::test]
async fn owner_cancellation_stops_waiting_for_ack_without_reporting_completion() {
    let owner = CancellationToken::new();
    let polls = AtomicUsize::new(0);
    let started = tokio::sync::Notify::new();
    let (result, ()) = tokio::join!(
        await_scanner_dirty_ack_with_owner(&owner, async {
            polls.fetch_add(1, Ordering::Relaxed);
            started.notify_one();
            std::future::pending::<bool>().await
        }),
        async {
            started.notified().await;
            owner.cancel();
        },
    );
    assert_eq!(polls.load(Ordering::Relaxed), 1, "the ACK had already started");
    assert_eq!(
        result, None,
        "cancelling the wait does not claim that an already-sent request was revoked"
    );
    let live_owner = CancellationToken::new();
    assert_eq!(await_scanner_dirty_ack_with_owner(&live_owner, async { false }).await, Some(false));
}

#[tokio::test]
#[serial]
async fn issue_9629_await_observed_cycle_preserves_non_budget_partial_reason() {
    let metrics = rustfs_scanner_metrics::metrics::Metrics::new();
    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default());

    let wait = await_observed_scanner_cycle(
        &metrics,
        4,
        1623,
        &ctx,
        &budget,
        async {
            metrics.record_scan_cycle_partial_with_source(
                Duration::from_millis(200),
                ScanCyclePartialReason::IncompleteCoverage,
                Some(ScannerWorkSource::Usage),
            );
            ScannerCycleOutcome::Partial
        },
        std::future::pending::<()>(),
    )
    .await;

    assert!(matches!(wait, ScannerCycleWaitOutcome::Completed(ScannerCycleOutcome::Partial)));
    let obs = metrics.scanner_node_observation().await;
    let attempt = obs.last_attempt.expect("cluster attempt should be recorded");
    assert_eq!(attempt.result, "partial");
    assert_eq!(
        attempt.partial_reason,
        Some("incomplete_coverage"),
        "non-budget partial cycle must surface its concrete reason on cluster_scanner.last_attempt"
    );
}

#[tokio::test]
#[serial]
async fn issue_9629_cycle_deadline_with_unstopped_worker_records_runtime_partial_reason() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let mut cycle_info = CurrentCycle {
        current: 9,
        next: 10,
        ..Default::default()
    };
    let mut leader_epoch = 1u64;
    save_config(
        store.clone(),
        DATA_USAGE_BLOOM_NAME_PATH.as_str(),
        encode_scanner_cycle_state(&cycle_info, leader_epoch).expect("encode cycle state"),
    )
    .await
    .expect("persist cycle state");
    let (_, mut cycle_revision) = read_config_with_revision(store.clone(), DATA_USAGE_BLOOM_NAME_PATH.as_str())
        .await
        .expect("read cycle revision");
    let lock = store
        .new_ns_lock(RUSTFS_META_BUCKET, "leader.lock")
        .await
        .expect("leader lock");
    let mut guard = lock
        .get_write_lock_quiet(Duration::from_secs(1))
        .await
        .expect("acquire leader lock");

    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new(
        &ctx,
        ScannerCycleBudgetConfig {
            max_duration: Some(Duration::from_secs(60)),
            ..Default::default()
        },
    );
    // Reset last_scan_cycle via a prior completion, then simulate a deadline where
    // the worker did not stop before drain expired (`worker_stopped = false`).
    global_metrics().record_scan_cycle_complete(true, Duration::from_secs(1));
    let service_cohort = Arc::new(StdMutex::new(ScannerServiceCohort::default()));
    let (continuation, outcome) = handle_scanner_cycle_deadline(
        &ctx,
        store.clone(),
        ScannerCycleDeadlineState {
            cycle_info: &mut cycle_info,
            cycle_revision: &mut cycle_revision,
            leader_epoch: &mut leader_epoch,
            cycle_budget: &budget,
            service_cohort,
            allow_bootstrap_pending: false,
        },
        false,
        &mut guard,
    )
    .await;
    assert_eq!(outcome, ScannerIterationOutcome::Stopped);
    assert!(continuation.is_none(), "unstopped worker deadline requires recovery");
    let report = global_metrics().report().await;
    assert_eq!(report.last_cycle_result, "partial");
    assert_eq!(report.last_cycle_partial_reason, "runtime");
    assert_eq!(report.last_cycle_partial_stage.as_deref(), Some("cycle_state_not_durable"));
}

#[tokio::test]
#[serial]
async fn incomplete_cycle_publishes_hot_bucket_observation_alongside_certified_cold_bucket() {
    crate::scanner_io::clear_dirty_usage_buckets_for_tests();
    let (_temp_dir, store) = setup_scanner_cycle_store().await;
    let cold = "aaa-cold-certified";
    let hot = "zzz-hot-mixed";
    for bucket in [cold, hot] {
        store
            .make_bucket(bucket, &crate::storage_api::scan::MakeBucketOptions::default())
            .await
            .expect("fixture bucket");
    }
    store.pools[0].disk_set[0]
        .put_object(
            cold,
            "cold-1",
            &mut PutObjReader::from_vec(b"cold".to_vec()),
            &ObjectOptions {
                write_completion: WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("cold object");
    for object in ["hot-1", "hot-2", "hot-3"] {
        store.pools[0].disk_set[0]
            .put_object(
                hot,
                object,
                &mut PutObjReader::from_vec(b"value".to_vec()),
                &ObjectOptions {
                    write_completion: WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("hot object");
    }
    let ctx = CancellationToken::new();
    fence_scanner_usage_epoch_with_expected_epoch(&ctx, store.clone(), 1, None, false, || true)
        .await
        .expect("fence primary baseline to leader epoch 1");
    let mut cycle = CurrentCycle {
        next: 400,
        ..Default::default()
    };
    let mut revision = DataUsageCacheRevision::Missing;
    // First bounded pass finishes `cold` and leaves a checkpoint inside `hot`.
    let partial_budget = ScannerCycleBudget::new_with_progress_tracking(
        &ctx,
        ScannerCycleBudgetConfig {
            max_objects: Some(2),
            ..Default::default()
        },
    );
    let partial_outcome = run_data_scanner_cycle_with_budget(
        &ctx,
        &store,
        &mut cycle,
        &mut revision,
        1,
        Arc::clone(&partial_budget),
        ScannerCycleScheduling {
            requires_full_scan: true,
            service_cohort: None,
            scope_retry: None,
        },
    )
    .await;
    assert_eq!(partial_outcome, ScannerCycleOutcome::Partial);

    // Simulate a restart/plan-change boundary on `hot`'s checkpoint so the
    // resumed completion is a valid full-bucket mixed-plan observation while
    // `cold` completes cleanly and produces a certified-buckets sidecar update.
    let set = store.pools[0].disk_set[0].clone();
    let cache_name = path_join_buf(&[hot, DATA_USAGE_CACHE_NAME]);
    let mut checkpoint = DataUsageCache::default();
    let revisions = checkpoint
        .load_with_revisions(set.clone(), &cache_name)
        .await
        .expect("load hot bucket checkpoint");
    let progress = checkpoint
        .info
        .scan_progress
        .as_mut()
        .expect("hot bucket checkpoint must have scan_progress");
    progress.started_plan.0[0] ^= 1;
    let epoch = checkpoint.info.scan_identity.expect("hot identity").publication_epoch;
    checkpoint
        .save_with_revisions_for_epoch(set, &cache_name, &revisions, epoch, CancellationToken::new())
        .await
        .expect("save mixed-plan hot checkpoint");

    let tail_budget = ScannerCycleBudget::new_with_progress_tracking(&ctx, ScannerCycleBudgetConfig::default());
    let tail_outcome = run_data_scanner_cycle_with_budget(
        &ctx,
        &store,
        &mut cycle,
        &mut revision,
        1,
        Arc::clone(&tail_budget),
        ScannerCycleScheduling {
            requires_full_scan: true,
            service_cohort: None,
            scope_retry: None,
        },
    )
    .await;
    assert_eq!(tail_outcome, ScannerCycleOutcome::Partial);

    let certified: DataUsageInfo = serde_json::from_slice(
        &read_config(store.clone(), DATA_USAGE_CERTIFIED_BUCKETS_OBJ_NAME_PATH.as_str())
            .await
            .expect("cold bucket certified sidecar should persist"),
    )
    .expect("certified sidecar JSON");
    assert_eq!(certified.buckets_usage[cold].objects_count, 1);
    assert!(!certified.buckets_usage.contains_key(hot));

    let observed: DataUsageInfo = serde_json::from_slice(
        &read_config(store.clone(), DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str())
            .await
            .expect("hot bucket mixed observation must not be shadowed by certified sidecar"),
    )
    .expect("observed companion JSON");
    assert!(
        observed.buckets_usage.is_empty(),
        "mixed-cycle companion must not carry partial-set buckets_usage rows"
    );
    let hot_obs = &observed.usage_snapshot_bucket_observations[hot];
    assert_eq!(hot_obs.usage.objects_count, 3);
    assert_eq!(hot_obs.usage.size, 15);

    let view = crate::storage_api::ecstore_load_admin_usage_snapshot(store.clone(), &[cold.into(), hot.into()])
        .await
        .expect("strict admin snapshot");
    assert_eq!(view.usage.buckets_usage[cold].objects_count, 1);
    assert_eq!(view.usage.objects_total_count, 1, "hot observation must not leak into measured totals");
    assert_eq!(view.observed_buckets[hot].objects, 3);
    assert_eq!(view.observed_buckets[hot].size, 15);
    assert_eq!(view.unmeasured_buckets, vec![hot.to_string()]);

    // Verify the mixed-cycle failure & lease-budget paths using the real
    // primary, certified-buckets sidecar, and display-only observation payloads
    // produced above: certified updates must retain priority under a tight
    // publication lease, a post-certified route deferral, or an observation
    // write error, while a certified write failure must never be masked by a
    // trailing observation.
    let primary_bytes = read_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str())
        .await
        .expect("read primary baseline");
    let primary_key = memory_config_key(RUSTFS_META_BUCKET, DATA_USAGE_OBJ_NAME_PATH.as_str());
    let certified_key = memory_config_key(RUSTFS_META_BUCKET, DATA_USAGE_CERTIFIED_BUCKETS_OBJ_NAME_PATH.as_str());
    let observed_key = memory_config_key(RUSTFS_META_BUCKET, DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str());

    // Case 1: Tight publication lease headroom (< 250ms left after certified commit)
    // commits the certified sidecar and skips the trailing best-effort observation
    // before expiring the lease.
    {
        let mem = Arc::new(MemoryConfigStore::default());
        mem.objects.lock().await.insert(primary_key.clone(), primary_bytes.clone());
        mem.revisions.lock().await.insert(primary_key.clone(), 1);
        let (tx, rx) = mpsc::channel(2);
        tx.send(certified.clone()).await.expect("queue certified first");
        tx.send(observed.clone()).await.expect("queue observation second");
        drop(tx);
        let tight_deadline = std::time::Instant::now() + std::time::Duration::from_millis(100);
        let res =
            store_data_usage_in_backend_with_outcome_for_epoch_and_baseline_and_route_probe_for_publication_epoch_and_lease_fence(
                ctx.clone(),
                mem.clone(),
                rx,
                Some(1),
                None,
                crate::scanner::usage_store::ScannerPublicationFence::new(Some(0), Some(tight_deadline), None),
                || async { None },
            )
            .await;
        assert_eq!(res.outcome(), DataUsagePersistOutcome::Saved);
        assert!(mem.objects.lock().await.contains_key(&certified_key));
        assert!(
            !mem.objects.lock().await.contains_key(&observed_key),
            "trailing best-effort observation must yield when lease headroom is nearly exhausted"
        );
    }

    // Case 2: Route probe defers immediately after the certified sidecar commits.
    {
        let mem = Arc::new(MemoryConfigStore::default());
        mem.objects.lock().await.insert(primary_key.clone(), primary_bytes.clone());
        mem.revisions.lock().await.insert(primary_key.clone(), 1);
        let (tx, rx) = mpsc::channel(2);
        tx.send(certified.clone()).await.expect("queue certified first");
        tx.send(observed.clone()).await.expect("queue observation second");
        drop(tx);
        let probe_mem = mem.clone();
        let certified_key_probe = certified_key.clone();
        let res =
            store_data_usage_in_backend_with_outcome_for_epoch_and_baseline_and_route_probe_for_publication_epoch_and_lease_fence(
                ctx.clone(),
                mem.clone(),
                rx,
                Some(1),
                None,
                crate::scanner::usage_store::ScannerPublicationFence::new(Some(0), None, None),
                move || {
                    let probe_mem = probe_mem.clone();
                    let certified_key_probe = certified_key_probe.clone();
                    async move {
                        probe_mem
                            .objects
                            .lock()
                            .await
                            .contains_key(&certified_key_probe)
                            .then_some(ScannerCycleDeferReason::PublicationLeaseDeadlineExceeded)
                    }
                },
            )
            .await;
        assert_eq!(res.outcome(), DataUsagePersistOutcome::Saved);
        assert!(mem.objects.lock().await.contains_key(&certified_key));
        assert!(!mem.objects.lock().await.contains_key(&observed_key));
        let freshness_after_deferred_obs = global_metrics().report().await.usage_freshness;
        assert_eq!(
            freshness_after_deferred_obs.last_usage_save_result, "success",
            "deferred trailing best-effort observation must not overwrite certified save metrics"
        );
    }

    // Case 3: Storage write failure on the best-effort observation preserves
    // the already-committed certified sidecar, its Saved outcome, and global_metrics().
    {
        let deferred_before = global_metrics().report().await.usage_freshness.deferred_total;
        let mem = Arc::new(MemoryConfigStore::default());
        mem.objects.lock().await.insert(primary_key.clone(), primary_bytes.clone());
        mem.revisions.lock().await.insert(primary_key.clone(), 1);
        mem.fail_puts_from.lock().await.insert(observed_key.clone(), 1);
        let (tx, rx) = mpsc::channel(2);
        tx.send(certified.clone()).await.expect("queue certified first");
        tx.send(observed.clone()).await.expect("queue observation second");
        drop(tx);
        let res =
            store_data_usage_in_backend_with_outcome_for_epoch_and_baseline_and_route_probe_for_publication_epoch_and_lease_fence(
                ctx.clone(),
                mem.clone(),
                rx,
                Some(1),
                None,
                crate::scanner::usage_store::ScannerPublicationFence::new(Some(0), None, None),
                || async { None },
            )
            .await;
        assert_eq!(res.outcome(), DataUsagePersistOutcome::Saved);
        assert!(mem.objects.lock().await.contains_key(&certified_key));
        assert!(!mem.objects.lock().await.contains_key(&observed_key));
        let freshness = global_metrics().report().await.usage_freshness;
        assert_eq!(
            freshness.last_usage_save_result, "success",
            "failed trailing best-effort observation must not overwrite certified save metrics"
        );
        assert_eq!(freshness.deferred_total, deferred_before);
    }

    // Case 4: Storage write failure on the certified sidecar stops draining and
    // is never masked by the trailing best-effort observation.
    {
        let mem = Arc::new(MemoryConfigStore::default());
        mem.objects.lock().await.insert(primary_key.clone(), primary_bytes.clone());
        mem.revisions.lock().await.insert(primary_key.clone(), 1);
        mem.fail_puts_from.lock().await.insert(certified_key.clone(), 1);
        let (tx, rx) = mpsc::channel(2);
        tx.send(certified.clone()).await.expect("queue certified first");
        tx.send(observed.clone()).await.expect("queue observation second");
        drop(tx);
        let res =
            store_data_usage_in_backend_with_outcome_for_epoch_and_baseline_and_route_probe_for_publication_epoch_and_lease_fence(
                ctx.clone(),
                mem.clone(),
                rx,
                Some(1),
                None,
                crate::scanner::usage_store::ScannerPublicationFence::new(Some(0), None, None),
                || async { None },
            )
            .await;
        assert_eq!(res.outcome(), DataUsagePersistOutcome::Failed);
        assert!(!mem.objects.lock().await.contains_key(&certified_key));
        assert!(!mem.objects.lock().await.contains_key(&observed_key));
    }

    // Case 5a: A stalled trailing best-effort observation before commit scope is cut
    // off inside the tight sub-budget with lease headroom intact, returning
    // `Completed(Saved)` with `committed_within_lease_before_trailing == true`.
    {
        let mem = Arc::new(MemoryConfigStore::default());
        mem.objects.lock().await.insert(primary_key.clone(), primary_bytes);
        mem.revisions.lock().await.insert(primary_key, 1);
        mem.delayed_gets
            .lock()
            .await
            .insert(observed_key.clone(), std::time::Duration::from_secs(30));
        let (tx, rx) = mpsc::channel(2);
        tx.send(certified.clone()).await.expect("queue certified first");
        tx.send(observed.clone()).await.expect("queue observation second");
        drop(tx);
        let outer_timeout = std::time::Duration::from_millis(800);
        let lease_deadline = std::time::Instant::now() + outer_timeout;
        let cert_lease_safe = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let obs_lease_safe = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let ctx_task = ctx.clone();
        let mem_task = mem.clone();
        let cert_safe_task = Arc::clone(&cert_lease_safe);
        let obs_safe_task = Arc::clone(&obs_lease_safe);
        let mut task = AbortOnDropHandle::new(tokio::spawn(async move {
            store_data_usage_in_backend_with_outcome_for_epoch_and_baseline_and_route_probe_for_publication_epoch_and_lease_fence(
                ctx_task,
                mem_task,
                rx,
                Some(1),
                None,
                crate::scanner::usage_store::ScannerPublicationFence::new(Some(0), Some(lease_deadline), None)
                    .with_lease_release_flag(cert_safe_task)
                    .with_best_effort_lease_release_flag(obs_safe_task),
                || async { None },
            )
            .await
        }));
        let started = std::time::Instant::now();
        let waited = crate::scanner::usage_store::wait_for_data_usage_persist_task(&ctx, &mut task, outer_timeout).await;
        let res = match waited {
            crate::scanner::usage_store::DataUsagePersistTaskResult::Completed(res) => res,
            other => panic!("stalled best-effort observation must not time out certified persist task: {other:?}"),
        };
        assert!(
            started.elapsed() < std::time::Duration::from_millis(600),
            "sub-budget must preserve lease headroom instead of draining to outer timeout: {:?}",
            started.elapsed()
        );
        assert_eq!(res.outcome(), DataUsagePersistOutcome::Saved);
        assert!(res.committed_within_lease_before_trailing());
        assert!(cert_lease_safe.load(std::sync::atomic::Ordering::Acquire));
        assert!(mem.objects.lock().await.contains_key(&certified_key));
        assert!(!mem.objects.lock().await.contains_key(&observed_key));
    }

    // Case 5b (real ECStore commit scope): Pause the physical rename of the
    // observed companion inside `ScannerPublicationCommitScope`. The trailing
    // sub-budget aborts only Item 2 (flipping `obs_lease_safe` to false while
    // keeping `cert_lease_safe` true, `Saved` outcome, and `global_metrics()`).
    #[cfg(unix)]
    {
        use crate::storage_api::owner::{EcstoreLocalPublicationPause, EcstoreLocalPublicationStage};

        let pub_epoch = store
            .scanner_durable_data_movement_generation()
            .await
            .expect("durable movement generation");
        let disks = store.pools[0].disk_set[0]
            .disks
            .read()
            .await
            .iter()
            .flatten()
            .cloned()
            .collect::<Vec<_>>();
        assert!(!disks.is_empty(), "real ECStore set must expose local disks");
        let observed_meta_path = format!("{}/xl.meta", DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str());
        let mut pauses = disks
            .iter()
            .map(|disk| {
                EcstoreLocalPublicationPause::install(
                    disk.as_ref(),
                    RUSTFS_META_BUCKET,
                    &observed_meta_path,
                    EcstoreLocalPublicationStage::PreparedRename,
                )
                .expect("pause physical rename on every set disk so quorum stays in-flight")
            })
            .collect::<Vec<_>>();
        let next_cycle = certified
            .scanner_cycle
            .max(observed.scanner_cycle)
            .unwrap_or(401)
            .saturating_add(1);
        let next_updated_at = certified
            .last_update
            .max(observed.last_update)
            .unwrap_or_else(std::time::SystemTime::now)
            + std::time::Duration::from_secs(1);
        let mut next_certified = certified;
        next_certified.scanner_cycle = Some(next_cycle);
        next_certified.last_update = Some(next_updated_at);
        let mut next_observed = observed;
        next_observed.scanner_cycle = Some(next_cycle);
        next_observed.last_update = Some(next_updated_at);
        for state in &mut next_observed.usage_snapshot_set_states {
            if state.scanner_cycle.is_some() {
                state.scanner_cycle = Some(next_cycle);
            }
        }
        let (tx, rx) = mpsc::channel(2);
        tx.send(next_certified).await.expect("queue certified first");
        tx.send(next_observed).await.expect("queue observation second");
        drop(tx);
        let outer_timeout = std::time::Duration::from_millis(1200);
        let lease_deadline = std::time::Instant::now() + outer_timeout;
        let cert_lease_safe = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let obs_lease_safe = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let ctx_task = ctx.clone();
        let store_task = store.clone();
        let cert_safe_task = Arc::clone(&cert_lease_safe);
        let obs_safe_task = Arc::clone(&obs_lease_safe);
        let mut task = AbortOnDropHandle::new(tokio::spawn(async move {
            store_data_usage_in_backend_with_outcome_for_epoch_and_baseline_and_route_probe_for_publication_epoch_and_lease_fence(
                ctx_task,
                store_task,
                rx,
                Some(1),
                None,
                crate::scanner::usage_store::ScannerPublicationFence::new(Some(pub_epoch), Some(lease_deadline), None)
                    .with_lease_release_flag(cert_safe_task)
                    .with_best_effort_lease_release_flag(obs_safe_task),
                || async { None },
            )
            .await
        }));
        tokio::time::timeout(std::time::Duration::from_secs(2), pauses[0].entered())
            .await
            .expect("trailing observation must reach physical PreparedRename inside commit scope")
            .expect("pause entered");
        let waited = crate::scanner::usage_store::wait_for_data_usage_persist_task(&ctx, &mut task, outer_timeout).await;
        let res = match waited {
            crate::scanner::usage_store::DataUsagePersistTaskResult::Completed(res) => res,
            other => panic!("real commit-scope stall on trailing observation must not time out certified persist: {other:?}"),
        };
        assert_eq!(res.outcome(), DataUsagePersistOutcome::Saved);
        assert!(res.committed_within_lease_before_trailing());
        assert!(
            cert_lease_safe.load(std::sync::atomic::Ordering::Acquire),
            "committed certified update must keep cert_lease_safe == true"
        );
        assert!(
            !obs_lease_safe.load(std::sync::atomic::Ordering::Acquire),
            "in-flight commit-scope timeout on trailing observation must flip obs_lease_safe == false"
        );
        assert_eq!(
            global_metrics().report().await.usage_freshness.last_usage_save_result,
            "success",
            "aborted trailing observation must not clobber certified save metrics"
        );
        drop(pauses);
    }

    crate::scanner_io::clear_dirty_usage_buckets_for_tests();
}
