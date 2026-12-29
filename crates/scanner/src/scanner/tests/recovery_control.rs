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

use super::super::cycle_state::{cleanup_io_fault, recovery_intent_accept_fault};
use super::*;
use crate::storage_api::owner::{EcstoreRebalStatus, EcstoreRebalanceInfo, EcstoreRebalanceMeta, EcstoreRebalanceStats};

async fn seed_cleanup(store: &Arc<ECStore>, state: &str) -> ScannerCycleRecoveryMarker {
    let cycle = CurrentCycle {
        current: 3,
        next: 42,
        ..Default::default()
    };
    save_config(
        store.clone(),
        DATA_USAGE_BLOOM_NAME_PATH.as_str(),
        encode_scanner_cycle_state(&cycle, 7).expect("cycle encoding"),
    )
    .await
    .expect("persist cycle");
    let usage = DataUsageInfo {
        scanner_epoch: Some(7),
        scanner_cycle: Some(41),
        ..complete_usage_with_bucket_count(Some(std::time::SystemTime::UNIX_EPOCH), 0)
    };
    save_config(
        store.clone(),
        DATA_USAGE_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&usage).expect("usage encoding"),
    )
    .await
    .expect("persist usage floor");
    let marker = ScannerCycleRecoveryMarker {
        schema_version: 1,
        primary_revision: "previous-primary".to_string(),
        generation: 41,
        leader_epoch: 7,
        classification: "corrupt".to_string(),
        first_detected_at_unix_secs: 1,
        last_attempt_at_unix_secs: 2,
        retry_count: 1,
        reason: "operator reset in progress".to_string(),
        path: DATA_USAGE_BLOOM_NAME_PATH.clone(),
        quarantine_path: DATA_USAGE_BLOOM_RECOVERY_PATH.clone(),
        state: state.to_string(),
    };
    save_config(
        store.clone(),
        DATA_USAGE_BLOOM_RECOVERY_PATH.as_str(),
        serde_json::to_vec(&marker).expect("marker encoding"),
    )
    .await
    .expect("persist operator marker");
    marker
}

async fn persisted_state(store: &Arc<ECStore>) -> Vec<(Option<Vec<u8>>, DataUsageCacheRevision)> {
    let mut state = Vec::new();
    for path in [
        DATA_USAGE_BLOOM_NAME_PATH.as_str(),
        DATA_USAGE_BLOOM_RECOVERY_PATH.as_str(),
        DATA_USAGE_OBJ_NAME_PATH.as_str(),
    ] {
        state.push(
            read_config_with_revision(store.clone(), path)
                .await
                .expect("read exact metadata revision"),
        );
    }
    state
}

async fn seed_transient_cycle_read_failure() -> ScannerCycleRecoveryStatus {
    let store = Arc::new(MemoryConfigStore::default());
    let error = EcstoreError::InsufficientReadQuorum(RUSTFS_META_BUCKET.to_string(), DATA_USAGE_BLOOM_NAME_PATH.clone());
    let expected_error = format!("Scanner error: failed to inspect scanner cycle state: {error}");
    store
        .read_errors
        .lock()
        .await
        .insert(memory_config_key(RUSTFS_META_BUCKET, DATA_USAGE_BLOOM_NAME_PATH.as_str()), error);
    let ScannerCycleStateStartup::Transient(error) = load_scanner_cycle_state_for_startup(store).await else {
        panic!("a quorum outage must produce transient cycle recovery");
    };
    assert_eq!(error.to_string(), expected_error);
    let status = scanner_cycle_recovery_status();
    assert_eq!(status.state, "transient");
    assert!(status.retryable);
    assert_eq!(status.classification, None);
    status
}

#[tokio::test]
#[serial]
async fn issue_8297_contended_follower_clears_only_transient_cycle_recovery() {
    temp_env::async_with_vars([("RUSTFS_LOCK_ACQUIRE_TIMEOUT", Some("1"))], async {
        let (_dir, store) = setup_scanner_cycle_store().await;
        seed_cleanup(&store, "cleanup-pending").await;
        let before = persisted_state(&store).await;
        let lock = store
            .new_ns_lock(RUSTFS_META_BUCKET, "leader.lock")
            .await
            .expect("leader lock");
        let guard = lock
            .get_write_lock_quiet(Duration::from_secs(1))
            .await
            .expect("hold live leader");
        let transient = seed_transient_cycle_read_failure().await;
        let retry = record_scanner_cycle_recovery_retry(MAX_SCANNER_CYCLE_RECOVERY_RETRIES, Duration::from_secs(1));
        assert_eq!(retry.attempt, MAX_SCANNER_CYCLE_RECOVERY_RETRIES);
        let backoff = scanner_cycle_recovery_status();
        assert_eq!(backoff.state, "backoff");
        assert!(backoff.retryable, "budget exhaustion must stay retryable: {backoff:?}");
        assert!(backoff.next_attempt_at_unix_secs.is_some());
        let mut cases = vec![(transient, true), (backoff, true)];
        for (state, classification, retryable) in [
            ("recovery-required", None, false),
            ("blocked", None, false),
            ("blocked", Some("corrupt"), false),
            ("cleanup-pending", None, true),
            ("cleanup-pending", Some("corrupt"), true),
            ("usage_floor_load_failed", Some("usage_floor_load_failed"), true),
            ("usage_floor_recovery_pending", Some("legacy_empty_usage_floor"), true),
            ("backoff", Some("usage_floor_load_failed"), true),
            ("cache_cycle_ahead", Some("cache_cycle_ahead"), true),
        ] {
            cases.push((
                ScannerCycleRecoveryStatus {
                    state: state.to_string(),
                    classification: classification.map(str::to_string),
                    retry_count: 5,
                    max_retries: MAX_SCANNER_CYCLE_RECOVERY_RETRIES,
                    retryable,
                    reason: Some("preserve recovery state".to_string()),
                    ..Default::default()
                },
                false,
            ));
        }
        let runtime = ScannerRuntimeGuard::new();
        for (status, clear) in cases {
            let expected = serde_json::to_value(&status).expect("expected recovery status");
            publish_scanner_cleanup_status(status, None).expect("seed local recovery status");
            let outcome = tokio::time::timeout(
                Duration::from_secs(30),
                run_data_scanner_with_maintenance_state(
                    CancellationToken::new(),
                    store.clone(),
                    ScannerMaintenanceFeatures::default(),
                    None,
                    runtime.startup_token(),
                    &mut None,
                ),
            )
            .await
            .expect("contended scanner iteration must finish")
            .expect("lock contention is a normal follower outcome");
            assert_eq!(outcome, ScannerIterationOutcome::LeadershipUnavailable);
            assert_eq!(scanner_cycle_schedule_status().execution_role, "follower");
            let actual = scanner_cycle_recovery_status();
            if clear {
                assert_eq!(actual.state, "healthy", "stale follower recovery: {expected}");
                assert_eq!(actual.retry_count, 0);
                assert!(!actual.retryable);
            } else {
                assert_eq!(serde_json::to_value(actual).expect("actual recovery status"), expected);
            }
            assert!(!guard.is_lock_lost(), "follower must not revoke the leader");
            assert_eq!(persisted_state(&store).await, before, "follower must not rewrite durable recovery state");
        }
    })
    .await;
}

#[tokio::test]
#[serial]
async fn scanner_supervisor_reacquires_leadership_before_the_next_scan_interval() {
    temp_env::async_with_vars(
        [
            (ENV_SCANNER_CYCLE, Some("900")),
            (ENV_SCANNER_START_DELAY_SECS, Some("1")),
            ("RUSTFS_LOCK_ACQUIRE_TIMEOUT", Some("1")),
        ],
        async {
            crate::runtime_config::refresh_scanner_runtime_config_for_tests();
            let (_dir, store) = setup_scanner_cycle_store().await;
            let lock = store
                .new_ns_lock(RUSTFS_META_BUCKET, "leader.lock")
                .await
                .expect("scanner leader lock");
            let mut incumbent = lock
                .get_write_lock_quiet(Duration::from_secs(1))
                .await
                .expect("incumbent leadership");
            let ctx = CancellationToken::new();
            let _cancel_on_drop = ctx.clone().drop_guard();
            let startup = ScannerStartupObservedProbe::install();
            reset_scanner_cycle_schedule();
            let supervisor = init_data_scanner_task_with_storage(ctx.clone(), store, ScannerRuntimeGuard::new()).await;
            let contended = tokio::time::timeout(Duration::from_secs(15), async {
                while scanner_cycle_schedule_status().execution_role != "follower" {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await;
            assert!(incumbent.release(), "release the incumbent after observing the follower");
            let reacquired = tokio::time::timeout(Duration::from_secs(20), startup.state.observed.notified()).await;
            let holding_leadership = global_metrics().report().await.leader_lock_held_by_this_process;
            ctx.cancel();
            startup.resume();
            tokio::time::timeout(Duration::from_secs(15), supervisor)
                .await
                .expect("cancelled supervisor must stop")
                .expect("scanner supervisor must join");
            contended.expect("scanner must first observe the incumbent");
            reacquired.expect("scanner must retry leadership independently of the 900 second scan interval");
            assert!(holding_leadership, "the same supervisor must acquire the released lock");
        },
    )
    .await;
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

#[tokio::test]
#[serial]
async fn issue_8297_supervisor_recovers_paused_follower_without_restart() {
    temp_env::async_with_vars(
        [
            ("RUSTFS_LOCK_ACQUIRE_TIMEOUT", Some("1")),
            (ENV_SCANNER_START_DELAY_SECS, Some("0")),
            (ENV_SCANNER_CYCLE, Some("1")),
        ],
        async {
            let (_dir, store) = setup_scanner_cycle_store().await;
            seed_cleanup(&store, "cleanup-pending").await;
            let before = persisted_state(&store).await;
            let lock = store
                .new_ns_lock(RUSTFS_META_BUCKET, "leader.lock")
                .await
                .expect("leader lock");
            let guard = lock
                .get_write_lock_quiet(Duration::from_secs(1))
                .await
                .expect("hold live leader");
            for attempt in 1..=MAX_SCANNER_CYCLE_RECOVERY_RETRIES {
                seed_transient_cycle_read_failure().await;
                assert_eq!(record_scanner_cycle_recovery_retry(attempt, Duration::from_secs(1)).attempt, attempt);
            }
            let backoff = scanner_cycle_recovery_status();
            assert_eq!(backoff.state, "backoff");
            assert!(backoff.retryable);
            assert!(!crate::scanner_runtime_initialized(), "test must own the scanner runtime");
            let ctx = CancellationToken::new();
            let _cancel_on_drop = ctx.clone().drop_guard();
            init_data_scanner_with_storage(ctx.clone(), store.clone(), ScannerRuntimeGuard::new()).await;
            assert!(crate::scanner_runtime_initialized());
            let recovered = tokio::time::timeout(Duration::from_secs(30), async {
                while scanner_cycle_recovery_status().state != "healthy" {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            ctx.cancel();
            tokio::time::timeout(Duration::from_secs(15), async {
                while crate::scanner_runtime_initialized() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("cancelled scanner supervisor must stop");
            recovered.expect("follower must recover without waiting out the backoff or restarting the process");
            assert_eq!(scanner_cycle_schedule_status().execution_role, "follower");
            let status = scanner_cycle_recovery_status();
            assert_eq!(status.retry_count, 0);
            assert!(!status.retryable);
            assert!(!guard.is_lock_lost(), "supervisor must not revoke the leader");
            assert_eq!(persisted_state(&store).await, before, "supervisor must leave durable recovery untouched");
        },
    )
    .await;
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

#[tokio::test]
#[serial]
async fn enabled_scanner_startup_returns_owned_supervisor_handle() {
    temp_env::async_with_vars([(ENV_SCANNER_CYCLE, Some("1")), (ENV_SCANNER_START_DELAY_SECS, Some("0"))], async {
        crate::runtime_config::refresh_scanner_runtime_config_for_tests();
        crate::scanner_io::clear_dirty_usage_buckets_for_tests();
        global_metrics().set_cycle(None).await;
        let (_dir, store) = setup_scanner_cycle_store().await;
        assert!(!crate::scanner_runtime_initialized(), "test must own the scanner runtime");
        let ctx = CancellationToken::new();
        let _cancel_on_drop = ctx.clone().drop_guard();
        let startup_probe = ScannerStartupObservedProbe::install();
        let mut supervisor = init_scanner_with_recovery(ctx.clone(), store, true)
            .await
            .expect("enabled startup must return its actual supervisor handle");

        startup_probe.wait().await;
        assert!(crate::scanner_runtime_initialized(), "the observed supervisor owns its runtime guard");
        assert!(!supervisor.is_finished(), "the observed supervisor remains in flight");
        ctx.cancel();
        assert!(
            futures::poll!(&mut supervisor).is_pending(),
            "cancellation cannot join the supervisor before its observed work is released"
        );
        startup_probe.resume();
        drop(startup_probe);
        tokio::time::timeout(Duration::from_secs(15), supervisor)
            .await
            .expect("cancelled supervisor must join within the existing test bound")
            .expect("the exact enabled supervisor must exit successfully");
        assert!(
            !crate::scanner_runtime_initialized(),
            "joining releases the actual supervisor runtime guard"
        );
    })
    .await;
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

async fn run_disabled_startup(ctx: CancellationToken, store: Arc<ECStore>) {
    let initialized_before = crate::scanner_runtime_initialized();
    let cleanup = init_scanner_with_recovery(ctx, store, false).await;
    if let Some(cleanup) = cleanup {
        tokio::time::timeout(Duration::from_secs(15), cleanup)
            .await
            .expect("finite disabled cleanup attempt")
            .expect("cleanup task should not panic");
    }
    assert_eq!(
        crate::scanner_runtime_initialized(),
        initialized_before,
        "disabled recovery must not start the normal scanner runtime"
    );
}

fn recovery_intent_request(key: &str, actor: &str) -> ScannerRecoveryIntentRequest {
    ScannerRecoveryIntentRequest {
        action: SCANNER_RECOVERY_INTENT_ACTION_USAGE_FULL_REBUILD.to_string(),
        mode: "full-rebuild".to_string(),
        idempotency_key: key.to_string(),
        actor_sha256: scanner_recovery_actor_sha256(actor),
    }
}

fn synthetic_recovery_intent_record(intent_id: String, state: &str) -> ScannerRecoveryIntentRecord {
    ScannerRecoveryIntentRecord {
        schema_version: 1,
        intent_id,
        action: SCANNER_RECOVERY_INTENT_ACTION_USAGE_FULL_REBUILD.to_string(),
        mode: "full-rebuild".to_string(),
        state: state.to_string(),
        actor_sha256: "a".repeat(64),
        idempotency_key_sha256: "b".repeat(64),
        request_sha256: "c".repeat(64),
        accepted_at_unix_secs: 1,
    }
}

async fn assert_reset_fences(store: &Arc<ECStore>) {
    let data = read_config(store.clone(), DATA_USAGE_BLOOM_NAME_PATH.as_str())
        .await
        .expect("cycle remains durable");
    let (cycle, epoch) = decode_scanner_cycle_state(&data).expect("valid preserved cycle");
    assert_eq!((cycle.current, cycle.next, epoch), (3, 42, 8));
    let usage: DataUsageInfo = serde_json::from_slice(
        &read_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str())
            .await
            .expect("durable usage fence"),
    )
    .expect("valid usage");
    assert_eq!(usage.scanner_epoch, Some(8));
    assert_eq!(usage.scanner_cycle, Some(41));
    assert!(matches!(
        read_config(store.clone(), DATA_USAGE_BLOOM_RECOVERY_PATH.as_str()).await,
        Err(EcstoreError::ConfigNotFound)
    ));
}

async fn assert_rebuilt_reset_fences(store: &Arc<ECStore>, expected_epoch: u64) {
    let data = read_config(store.clone(), DATA_USAGE_BLOOM_NAME_PATH.as_str())
        .await
        .expect("rebuilt cycle remains durable");
    let (cycle, epoch) = decode_scanner_cycle_state(&data).expect("valid rebuilt cycle");
    assert_eq!((cycle.current, cycle.next, epoch), (0, 42, expected_epoch));
    let usage: DataUsageInfo = serde_json::from_slice(
        &read_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str())
            .await
            .expect("durable rebuilt usage fence"),
    )
    .expect("valid usage");
    assert_eq!(usage.scanner_epoch, Some(expected_epoch));
    assert_eq!(usage.scanner_cycle, Some(41));
    assert!(matches!(
        read_config(store.clone(), DATA_USAGE_BLOOM_RECOVERY_PATH.as_str()).await,
        Err(EcstoreError::ConfigNotFound)
    ));
}

#[test]
fn scanner_reset_crash_child_process_fixture() {
    let Ok(root) = std::env::var("RUSTFS_SCANNER_RESET_CRASH_ROOT") else {
        return;
    };
    let stage = match std::env::var("RUSTFS_SCANNER_RESET_CRASH_STAGE").as_deref() {
        Ok("primary-read") => cleanup_io_fault::Stage::PrimaryRead,
        Ok("primary-write") => cleanup_io_fault::Stage::PrimaryWrite,
        Ok("usage-fence") => cleanup_io_fault::Stage::UsageFence,
        other => panic!("unexpected reset crash stage: {other:?}"),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("child runtime should build");
    runtime.block_on(async {
        let store = setup_scanner_cycle_store_at_path(std::path::Path::new(&root), false, 1).await;
        if stage == cleanup_io_fault::Stage::UsageFence {
            save_config(store.clone(), DATA_USAGE_BLOOM_NAME_PATH.as_str(), b"corrupt-cycle".to_vec())
                .await
                .expect("force child through reconstruction branch");
        }
        let injection = cleanup_io_fault::install(&store, stage, false);
        let error = resume_scanner_cycle_cleanup(CancellationToken::new(), store)
            .await
            .expect_err("child should stop at the injected owned I/O boundary");
        assert!(injection.fired_while_owned());
        let expected = match stage {
            cleanup_io_fault::Stage::PrimaryRead => "injected primary read failure",
            cleanup_io_fault::Stage::PrimaryWrite => "injected primary write failure",
            cleanup_io_fault::Stage::UsageFence => "injected usage fence failure",
        };
        assert!(error.to_string().contains(expected), "{error}");
    });
    std::process::exit(77);
}

#[tokio::test]
#[serial]
async fn disabled_cleanup_recovers_after_child_process_crash_boundaries() {
    for (name, expected_rebuilt_epoch) in [("primary-read", None), ("primary-write", None), ("usage-fence", Some(9))] {
        let temp_dir = tempfile::tempdir().expect("crash fixture directory");
        let store = setup_scanner_cycle_store_at_path(temp_dir.path(), false, 1).await;
        seed_cleanup(&store, "cleanup-pending").await;
        drop(store);

        let status = std::process::Command::new(std::env::current_exe().expect("test binary path"))
            .arg("scanner::tests::recovery_control::scanner_reset_crash_child_process_fixture")
            .arg("--exact")
            .arg("--nocapture")
            .env("RUSTFS_SCANNER_RESET_CRASH_ROOT", temp_dir.path())
            .env("RUSTFS_SCANNER_RESET_CRASH_STAGE", name)
            .status()
            .expect("child crash fixture should start");
        assert_eq!(status.code(), Some(77), "{name} child did not reach the owned crash boundary");

        let restarted = setup_scanner_cycle_store_at_path(temp_dir.path(), false, 1).await;
        run_disabled_startup(CancellationToken::new(), restarted.clone()).await;
        if let Some(epoch) = expected_rebuilt_epoch {
            assert_rebuilt_reset_fences(&restarted, epoch).await;
        } else {
            assert_reset_fences(&restarted).await;
        }
    }
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_accept_is_durable_and_idempotent() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let request = recovery_intent_request("intent-key-0001", "operator-a");

    let first = accept_scanner_usage_recovery_intent(store.clone(), request.clone())
        .await
        .expect("first intent should persist");
    let record = match first {
        ScannerRecoveryIntentAcceptResult::Accepted { record } => record,
        other => panic!("first request must create a durable intent: {other:?}"),
    };
    assert_eq!(record.state, "accepted");
    assert_eq!(record.action, SCANNER_RECOVERY_INTENT_ACTION_USAGE_FULL_REBUILD);
    assert_ne!(record.idempotency_key_sha256, request.idempotency_key);

    let restarted = restart_scanner_cycle_store_from(&store).await;
    let queried = get_scanner_usage_recovery_intent(restarted.clone(), &record.intent_id)
        .await
        .expect("persisted intent should read after restart")
        .expect("persisted intent should exist");
    assert_eq!(queried, record);

    let replay = accept_scanner_usage_recovery_intent(restarted, request)
        .await
        .expect("lost response retry should be idempotent");
    assert_eq!(replay, ScannerRecoveryIntentAcceptResult::Replayed { record });
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_read_waits_for_the_transition_writer() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let id = "d".repeat(64);
    let path = format!(".usage.v2.recovery-intents/{id}.json");
    let record = synthetic_recovery_intent_record(id.clone(), "running");
    save_config(store.clone(), &path, serde_json::to_vec(&record).expect("encode intent"))
        .await
        .expect("persist running intent");

    let lock = store.new_ns_lock(RUSTFS_META_BUCKET, &path).await.expect("intent lock");
    let writer = lock
        .get_write_lock_quiet(Duration::from_secs(1))
        .await
        .expect("hold the transition writer");
    let mut read = Box::pin(get_scanner_usage_recovery_intent(store, &id));
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut read).await.is_err(),
        "a status read must not access an intent while the writer is replacing its shards"
    );
    drop(writer);
    let observed = tokio::time::timeout(Duration::from_secs(5), read)
        .await
        .expect("the same read should resume after the writer releases the lock")
        .expect("read intent after transition");
    assert_eq!(observed, Some(record));
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_accept_requires_confirmed_readback() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let _fault = recovery_intent_accept_fault::corrupt_next_accept_readback();
    let error =
        accept_scanner_usage_recovery_intent(store.clone(), recovery_intent_request("intent-key-0001-readback", "operator-a"))
            .await
            .expect_err("accept must fail when the just-written intent cannot be confirmed");
    assert!(error.to_string().contains("scanner recovery intent is invalid"), "{error}");

    let restarted = restart_scanner_cycle_store_from(&store).await;
    let error = scanner_usage_recovery_intents_for_startup(&CancellationToken::new(), restarted)
        .await
        .expect_err("unconfirmed corrupt intent must remain a fail-closed startup error");
    assert!(error.to_string().contains("scanner recovery intent is invalid"), "{error}");
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_accept_replays_if_execution_advances_before_readback() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let request = recovery_intent_request("intent-key-0001-running", "operator-a");
    let _fault = recovery_intent_accept_fault::advance_next_accept_readback_to_running();
    let replay = accept_scanner_usage_recovery_intent(store.clone(), request.clone())
        .await
        .expect("same request advanced by execution remains idempotent");
    let record = match replay {
        ScannerRecoveryIntentAcceptResult::Replayed { record } => record,
        other => panic!("advanced same-request record must replay instead of conflict: {other:?}"),
    };
    assert_eq!(record.state, "running");

    let retry = accept_scanner_usage_recovery_intent(store, request)
        .await
        .expect("lost response retry observes the running durable record");
    assert_eq!(retry, ScannerRecoveryIntentAcceptResult::Replayed { record });
}

#[tokio::test]
#[serial]
async fn concurrent_scanner_recovery_intent_acceptance_uses_one_durable_record() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let request = recovery_intent_request("intent-key-0001-concurrent", "operator-a");
    let mut tasks = Vec::new();
    for _ in 0..12 {
        let store = store.clone();
        let request = request.clone();
        tasks.push(tokio::spawn(async move {
            accept_scanner_usage_recovery_intent(store, request)
                .await
                .expect("concurrent same-key accept should converge")
        }));
    }

    let mut accepted = 0usize;
    let mut replayed = 0usize;
    let mut records = Vec::new();
    for task in tasks {
        match task.await.expect("accept task should not panic") {
            ScannerRecoveryIntentAcceptResult::Accepted { record } => {
                accepted += 1;
                records.push(record);
            }
            ScannerRecoveryIntentAcceptResult::Replayed { record } => {
                replayed += 1;
                records.push(record);
            }
            other => panic!("same-key accepts must not conflict: {other:?}"),
        }
    }
    assert_eq!(accepted, 1, "exactly one request may win the missing-record CAS");
    assert_eq!(replayed, 11, "all other same-key requests must replay the durable winner");
    assert!(
        records.windows(2).all(|pair| pair[0] == pair[1]),
        "all accepts must return the same durable identity"
    );

    let restarted = restart_scanner_cycle_store_from(&store).await;
    let replayable = scanner_usage_recovery_intents_for_startup(&CancellationToken::new(), restarted.clone())
        .await
        .expect("startup should rediscover the single indexed intent");
    assert_eq!(replayable, vec![records[0].intent_id.clone()]);
    let replay = accept_scanner_usage_recovery_intent(restarted, request)
        .await
        .expect("lost response after restart should replay the same record");
    assert_eq!(
        replay,
        ScannerRecoveryIntentAcceptResult::Replayed {
            record: records[0].clone()
        }
    );
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_executor_persists_completed_progress() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let request = recovery_intent_request("intent-key-0001-exec", "operator-a");

    let record = match accept_scanner_usage_recovery_intent(store.clone(), request.clone())
        .await
        .expect("intent should persist")
    {
        ScannerRecoveryIntentAcceptResult::Accepted { record } => record,
        other => panic!("first request must create a durable intent: {other:?}"),
    };

    let reset = run_scanner_usage_recovery_intent(CancellationToken::new(), store.clone(), record.intent_id.clone())
        .await
        .expect("accepted intent should execute")
        .expect("accepted intent should produce a reset");
    assert_eq!(reset.status, "reset");
    assert_eq!(reset.mode, "full-rebuild");

    let completed = get_scanner_usage_recovery_intent(store.clone(), &record.intent_id)
        .await
        .expect("completed intent should read")
        .expect("completed intent should remain durable");
    assert_eq!(completed.state, "completed");
    assert_eq!(completed.intent_id, record.intent_id);

    let restarted = restart_scanner_cycle_store_from(&store).await;
    let replay = accept_scanner_usage_recovery_intent(restarted.clone(), request)
        .await
        .expect("lost response retry should return the durable completed intent");
    assert_eq!(replay, ScannerRecoveryIntentAcceptResult::Replayed { record: completed });
    let rerun = run_scanner_usage_recovery_intent(CancellationToken::new(), restarted, record.intent_id)
        .await
        .expect("terminal intent should not be an execution error");
    assert!(rerun.is_none(), "completed intent must not start a second reset");
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_executor_persists_failed_progress() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let record = match accept_scanner_usage_recovery_intent(
        store.clone(),
        recovery_intent_request("intent-key-0001-failed", "operator-a"),
    )
    .await
    .expect("intent should persist")
    {
        ScannerRecoveryIntentAcceptResult::Accepted { record } => record,
        other => panic!("first request must create a durable intent: {other:?}"),
    };

    let ctx = CancellationToken::new();
    ctx.cancel();
    let error = run_scanner_usage_recovery_intent(ctx, store.clone(), record.intent_id.clone())
        .await
        .expect_err("cancelled intent execution should fail");
    assert!(error.to_string().contains("cancelled"), "{error}");

    let failed = get_scanner_usage_recovery_intent(store, &record.intent_id)
        .await
        .expect("failed intent should read")
        .expect("failed intent should remain durable");
    assert_eq!(failed.state, "failed");
    assert_eq!(failed.intent_id, record.intent_id);
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_startup_discovers_only_non_terminal_records() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let accepted = match accept_scanner_usage_recovery_intent(
        store.clone(),
        recovery_intent_request("intent-key-0001-startup-accepted", "operator-a"),
    )
    .await
    .expect("accepted startup intent should persist")
    {
        ScannerRecoveryIntentAcceptResult::Accepted { record } => record,
        other => panic!("first request must create accepted startup intent: {other:?}"),
    };
    let mut running = match accept_scanner_usage_recovery_intent(
        store.clone(),
        recovery_intent_request("intent-key-0001-startup-running", "operator-a"),
    )
    .await
    .expect("running startup intent should persist")
    {
        ScannerRecoveryIntentAcceptResult::Accepted { record } => record,
        other => panic!("first request must create running startup intent: {other:?}"),
    };
    running.state = "running".to_string();
    let running_path = format!(".usage.v2.recovery-intents/{}.json", running.intent_id);
    save_config(
        store.clone(),
        &running_path,
        serde_json::to_vec(&running).expect("running intent should encode"),
    )
    .await
    .expect("running intent override should persist");

    for (key, state) in [
        ("intent-key-0001-startup-completed", "completed"),
        ("intent-key-0001-startup-failed", "failed"),
    ] {
        let mut terminal = match accept_scanner_usage_recovery_intent(store.clone(), recovery_intent_request(key, "operator-a"))
            .await
            .expect("terminal startup intent should persist")
        {
            ScannerRecoveryIntentAcceptResult::Accepted { record } => record,
            other => panic!("first request must create terminal startup intent: {other:?}"),
        };
        terminal.state = state.to_string();
        let path = format!(".usage.v2.recovery-intents/{}.json", terminal.intent_id);
        save_config(
            store.clone(),
            &path,
            serde_json::to_vec(&terminal).expect("terminal intent should encode"),
        )
        .await
        .expect("terminal intent override should persist");
    }
    save_config(store.clone(), ".usage.v2.recovery-intents/not-a-sha.json", b"{}".to_vec())
        .await
        .expect("foreign startup key should persist");

    let restarted = restart_scanner_cycle_store_from(&store).await;
    let replayable = scanner_usage_recovery_intents_for_startup(&CancellationToken::new(), restarted)
        .await
        .expect("startup discovery should tolerate terminal and foreign records");
    let replayable = replayable.into_iter().collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        replayable,
        [accepted.intent_id, running.intent_id].into_iter().collect(),
        "startup discovery must only re-drive accepted/running durable intents"
    );
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_startup_pages_past_terminal_records() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    for index in 0..70 {
        let intent_id = format!("{index:064x}");
        let path = format!(".usage.v2.recovery-intents/{intent_id}.json");
        let terminal = synthetic_recovery_intent_record(intent_id, "completed");
        save_config(
            store.clone(),
            &path,
            serde_json::to_vec(&terminal).expect("terminal paging fixture should encode"),
        )
        .await
        .expect("terminal paging fixture should persist");
    }
    let pending_id = "f".repeat(64);
    let pending = synthetic_recovery_intent_record(pending_id.clone(), "accepted");
    save_config(
        store.clone(),
        &format!(".usage.v2.recovery-intents/{pending_id}.json"),
        serde_json::to_vec(&pending).expect("pending paging fixture should encode"),
    )
    .await
    .expect("pending paging fixture should persist");

    let restarted = restart_scanner_cycle_store_from(&store).await;
    let replayable = scanner_usage_recovery_intents_for_startup(&CancellationToken::new(), restarted)
        .await
        .expect("startup discovery should page past terminal records");
    assert_eq!(replayable, vec![pending_id]);
}

async fn restart_with_intent_replicas(id: &str, payload: Vec<u8>, copies: usize) -> (tempfile::TempDir, Arc<ECStore>) {
    use crate::storage_api::scan::ObjectIO as _;

    let (dir, store) = setup_scanner_cycle_store().await;
    let path = format!(".usage.v2.recovery-intents/{id}.json");
    let opts = ObjectOptions {
        max_parity: true,
        write_completion: WriteCompletion::TailDrained,
        ..Default::default()
    };
    store
        .put_object(RUSTFS_META_BUCKET, &path, &mut PutObjReader::from_vec(payload), &opts)
        .await
        .expect("persist intent on all disks before taking replicas offline");
    for disk in copies..4 {
        let replica = dir
            .path()
            .join(format!("pool0/disk{disk}"))
            .join(RUSTFS_META_BUCKET)
            .join(&path);
        tokio::fs::rename(replica, dir.path().join(format!("offline-{disk}")))
            .await
            .expect("move replica outside the set");
    }
    (dir, restart_scanner_cycle_store_from(&store).await)
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_startup_discovers_a_pending_record_with_one_missing_replica() {
    let id = "a".repeat(64);
    let pending = synthetic_recovery_intent_record(id.clone(), "accepted");
    let (_dir, restarted) = restart_with_intent_replicas(&id, serde_json::to_vec(&pending).expect("intent"), 3).await;
    let record = get_scanner_usage_recovery_intent(restarted.clone(), &id)
        .await
        .expect("read intent")
        .expect("intent still has quorum");
    assert_eq!(record.state, "accepted");
    let replayable = scanner_usage_recovery_intents_for_startup(&CancellationToken::new(), restarted)
        .await
        .expect("discover pending intent");
    assert_eq!(replayable, vec![id]);
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_startup_rejects_a_corrupt_record_with_one_missing_replica() {
    let id = "b".repeat(64);
    let (_dir, restarted) = restart_with_intent_replicas(&id, b"{corrupt".to_vec(), 3).await;
    let error = get_scanner_usage_recovery_intent(restarted.clone(), &id)
        .await
        .expect_err("quorum read should detect corrupt bytes");
    assert!(error.to_string().contains("scanner recovery intent is invalid"), "{error}");
    let error = scanner_usage_recovery_intents_for_startup(&CancellationToken::new(), restarted)
        .await
        .expect_err("startup must report the same corruption");
    assert!(error.to_string().contains("scanner recovery intent is invalid"), "{error}");
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_startup_does_not_replay_a_lone_replica() {
    let id = "c".repeat(64);
    let pending = synthetic_recovery_intent_record(id.clone(), "accepted");
    let (_dir, restarted) = restart_with_intent_replicas(&id, serde_json::to_vec(&pending).expect("intent"), 1).await;
    let replayable = scanner_usage_recovery_intents_for_startup(&CancellationToken::new(), restarted)
        .await
        .expect("a lone stale replica does not constitute a committed intent");
    assert!(replayable.is_empty());
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_startup_rejects_corrupt_pending_record() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let record = match accept_scanner_usage_recovery_intent(
        store.clone(),
        recovery_intent_request("intent-key-0001-startup-corrupt", "operator-a"),
    )
    .await
    .expect("corrupt startup fixture intent should persist")
    {
        ScannerRecoveryIntentAcceptResult::Accepted { record } => record,
        other => panic!("first request must create corrupt startup fixture: {other:?}"),
    };
    let path = format!(".usage.v2.recovery-intents/{}.json", record.intent_id);
    save_config(store.clone(), &path, b"{corrupt".to_vec())
        .await
        .expect("corrupt intent payload should persist");
    crate::scanner_io::tests::wait_for_namespace_commit_tails(store.as_ref()).await;

    let restarted = restart_scanner_cycle_store_from(&store).await;
    let error = scanner_usage_recovery_intents_for_startup(&CancellationToken::new(), restarted)
        .await
        .expect_err("startup discovery must not silently drop corrupt pending intent records");
    assert!(error.to_string().contains("scanner recovery intent is invalid"), "{error}");
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_disabled_startup_replays_non_terminal_intent() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let record = match accept_scanner_usage_recovery_intent(
        store.clone(),
        recovery_intent_request("intent-key-0001-startup-exec", "operator-a"),
    )
    .await
    .expect("startup execution intent should persist")
    {
        ScannerRecoveryIntentAcceptResult::Accepted { record } => record,
        other => panic!("first request must create startup execution intent: {other:?}"),
    };

    let restarted = restart_scanner_cycle_store_from(&store).await;
    run_disabled_startup(CancellationToken::new(), restarted.clone()).await;

    let completed = get_scanner_usage_recovery_intent(restarted, &record.intent_id)
        .await
        .expect("startup-replayed intent should read")
        .expect("startup-replayed intent should remain durable");
    assert_eq!(completed.state, "completed");
    assert_eq!(completed.intent_id, record.intent_id);
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_rejects_same_namespace_conflict() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let request = recovery_intent_request("intent-key-0002", "operator-a");
    let record = match accept_scanner_usage_recovery_intent(store.clone(), request.clone())
        .await
        .expect("first intent should persist")
    {
        ScannerRecoveryIntentAcceptResult::Accepted { record } => record,
        other => panic!("first request must create a durable intent: {other:?}"),
    };

    let mut unsupported = request.clone();
    unsupported.mode = "future-mode".to_string();
    let error = accept_scanner_usage_recovery_intent(store.clone(), unsupported)
        .await
        .expect_err("unsupported mode must fail before it can collide with a durable record");
    assert!(error.to_string().contains("mode is unsupported"));

    let same_key_other_actor = recovery_intent_request("intent-key-0002", "operator-b");
    let accepted_other_actor = accept_scanner_usage_recovery_intent(store.clone(), same_key_other_actor)
        .await
        .expect("another actor owns an independent idempotency namespace");
    assert!(matches!(accepted_other_actor, ScannerRecoveryIntentAcceptResult::Accepted { .. }));

    let path = format!(".usage.v2.recovery-intents/{}.json", record.intent_id);
    let mut existing = record.clone();
    existing.request_sha256 = scanner_recovery_actor_sha256("different-request");
    save_config(store.clone(), &path, serde_json::to_vec(&existing).expect("mutated record should encode"))
        .await
        .expect("mutate durable record");
    let conflict = accept_scanner_usage_recovery_intent(store, request)
        .await
        .expect("same namespace collision should be reported");
    assert_eq!(
        conflict,
        ScannerRecoveryIntentAcceptResult::Conflict {
            existing: ScannerRecoveryIntentConflict {
                intent_id: record.intent_id,
                state: "accepted".to_string(),
            },
        }
    );
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_query_rejects_corrupt_or_unknown_records() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let request = recovery_intent_request("intent-key-0003", "operator-a");
    let record = match accept_scanner_usage_recovery_intent(store.clone(), request)
        .await
        .expect("first intent should persist")
    {
        ScannerRecoveryIntentAcceptResult::Accepted { record } => record,
        other => panic!("first request must create a durable intent: {other:?}"),
    };
    let path = format!(".usage.v2.recovery-intents/{}.json", record.intent_id);
    save_config(store.clone(), &path, b"{corrupt".to_vec())
        .await
        .expect("corrupt durable record");
    let error = get_scanner_usage_recovery_intent(store.clone(), &record.intent_id)
        .await
        .expect_err("corrupt intent must not decode as absent");
    assert!(error.to_string().contains("scanner recovery intent is invalid"));

    let mut future = serde_json::to_value(&record).expect("record value");
    future["future_writer_capability"] = serde_json::json!("durable-accept-v2");
    save_config(store.clone(), &path, serde_json::to_vec(&future).expect("future record should encode"))
        .await
        .expect("future durable record");
    let error = get_scanner_usage_recovery_intent(store.clone(), &record.intent_id)
        .await
        .expect_err("future writer payload must not decode as a known terminal state");
    assert!(error.to_string().contains("scanner recovery intent is invalid"));

    let unknown = get_scanner_usage_recovery_intent(store, &scanner_recovery_actor_sha256("missing"))
        .await
        .expect("missing intent should read as absent");
    assert!(unknown.is_none());
}

#[tokio::test]
#[serial]
async fn scanner_recovery_intent_query_rejects_oversized_records() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let intent_id = scanner_recovery_actor_sha256("oversized-intent");
    let path = format!(".usage.v2.recovery-intents/{intent_id}.json");
    save_config(store.clone(), &path, vec![b'a'; 16 * 1024 + 1])
        .await
        .expect("oversized durable record");

    let error = get_scanner_usage_recovery_intent(store, &intent_id)
        .await
        .expect_err("oversized intent must not be materialized");
    assert!(error.to_string().contains("bounded object size"), "{error}");
}

#[tokio::test]
#[serial]
async fn disabled_cleanup_reopens_persisted_intent_without_starting_scanner() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    seed_cleanup(&store, "cleanup-pending").await;
    let restarted = restart_scanner_cycle_store_from(&store).await;
    run_disabled_startup(CancellationToken::new(), restarted.clone()).await;
    assert_reset_fences(&restarted).await;
    let completed = persisted_state(&restarted).await;
    run_disabled_startup(CancellationToken::new(), restarted.clone()).await;
    assert_eq!(
        persisted_state(&restarted).await,
        completed,
        "a later startup without an intent must not reset again"
    );
}

#[tokio::test]
#[serial]
async fn disabled_cleanup_does_not_authorize_blocked_unknown_or_corrupt_markers() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    for kind in ["blocked", "unknown-phase", "future-version", "unknown-field", "corrupt"] {
        let marker = seed_cleanup(&store, "blocked").await;
        let mut value = serde_json::to_value(marker).expect("marker value");
        match kind {
            "unknown-phase" => value["state"] = "future-phase".into(),
            "future-version" => value["schema_version"] = 99.into(),
            "unknown-field" => value["future_hint"] = true.into(),
            _ => {}
        }
        let bytes = if kind == "corrupt" {
            b"{broken".to_vec()
        } else {
            serde_json::to_vec(&value).expect("marker JSON")
        };
        save_config(store.clone(), DATA_USAGE_BLOOM_RECOVERY_PATH.as_str(), bytes)
            .await
            .expect("persist rejected marker");
        let before = persisted_state(&store).await;
        run_disabled_startup(CancellationToken::new(), store.clone()).await;
        assert_eq!(persisted_state(&store).await, before, "{kind} must not become an automatic full rescan");
    }
}

#[tokio::test]
#[serial]
async fn disabled_cleanup_rechecks_revision_after_waiting_for_leader_lock() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let mut marker = seed_cleanup(&store, "cleanup-pending").await;
    let expected = read_config_with_revision(store.clone(), DATA_USAGE_BLOOM_RECOVERY_PATH.as_str())
        .await
        .expect("intent revision")
        .1;
    let lock = store
        .new_ns_lock(RUSTFS_META_BUCKET, "leader.lock")
        .await
        .expect("leader lock");
    let guard = lock
        .get_write_lock_quiet(Duration::from_secs(1))
        .await
        .expect("hold leader ownership");
    let mut recovery = Box::pin(reset_scanner_cycle_recovery_for_intent(
        CancellationToken::new(),
        store.clone(),
        Some(expected),
        None,
    ));
    assert!(matches!(futures::poll!(&mut recovery), Poll::Pending));
    marker.state = "blocked".to_string();
    save_config(
        store.clone(),
        DATA_USAGE_BLOOM_RECOVERY_PATH.as_str(),
        serde_json::to_vec(&marker).expect("replacement marker"),
    )
    .await
    .expect("replace intent while the fixture owns leader lock");
    let replaced = persisted_state(&store).await;
    drop(guard);
    let error = recovery.await.expect_err("old preflight cannot authorize replacement marker");
    assert!(error.to_string().contains("changed before recovery acquired ownership"));
    assert_eq!(persisted_state(&store).await, replaced);
}

#[tokio::test]
#[serial]
async fn disabled_cleanup_requires_phase_even_when_revision_matches() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    seed_cleanup(&store, "blocked").await;
    let before = persisted_state(&store).await;
    let error = reset_scanner_cycle_recovery_for_intent(CancellationToken::new(), store.clone(), Some(before[1].1.clone()), None)
        .await
        .expect_err("a matching ETag alone is not operator cleanup authorization");
    assert!(error.to_string().contains("unchanged cleanup-pending"));
    assert_eq!(persisted_state(&store).await, before);
    reset_scanner_cycle_recovery(CancellationToken::new(), store.clone())
        .await
        .expect("explicit v3 core retains full reset authorization");
    assert_reset_fences(&store).await;
}

#[tokio::test]
#[serial]
async fn disabled_cleanup_lock_busy_preserves_intent_without_force_unlock() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    seed_cleanup(&store, "cleanup-pending").await;
    let before = persisted_state(&store).await;
    let lock = store
        .new_ns_lock(RUSTFS_META_BUCKET, "leader.lock")
        .await
        .expect("leader lock");
    let guard = lock
        .get_write_lock_quiet(Duration::from_secs(1))
        .await
        .expect("hold live leader");
    let error = resume_scanner_cycle_cleanup(CancellationToken::new(), store.clone())
        .await
        .expect_err("busy leader must block recovery");
    assert!(error.to_string().contains("leader lock is busy"));
    let status = scanner_cycle_recovery_status();
    assert_eq!(status.state, "cleanup-pending");
    assert!(
        status
            .reason
            .as_deref()
            .is_some_and(|reason| reason.contains("leader lock is busy"))
    );
    assert!(!status.retryable, "disabled startup makes one attempt, not an automatic retry loop");
    assert!(!guard.is_lock_lost(), "recovery must not revoke the live owner");
    assert_eq!(persisted_state(&store).await, before);
    drop(guard);
    run_disabled_startup(CancellationToken::new(), store.clone()).await;
    assert_reset_fences(&store).await;
}

#[tokio::test]
#[serial]
async fn concurrent_full_rescan_requests_converge_to_one_recovery_fence() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    seed_cleanup(&store, "blocked").await;
    let before = persisted_state(&store).await;
    let lock = store
        .new_ns_lock(RUSTFS_META_BUCKET, "leader.lock")
        .await
        .expect("leader lock");
    let guard = lock
        .get_write_lock_quiet(Duration::from_secs(1))
        .await
        .expect("hold live leader before concurrent admin resets");

    let first = tokio::spawn(reset_scanner_cycle_recovery(CancellationToken::new(), store.clone()));
    let second = tokio::spawn(reset_scanner_cycle_recovery(CancellationToken::new(), store.clone()));
    tokio::task::yield_now().await;
    assert_eq!(
        persisted_state(&store).await,
        before,
        "waiting admin reset requests must not mutate state before leader ownership"
    );

    drop(guard);
    let (first, second) = tokio::time::timeout(Duration::from_secs(15), async { tokio::join!(first, second) })
        .await
        .expect("both admin reset requests should finish after the live owner releases the lock");
    let first = first.expect("first admin reset task should not panic");
    let second = second.expect("second admin reset task should not panic");
    assert!(first.is_ok(), "first admin reset failed: {first:?}");
    assert!(second.is_ok(), "second admin reset failed: {second:?}");

    assert_reset_fences(&store).await;
    let completed = persisted_state(&store).await;
    reset_scanner_cycle_recovery(CancellationToken::new(), store.clone())
        .await
        .expect("lost-reply retry after a completed reset should be idempotent");
    assert_eq!(
        persisted_state(&store).await,
        completed,
        "a later retry must not create a second reset identity or rewrite durable fences"
    );
    assert_eq!(scanner_cycle_recovery_status().state, "healthy");
}

#[tokio::test]
#[serial]
async fn disabled_cleanup_movement_pause_preserves_intent_for_later_startup() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    seed_cleanup(&store, "cleanup-pending").await;
    let before = persisted_state(&store).await;
    *store.rebalance_meta.write().await = Some(EcstoreRebalanceMeta {
        id: "cleanup-movement".to_string(),
        pool_stats: vec![EcstoreRebalanceStats {
            participating: true,
            info: EcstoreRebalanceInfo {
                start_time: Some(time::OffsetDateTime::now_utc()),
                status: EcstoreRebalStatus::Started,
                ..Default::default()
            },
            ..Default::default()
        }],
        ..Default::default()
    });
    let error = resume_scanner_cycle_cleanup(CancellationToken::new(), store.clone())
        .await
        .expect_err("movement must block reset publication");
    assert!(error.to_string().contains("blocked by data movement"));
    let status = scanner_cycle_recovery_status();
    assert_eq!(status.state, "cleanup-pending");
    assert!(
        status
            .reason
            .as_deref()
            .is_some_and(|reason| reason.contains("blocked by data movement"))
    );
    assert_eq!(persisted_state(&store).await, before);
    *store.rebalance_meta.write().await = None;
    run_disabled_startup(CancellationToken::new(), store.clone()).await;
    assert_reset_fences(&store).await;
}

#[tokio::test]
#[serial]
async fn disabled_cleanup_cancelled_startup_preserves_persisted_work() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    seed_cleanup(&store, "cleanup-pending").await;
    let before = persisted_state(&store).await;
    let ctx = CancellationToken::new();
    ctx.cancel();
    run_disabled_startup(ctx, store.clone()).await;
    assert_eq!(persisted_state(&store).await, before);
}

#[tokio::test(start_paused = true)]
#[serial]
async fn disabled_cleanup_probe_obeys_cancellation_and_existing_io_deadline() {
    for cancel in [false, true] {
        let store = Arc::new(MemoryConfigStore::default());
        store.delayed_gets.lock().await.insert(
            memory_config_key(RUSTFS_META_BUCKET, DATA_USAGE_BLOOM_RECOVERY_PATH.as_str()),
            data_usage_persist_timeout().saturating_add(Duration::from_secs(60)),
        );
        let ctx = CancellationToken::new();
        let mut probe = Box::pin(read_scanner_cleanup_marker(store.clone(), &ctx));
        assert!(matches!(futures::poll!(&mut probe), Poll::Pending));
        if cancel {
            ctx.cancel();
        } else {
            advance(data_usage_persist_timeout()).await;
        }
        let error = probe.await.expect_err("pending read must be bounded");
        assert!(error.to_string().contains(if cancel { "cancelled" } else { "timed out" }));
        assert!(store.put_counts.lock().await.is_empty(), "probe must remain read-only");
    }
}

#[test]
#[serial]
fn disabled_cleanup_old_observation_cannot_overwrite_a_new_completion() {
    let original = scanner_cycle_recovery_status();
    let healthy = ScannerCycleRecoveryStatus {
        state: "healthy".to_string(),
        ..Default::default()
    };
    publish_scanner_cleanup_status(healthy.clone(), None).expect("first status version");
    let old = scanner_cleanup_status_version();
    publish_scanner_cleanup_status(healthy, None).expect("a newer completion may have identical fields");
    assert!(
        publish_scanner_cleanup_status(
            ScannerCycleRecoveryStatus {
                state: "cleanup-pending".to_string(),
                reason: Some("old lock wait failed".to_string()),
                ..Default::default()
            },
            Some(old)
        )
        .is_none()
    );
    assert_eq!(scanner_cycle_recovery_status().state, "healthy");
    publish_scanner_cleanup_status(original, None).expect("restore prior observation");
}

#[tokio::test]
#[serial]
async fn disabled_cleanup_owned_read_and_write_failures_keep_specific_status() {
    for (stage, newer_completion) in [
        (cleanup_io_fault::Stage::PrimaryRead, false),
        (cleanup_io_fault::Stage::PrimaryWrite, false),
        (cleanup_io_fault::Stage::PrimaryWrite, true),
    ] {
        let (_dir, store) = setup_scanner_cycle_store().await;
        seed_cleanup(&store, "cleanup-pending").await;
        let before = persisted_state(&store).await;
        let injection = cleanup_io_fault::install(&store, stage, newer_completion);
        let error = resume_scanner_cycle_cleanup(CancellationToken::new(), store.clone())
            .await
            .expect_err("injected owned I/O boundary");
        assert!(
            injection.fired_while_owned(),
            "fault must occur after real leader ownership and marker validation"
        );
        let expected_error = match stage {
            cleanup_io_fault::Stage::PrimaryRead => "injected primary read failure",
            cleanup_io_fault::Stage::PrimaryWrite => "injected primary write failure",
            cleanup_io_fault::Stage::UsageFence => "injected usage fence failure",
        };
        assert!(error.to_string().contains(expected_error));
        let status = scanner_cycle_recovery_status();
        if newer_completion {
            assert_eq!(status.state, "healthy", "old error cannot overwrite a newer completion observation");
            assert!(status.reason.is_none());
        } else {
            assert_eq!(status.state, "cleanup-pending");
            assert!(
                status.reason.as_deref().is_some_and(|reason| reason.contains(expected_error)),
                "{status:?}"
            );
        }
        let after = persisted_state(&store).await;
        assert_eq!(after[0], before[0], "failed primary I/O must preserve its prior revision");
        assert_eq!(after[2], before[2], "failed primary I/O must not advance the usage fence");
        let marker: ScannerCycleRecoveryMarker =
            serde_json::from_slice(after[1].0.as_deref().expect("durable marker retained")).expect("valid cleanup marker");
        assert_eq!(marker.state, "cleanup-pending");
        drop(injection);
        run_disabled_startup(CancellationToken::new(), store.clone()).await;
        assert_reset_fences(&store).await;
    }
}

#[tokio::test]
#[serial]
async fn disabled_cleanup_invalidated_observation_never_becomes_unconditional() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    seed_cleanup(&store, "cleanup-pending").await;
    let revision = read_config_with_revision(store.clone(), DATA_USAGE_BLOOM_RECOVERY_PATH.as_str())
        .await
        .expect("marker revision")
        .1;
    let newer = ScannerCycleRecoveryStatus {
        state: "healthy".to_string(),
        reason: Some("newer completion owner".to_string()),
        ..Default::default()
    };
    publish_scanner_cleanup_status(newer.clone(), None).expect("newer observation");
    let mut invalidated = None;
    reset_scanner_cycle_recovery_for_intent(CancellationToken::new(), store.clone(), Some(revision), Some(&mut invalidated))
        .await
        .expect("metadata cleanup may complete without owning the newest status observation");
    assert!(invalidated.is_none());
    assert_eq!(
        serde_json::to_value(scanner_cycle_recovery_status()).expect("observed status"),
        serde_json::to_value(newer).expect("newer status")
    );
    assert_reset_fences(&store).await;
}

#[tokio::test]
#[serial]
async fn disabled_cleanup_later_failure_preserves_rebuilt_primary_status_identity() {
    for newer_completion in [false, true] {
        let (_dir, store) = setup_scanner_cycle_store().await;
        seed_cleanup(&store, "cleanup-pending").await;
        save_config(store.clone(), DATA_USAGE_BLOOM_NAME_PATH.as_str(), b"corrupt-cycle".to_vec())
            .await
            .expect("force the full reconstruction branch");
        let before = persisted_state(&store).await;
        let injection = cleanup_io_fault::install(&store, cleanup_io_fault::Stage::UsageFence, newer_completion);
        let error = resume_scanner_cycle_cleanup(CancellationToken::new(), store.clone())
            .await
            .expect_err("fail after primary publication");
        assert!(injection.fired_while_owned());
        assert!(error.to_string().contains("injected usage fence failure"));
        let after = persisted_state(&store).await;
        assert_ne!(after[0].1, before[0].1, "the primary write must actually commit before this failure");
        let (cycle, epoch) =
            decode_scanner_cycle_state(after[0].0.as_deref().expect("rebuilt primary")).expect("valid durable reconstruction");
        assert_eq!((cycle.current, cycle.next, epoch), (0, 42, 8));
        assert_eq!(after[2], before[2], "usage fence publication was rejected");
        let marker: ScannerCycleRecoveryMarker =
            serde_json::from_slice(after[1].0.as_deref().expect("cleanup marker retained")).expect("valid cleanup marker");
        assert_eq!(marker.state, "cleanup-pending");
        let status = scanner_cycle_recovery_status();
        if newer_completion {
            assert_eq!(status.state, "healthy");
            assert!(
                status.reason.is_none(),
                "old core and outer failure must both retain invalidated ownership"
            );
        } else {
            let DataUsageCacheRevision::Etag(etag) = &after[0].1 else {
                panic!("rebuilt primary must have a revision");
            };
            assert_eq!(status.state, "cleanup-pending");
            assert_eq!(status.primary_revision.as_deref(), Some(etag.as_str()));
            assert_eq!(status.generation, Some(cycle.next));
            assert_eq!(status.leader_epoch, Some(epoch));
            assert!(
                status
                    .reason
                    .as_deref()
                    .is_some_and(|reason| reason.contains("injected usage fence failure"))
            );
        }
    }
}

fn run_with_scanner_test_runtime<F>(future: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let stack_size = if cfg!(debug_assertions) {
        8 * rustfs_config::DEFAULT_THREAD_STACK_SIZE
    } else {
        rustfs_config::DEFAULT_THREAD_STACK_SIZE
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_stack_size(stack_size)
        .enable_all()
        .build()
        .expect("build scanner test runtime");
    let handle = runtime.spawn(future);
    runtime.block_on(handle).expect("scanner test task must not panic");
}

#[test]
#[serial]
fn issue_9629_admin_reset_coordinates_with_live_scanner_leader() {
    async fn reset_while_leader_is_paused<T>(
        probe: &ScannerStartupObservedProbe,
        store_id: uuid::Uuid,
        reset: impl std::future::Future<Output = T>,
    ) -> T {
        // Pause the live leader before a scan can advance its usage floor.
        probe.wait().await;
        assert!(global_metrics().report().await.leader_lock_held_by_this_process);
        tokio::pin!(reset);
        assert!(futures::poll!(&mut reset).is_pending(), "reset must wait for the live leader");
        assert!(scanner_reset_yield_remaining(store_id).is_some(), "reset must ask the leader to yield");
        probe.resume();
        tokio::time::timeout(SCANNER_RESET_LEADER_LOCK_TIMEOUT + Duration::from_secs(5), reset)
            .await
            .expect("reset must finish after the live leader yields")
    }

    run_with_scanner_test_runtime(async {
        let (_dir, store) = setup_scanner_cycle_store().await;
        let cycle = CurrentCycle {
            current: 1,
            next: 2,
            ..Default::default()
        };
        save_config(
            store.clone(),
            DATA_USAGE_BLOOM_NAME_PATH.as_str(),
            encode_scanner_cycle_state(&cycle, 1).expect("cycle encoding"),
        )
        .await
        .expect("persist initial cycle state");
        let usage = DataUsageInfo {
            scanner_epoch: Some(1),
            scanner_cycle: Some(1),
            ..complete_usage_with_bucket_count(Some(std::time::SystemTime::UNIX_EPOCH), 0)
        };
        save_config(
            store.clone(),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            serde_json::to_vec(&usage).expect("usage encoding"),
        )
        .await
        .expect("persist initial usage floor");

        let startup_probe = ScannerStartupObservedProbe::install();
        let scanner_ctx = CancellationToken::new();
        let mut continuation = None;
        let store_for_leader = store.clone();
        let leader_ctx = scanner_ctx.clone();
        let leader = tokio::spawn(async move {
            let runtime_guard = ScannerRuntimeGuard::new();
            let mut guard_loop = 0u32;
            while !leader_ctx.is_cancelled() && guard_loop < 4 {
                guard_loop += 1;
                let _ = run_data_scanner_with_maintenance_state_for_generation(
                    leader_ctx.clone(),
                    store_for_leader.clone(),
                    ScannerMaintenanceFeatures::default(),
                    None,
                    runtime_guard.startup_token(),
                    &mut continuation,
                    None,
                )
                .await;
                wait_for_scanner_reset_yield_release(&leader_ctx, store_for_leader.scanner_store_id()).await;
                if leader_ctx.is_cancelled() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });

        let store_id = store.scanner_store_id();
        let reset_cycle = reset_while_leader_is_paused(
            &startup_probe,
            store_id,
            reset_scanner_cycle_recovery(CancellationToken::new(), store.clone()),
        )
        .await;
        let reset_usage = reset_while_leader_is_paused(
            &startup_probe,
            store_id,
            reset_scanner_usage_state_for_full_rebuild(CancellationToken::new(), store.clone()),
        )
        .await;

        scanner_ctx.cancel();
        drop(startup_probe);
        tokio::time::timeout(Duration::from_secs(5), leader)
            .await
            .expect("live scanner must stop after cancellation")
            .expect("live scanner must not panic");

        assert!(
            reset_cycle.is_ok(),
            "admin scanner cycle reset failed while live scanner held leader.lock: {reset_cycle:?}"
        );
        assert!(
            reset_usage.is_ok(),
            "admin scanner usage reset failed while live scanner held leader.lock: {reset_usage:?}"
        );
    });
}

#[test]
#[serial]
fn issue_9629_admin_reset_clears_blocked_marker_while_live_scanner_holds_leader_lock() {
    run_with_scanner_test_runtime(async {
        let (_dir, store) = setup_scanner_cycle_store().await;
        let cycle = CurrentCycle {
            current: 3,
            next: 42,
            ..Default::default()
        };
        save_config(
            store.clone(),
            DATA_USAGE_BLOOM_NAME_PATH.as_str(),
            encode_scanner_cycle_state(&cycle, 7).expect("cycle encoding"),
        )
        .await
        .expect("persist initial cycle state");
        let usage = DataUsageInfo {
            scanner_epoch: Some(7),
            scanner_cycle: Some(41),
            ..complete_usage_with_bucket_count(Some(std::time::SystemTime::UNIX_EPOCH), 0)
        };
        save_config(
            store.clone(),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            serde_json::to_vec(&usage).expect("usage encoding"),
        )
        .await
        .expect("persist initial usage floor");

        let scanner_ctx = CancellationToken::new();
        let mut continuation = None;
        let store_for_leader = store.clone();
        let leader_ctx = scanner_ctx.clone();
        let leader = tokio::spawn(async move {
            let runtime_guard = ScannerRuntimeGuard::new();
            while !leader_ctx.is_cancelled() {
                let _ = run_data_scanner_with_maintenance_state_for_generation(
                    leader_ctx.clone(),
                    store_for_leader.clone(),
                    ScannerMaintenanceFeatures::default(),
                    None,
                    runtime_guard.startup_token(),
                    &mut continuation,
                    None,
                )
                .await;
                if let Some(remaining) = scanner_reset_yield_remaining(store_for_leader.scanner_store_id()) {
                    let _ = remaining;
                    wait_for_scanner_reset_yield_release(&leader_ctx, store_for_leader.scanner_store_id()).await;
                    continue;
                }
                if leader_ctx.is_cancelled() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        });

        // Wait for live scanner to claim leader.lock and persist its leadership claim (epoch >= 8)
        // so startup usage-floor inspection has completed cleanly before planting the stale marker.
        let claimed_epoch = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if global_metrics().report().await.leader_lock_held_by_this_process
                    && let Ok(data) = read_config(store.clone(), DATA_USAGE_BLOOM_NAME_PATH.as_str()).await
                    && let Ok((_, epoch)) = decode_scanner_cycle_state(&data)
                    && epoch >= 8
                {
                    break epoch;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("live scanner must acquire leader.lock and persist leadership epoch");

        let blocked_marker = ScannerCycleRecoveryMarker {
            schema_version: 1,
            primary_revision: "previous-primary".to_string(),
            generation: 41,
            leader_epoch: 7,
            classification: "corrupt".to_string(),
            first_detected_at_unix_secs: 1,
            last_attempt_at_unix_secs: 2,
            retry_count: 1,
            reason: "operator reset in progress".to_string(),
            path: DATA_USAGE_BLOOM_NAME_PATH.clone(),
            quarantine_path: DATA_USAGE_BLOOM_RECOVERY_PATH.clone(),
            state: "blocked".to_string(),
        };
        save_config(
            store.clone(),
            DATA_USAGE_BLOOM_RECOVERY_PATH.as_str(),
            serde_json::to_vec(&blocked_marker).expect("marker encoding"),
        )
        .await
        .expect("persist blocked recovery marker");

        reset_scanner_cycle_recovery(CancellationToken::new(), store.clone())
            .await
            .expect("admin reset must coordinate yield with live leader and clear blocked marker");
        assert!(
            matches!(
                read_config(store.clone(), DATA_USAGE_BLOOM_RECOVERY_PATH.as_str()).await,
                Err(EcstoreError::ConfigNotFound)
            ),
            "blocked recovery marker must be removed by coordinated admin reset"
        );

        // After reset releases its yield lease, the live scanner should re-acquire leader.lock promptly
        // and advance leadership past the reset fence epoch (claimed_epoch -> +1 reset -> >= +2 live claim).
        let expected_resumed_epoch = claimed_epoch + 2;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let held = global_metrics().report().await.leader_lock_held_by_this_process;
                let data = read_config(store.clone(), DATA_USAGE_BLOOM_NAME_PATH.as_str())
                    .await
                    .expect("durable cycle state");
                let (cycle, epoch) = decode_scanner_cycle_state(&data).expect("valid cycle state");
                if held && cycle.next >= 42 && epoch >= expected_resumed_epoch {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("live scanner must resume leadership past reset fence after admin reset finishes");

        let usage: DataUsageInfo = serde_json::from_slice(
            &read_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str())
                .await
                .expect("durable usage fence"),
        )
        .expect("valid usage");
        assert!(
            usage.scanner_epoch >= Some(claimed_epoch + 1),
            "usage fence epoch must be at least {}: {:?}",
            claimed_epoch + 1,
            usage.scanner_epoch
        );
        assert!(
            usage.scanner_cycle >= Some(41),
            "usage fence cycle must be at least 41: {:?}",
            usage.scanner_cycle
        );

        scanner_ctx.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), leader).await;
    });
}

#[tokio::test]
#[serial]
async fn issue_9629_concurrent_reset_yield_leases_stay_active_until_all_release() {
    let store_a = uuid::Uuid::new_v4();
    let store_b = uuid::Uuid::new_v4();
    let token_1 = uuid::Uuid::new_v4();
    let token_2 = uuid::Uuid::new_v4();

    let parent = CancellationToken::new();
    let (leader_a, _guard_a) = register_scanner_leader_yield(store_a, &parent);
    let (leader_b, _guard_b) = register_scanner_leader_yield(store_b, &parent);
    assert!(!leader_a.is_cancelled());
    assert!(!leader_b.is_cancelled());

    // Acquiring on store_a cancels only store_a's leader, leaving store_b untouched.
    acquire_scanner_reset_yield(store_a, token_1, Duration::from_secs(5));
    assert!(leader_a.is_cancelled(), "active leader for target store must be cancelled on yield");
    assert!(!leader_b.is_cancelled(), "unrelated store leader must not be cancelled");
    assert!(scanner_reset_yield_remaining(store_a).is_some());
    assert!(scanner_reset_yield_remaining(store_b).is_none());

    // A second overlapping reset token keeps store_a yielded even after token_1 releases.
    acquire_scanner_reset_yield(store_a, token_2, Duration::from_secs(5));
    release_scanner_reset_yield(store_a, token_1);
    assert!(
        scanner_reset_yield_remaining(store_a).is_some(),
        "overlapping second yield token must remain active"
    );

    // Any leader registering while a yield lease is active must be cancelled immediately (race-free).
    let (late_leader_a, _late_guard_a) = register_scanner_leader_yield(store_a, &parent);
    assert!(
        late_leader_a.is_cancelled(),
        "leader registering during an active yield must cancel immediately"
    );

    // Releasing the final token clears the yield gate.
    release_scanner_reset_yield(store_a, token_2);
    assert!(scanner_reset_yield_remaining(store_a).is_none());
    let (resumed_leader_a, _resumed_guard_a) = register_scanner_leader_yield(store_a, &parent);
    assert!(
        !resumed_leader_a.is_cancelled(),
        "leader registering after all yield leases release must run normally"
    );
}

#[tokio::test]
#[serial]
async fn conditional_reset_preview_is_read_only_and_observes_legacy_commits() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    let missing = scanner_reset_revision(&store).await.expect("empty scanner slots");
    seed_cleanup(&store, "blocked").await;
    let baseline = persisted_state(&store).await;
    let observed = scanner_reset_revision(&store).await.expect("observed reset slots");
    assert_ne!(observed, missing);
    validate_scanner_usage_reset(store.clone())
        .await
        .expect("full rebuild preview");
    assert_eq!(baseline, persisted_state(&store).await);
    assert_eq!(observed, scanner_reset_revision(&store).await.unwrap());

    reset_scanner_cycle_recovery(CancellationToken::new(), store.clone())
        .await
        .expect("legacy cycle reset");
    let permit = ScannerResetGuard::acquire(store.clone()).await.expect("reset guard");
    let current = scanner_reset_revision(&store).await.unwrap();
    assert_ne!(current, observed, "a stale admin observation cannot cross the legacy reset");
    assert!(!permit.is_lock_lost());
    let result = permit.reset_usage().await.expect("full rebuild");
    assert_eq!(result.usage_state, "bootstrap-pending");
    assert_ne!(current, scanner_reset_revision(&store).await.unwrap());
}

#[tokio::test]
#[serial]
async fn conditional_cycle_reset_uses_the_original_fences_and_preserves_usage() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    seed_cleanup(&store, "blocked").await;
    let permit = ScannerResetGuard::acquire(store.clone()).await.expect("reset guard");
    permit.reset_cycle().await.expect("cycle reset");
    // Re-fence the original usage baseline at epoch 8 while retaining cycle
    // 41. A full usage rebuild would replace it with a bootstrap marker.
    assert_reset_fences(&store).await;
}

#[tokio::test(start_paused = true)]
async fn startup_recovery_retries_transient_intents_and_cleanup_until_recovered() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let ctx = CancellationToken::new();
    let intent_attempts = Arc::new(AtomicUsize::new(0));
    let cleanup_attempts = Arc::new(AtomicUsize::new(0));
    let wake_called = Arc::new(AtomicBool::new(false));

    let ia = Arc::clone(&intent_attempts);
    let ca = Arc::clone(&cleanup_attempts);
    let wc = Arc::clone(&wake_called);

    run_scanner_startup_recovery_with_retry(
        ctx,
        ScannerStartupRecoveryPlan {
            intents_pending: true,
            cleanup_pending: true,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(40),
        },
        move || {
            let ia = Arc::clone(&ia);
            async move {
                let n = ia.fetch_add(1, Ordering::SeqCst) + 1;
                if n < 3 {
                    Err(ScannerError::Other("transient recovery intent list timeout".to_string()))
                } else {
                    Ok(2)
                }
            }
        },
        move || {
            let ca = Arc::clone(&ca);
            async move {
                let n = ca.fetch_add(1, Ordering::SeqCst) + 1;
                if n < 2 {
                    Err(ScannerError::Other("scanner leader lock is busy".to_string()))
                } else {
                    Ok(())
                }
            }
        },
        move || {
            wc.store(true, Ordering::SeqCst);
        },
    )
    .await;

    assert_eq!(intent_attempts.load(Ordering::SeqCst), 3);
    assert_eq!(cleanup_attempts.load(Ordering::SeqCst), 2);
    assert!(wake_called.load(Ordering::SeqCst), "cleanup recovery must wake scanner supervisor");
}

#[tokio::test(start_paused = true)]
async fn startup_recovery_does_not_spin_on_permanent_invalid_cleanup_marker() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let ctx = CancellationToken::new();
    let cleanup_attempts = Arc::new(AtomicUsize::new(0));
    let ca = Arc::clone(&cleanup_attempts);

    run_scanner_startup_recovery_with_retry(
        ctx,
        ScannerStartupRecoveryPlan {
            intents_pending: false,
            cleanup_pending: true,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(40),
        },
        || async { Ok(0) },
        move || {
            let ca = Arc::clone(&ca);
            async move {
                ca.fetch_add(1, Ordering::SeqCst);
                Err(ScannerError::Other(
                    "pending scanner cleanup marker is invalid: malformed json".to_string(),
                ))
            }
        },
        || {},
    )
    .await;

    assert_eq!(
        cleanup_attempts.load(Ordering::SeqCst),
        1,
        "permanent corrupt cleanup marker must not retry endlessly"
    );
}

#[tokio::test]
#[serial]
async fn enabled_scanner_startup_resumes_cleanup_pending_marker_automatically() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    // Write a durable "cleanup-pending" recovery marker simulating a crash
    // midway through an operator-authorized reset before restart with scanner enabled.
    seed_cleanup(&store, "cleanup-pending").await;

    let ctx = CancellationToken::new();
    let handle = init_scanner_with_recovery(ctx.clone(), store.clone(), true)
        .await
        .expect("enabled scanner task handle");

    // Verify cleanup-pending marker was actually resumed and cleared (not left Blocked!).
    let marker_after = read_scanner_cleanup_marker(store.clone(), &ctx)
        .await
        .expect("inspect cleanup marker after enabled startup");
    assert!(
        marker_after.is_none(),
        "enabled scanner startup must resume and clear cleanup-pending marker instead of staying Blocked, got {marker_after:?}"
    );
    assert_ne!(
        scanner_cycle_recovery_status().state,
        "cleanup-pending",
        "scanner recovery status must not remain stuck in cleanup-pending"
    );

    ctx.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
}
