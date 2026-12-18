// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::storage_api::owner::EcstoreDiskAPI as _;

struct Probe {
    set: Arc<SetDisks>,
    before: bool,
    replace: bool,
    faulty: bool,
    eof: bool,
    attempts: AtomicUsize,
    reads: AtomicUsize,
    /// Counts bucket attempts without applying any retirement or fault injection.
    count_only: bool,
}

static PROBES: std::sync::LazyLock<StdMutex<HashMap<String, Arc<Probe>>>> =
    std::sync::LazyLock::new(|| StdMutex::new(HashMap::new()));

fn probe(bucket: &str) -> Option<Arc<Probe>> {
    PROBES.lock().expect("probe registry").get(bucket).cloned()
}

async fn retire(probe: &Probe, disk: &Arc<Disk>) {
    let replacement = if probe.replace {
        let next = new_disk(
            &disk.endpoint(),
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("replacement wrapper");
        let identity = disk.get_disk_id().await.expect("read old identity").expect("formatted drive");
        assert_eq!(next.get_disk_id().await.expect("read replacement identity"), Some(identity));
        Some(next)
    } else {
        None
    };
    disk.close().await.expect("retire old wrapper");
    if let Some(next) = replacement {
        let mut disks = probe.set.disks.write().await;
        let slot = disks
            .iter_mut()
            .find(|slot| slot.as_ref().is_some_and(|current| Arc::ptr_eq(current, disk)))
            .expect("old wrapper in authoritative inventory");
        *slot = Some(next);
    } else {
        // Keep this drive unavailable to both the scanner and any recovery monitor.
        let root = crate::storage_api::owner::EcstoreDiskAPI::path(disk.as_ref());
        tokio::fs::rename(&root, root.with_extension("retired"))
            .await
            .expect("move the retired test drive out of the configured slot");
    }
}

pub(crate) async fn before_attempt(bucket: &str, disk: &Arc<Disk>) {
    let Some(probe) = probe(bucket) else { return };
    let attempt = probe.attempts.fetch_add(1, Ordering::SeqCst);
    if probe.count_only {
        return;
    }
    if probe.before && !probe.faulty && attempt == 0 {
        retire(&probe, disk).await;
    }
}

pub(crate) async fn after_metadata_read(bucket: &str) -> bool {
    let Some(probe) = probe(bucket) else { return false };
    if probe.count_only {
        return false;
    }
    if probe.faulty {
        return probe.reads.fetch_add(1, Ordering::SeqCst) == 0;
    }
    if !probe.before && !probe.eof && probe.reads.fetch_add(1, Ordering::SeqCst) == 0 {
        let disk = scanner_set_disk_inventory(&probe.set)
            .await
            .into_iter()
            .next()
            .expect("local wrapper");
        retire(&probe, &disk).await;
    }
    false
}

pub(crate) async fn after_walk(bucket: &str, disk: &Arc<Disk>) {
    let Some(probe) = probe(bucket) else { return };
    if probe.count_only {
        return;
    }
    if probe.eof && probe.reads.fetch_add(1, Ordering::SeqCst) == 0 {
        retire(&probe, disk).await;
    }
}

struct RegisteredProbe(String);
impl Drop for RegisteredProbe {
    fn drop(&mut self) {
        PROBES.lock().expect("probe registry").remove(&self.0);
    }
}

async fn recovery_fixture(bucket: &str, before: bool, replace: bool, faulty: bool, eof: bool) -> Option<(usize, DataUsageEntry)> {
    let (dir, store) = setup_local_scanner_store(1, 1).await;
    // This fixture controls when a replacement becomes available.
    tokio::time::timeout(Duration::from_secs(30), store.pools[0].stop_endpoint_monitor_for_test())
        .await
        .expect("fixture endpoint monitor stops");
    clear_dirty_usage_buckets_for_tests();
    for name in [bucket, "unaffected-bucket"] {
        store
            .make_bucket(name, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        for path in ["a/deep/first", "a/deep/second", "z/last"] {
            let mut reader = ScannerPutObjReader::from_vec(b"payload".to_vec());
            store
                .put_object(name, path, &mut reader, &ScannerObjectOptions::default())
                .await
                .expect("write object");
        }
    }
    wait_for_namespace_commit_tails(store.as_ref()).await;
    let set = store.pools[0].disk_set[0].clone();
    let probe = Arc::new(Probe {
        set: set.clone(),
        before,
        replace,
        faulty,
        eof,
        attempts: AtomicUsize::new(0),
        reads: AtomicUsize::new(0),
        count_only: false,
    });
    PROBES
        .lock()
        .expect("probe registry")
        .insert(bucket.to_string(), probe.clone());
    let registered = RegisteredProbe(bucket.to_string());
    let (result, snapshot) = run_full_cycle_with_usage(&store, 1).await;
    let attempts = probe.attempts.load(Ordering::SeqCst);
    let recovered = if replace || faulty {
        assert_eq!(result.status, ScannerCycleStatus::Complete);
        assert_eq!(attempts, 2, "one recovery attempt including zero-progress interruption");
        let mut cache = DataUsageCache::default();
        cache
            .load(set, &path_join_buf(&[bucket, DATA_USAGE_CACHE_NAME]))
            .await
            .expect("reload durable cache");
        assert!(cache.info.snapshot_complete, "recovery must finish a full scan");
        let total = cache.checked_flatten(bucket).expect("complete recovered statistics");
        assert_eq!(total.objects, 3);
        assert_eq!(total.size, 21);
        Some((attempts, total))
    } else {
        assert_eq!(attempts, 1, "no repeated scans on a retired wrapper: {result:?}");
        if result.status == ScannerCycleStatus::Complete {
            let snapshot = snapshot.expect("a complete cycle should publish usage");
            assert_eq!(snapshot.usage_snapshot_converged, Some(false), "{result:?}");
            assert!(
                snapshot.usage_snapshot_pending_buckets.iter().any(|name| name == bucket),
                "a complete cycle must leave the bucket on the retired drive pending"
            );
        }
        None
    };
    clear_dirty_usage_buckets_for_tests();
    drop(registered);
    drop(probe);
    drop(store);
    dir.close().expect("remove recovery fixture");
    recovered
}

#[tokio::test]
#[serial]
async fn issue_9469_recovers_retired_wrapper_before_first_object() {
    let (attempts, total) = recovery_fixture("recovery-first", true, true, false, false)
        .await
        .expect("retired wrapper recovered");
    println!(
        "usage_assertion: {}",
        serde_json::json!({
            "case_id": "USAGE-21",
            "assertion_id": "USAGE-21-A01",
            "status": "PASS",
            "evidence": {
                "same_format_identity": true,
                "attempts": attempts,
                "durable_objects": total.objects,
                "durable_bytes": total.size,
            }
        })
    );
    println!("usage_cleanup: {}", serde_json::json!({"case_id": "USAGE-21", "status": "PASS"}));
}

#[tokio::test]
#[serial]
async fn issue_9469_recovers_retired_wrapper_in_deep_subtree() {
    let _ = recovery_fixture("recovery-deep", false, true, false, false).await;
}

#[tokio::test]
#[serial]
async fn issue_9469_persistent_retirement_is_bounded() {
    let _ = recovery_fixture("recovery-offline", true, false, false, false).await;
}

#[tokio::test]
#[serial]
async fn issue_9469_faulty_metadata_stops_and_retries_without_losing_object() {
    let _ = recovery_fixture("recovery-faulty", false, false, true, false).await;
}

// A checkpoint retry keeps two scan lifetimes and their checkpoint state live
// across attempts; run the cases on a dedicated stack so libtest's default
// thread does not abort before the assertions execute.
fn run_checkpoint_retry_test<F, Fut>(thread_name: &'static str, test_fn: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    let handle = std::thread::Builder::new()
        .name(thread_name.to_string())
        .stack_size(32 * 1024 * 1024)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("checkpoint retry runtime should build");
            runtime.block_on(test_fn());
        })
        .expect("checkpoint retry test thread should spawn");
    if let Err(payload) = handle.join() {
        std::panic::resume_unwind(payload);
    }
}

#[test]
#[serial]
fn checkpoint_retry_requeues_without_hard_failure() {
    run_checkpoint_retry_test("scanner-checkpoint-retry-requeue", checkpoint_retry_requeues_without_hard_failure_case);
}

async fn checkpoint_retry_requeues_without_hard_failure_case() {
    let bucket = "checkpoint-retry";
    let (dir, store) = setup_local_scanner_store(1, 1).await;
    clear_dirty_usage_buckets_for_tests();
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create checkpoint retry bucket");
    for path in ["a", "b", "c"] {
        store
            .put_object(
                bucket,
                path,
                &mut ScannerPutObjReader::from_vec(b"payload".to_vec()),
                &ScannerObjectOptions::default(),
            )
            .await
            .expect("write checkpoint retry object");
    }
    wait_for_namespace_commit_tails(store.as_ref()).await;
    let set = store.pools[0].disk_set[0].clone();
    let probe = Arc::new(Probe {
        set: set.clone(),
        before: false,
        replace: false,
        faulty: false,
        eof: false,
        attempts: AtomicUsize::new(0),
        reads: AtomicUsize::new(0),
        count_only: true,
    });
    PROBES
        .lock()
        .expect("probe registry")
        .insert(bucket.to_string(), probe.clone());
    let registered = RegisteredProbe(bucket.to_string());
    let _forced = super::checkpoint_retry::force(bucket, 1);

    let (result, _) = run_full_cycle_with_usage(&store, 1).await;
    assert_eq!(result.status, ScannerCycleStatus::Complete, "{result:?}");
    assert!(
        !result.failed_dirty_usage,
        "a checkpoint retry must not record a hard bucket failure: {result:?}"
    );
    let attempts = probe.attempts.load(Ordering::SeqCst);
    assert_eq!(attempts, 2, "the bucket must be attempted again after the real checkpoint retry");
    let mut cache = DataUsageCache::default();
    cache
        .load(set, &path_join_buf(&[bucket, DATA_USAGE_CACHE_NAME]))
        .await
        .expect("reload the retried bucket's durable cache");
    assert!(cache.info.snapshot_complete, "the retried scan must finish a full snapshot");
    let total = cache.checked_flatten(bucket).expect("complete retried statistics");
    assert_eq!(total.objects, 3, "the retried scan must account every object");
    assert_eq!(total.size, 21, "the retried scan must account every byte");
    println!(
        "usage_assertion: {}",
        serde_json::json!({"case_id":"USAGE-10","assertion_id":"USAGE-10-A03","status":"PASS","evidence":{"attempts":attempts,"failed_dirty_usage":result.failed_dirty_usage}})
    );
    println!("usage_cleanup: {}", serde_json::json!({"case_id":"USAGE-10","status":"PASS"}));

    clear_dirty_usage_buckets_for_tests();
    drop(registered);
    drop(probe);
    drop(store);
    dir.close().expect("remove checkpoint retry fixture");
}

#[test]
#[serial]
fn checkpoint_retry_exhaustion_records_a_hard_failure() {
    run_checkpoint_retry_test(
        "scanner-checkpoint-retry-exhausted",
        checkpoint_retry_exhaustion_records_a_hard_failure_case,
    );
}

async fn checkpoint_retry_exhaustion_records_a_hard_failure_case() {
    let bucket = "checkpoint-retry-exhausted";
    let (dir, store) = setup_local_scanner_store(1, 1).await;
    clear_dirty_usage_buckets_for_tests();
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create exhausted checkpoint retry bucket");
    for path in ["a", "b", "c"] {
        store
            .put_object(
                bucket,
                path,
                &mut ScannerPutObjReader::from_vec(b"payload".to_vec()),
                &ScannerObjectOptions::default(),
            )
            .await
            .expect("write exhausted checkpoint retry object");
    }
    wait_for_namespace_commit_tails(store.as_ref()).await;
    let set = store.pools[0].disk_set[0].clone();
    let probe = Arc::new(Probe {
        set: set.clone(),
        before: false,
        replace: false,
        faulty: false,
        eof: false,
        attempts: AtomicUsize::new(0),
        reads: AtomicUsize::new(0),
        count_only: true,
    });
    PROBES
        .lock()
        .expect("probe registry")
        .insert(bucket.to_string(), probe.clone());
    let registered = RegisteredProbe(bucket.to_string());
    let max_attempts = super::super::io_cache::MAX_CHECKPOINT_RELOAD_ATTEMPTS as usize;
    let _forced = super::checkpoint_retry::force(bucket, max_attempts + 1);

    let (result, _) = run_full_cycle_with_usage(&store, 1).await;
    assert_eq!(
        probe.attempts.load(Ordering::SeqCst),
        max_attempts + 1,
        "the initial scan plus one scan per retry, then the exhausted attempt"
    );
    assert!(
        result.failed_dirty_usage,
        "an exhausted checkpoint reload budget must record a hard bucket failure: {result:?}"
    );
    println!(
        "usage_assertion: {}",
        serde_json::json!({"case_id":"USAGE-10","assertion_id":"USAGE-10-A04","status":"PASS","evidence":{"attempts":max_attempts+1,"failed_dirty_usage":result.failed_dirty_usage}})
    );
    println!("usage_cleanup: {}", serde_json::json!({"case_id":"USAGE-10","status":"PASS"}));

    clear_dirty_usage_buckets_for_tests();
    drop(registered);
    drop(probe);
    drop(store);
    dir.close().expect("remove exhausted checkpoint retry fixture");
}

#[tokio::test]
#[serial]
async fn issue_9469_retirement_at_eof_cannot_certify_old_handle() {
    let _ = recovery_fixture("recovery-eof", false, true, false, true).await;
}

#[tokio::test]
#[serial]
async fn issue_9469_binding_rejects_changed_format_identity_and_cancelled_recovery() {
    let (_dir, store) = setup_local_scanner_store(1, 1).await;
    let set = store.pools[0].disk_set[0].clone();
    let disk = scanner_set_disk_inventory(&set)
        .await
        .into_iter()
        .next()
        .expect("local drive");
    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default());
    let current = current_local_scanner_disk(&set, &disk, &ctx, &budget)
        .await
        .expect("matching drive binding");
    assert!(Arc::ptr_eq(&current, &disk));
    let mut different_format = set.as_ref().clone();
    different_format.format.erasure.sets[0][0] = Uuid::new_v4();
    assert!(
        current_local_scanner_disk(&different_format, &disk, &ctx, &budget)
            .await
            .is_none(),
        "different physical identity cannot resume this slot"
    );
    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default());
    ctx.cancel();
    assert!(
        wait_for_local_scanner_recovery(&set, &disk, &ctx, &budget).await.is_none(),
        "cancelled source must not admit recovery"
    );
}

tokio::task_local! {
    static BLOCK_BINDING_PROBE: Arc<tokio::sync::Notify>;
}

pub(crate) async fn before_binding_probe() {
    if let Ok(entered) = BLOCK_BINDING_PROBE.try_with(Arc::clone) {
        entered.notify_one();
        std::future::pending::<()>().await;
    }
}

#[derive(Clone, Copy)]
enum BindingStop {
    Timeout,
    Cancellation,
    Budget,
}

async fn blocked_binding_fixture(stop: BindingStop) {
    let (_dir, store) = setup_local_scanner_store(1, 1).await;
    let set = store.pools[0].disk_set[0].clone();
    let disk = scanner_set_disk_inventory(&set)
        .await
        .into_iter()
        .next()
        .expect("local drive");
    // Real filesystem setup completes before using controlled time.
    tokio::time::pause();
    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new(
        &ctx,
        ScannerCycleBudgetConfig {
            max_duration: matches!(stop, BindingStop::Budget).then_some(Duration::from_secs(1)),
            ..Default::default()
        },
    );
    let entered = Arc::new(tokio::sync::Notify::new());
    let started = tokio::time::Instant::now();
    BLOCK_BINDING_PROBE
        .scope(entered.clone(), async {
            let lookup = current_local_scanner_disk(&set, &disk, &ctx, &budget);
            tokio::pin!(lookup);
            tokio::select! {
                biased;
                _ = &mut lookup => panic!("the controlled probe must block before binding finishes"),
                _ = entered.notified() => {},
            }
            if matches!(stop, BindingStop::Cancellation) {
                ctx.cancel();
            }
            assert!(
                tokio::time::timeout(Duration::from_secs(6), &mut lookup)
                    .await
                    .expect("initial binding must stop even when metadata I/O never returns")
                    .is_none()
            );
        })
        .await;
    let expected = match stop {
        BindingStop::Timeout => Duration::from_secs(5),
        BindingStop::Cancellation => Duration::ZERO,
        BindingStop::Budget => Duration::from_secs(1),
    };
    let elapsed = started.elapsed();
    // Tokio timers round to millisecond ticks; no wall-clock sleeps are used.
    assert!(
        (expected..=expected + Duration::from_millis(1)).contains(&elapsed),
        "the binding must respect the earliest bound: expected {expected:?}, elapsed {elapsed:?}"
    );
}

#[tokio::test]
#[serial]
async fn issue_9469_initial_binding_metadata_probe_has_a_timeout() {
    blocked_binding_fixture(BindingStop::Timeout).await;
}

#[tokio::test]
#[serial]
async fn issue_9469_initial_binding_metadata_probe_observes_cancellation() {
    blocked_binding_fixture(BindingStop::Cancellation).await;
}

#[tokio::test]
#[serial]
async fn issue_9469_initial_binding_metadata_probe_observes_budget() {
    blocked_binding_fixture(BindingStop::Budget).await;
}
