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

fn empty_runtime(capacity: usize) -> MrfRuntime {
    let config = MrfConsumerConfig::default();
    MrfRuntime {
        queue: MrfQueue::new(capacity, config.journal_max_bytes),
        partial_writes: PartialWrites::default(),
        config,
        checkpoint_owner: Uuid::new_v4(),
        next_checkpoint_sequence: 1,
        lifecycle_format_version: MRF_LIFECYCLE_FORMAT_VERSION,
        new_since_flush: 0,
        dirty: false,
        journal_on_disk: false,
        retain_replay_journal: false,
        replay_readable: true,
        durable_replay_anchors: Vec::new(),
        replay_cleanup: None,
        runtime_checkpoint: None,
        backoff_until: None,
    }
}

fn partial(object: &str) -> MrfIntent {
    let mut item = intent("mrf-owned-shutdown", object, 0);
    item.kind = MrfKind::PartialWrite;
    item.version_id = None;
    item
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn owned_mrf_shutdown_drains_and_persists_before_ack_and_join() {
    let _env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("mrf_owned_shutdown")
        .build()
        .await;
    let mut runtime = empty_runtime(8);
    let (incoming, mut receiver) = mpsc::channel(4);
    let (durable, mut durable_receiver) = mpsc::channel(4);
    let (lifecycle, mut lifecycle_receiver) = mpsc::channel(4);
    incoming
        .send(intent("mrf-owned-shutdown", "ordinary", 0))
        .await
        .expect("queued ordinary intent");
    let (reply, ack) = tokio::sync::oneshot::channel();
    durable
        .send(MrfDurableSubmission {
            intent: partial("durable"),
            source_bucket_incarnation_id: Some(Uuid::new_v4()),
            response: reply,
        })
        .await
        .expect("queued durable submission");
    let (response, listed) = tokio::sync::oneshot::channel();
    lifecycle
        .send(MrfLifecycleCommand::List {
            after: None,
            limit: 1,
            response,
            _permit: crate::heal::mrf_queue::management::read_permit().expect("MRF management read permit"),
        })
        .await
        .expect("queued lifecycle query");
    tokio::time::timeout(
        StdDuration::from_secs(10),
        finalize_mrf_consumer(&mut runtime, &mut receiver, &mut durable_receiver, &mut lifecycle_receiver),
    )
    .await
    .expect("real final checkpoint completes with live sender handles");
    assert!(ack.await.expect("explicit durable acknowledgement").is_ok());
    assert!(matches!(
        listed.await.expect("explicit query rejection"),
        Err(MrfLifecycleControlError::Unavailable)
    ));
    assert!(incoming.is_closed() && durable.is_closed() && lifecycle.is_closed());
    assert!(!runtime.dirty);
    let saved = snapshot::inspect_local_committed_snapshot(runtime.config.journal_max_bytes)
        .await
        .expect("inspect committed shutdown snapshot")
        .expect("shutdown successor exists");
    let (items, truncated) = decode_journal(saved.payload());
    assert_eq!(truncated, 0);
    assert_eq!(items.len(), 2, "both ingress kinds have durable replay storage before successful receipt");
}

// The blocked paths belong to this fresh test environment. Restore them even
// when an assertion fails so its ordinary disk cleanup can finish.
struct BlockedMetadata(Vec<(PathBuf, PathBuf)>);
impl Drop for BlockedMetadata {
    fn drop(&mut self) {
        for (original, held) in self.0.drain(..) {
            if fs::remove_file(&original).is_err() {
                let _ = fs::remove_dir(&original);
            }
            let _ = fs::rename(held, original);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn owned_mrf_failed_flush_retains_runtime_until_disk_recovers() {
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("mrf_owned_retry")
        .build()
        .await;
    let mut runtime = empty_runtime(8);
    runtime
        .admit_partial_write(partial("previously-committed"), Some(Uuid::new_v4()))
        .expect("accept resident responsibility");
    assert!(runtime.flush().await, "establish the prior committed responsibility before failure");
    let mut blocked = BlockedMetadata(Vec::new());
    for root in &env.disk_paths {
        let original = root.join(RUSTFS_META_BUCKET);
        let held = root.join("mrf-owned-held-metadata");
        assert!(!held.exists());
        fs::rename(&original, &held).expect("hold only this fixture metadata volume");
        blocked.0.push((original.clone(), held));
        fs::write(&original, b"block directory traversal").expect("force actual disk writes to fail");
    }
    let (incoming, mut receiver) = mpsc::channel(4);
    let (durable, mut durable_receiver) = mpsc::channel(4);
    let (_lifecycle, mut lifecycle_receiver) = mpsc::channel(4);
    let (reply, ack) = tokio::sync::oneshot::channel();
    durable
        .send(MrfDurableSubmission {
            intent: partial("retained-after-failed-flush"),
            source_bucket_incarnation_id: Some(Uuid::new_v4()),
            response: reply,
        })
        .await
        .expect("queue durable responsibility");
    let mut shutdown = tokio::spawn(async move {
        finalize_mrf_consumer(&mut runtime, &mut receiver, &mut durable_receiver, &mut lifecycle_receiver).await;
        runtime
    });
    assert!(matches!(
        tokio::time::timeout(StdDuration::from_secs(10), ack)
            .await
            .expect("failed checkpoint explicitly responds")
            .expect("durable reply is not dropped"),
        Err(MrfDurableAdmissionError::Persistence)
    ));
    assert!(
        tokio::time::timeout(StdDuration::from_millis(100), &mut shutdown)
            .await
            .is_err(),
        "failed flush is not an exited/joined consumer"
    );
    assert!(incoming.is_closed() && durable.is_closed());
    drop(blocked);
    let runtime = tokio::time::timeout(StdDuration::from_secs(10), shutdown)
        .await
        .expect("same live worker retries after volume recovery")
        .expect("real worker joins");
    assert!(!runtime.dirty);
    assert_eq!(
        runtime.partial_writes.depth(),
        2,
        "prior committed and newly unacknowledged responsibilities both stay owned"
    );
    let saved = snapshot::inspect_local_committed_snapshot(runtime.config.journal_max_bytes)
        .await
        .expect("inspect recovered successor")
        .expect("recovered successor exists");
    assert_eq!(decode_journal(saved.payload()).0.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn owned_mrf_full_admission_replies_full_without_false_ack() {
    let _env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("mrf_owned_full")
        .build()
        .await;
    let mut runtime = empty_runtime(1);
    runtime.admit_best_effort(intent("mrf-owned-shutdown", "resident", 0));
    let (_incoming, mut receiver) = mpsc::channel(4);
    let (durable, mut durable_receiver) = mpsc::channel(4);
    let (_lifecycle, mut lifecycle_receiver) = mpsc::channel(4);
    let (reply, ack) = tokio::sync::oneshot::channel();
    durable
        .send(MrfDurableSubmission {
            intent: partial("beyond-resident-limit"),
            source_bucket_incarnation_id: Some(Uuid::new_v4()),
            response: reply,
        })
        .await
        .expect("queue unacknowledged submission");
    tokio::time::timeout(
        StdDuration::from_secs(10),
        finalize_mrf_consumer(&mut runtime, &mut receiver, &mut durable_receiver, &mut lifecycle_receiver),
    )
    .await
    .expect("resident checkpoint completes");
    assert!(matches!(
        ack.await.expect("Full explicitly returned"),
        Err(MrfDurableAdmissionError::Full)
    ));
    assert_eq!(runtime.queue.depth(), 1);
    assert_eq!(runtime.partial_writes.depth(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn owned_mrf_real_consumer_joins_with_live_static_senders() {
    const CHILD: &str = "RUSTFS_MRF_OWNED_CONSUMER_TEST_CHILD";
    const TEST: &str = "heal::mrf_queue::tests::owned_shutdown_tests::owned_mrf_real_consumer_joins_with_live_static_senders";
    if std::env::var_os(CHILD).is_none() {
        // Process-global senders cannot be reinitialized by another unit test.
        let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args(["--exact", TEST, "--nocapture", "--test-threads=1"])
            .env(CHILD, "1")
            .output()
            .expect("isolated MRF consumer test");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{stdout}{}", String::from_utf8_lossy(&output.stderr));
        assert!(stdout.contains("test result: ok. 1 passed; 0 failed; 0 ignored;"));
        assert!(stdout.contains("MRF_OWNED_CONSUMER_CHILD_OK"));
        return;
    }
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("mrf_owned_loop")
        .build()
        .await;
    let manager = Arc::new(HealManager::new_without_root_recovery_for_test(
        Arc::new(ECStoreHealStorage::new(env.ecstore.clone())),
        None,
    ));
    manager.stop().await.expect("original manager handoff before MRF stop");
    let stop = tokio_util::sync::CancellationToken::new();
    let task = spawn_owned_mrf_consumer(manager, stop.clone()).expect("fresh process owns actual MRF startup");
    tokio::time::timeout(StdDuration::from_secs(10), list_legacy_responsibilities(None, 1))
        .await
        .expect("actual consumer must process a command before the stop probe")
        .expect("empty lifecycle query succeeds");
    assert!(!task.is_finished(), "the ready consumer is still running with static senders retained");
    stop.cancel();
    tokio::time::timeout(StdDuration::from_secs(10), task)
        .await
        .expect("explicit stop must terminate despite process-global sender lifetime")
        .expect("actual consumer joined");
    println!("MRF_OWNED_CONSUMER_CHILD_OK");
}

#[derive(Clone, Default)]
struct StartupRetryMetricsRecorder {
    checkpoint_readable_bits: StdArc<std::sync::atomic::AtomicU64>,
    retry_recovered: StdArc<std::sync::atomic::AtomicU64>,
    retry_failed: StdArc<std::sync::atomic::AtomicU64>,
    durable_admission_failed: StdArc<std::sync::atomic::AtomicU64>,
}

struct AtomicGaugeHandle(StdArc<std::sync::atomic::AtomicU64>);

impl metrics::GaugeFn for AtomicGaugeHandle {
    fn increment(&self, value: f64) {
        let current = f64::from_bits(self.0.load(std::sync::atomic::Ordering::Relaxed));
        self.0
            .store((current + value).to_bits(), std::sync::atomic::Ordering::Relaxed);
    }

    fn decrement(&self, value: f64) {
        let current = f64::from_bits(self.0.load(std::sync::atomic::Ordering::Relaxed));
        self.0
            .store((current - value).to_bits(), std::sync::atomic::Ordering::Relaxed);
    }

    fn set(&self, value: f64) {
        self.0.store(value.to_bits(), std::sync::atomic::Ordering::Relaxed);
    }
}

impl StartupRetryMetricsRecorder {
    fn checkpoint_readable(&self) -> f64 {
        f64::from_bits(self.checkpoint_readable_bits.load(std::sync::atomic::Ordering::Relaxed))
    }
}

impl metrics::Recorder for StartupRetryMetricsRecorder {
    fn describe_counter(&self, _: metrics::KeyName, _: Option<metrics::Unit>, _: metrics::SharedString) {}
    fn describe_gauge(&self, _: metrics::KeyName, _: Option<metrics::Unit>, _: metrics::SharedString) {}
    fn describe_histogram(&self, _: metrics::KeyName, _: Option<metrics::Unit>, _: metrics::SharedString) {}

    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        match key.name() {
            "rustfs_heal_mrf_replay_retry_total" => {
                let result = key.labels().find(|l| l.key() == "result").map(metrics::Label::value);
                match result {
                    Some("recovered") => metrics::Counter::from_arc(self.retry_recovered.clone()),
                    Some("failed") => metrics::Counter::from_arc(self.retry_failed.clone()),
                    _ => metrics::Counter::noop(),
                }
            }
            "rustfs_heal_mrf_durable_admission_failed_total" => metrics::Counter::from_arc(self.durable_admission_failed.clone()),
            _ => metrics::Counter::noop(),
        }
    }

    fn register_gauge(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        if key.name() == "rustfs_heal_mrf_checkpoint_readable" {
            return metrics::Gauge::from_arc(StdArc::new(AtomicGaugeHandle(self.checkpoint_readable_bits.clone())));
        }
        metrics::Gauge::noop()
    }

    fn register_histogram(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

async fn query_active_responsibilities(
    lifecycle: &mpsc::Sender<MrfLifecycleCommand>,
) -> Result<MrfLegacyResponsibilitySnapshot, MrfLifecycleControlError> {
    let (response, rx) = tokio::sync::oneshot::channel();
    lifecycle
        .send(MrfLifecycleCommand::ListActive {
            after: None,
            limit: 32,
            response,
            _permit: crate::heal::mrf_queue::management::read_permit().expect("MRF management read permit"),
        })
        .await
        .expect("send ListActive");
    rx.await.expect("receive ListActive reply")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn owned_mrf_startup_checkpoint_failure_recovers_on_backoff_without_restart() {
    const BUCKET: &str = "mrf-startup-retry-10949";
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("mrf_startup_retry_10949")
        .build()
        .await;
    env.make_bucket(BUCKET, false).await;
    let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
    let incarnation = storage
        .mrf_bucket_incarnation_id(BUCKET)
        .await
        .expect("read bucket incarnation")
        .expect("persisted bucket incarnation");

    let mut seed_runtime = empty_runtime(16);
    let mut prior = intent(BUCKET, "committed-before-restart", 0);
    prior.kind = MrfKind::PartialWrite;
    prior.version_id = None;
    seed_runtime
        .admit_partial_write(prior, Some(incarnation))
        .expect("seed durable responsibility");
    assert!(seed_runtime.flush().await, "persist committed MRF checkpoint before restart");
    drop(seed_runtime);

    let mut blocked = BlockedMetadata(Vec::new());
    for root in &env.disk_paths {
        let original = root.join(RUSTFS_META_BUCKET);
        let held = root.join("mrf-startup-held-metadata");
        assert!(!held.exists());
        fs::rename(&original, &held).expect("hold metadata directory across startup");
        blocked.0.push((original.clone(), held));
        fs::write(&original, b"transient startup mount obstacle").expect("block startup checkpoint read");
    }

    let recorder = StartupRetryMetricsRecorder::default();
    let consumer_recorder = recorder.clone();

    let manager = Arc::new(HealManager::new_without_root_recovery_for_test(storage, None));
    manager.stop().await.expect("retain ordinary hints in the pending checkpoint");
    let (incoming, receiver) = mpsc::channel(1);
    let (durable, durable_receiver) = mpsc::channel(16);
    let (lifecycle, lifecycle_receiver) = mpsc::channel(16);
    let stop = tokio_util::sync::CancellationToken::new();
    let consumer_stop = stop.clone();
    let consumer = tokio::spawn(async move {
        let mut inner = Box::pin(run_mrf_consumer_with_stop(
            manager,
            receiver,
            durable_receiver,
            lifecycle_receiver,
            Some(consumer_stop),
        ));
        futures::future::poll_fn(|cx| metrics::with_local_recorder(&consumer_recorder, || inner.as_mut().poll(cx))).await;
    });

    // 1. While `.rustfs.sys` is blocked at startup, the consumer must fail closed:
    //    `ListActive` reports `CheckpointUnreadable`, `rustfs_heal_mrf_checkpoint_readable == 0.0`,
    //    and durable partial-write admissions return `Err(Persistence)` and increment the failure counter.
    assert!(matches!(
        tokio::time::timeout(StdDuration::from_secs(10), query_active_responsibilities(&lifecycle))
            .await
            .expect("ListActive responds while checkpoint is unreadable"),
        Err(MrfLifecycleControlError::CheckpointUnreadable)
    ));
    assert_eq!(recorder.checkpoint_readable(), 0.0);

    let mut rejected = intent(BUCKET, "rejected-while-unreadable", 0);
    rejected.kind = MrfKind::PartialWrite;
    rejected.version_id = None;
    let (reply, ack) = tokio::sync::oneshot::channel();
    durable
        .send(MrfDurableSubmission {
            intent: rejected,
            source_bucket_incarnation_id: Some(incarnation),
            response: reply,
        })
        .await
        .expect("submit durable partial write while checkpoint unreadable");
    assert!(matches!(
        tokio::time::timeout(StdDuration::from_secs(10), ack)
            .await
            .expect("durable rejection reply")
            .expect("oneshot reply delivered"),
        Err(MrfDurableAdmissionError::Persistence)
    ));
    assert!(
        recorder.durable_admission_failed.load(std::sync::atomic::Ordering::Relaxed) >= 1,
        "rejected durable admission must increment rustfs_heal_mrf_durable_admission_failed_total"
    );

    // Queue a live best-effort hint while unreadable; it must be preserved across replay recovery.
    incoming
        .send(intent(BUCKET, "best-effort-during-outage", 0))
        .await
        .expect("enqueue best-effort hint while unreadable");
    // Wait until the consumer drains the single-slot channel before restoring storage.
    drop(
        tokio::time::timeout(StdDuration::from_secs(10), incoming.reserve())
            .await
            .expect("consumer must drain live hints during the outage")
            .expect("consumer remains running"),
    );

    // 2. Restore `.rustfs.sys` without restarting the consumer. Automatic backoff retry
    //    must recover the pre-existing responsibility and re-enable durable partial-write repair.
    drop(blocked);

    let recovered_snapshot = tokio::time::timeout(StdDuration::from_secs(10), async {
        loop {
            if let Ok(snapshot) = query_active_responsibilities(&lifecycle).await {
                break snapshot;
            }
            tokio::time::sleep(StdDuration::from_millis(50)).await;
        }
    })
    .await
    .expect("live MRF consumer must recover checkpoint readability on backoff without restart");

    assert_eq!(recorder.checkpoint_readable(), 1.0);
    assert!(
        recorder.retry_recovered.load(std::sync::atomic::Ordering::Relaxed) >= 1,
        "recovery must increment rustfs_heal_mrf_replay_retry_total{{result=\"recovered\"}}"
    );
    assert!(
        recovered_snapshot
            .responsibilities
            .iter()
            .any(|entry| entry.object == "committed-before-restart" && entry.source_bucket_incarnation_id == Some(incarnation)),
        "pre-existing committed responsibility must be replayed and adopted after recovery: {:?}",
        recovered_snapshot.responsibilities
    );

    let saved = snapshot::inspect_local_committed_snapshot(MrfConsumerConfig::default().journal_max_bytes)
        .await
        .expect("inspect recovered checkpoint")
        .expect("successor must be persisted");
    assert!(
        decode_journal(saved.payload())
            .0
            .iter()
            .any(|item| item.object.as_ref() == "best-effort-during-outage")
    );

    // 3. New durable partial-write admissions must now succeed on the same running consumer.
    let mut post_recovery = intent(BUCKET, "admitted-after-recovery", 0);
    post_recovery.kind = MrfKind::PartialWrite;
    post_recovery.version_id = None;
    let (reply, ack) = tokio::sync::oneshot::channel();
    durable
        .send(MrfDurableSubmission {
            intent: post_recovery,
            source_bucket_incarnation_id: Some(incarnation),
            response: reply,
        })
        .await
        .expect("submit durable partial write after recovery");
    assert_eq!(
        tokio::time::timeout(StdDuration::from_secs(10), ack)
            .await
            .expect("post-recovery durable ack")
            .expect("oneshot reply delivered"),
        Ok(())
    );

    let updated = query_active_responsibilities(&lifecycle)
        .await
        .expect("ListActive after post-recovery admission");
    let keys: std::collections::BTreeSet<_> = updated.responsibilities.iter().map(|r| r.object.as_str()).collect();
    assert!(keys.contains("committed-before-restart"));
    assert!(keys.contains("admitted-after-recovery"));

    stop.cancel();
    tokio::time::timeout(StdDuration::from_secs(10), consumer)
        .await
        .expect("consumer stops cleanly")
        .expect("consumer joins cleanly");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn owned_mrf_legacy_journal_transient_read_error_fails_closed_and_recovers() {
    const BUCKET: &str = "mrf-legacy-retry-10949";
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("mrf_legacy_retry_10949")
        .build()
        .await;
    env.make_bucket(BUCKET, false).await;
    let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));

    // Write only a legacy scoped journal (`.heal-mrf-scoped.journal`) with no committed snapshot manifests.
    let legacy_intent = intent(BUCKET, "legacy-scoped-obligation", 0);
    let mut legacy_bytes = Vec::new();
    assert!(encode_intent(&legacy_intent, &mut legacy_bytes));
    assert!(write_journal(MRF_SCOPED_JOURNAL_PATH, &bytes::Bytes::from(legacy_bytes)).await);
    assert!(
        snapshot::inspect_local_committed_snapshot(MrfConsumerConfig::default().journal_max_bytes)
            .await
            .expect("inspect clean manifests")
            .is_none()
    );

    let mut blocked = BlockedMetadata(Vec::new());
    for root in &env.disk_paths {
        let original = root.join(RUSTFS_META_BUCKET).join(MRF_SCOPED_JOURNAL_PATH);
        if original.is_file() {
            let held = root.join("mrf-legacy-held-journal");
            fs::rename(&original, &held).expect("hold legacy journal");
            blocked.0.push((original.clone(), held));
            fs::create_dir(&original).expect("block only the legacy journal read");
        }
    }
    assert!(!blocked.0.is_empty());
    assert!(
        snapshot::inspect_local_committed_snapshot(MrfConsumerConfig::default().journal_max_bytes)
            .await
            .expect("committed checkpoint scan must still succeed")
            .is_none()
    );
    assert!(read_journal_for_replay(MRF_SCOPED_JOURNAL_PATH).await.is_err());

    let recorder = StartupRetryMetricsRecorder::default();
    let consumer_recorder = recorder.clone();
    // Pause manager admissions by stopping the manager so replayed ordinary intents stay observable or cleanly replay.
    let manager = Arc::new(HealManager::new_without_root_recovery_for_test(storage, None));
    manager
        .stop()
        .await
        .expect("stop manager so replayed legacy ordinary intent remains retained in queue");

    let (_incoming, receiver) = mpsc::channel(16);
    let (_durable, durable_receiver) = mpsc::channel(16);
    let (lifecycle, lifecycle_receiver) = mpsc::channel(16);
    let stop = tokio_util::sync::CancellationToken::new();
    let consumer_stop = stop.clone();
    let consumer = tokio::spawn(async move {
        let mut inner = Box::pin(run_mrf_consumer_with_stop(
            manager,
            receiver,
            durable_receiver,
            lifecycle_receiver,
            Some(consumer_stop),
        ));
        futures::future::poll_fn(|cx| metrics::with_local_recorder(&consumer_recorder, || inner.as_mut().poll(cx))).await;
    });

    // Must fail closed (`CheckpointUnreadable`) rather than treating unreadable disks as `Ok(None)`.
    assert!(matches!(
        tokio::time::timeout(StdDuration::from_secs(10), query_active_responsibilities(&lifecycle))
            .await
            .expect("ListActive responds while legacy journal unreadable"),
        Err(MrfLifecycleControlError::CheckpointUnreadable)
    ));
    assert_eq!(recorder.checkpoint_readable(), 0.0);

    drop(blocked);

    tokio::time::timeout(StdDuration::from_secs(10), async {
        loop {
            if query_active_responsibilities(&lifecycle).await.is_ok() {
                break;
            }
            tokio::time::sleep(StdDuration::from_millis(50)).await;
        }
    })
    .await
    .expect("legacy journal replay recovers once disk becomes readable");

    assert_eq!(recorder.checkpoint_readable(), 1.0);
    assert!(recorder.retry_recovered.load(std::sync::atomic::Ordering::Relaxed) >= 1);

    stop.cancel();
    tokio::time::timeout(StdDuration::from_secs(10), consumer)
        .await
        .expect("consumer stops cleanly")
        .expect("consumer joins cleanly");

    let committed = snapshot::inspect_local_committed_snapshot(MrfConsumerConfig::default().journal_max_bytes)
        .await
        .expect("inspect migrated committed snapshot")
        .expect("replayed legacy obligation persisted to committed successor");
    let (decoded, truncated) = decode_journal(committed.payload());
    assert_eq!(truncated, 0);
    assert!(
        decoded.iter().any(|item| item.object.as_ref() == "legacy-scoped-obligation"),
        "legacy scoped journal obligation must survive transient startup read failure: {decoded:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn owned_mrf_permanent_checkpoint_corruption_stays_closed_and_untouched_across_retries() {
    const BUCKET: &str = "mrf-corrupt-stay-closed-10949";
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("mrf_corrupt_stay_closed_10949")
        .build()
        .await;
    env.make_bucket(BUCKET, false).await;
    let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
    let incarnation = storage
        .mrf_bucket_incarnation_id(BUCKET)
        .await
        .expect("read bucket incarnation")
        .expect("persisted bucket incarnation");

    let mut seed_runtime = empty_runtime(8);
    let mut prior = intent(BUCKET, "corrupt-protected", 0);
    prior.kind = MrfKind::PartialWrite;
    prior.version_id = None;
    seed_runtime
        .admit_partial_write(prior, Some(incarnation))
        .expect("seed durable responsibility");
    assert!(seed_runtime.flush().await, "persist committed MRF checkpoint");
    drop(seed_runtime);

    // Corrupt `.heal-mrf-snapshot.0.bin` on every replica (matching auto-testing F07) and record all bytes.
    let tracked_names = [
        ".heal-mrf-commit.0.bin",
        ".heal-mrf-snapshot.0.bin",
        ".heal-mrf-lifecycle.0.bin",
        MRF_SCOPED_JOURNAL_PATH,
        MRF_JOURNAL_PATH,
    ];
    let mut expected_files: Vec<(PathBuf, Vec<u8>)> = Vec::new();
    let mut corrupted_replicas = 0usize;
    for root in &env.disk_paths {
        let payload_path = root.join(RUSTFS_META_BUCKET).join(".heal-mrf-snapshot.0.bin");
        if payload_path.exists() {
            let mut raw = fs::read(&payload_path).expect("read committed snapshot payload");
            let last = raw.last_mut().expect("non-empty committed snapshot payload");
            *last ^= 0x01;
            fs::write(&payload_path, &raw).expect("inject 1-bit payload corruption");
            corrupted_replicas += 1;
        }
        for rel in tracked_names {
            let full = root.join(RUSTFS_META_BUCKET).join(rel);
            if full.exists() {
                expected_files.push((full.clone(), fs::read(&full).expect("snapshot pre-startup bytes")));
            }
        }
    }
    assert!(corrupted_replicas > 0, "at least one committed snapshot replica must be corrupted");

    let recorder = StartupRetryMetricsRecorder::default();
    let consumer_recorder = recorder.clone();
    let manager = Arc::new(HealManager::new_without_root_recovery_for_test(storage, None));
    let (_incoming, receiver) = mpsc::channel(8);
    let (durable, durable_receiver) = mpsc::channel(8);
    let (lifecycle, lifecycle_receiver) = mpsc::channel(8);
    let stop = tokio_util::sync::CancellationToken::new();
    let consumer_stop = stop.clone();
    let consumer = tokio::spawn(async move {
        let mut inner = Box::pin(run_mrf_consumer_with_stop(
            manager,
            receiver,
            durable_receiver,
            lifecycle_receiver,
            Some(consumer_stop),
        ));
        futures::future::poll_fn(|cx| metrics::with_local_recorder(&consumer_recorder, || inner.as_mut().poll(cx))).await;
    });

    // Wait across at least 2 background retry ticks (0.5s + 1.0s) and prove it remains failed-closed.
    tokio::time::timeout(StdDuration::from_secs(10), async {
        while recorder.retry_failed.load(std::sync::atomic::Ordering::Relaxed) < 2 {
            tokio::time::sleep(StdDuration::from_millis(50)).await;
        }
    })
    .await
    .expect("consumer executes bounded background retries on corrupt checkpoint");

    assert_eq!(recorder.checkpoint_readable(), 0.0);
    assert_eq!(recorder.retry_recovered.load(std::sync::atomic::Ordering::Relaxed), 0);
    assert!(matches!(
        query_active_responsibilities(&lifecycle).await,
        Err(MrfLifecycleControlError::CheckpointUnreadable)
    ));

    let mut candidate = intent(BUCKET, "must-remain-refused", 0);
    candidate.kind = MrfKind::PartialWrite;
    candidate.version_id = None;
    let (reply, ack) = tokio::sync::oneshot::channel();
    durable
        .send(MrfDurableSubmission {
            intent: candidate,
            source_bucket_incarnation_id: Some(incarnation),
            response: reply,
        })
        .await
        .expect("submit durable partial write against corrupt checkpoint");
    assert!(matches!(
        ack.await.expect("corrupt checkpoint rejection reply"),
        Err(MrfDurableAdmissionError::Persistence)
    ));

    stop.cancel();
    tokio::time::timeout(StdDuration::from_secs(10), consumer)
        .await
        .expect("consumer stops cleanly")
        .expect("consumer joins cleanly");

    for (path, before) in expected_files {
        assert_eq!(
            fs::read(&path).expect("corrupt evidence file must remain present"),
            before,
            "corrupt MRF checkpoint artifact {} must remain byte-for-byte untouched across retries and shutdown",
            path.display()
        );
    }
}

#[test]
fn incomplete_legacy_scan_overrides_stale_journal_in_both_orders() {
    for reverse in [false, true] {
        for err in [
            crate::heal::DiskError::Timeout,
            crate::heal::DiskError::DiskOngoingReq,
            crate::heal::DiskError::SourceStalled,
            crate::heal::DiskError::Io(io::ErrorKind::TimedOut.into()),
        ] {
            let mut results = [Ok(bytes::Bytes::from_static(b"stale")), Err(err)];
            if reverse {
                results.reverse();
            }
            assert!(select_legacy_journal(results).is_err());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn owned_mrf_guarded_manifest_unknown_recovers_and_fences_deferred_cas() {
    use crate::heal::storage_api::owner::EcstoreConditionalFileUpdate;
    use std::sync::atomic::{AtomicBool, Ordering};

    const BUCKET: &str = "mrf-guarded-unknown-recover";
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("mrf_guarded_unknown_recover")
        .build()
        .await;
    env.make_bucket(BUCKET, false).await;
    let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
    let incarnation = storage
        .mrf_bucket_incarnation_id(BUCKET)
        .await
        .expect("read bucket incarnation")
        .expect("persisted bucket incarnation");

    // Seed one durable responsibility with unknown source incarnation so a
    // guarded `Refresh` mutates lifecycle state and triggers a guarded flush.
    let mut seed_runtime = empty_runtime(8);
    let mut prior = intent(BUCKET, "guarded-protected", 0);
    prior.kind = MrfKind::PartialWrite;
    prior.version_id = None;
    prior.scope = Some(MrfScope {
        pool_index: 0,
        set_index: 0,
    });
    seed_runtime
        .admit_partial_write(prior, Some(incarnation))
        .expect("seed durable responsibility");
    assert!(seed_runtime.flush().await, "persist initial committed MRF checkpoint");
    for item in seed_runtime.partial_writes.intents() {
        rustfs_common::mrf_channel::release_mrf_intent(item);
    }
    drop(seed_runtime);

    let recorder = StartupRetryMetricsRecorder::default();
    let consumer_recorder = recorder.clone();
    let fault_armed = Arc::new(AtomicBool::new(false));
    let (deferred_tx, mut deferred_rx) = mpsc::unbounded_channel();
    let consumer_fault = snapshot::PublicationFault::DeferWhen(Arc::clone(&fault_armed), deferred_tx);

    let manager = Arc::new(HealManager::new_without_root_recovery_for_test(storage, None));
    let (_incoming, receiver) = mpsc::channel(16);
    let (durable, durable_receiver) = mpsc::channel(16);
    let (lifecycle, lifecycle_receiver) = mpsc::channel(16);
    let stop = tokio_util::sync::CancellationToken::new();
    let consumer_stop = stop.clone();
    let consumer = tokio::spawn(async move {
        let mut inner = Box::pin(snapshot::TEST_PUBLICATION_FAULT.scope(
            consumer_fault,
            run_mrf_consumer_with_stop(manager, receiver, durable_receiver, lifecycle_receiver, Some(consumer_stop)),
        ));
        futures::future::poll_fn(|cx| metrics::with_local_recorder(&consumer_recorder, || inner.as_mut().poll(cx))).await;
    });

    // Wait for startup replay to publish the initial successor and observe the responsibility.
    let (responsibility_id, expected_revision, initial_owner) = tokio::time::timeout(StdDuration::from_secs(10), async {
        loop {
            if let Ok(snapshot) = query_active_responsibilities(&lifecycle).await
                && let Some(row) = snapshot.responsibilities.first()
            {
                let (get_tx, get_rx) = tokio::sync::oneshot::channel();
                lifecycle
                    .send(MrfLifecycleCommand::Get {
                        id: row.responsibility_id,
                        response: get_tx,
                        _permit: crate::heal::mrf_queue::management::read_permit().expect("read permit"),
                    })
                    .await
                    .expect("send Get");
                if let Ok(obs) = get_rx.await.expect("Get reply")
                    && let Some(revision) = obs.revision
                {
                    return (
                        row.responsibility_id,
                        revision,
                        snapshot.checkpoint_owner.expect("initial checkpoint owner"),
                    );
                }
            }
            tokio::time::sleep(StdDuration::from_millis(50)).await;
        }
    })
    .await
    .expect("initial durable responsibility becomes readable");

    // Arm manifest defer fault and issue a guarded Recheck -> triggers ManifestOutcomeUnknown!
    fault_armed.store(true, Ordering::Release);
    let request_id = Uuid::new_v4();
    let (act_tx, act_rx) = tokio::sync::oneshot::channel();
    lifecycle
        .send(MrfLifecycleCommand::GuardedAction {
            request: Box::new(MrfManagementActionRequest {
                responsibility_id,
                request_id,
                expected_revision,
                actor: "operator".into(),
                action: MrfManagementAction::Recheck {
                    expected_bucket_incarnation_id: incarnation,
                },
            }),
            response: act_tx,
            _permit: crate::heal::mrf_queue::management::read_permit().expect("read permit"),
        })
        .await
        .expect("send GuardedAction");
    assert!(matches!(
        tokio::time::timeout(StdDuration::from_secs(10), act_rx)
            .await
            .expect("GuardedAction responds")
            .expect("GuardedAction reply"),
        Err(MrfLifecycleControlError::Persistence)
    ));
    assert_eq!(
        recorder.checkpoint_readable(),
        0.0,
        "must fail closed immediately after ManifestOutcomeUnknown"
    );

    // Collect deferred manifest CASes from the failed guarded publication.
    let mut deferred_cases = Vec::new();
    while let Ok(cas) = deferred_rx.try_recv() {
        deferred_cases.push(cas);
    }
    assert!(!deferred_cases.is_empty(), "guarded publish must have produced deferred manifest CAS");

    // Verify immediate query sees CheckpointUnreadable.
    assert!(matches!(
        query_active_responsibilities(&lifecycle).await,
        Err(MrfLifecycleControlError::CheckpointUnreadable)
    ));

    // Disarm the fault so background backoff retry can read back and publish a fresh fencing owner.
    fault_armed.store(false, Ordering::Release);

    let recovered_owner = tokio::time::timeout(StdDuration::from_secs(10), async {
        loop {
            if let Ok(snapshot) = query_active_responsibilities(&lifecycle).await {
                return snapshot.checkpoint_owner.expect("fencing owner committed");
            }
            tokio::time::sleep(StdDuration::from_millis(50)).await;
        }
    })
    .await
    .expect("MRF consumer recovers from guarded ManifestOutcomeUnknown without restart");

    assert_ne!(recovered_owner, initial_owner, "recovery must rotate checkpoint owner to fence late CAS");
    assert_eq!(recorder.checkpoint_readable(), 1.0);
    assert!(recorder.retry_recovered.load(Ordering::Relaxed) >= 1);

    // Every delayed manifest CAS from the aborted guarded publish must now be FENCED!
    for cas in deferred_cases {
        let outcome = cas.complete().await;
        assert!(
            !matches!(outcome, EcstoreConditionalFileUpdate::Updated),
            "late manifest CAS from aborted guarded publish must be fenced after recovery, got {outcome:?}"
        );
    }

    // Durable admission succeeds again after in-process recovery.
    let mut post_recovery = intent(BUCKET, "post-guarded-recovery", 0);
    post_recovery.kind = MrfKind::PartialWrite;
    post_recovery.version_id = None;
    let (reply, ack) = tokio::sync::oneshot::channel();
    durable
        .send(MrfDurableSubmission {
            intent: post_recovery,
            source_bucket_incarnation_id: Some(incarnation),
            response: reply,
        })
        .await
        .expect("submit durable partial write after recovery");
    assert!(
        tokio::time::timeout(StdDuration::from_secs(10), ack)
            .await
            .expect("durable ack deadline")
            .expect("durable reply")
            .is_ok(),
        "durable admission must succeed after guarded ManifestOutcomeUnknown recovery"
    );

    stop.cancel();
    tokio::time::timeout(StdDuration::from_secs(10), consumer)
        .await
        .expect("consumer stops cleanly")
        .expect("consumer joins cleanly");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn owned_mrf_empty_replay_still_fences_deferred_cas_without_live_duplication() {
    use crate::heal::storage_api::owner::EcstoreConditionalFileUpdate;
    use std::sync::atomic::{AtomicBool, Ordering};

    const BUCKET: &str = "mrf-empty-fencing-recover";
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("mrf_empty_fencing_recover")
        .build()
        .await;
    env.make_bucket(BUCKET, false).await;
    let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
    let incarnation = storage
        .mrf_bucket_incarnation_id(BUCKET)
        .await
        .expect("read bucket incarnation")
        .expect("persisted bucket incarnation");

    // Seed one durable responsibility so an initial guarded action triggers a manifest CAS.
    let mut seed_runtime = empty_runtime(8);
    let mut prior = intent(BUCKET, "guarded-empty-target", 0);
    prior.kind = MrfKind::PartialWrite;
    prior.version_id = None;
    prior.scope = Some(MrfScope {
        pool_index: 0,
        set_index: 0,
    });
    seed_runtime
        .admit_partial_write(prior, Some(incarnation))
        .expect("seed durable responsibility");
    assert!(seed_runtime.flush().await, "persist initial MRF checkpoint");
    for item in seed_runtime.partial_writes.intents() {
        rustfs_common::mrf_channel::release_mrf_intent(item);
    }
    drop(seed_runtime);

    let recorder = StartupRetryMetricsRecorder::default();
    let consumer_recorder = recorder.clone();
    let fault_armed = Arc::new(AtomicBool::new(false));
    let (deferred_tx, mut deferred_rx) = mpsc::unbounded_channel();
    let consumer_fault = snapshot::PublicationFault::DeferWhen(Arc::clone(&fault_armed), deferred_tx);

    let manager = Arc::new(HealManager::new_without_root_recovery_for_test(storage, None));
    let (incoming, receiver) = mpsc::channel(16);
    let (_durable, durable_receiver) = mpsc::channel(16);
    let (lifecycle, lifecycle_receiver) = mpsc::channel(16);
    let stop = tokio_util::sync::CancellationToken::new();
    let consumer_stop = stop.clone();
    let consumer = tokio::spawn(async move {
        let mut inner = Box::pin(snapshot::TEST_PUBLICATION_FAULT.scope(
            consumer_fault,
            run_mrf_consumer_with_stop(manager, receiver, durable_receiver, lifecycle_receiver, Some(consumer_stop)),
        ));
        futures::future::poll_fn(|cx| metrics::with_local_recorder(&consumer_recorder, || inner.as_mut().poll(cx))).await;
    });

    let (responsibility_id, expected_revision, initial_owner) = tokio::time::timeout(StdDuration::from_secs(10), async {
        loop {
            if let Ok(snapshot) = query_active_responsibilities(&lifecycle).await
                && let Some(row) = snapshot.responsibilities.first()
            {
                let (get_tx, get_rx) = tokio::sync::oneshot::channel();
                lifecycle
                    .send(MrfLifecycleCommand::Get {
                        id: row.responsibility_id,
                        response: get_tx,
                        _permit: crate::heal::mrf_queue::management::read_permit().expect("read permit"),
                    })
                    .await
                    .expect("send Get");
                if let Ok(obs) = get_rx.await.expect("Get reply")
                    && let Some(revision) = obs.revision
                {
                    return (
                        row.responsibility_id,
                        revision,
                        snapshot.checkpoint_owner.expect("initial checkpoint owner"),
                    );
                }
            }
            tokio::time::sleep(StdDuration::from_millis(50)).await;
        }
    })
    .await
    .expect("initial responsibility readable");

    // Arm manifest defer fault and trigger ManifestOutcomeUnknown.
    fault_armed.store(true, Ordering::Release);
    let (act_tx, act_rx) = tokio::sync::oneshot::channel();
    lifecycle
        .send(MrfLifecycleCommand::GuardedAction {
            request: Box::new(MrfManagementActionRequest {
                responsibility_id,
                request_id: Uuid::new_v4(),
                expected_revision,
                actor: "operator".into(),
                action: MrfManagementAction::Recheck {
                    expected_bucket_incarnation_id: incarnation,
                },
            }),
            response: act_tx,
            _permit: crate::heal::mrf_queue::management::read_permit().expect("read permit"),
        })
        .await
        .expect("send GuardedAction");
    assert!(matches!(
        tokio::time::timeout(StdDuration::from_secs(10), act_rx)
            .await
            .expect("GuardedAction responds")
            .expect("GuardedAction reply"),
        Err(MrfLifecycleControlError::Persistence)
    ));

    let mut initial_deferred = Vec::new();
    while let Ok(cas) = deferred_rx.try_recv() {
        initial_deferred.push(cas);
    }
    assert!(!initial_deferred.is_empty());

    // Remove actual on-disk committed MRF checkpoint artifacts across all slots
    // and legacy mirrors while fenced so the next replay truly exercises `source == None`,
    // and push one live best-effort intent while keeping `fault_armed == true` across
    // at least one failed fencing retry!
    for disk_path in &env.disk_paths {
        let meta_dir = disk_path.join(RUSTFS_META_BUCKET);
        for rel in [
            ".heal-mrf-commit.0.bin",
            ".heal-mrf-commit.1.bin",
            ".heal-mrf-snapshot.0.bin",
            ".heal-mrf-snapshot.1.bin",
            ".heal-mrf-lifecycle.0.bin",
            ".heal-mrf-lifecycle.1.bin",
            ".heal-mrf-history.0.bin",
            ".heal-mrf-history.1.bin",
            MRF_SCOPED_JOURNAL_PATH,
            MRF_JOURNAL_PATH,
        ] {
            let _ = std::fs::remove_file(meta_dir.join(rel));
        }
    }
    incoming
        .send(intent(BUCKET, "live-while-fenced", 0))
        .await
        .expect("send live best-effort intent");

    // Wait for at least one failed fencing retry while fault_armed == true.
    tokio::time::timeout(StdDuration::from_secs(10), async {
        while recorder.retry_failed.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(StdDuration::from_millis(50)).await;
        }
    })
    .await
    .expect("empty replay with deferred CAS must fail fencing flush and stay failed-closed");
    assert_eq!(
        recorder.checkpoint_readable(),
        0.0,
        "empty replay must never clear requires_fence without committing a fencing manifest"
    );
    // Discard any deferred CAS generated by the failed fencing retry itself.
    while deferred_rx.try_recv().is_ok() {}

    // Disarm fault -> next retry must publish an empty fencing manifest with rotated owner.
    fault_armed.store(false, Ordering::Release);
    let recovered_owner = tokio::time::timeout(StdDuration::from_secs(10), async {
        loop {
            if let Ok(snapshot) = query_active_responsibilities(&lifecycle).await {
                return snapshot.checkpoint_owner.expect("rotated fencing owner");
            }
            tokio::time::sleep(StdDuration::from_millis(50)).await;
        }
    })
    .await
    .expect("empty replay recovers after fencing manifest commits");

    assert_ne!(recovered_owner, initial_owner);
    assert_eq!(recorder.checkpoint_readable(), 1.0);

    // Delayed CAS from the original owner MUST now be fenced on disk even though replay was empty!
    for cas in initial_deferred {
        let outcome = cas.complete().await;
        assert!(
            !matches!(outcome, EcstoreConditionalFileUpdate::Updated),
            "empty replay recovery must still write a fencing manifest on disk, got {outcome:?}"
        );
    }

    stop.cancel();
    tokio::time::timeout(StdDuration::from_secs(10), consumer)
        .await
        .expect("consumer stops cleanly")
        .expect("consumer joins cleanly");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn owned_mrf_cleanable_slot0_replay_fences_deferred_slot1_cas_across_failed_flush() {
    use crate::heal::storage_api::owner::EcstoreConditionalFileUpdate;
    use std::sync::atomic::{AtomicBool, Ordering};

    const BUCKET: &str = "mrf-slot0-fences-slot1";
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("mrf_slot0_fences_slot1")
        .build()
        .await;
    env.make_bucket(BUCKET, false).await;
    let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
    let incarnation = storage
        .mrf_bucket_incarnation_id(BUCKET)
        .await
        .expect("read bucket incarnation")
        .expect("persisted bucket incarnation");

    // Seed Slot 0 at sequence=1 with a durable responsibility so the consumer starts at Slot 0 (seq=1)
    // and its first guarded action targets inactive Slot 1 (`expected = None -> seq = 2`).
    let mut seed_runtime = empty_runtime(8);
    let mut prior = intent(BUCKET, "slot0-guarded-obj", 0);
    prior.kind = MrfKind::PartialWrite;
    prior.version_id = None;
    prior.scope = Some(MrfScope {
        pool_index: 0,
        set_index: 0,
    });
    seed_runtime
        .admit_partial_write(prior, Some(incarnation))
        .expect("seed durable responsibility");
    assert!(seed_runtime.flush().await, "persist Slot-0 seq=1 MRF checkpoint");
    for item in seed_runtime.partial_writes.intents() {
        rustfs_common::mrf_channel::release_mrf_intent(item);
    }
    drop(seed_runtime);

    let recorder = StartupRetryMetricsRecorder::default();
    let consumer_recorder = recorder.clone();
    let fault_armed = Arc::new(AtomicBool::new(false));
    let (deferred_tx, mut deferred_rx) = mpsc::unbounded_channel();
    let consumer_fault = snapshot::PublicationFault::DeferWhen(Arc::clone(&fault_armed), deferred_tx);

    let manager = Arc::new(HealManager::new_without_root_recovery_for_test(storage, None));
    let (_incoming, receiver) = mpsc::channel(16);
    let (_durable, durable_receiver) = mpsc::channel(16);
    let (lifecycle, lifecycle_receiver) = mpsc::channel(16);
    let stop = tokio_util::sync::CancellationToken::new();
    let consumer_stop = stop.clone();
    let consumer = tokio::spawn(async move {
        let mut inner = Box::pin(snapshot::TEST_PUBLICATION_FAULT.scope(
            consumer_fault,
            run_mrf_consumer_with_stop(manager, receiver, durable_receiver, lifecycle_receiver, Some(consumer_stop)),
        ));
        futures::future::poll_fn(|cx| metrics::with_local_recorder(&consumer_recorder, || inner.as_mut().poll(cx))).await;
    });

    let (responsibility_id, expected_revision, initial_owner) = tokio::time::timeout(StdDuration::from_secs(10), async {
        loop {
            if let Ok(snapshot) = query_active_responsibilities(&lifecycle).await
                && let Some(row) = snapshot.responsibilities.first()
            {
                let (get_tx, get_rx) = tokio::sync::oneshot::channel();
                lifecycle
                    .send(MrfLifecycleCommand::Get {
                        id: row.responsibility_id,
                        response: get_tx,
                        _permit: crate::heal::mrf_queue::management::read_permit().expect("read permit"),
                    })
                    .await
                    .expect("send Get");
                if let Ok(obs) = get_rx.await.expect("Get reply")
                    && let Some(revision) = obs.revision
                {
                    return (row.responsibility_id, revision, snapshot.checkpoint_owner.expect("initial owner"));
                }
            }
            tokio::time::sleep(StdDuration::from_millis(50)).await;
        }
    })
    .await
    .expect("initial responsibility readable");

    // Defer O1's guarded CAS targeting Slot 1 (`expected = None -> (O1, seq = 2)`).
    fault_armed.store(true, Ordering::Release);
    let (act_tx, act_rx) = tokio::sync::oneshot::channel();
    lifecycle
        .send(MrfLifecycleCommand::GuardedAction {
            request: Box::new(MrfManagementActionRequest {
                responsibility_id,
                request_id: Uuid::new_v4(),
                expected_revision,
                actor: "operator".into(),
                action: MrfManagementAction::Recheck {
                    expected_bucket_incarnation_id: incarnation,
                },
            }),
            response: act_tx,
            _permit: crate::heal::mrf_queue::management::read_permit().expect("read permit"),
        })
        .await
        .expect("send GuardedAction");
    assert!(matches!(
        tokio::time::timeout(StdDuration::from_secs(10), act_rx)
            .await
            .expect("GuardedAction responds")
            .expect("GuardedAction reply"),
        Err(MrfLifecycleControlError::Persistence)
    ));
    let mut deferred_slot1_cases = Vec::new();
    while let Ok(cas) = deferred_rx.try_recv() {
        deferred_slot1_cases.push(cas);
    }
    assert!(!deferred_slot1_cases.is_empty());

    // Replace Slot 0 on disk with a CLEANABLE empty committed snapshot at sequence = 1
    // (`authoritative = []`, no lifecycle/history companions) while Slot 1 remains absent (`None`),
    // AND let one fencing flush fail (`fault_armed == true`) before disarming!
    let empty_owner = Uuid::new_v4();
    let disks = journal_disks().await;
    for disk_path in &env.disk_paths {
        let meta_dir = disk_path.join(RUSTFS_META_BUCKET);
        for rel in [
            ".heal-mrf-commit.0.bin",
            ".heal-mrf-commit.1.bin",
            ".heal-mrf-snapshot.0.bin",
            ".heal-mrf-snapshot.1.bin",
            ".heal-mrf-lifecycle.0.bin",
            ".heal-mrf-lifecycle.1.bin",
            ".heal-mrf-history.0.bin",
            ".heal-mrf-history.1.bin",
        ] {
            let _ = std::fs::remove_file(meta_dir.join(rel));
        }
    }
    snapshot::publish_committed_snapshot(&disks, empty_owner, 1, &[], 1024 * 1024)
        .await
        .expect("install cleanable empty Slot-0 snapshot at seq=1");

    // Let at least one fencing retry fail while `fault_armed == true`: Slot 0 MUST NOT be deleted!
    tokio::time::timeout(StdDuration::from_secs(10), async {
        while recorder.retry_failed.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(StdDuration::from_millis(50)).await;
        }
    })
    .await
    .expect("first fencing flush fails while fault_armed == true");
    for disk_path in &env.disk_paths {
        assert!(
            disk_path.join(RUSTFS_META_BUCKET).join(".heal-mrf-commit.0.bin").exists(),
            "cleanable Slot-0 snapshot must never be deleted before flush_fencing_checkpoint commits"
        );
    }
    while deferred_rx.try_recv().is_ok() {}

    // Disarm fault -> recovery must write rotated fencing manifest into Slot 1 (seq >= 2)!
    fault_armed.store(false, Ordering::Release);
    let recovered_owner = tokio::time::timeout(StdDuration::from_secs(10), async {
        loop {
            if let Ok(snapshot) = query_active_responsibilities(&lifecycle).await {
                return snapshot.checkpoint_owner.expect("rotated fencing owner");
            }
            tokio::time::sleep(StdDuration::from_millis(50)).await;
        }
    })
    .await
    .expect("recovery commits fencing manifest into Slot 1");
    assert_ne!(recovered_owner, initial_owner);

    // Delayed Slot-1 CAS (`expected = None -> (O1, seq = 2)`) MUST now be rejected!
    for cas in deferred_slot1_cases {
        let outcome = cas.complete().await;
        assert!(
            !matches!(outcome, EcstoreConditionalFileUpdate::Updated),
            "deferred Slot-1 CAS must be fenced on disk by Slot-1 fencing commit, got {outcome:?}"
        );
    }

    stop.cancel();
    tokio::time::timeout(StdDuration::from_secs(10), consumer)
        .await
        .expect("consumer stops cleanly")
        .expect("consumer joins cleanly");
}
