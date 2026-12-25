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

use std::collections::BTreeSet;

use rustfs_dst_runtime::{clock::SimClock, rng::SimRng};

use super::*;
use crate::sys::DstHealClock;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn dst_mrf_checkpoint_recovers_acknowledged_intents_after_restart() {
    const BUCKET: &str = "dst-mrf-admission";
    const INTENT_COUNT: usize = 24;
    const JOURNAL_MAX_BYTES: usize = 16 * 1024;
    const QUEUE_MAX_BYTES: usize = 128 * 1024;

    let root = tempfile::tempdir().expect("create MRF test directory");
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .base_dir(root.path())
        .build()
        .await;
    env.make_bucket(BUCKET, false).await;
    let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
    let incarnation = storage
        .mrf_bucket_incarnation_id(BUCKET)
        .await
        .expect("read bucket incarnation")
        .expect("fixture bucket must have a persisted incarnation");

    let clock = SimClock::with_epoch_ms(1_700_000_000_000);
    let rng = SimRng::from_seed(10268);
    let runtime_clock = HealRuntime::dst(DstHealClock::new(clock.clone(), rng.clone()).for_node("mrf-producer"));
    let config = MrfConsumerConfig {
        queue_capacity: INTENT_COUNT,
        queue_max_bytes: QUEUE_MAX_BYTES,
        journal_max_bytes: JOURNAL_MAX_BYTES,
        lifecycle_v2_writer_enabled: false,
        ..MrfConsumerConfig::default()
    };
    let mut runtime = MrfRuntime {
        queue: MrfQueue::new(config.queue_capacity, config.queue_max_bytes),
        partial_writes: PartialWrites::with_runtime(runtime_clock.clone()),
        config,
        checkpoint_owner: runtime_clock.gen_uuid_v4(),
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
    };
    let (_incoming, mut receiver) = mpsc::channel(1);
    let (durable, mut durable_receiver) = mpsc::channel(INTENT_COUNT);
    let (_lifecycle, mut lifecycle_receiver) = mpsc::channel(1);
    let scope = Some(MrfScope {
        pool_index: 0,
        set_index: 0,
    });
    let expected: BTreeSet<_> = (0..INTENT_COUNT).map(|index| format!("key-{index:02}")).collect();
    let mut acknowledgements = Vec::with_capacity(INTENT_COUNT);
    let mut heap_charge = 0;
    let mut encoded_bytes = 0;
    for object in &expected {
        let mut item = intent(BUCKET, object, 0);
        item.kind = MrfKind::PartialWrite;
        item.scope = scope;
        item.version_id = None;
        heap_charge += PartialWrites::cost(&item);
        encoded_bytes += encoded_payload(&item).len();
        let (response, ack) = tokio::sync::oneshot::channel();
        assert!(
            durable
                .try_send(MrfDurableSubmission {
                    intent: item,
                    source_bucket_incarnation_id: Some(incarnation),
                    response,
                })
                .is_ok(),
            "enqueue distinct partial write"
        );
        acknowledgements.push(ack);
    }
    assert!(heap_charge > JOURNAL_MAX_BYTES, "fixture must exceed the old shared budget");
    assert!(encoded_bytes < JOURNAL_MAX_BYTES, "serialized intents must fit the journal");

    finalize_mrf_consumer(&mut runtime, &mut receiver, &mut durable_receiver, &mut lifecycle_receiver).await;
    for ack in acknowledgements {
        assert_eq!(ack.await.expect("receive durable reply"), Ok(()));
    }
    drop(runtime);

    clock.advance(Duration::from_secs(30));
    let restarted = HealRuntime::dst(DstHealClock::new(clock, rng).for_node("mrf-replacement"));
    let manager = Arc::new(HealManager::new_for_dst(storage, None, None, restarted));
    let mut queue = MrfQueue::new(INTENT_COUNT, QUEUE_MAX_BYTES);
    let replay = replay_into(&manager, &mut queue, &mut None, JOURNAL_MAX_BYTES).await;
    assert!(replay.source_readable && replay.journal_on_disk);
    assert_eq!(replay.replayed, INTENT_COUNT);
    let recovered: BTreeSet<_> = replay
        .partial_writes
        .iter()
        .map(|(item, record)| {
            assert_eq!(item.bucket.as_ref(), BUCKET);
            assert_eq!(item.scope, scope);
            assert_eq!(item.version_id, None);
            let record = record.as_ref().expect("recover lifecycle companion");
            assert_eq!(record.source_bucket_incarnation_id, Some(incarnation));
            item.object.to_string()
        })
        .collect();
    assert_eq!(recovered, expected);
    assert_eq!(queue.depth(), 0, "durable records stay in the replay adoption path");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn dst_mrf_startup_checkpoint_retry_recovers_on_simulated_clock_advance() {
    const BUCKET: &str = "dst-mrf-startup-retry-10949";
    let root = tempfile::tempdir().expect("create DST MRF test directory");
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .base_dir(root.path())
        .build()
        .await;
    env.make_bucket(BUCKET, false).await;
    let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
    let incarnation = storage
        .mrf_bucket_incarnation_id(BUCKET)
        .await
        .expect("read bucket incarnation")
        .expect("fixture bucket incarnation");

    let clock = SimClock::with_epoch_ms(1_700_000_000_000);
    let rng = SimRng::from_seed(10949);
    let seed_clock = HealRuntime::dst(DstHealClock::new(clock.clone(), rng.clone()).for_node("mrf-seed"));
    let config = MrfConsumerConfig {
        lifecycle_v2_writer_enabled: false,
        ..MrfConsumerConfig::default()
    };
    let mut seed_runtime = MrfRuntime {
        queue: MrfQueue::new(config.queue_capacity, config.queue_max_bytes),
        partial_writes: PartialWrites::with_runtime(seed_clock.clone()),
        config,
        checkpoint_owner: seed_clock.gen_uuid_v4(),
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
    };
    let expected: BTreeSet<_> = (0..4).map(|index| format!("dst-prior-{index:02}")).collect();
    for key in &expected {
        let mut item = intent(BUCKET, key, 0);
        item.kind = MrfKind::PartialWrite;
        item.version_id = None;
        seed_runtime
            .admit_partial_write(item, Some(incarnation))
            .expect("seed prior durable obligation");
    }
    assert!(seed_runtime.flush().await, "persist prior checkpoint");
    drop(seed_runtime);

    // Block `.rustfs.sys` across simulated node restart.
    struct RestoreGuard(Vec<(PathBuf, PathBuf)>);
    impl Drop for RestoreGuard {
        fn drop(&mut self) {
            for (original, held) in self.0.drain(..) {
                let _ = fs::remove_file(&original);
                let _ = fs::rename(held, original);
            }
        }
    }
    let mut guard = RestoreGuard(Vec::new());
    for disk_root in &env.disk_paths {
        let original = disk_root.join(RUSTFS_META_BUCKET);
        let held = disk_root.join("dst-held-meta-10949");
        fs::rename(&original, &held).expect("rename metadata dir");
        guard.0.push((original.clone(), held));
        fs::write(&original, b"sim transient boot fault").expect("block metadata traversal");
    }

    let restarted_clock = HealRuntime::dst(DstHealClock::new(clock.clone(), rng).for_node("mrf-restarted"));
    let manager = Arc::new(HealManager::new_for_dst(storage, None, None, restarted_clock));
    let (_incoming, receiver) = mpsc::channel(8);
    let (durable, durable_receiver) = mpsc::channel(8);
    let (lifecycle, lifecycle_receiver) = mpsc::channel(8);
    let stop = tokio_util::sync::CancellationToken::new();
    let consumer_stop = stop.clone();
    let consumer = tokio::spawn(async move {
        run_mrf_consumer_with_stop(manager, receiver, durable_receiver, lifecycle_receiver, Some(consumer_stop)).await;
    });

    let list_active = || async {
        let (response, rx) = tokio::sync::oneshot::channel();
        lifecycle
            .send(MrfLifecycleCommand::ListActive {
                after: None,
                limit: 16,
                response,
                _permit: crate::heal::mrf_queue::management::read_permit().expect("permit"),
            })
            .await
            .expect("send ListActive");
        rx.await.expect("receive ListActive")
    };

    assert!(matches!(
        list_active().await,
        Err(MrfLifecycleControlError::CheckpointUnreadable)
    ));

    // Advance virtual clock by 500ms while still blocked -> retry #1 fails and arms 1000ms backoff.
    clock.advance(Duration::from_millis(500));
    tokio::time::sleep(StdDuration::from_millis(50)).await;
    assert!(matches!(
        list_active().await,
        Err(MrfLifecycleControlError::CheckpointUnreadable)
    ));

    // Heal the disk fault and advance virtual clock across the 1000ms exponential backoff window.
    drop(guard);
    clock.advance(Duration::from_millis(1_000));
    let snapshot = tokio::time::timeout(StdDuration::from_secs(5), async {
        loop {
            if let Ok(snapshot) = list_active().await {
                break snapshot;
            }
            clock.advance(Duration::from_millis(500));
            tokio::time::sleep(StdDuration::from_millis(25)).await;
        }
    })
    .await
    .expect("DST virtual-time backoff retry recovers checkpoint readability");

    let recovered: BTreeSet<_> = snapshot.responsibilities.iter().map(|r| r.object.clone()).collect();
    assert_eq!(recovered, expected);

    // Verify new durable partial-write admission succeeds immediately on the recovered consumer.
    let mut fresh = intent(BUCKET, "dst-post-recovery", 0);
    fresh.kind = MrfKind::PartialWrite;
    fresh.version_id = None;
    let (response, ack) = tokio::sync::oneshot::channel();
    durable
        .send(MrfDurableSubmission {
            intent: fresh,
            source_bucket_incarnation_id: Some(incarnation),
            response,
        })
        .await
        .expect("submit post-recovery partial write");
    assert_eq!(ack.await.expect("post-recovery durable reply"), Ok(()));

    stop.cancel();
    tokio::time::timeout(StdDuration::from_secs(5), consumer)
        .await
        .expect("DST consumer stops")
        .expect("DST consumer joins");
}
