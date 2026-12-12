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
use std::sync::Mutex as StdMutex;

type Samples = StdArc<StdMutex<Vec<(String, f64)>>>;

#[derive(Default)]
struct FlushMetricsRecorder {
    scoped_bytes: StdArc<std::sync::atomic::AtomicU64>,
    samples: Samples,
}

struct RecordedHistogram {
    key: String,
    samples: Samples,
}

impl metrics::HistogramFn for RecordedHistogram {
    fn record(&self, value: f64) {
        self.samples
            .lock()
            .expect("flush metric samples")
            .push((self.key.clone(), value));
    }
}

fn key_with_labels(key: &metrics::Key) -> String {
    let mut out = key.name().to_string();
    for label in key.labels() {
        out.push('|');
        out.push_str(label.key());
        out.push('=');
        out.push_str(label.value());
    }
    out
}

impl metrics::Recorder for FlushMetricsRecorder {
    fn describe_counter(&self, _: metrics::KeyName, _: Option<metrics::Unit>, _: metrics::SharedString) {}
    fn describe_gauge(&self, _: metrics::KeyName, _: Option<metrics::Unit>, _: metrics::SharedString) {}
    fn describe_histogram(&self, _: metrics::KeyName, _: Option<metrics::Unit>, _: metrics::SharedString) {}

    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        if key_with_labels(key) == "rustfs_heal_mrf_journal_write_bytes_total|path=scoped" {
            return metrics::Counter::from_arc(self.scoped_bytes.clone());
        }
        metrics::Counter::noop()
    }

    fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        metrics::Gauge::noop()
    }

    fn register_histogram(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Histogram {
        metrics::Histogram::from_arc(StdArc::new(RecordedHistogram {
            key: key_with_labels(key),
            samples: self.samples.clone(),
        }))
    }
}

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

fn partial_intent(object: &str) -> MrfIntent {
    let mut item = intent("mrf-flush-metrics", object, 0);
    item.kind = MrfKind::PartialWrite;
    item.version_id = None;
    item
}

fn recorded(samples: &[(String, f64)], name: &str, label: &str) -> bool {
    samples.iter().any(|(key, _)| key.starts_with(name) && key.contains(label))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn flush_records_component_phase_and_duration_metrics() {
    let _env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("mrf_flush_metrics")
        .build()
        .await;
    let mut runtime = empty_runtime(8);
    runtime
        .admit_partial_write(partial_intent("metrics-object"), Some(Uuid::new_v4()))
        .expect("admit a durable responsibility");
    let recorder = FlushMetricsRecorder::default();
    let mut flush = Box::pin(runtime.flush());
    let persisted = futures::future::poll_fn(|cx| metrics::with_local_recorder(&recorder, || flush.as_mut().poll(cx))).await;
    assert!(persisted, "the fixture disk set must persist the checkpoint");
    let samples = recorder.samples.lock().expect("flush metric samples").clone();
    for (name, label) in [
        ("rustfs_heal_mrf_flush_seconds", "path=checkpoint"),
        ("rustfs_heal_mrf_flush_seconds", "result=persisted"),
        ("rustfs_heal_mrf_flush_phase_seconds", "phase=snapshot"),
        ("rustfs_heal_mrf_flush_phase_seconds", "phase=lifecycle"),
        ("rustfs_heal_mrf_flush_phase_seconds", "phase=checkpoint"),
        ("rustfs_heal_mrf_flush_phase_seconds", "phase=journal"),
        ("rustfs_heal_mrf_flush_component_bytes", "component=authoritative"),
        ("rustfs_heal_mrf_flush_component_bytes", "component=legacy"),
        ("rustfs_heal_mrf_flush_component_bytes", "component=lifecycle"),
    ] {
        assert!(recorded(&samples, name, label), "missing {name} with {label}: {samples:?}");
    }
    let authoritative = samples
        .iter()
        .find(|(key, _)| key.starts_with("rustfs_heal_mrf_flush_component_bytes") && key.contains("component=authoritative"))
        .map(|(_, value)| *value)
        .expect("authoritative component sample");
    let lifecycle = samples
        .iter()
        .find(|(key, _)| key.starts_with("rustfs_heal_mrf_flush_component_bytes") && key.contains("component=lifecycle"))
        .map(|(_, value)| *value)
        .expect("lifecycle component sample");
    assert!(authoritative > 0.0, "the admitted intent must contribute authoritative bytes");
    assert!(lifecycle > 0.0, "the active responsibility must contribute lifecycle bytes");
    assert!(
        samples.iter().all(|(_, value)| value.is_finite() && *value >= 0.0),
        "flushes must record finite, non-negative observations"
    );
}

#[tokio::test]
async fn journal_bytes_count_only_confirmed_writes_during_cooldown() {
    let root = tempfile::TempDir::new().expect("create test root");
    let disks = test_local_mrf_disks(&root, 4).await;
    update_straggler_cooldowns(&[], &disks[..1]);
    let data = bytes::Bytes::from_static(b"journal payload");
    let recorder = FlushMetricsRecorder::default();
    let mut write = Box::pin(write_journal_to_disks(&disks, MRF_SCOPED_JOURNAL_PATH, &data));
    let persisted = futures::future::poll_fn(|cx| metrics::with_local_recorder(&recorder, || write.as_mut().poll(cx))).await;
    assert!(persisted);
    assert_eq!(
        recorder.scoped_bytes.load(std::sync::atomic::Ordering::Relaxed),
        3 * u64::try_from(data.len()).expect("small test payload")
    );
    assert!(disks[0].read_all(RUSTFS_META_BUCKET, MRF_SCOPED_JOURNAL_PATH).await.is_err());
    for disk in &disks[1..] {
        assert_eq!(
            disk.read_all(RUSTFS_META_BUCKET, MRF_SCOPED_JOURNAL_PATH)
                .await
                .expect("persisted replica"),
            data
        );
    }
}
