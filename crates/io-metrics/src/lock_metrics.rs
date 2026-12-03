// Copyright 2024 RustFS Team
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

//! Lock optimization metrics recording functions.

use std::time::Duration;

/// Record lock optimization enabled.
#[inline(always)]
pub fn record_lock_optimization_enabled(enabled: bool) {
    use metrics::gauge;
    gauge!("rustfs_lock_optimization_enabled").set(if enabled { 1.0 } else { 0.0 });
}

/// Record spin attempt.
#[inline(always)]
pub fn record_spin_attempt(success: bool) {
    use metrics::counter;
    if success {
        counter!("rustfs_lock_spin_successes").increment(1);
    } else {
        counter!("rustfs_lock_spin_failures").increment(1);
    }
}

/// Record adaptive spin count change.
#[inline(always)]
pub fn record_spin_count_change(new_count: usize) {
    use metrics::gauge;
    gauge!("rustfs_lock_spin_count").set(new_count as f64);
}

/// Record lock hold time.
#[inline(always)]
pub fn record_lock_hold_time(hold_time: Duration) {
    use metrics::histogram;
    histogram!("rustfs_lock_hold_time_secs").record(hold_time.as_secs_f64());
}

/// Record early release.
#[inline(always)]
pub fn record_early_release() {
    use metrics::counter;
    counter!("rustfs_lock_early_releases").increment(1);
}

/// Record contention event.
#[inline(always)]
pub fn record_contention_event() {
    use metrics::counter;
    counter!("rustfs_lock_contentions").increment(1);
}

/// Record a failed object namespace lock acquisition with bounded labels.
#[inline(always)]
pub fn record_object_lock_acquire_failure(
    op: &'static str,
    mode: &'static str,
    resource_class: &'static str,
    reason: &'static str,
) {
    use metrics::counter;
    counter!(
        "rustfs_object_lock_acquire_failures_total",
        "op" => op,
        "mode" => mode,
        "resource_class" => resource_class,
        "reason" => reason
    )
    .increment(1);
}

/// Record a remote lock RPC that exceeded its caller's deadline.
#[inline(always)]
pub fn record_remote_lock_rpc_timeout(peer: &str, op: &'static str) {
    use metrics::counter;
    counter!("rustfs_remote_lock_rpc_timeouts_total", "peer" => peer.to_string(), "op" => op).increment(1);
}

/// Record a lock acquisition rejected by the per-peer request breaker or
/// in-flight admission limit.
#[inline(always)]
pub fn record_remote_lock_request_suppressed(peer: &str, op: &'static str, reason: &'static str) {
    use metrics::counter;
    counter!("rustfs_remote_lock_request_suppressed_total", "peer" => peer.to_string(), "op" => op, "reason" => reason)
        .increment(1);
}

/// Record the cached lock channel to `peer` being evicted after an RPC failure.
#[inline(always)]
pub fn record_remote_lock_channel_eviction(peer: &str, trigger: &'static str) {
    use metrics::counter;
    counter!("rustfs_remote_lock_channel_evictions_total", "peer" => peer.to_string(), "trigger" => trigger).increment(1);
}

/// Record an RPC failure that did not evict the cached lock channel to `peer`
/// because the peer recently served a request or was re-dialed too recently.
#[inline(always)]
pub fn record_remote_lock_channel_eviction_suppressed(peer: &str, verdict: &'static str) {
    use metrics::counter;
    counter!("rustfs_remote_lock_channel_evictions_suppressed_total", "peer" => peer.to_string(), "verdict" => verdict)
        .increment(1);
}

/// Record a timed-out lock RPC that was left running (`detached`) or cancelled
/// because the per-peer detached budget was exhausted (`aborted`).
#[inline(always)]
pub fn record_remote_lock_rpc_detached(op: &'static str, outcome: &'static str) {
    use metrics::counter;
    counter!("rustfs_remote_lock_rpc_detached_total", "op" => op, "outcome" => outcome).increment(1);
}

/// Record how a detached lock RPC eventually ended.
#[inline(always)]
pub fn record_remote_lock_rpc_late_completion(op: &'static str, outcome: &'static str) {
    use metrics::counter;
    counter!("rustfs_remote_lock_rpc_late_completions_total", "op" => op, "outcome" => outcome).increment(1);
}

/// Record the release of a lock that was granted after its caller timed out.
#[inline(always)]
pub fn record_remote_lock_late_release(outcome: &'static str) {
    use metrics::counter;
    counter!("rustfs_remote_lock_late_releases_total", "outcome" => outcome).increment(1);
}

/// Record object namespace lock diagnostics being enabled.
#[inline(always)]
pub fn record_object_lock_diag_enabled(enabled: bool) {
    use metrics::gauge;
    gauge!("rustfs_object_lock_diag_enabled").set(if enabled { 1.0 } else { 0.0 });
}

/// Record object namespace lock acquire duration.
#[inline(always)]
pub fn record_object_lock_diag_acquire_duration(op: &'static str, mode: &'static str, duration: Duration) {
    use metrics::histogram;
    histogram!(
        "rustfs_object_lock_diag_acquire_duration_seconds",
        "op" => op,
        "mode" => mode
    )
    .record(duration.as_secs_f64());
}

/// Record object namespace lock hold duration.
#[inline(always)]
pub fn record_object_lock_diag_hold_duration(op: &'static str, mode: &'static str, duration: Duration) {
    use metrics::histogram;
    histogram!(
        "rustfs_object_lock_diag_hold_duration_seconds",
        "op" => op,
        "mode" => mode
    )
    .record(duration.as_secs_f64());
}

/// Record an object namespace lock slow-acquire event.
#[inline(always)]
pub fn record_object_lock_diag_slow_acquire(op: &'static str, mode: &'static str) {
    use metrics::counter;
    counter!(
        "rustfs_object_lock_diag_slow_acquire_total",
        "op" => op,
        "mode" => mode
    )
    .increment(1);
}

/// Record an object namespace lock slow-hold event.
#[inline(always)]
pub fn record_object_lock_diag_slow_hold(op: &'static str, mode: &'static str) {
    use metrics::counter;
    counter!(
        "rustfs_object_lock_diag_slow_hold_total",
        "op" => op,
        "mode" => mode
    )
    .increment(1);
}

#[inline(always)]
const fn contended_label(contended: bool) -> &'static str {
    if contended { "true" } else { "false" }
}

/// Record object commit lock wait time (`提交锁等待时间`) and its local initiator-queue subset,
/// partitioned strictly by bounded `op` and `contended="true"|"false"` labels (retaining
/// `contended="false"` ordinary non-hot objects as control).
#[inline(always)]
pub fn record_commit_lock_wait(op: &'static str, contended: bool, wait: Duration, local_queue_wait: Duration) {
    use metrics::histogram;
    let contended = contended_label(contended);
    histogram!(
        "rustfs_commit_lock_wait_seconds",
        "op" => op,
        "contended" => contended
    )
    .record(wait.as_secs_f64());
    histogram!(
        "rustfs_commit_lock_local_queue_wait_seconds",
        "op" => op,
        "contended" => contended
    )
    .record(local_queue_wait.as_secs_f64());
}

/// Record object commit lock hold duration (`持锁时间`) from grant to guard release.
#[inline(always)]
pub fn record_commit_lock_hold(op: &'static str, contended: bool, hold: Duration) {
    use metrics::histogram;
    histogram!(
        "rustfs_commit_lock_hold_seconds",
        "op" => op,
        "contended" => contended_label(contended)
    )
    .record(hold.as_secs_f64());
}

/// Record under-lock rename duration (`持锁 rename 时间`) for PUT commits.
#[inline(always)]
pub fn record_commit_lock_held_rename(contended: bool, duration: Duration) {
    use metrics::histogram;
    histogram!(
        "rustfs_commit_lock_held_rename_seconds",
        "contended" => contended_label(contended)
    )
    .record(duration.as_secs_f64());
}

/// Record actual voting RPCs dispatched per successful commit (`每次成功提交实际发出的投票 RPC 次数`),
/// preserving `contended="false"` ordinary non-hot objects as control.
#[inline(always)]
pub fn record_commit_vote_rpcs(op: &'static str, contended: bool, vote_rpcs: u64) {
    use metrics::{counter, histogram};
    let contended = contended_label(contended);
    histogram!(
        "rustfs_commit_vote_rpcs_per_commit",
        "op" => op,
        "contended" => contended
    )
    .record(vote_rpcs as f64);
    counter!(
        "rustfs_commit_vote_rpcs_dispatched_total",
        "op" => op,
        "contended" => contended
    )
    .increment(vote_rpcs);
    counter!(
        "rustfs_commits_succeeded_total",
        "op" => op,
        "contended" => contended
    )
    .increment(1);
}

/// Record a write rejected because the bounded per-object local commit queue reached capacity.
#[inline(always)]
pub fn record_commit_lock_local_queue_rejected(op: &'static str) {
    use metrics::counter;
    counter!("rustfs_commit_lock_local_queue_rejected_total", "op" => op).increment(1);
}

/// Record a write waiter cancelled while waiting in the per-object local commit queue.
#[inline(always)]
pub fn record_commit_lock_local_queue_canceled(op: &'static str) {
    use metrics::counter;
    counter!("rustfs_commit_lock_local_queue_canceled_total", "op" => op).increment(1);
}

/// Lock statistics summary.
#[derive(Debug, Clone, Default)]
pub struct LockMetricsSummary {
    /// Total acquisitions.
    pub acquisitions: u64,
    /// Total releases.
    pub releases: u64,
    /// Spin successes.
    pub spin_successes: u64,
    /// Spin failures.
    pub spin_failures: u64,
    /// Early releases.
    pub early_releases: u64,
    /// Contentions.
    pub contentions: u64,
}

impl LockMetricsSummary {
    /// Create new summary.
    pub fn new() -> Self {
        Self::default()
    }

    /// Get spin success rate.
    pub fn spin_success_rate(&self) -> f64 {
        let total = self.spin_successes + self.spin_failures;
        if total == 0 {
            0.0
        } else {
            self.spin_successes as f64 / total as f64
        }
    }

    /// Get contention rate.
    pub fn contention_rate(&self) -> f64 {
        if self.acquisitions == 0 {
            0.0
        } else {
            self.contentions as f64 / self.acquisitions as f64
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Replaces the per-helper smoke tests that called the record_* helpers
    /// and asserted nothing: the calls (same literals) now run against a local
    /// DebuggingRecorder and every metric name the helpers own must actually
    /// be emitted (rustfs/backlog#1836 PR3).
    #[test]
    fn record_helpers_emit_their_metrics() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            record_lock_optimization_enabled(true);
            record_lock_optimization_enabled(false);
            record_spin_attempt(true);
            record_spin_attempt(false);
            record_spin_count_change(100);
            record_spin_count_change(200);
            record_lock_hold_time(Duration::from_millis(10));
            record_lock_hold_time(Duration::from_millis(100));
            record_early_release();
            record_contention_event();
            record_remote_lock_rpc_timeout("http://peer:9000", "lock");
            record_remote_lock_request_suppressed("http://peer:9000", "lock", "breaker_open");
            record_remote_lock_channel_eviction("http://peer:9000", "timeout");
            record_remote_lock_channel_eviction_suppressed("http://peer:9000", "peer_recently_served");
            record_remote_lock_rpc_detached("lock", "detached");
            record_remote_lock_rpc_late_completion("lock", "success");
            record_remote_lock_late_release("released");
            record_object_lock_acquire_failure("put_object_commit", "write", "system_metadata", "timeout");
            record_commit_lock_wait("put_object_commit", false, Duration::from_millis(1), Duration::ZERO);
            record_commit_lock_wait("put_object_commit", true, Duration::from_millis(15), Duration::from_millis(8));
            record_commit_lock_hold("put_object_commit", false, Duration::from_millis(3));
            record_commit_lock_held_rename(true, Duration::from_millis(2));
            record_commit_vote_rpcs("put_object_commit", false, 4);
            record_commit_vote_rpcs("put_object_commit", true, 5);
            record_commit_lock_local_queue_rejected("put_object_commit");
            record_commit_lock_local_queue_canceled("put_object_commit");
        });

        let emitted: std::collections::HashSet<String> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .map(|(composite, _, _, _)| composite.key().name().to_string())
            .collect();
        for expected in [
            "rustfs_lock_optimization_enabled",
            "rustfs_lock_spin_successes",
            "rustfs_lock_spin_failures",
            "rustfs_lock_spin_count",
            "rustfs_lock_hold_time_secs",
            "rustfs_lock_early_releases",
            "rustfs_lock_contentions",
            "rustfs_remote_lock_rpc_timeouts_total",
            "rustfs_remote_lock_request_suppressed_total",
            "rustfs_remote_lock_channel_evictions_total",
            "rustfs_remote_lock_channel_evictions_suppressed_total",
            "rustfs_remote_lock_rpc_detached_total",
            "rustfs_remote_lock_rpc_late_completions_total",
            "rustfs_remote_lock_late_releases_total",
            "rustfs_object_lock_acquire_failures_total",
            "rustfs_commit_lock_wait_seconds",
            "rustfs_commit_lock_local_queue_wait_seconds",
            "rustfs_commit_lock_hold_seconds",
            "rustfs_commit_lock_held_rename_seconds",
            "rustfs_commit_vote_rpcs_per_commit",
            "rustfs_commit_vote_rpcs_dispatched_total",
            "rustfs_commits_succeeded_total",
            "rustfs_commit_lock_local_queue_rejected_total",
            "rustfs_commit_lock_local_queue_canceled_total",
        ] {
            assert!(emitted.contains(expected), "{expected} must be emitted by its record helper");
        }
    }

    #[test]
    fn object_lock_acquire_failure_metric_is_recorded_without_resource_labels() {
        let recorder = SeenMetricsRecorder::default();
        metrics::with_local_recorder(&recorder, || {
            record_object_lock_acquire_failure("put_object_commit", "write", "system_metadata", "timeout");
        });

        let keys = recorder.counters.lock().expect("counter keys should be lockable");
        let key = keys
            .iter()
            .find(|key| key.name() == "rustfs_object_lock_acquire_failures_total")
            .expect("object lock failure counter should be emitted");
        let labels = key.labels().map(|label| (label.key(), label.value())).collect::<Vec<_>>();
        assert_eq!(
            labels,
            [
                ("op", "put_object_commit"),
                ("mode", "write"),
                ("resource_class", "system_metadata"),
                ("reason", "timeout"),
            ]
        );
    }
    use metrics::{Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata, SharedString, Unit};
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct SeenMetricsRecorder {
        counters: Arc<Mutex<Vec<Key>>>,
        gauges: Arc<Mutex<Vec<Key>>>,
        histograms: Arc<Mutex<Vec<Key>>>,
    }

    impl SeenMetricsRecorder {
        fn saw_counter_named(&self, name: &str) -> bool {
            self.counters
                .lock()
                .expect("counter key collection should be lockable")
                .iter()
                .any(|key| key.name() == name)
        }

        fn saw_gauge_named(&self, name: &str) -> bool {
            self.gauges
                .lock()
                .expect("gauge key collection should be lockable")
                .iter()
                .any(|key| key.name() == name)
        }

        fn saw_histogram_named(&self, name: &str) -> bool {
            self.histograms
                .lock()
                .expect("histogram key collection should be lockable")
                .iter()
                .any(|key| key.name() == name)
        }
    }

    impl metrics::Recorder for SeenMetricsRecorder {
        fn describe_counter(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

        fn describe_gauge(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

        fn describe_histogram(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

        fn register_counter(&self, key: &Key, _metadata: &Metadata<'_>) -> Counter {
            self.counters
                .lock()
                .expect("counter key collection should be lockable")
                .push(key.clone());
            Counter::from_arc(Arc::new(NoopCounter))
        }

        fn register_gauge(&self, key: &Key, _metadata: &Metadata<'_>) -> Gauge {
            self.gauges
                .lock()
                .expect("gauge key collection should be lockable")
                .push(key.clone());
            Gauge::from_arc(Arc::new(NoopGauge))
        }

        fn register_histogram(&self, key: &Key, _metadata: &Metadata<'_>) -> Histogram {
            self.histograms
                .lock()
                .expect("histogram key collection should be lockable")
                .push(key.clone());
            Histogram::from_arc(Arc::new(NoopHistogram))
        }
    }

    struct NoopCounter;

    impl CounterFn for NoopCounter {
        fn increment(&self, _value: u64) {}

        fn absolute(&self, _value: u64) {}
    }

    struct NoopGauge;

    impl GaugeFn for NoopGauge {
        fn increment(&self, _value: f64) {}

        fn decrement(&self, _value: f64) {}

        fn set(&self, _value: f64) {}
    }

    struct NoopHistogram;

    impl HistogramFn for NoopHistogram {
        fn record(&self, _value: f64) {}
    }

    #[test]
    fn test_record_object_lock_diag_enabled() {
        let recorder = SeenMetricsRecorder::default();
        metrics::with_local_recorder(&recorder, || {
            record_object_lock_diag_enabled(true);
            record_object_lock_diag_enabled(false);
        });
        assert!(
            recorder.saw_gauge_named("rustfs_object_lock_diag_enabled"),
            "expected object lock diagnostics enabled gauge to be emitted"
        );
    }

    #[test]
    fn test_record_object_lock_diag_acquire_duration() {
        let recorder = SeenMetricsRecorder::default();
        metrics::with_local_recorder(&recorder, || {
            record_object_lock_diag_acquire_duration("get_object", "read", Duration::from_millis(10));
        });
        assert!(
            recorder.saw_histogram_named("rustfs_object_lock_diag_acquire_duration_seconds"),
            "expected object lock diagnostics acquire histogram to be emitted"
        );
    }

    #[test]
    fn test_record_object_lock_diag_hold_duration() {
        let recorder = SeenMetricsRecorder::default();
        metrics::with_local_recorder(&recorder, || {
            record_object_lock_diag_hold_duration("put_object_commit", "write", Duration::from_millis(20));
        });
        assert!(
            recorder.saw_histogram_named("rustfs_object_lock_diag_hold_duration_seconds"),
            "expected object lock diagnostics hold histogram to be emitted"
        );
    }

    #[test]
    fn test_record_object_lock_diag_slow_events() {
        let recorder = SeenMetricsRecorder::default();
        metrics::with_local_recorder(&recorder, || {
            record_object_lock_diag_slow_acquire("get_object_info", "read");
            record_object_lock_diag_slow_hold("complete_multipart_upload_commit", "write");
        });
        assert!(
            recorder.saw_counter_named("rustfs_object_lock_diag_slow_acquire_total"),
            "expected object lock diagnostics slow-acquire counter to be emitted"
        );
        assert!(
            recorder.saw_counter_named("rustfs_object_lock_diag_slow_hold_total"),
            "expected object lock diagnostics slow-hold counter to be emitted"
        );
    }

    #[test]
    fn test_lock_metrics_summary() {
        let mut summary = LockMetricsSummary::new();
        summary.acquisitions = 100;
        summary.spin_successes = 80;
        summary.spin_failures = 20;
        summary.contentions = 10;

        assert!((summary.spin_success_rate() - 0.8).abs() < 0.01);
        assert!((summary.contention_rate() - 0.1).abs() < 0.01);
    }
}
