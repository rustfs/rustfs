// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Bounded, local observations. Producers never wait for readers. No request,
//! log field, formatted message or user-supplied method is retained.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::{Layer, layer::Context};

const CAPACITY: usize = 512;

/// A locally sequenced observation. Sequences are unique within one process and stream.
#[derive(Clone, Copy, Debug)]
pub struct Observation<T> {
    pub sequence: u64,
    pub time: SystemTime,
    pub value: T,
}

/// The newest retained observations and the last known discontinuity.
#[derive(Debug)]
pub struct Snapshot<T> {
    pub entries: Vec<Observation<T>>,
    pub gap_through: Option<SystemTime>,
}

/// A fixed-capacity history for small copyable observations. Readers only hold
/// the lock while copying the bounded records, never during filtering or I/O.
pub struct History<T> {
    records: Mutex<VecDeque<Observation<T>>>,
    gap_ns: AtomicU64,
}

impl<T: Copy> History<T> {
    pub const fn new() -> Self {
        Self {
            records: Mutex::new(VecDeque::new()),
            gap_ns: AtomicU64::new(0),
        }
    }

    fn lost(&self, time: SystemTime) {
        let ns = time
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|d| u64::try_from(d.as_nanos()).ok());
        self.gap_ns.fetch_max(ns.unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    /// Try once. A concurrent reader or producer can cause a visible gap, not a backlog.
    pub fn record(&self, value: T) {
        let Ok(mut records) = self.records.try_lock() else {
            self.lost(SystemTime::now());
            return;
        };
        let Some(sequence) = records.back().map_or(0, |r| r.sequence).checked_add(1) else {
            self.lost(SystemTime::now());
            return;
        };
        if records.len() == CAPACITY
            && let Some(entry) = records.pop_front()
        {
            self.lost(entry.time);
        }
        records.push_back(Observation {
            sequence,
            time: SystemTime::now(),
            value,
        });
    }

    /// Copy a bounded snapshot without exposing a lock to the caller.
    pub fn snapshot(&self) -> Snapshot<T> {
        let records = self.records.lock().unwrap_or_else(PoisonError::into_inner);
        let entries = records.iter().copied().collect();
        let ns = self.gap_ns.load(Ordering::Relaxed);
        Snapshot {
            entries,
            gap_through: (ns != 0).then(|| UNIX_EPOCH + Duration::from_nanos(ns)),
        }
    }
}

impl<T: Copy> Default for History<T> {
    fn default() -> Self {
        Self::new()
    }
}

/// A safe event identifier, never the formatted body of a log line.
#[derive(Debug, Clone, Copy)]
pub struct LogRecord {
    pub severity: &'static str,
    pub message: &'static str,
}

/// A completed S3 request observed at response headers. Body outcomes are separate.
#[derive(Debug, Clone, Copy)]
pub struct ResponseRecord {
    pub method: &'static str,
    pub status: u16,
    pub latency_ms: u64,
}

static LOGS: History<LogRecord> = History::new();
static RESPONSES: History<ResponseRecord> = History::new();

pub fn log_snapshot() -> Snapshot<LogRecord> {
    LOGS.snapshot()
}

pub fn response_snapshot() -> Snapshot<ResponseRecord> {
    RESPONSES.snapshot()
}

pub const METHODS: [&str; 7] = ["GET", "HEAD", "DELETE", "PUT", "POST", "PATCH", "OPTIONS"];

/// Record only standard verbs. Unknown extension methods can carry arbitrary input.
pub fn record_response(method: &str, status: u16, latency_ms: u64) {
    if let Some(method) = METHODS.into_iter().find(|item| *item == method) {
        RESPONSES.record(ResponseRecord {
            method,
            status,
            latency_ms,
        });
    }
}

pub(crate) struct LogLayer;

#[derive(Default)]
struct EventName(Option<&'static str>);

impl Visit for EventName {
    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "event" {
            // Values may be dynamic, even on sites with static metadata.
            self.0 = [
                "http_request_completed",
                "http_request_failed",
                "http_request_inflight_slow",
                "request_rate_limited",
                "server_shutdown_state",
                "startup_runtime_readiness",
                "startup_peer_readmission",
                "notify_runtime_reconcile",
            ]
            .into_iter()
            .find(|event| *event == value);
        }
    }
}

impl<S: Subscriber> Layer<S> for LogLayer {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let meta = event.metadata();
        let Some(module) = meta
            .module_path()
            .filter(|p| *p == "rustfs" || p.starts_with("rustfs::") || p.starts_with("rustfs_"))
        else {
            return;
        };
        let mut name = EventName::default();
        if meta.fields().field("event").is_some() {
            event.record(&mut name);
        }
        LOGS.record(LogRecord {
            severity: meta.level().as_str(),
            // The compiler-supplied emitting module is the only fallback.
            message: name.0.unwrap_or(module),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_subscriber::prelude::*;

    #[test]
    fn observation_history_is_bounded_and_marks_evictions() {
        let history = History::new();
        for id in 0..=CAPACITY {
            history.record(id);
        }
        let read = history.snapshot();
        assert_eq!(read.entries.len(), CAPACITY);
        assert_eq!(read.entries[0].value, 1);
        assert_eq!(read.entries[0].sequence, 2);
        assert_eq!(read.entries[CAPACITY - 1].value, CAPACITY);
        assert!(read.gap_through.is_some());
    }

    #[test]
    fn busy_observation_history_drops_without_waiting_or_inventing_a_record() {
        let history = History::new();
        history.record(1);
        let guard = history.records.lock().expect("test owns the history");
        history.record(2);
        drop(guard);
        history.record(3);
        let read = history.snapshot();
        assert_eq!(read.entries.iter().map(|r| r.value).collect::<Vec<_>>(), [1, 3]);
        assert!(read.gap_through.is_some());
    }

    #[test]
    fn log_observations_keep_only_known_static_identifiers() {
        let subscriber = tracing_subscriber::registry().with(LogLayer);
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(event = "startup_runtime_readiness", "unretained message");
            tracing::warn!(event = "untrusted-identifier", "unretained message");
        });
        let records = log_snapshot().entries;
        assert!(
            records
                .iter()
                .any(|r| r.value.severity == "INFO" && r.value.message == "startup_runtime_readiness")
        );
        assert!(
            records
                .iter()
                .any(|r| r.value.severity == "WARN" && r.value.message == module_path!())
        );
        assert!(
            !records
                .iter()
                .any(|r| r.value.message.contains("unretained") || r.value.message.contains("untrusted"))
        );
    }

    #[test]
    fn response_observations_exclude_extension_methods() {
        record_response("UNTRUSTED", 409, 1234);
        record_response("HEAD", 206, 1234);
        let records = response_snapshot().entries;
        assert!(!records.iter().any(|r| r.value.method == "UNTRUSTED"));
        assert!(
            records
                .iter()
                .any(|r| r.value.method == "HEAD" && r.value.status == 206 && r.value.latency_ms == 1234)
        );
    }
}
