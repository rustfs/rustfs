// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Display-only scanner progress. These values never authorize quota admission,
//! cache reuse, or publication of a certified usage snapshot.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const BUCKET_SCAN_PROGRESS_VERSION: u16 = 1;
pub const BUCKET_SCAN_PROGRESS_MAX_BYTES: usize = 16 * 1024;
pub const BUCKET_SCAN_PROGRESS_OBJECT_NAME: &str = ".usage-progress.json";

/// The object lives on its contributing erasure set, alongside its bucket cache.
pub fn bucket_scan_progress_path(bucket: &str) -> String {
    format!("buckets/{bucket}/{BUCKET_SCAN_PROGRESS_OBJECT_NAME}")
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BucketScanStage {
    Enumerating,
    Scanning,
    AwaitingSources,
    Completed,
}

/// Display-only boundary for a sweep that can span several partial attempts.
#[derive(Clone, Copy, Debug)]
pub struct BucketScanWindow {
    pub epoch: u64,
    pub cycle: u64,
    /// The last successful completion, or zero for a known first sweep.
    pub resumed_after_ms: Option<u64>,
}

impl BucketScanWindow {
    pub fn contains(self, epoch: u64, cycle: u64, updated_at: u64) -> bool {
        epoch == self.epoch
            && (cycle == self.cycle || (cycle < self.cycle && self.resumed_after_ms.is_some_and(|after| updated_at > after)))
    }
}

/// One replaceable sample from a logical erasure set, never a per-disk delta.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct BucketScanProgressSource {
    pub version: u16,
    pub bucket: String,
    pub bucket_incarnation: String,
    pub pool_index: u64,
    pub set_index: u64,
    pub set_layout: [u8; 32],
    pub publication_epoch: u64,
    /// Shared durable movement scope. A writer's local admission epoch is not
    /// comparable to another node's counter, including after restart.
    #[serde(default)]
    pub movement_generation: Option<u64>,
    pub scanner_epoch: u64,
    pub scanner_cycle: u64,
    /// Unix milliseconds of the sample, preserved when an older sample is carried.
    pub updated_at: u64,
    pub stage: BucketScanStage,
    /// Accepted logical object usage; enumeration alone leaves both absent.
    pub objects: Option<u64>,
    pub size: Option<u64>,
    /// Why this sample has not completed its sweep, when the writer knows.
    /// Display-only; it never authorizes reuse or quota admission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocker: Option<String>,
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

/// Response-only progress, deliberately separate from a bucket's total usage.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct BucketScanProgress {
    pub stage: BucketScanStage,
    pub updated_at: u64,
    pub objects: Option<u64>,
    pub size: Option<u64>,
    pub sources_observed: u64,
    pub sources_total: u64,
    /// True while this sample is not an authoritative complete sweep.
    #[serde(default)]
    pub partial: bool,
    /// True only when every expected source completed and agrees.
    #[serde(default)]
    pub converged: bool,
    /// Oldest scanner generation among the contributing sources. A completed
    /// sample from an earlier generation does not complete a later scan cycle.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub scanner_epoch: u64,
    /// Oldest scanner cycle among the contributing sources.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub scanner_cycle: u64,
    /// Newest scanner cycle among active (`Scanning | Enumerating`) sources only,
    /// used to tell live work from completed sources and deferred prior-cycle checkpoints.
    #[serde(default, skip_serializing)]
    pub active_scanner_cycle_max: Option<u64>,
    /// The dominant incomplete stage, or `unknown` when no writer reported one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocker: Option<String>,
}

impl BucketScanProgressSource {
    /// Bind a sample to shared storage scope, independently of reader-local epochs.
    pub fn matches(&self, bucket: &str, incarnation: &str, source: (u64, u64), movement_generation: u64) -> bool {
        self.version == BUCKET_SCAN_PROGRESS_VERSION
            && self.bucket == bucket
            && !incarnation.is_empty()
            && incarnation != "00000000-0000-0000-0000-000000000000"
            && self.bucket_incarnation == incarnation
            && (self.pool_index, self.set_index) == source
            && self.movement_generation == Some(movement_generation)
            && self.updated_at > 0
            && self.objects.is_some() == self.size.is_some()
            && (self.stage != BucketScanStage::Completed || self.objects.is_some())
            && self.stage != BucketScanStage::AwaitingSources
    }
}

/// Fold each logical source exactly once. Retries replace samples; replicas do
/// not add to them. Missing sources remain explicit, including on first startup.
/// Overflow or conflicting copies of a source make the view unavailable.
/// Callers first bind each sample to the same current bucket and movement
/// scope with [`BucketScanProgressSource::matches`].
pub fn aggregate_bucket_scan_progress(
    sources: impl IntoIterator<Item = BucketScanProgressSource>,
    expected: &[(u64, u64)],
) -> Option<BucketScanProgress> {
    if expected.is_empty() || expected.windows(2).any(|pair| pair[0] >= pair[1]) {
        return None;
    }
    let mut selected = BTreeMap::new();
    for sample in sources {
        let key = (sample.pool_index, sample.set_index);
        if expected.binary_search(&key).is_err() {
            return None;
        }
        match selected.entry(key) {
            std::collections::btree_map::Entry::Vacant(vacant) => {
                vacant.insert(sample);
            }
            std::collections::btree_map::Entry::Occupied(occupied) => {
                if occupied.get() != &sample {
                    return None;
                }
            }
        }
    }
    let updated_at = selected.values().map(|sample| sample.updated_at).min()?;
    let mut objects = None;
    let mut size = None;
    for sample in selected.values() {
        match (sample.objects, sample.size) {
            (Some(count), Some(bytes)) => {
                objects = Some(objects.unwrap_or(0_u64).checked_add(count)?);
                size = Some(size.unwrap_or(0_u64).checked_add(bytes)?);
            }
            (None, None) => {}
            _ => return None,
        }
    }
    let complete = selected.len() == expected.len() && selected.values().all(|s| s.stage == BucketScanStage::Completed);
    let blockers = selected
        .values()
        .filter_map(|sample| sample.blocker.as_deref())
        .filter(|blocker| !blocker.is_empty())
        .collect::<std::collections::BTreeSet<_>>();
    let blocker = if complete {
        None
    } else {
        match blockers.len() {
            // Samples written before the blocker field existed remain readable.
            0 => Some("unknown".to_owned()),
            1 => blockers.first().map(|blocker| (*blocker).to_owned()),
            _ => Some("multiple".to_owned()),
        }
    };
    let (scanner_epoch, scanner_cycle) = selected
        .values()
        .map(|sample| (sample.scanner_epoch, sample.scanner_cycle))
        .min()?;
    let active_scanner_cycle_max = selected
        .values()
        .filter(|sample| matches!(sample.stage, BucketScanStage::Scanning | BucketScanStage::Enumerating))
        .map(|sample| sample.scanner_cycle)
        .max();
    Some(BucketScanProgress {
        stage: if complete {
            BucketScanStage::Completed
        } else if selected.len() < expected.len() {
            BucketScanStage::AwaitingSources
        } else if objects.is_some() {
            BucketScanStage::Scanning
        } else {
            BucketScanStage::Enumerating
        },
        updated_at,
        objects,
        size,
        sources_observed: u64::try_from(selected.len()).ok()?,
        sources_total: u64::try_from(expected.len()).ok()?,
        partial: !complete,
        converged: complete,
        scanner_epoch,
        scanner_cycle,
        active_scanner_cycle_max,
        blocker,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(set: u64) -> BucketScanProgressSource {
        BucketScanProgressSource {
            version: BUCKET_SCAN_PROGRESS_VERSION,
            bucket: "bucket".into(),
            bucket_incarnation: "identity".into(),
            pool_index: 0,
            set_index: set,
            set_layout: [1; 32],
            publication_epoch: 0,
            movement_generation: Some(0),
            scanner_epoch: 3,
            scanner_cycle: 4,
            updated_at: 1000,
            stage: BucketScanStage::Scanning,
            objects: Some(7),
            size: Some(77),
            blocker: None,
        }
    }

    #[test]
    fn repeated_source_samples_never_double_count() {
        let one = sample(0);
        let progress = aggregate_bucket_scan_progress([one.clone(), one], &[(0, 0), (0, 1)]).expect("partial progress");
        assert_eq!(progress.objects, Some(7));
        assert_eq!(progress.size, Some(77));
        assert_eq!(progress.stage, BucketScanStage::AwaitingSources);
        assert_eq!(progress.sources_observed, 1);
        assert_eq!(progress.active_scanner_cycle_max, Some(4));
    }

    #[test]
    fn partial_sources_await_missing_sources_while_recording_active_cycles() {
        let scanning = sample(0);
        let active = aggregate_bucket_scan_progress([scanning], &[(0, 0), (0, 1)]).expect("partial active");
        assert_eq!(active.stage, BucketScanStage::AwaitingSources);
        assert_eq!(active.sources_observed, 1);
        assert_eq!(active.active_scanner_cycle_max, Some(4));

        let mut enumerating = sample(0);
        enumerating.stage = BucketScanStage::Enumerating;
        enumerating.objects = None;
        enumerating.size = None;
        let enumerating = aggregate_bucket_scan_progress([enumerating], &[(0, 0), (0, 1)]).expect("partial enumerating");
        assert_eq!(enumerating.stage, BucketScanStage::AwaitingSources);
        assert_eq!(enumerating.active_scanner_cycle_max, Some(4));

        let mut completed = sample(0);
        completed.stage = BucketScanStage::Completed;
        let waiting = aggregate_bucket_scan_progress([completed], &[(0, 0), (0, 1)]).expect("completed source only");
        assert_eq!(waiting.stage, BucketScanStage::AwaitingSources);
        assert_eq!(waiting.active_scanner_cycle_max, None);
    }

    #[test]
    fn active_cycle_max_excludes_completed_sources() {
        let mut deferred = sample(0);
        deferred.scanner_cycle = 6;
        let mut completed = sample(1);
        completed.stage = BucketScanStage::Completed;
        completed.scanner_cycle = 7;
        let mixed = aggregate_bucket_scan_progress([deferred, completed], &[(0, 0), (0, 1)]).expect("mixed sources");
        assert_eq!(mixed.stage, BucketScanStage::Scanning);
        assert_eq!((mixed.scanner_epoch, mixed.scanner_cycle), (3, 6));
        assert_eq!(mixed.active_scanner_cycle_max, Some(6));
    }

    #[test]
    fn enumeration_does_not_invent_empty_usage() {
        let mut one = sample(0);
        one.stage = BucketScanStage::Enumerating;
        one.objects = None;
        one.size = None;
        let progress = aggregate_bucket_scan_progress([one], &[(0, 0)]).expect("enumeration progress");
        assert_eq!(progress.objects, None);
        assert_eq!(progress.size, None);
        assert_eq!(progress.stage, BucketScanStage::Enumerating);
    }

    #[test]
    fn completion_requires_every_source_and_keeps_oldest_timestamp() {
        let mut one = sample(0);
        one.stage = BucketScanStage::Completed;
        let mut two = sample(1);
        two.updated_at = 2000;
        let pending = aggregate_bucket_scan_progress([one.clone(), two.clone()], &[(0, 0), (0, 1)]).expect("pending");
        assert_eq!(pending.stage, BucketScanStage::Scanning);
        two.stage = BucketScanStage::Completed;
        let done = aggregate_bucket_scan_progress([one, two], &[(0, 0), (0, 1)]).expect("completed");
        assert_eq!((done.objects, done.size, done.updated_at), (Some(14), Some(154), 1000));
        assert_eq!(done.stage, BucketScanStage::Completed);
        assert_eq!((done.scanner_epoch, done.scanner_cycle), (3, 4));
    }

    #[test]
    fn scan_window_filters_prior_sets_before_counting_objects() {
        let mut old = sample(0);
        old.scanner_cycle = 3;
        old.stage = BucketScanStage::Completed;
        old.updated_at = 900;
        let current = sample(1);
        let window = BucketScanWindow {
            epoch: 3,
            cycle: 4,
            resumed_after_ms: Some(950),
        };
        let aggregate = |window: BucketScanWindow| {
            aggregate_bucket_scan_progress(
                [old.clone(), current.clone()]
                    .into_iter()
                    .filter(|s| window.contains(s.scanner_epoch, s.scanner_cycle, s.updated_at)),
                &[(0, 0), (0, 1)],
            )
            .expect("current set")
        };
        let active = aggregate(window);
        assert_eq!((active.stage, active.objects), (BucketScanStage::AwaitingSources, Some(7)));
        assert_eq!(active.active_scanner_cycle_max, Some(4));
        let resumed = aggregate(BucketScanWindow {
            resumed_after_ms: Some(800),
            ..window
        });
        assert_eq!((resumed.stage, resumed.objects), (BucketScanStage::Scanning, Some(14)));
        assert!(!window.contains(2, 4, 1100));
        assert!(!window.contains(3, 5, 1100));
    }

    #[test]
    fn aggregate_progress_keeps_the_oldest_contributing_generation() {
        let mut old = sample(0);
        old.scanner_cycle = 3;
        let current = sample(1);
        let mixed = aggregate_bucket_scan_progress([old, current], &[(0, 0), (0, 1)]).expect("mixed progress");
        assert_eq!((mixed.scanner_epoch, mixed.scanner_cycle), (3, 3));
        assert_eq!(mixed.active_scanner_cycle_max, Some(4));
        assert_eq!(mixed.stage, BucketScanStage::Scanning);
    }

    #[test]
    fn conflicting_replicas_overflow_and_foreign_sources_are_rejected() {
        let mut other = sample(0);
        other.objects = Some(8);
        assert!(aggregate_bucket_scan_progress([sample(0), other], &[(0, 0)]).is_none());
        assert!(aggregate_bucket_scan_progress([sample(1)], &[(0, 0)]).is_none());
        let mut huge = sample(1);
        huge.size = Some(u64::MAX);
        assert!(aggregate_bucket_scan_progress([sample(0), huge], &[(0, 0), (0, 1)]).is_none());
    }

    #[test]
    fn partial_progress_reports_blocker_and_completion_converges() {
        let mut scanning = sample(0);
        scanning.blocker = Some("object_budget".into());
        let partial = aggregate_bucket_scan_progress([scanning], &[(0, 0)]).expect("partial progress");
        assert!(partial.partial);
        assert!(!partial.converged);
        assert_eq!(partial.blocker.as_deref(), Some("object_budget"));

        let mut one = sample(0);
        one.stage = BucketScanStage::Completed;
        one.blocker = None;
        let mut two = sample(1);
        two.stage = BucketScanStage::Completed;
        two.blocker = None;
        let done = aggregate_bucket_scan_progress([one, two], &[(0, 0), (0, 1)]).expect("completed progress");
        assert!(!done.partial);
        assert!(done.converged);
        assert_eq!(done.blocker, None);
    }

    #[test]
    fn aggregate_progress_defaults_new_state_for_old_readers() {
        let decoded: BucketScanProgress = serde_json::from_value(serde_json::json!({
            "stage": "scanning",
            "updated_at": 1000,
            "objects": 7,
            "size": 77,
            "sources_observed": 1,
            "sources_total": 2
        }))
        .expect("legacy aggregate progress");
        assert!(!decoded.partial);
        assert!(!decoded.converged);
        assert_eq!(decoded.blocker, None);
        assert_eq!((decoded.scanner_epoch, decoded.scanner_cycle), (0, 0));
        assert_eq!(decoded.active_scanner_cycle_max, None);
    }

    #[test]
    fn progress_cannot_cross_bucket_incarnation_or_movement_generation() {
        let one = sample(0);
        assert!(one.matches("bucket", "identity", (0, 0), 0));
        assert!(!one.matches("bucket", "recreated", (0, 0), 0));
        assert!(!one.matches("bucket", "identity", (0, 1), 0));
        assert!(!one.matches("bucket", "identity", (0, 0), 1));
    }

    #[test]
    fn progress_reader_local_epoch_does_not_hide_shared_sample() {
        let mut one = sample(0);
        one.publication_epoch = 7;
        assert!(one.matches("bucket", "identity", (0, 0), 0));
        one.movement_generation = None;
        assert!(!one.matches("bucket", "identity", (0, 0), 0), "missing shared scope stays unknown");
    }
}
