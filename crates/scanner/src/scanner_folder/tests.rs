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

use crate::SCANNER_SLEEPER;

use super::*;

pub(super) mod erasure_probe;
mod mrf_ownership;
mod pacing;
use crate::data_usage_define::DATA_USAGE_CACHE_NAME;
use crate::storage_api::VersionPurgeStatusType;
use crate::storage_api::scan::{BucketOperations as _, MakeBucketOptions, ObjectIO as _};
use crate::{
    DiskOption, Endpoint, STORAGE_FORMAT_FILE, ScannerObjectOptions, ScannerPutObjReader, TierStats, new_disk, storageclass,
};
use rustfs_filemeta::{FileInfo, FileMeta, MetadataResolutionParams};
use serial_test::serial;
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::{PermissionsExt, symlink};
use std::sync::Mutex;

pub(super) mod checkpoint_fixture;
pub(super) mod enumeration_restart;
pub(super) mod fair_prefix_quantum;
mod incremental_enumeration;
mod listing_completion;
mod metadata_visits;
mod node_admission;
#[cfg(feature = "diagnostic-prefix-attribution")]
mod prefix_attribution_tests;
mod usage_updates;

/// Reset the process-global alert cooldown map; test-only.
fn reset_alert_cooldowns() {
    *SCANNER_ALERT_EMISSION_COOLDOWN
        .lock()
        .unwrap_or_else(|poison| poison.into_inner()) = Some(ScannerAlertCooldownMap::new());
}

/// The emitted event-name strings must be exactly what `EventName`
/// serializes, or a bucket notification subscribed to the documented name
/// would silently never match (rustfs/backlog#1868).
#[test]
fn scanner_alert_wire_names_match_canonical_event_names() {
    use rustfs_s3_types::EventName;
    assert_eq!(EVENT_SCANNER_MANY_VERSIONS, EventName::ScannerManyVersions.to_string());
    assert_eq!(EVENT_SCANNER_LARGE_VERSIONS, EventName::ScannerLargeVersions.to_string());
    assert_eq!(EVENT_SCANNER_BIG_PREFIX, EventName::ScannerBigPrefix.to_string());
}

/// Single-flight decision for the corrupt-metadata branch (backlog#1894
/// axis A): an accepted MRF intent must drop the immediate heal request
/// (the consumer files one; the manager would double-book) while a
/// rejected one must keep it — in both cases a ledger entry remains, so
/// the backstop survives regardless of delivery.
#[test]
fn corrupt_metadata_recording_maps_delivery_to_backstop() {
    assert_eq!(
        corrupt_metadata_recording(rustfs_common::mrf_channel::MrfIngressResult::Enqueued),
        CorruptMetadataRecording::LedgerOnly
    );
    assert_eq!(
        corrupt_metadata_recording(rustfs_common::mrf_channel::MrfIngressResult::Coalesced),
        CorruptMetadataRecording::LedgerOnly
    );
    assert_eq!(
        corrupt_metadata_recording(rustfs_common::mrf_channel::MrfIngressResult::Dropped(
            rustfs_common::mrf_channel::MrfDropReason::Full
        )),
        CorruptMetadataRecording::ImmediateAndLedger
    );
}

fn cooldown_map_len() -> usize {
    SCANNER_ALERT_EMISSION_COOLDOWN
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .as_ref()
        .map(|map| map.len())
        .unwrap_or(0)
}

/// Backdate every recorded cooldown so the next check fires again.
fn expire_all_alert_cooldowns(cooldown: Duration) {
    let now = Instant::now();
    let mut guard = SCANNER_ALERT_EMISSION_COOLDOWN
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    if let Some(map) = guard.as_mut() {
        for fired_at in map.values_mut() {
            if let Some(expired) = now.checked_sub(cooldown + Duration::from_secs(1)) {
                *fired_at = expired;
            }
        }
    }
}

/// The emission gate is the only thing standing between an over-threshold
/// object and one S3 event per scan cycle, so its edge semantics get
/// pinned directly. All scenarios share one #[test] because the cooldown
/// map is process-global and parallel tests would read each other's
/// firings.
#[test]
fn scanner_alert_emission_is_edge_held_per_key_and_bounded() {
    reset_alert_cooldowns();
    let cooldown = Duration::from_secs(3600);

    // First firing allows, an immediate re-check is held.
    assert!(scanner_alert_emission_allows(ScannerAlertKind::ManyVersions, "bkt", "obj", cooldown));
    assert!(!scanner_alert_emission_allows(ScannerAlertKind::ManyVersions, "bkt", "obj", cooldown));

    // Different kind, object, and bucket are independent keys.
    assert!(scanner_alert_emission_allows(ScannerAlertKind::LargeVersions, "bkt", "obj", cooldown));
    assert!(scanner_alert_emission_allows(ScannerAlertKind::ManyVersions, "bkt", "other", cooldown));
    assert!(scanner_alert_emission_allows(ScannerAlertKind::ManyVersions, "other", "obj", cooldown));
    assert_eq!(cooldown_map_len(), 4);

    // After the cooldown elapses the same key fires again.
    expire_all_alert_cooldowns(cooldown);
    assert!(scanner_alert_emission_allows(ScannerAlertKind::ManyVersions, "bkt", "obj", cooldown));

    // A zero cooldown degenerates to always-emit (operators may want that).
    assert!(scanner_alert_emission_allows(ScannerAlertKind::BigPrefix, "bkt", "dir", Duration::ZERO));
    assert!(scanner_alert_emission_allows(ScannerAlertKind::BigPrefix, "bkt", "dir", Duration::ZERO));

    // Hard bound: overflow the cap with zero-cooldown keys and confirm the
    // map clears rather than growing past it.
    reset_alert_cooldowns();
    for index in 0..=(MAX_SCANNER_ALERT_COOLDOWN_KEYS + 8) {
        let _ = scanner_alert_emission_allows(ScannerAlertKind::BigPrefix, "bkt", &format!("dir-{index}"), Duration::ZERO);
    }
    assert!(
        cooldown_map_len() <= MAX_SCANNER_ALERT_COOLDOWN_KEYS,
        "cooldown map must stay bounded, got {}",
        cooldown_map_len()
    );
}

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use temp_env::{with_var, with_var_unset};
use tracing_subscriber::fmt::MakeWriter;
use uuid::Uuid;

#[derive(Clone, Default)]
struct CapturedLogs {
    buffer: Arc<Mutex<Vec<u8>>>,
}

struct CapturedLogWriter {
    buffer: Arc<Mutex<Vec<u8>>>,
}

impl CapturedLogs {
    fn capture<F: std::future::Future>(&self, level: tracing::Level, future: F) -> impl std::future::Future<Output = F::Output> {
        use tracing::instrument::WithSubscriber as _;

        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_max_level(level)
            .with_writer(self.clone())
            .with_ansi(false)
            .without_time()
            .finish();
        // Re-enter the dispatcher on every poll instead of leaving a
        // thread-local default installed while this future is suspended.
        let captured = future.with_subscriber(subscriber);
        // Match ecstore's test_tracing guard: with a single dispatcher,
        // first registration on an unsubscribed sibling can cache Never.
        // Construct both dispatchers before polling and retain the inert one.
        let interest_guard = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        async move {
            let _interest_guard = interest_guard;
            captured.await
        }
    }

    fn contents(&self) -> String {
        let buffer = self
            .buffer
            .lock()
            .expect("captured logs mutex should not be poisoned")
            .clone();
        String::from_utf8(buffer).expect("captured logs should be valid UTF-8")
    }
}

impl Write for CapturedLogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.buffer
            .lock()
            .expect("captured logs mutex should not be poisoned")
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for CapturedLogs {
    type Writer = CapturedLogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        CapturedLogWriter {
            buffer: Arc::clone(&self.buffer),
        }
    }
}

#[test]
fn scanner_size_summary_application_saturates_usage_counters() {
    let target = "arn:minio:replication::target".to_string();
    let mut entry = DataUsageEntry {
        size: usize::MAX,
        versions: usize::MAX,
        delete_markers: usize::MAX,
        replication_stats: Some(Default::default()),
        ..Default::default()
    };
    let replication_stats = entry
        .replication_stats
        .as_mut()
        .expect("replication statistics should be initialized");
    replication_stats.replica_size = u64::MAX;
    replication_stats.replica_count = u64::MAX;
    let target_stats = replication_stats.targets.entry(target.clone()).or_default();
    target_stats.pending_size = u64::MAX;
    target_stats.failed_size = u64::MAX;
    target_stats.replicated_size = u64::MAX;
    target_stats.replicated_count = u64::MAX;
    target_stats.failed_count = u64::MAX;
    target_stats.pending_count = u64::MAX;

    let mut summary = SizeSummary {
        total_size: 1,
        versions: 1,
        delete_markers: 1,
        replica_size: 1,
        replica_count: 1,
        ..Default::default()
    };
    summary.repl_target_stats.insert(
        target.clone(),
        ReplTargetSizeSummary {
            replicated_size: 1,
            replicated_count: 1,
            pending_size: 1,
            failed_size: 1,
            pending_count: 1,
            failed_count: 1,
        },
    );

    apply_scanner_size_summary(&mut entry, &summary);

    assert_eq!(entry.size, usize::MAX);
    assert_eq!(entry.versions, usize::MAX);
    assert_eq!(entry.delete_markers, usize::MAX);
    assert_eq!(entry.obj_sizes.to_map()["LESS_THAN_1024_B"], 1);
    assert_eq!(entry.obj_versions.to_map()["SINGLE_VERSION"], 1);

    let replication_stats = entry
        .replication_stats
        .as_ref()
        .expect("replication statistics should remain present");
    assert_eq!(replication_stats.replica_size, u64::MAX);
    assert_eq!(replication_stats.replica_count, u64::MAX);
    let target_stats = replication_stats
        .targets
        .get(&target)
        .expect("replication target statistics should remain present");
    assert_eq!(target_stats.pending_size, u64::MAX);
    assert_eq!(target_stats.failed_size, u64::MAX);
    assert_eq!(target_stats.replicated_size, u64::MAX);
    assert_eq!(target_stats.replicated_count, u64::MAX);
    assert_eq!(target_stats.failed_count, u64::MAX);
    assert_eq!(target_stats.pending_count, u64::MAX);
}

#[test]
fn scanner_size_summary_application_accumulates_tier_stats() {
    let mut entry = DataUsageEntry::default();
    let mut summary = SizeSummary::default();
    summary.tier_stats.insert(
        "WARM".to_string(),
        TierStats {
            total_size: 100,
            num_versions: 2,
            num_objects: 1,
        },
    );
    // Scanners seed a zeroed entry for every configured tier; those must not
    // reach the cache as empty keys.
    summary
        .tier_stats
        .insert(storageclass::STANDARD.to_string(), TierStats::default());

    apply_scanner_size_summary(&mut entry, &summary);
    apply_scanner_size_summary(&mut entry, &summary);

    let tiers = entry.all_tier_stats.as_ref().expect("tier stats should be recorded");
    assert_eq!(
        tiers.tiers.get("WARM"),
        Some(&TierStats {
            total_size: 200,
            num_versions: 4,
            num_objects: 2,
        })
    );
    assert!(!tiers.tiers.contains_key(storageclass::STANDARD));
}

#[test]
fn scanner_size_summary_application_skips_untiered_summaries() {
    let mut entry = DataUsageEntry::default();
    let mut summary = SizeSummary {
        total_size: 10,
        ..Default::default()
    };
    summary
        .tier_stats
        .insert(storageclass::STANDARD.to_string(), TierStats::default());
    summary.tier_stats.insert(storageclass::RRS.to_string(), TierStats::default());

    apply_scanner_size_summary(&mut entry, &summary);

    assert!(entry.all_tier_stats.is_none(), "zero-only tier maps must not allocate cache state");
}

async fn build_test_scanner() -> (FolderScanner, std::path::PathBuf) {
    let temp_dir = std::env::temp_dir().join(format!("rustfs-scanner-test-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&temp_dir)
        .await
        .expect("failed to create test directory");

    let mut endpoint = Endpoint::try_from(temp_dir.to_string_lossy().as_ref()).expect("failed to create endpoint");
    endpoint.set_pool_index(0);
    endpoint.set_set_index(0);
    endpoint.set_disk_index(0);
    let disk = new_disk(
        &endpoint,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .expect("failed to create disk");

    let update_current_path: UpdateCurrentPathFn = Arc::new(|_: &str| Box::pin(async {}));

    let scanner = FolderScanner {
        root: temp_dir.to_string_lossy().to_string(),
        old_cache: DataUsageCache::default(),
        new_cache: DataUsageCache::default(),
        data_usage_scanner_debug: false,
        heal_object_select: 0,
        scan_mode: HealScanMode::Normal,
        is_erasure_mode: false,
        prefix_scan_scope: None,
        failed_object_ttl_secs: u64::MAX,
        failed_objects_max: usize::MAX,
        failed_by_age: None,
        failed_object_paths_seen: HashSet::new(),
        resolved_failed_object_paths: HashSet::new(),
        orphan_erasure_paths_seen: HashSet::new(),
        sleeper: SCANNER_SLEEPER.clone(),
        pacing_debt: PacingDebt::default(),
        node_admission: None,
        disks: Vec::new(),
        disks_quorum: 0,
        set_drive_count: None,
        notification_bucket_incarnation: None,
        usage_updates: None,
        checkpoint_tx: None,
        checkpoint_ancestors: Vec::new(),
        checkpoint_depth: 0,
        checkpoint_objects: 0,
        object_metadata_visits: metrics::Counter::noop(),
        #[cfg(feature = "diagnostic-prefix-attribution")]
        prefix_attribution: None,
        last_checkpoint_objects: 0,
        last_checkpoint_at: crate::sys::ScannerRuntime::prod().now_instant(),
        last_checkpoint_build_time: Duration::ZERO,
        last_revisit_checkpoint: None,
        update_current_path,
        budget: ScannerCycleBudget::new(&CancellationToken::new(), Default::default()),
        skip_heal: Arc::new(AtomicBool::new(false)),
        local_disk: disk,
        local_stop: None,
        tier_registry: crate::TierRegistrySnapshot {
            generation: 0,
            names: Arc::new([]),
            refresh_failed: false,
        },
        pending_heals_changed: false,
        coverage_frontier: None,
        circular_root: false,
        resume_frontier: None,
        revisit_maintenance: false,
        maintenance_policies: Default::default(),
        resume_failed_paths: Vec::new(),
        coverage_gap: false,
        raw_enumeration_progress: Vec::new(),
        directory_checkpoints: HashMap::new(),
        pending_size_reconciliation_keys: HashSet::new(),
        pending_size_reconciliation_scopes: HashSet::new(),
        pending_size_reconciliation_truncated: false,
        list_path_raw_options_observer: None,
        defer_abandoned_entries_until_finished: false,
        partial_heal_candidate_limit: None,
        partial_heal_discovery_observer: None,
    };

    (scanner, temp_dir)
}

async fn build_checkpoint_scanner() -> (FolderScanner, std::path::PathBuf) {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    scanner.new_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.scan_progress = Some(crate::DataUsageScanProgress {
        started_plan: crate::DataUsageScanPlanDigest([1; 32]),
        requested_plan: crate::DataUsageScanPlanDigest([1; 32]),
    });
    scanner.new_cache.info.source = Some(crate::DataUsageCacheSource::new(0, 0));
    scanner.new_cache.info.scan_identity = Some(crate::DataUsageScanIdentity {
        version: 1,
        bucket_incarnation: Uuid::from_u128(1),
        set_layout: crate::DataUsageScanPlanDigest([2; 32]),
        publication_epoch: 1,
        tier_registry_generation: 0,
        scan_mode: HealScanMode::Normal,
    });
    scanner.new_cache.replace("bucket", "", DataUsageEntry::default());
    scanner.new_cache.replace("bucket/a", "bucket", DataUsageEntry::default());
    scanner.coverage_frontier = Some("bucket/a".to_string());
    scanner.new_cache.info.scan_checkpoint = Some(crate::DataUsageScanCheckpoint::new(
        "bucket/a".to_string(),
        crate::DataUsageScanCheckpointReason::Objects,
    ));
    scanner.new_cache.info.scan_resume_after = Some("bucket/a".to_string());
    scanner
        .new_cache
        .seal_scan_frontier(Some("bucket/a"))
        .expect("fixture frontier");
    assert_eq!(scanner.new_cache.validated_scan_frontier(), Some("bucket/a"));
    (scanner, temp_dir)
}

#[tokio::test]
async fn periodic_checkpoint_emits_at_object_threshold_without_wall_clock_wait() {
    let (mut scanner, temp_dir) = build_checkpoint_scanner().await;
    let (checkpoint_tx, mut checkpoint_rx) = mpsc::channel(1);
    scanner.checkpoint_tx = Some(checkpoint_tx);
    scanner.checkpoint_objects = SCANNER_CHECKPOINT_OBJECT_INTERVAL;
    scanner.last_checkpoint_at = scanner
        .sleeper
        .runtime()
        .now_instant()
        .checked_sub(SCANNER_CHECKPOINT_MIN_INTERVAL)
        .expect("test instant subtraction");
    let checkpoint_folder = CachedFolder {
        name: "bucket".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    let checkpoint_hash = hash_path("bucket");
    let checkpoint_entry = scanner.new_cache.root().expect("fixture root");

    scanner.maybe_send_checkpoint(&checkpoint_folder, &checkpoint_hash, &checkpoint_entry);

    let build_time = scanner.last_checkpoint_build_time;
    scanner.checkpoint_objects = SCANNER_CHECKPOINT_OBJECT_INTERVAL * 2;
    scanner.last_checkpoint_at = scanner
        .sleeper
        .runtime()
        .now_instant()
        .checked_sub(SCANNER_CHECKPOINT_MIN_INTERVAL)
        .expect("test instant subtraction");
    scanner.maybe_send_checkpoint(&checkpoint_folder, &checkpoint_hash, &checkpoint_entry);
    assert_eq!(
        scanner.last_checkpoint_objects, SCANNER_CHECKPOINT_OBJECT_INTERVAL,
        "a full checkpoint queue must reject before cloning or advancing progress"
    );
    assert_eq!(
        scanner.last_checkpoint_build_time, build_time,
        "a full queue must not reset the cost estimate"
    );

    let checkpoint = checkpoint_rx.try_recv().expect("object threshold emits a bounded checkpoint");
    assert_eq!(checkpoint.info.name, "bucket");
    assert!(!checkpoint.info.snapshot_complete);
    assert_eq!(scanner.last_checkpoint_objects, SCANNER_CHECKPOINT_OBJECT_INTERVAL);
    assert!(checkpoint_rx.try_recv().is_err(), "checkpoint queue remains bounded");
    scanner
        .new_cache
        .cache
        .insert("bucket/orphan".to_string(), DataUsageEntry::default());
    scanner.maybe_send_checkpoint(&checkpoint_folder, &checkpoint_hash, &checkpoint_entry);
    assert!(
        checkpoint_rx.try_recv().is_err(),
        "unreachable observations must not become resumable snapshots"
    );
    assert_eq!(
        scanner.last_checkpoint_objects,
        SCANNER_CHECKPOINT_OBJECT_INTERVAL * 2,
        "an invalid attempt must still consume the producer interval"
    );
    scanner.new_cache.cache.remove("bucket/orphan");
    scanner.checkpoint_objects = SCANNER_CHECKPOINT_OBJECT_INTERVAL * 3;
    scanner.maybe_send_checkpoint(&checkpoint_folder, &checkpoint_hash, &checkpoint_entry);
    assert!(checkpoint_rx.try_recv().is_err(), "a repaired graph still waits for the minimum interval");

    tokio::fs::remove_dir_all(temp_dir)
        .await
        .expect("remove test scanner directory");
}

#[test]
fn checkpoint_build_cost_interval_is_bounded() {
    for (build_time, interval) in [
        (Duration::ZERO, Duration::from_secs(5)),
        (Duration::from_millis(500), Duration::from_secs(5)),
        (Duration::from_millis(501), Duration::from_millis(5010)),
        (Duration::from_secs(3), Duration::from_secs(30)),
        (Duration::from_secs(6), Duration::from_secs(60)),
        (Duration::MAX, Duration::from_secs(60)),
    ] {
        assert_eq!(checkpoint_interval_for_build_time(build_time), interval, "build time: {build_time:?}");
    }
}

#[tokio::test]
async fn periodic_checkpoint_build_cost_backoff_preserves_deadline_and_validation() {
    let (mut scanner, temp_dir) = build_checkpoint_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir),
    };
    let (checkpoint_tx, mut checkpoint_rx) = mpsc::channel(1);
    scanner.checkpoint_tx = Some(checkpoint_tx);
    let folder = CachedFolder {
        name: "bucket".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    let hash = hash_path("bucket");
    let mut entry = scanner.new_cache.root().expect("checkpoint fixture root");
    scanner.checkpoint_objects = SCANNER_CHECKPOINT_OBJECT_INTERVAL;
    scanner.last_checkpoint_build_time = Duration::from_secs(3);
    scanner.last_checkpoint_at = scanner
        .sleeper
        .runtime()
        .now_instant()
        .checked_sub(Duration::from_secs(10))
        .expect("backdate checkpoint attempt");
    scanner.maybe_send_checkpoint(&folder, &hash, &entry);
    assert!(
        checkpoint_rx.try_recv().is_err(),
        "expensive checkpoints must not rebuild at the old five-second floor"
    );
    assert_eq!(scanner.last_checkpoint_objects, 0, "a deferred checkpoint must not consume progress");
    assert_eq!(scanner.last_checkpoint_build_time, Duration::from_secs(3));

    scanner.last_checkpoint_at = scanner
        .sleeper
        .runtime()
        .now_instant()
        .checked_sub(Duration::from_secs(30))
        .expect("reach cost-adjusted interval");
    scanner.maybe_send_checkpoint(&folder, &hash, &entry);
    let snapshot = checkpoint_rx
        .try_recv()
        .expect("checkpoint is admitted at its adjusted interval");
    assert_eq!(snapshot.validated_scan_frontier(), Some("bucket/a"));
    assert!(snapshot.checked_flatten_complete_scope("bucket").is_some());
    assert!(!snapshot.info.snapshot_complete);
    assert!(
        scanner.last_checkpoint_build_time <= scanner.sleeper.runtime().elapsed(scanner.last_checkpoint_at),
        "record actual construction time"
    );

    scanner.last_checkpoint_build_time = Duration::MAX;
    scanner.last_checkpoint_at = scanner
        .sleeper
        .runtime()
        .now_instant()
        .checked_sub(SCANNER_CHECKPOINT_INTERVAL)
        .expect("reach periodic deadline without another object batch");
    scanner.maybe_send_checkpoint(&folder, &hash, &entry);
    assert!(
        checkpoint_rx.try_recv().is_ok(),
        "even a costly snapshot retains the sixty-second periodic attempt"
    );

    scanner.new_cache.cache.get_mut("bucket/a").expect("fixture child").size = usize::MAX;
    entry.size = 1;
    scanner.last_checkpoint_build_time = Duration::from_secs(3);
    scanner.last_checkpoint_at = scanner
        .sleeper
        .runtime()
        .now_instant()
        .checked_sub(SCANNER_CHECKPOINT_INTERVAL)
        .expect("reach periodic overflow check");
    scanner.maybe_send_checkpoint(&folder, &hash, &entry);
    assert!(checkpoint_rx.try_recv().is_err(), "backoff must not bypass overflow validation");
    assert!(
        scanner.last_checkpoint_build_time <= scanner.sleeper.runtime().elapsed(scanner.last_checkpoint_at),
        "failed construction must also update the cost estimate"
    );
}

#[tokio::test]
async fn checkpoint_ancestor_depth_limit_preserves_suspended_accounting() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir),
    };
    let (tx, _rx) = mpsc::channel(1);
    scanner.checkpoint_tx = Some(tx);
    scanner.old_cache.info.scan_progress = Some(crate::DataUsageScanProgress {
        started_plan: crate::DataUsageScanPlanDigest([1; 32]),
        requested_plan: crate::DataUsageScanPlanDigest([1; 32]),
    });
    scanner.checkpoint_depth = MAX_DATA_USAGE_CACHE_DEPTH;
    scanner.checkpoint_ancestors = (0..MAX_DATA_USAGE_CACHE_DEPTH)
        .map(|_| ScannerCheckpointAncestor::default())
        .collect();
    let mut hash = hash_path("bucket/parent");
    let mut parent = DataUsageEntry {
        objects: 3,
        size: 7,
        ..Default::default()
    };
    let error = scanner
        .suspend_checkpoint_parent(&mut hash, &mut parent)
        .expect_err("unsupported checkpoint depth must preserve the parent");
    assert!(matches!(error, ScannerError::Other(message) if message.contains("depth limit")));
    assert_eq!(hash, hash_path("bucket/parent"));
    assert_eq!((parent.objects, parent.size), (3, 7));
    assert_eq!(scanner.checkpoint_depth, MAX_DATA_USAGE_CACHE_DEPTH);
}

struct TestGuard {
    temp_dir: Option<std::path::PathBuf>,
}

impl TestGuard {
    fn new(ttl: u64, max: usize, scanner: &mut FolderScanner, temp_dir: std::path::PathBuf) -> Self {
        scanner.failed_object_ttl_secs = ttl;
        scanner.failed_objects_max = max;
        Self {
            temp_dir: Some(temp_dir),
        }
    }
}

impl Drop for TestGuard {
    fn drop(&mut self) {
        if let Some(temp_dir) = self.temp_dir.take() {
            let _ = std::fs::remove_dir_all(&temp_dir);
        }
    }
}

#[tokio::test]
#[serial]
async fn test_failed_retry_suppression_respects_ttl() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir);
    let now = FolderScanner::now_secs();

    scanner
        .new_cache
        .info
        .failed_objects
        .insert("recent".to_string(), now.saturating_sub(10));
    scanner
        .new_cache
        .info
        .failed_objects
        .insert("expired".to_string(), now.saturating_sub(120));

    assert!(!scanner.mark_failed_path_seen("recent"), "first observation gets one retry");
    assert!(
        scanner.mark_failed_path_seen("recent"),
        "duplicate observation is eligible for TTL suppression"
    );
    assert!(!scanner.mark_failed_path_seen("expired"), "expired failure is observed for a fresh retry");
    assert!(scanner.mark_failed_path_seen("expired"), "duplicate expired entry is marked in this pass");
    assert!(scanner.failed_retry_suppressed("recent"));
    assert!(!scanner.failed_retry_suppressed("expired"));
}

#[tokio::test]
#[serial]
async fn test_record_failed_ttl_zero_noop() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(0, 100, &mut scanner, temp_dir);

    scanner.record_failed("path1");
    assert!(scanner.new_cache.info.failed_objects.is_empty());

    let now = FolderScanner::now_secs();
    scanner.new_cache.info.failed_objects.insert("path2".to_string(), now);
    assert!(!scanner.failed_retry_suppressed("path2"));
}

#[tokio::test]
async fn malformed_size_reconciliation_replays_after_restart() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir);

    let entry = SizeReconciliationEntry {
        key: "1:b|6:object|0:|0:".to_string(),
        bucket: "b".to_string(),
        object: "object".to_string(),
        reason: "invalid_declared_size".to_string(),
        physical_size: Some(12),
        ..Default::default()
    };
    let mut summary = SizeSummary::default();
    summary.record_size_reconciliation(entry.clone());
    summary.record_reconciliation_scope("b", "object");
    scanner.apply_size_reconciliation(&summary);
    scanner.finish_size_reconciliation_batch();
    scanner.apply_size_reconciliation(&summary);
    scanner.finish_size_reconciliation_batch();

    assert_eq!(scanner.new_cache.info.size_reconciliation.len(), 1);
    assert_eq!(scanner.new_cache.info.size_reconciliation[&entry.key].attempts, 2);

    let encoded = rmp_serde::to_vec_named(&scanner.new_cache.info).expect("size ledger should encode");
    let decoded: crate::data_usage_define::DataUsageCacheInfo =
        rmp_serde::from_slice(&encoded).expect("size ledger should decode");
    assert_eq!(decoded.size_reconciliation.len(), 1);
    assert_eq!(decoded.size_reconciliation[&entry.key].reason, "invalid_declared_size");

    let mut resolved = SizeSummary::default();
    resolved.record_reconciliation_scope("b", "object");
    scanner.apply_size_reconciliation(&resolved);
    scanner.finish_size_reconciliation_batch();
    assert!(scanner.new_cache.info.size_reconciliation.is_empty());
}

#[tokio::test]
async fn malformed_size_reconciliation_clears_bounded_long_object_scope() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir);
    let long_object = "o".repeat(600);
    let bounded_object = item_actions::bounded_reconciliation_field(&long_object);
    let entry = SizeReconciliationEntry {
        key: "long-object-key".to_string(),
        bucket: "b".to_string(),
        object: bounded_object.clone(),
        reason: "invalid_declared_size".to_string(),
        ..Default::default()
    };
    let mut summary = SizeSummary::default();
    summary.record_size_reconciliation(entry);
    scanner.apply_size_reconciliation(&summary);
    scanner.finish_size_reconciliation_batch();
    assert_eq!(scanner.new_cache.info.size_reconciliation.len(), 1);

    let mut resolved = SizeSummary::default();
    resolved.record_reconciliation_scope("b", &bounded_object);
    scanner.apply_size_reconciliation(&resolved);
    scanner.finish_size_reconciliation_batch();
    assert!(scanner.new_cache.info.size_reconciliation.is_empty());
}

#[test]
fn test_classify_get_size_failure_marks_metadata_heal_object_path() {
    let temp_dir = std::env::temp_dir();
    let file_type = std::fs::metadata(&temp_dir)
        .expect("temp dir metadata should be readable")
        .file_type();
    let item = ScannerItem {
        path: temp_dir.join("bucket/dir/object/xl.meta").to_string_lossy().to_string(),
        bucket: "bucket".to_string(),
        prefix: "dir/object".to_string(),
        object_name: "xl.meta".to_string(),
        file_type,
        lifecycle: None,
        hourly_lifecycle: None,
        object_lock: None,
        replication: None,
        heal_scope: None,
        heal_enabled: false,
        heal_bitrot: false,
        debug: false,
        notification_bucket_incarnation: None,
    };
    let err = StorageError::FileCorrupt;

    let action = classify_get_size_failure(&item, &err);

    assert_eq!(
        action,
        GetSizeFailureAction::HealMetadata {
            object: "dir/object".to_string()
        }
    );
}

#[test]
fn test_classify_get_size_failure_records_transient_metadata_error_without_heal() {
    let temp_dir = std::env::temp_dir();
    let file_type = std::fs::metadata(&temp_dir)
        .expect("temp dir metadata should be readable")
        .file_type();
    let item = ScannerItem {
        path: temp_dir.join("bucket/dir/object/xl.meta").to_string_lossy().to_string(),
        bucket: "bucket".to_string(),
        prefix: "dir/object".to_string(),
        object_name: "xl.meta".to_string(),
        file_type,
        lifecycle: None,
        hourly_lifecycle: None,
        object_lock: None,
        replication: None,
        heal_scope: None,
        heal_enabled: false,
        heal_bitrot: false,
        debug: false,
        notification_bucket_incarnation: None,
    };
    // An ambiguous I/O message is not storage evidence, even with the old diagnostic prefix.
    let err = StorageError::other("scanner metadata corrupt: drive is faulty");

    let action = classify_get_size_failure(&item, &err);

    assert_eq!(action, GetSizeFailureAction::RecordFailed);
}

#[test]
fn test_should_account_replication_stats_only_for_live_object_versions() {
    let live = ObjectInfo::default();
    assert!(ScannerItem::should_account_replication_stats(&live));

    let delete_marker = ObjectInfo {
        delete_marker: true,
        ..Default::default()
    };
    assert!(!ScannerItem::should_account_replication_stats(&delete_marker));

    let purge_version = ObjectInfo {
        version_purge_status: VersionPurgeStatusType::Pending,
        ..Default::default()
    };
    assert!(!ScannerItem::should_account_replication_stats(&purge_version));
}

#[tokio::test]
#[serial]
async fn test_heal_replication_skips_only_unversioned_data_versions() {
    async fn replication_skipped_count() -> u64 {
        global_metrics()
            .report()
            .await
            .source_work
            .iter()
            .find(|work| work.source == ScannerWorkSource::BucketReplication.as_str())
            .map(|work| work.skipped)
            .unwrap_or_default()
    }

    let temp_dir = std::env::temp_dir();
    let file_type = std::fs::metadata(&temp_dir)
        .expect("temp dir metadata should be readable")
        .file_type();
    let mut item = ScannerItem {
        path: temp_dir.join("object").to_string_lossy().to_string(),
        bucket: "bucket".to_string(),
        prefix: String::new(),
        object_name: "object".to_string(),
        file_type,
        lifecycle: None,
        hourly_lifecycle: None,
        object_lock: None,
        replication: Some(Arc::new(ReplicationConfig::new(None, None))),
        heal_scope: None,
        heal_enabled: false,
        heal_bitrot: false,
        debug: false,
        notification_bucket_incarnation: None,
    };
    // An unversioned listing carries no version id: nothing can be replicated
    // from it, so it never reaches replication admission.
    let unversioned_object = ObjectInfo {
        bucket: "bucket".to_string(),
        name: "object".to_string(),
        version_id: None,
        mod_time: Some(OffsetDateTime::now_utc()),
        ..Default::default()
    };
    let mut size_summary = SizeSummary::default();
    let before = replication_skipped_count().await;

    item.heal_replication(&unversioned_object, &mut size_summary).await;
    assert_eq!(
        replication_skipped_count().await,
        before,
        "an unversioned data version must not reach replication admission"
    );

    // A versioned bucket lists its null version (written before versioning
    // was enabled) as the nil UUID; it is an existing object like any other
    // and must reach admission (rustfs/rustfs#8747). Without rules the
    // admission records it as skipped.
    let null_object = ObjectInfo {
        version_id: Some(Uuid::nil()),
        ..unversioned_object
    };
    item.heal_replication(&null_object, &mut size_summary).await;
    assert_eq!(
        replication_skipped_count().await,
        before + 1,
        "a versioned null data version must reach replication admission"
    );

    item.heal_replication(
        &ObjectInfo {
            version_purge_status: VersionPurgeStatusType::Pending,
            ..null_object
        },
        &mut size_summary,
    )
    .await;
    assert_eq!(replication_skipped_count().await, before + 2);
}

#[tokio::test]
async fn test_scanner_ilm_action_accounting_requires_enqueue_success() {
    let metrics = Metrics::new();
    let _start = metrics.start_scan_cycle_work();

    record_scanner_ilm_action_if_queued(&metrics, IlmAction::DeleteAction, 2, false);
    let report = metrics.report().await;
    let lifecycle = report
        .source_work
        .iter()
        .find(|work| work.source == ScannerWorkSource::Lifecycle.as_str())
        .expect("lifecycle source work should be visible");
    assert_eq!(lifecycle.executed, 0);
    assert_eq!(report.current_cycle_lifecycle_expiry_actions, 0);

    record_scanner_ilm_action_if_queued(&metrics, IlmAction::DeleteAction, 3, true);
    let report = metrics.report().await;
    let lifecycle = report
        .source_work
        .iter()
        .find(|work| work.source == ScannerWorkSource::Lifecycle.as_str())
        .expect("lifecycle source work should be visible");
    assert_eq!(lifecycle.executed, 3);
    assert_eq!(report.current_cycle_lifecycle_expiry_actions, 3);
    assert_eq!(report.current_cycle_lifecycle_transition_actions, 0);

    record_scanner_ilm_action_if_queued(&metrics, IlmAction::TransitionAction, 4, true);
    let report = metrics.report().await;
    let lifecycle = report
        .source_work
        .iter()
        .find(|work| work.source == ScannerWorkSource::Lifecycle.as_str())
        .expect("lifecycle source work should be visible");
    assert_eq!(lifecycle.executed, 7);
    assert_eq!(report.current_cycle_lifecycle_expiry_actions, 3);
    assert_eq!(report.current_cycle_lifecycle_transition_actions, 4);
}

#[test]
fn test_scanner_lifecycle_source_work_separates_skipped_versions() {
    let work = super::item_actions::lifecycle_source_work(7, 3);
    assert_eq!(work.checked, 4);
    assert_eq!(work.skipped, 3);
    assert_eq!(work.queued, 0);
    assert_eq!(work.executed, 0);
    assert_eq!(work.failed, 0);
    assert_eq!(work.missed, 0);
}

#[test]
fn test_pending_scanner_accounting_requires_enqueue_success() {
    let object = ObjectInfo {
        size: 10,
        version_id: Some(uuid::Uuid::new_v4()),
        ..Default::default()
    };
    let pending = PendingScannerAccounting {
        object: &object,
        retained_size: 10,
        expired_size: 0,
    };

    let mut failed_summary = SizeSummary::default();
    let mut failed_cumulative_size = 0;
    pending.apply(&mut failed_summary, &mut failed_cumulative_size, false);
    assert_eq!(failed_summary.versions, 1);
    assert_eq!(failed_summary.total_size, 10);
    assert_eq!(failed_cumulative_size, 10);

    let mut queued_summary = SizeSummary::default();
    let mut queued_cumulative_size = 0;
    pending.apply(&mut queued_summary, &mut queued_cumulative_size, true);
    assert_eq!(queued_summary.versions, 0);
    assert_eq!(queued_summary.total_size, 0);
    assert_eq!(queued_cumulative_size, 0);
}

#[tokio::test]
async fn test_scanner_replication_admission_accounting_maps_source_work() {
    let metrics = Metrics::new();
    let object = ReplicationHealObject::new("bucket-a", "object-a");

    record_scanner_replication_admission(&metrics, &object, ReplicationQueueAdmission::Skipped);
    record_scanner_replication_admission(&metrics, &object, ReplicationQueueAdmission::Queued);
    record_scanner_replication_admission(&metrics, &object, ReplicationQueueAdmission::Missed);

    let report = metrics.report().await;
    let replication = report
        .source_work
        .iter()
        .find(|work| work.source == ScannerWorkSource::BucketReplication.as_str())
        .expect("bucket replication source work should be visible");

    assert_eq!(replication.skipped, 1);
    assert_eq!(replication.queued, 1);
    assert_eq!(replication.missed, 1);

    let object_repair = report
        .replication_repair
        .iter()
        .find(|repair| repair.source == ScannerWorkSource::BucketReplication.as_str() && repair.kind == "object")
        .expect("bucket object repair work should be visible");
    assert_eq!(object_repair.scanner_role, "repair_admission");
    assert_eq!(object_repair.execution_owner, "bucket_replication_queue");
    assert_eq!(object_repair.skipped, 1);
    assert_eq!(object_repair.queued, 1);
    assert_eq!(object_repair.missed, 1);
}

#[test]
fn test_scanner_replication_repair_kind_maps_bucket_variants() {
    let object = ReplicationHealObject::new("bucket-a", "object-a");
    assert_eq!(scanner_replication_repair_kind(&object), Some(ScannerReplicationRepairKind::BucketObject));

    let delete_marker = ReplicationHealObject::new("bucket-a", "delete-marker-a").with_delete_marker();
    assert_eq!(
        scanner_replication_repair_kind(&delete_marker),
        Some(ScannerReplicationRepairKind::BucketDeleteMarker)
    );

    let version_purge = ReplicationHealObject::new("bucket-a", "version-purge-a").with_pending_version_purge();
    assert_eq!(
        scanner_replication_repair_kind(&version_purge),
        Some(ScannerReplicationRepairKind::BucketVersionPurge)
    );

    let existing_object = ReplicationHealObject::new("bucket-a", "existing-object-a").with_existing_object();
    assert_eq!(
        scanner_replication_repair_kind(&existing_object),
        Some(ScannerReplicationRepairKind::BucketExistingObject)
    );

    let existing_delete_marker = ReplicationHealObject::new("bucket-a", "existing-delete-marker-a")
        .with_delete_marker()
        .with_existing_object_resync();
    assert_eq!(
        scanner_replication_repair_kind(&existing_delete_marker),
        Some(ScannerReplicationRepairKind::BucketExistingObject)
    );

    assert_eq!(scanner_replication_repair_kind(&ReplicationHealObject::default()), None);
}

#[tokio::test]
async fn test_scanner_heal_admission_accounting_maps_normal_scan_to_heal() {
    let metrics = Metrics::new();

    record_scanner_heal_admission(&metrics, HealScanMode::Normal, Ok(HealAdmissionResult::Accepted));
    record_scanner_heal_admission(&metrics, HealScanMode::Normal, Ok(HealAdmissionResult::Merged));
    record_scanner_heal_admission(&metrics, HealScanMode::Normal, Ok(HealAdmissionResult::Full));
    record_scanner_heal_admission(
        &metrics,
        HealScanMode::Normal,
        Ok(HealAdmissionResult::Dropped(
            rustfs_heal_contracts::heal_channel::HealAdmissionDropReason::QueueFull,
        )),
    );
    record_scanner_heal_admission(&metrics, HealScanMode::Normal, Err(()));

    let report = metrics.report().await;
    let heal = report
        .source_work
        .iter()
        .find(|work| work.source == ScannerWorkSource::Heal.as_str())
        .expect("heal source work should be visible");
    let bitrot = report
        .source_work
        .iter()
        .find(|work| work.source == ScannerWorkSource::Bitrot.as_str())
        .expect("bitrot source work should be visible");

    assert_eq!((heal.checked, bitrot.checked), (5, 0));
    assert_eq!(heal.queued, 1);
    assert_eq!(heal.skipped, 1);
    assert_eq!(heal.missed, 3);
    assert_eq!(heal.executed, 0);
    assert_eq!(bitrot.queued + bitrot.skipped + bitrot.missed + bitrot.executed, 0);
}

#[tokio::test]
async fn test_scanner_heal_admission_accounting_maps_deep_scan_to_bitrot() {
    let metrics = Metrics::new();

    record_scanner_heal_admission(&metrics, HealScanMode::Deep, Ok(HealAdmissionResult::Accepted));
    assert!(record_scanner_heal_admission(
        &metrics,
        HealScanMode::Deep,
        Ok(HealAdmissionResult::Merged)
    ));
    assert!(!record_scanner_heal_admission(
        &metrics,
        HealScanMode::Deep,
        Ok(HealAdmissionResult::Dropped(HealAdmissionDropReason::PolicyDropped))
    ));
    record_scanner_heal_admission(&metrics, HealScanMode::Deep, Ok(HealAdmissionResult::Full));

    let report = metrics.report().await;
    let heal = report
        .source_work
        .iter()
        .find(|work| work.source == ScannerWorkSource::Heal.as_str())
        .expect("heal source work should be visible");
    let bitrot = report
        .source_work
        .iter()
        .find(|work| work.source == ScannerWorkSource::Bitrot.as_str())
        .expect("bitrot source work should be visible");

    assert_eq!((bitrot.checked, heal.checked), (4, 0));
    assert_eq!(bitrot.queued, 1);
    assert_eq!(bitrot.skipped, 2);
    assert_eq!(bitrot.missed, 1);
    assert_eq!(bitrot.executed, 0);
    assert_eq!(heal.queued + heal.skipped + heal.missed + heal.executed, 0);
}

#[tokio::test]
async fn test_scanner_heal_admission_cancelled_or_stopping_records_skipped_instead_of_missed() {
    let metrics = Metrics::new();

    assert!(record_scanner_heal_admission_with_shutdown(
        &metrics,
        HealScanMode::Normal,
        Ok(HealAdmissionResult::Accepted),
        true
    ));
    assert!(!record_scanner_heal_admission_with_shutdown(
        &metrics,
        HealScanMode::Normal,
        Ok(HealAdmissionResult::Full),
        true
    ));
    assert!(!record_scanner_heal_admission_with_shutdown(
        &metrics,
        HealScanMode::Normal,
        Ok(HealAdmissionResult::Dropped(HealAdmissionDropReason::QueueFull)),
        true
    ));
    assert!(!record_scanner_heal_admission_with_shutdown(
        &metrics,
        HealScanMode::Normal,
        Err(()),
        true
    ));
    assert!(!record_scanner_heal_admission_with_shutdown(&metrics, HealScanMode::Deep, Err(()), true));

    let report = metrics.report().await;
    let heal = report
        .source_work
        .iter()
        .find(|work| work.source == ScannerWorkSource::Heal.as_str())
        .expect("heal source work should be visible");
    let bitrot = report
        .source_work
        .iter()
        .find(|work| work.source == ScannerWorkSource::Bitrot.as_str())
        .expect("bitrot source work should be visible");

    assert_eq!(heal.checked, 4);
    assert_eq!(heal.queued, 1);
    assert_eq!(heal.skipped, 3);
    assert_eq!(heal.missed, 0);
    assert_eq!(bitrot.checked, 1);
    assert_eq!(bitrot.skipped, 1);
    assert_eq!(bitrot.missed, 0);

    assert!(is_heal_channel_shutdown_error(&ScannerError::Other(
        "Heal channel is stopping".to_string()
    )));
    assert!(is_heal_channel_shutdown_error(&ScannerError::Other(
        "Heal manager is stopping".to_string()
    )));
    assert!(is_heal_channel_shutdown_error(&ScannerError::Other(
        "heal manager workers are stopping or terminally closed".to_string()
    )));
    assert!(is_heal_channel_shutdown_error(&ScannerError::Other(
        "Failed to send heal receipt command: channel closed".to_string()
    )));
    assert!(is_heal_channel_shutdown_error(&ScannerError::Other(
        "Failed to receive heal admission response: channel closed".to_string()
    )));
    assert!(!is_heal_channel_shutdown_error(&ScannerError::Other(
        "Heal channel not initialized".to_string()
    )));
    assert!(!is_heal_channel_shutdown_error(&ScannerError::Other(
        "Heal request queue is full".to_string()
    )));
}

#[test]
#[serial]
fn test_excessive_version_alert_thresholds_use_env() {
    with_var(rustfs_config::ENV_SCANNER_ALERT_EXCESS_VERSIONS, Some("3"), || {
        with_var(rustfs_config::ENV_SCANNER_ALERT_EXCESS_VERSION_SIZE, Some("100"), || {
            crate::runtime_config::refresh_scanner_runtime_config_for_tests();
            assert_eq!(should_alert_excessive_versions(2, 99), (false, false));
            assert_eq!(should_alert_excessive_versions(3, 99), (true, false));
            assert_eq!(should_alert_excessive_versions(2, 100), (false, true));
            assert_eq!(should_alert_excessive_versions(3, 100), (true, true));
        });
    });
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

#[test]
#[serial]
fn test_excessive_folders_threshold_uses_env() {
    with_var(rustfs_config::ENV_SCANNER_ALERT_EXCESS_FOLDERS, Some("3"), || {
        crate::runtime_config::refresh_scanner_runtime_config_for_tests();
        assert_eq!(scanner_excess_folders_threshold(), 3);
    });
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

#[test]
#[serial]
fn test_excessive_folders_threshold_default_supports_pbs_layout() {
    with_var_unset(rustfs_config::ENV_SCANNER_ALERT_EXCESS_FOLDERS, || {
        crate::runtime_config::refresh_scanner_runtime_config_for_tests();
        assert_eq!(scanner_excess_folders_threshold(), 65_538);
    });
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

#[test]
#[serial]
fn test_scanner_yield_every_n_objects_uses_env() {
    with_var(rustfs_config::ENV_SCANNER_YIELD_EVERY_N_OBJECTS, Some("32"), || {
        crate::runtime_config::refresh_scanner_runtime_config_for_tests();
        assert_eq!(scanner_yield_every_n_objects(), 32);
    });
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

#[test]
#[serial]
fn test_scanner_yield_every_n_objects_uses_default() {
    with_var_unset(rustfs_config::ENV_SCANNER_YIELD_EVERY_N_OBJECTS, || {
        crate::runtime_config::refresh_scanner_runtime_config_for_tests();
        assert_eq!(scanner_yield_every_n_objects(), rustfs_config::DEFAULT_SCANNER_YIELD_EVERY_N_OBJECTS);
    });
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

#[test]
fn test_should_yield_after_object_respects_interval_and_disable() {
    assert!(!should_yield_after_object(127, 128));
    assert!(should_yield_after_object(128, 128));
    assert!(!should_yield_after_object(128, 0));
}

#[test]
fn test_checkpoint_reason_from_budget_maps_all_budget_reasons() {
    assert_eq!(
        checkpoint_reason_from_budget(Some(crate::scanner_budget::ScannerCycleBudgetReason::Runtime)),
        crate::data_usage_define::DataUsageScanCheckpointReason::Runtime
    );
    assert_eq!(
        checkpoint_reason_from_budget(Some(crate::scanner_budget::ScannerCycleBudgetReason::Objects)),
        crate::data_usage_define::DataUsageScanCheckpointReason::Objects
    );
    assert_eq!(
        checkpoint_reason_from_budget(Some(crate::scanner_budget::ScannerCycleBudgetReason::Directories)),
        crate::data_usage_define::DataUsageScanCheckpointReason::Directories
    );
    assert_eq!(
        checkpoint_reason_from_budget(None),
        crate::data_usage_define::DataUsageScanCheckpointReason::Unknown
    );
}

#[test]
fn test_order_folders_for_resume_rotates_after_exact_resume_hint() {
    let mut folders = vec![
        CachedFolder {
            name: "bucket/child-c".to_string(),
            parent: None,
            object_heal_prob_div: 1,
        },
        CachedFolder {
            name: "bucket/child-a".to_string(),
            parent: None,
            object_heal_prob_div: 1,
        },
        CachedFolder {
            name: "bucket/child-b".to_string(),
            parent: None,
            object_heal_prob_div: 1,
        },
    ];

    let outcome = order_folders_for_resume(&mut folders, Some("bucket/child-b"));

    let names = folders.into_iter().map(|folder| folder.name).collect::<Vec<_>>();
    assert_eq!(outcome, FolderResumeOrder::Used);
    assert_eq!(
        names,
        vec![
            "bucket/child-c".to_string(),
            "bucket/child-a".to_string(),
            "bucket/child-b".to_string()
        ]
    );
}

#[test]
fn test_order_folders_for_resume_prioritizes_descendant_resume_hint() {
    let mut folders = vec![
        CachedFolder {
            name: "bucket/child-c".to_string(),
            parent: None,
            object_heal_prob_div: 1,
        },
        CachedFolder {
            name: "bucket/child-a".to_string(),
            parent: None,
            object_heal_prob_div: 1,
        },
        CachedFolder {
            name: "bucket/child-b".to_string(),
            parent: None,
            object_heal_prob_div: 1,
        },
    ];

    let outcome = order_folders_for_resume(&mut folders, Some("bucket/child-b/grandchild"));

    let names = folders.into_iter().map(|folder| folder.name).collect::<Vec<_>>();
    assert_eq!(outcome, FolderResumeOrder::Used);
    assert_eq!(
        names,
        vec![
            "bucket/child-b".to_string(),
            "bucket/child-c".to_string(),
            "bucket/child-a".to_string()
        ]
    );
}

#[test]
fn test_order_folders_for_resume_reports_stale_hint() {
    let mut folders = vec![
        CachedFolder {
            name: "bucket/child-c".to_string(),
            parent: None,
            object_heal_prob_div: 1,
        },
        CachedFolder {
            name: "bucket/child-a".to_string(),
            parent: None,
            object_heal_prob_div: 1,
        },
    ];

    let outcome = order_folders_for_resume(&mut folders, Some("bucket/child-b"));

    let names = folders.into_iter().map(|folder| folder.name).collect::<Vec<_>>();
    assert_eq!(outcome, FolderResumeOrder::Stale);
    assert_eq!(names, vec!["bucket/child-a".to_string(), "bucket/child-c".to_string()]);
}

#[tokio::test]
#[serial]
async fn test_record_failed_prunes_to_max_entries() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(1000, 2, &mut scanner, temp_dir);
    let now = FolderScanner::now_secs();

    scanner
        .new_cache
        .info
        .failed_objects
        .insert("old1".to_string(), now.saturating_sub(50));
    scanner
        .new_cache
        .info
        .failed_objects
        .insert("old2".to_string(), now.saturating_sub(40));
    scanner
        .new_cache
        .info
        .failed_objects
        .insert("old3".to_string(), now.saturating_sub(30));

    scanner.record_failed("new");

    assert_eq!(scanner.new_cache.info.failed_objects.len(), 2);
    assert!(scanner.new_cache.info.failed_objects.contains_key("new"));
    assert!(scanner.new_cache.info.failed_objects.contains_key("old3"));
    assert!(!scanner.new_cache.info.failed_objects.contains_key("old1"));
    assert!(!scanner.new_cache.info.failed_objects.contains_key("old2"));
}

#[tokio::test]
async fn repeated_failures_keep_only_retained_paths_in_the_walker() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 64, &mut scanner, temp_dir);
    for ordinal in 0..2048 {
        scanner.record_failed(&format!("key-{ordinal:04}"));
    }
    let retained = &scanner.new_cache.info.failed_objects;
    assert_eq!(retained.len(), 64);
    assert_eq!(scanner.failed_object_paths_seen.len(), retained.len());
    assert!(retained.keys().all(|key| scanner.failed_object_paths_seen.contains(key)));
    scanner.record_failed("key-2047");
    assert_eq!(scanner.failed_by_age.as_ref().expect("age index").len(), 64);
    scanner.prune_failed_objects(FolderScanner::now_secs() + 61, 60);
    assert!(scanner.new_cache.info.failed_objects.is_empty());
    assert!(scanner.failed_object_paths_seen.is_empty());
}

#[tokio::test]
#[serial]
async fn test_prune_failed_objects_cache_drops_expired() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(5, 10, &mut scanner, temp_dir);
    let now = FolderScanner::now_secs();

    scanner
        .new_cache
        .info
        .failed_objects
        .insert("expired".to_string(), now.saturating_sub(10));
    scanner
        .new_cache
        .info
        .failed_objects
        .insert("fresh".to_string(), now.saturating_sub(2));

    scanner.prune_failed_objects_cache();

    assert_eq!(scanner.new_cache.info.failed_objects.len(), 1);
    assert!(scanner.new_cache.info.failed_objects.contains_key("fresh"));
}

#[tokio::test]
#[serial]
async fn test_failed_objects_clear_on_recovery_and_full_scan_reconciliation() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir);
    let now = FolderScanner::now_secs();
    scanner
        .new_cache
        .info
        .failed_objects
        .insert("bucket/recovered/xl.meta".to_string(), now);
    scanner
        .new_cache
        .info
        .failed_objects
        .insert("bucket/removed/xl.meta".to_string(), now);
    scanner
        .new_cache
        .info
        .failed_objects
        .insert("bucket/still-failed/xl.meta".to_string(), now);

    scanner.clear_failed_path("bucket/recovered/xl.meta");
    assert!(
        scanner.new_cache.info.failed_objects.contains_key("bucket/recovered/xl.meta"),
        "recovery is committed only after the scan completes"
    );
    scanner.mark_failed_path_seen("bucket/still-failed/xl.meta");
    scanner.reconcile_failed_objects_after_full_scan();

    assert_eq!(
        scanner
            .new_cache
            .info
            .failed_objects
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["bucket/still-failed/xl.meta"]
    );
}

#[tokio::test]
#[serial]
async fn test_checkpoint_resume_preserves_failed_paths_outside_visited_suffix() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir);
    scanner.resume_frontier = Some("bucket/resume-after".to_string());
    scanner
        .new_cache
        .info
        .failed_objects
        .insert("bucket/prefix-failure/xl.meta".to_string(), FolderScanner::now_secs());

    scanner.reconcile_failed_objects_after_full_scan();

    assert!(
        scanner
            .new_cache
            .info
            .failed_objects
            .contains_key("bucket/prefix-failure/xl.meta"),
        "a resumed suffix scan cannot prune failure state for its unvisited prefix"
    );
}

#[tokio::test]
#[serial]
async fn test_prune_failed_objects_max_zero_keeps_fresh() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 0, &mut scanner, temp_dir);
    let now = FolderScanner::now_secs();

    scanner
        .new_cache
        .info
        .failed_objects
        .insert("fresh1".to_string(), now.saturating_sub(5));
    scanner
        .new_cache
        .info
        .failed_objects
        .insert("fresh2".to_string(), now.saturating_sub(10));
    scanner
        .new_cache
        .info
        .failed_objects
        .insert("expired".to_string(), now.saturating_sub(120));

    scanner.prune_failed_objects_cache();

    assert_eq!(scanner.new_cache.info.failed_objects.len(), 2);
    assert!(scanner.new_cache.info.failed_objects.contains_key("fresh1"));
    assert!(scanner.new_cache.info.failed_objects.contains_key("fresh2"));
    assert!(!scanner.new_cache.info.failed_objects.contains_key("expired"));
}

#[test]
fn scanner_heal_request_builders_assign_distinct_identities() {
    let requests = [
        build_bucket_heal_request("bucket".to_string(), HealChannelPriority::Low),
        build_object_heal_request(
            "bucket".to_string(),
            "first".to_string(),
            None,
            HealScanMode::Deep,
            HealChannelPriority::Low,
        ),
        build_object_heal_request(
            "bucket".to_string(),
            "second".to_string(),
            Some(uuid::Uuid::new_v4().to_string()),
            HealScanMode::Deep,
            HealChannelPriority::Low,
        ),
        build_non_destructive_object_heal_request(
            "bucket".to_string(),
            "third".to_string(),
            HealScanMode::Deep,
            HealChannelPriority::Low,
        ),
    ];
    let mut ids = std::collections::HashSet::new();
    for request in requests {
        let id = uuid::Uuid::parse_str(&request.id).expect("scanner must assign an ID before publishing its request");
        assert!(!id.is_nil());
        assert!(ids.insert(id), "independent scanner requests must not share an identity");
        assert_eq!(request.clone().id, request.id, "replaying a captured request must preserve its identity");
        assert_eq!(request.source, HealRequestSource::Scanner);
    }
}

#[test]
fn test_build_object_heal_request_omits_nil_version_id() {
    let request = build_object_heal_request(
        "bucket".to_string(),
        "path/to/object".to_string(),
        None,
        HealScanMode::Deep,
        HealChannelPriority::Low,
    );

    assert_eq!(request.bucket, "bucket");
    assert_eq!(request.object_prefix.as_deref(), Some("path/to/object"));
    assert!(request.object_version_id.is_none());
    assert_eq!(request.scan_mode, Some(HealScanMode::Deep));
    assert_eq!(request.priority, HealChannelPriority::Low);
    assert_eq!(request.source, HealRequestSource::Scanner);
    assert_eq!(request.remove_corrupted, Some(false));
    assert_eq!(request.recreate_missing, Some(false));
}

#[test]
fn pending_scanner_heal_removal_requires_an_exact_version() {
    let known = Uuid::new_v4().to_string();
    let nil = Uuid::nil().to_string();
    for (id, removable) in [
        (None, false),
        (Some(""), false),
        (Some("invalid"), false),
        (Some(nil.as_str()), false),
        (Some(known.as_str()), HEAL_DELETE_DANGLING),
    ] {
        let entry = pending_heal(PendingScannerHealKind::Object, "bucket", Some("object"), id, 0, 1);
        let request = build_pending_scanner_heal_request(&entry).expect("object request");
        assert_eq!(request.remove_corrupted, Some(removable));
    }
}

#[test]
fn test_build_non_destructive_object_heal_request_disables_removal() {
    let request = build_non_destructive_object_heal_request(
        "bucket".to_string(),
        "path/to/object".to_string(),
        HealScanMode::Deep,
        HealChannelPriority::High,
    );

    assert_eq!(request.object_version_id, None);
    assert_eq!(request.remove_corrupted, Some(false));
    assert_eq!(request.recreate_missing, Some(false));
    assert_eq!(request.source, HealRequestSource::Scanner);
}

#[test]
fn test_build_bucket_heal_request_disables_recreate_for_scanner() {
    let request = build_bucket_heal_request("bucket".to_string(), HealChannelPriority::Low);

    assert_eq!(request.bucket, "bucket");
    assert_eq!(request.priority, HealChannelPriority::Low);
    assert_eq!(request.source, HealRequestSource::Scanner);
    assert_eq!(request.recreate_missing, Some(false));
}

fn pending_heal(
    kind: PendingScannerHealKind,
    bucket: &str,
    object: Option<&str>,
    version_id: Option<&str>,
    last_attempt: u64,
    attempts: u32,
) -> PendingScannerHeal {
    PendingScannerHeal {
        kind,
        bucket: bucket.to_string(),
        object: object.map(ToOwned::to_owned),
        version_id: version_id.map(ToOwned::to_owned),
        scan_mode: HealScanMode::Deep,
        first_seen: FolderScanner::now_secs(),
        last_attempt,
        attempts,
        last_admission_result: "full".to_string(),
        last_admission_reason: "none".to_string(),
    }
}

#[tokio::test]
async fn mrf_ownership_legacy_notices_preserve_pending_entries() {
    use rustfs_common::mrf_channel::note_mrf_repaired;

    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(u64::MAX, usize::MAX, &mut scanner, temp_dir);
    scanner.new_cache.info.name = "bucket".to_string();
    scanner.heal_object_select = 1;

    let version = Uuid::new_v4().to_string();
    scanner.new_cache.info.pending_heals = vec![
        pending_heal(PendingScannerHealKind::Object, "bucket", Some("object-a"), None, 1, 1),
        pending_heal(PendingScannerHealKind::Object, "bucket", Some("object-b"), Some(&version), 1, 1),
        pending_heal(PendingScannerHealKind::Object, "bucket", Some("object-c"), None, 1, 1),
        pending_heal(
            PendingScannerHealKind::Object,
            "bucket",
            Some("object-c"),
            Some("00000000-0000-0000-0000-000000000001"),
            1,
            1,
        ),
        pending_heal(PendingScannerHealKind::Bucket, "bucket", None, None, 1, 1),
        pending_heal(PendingScannerHealKind::Object, "other-bucket", Some("object-a"), None, 1, 1),
    ];

    note_mrf_repaired("bucket", "object-a", None);
    note_mrf_repaired("bucket", "object-b", Some(*Uuid::parse_str(&version).unwrap().as_bytes()));
    // Neither nil nor a matching version proves incarnation, scope or owner.
    note_mrf_repaired("bucket", "object-c", Some([0u8; 16]));
    // A notice for a target the ledger does not track must be a no-op.
    note_mrf_repaired("bucket", "object-untracked", None);

    scanner
        .retry_pending_scanner_heals()
        .await
        .expect("retry pass should succeed");

    let survivors: Vec<(PendingScannerHealKind, &str, Option<&str>, Option<&str>)> = scanner
        .new_cache
        .info
        .pending_heals
        .iter()
        .map(|entry| (entry.kind, entry.bucket.as_str(), entry.object.as_deref(), entry.version_id.as_deref()))
        .collect();
    assert_eq!(
        survivors,
        vec![
            (PendingScannerHealKind::Object, "bucket", Some("object-a"), None),
            (PendingScannerHealKind::Object, "bucket", Some("object-b"), Some(version.as_str())),
            (PendingScannerHealKind::Object, "bucket", Some("object-c"), None),
            (
                PendingScannerHealKind::Object,
                "bucket",
                Some("object-c"),
                Some("00000000-0000-0000-0000-000000000001")
            ),
            (PendingScannerHealKind::Bucket, "bucket", None, None),
            (PendingScannerHealKind::Object, "other-bucket", Some("object-a"), None),
        ]
    );
}

#[test]
fn test_pending_heal_reconstructs_bucket_request() {
    let pending = pending_heal(PendingScannerHealKind::Bucket, "bucket", None, None, 1, 1);

    let request = build_pending_scanner_heal_request(&pending).expect("bucket request should rebuild");

    assert_eq!(request.bucket, "bucket");
    assert_eq!(request.priority, HealChannelPriority::High);
    assert_eq!(request.source, HealRequestSource::Scanner);
    assert_eq!(request.recreate_missing, Some(false));
    assert!(request.object_prefix.is_none());
}

#[test]
fn test_pending_heal_reconstructs_object_request_with_version() {
    let pending = pending_heal(PendingScannerHealKind::Object, "bucket", Some("path/to/object"), Some("version-a"), 1, 1);

    let request = build_pending_scanner_heal_request(&pending).expect("object request should rebuild");

    assert_eq!(request.bucket, "bucket");
    assert_eq!(request.object_prefix.as_deref(), Some("path/to/object"));
    assert_eq!(request.object_version_id.as_deref(), Some("version-a"));
    assert_eq!(request.scan_mode, Some(HealScanMode::Deep));
    assert_eq!(request.priority, HealChannelPriority::High);
    assert_eq!(request.source, HealRequestSource::Scanner);
}

#[test]
fn test_pending_heal_reconstructs_unversioned_request_without_removal() {
    let pending = pending_heal(PendingScannerHealKind::Object, "bucket", Some("object"), None, 1, 1);

    let request = build_pending_scanner_heal_request(&pending).expect("unversioned object request should rebuild");

    assert!(request.object_version_id.is_none());
    assert_eq!(request.remove_corrupted, Some(false));
    assert_eq!(request.recreate_missing, Some(false));
}

#[tokio::test]
async fn test_pending_heal_reason_preserves_sub_quorum_discovery() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(u64::MAX, usize::MAX, &mut scanner, temp_dir);

    scanner.update_pending_scanner_heal_after_admission(
        PendingScannerHealKind::Object,
        "bucket",
        Some("object"),
        Some("version-a"),
        HealScanMode::Deep,
        HealAdmissionResult::Full,
    );
    scanner.mark_pending_scanner_heal_reason(
        PendingScannerHealKind::Object,
        "bucket",
        Some("object"),
        Some("version-a"),
        "sub_quorum_metadata",
    );

    assert_eq!(scanner.new_cache.info.pending_heals.len(), 1);
    assert_eq!(scanner.new_cache.info.pending_heals[0].last_admission_reason, "sub_quorum_metadata");
}

#[test]
fn test_pending_heal_retry_candidates_respect_cap_and_order() {
    let pending: Vec<PendingScannerHeal> = (0..(MAX_PENDING_SCANNER_HEAL_RETRIES_PER_BUCKET + 2))
        .map(|idx| {
            pending_heal(
                PendingScannerHealKind::Object,
                "bucket",
                Some(&format!("object-{idx:03}")),
                None,
                idx as u64,
                1,
            )
        })
        .collect();

    let candidates = pending_scanner_heal_retry_candidates(&pending, "bucket");

    assert_eq!(candidates.len(), MAX_PENDING_SCANNER_HEAL_RETRIES_PER_BUCKET);
    assert_eq!(candidates.first().and_then(|entry| entry.object.as_deref()), Some("object-000"));
    assert_eq!(candidates.last().and_then(|entry| entry.object.as_deref()), Some("object-127"));
}

#[tokio::test]
async fn test_pending_heal_prune_expires_stale_entries() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(u64::MAX, usize::MAX, &mut scanner, temp_dir);
    scanner.new_cache.info.name = "bucket".to_string();

    let mut stale = pending_heal(PendingScannerHealKind::Object, "bucket", Some("stale"), None, 1, 1);
    stale.first_seen = FolderScanner::now_secs().saturating_sub(MAX_PENDING_SCANNER_HEAL_AGE_SECS + 1);
    let fresh = pending_heal(PendingScannerHealKind::Object, "bucket", Some("fresh"), None, 1, 1);
    scanner.new_cache.info.pending_heals = vec![stale, fresh];

    scanner.prune_pending_scanner_heals();

    assert_eq!(scanner.new_cache.info.pending_heals.len(), 1);
    assert_eq!(scanner.new_cache.info.pending_heals[0].object.as_deref(), Some("fresh"));
    assert!(scanner.pending_heals_changed);
}

#[tokio::test]
async fn test_pending_heal_update_keeps_stale_entry_until_retry_prune() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(u64::MAX, usize::MAX, &mut scanner, temp_dir);
    scanner.new_cache.info.name = "bucket".to_string();

    let mut stale = pending_heal(PendingScannerHealKind::Object, "bucket", Some("object"), None, 1, 1);
    stale.first_seen = FolderScanner::now_secs().saturating_sub(MAX_PENDING_SCANNER_HEAL_AGE_SECS + 1);
    scanner.new_cache.info.pending_heals = vec![stale];

    scanner.update_pending_scanner_heal_after_admission(
        PendingScannerHealKind::Object,
        "bucket",
        Some("object"),
        None,
        HealScanMode::Deep,
        HealAdmissionResult::Dropped(HealAdmissionDropReason::QueueFull),
    );

    assert_eq!(scanner.new_cache.info.pending_heals.len(), 1);
    assert_eq!(scanner.new_cache.info.pending_heals[0].attempts, 1);
    assert_eq!(scanner.new_cache.info.pending_heals[0].object.as_deref(), Some("object"));
}

#[tokio::test]
async fn test_pending_heal_queue_full_deduplicates_object_entry() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(u64::MAX, usize::MAX, &mut scanner, temp_dir);
    scanner.new_cache.info.name = "bucket".to_string();

    scanner.update_pending_scanner_heal_after_admission(
        PendingScannerHealKind::Object,
        "bucket",
        Some("object"),
        Some("version-a"),
        HealScanMode::Deep,
        HealAdmissionResult::Full,
    );
    scanner.update_pending_scanner_heal_after_admission(
        PendingScannerHealKind::Object,
        "bucket",
        Some("object"),
        Some("version-a"),
        HealScanMode::Deep,
        HealAdmissionResult::Dropped(HealAdmissionDropReason::QueueFull),
    );

    assert_eq!(scanner.new_cache.info.pending_heals.len(), 1);
    let pending = &scanner.new_cache.info.pending_heals[0];
    assert_eq!(pending.object.as_deref(), Some("object"));
    assert_eq!(pending.version_id.as_deref(), Some("version-a"));
    assert_eq!(pending.attempts, 1);
    assert_eq!(pending.last_admission_result, "dropped");
    assert_eq!(pending.last_admission_reason, "queue_full");
    assert!(scanner.pending_heals_changed);
}

#[tokio::test]
async fn mrf_ownership_admission_preserves_existing_pending() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(u64::MAX, usize::MAX, &mut scanner, temp_dir);

    scanner.update_pending_scanner_heal_after_admission(
        PendingScannerHealKind::Object,
        "bucket",
        Some("object"),
        None,
        HealScanMode::Normal,
        HealAdmissionResult::Full,
    );
    scanner.update_pending_scanner_heal_after_admission(
        PendingScannerHealKind::Object,
        "bucket",
        Some("object"),
        None,
        HealScanMode::Normal,
        HealAdmissionResult::Accepted,
    );

    assert_eq!(scanner.new_cache.info.pending_heals.len(), 1);
    assert_eq!(scanner.new_cache.info.pending_heals[0].last_admission_result, "accepted");

    scanner.update_pending_scanner_heal_after_admission(
        PendingScannerHealKind::Bucket,
        "bucket",
        None,
        None,
        HealScanMode::Normal,
        HealAdmissionResult::Full,
    );
    scanner.update_pending_scanner_heal_after_admission(
        PendingScannerHealKind::Bucket,
        "bucket",
        None,
        None,
        HealScanMode::Normal,
        HealAdmissionResult::Merged,
    );

    assert_eq!(scanner.new_cache.info.pending_heals.len(), 2);
    assert_eq!(scanner.new_cache.info.pending_heals[1].last_admission_result, "merged");
}

#[tokio::test]
async fn mrf_ownership_policy_drop_does_not_discharge_existing_pending() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(u64::MAX, usize::MAX, &mut scanner, temp_dir);

    scanner.update_pending_scanner_heal_after_admission(
        PendingScannerHealKind::Object,
        "bucket",
        Some("object"),
        None,
        HealScanMode::Normal,
        HealAdmissionResult::Dropped(HealAdmissionDropReason::PolicyDropped),
    );
    assert!(scanner.new_cache.info.pending_heals.is_empty());

    scanner.update_pending_scanner_heal_after_admission(
        PendingScannerHealKind::Object,
        "bucket",
        Some("object"),
        None,
        HealScanMode::Normal,
        HealAdmissionResult::Full,
    );
    scanner.update_pending_scanner_heal_after_admission(
        PendingScannerHealKind::Object,
        "bucket",
        Some("object"),
        None,
        HealScanMode::Normal,
        HealAdmissionResult::Dropped(HealAdmissionDropReason::PolicyDropped),
    );

    assert_eq!(scanner.new_cache.info.pending_heals.len(), 1);
}

#[test]
fn test_partial_cache_is_useful_when_pending_heals_changed() {
    let root = DataUsageEntry::default();

    assert!(!partial_cache_is_useful(&root, false));
    assert!(partial_cache_is_useful(&root, true));
}

fn metadata_for_object(bucket: &str, object: &str) -> Vec<u8> {
    let mut meta = FileMeta::new();
    meta.add_version(FileInfo {
        volume: bucket.to_string(),
        name: object.to_string(),
        mod_time: Some(OffsetDateTime::now_utc()),
        ..Default::default()
    })
    .expect("test metadata version should be accepted");
    meta.marshal_msg().expect("test metadata should marshal")
}

fn metadata_for_object_version(bucket: &str, object: &str, version_id: Option<Uuid>) -> Vec<u8> {
    let mut file_info = FileInfo::new(object, 4, 2);
    file_info.volume = bucket.to_string();
    file_info.name = object.to_string();
    file_info.version_id = version_id;
    file_info.versioned = version_id.is_some();
    file_info.mod_time = Some(OffsetDateTime::now_utc());
    file_info.size = 1;

    let mut meta = FileMeta::new();
    meta.add_version(file_info).expect("test metadata version should be accepted");
    meta.marshal_msg().expect("test metadata should marshal")
}

#[tokio::test]
#[serial]
async fn test_scan_folder_keeps_old_cache_bounded_by_loaded_entries() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());
    scanner.old_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.name = "bucket".to_string();
    scanner.is_erasure_mode = true;
    for directory in 0..16 {
        for object in 0..32 {
            write_test_object_metadata(&temp_dir, "bucket", &format!("dir-{directory:03}/obj-{object:03}")).await;
        }
    }
    let initial_capacity = scanner.old_cache.cache.capacity();
    let mut into = DataUsageEntry::default();
    scanner
        .scan_folder(
            CancellationToken::new(),
            CachedFolder {
                name: "bucket".to_string(),
                parent: None,
                object_heal_prob_div: 1,
            },
            &mut into,
        )
        .await
        .expect("scan object directory tree");
    assert_eq!(
        scanner
            .new_cache
            .size_recursive(&hash_path("bucket").0)
            .expect("scanned root totals")
            .objects,
        512,
        "all object directories must still be counted",
    );
    assert!(scanner.old_cache.cache.is_empty(), "lookups must not retain visited object placeholders");
    assert_eq!(
        scanner.old_cache.cache.capacity(),
        initial_capacity,
        "old cache must not allocate a growing table"
    );
}

async fn write_test_object_metadata(root: &std::path::Path, bucket: &str, object: &str) {
    write_test_object_metadata_bytes(root, bucket, object, &metadata_for_object(bucket, object)).await;
}

async fn write_test_object_metadata_bytes(root: &std::path::Path, bucket: &str, object: &str, metadata: &[u8]) {
    let object_dir = root.join(bucket).join(object);
    tokio::fs::create_dir_all(&object_dir)
        .await
        .expect("failed to create test object directory");
    tokio::fs::write(object_dir.join("xl.meta"), metadata)
        .await
        .expect("failed to write test object metadata");
}

fn test_metadata_resolver(bucket: &str) -> MetadataResolutionParams {
    MetadataResolutionParams {
        bucket: bucket.to_string(),
        dir_quorum: 2,
        obj_quorum: 2,
        ..Default::default()
    }
}

#[test]
fn test_resolve_object_heal_entry_allows_plain_unresolved_fallback() {
    let entries = MetaCacheEntries(vec![Some(MetaCacheEntry {
        name: "object".to_string(),
        metadata: vec![1, 2, 3],
        ..Default::default()
    })]);

    let entry = resolve_object_heal_entry(&entries, test_metadata_resolver("bucket"))
        .expect("plain object fallback should be eligible for heal");

    assert_eq!(entry.name, "object");
}

#[test]
fn test_resolve_object_heal_entry_skips_unresolved_trailing_slash_fallback() {
    let entries = MetaCacheEntries(vec![Some(MetaCacheEntry {
        name: "object/".to_string(),
        metadata: vec![1, 2, 3],
        ..Default::default()
    })]);

    assert!(
        resolve_object_heal_entry(&entries, test_metadata_resolver("bucket")).is_none(),
        "unresolved trailing-slash fallback must not be submitted as an object heal"
    );
}

#[test]
fn test_resolve_object_heal_entry_skips_resolved_empty_directory_candidate() {
    let entries = MetaCacheEntries(vec![
        Some(MetaCacheEntry {
            name: "object/".to_string(),
            metadata: Vec::new(),
            ..Default::default()
        }),
        Some(MetaCacheEntry {
            name: "object/".to_string(),
            metadata: Vec::new(),
            ..Default::default()
        }),
    ]);

    assert!(
        resolve_object_heal_entry(&entries, test_metadata_resolver("bucket")).is_none(),
        "resolved empty directory candidates must not be submitted as object heals"
    );
}

#[test]
fn test_resolve_object_heal_entry_skips_only_empty_directory_fallback_candidates() {
    let entries = MetaCacheEntries(vec![
        Some(MetaCacheEntry {
            name: "object/".to_string(),
            metadata: Vec::new(),
            ..Default::default()
        }),
        Some(MetaCacheEntry {
            name: "prefix/".to_string(),
            metadata: Vec::new(),
            ..Default::default()
        }),
    ]);

    assert!(
        resolve_object_heal_entry(&entries, test_metadata_resolver("bucket")).is_none(),
        "unresolved fallback must ignore empty directory candidates"
    );
}

#[test]
fn test_resolve_object_heal_entry_uses_plain_fallback_after_trailing_slash() {
    let entries = MetaCacheEntries(vec![
        Some(MetaCacheEntry {
            name: "object/".to_string(),
            metadata: vec![1, 2, 3],
            ..Default::default()
        }),
        Some(MetaCacheEntry {
            name: "object".to_string(),
            metadata: vec![1, 2, 3],
            ..Default::default()
        }),
    ]);

    let entry = resolve_object_heal_entry(&entries, test_metadata_resolver("bucket"))
        .expect("plain object fallback should remain eligible after a trailing-slash candidate");

    assert_eq!(entry.name, "object");
}

#[test]
fn test_resolve_object_heal_entry_uses_plain_fallback_after_empty_directory_candidate() {
    let entries = MetaCacheEntries(vec![
        Some(MetaCacheEntry {
            name: "object/".to_string(),
            metadata: Vec::new(),
            ..Default::default()
        }),
        Some(MetaCacheEntry {
            name: "object".to_string(),
            metadata: vec![1, 2, 3],
            ..Default::default()
        }),
    ]);

    let entry = resolve_object_heal_entry(&entries, test_metadata_resolver("bucket"))
        .expect("plain object fallback should remain eligible after an empty directory candidate");

    assert_eq!(entry.name, "object");
}

#[test]
fn test_resolve_object_heal_entry_preserves_resolved_trailing_slash_object() {
    let metadata = metadata_for_object("bucket", "object/");
    let entries = MetaCacheEntries(vec![
        Some(MetaCacheEntry {
            name: "object/".to_string(),
            metadata: metadata.clone(),
            ..Default::default()
        }),
        Some(MetaCacheEntry {
            name: "object/".to_string(),
            metadata,
            ..Default::default()
        }),
    ]);

    let entry = resolve_object_heal_entry(&entries, test_metadata_resolver("bucket"))
        .expect("resolved trailing-slash object should remain eligible");

    assert_eq!(entry.name, "object/");
    assert!(entry.is_object_dir());
}

#[test]
fn test_disk_errors_are_only_missing_paths_accepts_missing_mix() {
    let errs = vec![
        Some(DiskError::FileNotFound),
        None,
        Some(DiskError::FileVersionNotFound),
        Some(DiskError::VolumeNotFound),
    ];

    assert!(disk_errors_are_only_missing_paths(&errs));
}

#[test]
fn test_disk_errors_are_only_missing_paths_rejects_empty_or_actionable_errors() {
    assert!(!disk_errors_are_only_missing_paths(&[None, None]));
    assert!(!disk_errors_are_only_missing_paths(&[
        Some(DiskError::FileNotFound),
        Some(DiskError::Timeout),
    ]));
}

#[test]
fn test_effective_object_heal_scan_mode_keeps_normal_when_bitrot_disabled() {
    let now = OffsetDateTime::now_utc();
    assert_eq!(effective_object_heal_scan_mode(false, Some(now), now), HealScanMode::Normal);
}

#[test]
fn test_effective_object_heal_scan_mode_downgrades_recent_object_to_normal() {
    let now = OffsetDateTime::now_utc();
    let recent = now - time::Duration::seconds(5);
    assert_eq!(effective_object_heal_scan_mode(true, Some(recent), now), HealScanMode::Normal);
}

#[test]
fn test_effective_object_heal_scan_mode_keeps_old_object_deep() {
    let now = OffsetDateTime::now_utc();
    let old = now - time::Duration::seconds((DEFAULT_SCANNER_DEEP_VERIFY_COOLDOWN_SECS as i64) + 5);
    assert_eq!(effective_object_heal_scan_mode(true, Some(old), now), HealScanMode::Deep);
}

#[test]
fn test_heal_priority_label_matches_priority_names() {
    assert_eq!(heal_priority_label(HealChannelPriority::Low), "low");
    assert_eq!(heal_priority_label(HealChannelPriority::Normal), "normal");
    assert_eq!(heal_priority_label(HealChannelPriority::High), "high");
    assert_eq!(heal_priority_label(HealChannelPriority::Critical), "critical");
}

#[test]
fn test_describe_heal_admission_formats_unadmitted_results() {
    assert_eq!(describe_heal_admission(HealAdmissionResult::Accepted), "accepted");
    assert_eq!(describe_heal_admission(HealAdmissionResult::Merged), "merged");
    assert_eq!(describe_heal_admission(HealAdmissionResult::Full), "queue_full");
    assert_eq!(
        describe_heal_admission(HealAdmissionResult::Dropped(
            rustfs_heal_contracts::heal_channel::HealAdmissionDropReason::QueueFull
        )),
        "dropped:queue_full"
    );
}

#[tokio::test]
async fn scanner_trace_helpers_emit_expected_events() {
    let mut trace = rustfs_common::trace_bus::subscribe_trace_events();

    emit_scanner_folder_trace(
        "/tmp/rustfs-scanner-trace",
        "/tmp/rustfs-scanner-trace/bucket-a/folder-a",
        7,
        Some(Instant::now()),
        "completed",
    );
    let folder = recv_scanner_trace_event(
        &mut trace,
        TraceFunc::ScannerFolder,
        Some("bucket-a"),
        Some("folder-a"),
        Some("completed"),
    )
    .await;
    assert_eq!(trace_attr_string(&folder, "objects").as_deref(), Some("7"));

    emit_scanner_ilm_action_trace("bucket-a", "object-a", IlmAction::DeleteAction, 2, true, Some(Instant::now()));
    let ilm = recv_scanner_trace_event(
        &mut trace,
        TraceFunc::ScannerIlmAction,
        Some("bucket-a"),
        Some("object-a"),
        Some("queued"),
    )
    .await;
    assert_eq!(trace_attr_string(&ilm, "action").as_deref(), Some("delete"));
    assert_eq!(trace_attr_string(&ilm, "count").as_deref(), Some("2"));
    assert_eq!(trace_attr_string(&ilm, "queued").as_deref(), Some("true"));

    emit_scanner_heal_candidate_trace(ScannerHealCandidateTrace {
        candidate_type: "object",
        bucket: "bucket-a",
        object: Some("object-a"),
        version_id: Some("version-a"),
        priority: HealChannelPriority::High,
        scan_mode: Some(HealScanMode::Deep),
        result: Ok(HealAdmissionResult::Merged),
        started_at: Instant::now(),
    });
    let heal_candidate = recv_scanner_trace_event(
        &mut trace,
        TraceFunc::ScannerHealCandidate,
        Some("bucket-a"),
        Some("object-a"),
        Some("admitted"),
    )
    .await;
    assert_eq!(trace_attr_string(&heal_candidate, "candidate_type").as_deref(), Some("object"));
    assert_eq!(trace_attr_string(&heal_candidate, "priority").as_deref(), Some("high"));
    assert_eq!(trace_attr_string(&heal_candidate, "scan_mode").as_deref(), Some("deep"));
    assert_eq!(trace_attr_string(&heal_candidate, "version_id").as_deref(), Some("version-a"));
    assert_eq!(trace_attr_string(&heal_candidate, "admission").as_deref(), Some("merged"));
}

async fn recv_scanner_trace_event(
    trace: &mut rustfs_common::trace_bus::TraceSubscription,
    func: TraceFunc,
    bucket: Option<&str>,
    object: Option<&str>,
    state: Option<&str>,
) -> TraceEvent {
    for _ in 0..32 {
        let event = tokio::time::timeout(Duration::from_secs(1), trace.recv())
            .await
            .expect("scanner trace event should arrive")
            .expect("trace bus should stay open");
        if event.kind == TraceKind::Scanner
            && event.func == func
            && event.bucket.as_deref() == bucket
            && event.object.as_deref() == object
            && state.is_none_or(|state| trace_attr_string(&event, "state").as_deref() == Some(state))
        {
            return (*event).clone();
        }
    }

    panic!("expected scanner trace event {func:?} for bucket {bucket:?} object {object:?}");
}

fn trace_attr_string(event: &TraceEvent, key: &str) -> Option<String> {
    event.attrs.iter().find_map(|attr| {
        if attr.key != key {
            return None;
        }
        Some(match &attr.value {
            rustfs_common::trace_bus::TraceVal::Bool(value) => value.to_string(),
            rustfs_common::trace_bus::TraceVal::U64(value) => value.to_string(),
            rustfs_common::trace_bus::TraceVal::I64(value) => value.to_string(),
            rustfs_common::trace_bus::TraceVal::Str(value) => value.to_string(),
        })
    })
}

#[test]
fn test_build_high_priority_heal_admission_error_contains_context() {
    let err = build_high_priority_heal_admission_error(
        "object",
        "bucket-a",
        Some("path/to/object"),
        HealChannelPriority::High,
        HealAdmissionResult::Full,
    );

    let err_text = err.to_string();
    assert!(err_text.contains("type=object"));
    assert!(err_text.contains("bucket='bucket-a'"));
    assert!(err_text.contains("object='path/to/object'"));
    assert!(err_text.contains("priority=high"));
    assert!(err_text.contains("admission=queue_full"));
}

#[tokio::test]
async fn test_heal_actions_returns_actual_size_without_inline_heal() {
    let temp_dir = std::env::temp_dir();
    let file_type = std::fs::metadata(&temp_dir).unwrap().file_type();

    let mut item = ScannerItem {
        path: temp_dir.join("object").to_string_lossy().to_string(),
        bucket: "bucket".to_string(),
        prefix: "".to_string(),
        object_name: "object".to_string(),
        file_type,
        lifecycle: None,
        hourly_lifecycle: None,
        object_lock: None,
        replication: None,
        heal_scope: None,
        heal_enabled: true,
        heal_bitrot: true,
        debug: false,
        notification_bucket_incarnation: None,
    };
    let object_info = ObjectInfo {
        bucket: "bucket".to_string(),
        name: "object".to_string(),
        ..Default::default()
    };
    let mut size_summary = SizeSummary::default();

    let size = item.heal_actions(&object_info, 123, &mut size_summary, None).await;
    assert_eq!(size, 123);
}

#[tokio::test]
async fn stale_disk_abandons_nested_walk_without_failed_objects_or_heals() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir.clone()),
    };
    for object in ["prefix/a", "prefix/b", "other/c"] {
        write_test_object_metadata(&temp_dir, "bucket", object).await;
    }
    // The wrapper expects a formatted disk, but the mounted directory has no format.
    // Native directory listings still succeed; only the metadata read sees the fault.
    crate::storage_api::owner::EcstoreDiskAPI::set_disk_id(scanner.local_disk.as_ref(), Some(Uuid::new_v4()))
        .await
        .expect("bind the wrapper to its former disk identity");
    scanner.old_cache.info.name = "bucket".into();
    scanner.new_cache.info.name = "bucket".into();
    scanner.sleeper = DynamicSleeper::new(rustfs_config::ScannerSpeed::Fastest);
    let visits = Arc::new(std::sync::atomic::AtomicU64::new(0));
    scanner.object_metadata_visits = metrics::Counter::from_arc(visits.clone());
    let mut root = DataUsageEntry::default();
    let result = scanner
        .scan_folder(
            CancellationToken::new(),
            CachedFolder {
                name: "bucket".into(),
                parent: None,
                object_heal_prob_div: 1,
            },
            &mut root,
        )
        .await;
    assert!(
        matches!(result, Err(ScannerError::SourceUnavailable(ref err)) if matches!(err.as_ref(), StorageError::UnformattedDisk)),
        "{result:?}"
    );
    assert_eq!(visits.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert_eq!(root.failed_objects, 0);
    assert!(scanner.new_cache.info.failed_objects.is_empty());
    assert!(scanner.new_cache.info.pending_heals.is_empty());
}

#[tokio::test]
#[cfg(unix)]
#[serial]
async fn test_scan_folder_skips_unreadable_child_directory() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 0, &mut scanner, temp_dir.clone());

    let bucket_dir = temp_dir.join("bucket");
    let good_dir = bucket_dir.join("good");
    let bad_dir = bucket_dir.join("bad");

    std::fs::create_dir_all(&good_dir).expect("failed to create good dir");
    std::fs::create_dir_all(&bad_dir).expect("failed to create bad dir");
    std::fs::set_permissions(&bad_dir, std::fs::Permissions::from_mode(0o000)).expect("failed to remove bad dir permissions");

    scanner.old_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.name = "bucket".to_string();

    let folder = CachedFolder {
        name: "bucket".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };

    let mut into = DataUsageEntry::default();
    let result = scanner.scan_folder(CancellationToken::new(), folder, &mut into).await;

    std::fs::set_permissions(&bad_dir, std::fs::Permissions::from_mode(0o755)).expect("failed to restore bad dir permissions");

    assert!(result.is_ok(), "expected unreadable child directory to be skipped");
}

#[tokio::test]
#[serial]
async fn test_scan_folder_treats_child_removed_before_open_as_empty() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 0, &mut scanner, temp_dir.clone());

    // The parent listed `gone/`, then a concurrent delete removed it before the
    // child scan opened it.
    std::fs::create_dir_all(temp_dir.join("bucket")).expect("failed to create bucket dir");

    scanner.old_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.name = "bucket".to_string();

    let folder = CachedFolder {
        name: "bucket/gone".to_string(),
        parent: Some(hash_path("bucket")),
        object_heal_prob_div: 1,
    };

    let mut into = DataUsageEntry::default();
    let result = scanner.scan_folder(CancellationToken::new(), folder, &mut into).await;

    assert!(result.is_ok(), "expected a child removed before open to be skipped, got {result:?}");
    assert_eq!(into.objects, 0);
    assert_eq!(into.size, 0);
}

/// A child prefix that disappears between the parent listing and its open must
/// not be charged as a bucket sweep failure: the sweep still certifies the
/// bucket, so previously persisted `bucket_failure_debt` clears
/// (rustfs/rustfs#9543).
#[test]
#[serial]
fn vanished_child_directory_does_not_leave_bucket_failure_debt() {
    // The full-cycle fixture keeps many scanner futures live at once and
    // overflows libtest's default test-thread stack.
    let handle = std::thread::Builder::new()
        .name("scanner-vanished-child-debt".to_string())
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("vanished-child cycle runtime should build");
            runtime.block_on(vanished_child_directory_does_not_leave_bucket_failure_debt_case());
        })
        .expect("vanished-child cycle thread should spawn");
    if let Err(payload) = handle.join() {
        std::panic::resume_unwind(payload);
    }
}

async fn vanished_child_directory_does_not_leave_bucket_failure_debt_case() {
    const BUCKET: &str = "vanished-child-debt";
    let (_directory, store) = crate::scanner_io::tests::setup_local_scanner_store(1, 1).await;
    crate::scanner_io::clear_dirty_usage_buckets_for_tests();
    store
        .make_bucket(BUCKET, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    store
        .put_object(
            BUCKET,
            "keep/object",
            &mut ScannerPutObjReader::from_vec(vec![7; 13]),
            &ScannerObjectOptions::default(),
        )
        .await
        .expect("write object");
    crate::scanner_io::tests::wait_for_namespace_commit_tails(store.as_ref()).await;

    // Cycle 1: a failed bucket sweep persists debt for BUCKET.
    let failing = crate::scanner_io::tests::fail_coordinator_bucket_scan(BUCKET);
    let (failed, _) = crate::scanner_io::tests::run_full_cycle_with_usage(&store, 1).await;
    assert!(failed.has_failed_dirty_usage(), "the forced sweep failure must be recorded");
    drop(failing);
    let set = store.pools[0].disk_set[0].clone();
    let mut cache = DataUsageCache::default();
    cache
        .load(set.clone(), DATA_USAGE_CACHE_NAME)
        .await
        .expect("load persisted service ledger");
    let first = cache.info.scan_bucket_service.as_ref().expect("service ledger").buckets[BUCKET];
    assert!(first.failure_debt > 0, "the failed sweep must leave debt");
    assert!(
        first.service_quanta >= 1,
        "the failed sweep must be admitted into the service ledger: {first:?}"
    );

    // Cycle 2: the bucket's `gone` child is removed before the walk opens it.
    let disk = crate::scanner_io::scanner_set_disk_inventory(&set)
        .await
        .pop()
        .expect("fixture disk inventory");
    let bucket_root = crate::storage_api::owner::EcstoreDiskAPI::path(disk.as_ref()).join(BUCKET);
    tokio::fs::create_dir_all(bucket_root.join("gone"))
        .await
        .expect("create the child directory that will vanish");
    let vanished = bucket_root.join("gone");
    let _vanished = erasure_probe::OrderedDirectory::fail_open(&vanished, ErrorKind::NotFound);
    let (swept, usage) = crate::scanner_io::tests::run_full_cycle_with_usage(&store, 2).await;
    let fail_open_hits = erasure_probe::fail_open_hits(&vanished);
    assert!(
        fail_open_hits >= 1,
        "the vanished child's directory open must be injected, not skipped: {fail_open_hits}"
    );
    assert_eq!(swept.status, crate::scanner_io::ScannerCycleStatus::Complete, "{swept:?}");
    assert!(
        !swept.has_failed_dirty_usage(),
        "a vanished child must not fail the bucket sweep: {swept:?}"
    );
    assert_eq!(usage.expect("a complete cycle publishes usage").buckets_usage[BUCKET].objects_count, 1);
    cache = DataUsageCache::default();
    cache.load(set, DATA_USAGE_CACHE_NAME).await.expect("reload service ledger");
    let ledger = cache.info.scan_bucket_service.expect("service ledger");
    let second = ledger.buckets[BUCKET];
    assert_eq!(
        second.failure_debt, 0,
        "the completed sweep must pay off the bucket's failure debt: first={first:?} second={second:?}"
    );
    assert!(
        second.service_quanta > first.service_quanta && second.service_quanta >= 2,
        "the service ledger must continue across both cycles instead of restarting: first={first:?} second={second:?}"
    );
    assert_eq!(
        second.incarnation, first.incarnation,
        "the bucket incarnation must survive both cycles: first={first:?} second={second:?}"
    );
    assert!(second.last_certified.is_some());
    crate::scanner_io::clear_dirty_usage_buckets_for_tests();
}

#[cfg(unix)]
#[tokio::test]
#[serial]
async fn scan_folder_charges_each_enumerated_entry_to_the_disk_budget() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());
    let bucket_dir = temp_dir.join("bucket");
    tokio::fs::create_dir_all(&bucket_dir)
        .await
        .expect("failed to create bucket directory");
    for name in ["one", "two", "three"] {
        symlink("missing-target", bucket_dir.join(name)).expect("failed to create dangling symlink");
    }

    scanner.sleeper = SCANNER_SLEEPER.for_disk(&temp_dir);
    scanner.old_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.name = "bucket".to_string();

    let folder = CachedFolder {
        name: "bucket".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    let mut into = DataUsageEntry::default();
    scanner
        .scan_folder(CancellationToken::new(), folder, &mut into)
        .await
        .expect("directory enumeration should complete");

    let disk = temp_dir.to_string_lossy();
    let status = crate::sleeper::scanner_disk_io_budget_status()
        .into_iter()
        .find(|status| status.disk == disk)
        .expect("scanner disk budget should expose its charge count");
    assert_eq!(status.charged_ops, 7, "one directory open, three entries, and three target stats");
}

#[tokio::test]
#[serial]
async fn scan_folder_budgets_payload_entries_without_metadata_io() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let visits = metadata_visits::observe(&mut scanner);
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());
    let bucket_dir = temp_dir.join("bucket");
    tokio::fs::create_dir_all(&bucket_dir).await.expect("create bucket");
    for index in 0..33 {
        tokio::fs::write(bucket_dir.join(format!("part.{index}")), b"payload")
            .await
            .expect("create payload entry");
    }
    scanner.sleeper = DynamicSleeper::new(rustfs_config::ScannerSpeed::Fastest).for_disk_with_budget_for_tests(
        &temp_dir,
        crate::sleeper::ScannerDiskIoBudgetLimits {
            iops: Some(1_000_000),
            bytes_per_sec: Some(1_000_000),
        },
    );
    let mut into = DataUsageEntry::default();
    scanner
        .scan_folder(
            CancellationToken::new(),
            CachedFolder {
                name: "bucket".to_string(),
                parent: None,
                object_heal_prob_div: 1,
            },
            &mut into,
        )
        .await
        .expect("scan payload entries across a directory prefetch boundary");
    assert_eq!(visits.load(Ordering::Relaxed), 0, "payload enumeration is not a metadata visit");

    let status = crate::sleeper::scanner_disk_io_budget_status()
        .into_iter()
        .find(|status| status.disk == temp_dir.to_string_lossy())
        .expect("bound disk budget");
    assert_eq!(status.charged_ops, 34, "one directory open and 33 entries, without size stats or reads");
    assert_eq!(status.charged_bytes, 0);
    assert_eq!(into.objects, 0);
    assert_eq!(into.failed_objects, 0);
}

#[cfg(unix)]
#[tokio::test]
#[serial]
async fn scan_folder_reuses_symlink_size_without_bypassing_disk_validation() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());
    let object_dir = temp_dir.join("bucket/object");
    tokio::fs::create_dir_all(&object_dir).await.expect("create object directory");
    let metadata = metadata_for_object("bucket", "object");
    let target = temp_dir.join("metadata-target");
    tokio::fs::write(&target, &metadata).await.expect("write metadata target");
    symlink(&target, object_dir.join(STORAGE_FORMAT_FILE)).expect("create metadata symlink");
    scanner.sleeper = DynamicSleeper::new(rustfs_config::ScannerSpeed::Fastest).for_disk_with_budget_for_tests(
        &temp_dir,
        crate::sleeper::ScannerDiskIoBudgetLimits {
            iops: Some(1_000_000),
            bytes_per_sec: Some(1_000_000),
        },
    );
    let mut into = DataUsageEntry::default();
    scanner
        .scan_folder(
            CancellationToken::new(),
            CachedFolder {
                name: "bucket/object".to_string(),
                parent: None,
                object_heal_prob_div: 1,
            },
            &mut into,
        )
        .await
        .expect("scan symlinked object metadata");

    let status = crate::sleeper::scanner_disk_io_budget_status()
        .into_iter()
        .find(|status| status.disk == temp_dir.to_string_lossy())
        .expect("bound disk budget");
    assert_eq!(
        status.charged_ops, 4,
        "directory, entry, target stat, and read reservation without a second stat"
    );
    assert_eq!(status.charged_bytes, u64::try_from(metadata.len()).expect("metadata length fits u64"));
    assert_eq!(into.objects, 0, "the disk must continue rejecting symlinked metadata");
    assert_eq!(into.failed_objects, 1);
    assert!(
        scanner
            .new_cache
            .info
            .failed_objects
            .contains_key(object_dir.join(STORAGE_FORMAT_FILE).to_string_lossy().as_ref())
    );
}

#[tokio::test]
#[serial]
async fn test_scan_folder_missing_bucket_root_still_reports_not_found() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 0, &mut scanner, temp_dir.clone());

    scanner.old_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.name = "bucket".to_string();

    let folder = CachedFolder {
        name: "bucket".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };

    let mut into = DataUsageEntry::default();
    let result = scanner.scan_folder(CancellationToken::new(), folder, &mut into).await;

    assert!(
        matches!(&result, Err(ScannerError::Io(e)) if e.kind() == ErrorKind::NotFound),
        "expected a missing bucket root to keep reporting NotFound, got {result:?}"
    );
}

#[tokio::test]
#[serial]
async fn test_scan_folder_exits_when_abandoned_child_listing_finishes() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());
    let heal_starts = Arc::new(AtomicUsize::new(0));
    let heal_starts_clone = heal_starts.clone();
    let healed_versions = Arc::new(Mutex::new(Vec::new()));
    let healed_versions_clone = healed_versions.clone();
    let (_commands, mut heal_rx) = rustfs_heal_contracts::heal_channel::init_heal_channels()
        .expect("heal channels should initialize once for scanner tests");
    let _heal_responder = tokio::spawn(async move {
        while let Some(command) = heal_rx.recv().await {
            let rustfs_heal_contracts::heal_channel::HealReceiptCommand { request, response_tx } = command;
            {
                heal_starts_clone.fetch_add(1, Ordering::Relaxed);
                healed_versions_clone
                    .lock()
                    .expect("heal version capture lock should not be poisoned")
                    .push((request.object_prefix, request.object_version_id, request.pool_index, request.set_index));
                let _ = response_tx.send(Ok(rustfs_heal_contracts::heal_channel::HealAdmissionReceipt {
                    result: HealAdmissionResult::Accepted,
                    task_id: request.id,
                }));
            }
        }
    });

    let bucket = "src-archive";
    let object = "snapshots/37b3f20d941e2f5e6d99114d9bb2f3e67a8a2e5c9c4c5a1b0d6e7f8091a2b3c4";
    let orphan_version = Uuid::from_u128(0x1934);
    let shared_version = Uuid::from_u128(0x1935);
    let orphan_metadata = metadata_for_object_version(bucket, object, Some(orphan_version));
    let shared_metadata = metadata_for_object_version(bucket, object, Some(shared_version));
    write_test_object_metadata_bytes(&temp_dir, bucket, object, &orphan_metadata).await;
    let mut expected_metadata = vec![(temp_dir.join(bucket).join(object).join("xl.meta"), orphan_metadata.clone())];

    let mut disks = vec![scanner.local_disk.clone()];
    for disk_name in ["disk2", "disk3", "disk4"] {
        let disk_root = temp_dir.join(disk_name);
        write_test_object_metadata_bytes(&disk_root, bucket, object, &shared_metadata).await;
        expected_metadata.push((disk_root.join(bucket).join(object).join("xl.meta"), shared_metadata.clone()));
        let endpoint = Endpoint::try_from(disk_root.to_string_lossy().as_ref()).expect("failed to create extra disk endpoint");
        let disk = new_disk(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("failed to create extra disk");
        disks.push(disk);
    }

    scanner.heal_object_select = 1;
    scanner.disks = disks;
    scanner.disks_quorum = 2;
    let (options_tx, mut options_rx) = mpsc::unbounded_channel();
    scanner.list_path_raw_options_observer = Some(options_tx);
    scanner.old_cache.replace(
        &format!("{bucket}/{object}"),
        bucket,
        DataUsageEntry {
            objects: 1,
            ..Default::default()
        },
    );

    let mut into = DataUsageEntry::default();
    let folder = CachedFolder {
        name: bucket.to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };

    tokio::time::timeout(Duration::from_secs(2), scanner.scan_folder(CancellationToken::new(), folder, &mut into))
        .await
        .expect("scan_folder should not hang after list_path_raw finishes")
        .expect("scan_folder should finish successfully");

    let observed_options = tokio::time::timeout(Duration::from_secs(1), options_rx.recv())
        .await
        .expect("abandoned-child listing options should be observed promptly")
        .expect("abandoned-child listing options channel should remain open");
    assert_eq!(observed_options, (true, None, Some(SCANNER_LIST_PATH_RAW_STALL_TIMEOUT)));
    let root = scanner
        .new_cache
        .checked_flatten(bucket)
        .expect("healed cache must contain canonical child links");
    // The fixture intentionally exposes two divergent version histories, so
    // the scanner keeps both logical versions visible while discovering heals.
    assert_eq!(root.objects, 2);
    assert!(heal_starts.load(Ordering::Relaxed) > 0, "test must execute the heal child-link path");
    let orphan_version_text = orphan_version.to_string();
    assert!(
        healed_versions
            .lock()
            .expect("heal version capture lock should not be poisoned")
            .iter()
            .any(|(_, version, _, _)| version.as_deref() == Some(orphan_version_text.as_str())),
        "sub-quorum orphan version must be submitted as an exact heal candidate"
    );
    assert!(
        healed_versions
            .lock()
            .expect("heal scope capture lock should not be poisoned")
            .iter()
            .filter(|(object, _, _, _)| object.is_some())
            .all(|(_, _, pool, set)| (*pool, *set) == (Some(0), Some(0))),
        "high-priority discovered objects must retain the scanning disk's scope"
    );
    let bucket_admission = scanner
        .send_required_scanner_heal_request(
            PendingScannerHealKind::Bucket,
            bucket.to_string(),
            None,
            None,
            build_bucket_heal_request(bucket.to_string(), HealChannelPriority::High),
        )
        .await
        .expect("submit bucket request");
    assert_eq!(bucket_admission, HealAdmissionResult::Accepted);
    assert_eq!(
        healed_versions.lock().expect("read captured bucket scope").last(),
        Some(&(None, None, None, None)),
        "bucket healing must retain its cross-pool scope"
    );
    scanner.new_cache.info.name = bucket.to_string();
    scanner.new_cache.info.pending_heals = vec![pending_heal(
        PendingScannerHealKind::Object,
        bucket,
        Some("pending-object"),
        Some(&orphan_version_text),
        0,
        1,
    )];
    scanner
        .retry_pending_scanner_heals()
        .await
        .expect("retry persisted object heal");
    assert_eq!(
        healed_versions.lock().expect("read retried object scope").last(),
        Some(&(Some("pending-object".to_string()), Some(orphan_version_text.clone()), Some(0), Some(0))),
        "persisted retries must bind the current scanning disk"
    );
    let unscoped_endpoint = Endpoint::try_from(temp_dir.to_string_lossy().as_ref()).expect("parse uninitialized endpoint");
    scanner.local_disk = new_disk(
        &unscoped_endpoint,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .expect("open disk without initialized location");
    let request_count = healed_versions.lock().expect("count admitted requests").len();
    let deferred = scanner
        .send_required_scanner_heal_request(
            PendingScannerHealKind::Object,
            bucket.to_string(),
            Some("unscoped-object".to_string()),
            Some(orphan_version_text.clone()),
            build_object_heal_request(
                bucket.to_string(),
                "unscoped-object".to_string(),
                Some(orphan_version_text),
                HealScanMode::Deep,
                HealChannelPriority::High,
            ),
        )
        .await
        .expect("defer object with unknown disk location");
    assert_eq!(deferred, HealAdmissionResult::Full);
    assert_eq!(healed_versions.lock().expect("count unchanged admissions").len(), request_count);
    assert!(
        scanner
            .new_cache
            .info
            .pending_heals
            .iter()
            .any(|entry| entry.object.as_deref() == Some("unscoped-object")),
        "an unscoped high-priority object must remain pending"
    );
    for (path, expected) in expected_metadata {
        assert_eq!(
            tokio::fs::read(&path)
                .await
                .expect("scanner discovery must not delete metadata"),
            expected,
            "scanner discovery must not modify candidate metadata: {}",
            path.display()
        );
    }
}

#[tokio::test]
#[serial]
async fn test_scan_folder_xl_meta_named_directory_uses_namespace_descent() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());

    let bucket_dir = temp_dir.join("bucket");
    tokio::fs::create_dir_all(bucket_dir.join(STORAGE_FORMAT_FILE))
        .await
        .expect("failed to create xl.meta namespace directory");

    scanner.old_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.name = "bucket".to_string();
    scanner.is_erasure_mode = true;

    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &parent,
        crate::scanner_budget::ScannerCycleBudgetConfig {
            max_directories: Some(1),
            ..Default::default()
        },
    );
    let ctx = budget.token();
    scanner.budget = budget.clone();

    let folder = CachedFolder {
        name: "bucket".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };

    let mut into = DataUsageEntry::default();
    let result = scanner.scan_folder(ctx, folder, &mut into).await;

    assert!(
        result.is_err(),
        "an xl.meta namespace directory must be traversed instead of treated as object metadata"
    );
    assert!(budget.budget_elapsed());
    assert_eq!(budget.reason(), Some(crate::scanner_budget::ScannerCycleBudgetReason::Directories));
    assert!(budget.token().is_cancelled());
    assert!(budget.entries_visited() >= 1);
}

#[tokio::test(flavor = "current_thread")]
#[serial]
async fn test_scan_folder_corrupt_xl_meta_stops_erasure_data_dir_descent() {
    let logs = CapturedLogs::default();
    logs.capture(tracing::Level::ERROR, scan_corrupt_metadata_with_captured_logs(&logs))
        .await;
}

async fn scan_corrupt_metadata_with_captured_logs(logs: &CapturedLogs) {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let visits = metadata_visits::observe(&mut scanner);
    // Canonicalize for the "drive" field comparison (scanner resolves symlinks).
    let canonical_temp_dir = std::fs::canonicalize(&temp_dir).unwrap_or_else(|_| temp_dir.clone());
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());

    let object_dir = temp_dir.join("bucket").join("object");
    let data_dir = object_dir.join(Uuid::new_v4().to_string());
    tokio::fs::create_dir_all(&data_dir)
        .await
        .expect("failed to create erasure data directory");
    let metadata_path = object_dir.join(STORAGE_FORMAT_FILE);
    tokio::fs::write(&metadata_path, b"")
        .await
        .expect("failed to create corrupt object metadata");

    scanner.old_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.name = "bucket".to_string();
    scanner.is_erasure_mode = true;

    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &parent,
        crate::scanner_budget::ScannerCycleBudgetConfig {
            max_directories: Some(1),
            ..Default::default()
        },
    );
    scanner.budget = budget.clone();

    let folder = CachedFolder {
        name: "bucket/object".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    let mut into = DataUsageEntry::default();

    scanner
        .scan_folder(budget.token(), folder, &mut into)
        .await
        .expect("failed metadata must not make scanner descend into erasure data directories");

    assert_eq!(into.failed_objects, 1);
    assert_eq!(visits.load(Ordering::Relaxed), 1, "failed metadata reads still consume a visit");
    assert!(
        scanner
            .new_cache
            .info
            .failed_objects
            .contains_key(metadata_path.to_string_lossy().as_ref())
    );
    assert!(!budget.budget_elapsed());
    assert_eq!(budget.reason(), None);

    let captured = logs.contents();
    assert!(
        !captured.contains("failed to check XL2 v1 format"),
        "the context-free filemeta parser error must not be emitted"
    );
    let events = captured
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("captured scanner log should be valid JSON"))
        .filter(|line| line["fields"]["event"] == EVENT_SCANNER_METADATA_CORRUPT)
        .collect::<Vec<_>>();
    assert_eq!(
        events.len(),
        1,
        "one corrupt metadata observation must emit one scanner-owned diagnostic event"
    );
    let fields = &events[0]["fields"];
    assert_eq!(fields["component"], LOG_COMPONENT_SCANNER);
    assert_eq!(fields["subsystem"], LOG_SUBSYSTEM_FOLDER);
    assert_eq!(fields["drive"], canonical_temp_dir.to_string_lossy().as_ref());
    assert_eq!(fields["bucket"], "bucket");
    assert_eq!(fields["object"], "object");
    assert_eq!(fields["metadata_path"], metadata_path.to_string_lossy().as_ref());
    assert_eq!(fields["state"], "metadata_corrupt");

    let retry_budget = ScannerCycleBudget::new_with_progress_tracking(
        &parent,
        crate::scanner_budget::ScannerCycleBudgetConfig {
            max_directories: Some(1),
            ..Default::default()
        },
    );
    scanner.budget = retry_budget.clone();
    let retry_folder = CachedFolder {
        name: "bucket/object".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    let mut retry_into = DataUsageEntry::default();

    scanner
        .scan_folder(retry_budget.token(), retry_folder, &mut retry_into)
        .await
        .expect("cached metadata failure must still stop erasure data directory descent");

    assert_eq!(retry_into.failed_objects, 1, "a rebuilt entry must retain suppressed failure debt");
    assert!(!retry_budget.budget_elapsed());
    assert_eq!(retry_budget.reason(), None);

    #[cfg(unix)]
    {
        tokio::fs::remove_file(&metadata_path)
            .await
            .expect("failed to remove corrupt object metadata");
        tokio::fs::write(data_dir.join("part.1"), b"shard")
            .await
            .expect("failed to create erasure shard");
        scanner.new_cache.info.failed_objects.clear();
        let metadata_target = temp_dir.join("metadata-target");
        tokio::fs::create_dir(&metadata_target)
            .await
            .expect("failed to create metadata symlink target");
        std::os::unix::fs::symlink(&metadata_target, &metadata_path).expect("failed to create metadata directory symlink");

        let symlink_budget = ScannerCycleBudget::new_with_progress_tracking(
            &parent,
            crate::scanner_budget::ScannerCycleBudgetConfig {
                max_directories: Some(1),
                ..Default::default()
            },
        );
        scanner.budget = symlink_budget.clone();
        let symlink_folder = CachedFolder {
            name: "bucket/object".to_string(),
            parent: None,
            object_heal_prob_div: 1,
        };
        let mut symlink_into = DataUsageEntry::default();

        scanner
            .scan_folder(symlink_budget.token(), symlink_folder, &mut symlink_into)
            .await
            .expect("metadata symlink must still stop erasure data directory descent");

        assert_eq!(symlink_into.failed_objects, 1);
        assert!(
            scanner
                .new_cache
                .info
                .failed_objects
                .contains_key(metadata_path.to_string_lossy().as_ref())
        );
        assert!(!symlink_budget.budget_elapsed());
        assert_eq!(symlink_budget.reason(), None);
    }
}

#[tokio::test]
#[serial]
async fn test_scan_folder_missing_xl_meta_stops_erasure_data_dir_descent() {
    for erasure_healing in [false, true] {
        check_missing_xl_meta_with_external_parts(erasure_healing).await;
    }
}

async fn check_missing_xl_meta_with_external_parts(erasure_healing: bool) {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());

    let object_dir = temp_dir.join("bucket").join("object");
    let data_dir = object_dir.join(Uuid::new_v4().to_string());
    tokio::fs::create_dir_all(&data_dir)
        .await
        .expect("failed to create erasure data directory");
    tokio::fs::write(data_dir.join("part.1"), b"shard")
        .await
        .expect("failed to create erasure shard");
    let metadata_path = object_dir.join(STORAGE_FORMAT_FILE);

    scanner.old_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.name = "bucket".to_string();
    scanner.is_erasure_mode = erasure_healing;
    scanner.sleeper = DynamicSleeper::new(rustfs_config::ScannerSpeed::Fastest).for_disk_with_budget_for_tests(
        &temp_dir,
        crate::sleeper::ScannerDiskIoBudgetLimits {
            iops: Some(1_000_000),
            bytes_per_sec: None,
        },
    );

    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &parent,
        crate::scanner_budget::ScannerCycleBudgetConfig {
            max_directories: Some(1),
            ..Default::default()
        },
    );
    scanner.budget = budget.clone();
    let folder = CachedFolder {
        name: "bucket/object".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    let mut into = DataUsageEntry::default();

    scanner
        .scan_folder(budget.token(), folder, &mut into)
        .await
        .expect("missing metadata must not make scanner descend into erasure data directories");

    let disk_budget = crate::sleeper::scanner_disk_io_budget_status()
        .into_iter()
        .find(|status| status.disk == temp_dir.to_string_lossy())
        .expect("bound disk budget");
    assert_eq!(disk_budget.charged_ops, 4, "parent open/entry and part-directory probe open/entry");
    assert_eq!(into.failed_objects, 1);
    assert!(
        scanner
            .new_cache
            .info
            .failed_objects
            .contains_key(metadata_path.to_string_lossy().as_ref())
    );
    assert!(!budget.budget_elapsed());
    assert_eq!(budget.reason(), None);

    let retry_budget = ScannerCycleBudget::new_with_progress_tracking(
        &parent,
        crate::scanner_budget::ScannerCycleBudgetConfig {
            max_directories: Some(1),
            ..Default::default()
        },
    );
    scanner.budget = retry_budget.clone();
    let retry_folder = CachedFolder {
        name: "bucket/object".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    let mut retry_into = DataUsageEntry::default();

    scanner
        .scan_folder(retry_budget.token(), retry_folder, &mut retry_into)
        .await
        .expect("cached missing metadata must still stop erasure data directory descent");

    assert_eq!(retry_into.failed_objects, 1, "a rebuilt entry must retain suppressed failure debt");
    assert!(!retry_budget.budget_elapsed());
    assert_eq!(retry_budget.reason(), None);
}

#[tokio::test]
#[serial]
async fn test_scan_folder_uuid_namespace_part_name_directory_is_not_data_dir() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());

    let namespace_name = Uuid::new_v4().to_string();
    let namespace = temp_dir.join("bucket").join(&namespace_name);
    tokio::fs::create_dir_all(namespace.join("part.1"))
        .await
        .expect("failed to create UUID namespace with part-like child directory");
    let nil_uuid_namespace = temp_dir.join("bucket").join(Uuid::nil().to_string());
    tokio::fs::create_dir_all(&nil_uuid_namespace)
        .await
        .expect("failed to create nil UUID namespace");
    tokio::fs::write(nil_uuid_namespace.join("part.1"), b"namespace object")
        .await
        .expect("failed to create object in nil UUID namespace");

    scanner.old_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.name = "bucket".to_string();
    scanner.is_erasure_mode = true;
    let (sender, _receiver) = mpsc::channel(1);
    scanner.usage_updates = Some(ScannerUsageUpdates::new(sender, "bucket".to_string()));
    let namespace_hash = hash_path(&format!("bucket/{namespace_name}"));
    scanner.old_cache.replace_hashed(
        &namespace_hash,
        &Some(hash_path("bucket")),
        &DataUsageEntry {
            objects: 1,
            size: 16,
            ..Default::default()
        },
    );

    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &parent,
        crate::scanner_budget::ScannerCycleBudgetConfig {
            max_directories: Some(1),
            ..Default::default()
        },
    );
    scanner.budget = budget.clone();
    let folder = CachedFolder {
        name: "bucket".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    let mut into = DataUsageEntry::default();

    let result = scanner.scan_folder(budget.token(), folder, &mut into).await;

    assert!(result.is_err(), "part.N directories and nil UUID namespaces must remain traversable");
    assert!(budget.budget_elapsed());
    assert_eq!(budget.reason(), Some(crate::scanner_budget::ScannerCycleBudgetReason::Directories));
    assert!(scanner.new_cache.info.failed_objects.is_empty());
    assert!(
        scanner
            .usage_updates
            .as_ref()
            .expect("requested progress")
            .cache
            .find(&namespace_hash.key())
            .is_some(),
        "an existing UUID namespace must retain its cached subtree"
    );
}

#[tokio::test]
#[serial]
async fn test_scan_folder_non_erasure_metadata_keeps_namespace_descent() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());

    let folder_path = temp_dir.join("bucket").join("object");
    tokio::fs::create_dir_all(folder_path.join("child"))
        .await
        .expect("failed to create child namespace");
    tokio::fs::write(folder_path.join(STORAGE_FORMAT_FILE), b"")
        .await
        .expect("failed to create metadata-shaped file");

    scanner.old_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.name = "bucket".to_string();
    scanner.is_erasure_mode = false;

    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &parent,
        crate::scanner_budget::ScannerCycleBudgetConfig {
            max_directories: Some(1),
            ..Default::default()
        },
    );
    scanner.budget = budget.clone();
    let folder = CachedFolder {
        name: "bucket/object".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    let mut into = DataUsageEntry::default();

    let result = scanner.scan_folder(budget.token(), folder, &mut into).await;

    assert!(result.is_err(), "non-erasure scans must not stop at metadata-shaped files");
    assert!(budget.budget_elapsed());
    assert_eq!(budget.reason(), Some(crate::scanner_budget::ScannerCycleBudgetReason::Directories));
}

#[tokio::test]
#[serial]
async fn cache_reuse_gates_report_only_the_first_production_condition() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir);
    scanner.old_cache.info.name = "bucket".to_string();
    scanner.old_cache.replace("bucket", "", DataUsageEntry::default());
    scanner.old_cache.replace(
        "bucket/child",
        "bucket",
        DataUsageEntry {
            compacted: true,
            objects: 2,
            ..Default::default()
        },
    );
    let hash = hash_path("bucket/child");
    let folder = CachedFolder {
        name: "bucket".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    let child = CachedFolder {
        name: "bucket/child".to_string(),
        parent: Some(hash_path("bucket")),
        object_heal_prob_div: 1,
    };
    let abandoned = HashSet::from([hash.0.clone()]);
    let before = global_metrics().scan_observation().snapshot();

    assert!(!scanner.should_reuse_clean_root_child(&folder, &DataUsageEntry::default(), &child.name, &hash, &abandoned));
    let missing_scope = global_metrics().scan_observation().snapshot();
    assert_eq!(
        missing_scope.reuse_decisions["clean_prefix"].not_evaluated["missing_scope"],
        before.reuse_decisions["clean_prefix"].not_evaluated["missing_scope"] + 1
    );
    scanner.prefix_scan_scope = ScannerBucketPrefixScanScope::from_dirty_top_level_entries(HashSet::from(["dirty".to_string()]));
    scanner.is_erasure_mode = true;
    assert!(!scanner.should_reuse_clean_root_child(&folder, &DataUsageEntry::default(), &child.name, &hash, &abandoned));
    let erasure = global_metrics().scan_observation().snapshot();
    assert_eq!(
        erasure.reuse_decisions["clean_prefix"].blocked["erasure_health_required"],
        before.reuse_decisions["clean_prefix"].blocked["erasure_health_required"] + 1
    );
    assert_eq!(erasure.erasure_clean_prefix_walks, before.erasure_clean_prefix_walks + 1);

    assert!(!scanner.can_reuse_covered_namespace("bucket/child", true));
    scanner.old_cache.info.scan_progress = Some(crate::DataUsageScanProgress {
        started_plan: crate::DataUsageScanPlanDigest([1; 32]),
        requested_plan: crate::DataUsageScanPlanDigest([1; 32]),
    });
    assert!(!scanner.can_reuse_covered_namespace("bucket/child", true));
    assert!(!scanner.can_reuse_covered_namespace("bucket/child", false));
    scanner.resume_frontier = Some("bucket/child".to_string());
    scanner.resume_failed_paths = vec!["bucket/child/failed".to_string()];
    assert!(!scanner.can_reuse_covered_namespace("bucket/child", false));
    scanner.resume_failed_paths.clear();
    assert!(scanner.can_reuse_covered_namespace("bucket/child", false));
    let covered = global_metrics().scan_observation().snapshot();
    let reasons = &covered.reuse_decisions["covered_namespace"];
    let prior = &before.reuse_decisions["covered_namespace"];
    assert_eq!(reasons.not_evaluated["no_resume_sweep"], prior.not_evaluated["no_resume_sweep"] + 1);
    assert_eq!(reasons.blocked["compacted_parent"], prior.blocked["compacted_parent"] + 1);
    assert_eq!(reasons.blocked["missing_coverage"], prior.blocked["missing_coverage"] + 1);
    assert_eq!(reasons.blocked["cached_failures"], prior.blocked["cached_failures"] + 1);
    assert_eq!(reasons.eligible, prior.eligible + 1);

    with_var(ENV_DATA_USAGE_UPDATE_DIR_CYCLES, Some("16"), || {
        scanner.scan_mode = HealScanMode::Deep;
        assert_eq!(scanner.sampled_namespace_reuse(&hash, true, true), None);
        scanner.scan_mode = HealScanMode::Normal;
        assert_eq!(scanner.sampled_namespace_reuse(&hash, true, true), None);
        let replication: ReplicationConfig = serde_json::from_value(serde_json::json!({
            "config": { "role": "", "rules": [{ "destination": { "bucket": "arn:test" }, "id": "status", "prefix": "", "priority": 1, "status": "Enabled" }] },
            "remotes": crate::storage_api::EcstoreBucketTargets::default(),
        })).expect("active replication fixture");
        scanner.old_cache.info.replication = Some(Arc::new(replication));
        assert_eq!(scanner.sampled_namespace_reuse(&hash, true, false), None);
        scanner.old_cache.info.replication = None;
        assert_eq!(scanner.sampled_namespace_reuse(&hash, true, false), None);
        let rescan_cycle = (0..16)
            .find(|cycle| hash.mod_(*cycle, 16))
            .expect("hash is visited in one sampling cycle");
        scanner.old_cache.info.next_cycle = u64::from(rescan_cycle);
        assert_eq!(scanner.sampled_namespace_reuse(&hash, false, false), Some(false));
        scanner.old_cache.info.next_cycle = u64::from((rescan_cycle + 1) % 16);
        assert_eq!(scanner.sampled_namespace_reuse(&hash, false, false), Some(true));
    });
    let after = global_metrics().scan_observation().snapshot();
    let reasons = &after.reuse_decisions["namespace_sampling"];
    let prior = &before.reuse_decisions["namespace_sampling"];
    for label in ["deep_scan", "forward_sweep", "active_replication"] {
        assert_eq!(
            reasons.not_evaluated[label],
            prior.not_evaluated[label] + 1,
            "first sampling condition {label}"
        );
    }
    assert_eq!(reasons.blocked["compacted_parent"], prior.blocked["compacted_parent"] + 1);
    assert_eq!(reasons.blocked["selected_for_walk"], prior.blocked["selected_for_walk"] + 1);
    assert_eq!(reasons.eligible, prior.eligible + 1);
    for (kind, reuse) in &after.cache_reuse {
        assert_eq!(reuse.count, before.cache_reuse[kind].count, "gate admission alone does not copy {kind}");
    }
}

#[tokio::test]
#[serial]
async fn scoped_root_scan_reuses_clean_top_level_entries_and_rescans_dirty_entries() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());
    let bucket_dir = temp_dir.join("bucket");
    tokio::fs::create_dir_all(bucket_dir.join("clean"))
        .await
        .expect("failed to create clean top-level directory");
    tokio::fs::create_dir_all(bucket_dir.join("dirty"))
        .await
        .expect("failed to create dirty top-level directory");

    scanner.old_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.name = "bucket".to_string();
    scanner.old_cache.replace("bucket", "", DataUsageEntry::default());
    scanner.old_cache.replace(
        "bucket/clean",
        "bucket",
        DataUsageEntry {
            size: 17,
            objects: 3,
            ..Default::default()
        },
    );
    scanner.old_cache.replace(
        "bucket/dirty",
        "bucket",
        DataUsageEntry {
            size: 23,
            objects: 4,
            ..Default::default()
        },
    );
    scanner.prefix_scan_scope = ScannerBucketPrefixScanScope::from_dirty_top_level_entries(HashSet::from(["dirty".to_string()]));

    let folder = CachedFolder {
        name: "bucket".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    // The sorted queue can reach a budget stop after linking a clean prefix
    // but before the first dirty child advances the durable sweep frontier.
    assert!(!scanner.can_reuse_covered_namespace("bucket/clean", false));
    assert!(scanner.can_restore_linked_child(&folder, &DataUsageEntry::default(), "bucket/clean"));
    assert!(!scanner.can_restore_linked_child(&folder, &DataUsageEntry::default(), "bucket/dirty"));
    assert!(!scanner.can_restore_linked_child(&folder, &DataUsageEntry::default(), "bucket/absent"));
    let before = global_metrics().scan_observation().snapshot();
    let mut root = DataUsageEntry::default();
    scanner
        .scan_folder(CancellationToken::new(), folder, &mut root)
        .await
        .expect("scoped root scan should finish successfully");

    let observed = global_metrics().scan_observation().snapshot();
    assert_eq!(observed.cache_reuse["clean_prefix"].count, before.cache_reuse["clean_prefix"].count + 1);
    assert_eq!(observed.erasure_clean_prefix_walks, before.erasure_clean_prefix_walks);
    assert_eq!(
        observed.reuse_decisions["clean_prefix"].eligible,
        before.reuse_decisions["clean_prefix"].eligible + 1
    );

    let clean = scanner
        .new_cache
        .size_recursive("bucket/clean")
        .expect("clean entry should be copied from the complete cache");
    assert_eq!((clean.size, clean.objects), (17, 3));
    let dirty = scanner
        .new_cache
        .size_recursive("bucket/dirty")
        .expect("dirty entry should be rescanned");
    assert_eq!((dirty.size, dirty.objects), (0, 0));
    let bucket = scanner
        .new_cache
        .size_recursive("bucket")
        .expect("bucket root should include reused and rescanned entries");
    assert_eq!((bucket.size, bucket.objects), (17, 3));
}

#[tokio::test]
#[serial]
async fn scoped_cache_observations_distinguish_checkpoint_and_periodic_sampling() {
    for covered in [true, false] {
        let (mut scanner, temp_dir) = build_test_scanner().await;
        let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());
        tokio::fs::create_dir_all(temp_dir.join("bucket/child"))
            .await
            .expect("create cached namespace");
        scanner.old_cache.info.name = "bucket".to_string();
        scanner.new_cache.info.name = "bucket".to_string();
        scanner.old_cache.replace("bucket", "", DataUsageEntry::default());
        scanner.old_cache.replace(
            "bucket/child",
            "bucket",
            DataUsageEntry {
                size: 17,
                objects: 5,
                compacted: true,
                ..Default::default()
            },
        );
        let kind = if covered {
            scanner.old_cache.info.scan_progress = Some(crate::DataUsageScanProgress {
                started_plan: crate::DataUsageScanPlanDigest([1; 32]),
                requested_plan: crate::DataUsageScanPlanDigest([1; 32]),
            });
            scanner.resume_frontier = Some("bucket/child".to_string());
            "covered_namespace"
        } else {
            let hash = hash_path("bucket/child");
            let cycle = (0..data_usage_update_dir_cycles())
                .find(|cycle| !hash.mod_(*cycle, data_usage_update_dir_cycles()))
                .expect("a cycle samples other work");
            scanner.old_cache.info.next_cycle = u64::from(cycle);
            "sampled_namespace"
        };
        let before = global_metrics().scan_observation().snapshot();
        let mut root = DataUsageEntry::default();
        scanner
            .scan_folder(
                CancellationToken::new(),
                CachedFolder {
                    name: "bucket".to_string(),
                    parent: None,
                    object_heal_prob_div: 1,
                },
                &mut root,
            )
            .await
            .expect("cached namespace reuses accounting");
        let summary = scanner.new_cache.size_recursive("bucket").expect("complete bucket totals");
        assert_eq!((summary.size, summary.objects), (17, 5));
        let after = global_metrics().scan_observation().snapshot();
        for label in [
            "clean_prefix",
            "covered_namespace",
            "sampled_namespace",
            "classified_namespace",
        ] {
            assert_eq!(
                after.cache_reuse[label].count,
                before.cache_reuse[label].count + u64::from(label == kind),
                "reuse reason {label}"
            );
        }
        assert_eq!(after.metadata_reads.attempts, before.metadata_reads.attempts);
        let gate = if covered { "covered_namespace" } else { "namespace_sampling" };
        assert_eq!(after.reuse_decisions[gate].eligible, before.reuse_decisions[gate].eligible + 1);
    }
}

async fn scan_hot_cold_segment_fixture(scoped: bool) -> (DataUsageEntry, Vec<String>) {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let visits = metadata_visits::observe(&mut scanner);
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());
    write_test_object_metadata(&temp_dir, "bucket", "cold/object").await;
    write_test_object_metadata(&temp_dir, "bucket", "hot/object").await;

    scanner.old_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.name = "bucket".to_string();
    if scoped {
        scanner.old_cache.replace("bucket", "", DataUsageEntry::default());
        scanner.old_cache.replace(
            "bucket/cold",
            "bucket",
            DataUsageEntry {
                size: 0,
                objects: 1,
                ..Default::default()
            },
        );
        scanner.prefix_scan_scope =
            ScannerBucketPrefixScanScope::from_dirty_top_level_entries(HashSet::from(["hot".to_string()]));
    }

    let walked = Arc::new(Mutex::new(Vec::<String>::new()));
    scanner.update_current_path = Arc::new({
        let walked = walked.clone();
        move |path: &str| {
            walked.lock().expect("lock observed scanner paths").push(path.to_string());
            Box::pin(async {})
        }
    });

    let folder = CachedFolder {
        name: "bucket".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    let mut root = DataUsageEntry::default();
    scanner
        .scan_folder(CancellationToken::new(), folder, &mut root)
        .await
        .expect("segment fixture scan should finish");
    assert_eq!(
        visits.load(Ordering::Relaxed),
        if scoped { 1 } else { 2 },
        "reused cold cache entries must not count as metadata visits"
    );
    let root = scanner
        .new_cache
        .size_recursive("bucket")
        .expect("segment fixture should produce a bucket cache root");
    let walked = walked.lock().expect("read observed scanner paths").clone();
    (root, walked)
}

fn walked_path_in(paths: &[String], subtree: &str) -> bool {
    paths
        .iter()
        .any(|path| path == subtree || path.strip_prefix(subtree).is_some_and(|rest| rest.starts_with('/')))
}

#[tokio::test]
#[serial]
async fn scoped_root_scan_zero_walks_clean_cold_segment_with_full_oracle_equivalence() {
    let (full, full_walked) = scan_hot_cold_segment_fixture(false).await;
    let (scoped, scoped_walked) = scan_hot_cold_segment_fixture(true).await;

    assert_eq!((scoped.size, scoped.objects), (full.size, full.objects));
    assert_eq!((scoped.size, scoped.objects), (0, 2));
    assert!(
        walked_path_in(&full_walked, "bucket/cold"),
        "the full oracle must prove the cold segment would be walked without scoped reuse"
    );
    assert!(walked_path_in(&scoped_walked, "bucket/hot"), "the dirty hot segment must still be walked");
    assert!(
        !walked_path_in(&scoped_walked, "bucket/cold"),
        "a clean cold segment must be copied from the durable baseline without walker callbacks"
    );
}

#[tokio::test]
#[serial]
async fn scoped_root_scan_preserves_erasure_health_walks() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());
    let bucket_dir = temp_dir.join("bucket");
    tokio::fs::create_dir_all(bucket_dir.join("clean"))
        .await
        .expect("failed to create clean top-level directory");

    scanner.is_erasure_mode = true;
    scanner.old_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.name = "bucket".to_string();
    scanner.old_cache.replace("bucket", "", DataUsageEntry::default());
    scanner.old_cache.replace(
        "bucket/clean",
        "bucket",
        DataUsageEntry {
            size: 17,
            objects: 3,
            ..Default::default()
        },
    );
    scanner.prefix_scan_scope = ScannerBucketPrefixScanScope::from_dirty_top_level_entries(HashSet::from(["dirty".to_string()]));

    let folder = CachedFolder {
        name: "bucket".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    let before = global_metrics().scan_observation().snapshot();
    let mut root = DataUsageEntry::default();
    scanner
        .scan_folder(CancellationToken::new(), folder, &mut root)
        .await
        .expect("erasure root scan should finish successfully");

    let clean = scanner
        .new_cache
        .size_recursive("bucket/clean")
        .expect("erasure scan should visit the clean entry");
    assert_eq!((clean.size, clean.objects), (0, 0));
    let observed = global_metrics().scan_observation().snapshot();
    assert_eq!(observed.erasure_clean_prefix_walks, before.erasure_clean_prefix_walks + 1);
    assert_eq!(observed.cache_reuse["clean_prefix"].count, before.cache_reuse["clean_prefix"].count);
}

#[tokio::test]
#[serial]
async fn test_scan_folder_compacted_parent_sends_partial_update() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());

    let bucket_dir = temp_dir.join("bucket");
    tokio::fs::create_dir_all(bucket_dir.join("child"))
        .await
        .expect("failed to create child directory");

    scanner.old_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.name = "bucket".to_string();

    let (tx, mut rx) = mpsc::channel(1);
    scanner.usage_updates = Some(ScannerUsageUpdates::new(tx, "bucket".to_string()));

    let folder = CachedFolder {
        name: "bucket".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    let mut into = DataUsageEntry {
        compacted: true,
        ..Default::default()
    };

    scanner
        .scan_folder(CancellationToken::new(), folder, &mut into)
        .await
        .expect("compacted scan should finish successfully");

    let update = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("compacted scan should send a partial update")
        .expect("partial update channel should remain open");

    assert!(update.compacted, "partial update should preserve compacted state");
}

#[tokio::test]
#[serial]
async fn test_scan_data_folder_cancelled_before_scan_clears_current_path() {
    let (scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir),
    };
    let parent = CancellationToken::new();
    parent.cancel();
    let budget = ScannerCycleBudget::new(&parent, Default::default());
    let cache = DataUsageCache {
        info: crate::data_usage_define::DataUsageCacheInfo {
            name: "bucket".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    let disk_path = scanner.local_disk.path().to_string_lossy().to_string();

    let result = scan_data_folder(
        budget.token(),
        budget,
        vec![scanner.local_disk.clone()],
        scanner.local_disk,
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await;

    assert!(matches!(result, Err(ScannerError::Other(message)) if message == "Operation cancelled"));
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let report = global_metrics().report().await;
            if report.active_paths.iter().all(|path| !path.starts_with(&disk_path)) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelled scan should deregister its active path");
}

#[tokio::test]
#[serial]
async fn test_scan_data_folder_returns_partial_cache_on_budget_cancel() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 100, &mut scanner, temp_dir.clone());

    let bucket_dir = temp_dir.join("bucket");
    tokio::fs::create_dir_all(bucket_dir.join("child-a"))
        .await
        .expect("failed to create first child directory");
    tokio::fs::create_dir_all(bucket_dir.join("child-b"))
        .await
        .expect("failed to create second child directory");

    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new(
        &parent,
        crate::scanner_budget::ScannerCycleBudgetConfig {
            max_directories: Some(2),
            ..Default::default()
        },
    );
    let cache = DataUsageCache {
        info: crate::data_usage_define::DataUsageCacheInfo {
            name: "bucket".to_string(),
            next_cycle: 7,
            ..Default::default()
        },
        ..Default::default()
    };

    let result = scan_data_folder(
        budget.token(),
        budget.clone(),
        vec![scanner.local_disk.clone()],
        scanner.local_disk.clone(),
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await;

    let partial_cache = match result {
        Err(ScannerError::PartialCache(partial_cache)) => partial_cache,
        other => panic!("expected partial cache after directory budget cancellation, got {other:?}"),
    };

    assert!(partial_cache.info.last_update.is_some());
    assert_eq!(partial_cache.info.next_cycle, 7);
    assert!(!partial_cache.info.snapshot_complete);
    assert!(partial_cache.root().is_some(), "partial cache should keep completed scan progress");
    assert!(budget.budget_elapsed());
    assert_eq!(budget.reason(), Some(crate::scanner_budget::ScannerCycleBudgetReason::Directories));
}

#[tokio::test]
#[serial]
async fn full_scan_clears_failed_cache_for_manually_removed_object() {
    let (scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir.clone()),
    };
    tokio::fs::create_dir_all(temp_dir.join("bucket"))
        .await
        .expect("bucket directory should be created");
    write_test_object_metadata(&temp_dir, "bucket", "repaired").await;

    let mut info = crate::data_usage_define::DataUsageCacheInfo {
        name: "bucket".to_string(),
        ..Default::default()
    };
    let canonical_root = temp_dir
        .canonicalize()
        .expect("test disk root should resolve to the path used by scanner");
    info.failed_objects.insert(
        canonical_root.join("bucket/removed/xl.meta").to_string_lossy().into_owned(),
        FolderScanner::now_secs(),
    );
    info.failed_objects.insert(
        canonical_root.join("bucket/repaired/xl.meta").to_string_lossy().into_owned(),
        FolderScanner::now_secs(),
    );
    let cache = DataUsageCache {
        info,
        ..Default::default()
    };
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&parent, Default::default());

    let scanned = scan_data_folder(
        budget.token(),
        budget,
        vec![scanner.local_disk.clone()],
        scanner.local_disk.clone(),
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await
    .expect("complete bucket scan should succeed");

    assert!(scanned.info.snapshot_complete);
    assert!(scanned.info.failed_objects.is_empty());
}

#[tokio::test]
#[serial]
async fn test_scan_data_folder_returns_raw_cursor_on_enumeration_cancel_without_root_progress() {
    let (scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir.clone()),
    };

    let bucket_dir = temp_dir.join("bucket");
    tokio::fs::create_dir_all(&bucket_dir)
        .await
        .expect("failed to create bucket directory");
    for entry in ["entry-a", "entry-b", "entry-c"] {
        tokio::fs::write(bucket_dir.join(entry), b"data")
            .await
            .expect("failed to create raw directory entry");
    }

    let plan = crate::data_usage_define::DataUsageScanPlanDigest([11; 32]);
    let source = crate::data_usage_define::DataUsageCacheSource::new(1, 0);
    let identity = crate::data_usage_define::DataUsageScanIdentity {
        version: 1,
        bucket_incarnation: Uuid::from_u128(7),
        set_layout: crate::data_usage_define::DataUsageScanPlanDigest([12; 32]),
        publication_epoch: 3,
        tier_registry_generation: 0,
        scan_mode: HealScanMode::Normal,
    };
    let mut cache = DataUsageCache {
        info: crate::data_usage_define::DataUsageCacheInfo {
            name: "bucket".to_string(),
            next_cycle: 7,
            ..Default::default()
        },
        ..Default::default()
    };
    assert_eq!(
        cache.prepare_bucket_checkpoint("bucket", 7, 3, source, plan, identity),
        crate::data_usage_define::DataUsageCachePrepareOutcome::Reset
    );
    cache.replace("bucket", "", DataUsageEntry::default());
    let retained_key_ptr = cache.cache.keys().next().expect("existing root key").as_ptr() as usize;

    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, Default::default());
    let _raw_entry_budget = enumeration_restart::install_raw_entry_budget(scanner.local_disk.path(), 1);

    let result = scan_data_folder(
        budget.token(),
        budget.clone(),
        vec![scanner.local_disk.clone()],
        scanner.local_disk.clone(),
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await;

    let partial_cache = match result {
        Err(ScannerError::PartialCache(partial_cache)) => partial_cache,
        other => panic!("expected raw enumeration partial cache after cancellation, got {other:?}"),
    };
    assert_eq!(
        partial_cache.cache.keys().next().expect("retained root key").as_ptr() as usize,
        retained_key_ptr,
        "enumeration cancellation must transfer the existing cache allocation"
    );

    assert!(
        partial_cache
            .root()
            .is_none_or(|root| root.objects == 0 && root.versions == 0 && root.size == 0),
        "raw cursor writer must not invent object progress"
    );
    assert!(partial_cache.info.last_update.is_some());
    assert_eq!(partial_cache.info.next_cycle, 7);
    assert!(!partial_cache.info.snapshot_complete);
    assert!(partial_cache.info.scan_checkpoint.is_none());
    assert!(partial_cache.info.scan_resume_after.is_none());

    let raw_cursor = partial_cache
        .info
        .scan_raw_enumeration_cursor
        .as_ref()
        .expect("raw enumeration cancellation should persist a cursor");
    assert_eq!(raw_cursor.parent, "bucket");
    assert_eq!(raw_cursor.entries_seen, 1);
    assert!(raw_cursor.last_entry.is_some());
    assert_ne!(raw_cursor.page_digest, [0; 32]);
    assert_eq!(partial_cache.validated_raw_enumeration_cursor(), Some(raw_cursor));
    let page_index = partial_cache
        .validated_raw_enumeration_page_index()
        .expect("raw enumeration cancellation should persist a validated page index");
    assert_eq!(
        page_index
            .indexed_entries()
            .expect("persisted raw page index entries should validate")
            .len(),
        1
    );
    assert_eq!(
        page_index
            .committed_entries()
            .expect("checkpointed raw page should validate as committed coverage"),
        vec![
            raw_cursor
                .last_entry
                .clone()
                .expect("checkpointed page should include the observed entry")
        ]
    );
    assert_eq!(budget.reason(), Some(crate::scanner_budget::ScannerCycleBudgetReason::Runtime));
}

#[tokio::test]
#[serial]
async fn test_scan_data_folder_reports_invalid_checkpoint_ignored_once() {
    let (scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir.clone()),
    };

    tokio::fs::create_dir_all(temp_dir.join("bucket").join("child-a").join("grandchild"))
        .await
        .expect("failed to create nested child directory");

    let before = global_metrics().report().await.scan_checkpoint_ignored;
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&parent, Default::default());
    let cache = DataUsageCache {
        info: crate::data_usage_define::DataUsageCacheInfo {
            name: "bucket".to_string(),
            scan_checkpoint: Some(crate::data_usage_define::DataUsageScanCheckpoint {
                version: crate::data_usage_define::DATA_USAGE_SCAN_CHECKPOINT_VERSION + 1,
                resume_after: "bucket/child-a".to_string(),
                reason: crate::data_usage_define::DataUsageScanCheckpointReason::Unknown,
            }),
            ..Default::default()
        },
        ..Default::default()
    };

    let result = scan_data_folder(
        budget.token(),
        budget.clone(),
        vec![scanner.local_disk.clone()],
        scanner.local_disk.clone(),
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await;

    assert!(result.is_ok(), "scan should complete with an ignored checkpoint");
    let after = global_metrics().report().await.scan_checkpoint_ignored;
    assert_eq!(after.saturating_sub(before), 1);
}

#[tokio::test]
#[serial]
async fn test_scan_data_folder_resume_hint_prioritizes_next_existing_folder() {
    let (scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir.clone()),
    };

    let bucket_dir = temp_dir.join("bucket");
    for child in ["child-a", "child-b", "child-c"] {
        tokio::fs::create_dir_all(bucket_dir.join(child))
            .await
            .expect("failed to create child directory");
    }

    let root_hash = hash_path("bucket");
    let mut cache = DataUsageCache {
        info: crate::data_usage_define::DataUsageCacheInfo {
            name: "bucket".to_string(),
            next_cycle: 9,
            scan_resume_after: Some("bucket/child-a".to_string()),
            ..Default::default()
        },
        ..Default::default()
    };
    cache.replace_hashed(&root_hash, &None, &DataUsageEntry::default());
    for child in ["child-a", "child-b", "child-c"] {
        cache.replace_hashed(
            &hash_path(&format!("bucket/{child}")),
            &Some(root_hash.clone()),
            &DataUsageEntry::default(),
        );
    }

    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new(
        &parent,
        crate::scanner_budget::ScannerCycleBudgetConfig {
            max_directories: Some(2),
            ..Default::default()
        },
    );

    let result = scan_data_folder(
        budget.token(),
        budget.clone(),
        vec![scanner.local_disk.clone()],
        scanner.local_disk.clone(),
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await;

    let partial_cache = match result {
        Err(ScannerError::PartialCache(partial_cache)) => partial_cache,
        other => panic!("expected partial cache after directory budget cancellation, got {other:?}"),
    };

    assert_eq!(partial_cache.info.scan_resume_after.as_deref(), Some("bucket/child-b"));
    let checkpoint = partial_cache.info.scan_checkpoint.as_ref().expect("partial scan checkpoint");
    assert_eq!(checkpoint.version, crate::data_usage_define::DATA_USAGE_SCAN_CHECKPOINT_VERSION);
    assert_eq!(checkpoint.resume_after, "bucket/child-b");
    assert_eq!(checkpoint.reason, crate::data_usage_define::DataUsageScanCheckpointReason::Directories);
    assert!(
        partial_cache
            .root()
            .is_some_and(|root| root.children.contains(&hash_path("bucket/child-b").key()))
    );
    assert_eq!(partial_cache.info.next_cycle, 9);
    assert_eq!(budget.reason(), Some(crate::scanner_budget::ScannerCycleBudgetReason::Directories));
}

#[tokio::test]
#[serial]
async fn scan_data_folder_missing_bucket_returns_partial() {
    let (scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir),
    };
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&parent, Default::default());
    let mut cache = DataUsageCache {
        info: crate::data_usage_define::DataUsageCacheInfo {
            name: "missing-bucket".to_string(),
            next_cycle: 9,
            ..Default::default()
        },
        ..Default::default()
    };
    cache.replace(
        "missing-bucket",
        crate::data_usage_define::DATA_USAGE_ROOT,
        DataUsageEntry {
            objects: 7,
            size: 70,
            ..Default::default()
        },
    );
    let retained_key_ptr = cache.cache.keys().next().expect("durable root key").as_ptr() as usize;

    let result = scan_data_folder(
        budget.token(),
        budget,
        vec![scanner.local_disk.clone()],
        scanner.local_disk,
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await;

    let partial = match result {
        Err(ScannerError::NamespaceNotFoundCache(partial)) => partial,
        other => panic!("missing bucket should keep the scan incomplete, got {other:?}"),
    };
    assert_eq!(
        partial.cache.keys().next().expect("returned durable root key").as_ptr() as usize,
        retained_key_ptr,
        "a missing namespace must return the owned cache without a deep copy"
    );
    assert!(!partial.info.snapshot_complete);
    assert_eq!(partial.info.next_cycle, 9);
    let root = partial
        .checked_flatten("missing-bucket")
        .expect("missing bucket partial must retain the last durable usage");
    assert_eq!(root.objects, 7);
    assert_eq!(root.size, 70);
}

#[tokio::test]
#[serial]
async fn scan_data_folder_missing_scan_root_returns_partial() {
    let (scanner, temp_dir) = build_test_scanner().await;
    tokio::fs::remove_dir_all(&temp_dir)
        .await
        .expect("failed to remove scanner root");
    let _guard = TestGuard {
        temp_dir: Some(temp_dir),
    };
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&parent, Default::default());
    let cache = DataUsageCache {
        info: crate::data_usage_define::DataUsageCacheInfo {
            name: "missing-bucket".to_string(),
            next_cycle: 9,
            ..Default::default()
        },
        ..Default::default()
    };

    let result = scan_data_folder(
        budget.token(),
        budget,
        vec![scanner.local_disk.clone()],
        scanner.local_disk,
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await;

    let partial = match result {
        Err(ScannerError::NamespaceNotFoundCache(partial)) => partial,
        other => panic!("missing scan root should keep the scan incomplete, got {other:?}"),
    };
    assert!(!partial.info.snapshot_complete);
    assert_eq!(partial.info.next_cycle, 9);
    let root = partial
        .checked_flatten("missing-bucket")
        .expect("missing scan root partial should retain a non-publishable root");
    assert_eq!(root.objects, 0);
    assert_eq!(root.size, 0);
}

#[tokio::test]
#[serial]
async fn scan_data_folder_missing_scan_root_preserves_disconnected_durable_cache() {
    let (scanner, temp_dir) = build_test_scanner().await;
    tokio::fs::remove_dir_all(&temp_dir).await.expect("remove scanner root");
    let _guard = TestGuard {
        temp_dir: Some(temp_dir),
    };
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&parent, Default::default());
    let mut cache = DataUsageCache {
        info: DataUsageCacheInfo {
            name: "missing-bucket".to_string(),
            next_cycle: 9,
            snapshot_complete: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let orphan = hash_path("missing-bucket/orphan");
    cache.cache.insert(
        orphan.0.clone(),
        DataUsageEntry {
            objects: 7,
            size: 70,
            ..Default::default()
        },
    );
    let retained_key_ptr = cache.cache.keys().next().expect("durable orphan key").as_ptr();
    let result = scan_data_folder(
        budget.token(),
        budget,
        vec![scanner.local_disk.clone()],
        scanner.local_disk,
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await;
    let partial = match result {
        Err(ScannerError::NamespaceNotFoundCache(partial)) => partial,
        other => panic!("missing namespace must remain incomplete, got {other:?}"),
    };
    assert!(!partial.info.snapshot_complete);
    assert_eq!(partial.info.next_cycle, 9);
    assert_eq!(partial.cache.len(), 1);
    assert_eq!(partial.cache.keys().next().expect("retained orphan key").as_ptr(), retained_key_ptr);
    assert!(
        partial.root().is_none(),
        "a disconnected durable cache must not gain an invented zero root"
    );
    assert!(partial.checked_flatten_complete_scope("missing-bucket").is_none());
    assert_eq!((partial.cache[&orphan.0].objects, partial.cache[&orphan.0].size), (7, 70));
}

#[tokio::test]
#[serial]
async fn test_scan_data_folder_resume_hint_orders_across_new_and_existing_folders() {
    let (scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir.clone()),
    };

    let bucket_dir = temp_dir.join("bucket");
    for child in ["child-a", "child-b", "child-c", "child-d"] {
        tokio::fs::create_dir_all(bucket_dir.join(child))
            .await
            .expect("failed to create child directory");
    }

    let root_hash = hash_path("bucket");
    let mut cache = DataUsageCache {
        info: crate::data_usage_define::DataUsageCacheInfo {
            name: "bucket".to_string(),
            next_cycle: 9,
            scan_resume_after: Some("bucket/child-b".to_string()),
            ..Default::default()
        },
        ..Default::default()
    };
    cache.replace_hashed(&root_hash, &None, &DataUsageEntry::default());
    for child in ["child-b", "child-c"] {
        cache.replace_hashed(
            &hash_path(&format!("bucket/{child}")),
            &Some(root_hash.clone()),
            &DataUsageEntry::default(),
        );
    }

    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new(
        &parent,
        crate::scanner_budget::ScannerCycleBudgetConfig {
            max_directories: Some(2),
            ..Default::default()
        },
    );

    let result = scan_data_folder(
        budget.token(),
        budget.clone(),
        vec![scanner.local_disk.clone()],
        scanner.local_disk.clone(),
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await;

    let partial_cache = match result {
        Err(ScannerError::PartialCache(partial_cache)) => partial_cache,
        other => panic!("expected partial cache after directory budget cancellation, got {other:?}"),
    };

    assert_eq!(partial_cache.info.scan_resume_after.as_deref(), Some("bucket/child-c"));
    assert!(
        partial_cache
            .root()
            .is_some_and(|root| root.children.contains(&hash_path("bucket/child-c").key()))
    );
    assert_eq!(budget.reason(), Some(crate::scanner_budget::ScannerCycleBudgetReason::Directories));
}

#[tokio::test]
#[serial]
async fn test_scan_data_folder_partial_object_budget_accumulates_progress() {
    let (scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir.clone()),
    };

    for index in 0..5 {
        write_test_object_metadata(&temp_dir, "bucket", &format!("obj/{index:04}")).await;
    }

    let mut cache = DataUsageCache {
        info: crate::data_usage_define::DataUsageCacheInfo {
            name: "bucket".to_string(),
            next_cycle: 9,
            ..Default::default()
        },
        ..Default::default()
    };

    for expected_min_objects in [2, 4] {
        let parent = CancellationToken::new();
        let budget = ScannerCycleBudget::new(
            &parent,
            crate::scanner_budget::ScannerCycleBudgetConfig {
                max_objects: Some(2),
                ..Default::default()
            },
        );

        let result = scan_data_folder(
            budget.token(),
            budget.clone(),
            vec![scanner.local_disk.clone()],
            scanner.local_disk.clone(),
            cache,
            None,
            HealScanMode::Normal,
            SCANNER_SLEEPER.clone(),
        )
        .await;

        cache = match result {
            Err(ScannerError::PartialCache(partial_cache)) => *partial_cache,
            other => panic!("expected partial cache after object budget cancellation, got {other:?}"),
        };

        let root = cache
            .size_recursive("bucket")
            .expect("partial cache should retain bucket progress");
        assert!(
            root.objects >= expected_min_objects,
            "partial scan progress should accumulate across cycles; expected at least {expected_min_objects}, got {}",
            root.objects
        );
        assert_eq!(budget.reason(), Some(crate::scanner_budget::ScannerCycleBudgetReason::Objects));
    }

    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&parent, Default::default());
    let result = scan_data_folder(
        budget.token(),
        budget,
        vec![scanner.local_disk.clone()],
        scanner.local_disk.clone(),
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await
    .expect("unbounded scan should finish after partial progress");

    let root = result
        .checked_flatten("bucket")
        .expect("completed cache should retain bucket usage");
    assert_eq!(root.objects, 5);
    assert!(result.info.snapshot_complete);
    assert!(result.info.scan_resume_after.is_none());
    assert!(result.info.scan_checkpoint.is_none());
}

#[tokio::test]
#[serial]
async fn test_partial_compacted_entry_does_not_carry_children() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir),
    };

    let child_hash = hash_path("bucket/child");
    let old_leaf_hash = hash_path("bucket/child/old");
    let mut old_child = DataUsageEntry::default();
    old_child.add_child(&old_leaf_hash);

    scanner
        .old_cache
        .replace_hashed(&child_hash, &Some(hash_path("bucket")), &old_child);
    scanner.old_cache.replace_hashed(
        &old_leaf_hash,
        &Some(child_hash.clone()),
        &DataUsageEntry {
            objects: 7,
            size: 7,
            ..Default::default()
        },
    );

    let mut compacted_partial = DataUsageEntry {
        objects: 2,
        size: 2,
        compacted: true,
        ..Default::default()
    };

    scanner.carry_forward_old_children(&child_hash, &mut compacted_partial);

    assert!(
        compacted_partial.children.is_empty(),
        "compacted entries already contain flattened totals and must not retain child entries"
    );
    assert_eq!(compacted_partial.objects, 2);
    assert!(
        scanner.new_cache.find(&old_leaf_hash.key()).is_none(),
        "carried children would be flattened again by size_recursive"
    );
}

#[tokio::test]
#[serial]
async fn test_partial_entry_does_not_carry_missing_old_child() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir),
    };
    let root_hash = hash_path("bucket");
    scanner.old_cache.cache.insert(
        root_hash.key(),
        DataUsageEntry {
            children: HashSet::from([hash_path("bucket/missing").key()]),
            ..Default::default()
        },
    );

    let mut partial = DataUsageEntry {
        objects: 2,
        size: 2,
        ..Default::default()
    };
    scanner.carry_forward_old_children(&root_hash, &mut partial);
    scanner.new_cache.replace_hashed(&root_hash, &None, &partial);

    assert!(partial.children.is_empty());
    let flattened = scanner
        .new_cache
        .checked_flatten("bucket")
        .expect("a partial cache must not retain dangling child links");
    assert_eq!(flattened.objects, 2);
    assert_eq!(flattened.size, 2);
}

#[tokio::test]
#[serial]
async fn test_legacy_windows_cache_rebuilds_and_round_trips_portable_keys() {
    let (scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir.clone()),
    };
    write_test_object_metadata(&temp_dir, "bucket", "prefix/object").await;

    let source = crate::data_usage_define::DataUsageCacheSource::new(0, 0);
    let scan_plan_digest = crate::data_usage_define::DataUsageScanPlanDigest([9; 32]);
    let mut legacy = DataUsageCache {
        info: crate::data_usage_define::DataUsageCacheInfo {
            name: "bucket".to_string(),
            next_cycle: 7,
            source: Some(source),
            scan_plan_digest: Some(scan_plan_digest),
            ..Default::default()
        },
        ..Default::default()
    };
    legacy.cache.insert(
        "bucket".to_string(),
        DataUsageEntry {
            children: HashSet::from(["bucket\\prefix".to_string()]),
            ..Default::default()
        },
    );
    legacy.cache.insert(
        "bucket\\prefix".to_string(),
        DataUsageEntry {
            objects: 1,
            ..Default::default()
        },
    );
    let encoded = legacy.marshal_msg().expect("legacy cache should serialize");
    let mut migrated = DataUsageCache::unmarshal(&encoded).expect("legacy cache should deserialize");
    assert_eq!(
        migrated.prepare_for_scan("bucket", 8, 0, source, scan_plan_digest, true),
        crate::data_usage_define::DataUsageCachePrepareOutcome::Reset
    );

    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&parent, Default::default());
    let rebuilt = scan_data_folder(
        budget.token(),
        budget,
        vec![scanner.local_disk.clone()],
        scanner.local_disk,
        migrated,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await
    .expect("portable cache rebuild should complete");
    let persisted = rebuilt.marshal_msg().expect("rebuilt cache should serialize");
    let decoded = DataUsageCache::unmarshal(&persisted).expect("rebuilt cache should deserialize");

    assert_eq!(decoded.info.cache_key_format, crate::data_usage_define::DATA_USAGE_CACHE_KEY_FORMAT);
    assert!(decoded.cache.keys().all(|key| !key.contains('\\')));
    let root = decoded
        .checked_flatten("bucket")
        .expect("rebuilt persisted cache should have a complete root");
    assert_eq!(root.objects, 1);
}

#[tokio::test]
#[serial]
async fn test_scan_data_folder_success_clears_resume_hint() {
    let (scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir.clone()),
    };

    tokio::fs::create_dir_all(temp_dir.join("bucket").join("child-a"))
        .await
        .expect("failed to create child directory");

    let cache = DataUsageCache {
        info: crate::data_usage_define::DataUsageCacheInfo {
            name: "bucket".to_string(),
            next_cycle: 11,
            scan_resume_after: Some("bucket/child-a".to_string()),
            ..Default::default()
        },
        ..Default::default()
    };

    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&parent, Default::default());

    let result = scan_data_folder(
        budget.token(),
        budget,
        vec![scanner.local_disk.clone()],
        scanner.local_disk.clone(),
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await
    .expect("scan should complete successfully");

    assert!(result.info.scan_resume_after.is_none());
    assert!(result.info.scan_checkpoint.is_none());
    assert_eq!(result.info.next_cycle, 11);
}

#[tokio::test]
#[serial]
async fn test_scan_data_folder_keeps_unresolved_objects_partial() {
    let logs = CapturedLogs::default();
    logs.capture(tracing::Level::DEBUG, scan_unresolved_objects_with_captured_logs(&logs))
        .await;
}

async fn scan_unresolved_objects_with_captured_logs(logs: &CapturedLogs) {
    let (scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir.clone()),
    };
    write_test_object_metadata_bytes(&temp_dir, "bucket", "object", &[]).await;

    let failed_path = temp_dir
        .canonicalize()
        .expect("test disk root should resolve to the path used by scanner")
        .join("bucket/object")
        .join(STORAGE_FORMAT_FILE)
        .to_string_lossy()
        .into_owned();
    let mut cache = DataUsageCache {
        info: crate::data_usage_define::DataUsageCacheInfo {
            name: "bucket".to_string(),
            next_cycle: 12,
            ..Default::default()
        },
        ..Default::default()
    };
    cache
        .info
        .failed_objects
        .insert(failed_path.clone(), FolderScanner::now_secs());

    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&parent, Default::default());
    let result = scan_data_folder(
        budget.token(),
        budget,
        vec![scanner.local_disk.clone()],
        scanner.local_disk.clone(),
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await;

    let partial = match result {
        Err(ScannerError::PartialCache(partial)) => partial,
        other => panic!("expected unresolved object to keep the cache partial, got {other:?}"),
    };
    assert!(!partial.info.snapshot_complete);
    assert!(
        partial.info.failed_objects.contains_key(&failed_path),
        "corrupt object failure should remain recorded: {:?}",
        partial.info.failed_objects
    );
    let events = logs
        .contents()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("scanner JSON event"))
        .filter(|event| event["fields"]["state"] == "bucket_sweep_incomplete")
        .collect::<Vec<_>>();
    assert_eq!(events.len(), 1, "the incomplete sweep must identify its blocker");
    let fields = &events[0]["fields"];
    assert_eq!(fields["bucket"], "bucket");
    assert_eq!(fields["failed_objects"], 1);
    assert_eq!(fields["mixed_coverage"], false);
    assert!(!events[0].to_string().contains(&failed_path), "do not log individual object paths");
}

#[tokio::test]
#[cfg(unix)]
#[serial]
async fn test_scan_folder_ignores_symlinked_child_directory() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard::new(60, 0, &mut scanner, temp_dir.clone());

    let bucket_dir = temp_dir.join("bucket");
    let target_dir = bucket_dir.join("target");
    let link_dir = bucket_dir.join("link");

    std::fs::create_dir_all(&target_dir).expect("failed to create target dir");
    symlink(&target_dir, &link_dir).expect("failed to create symlinked dir");

    scanner.old_cache.info.name = "bucket".to_string();
    scanner.new_cache.info.name = "bucket".to_string();

    let folder = CachedFolder {
        name: "bucket".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };

    let mut into = DataUsageEntry::default();
    let result = scanner.scan_folder(CancellationToken::new(), folder, &mut into).await;

    assert!(result.is_ok(), "expected symlinked child directory to be ignored");
    assert_eq!(into.failed_objects, 0, "expected ignored symlink not to count as a failed object");
}

#[test]
fn test_should_log_failed_object_samples_after_initial_limit() {
    assert!(should_log_failed_object(1));
    assert!(should_log_failed_object(SCANNER_FAILED_OBJECT_LOG_INITIAL_LIMIT));
    assert!(!should_log_failed_object(SCANNER_FAILED_OBJECT_LOG_INITIAL_LIMIT + 1));
    assert!(should_log_failed_object(SCANNER_FAILED_OBJECT_LOG_EVERY));
    assert!(!should_log_failed_object(SCANNER_FAILED_OBJECT_LOG_EVERY + 1));
    assert!(should_log_failed_object(SCANNER_FAILED_OBJECT_LOG_EVERY * 2));
}

#[test]
fn raw_enumeration_progress_waits_for_resume_index_floor_before_revalidation() {
    let mut index = RawEnumerationPageIndex::new("bucket", 2).expect("raw page index should initialize");
    let generation = index.generation().expect("raw page index should expose generation");
    index
        .ingest_partial_owner_entries(["entry-a".to_string(), "entry-b".to_string()], 2, generation)
        .expect("initial entries should build a page");
    let generation = index.generation().expect("raw page index should expose next generation");
    index.commit_building_page(generation).expect("initial page should commit");

    let mut progress = RawEnumerationProgress::new("bucket", Some(index));
    progress.record_entry("entry-b");
    assert!(
        progress.page_index.is_some(),
        "resume index must not be dropped before the current run observes the old index floor"
    );

    progress.record_entry("entry-a");
    assert!(
        progress.page_index.is_some(),
        "same entry identity after the observation floor should keep the resume index"
    );
}

#[test]
fn raw_enumeration_progress_checkpoint_commits_budgeted_page_for_oracle() {
    let mut progress = RawEnumerationProgress::new("bucket", None);
    progress.record_entry("entry-b");

    let page_index = progress
        .page_index()
        .expect("checkpointed raw progress should retain a committed owner page");
    let page_entries = page_index
        .committed_entries()
        .expect("checkpointed owner page should validate by digest");
    assert_eq!(page_entries, vec!["entry-b".to_string()]);
    assert_eq!(
        page_index
            .indexed_entries()
            .expect("checkpointed owner index should validate"),
        page_entries
    );
}

#[tokio::test]
async fn raw_enumeration_root_page_survives_child_partial_boundary() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir),
    };
    scanner.old_cache.info.name = "bucket".to_string();

    let mut root_progress = RawEnumerationProgress::new("bucket", None);
    root_progress.record_entry("object-0000");
    root_progress.record_entry("object-0001");
    scanner.raw_enumeration_progress.push(root_progress);
    scanner.finish_raw_enumeration_parent("bucket");

    assert_eq!(scanner.raw_enumeration_progress.len(), 1);
    let root_index = scanner.raw_enumeration_progress[0]
        .page_index()
        .expect("completed scan root should retain its raw-page oracle");
    assert_eq!(
        root_index
            .committed_entries()
            .expect("retained root raw-page oracle should validate"),
        vec!["object-0000".to_string(), "object-0001".to_string()]
    );

    let mut child_progress = RawEnumerationProgress::new("bucket/object-0000", None);
    child_progress.record_entry("xl.meta");
    scanner.raw_enumeration_progress.push(child_progress);
    scanner.finish_raw_enumeration_parent("bucket/object-0000");

    assert_eq!(
        scanner
            .raw_enumeration_progress
            .iter()
            .map(|progress| progress.parent.as_str())
            .collect::<Vec<_>>(),
        vec!["bucket"]
    );
}

#[tokio::test]
async fn raw_enumeration_resume_state_keeps_largest_durable_quantum() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(temp_dir),
    };

    let mut root_progress = RawEnumerationProgress::new("bucket", None);
    root_progress.record_entry("object-0000");
    scanner.raw_enumeration_progress.push(root_progress);

    let mut child_progress = RawEnumerationProgress::new("bucket/object-0000", None);
    child_progress.record_entry("part-0000");
    child_progress.record_entry("part-0001");
    child_progress.record_entry("part-0002");
    scanner.raw_enumeration_progress.push(child_progress);

    let (cursor, page_index) = scanner.take_raw_enumeration_resume_state();
    assert_eq!(
        cursor.as_ref().expect("largest raw quantum should include a cursor").parent,
        "bucket/object-0000"
    );
    assert_eq!(
        page_index
            .as_ref()
            .expect("largest raw quantum should include a page index")
            .indexed_entries()
            .expect("selected page index should validate")
            .len(),
        3
    );
    assert!(scanner.raw_enumeration_progress.is_empty());
}

#[test]
fn raw_enumeration_progress_retains_resume_index_until_unordered_entries_reappear() {
    let mut index = RawEnumerationPageIndex::new("bucket", 2).expect("raw page index should initialize");
    let generation = index.generation().expect("raw page index should expose generation");
    index
        .ingest_partial_owner_entries(["entry-a".to_string(), "entry-b".to_string()], 2, generation)
        .expect("initial entries should build a page");
    let generation = index.generation().expect("raw page index should expose next generation");
    index.commit_building_page(generation).expect("initial page should commit");

    let mut progress = RawEnumerationProgress::new("bucket", Some(index));
    progress.record_entry("entry-a");
    assert!(progress.page_index.is_some());

    progress.record_entry("entry-c");
    assert!(
        progress.page_index.is_some(),
        "partial observations must not discard the resume index before an unordered old entry can reappear"
    );

    progress.record_entry("entry-b");
    assert!(
        progress.page_index.is_some(),
        "same source identity should keep the resume index even when read_dir order changes"
    );
}

#[test]
fn reduce_children_of_wide_root_keeps_into_aligned_before_cancel_wait() {
    // Non-checkpointed scans can reduce a reused wide root (>10k clean children)
    // into a compacted aggregate. The live `into` accumulator must be refreshed
    // from that cache entry before any await (flush_pacing): otherwise a cancel
    // handler that replace_hashed's `into` reintroduces deleted child links.
    const PREFIXES: usize = DATA_SCANNER_COMPACT_AT_CHILDREN + 1;
    const {
        assert!(PREFIXES > DATA_SCANNER_COMPACT_AT_CHILDREN);
    }

    let mut cache = DataUsageCache {
        info: DataUsageCacheInfo {
            name: "bucket".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    let root = hash_path("bucket");
    cache.replace_hashed(&root, &None, &DataUsageEntry::default());
    for index in 0..PREFIXES {
        let child = hash_path(&format!("bucket/prefix-{index:05}"));
        cache.replace_hashed(
            &child,
            &Some(root.clone()),
            &DataUsageEntry {
                objects: 1,
                size: 1,
                compacted: true,
                ..Default::default()
            },
        );
    }

    let mut into = cache.find("bucket").expect("root").clone();
    assert!(!into.compacted);
    assert_eq!(into.children.len(), PREFIXES);

    cache.reduce_children_of(&root, DATA_SCANNER_COMPACT_AT_CHILDREN, true);
    let cached = cache.find("bucket").expect("compacted root").clone();
    assert!(cached.compacted);
    assert!(cached.children.is_empty());
    assert_eq!(cached.objects, PREFIXES);

    // Pre-fix shape: into still holds the deleted child links.
    assert_eq!(into.children.len(), PREFIXES);
    assert!(!into.compacted);

    // Production fix: copy the compacted aggregate back into the accumulator
    // before any cancel-sensitive wait.
    if cached.compacted {
        into = cached;
    }

    // Simulate the interruption handler overwriting the cache from `into`.
    cache.replace_hashed(&root, &None, &into);
    let after_cancel = cache.find("bucket").expect("root after cancel overwrite");
    assert!(after_cancel.compacted, "cancel must not resurrect a non-compacted root");
    assert!(after_cancel.children.is_empty(), "cancel must not reintroduce dangling child links");
    assert_eq!(after_cancel.objects, PREFIXES);
    assert_eq!(cache.cache.len(), 1, "deleted children must stay deleted after cancel overwrite");
}

#[test]
fn force_compact_limit_for_interrupted_sweep_keeps_frontier_above_ordinary_limit() {
    const PREFIXES: usize = DATA_SCANNER_COMPACT_AT_CHILDREN + 1;
    const {
        assert!(PREFIXES > DATA_SCANNER_COMPACT_AT_CHILDREN);
        assert!(PREFIXES < DATA_SCANNER_FORCE_COMPACT_AT_FOLDERS);
    }

    let frontier = format!("bucket/prefix-{:05}", PREFIXES / 2);
    let mut cache = DataUsageCache {
        info: DataUsageCacheInfo {
            name: "bucket".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    let root = hash_path("bucket");
    cache.replace_hashed(&root, &None, &DataUsageEntry::default());
    for index in 0..PREFIXES {
        let child = hash_path(&format!("bucket/prefix-{index:05}"));
        cache.replace_hashed(
            &child,
            &Some(root.clone()),
            &DataUsageEntry {
                objects: 1,
                size: 1,
                compacted: true,
                ..Default::default()
            },
        );
    }

    let mut completed = cache.clone();
    completed.force_compact(force_compact_limit_for_sweep(false));
    assert!(completed.find("bucket").is_some_and(|entry| entry.compacted));
    assert!(completed.find(&frontier).is_none());

    cache.force_compact(force_compact_limit_for_sweep(true));
    assert!(cache.find(&frontier).is_some(), "interrupted ceiling must keep the frontier child");
    let root_entry = cache.find("bucket").expect("root retained");
    assert!(!root_entry.compacted);
    assert_eq!(root_entry.children.len(), PREFIXES);
}

#[tokio::test]
async fn single_drive_dist_erasure_set_classifies_missing_xl_meta_as_unhealable_orphan() {
    let (mut scanner, temp_dir) = build_test_scanner().await;
    scanner.is_erasure_mode = true;
    let object_dir = temp_dir.join("bucket").join("orphan");
    let data_dir = object_dir.join("00000000-0000-0000-0000-000000000001");
    tokio::fs::create_dir_all(&data_dir).await.expect("create orphan dir");
    tokio::fs::write(data_dir.join("part.1"), b"orphan")
        .await
        .expect("write part.1");

    let folder = CachedFolder {
        name: "bucket/orphan".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    let ctx = CancellationToken::new();

    // 1. Freshly written `<bucket>/<object>` without `xl.meta` must remain `RepairableDebt`
    // even in a 1-drive set (`set_drive_count = Some(1)`) to protect in-flight `rename_data_inner`.
    scanner.set_drive_count = Some(1);
    scanner.disks = Vec::new();
    assert_eq!(
        scanner
            .classify_missing_erasure_metadata(&ctx, &folder)
            .await
            .expect("fresh 1-drive orphan should classify safely"),
        MissingErasureMetadataDisposition::RepairableDebt,
        "freshly modified object directory without xl.meta must remain protected during in-flight rename grace"
    );

    // Age `<bucket>/<object>` past the in-flight rename grace window.
    let aged = SystemTime::now() - Duration::from_secs(120);
    std::fs::File::open(&object_dir)
        .expect("open orphan object dir")
        .set_modified(aged)
        .expect("backdate orphan object dir mtime");

    // 2. Standalone erasure fixture without `set_drive_count` must fail closed even when
    // `disks.len() == 1` OR `disks.len() > 1` (e.g. 3 online drives of a 4-drive set).
    scanner.set_drive_count = None;
    scanner.disks = vec![scanner.local_disk.clone()];
    assert_eq!(
        scanner
            .classify_missing_erasure_metadata(&ctx, &folder)
            .await
            .expect("unknown set width must fail closed"),
        MissingErasureMetadataDisposition::RepairableDebt,
        "erasure mode without explicit set_drive_count=Some(1) must never assume single-drive membership"
    );
    let peer_dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().expect("create peer temp dir")).collect();
    let mut shrunk_disks = vec![scanner.local_disk.clone()];
    for (idx, dir) in peer_dirs.iter().enumerate() {
        let mut ep = Endpoint::try_from(dir.path().to_string_lossy().as_ref()).expect("peer endpoint");
        ep.set_pool_index(0);
        ep.set_set_index(0);
        ep.set_disk_index(idx + 1);
        let peer_disk = new_disk(
            &ep,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("create peer disk");
        shrunk_disks.push(peer_disk);
    }
    scanner.disks = shrunk_disks;
    assert_eq!(
        scanner
            .classify_missing_erasure_metadata(&ctx, &folder)
            .await
            .expect("unknown set width with >1 online drives must fail closed"),
        MissingErasureMetadataDisposition::RepairableDebt,
        "erasure mode with set_drive_count=None and disks.len()>1 must fail closed instead of assuming full set membership"
    );

    // 3. Offline drives in a multi-drive set (`set_drive_count = Some(4)`) shrinking `disks.len()` to 1
    // MUST fail closed to `RepairableDebt` instead of certifying a false orphan.
    scanner.set_drive_count = Some(4);
    scanner.disks = vec![scanner.local_disk.clone()];
    assert_eq!(
        scanner
            .classify_missing_erasure_metadata(&ctx, &folder)
            .await
            .expect("degraded 4-drive set must fail closed"),
        MissingErasureMetadataDisposition::RepairableDebt,
        "offline peer drives reducing online disk snapshot to 1 must never return ProvenUnhealableOrphan"
    );

    // 4. `1x1 + 1x1` `DistErasure` passes empty `current_set_disks` (`heal_disk_inventory = None`)
    // alongside `set_drive_count = Some(1)` and must classify aged missing `xl.meta` as unhealable orphan.
    scanner.set_drive_count = Some(1);
    scanner.disks = Vec::new();
    assert_eq!(
        scanner
            .classify_missing_erasure_metadata(&ctx, &folder)
            .await
            .expect("aged 1-drive DistErasure set should classify without peer probes"),
        MissingErasureMetadataDisposition::ProvenUnhealableOrphan,
        "aged 1-drive DistErasure sets (1x1+1x1, W=1, M=0) have zero peer drives and must classify missing xl.meta as unhealable orphan"
    );

    let _ = tokio::fs::remove_dir_all(&temp_dir).await;
}

#[tokio::test]
async fn resumed_scan_clears_orphan_failed_object_debt_after_grace_without_24h_deadlock() {
    let (scanner, temp_dir) = build_test_scanner().await;
    let bucket = "resumed-orphan-bucket";
    let bucket_dir = temp_dir.join(bucket);
    tokio::fs::create_dir_all(&bucket_dir).await.expect("create bucket dir");

    // Seed healthy objects under lexicographically ordered prefixes before and after the orphan.
    for name in ["a-dir/item-1", "b-dir/item-2", "z-dir/item-3"] {
        let dir = bucket_dir.join(name);
        tokio::fs::create_dir_all(&dir).await.expect("create healthy object dir");
        tokio::fs::write(dir.join(STORAGE_FORMAT_FILE), metadata_for_object_version(bucket, name, None))
            .await
            .expect("write healthy xl.meta");
    }

    // Create a fresh (<30s) orphan `<bucket>/m-orphan/<uuid>/part.1` without `xl.meta`.
    let orphan_obj_dir = bucket_dir.join("m-orphan");
    let orphan_data_dir = orphan_obj_dir.join(Uuid::new_v4().to_string());
    tokio::fs::create_dir_all(&orphan_data_dir).await.expect("create orphan dir");
    tokio::fs::write(orphan_data_dir.join("part.1"), b"orphan")
        .await
        .expect("write orphan part.1");

    let disk = scanner.local_disk.clone();
    let source = DataUsageCacheSource::new(0, 0);
    let plan = crate::DataUsageScanPlanDigest([3; 32]);
    let mut identity = crate::DataUsageScanIdentity {
        version: 1,
        bucket_incarnation: Uuid::from_u128(42),
        set_layout: crate::DataUsageScanPlanDigest([4; 32]),
        publication_epoch: 1,
        tier_registry_generation: 0,
        scan_mode: HealScanMode::Normal,
    };

    // Cycle 1 (fresh orphan < 30s): records `m-orphan/xl.meta` in `failed_objects` (24h TTL)
    // and leaves `snapshot_complete = false`.
    let mut cache_1 = DataUsageCache::default();
    cache_1.prepare_bucket_checkpoint(bucket, 1, 1, source, plan, identity);
    let ctx_1 = CancellationToken::new();
    let budget_1 = ScannerCycleBudget::new(&ctx_1, Default::default());
    let ScannerError::PartialCache(mut partial_1) = scan_data_folder_scoped_with_set_width(
        ctx_1,
        budget_1,
        Vec::new(),
        Some(1),
        disk.clone(),
        cache_1,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
        None,
        None,
        None,
        Default::default(),
    )
    .await
    .expect_err("fresh orphan must keep cycle 1 partial") else {
        panic!("expected PartialCache from fresh orphan");
    };
    if let Some(generation) = partial_1.info.tier_registry_generation {
        identity.tier_registry_generation = generation;
        if let Some(saved) = &mut partial_1.info.scan_identity {
            saved.tier_registry_generation = generation;
        }
    }
    let expected_meta_path = path_join_buf(&[&disk.path().to_string_lossy(), bucket, "m-orphan", STORAGE_FORMAT_FILE]);
    assert!(
        partial_1.info.failed_objects.contains_key(&expected_meta_path),
        "cycle 1 must persist fresh orphan in failed_objects: expected={expected_meta_path:?}, got={:?}",
        partial_1.info.failed_objects
    );
    // Also attach a stale pending object heal entry matching the fresh orphan to verify cleanup.
    partial_1.info.pending_heals.push(PendingScannerHeal {
        kind: PendingScannerHealKind::Object,
        bucket: bucket.to_string(),
        object: Some("m-orphan".to_string()),
        version_id: None,
        scan_mode: HealScanMode::Normal,
        first_seen: FolderScanner::now_secs(),
        last_attempt: FolderScanner::now_secs(),
        attempts: 1,
        last_admission_result: "full".to_string(),
        last_admission_reason: "queue_full".to_string(),
    });

    // Age `m-orphan` past the 30s in-flight rename grace window.
    let aged = SystemTime::now() - Duration::from_secs(120);
    std::fs::File::open(&orphan_obj_dir)
        .expect("open orphan object dir")
        .set_modified(aged)
        .expect("backdate orphan object dir mtime");

    // Cycle 2 Turn A: adopt Cycle 1's EOF cache (`Reused`, preserving 24h `failed_objects`
    // and `pending_heals` debt) and stop after 2 objects (`a-dir/item-1`, `b-dir/item-2`) to establish a real
    // `resume_frontier` (`resume_frontier.is_some() == true`), simulating a multi-deadline walk.
    let mut cache_2a = *partial_1;
    let outcome_2a = cache_2a.prepare_bucket_checkpoint_with_coverage(bucket, 2, 1, source, plan, plan, identity);
    assert_eq!(outcome_2a, crate::DataUsageCachePrepareOutcome::Reused);
    assert!(
        cache_2a.info.failed_objects.contains_key(&expected_meta_path),
        "adopted cache must retain 24h failed_objects debt across cycles"
    );
    let ctx_2a = CancellationToken::new();
    let budget_2a = ScannerCycleBudget::new(
        &ctx_2a,
        crate::scanner_budget::ScannerCycleBudgetConfig {
            max_objects: Some(2),
            ..Default::default()
        },
    );
    let ScannerError::PartialCache(partial_2a) = scan_data_folder_scoped_with_set_width(
        budget_2a.token(),
        budget_2a,
        Vec::new(),
        Some(1),
        disk.clone(),
        cache_2a,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
        None,
        None,
        None,
        Default::default(),
    )
    .await
    .expect_err("budgeted turn 2a must stop partially with resume frontier") else {
        panic!("expected PartialCache from budgeted turn 2a");
    };
    assert!(
        partial_2a.validated_scan_frontier().is_some(),
        "turn 2a must persist a validated resume_frontier so turn 2b exercises the resumed path"
    );
    assert!(
        partial_2a.info.failed_objects.contains_key(&expected_meta_path),
        "turn 2a stopped before reaching m-orphan so failed_objects still carries prior debt"
    );

    // Cycle 2 Turn B (resumed scan where `reconcile_failed_objects_after_full_scan` returns early!):
    // revisiting aged `m-orphan` MUST directly clear `failed_objects` and `pending_heals` so
    // certification succeeds immediately without a 24h TTL deadlock.
    let mut cache_2b = *partial_2a;
    let outcome_2b = cache_2b.prepare_bucket_checkpoint_with_coverage(bucket, 3, 1, source, plan, plan, identity);
    assert_eq!(outcome_2b, crate::DataUsageCachePrepareOutcome::Reused);
    assert!(cache_2b.validated_scan_frontier().is_some());
    let ctx_2b = CancellationToken::new();
    let budget_2b = ScannerCycleBudget::new(&ctx_2b, Default::default());
    let certified = scan_data_folder_scoped_with_set_width(
        ctx_2b,
        budget_2b,
        Vec::new(),
        Some(1),
        disk,
        cache_2b,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
        None,
        None,
        None,
        Default::default(),
    )
    .await
    .expect("resumed turn 2b must clear aged orphan debt and certify cleanly");

    assert!(certified.info.snapshot_complete, "resumed turn must complete snapshot");
    assert!(
        certified.info.failed_objects.is_empty(),
        "aged orphan classified during resumed scan must be removed from failed_objects: {:?}",
        certified.info.failed_objects
    );
    assert!(
        certified.info.pending_heals.is_empty(),
        "aged orphan classified during resumed scan must clear stale pending_heals: {:?}",
        certified.info.pending_heals
    );
    assert_eq!(certified.info.orphan_erasure_objects.len(), 1);
    let flat = certified
        .checked_flatten_complete_scope(bucket)
        .expect("complete resumed bucket scope");
    assert_eq!(flat.objects, 3);
    assert_eq!(flat.size, 3);

    let _ = tokio::fs::remove_dir_all(&temp_dir).await;
}

#[tokio::test]
async fn cross_disk_resumed_scan_clears_orphan_failed_object_debt_across_set_disks() {
    let bucket = "cross-disk-orphan-bucket";
    let disk_dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().expect("create set disk dir")).collect();
    let mut all_disks = Vec::with_capacity(4);
    let orphan_uuid = Uuid::new_v4().to_string();

    for (idx, dir) in disk_dirs.iter().enumerate() {
        let bucket_dir = dir.path().join(bucket);
        tokio::fs::create_dir_all(&bucket_dir).await.expect("create bucket dir");
        for name in ["a-dir/item-1", "b-dir/item-2", "z-dir/item-3"] {
            let obj_dir = bucket_dir.join(name);
            tokio::fs::create_dir_all(&obj_dir).await.expect("create healthy object dir");
            tokio::fs::write(obj_dir.join(STORAGE_FORMAT_FILE), metadata_for_object_version(bucket, name, None))
                .await
                .expect("write healthy xl.meta");
        }
        let orphan_data_dir = bucket_dir.join("m-orphan").join(&orphan_uuid);
        tokio::fs::create_dir_all(&orphan_data_dir).await.expect("create orphan dir");
        tokio::fs::write(orphan_data_dir.join("part.1"), b"orphan")
            .await
            .expect("write orphan part.1");

        let mut ep = Endpoint::try_from(dir.path().to_string_lossy().as_ref()).expect("disk endpoint");
        ep.set_pool_index(0);
        ep.set_set_index(0);
        ep.set_disk_index(idx);
        let disk = new_disk(
            &ep,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("create set disk");
        all_disks.push(disk);
    }

    let disk0 = all_disks[0].clone();
    let disk1 = all_disks[1].clone();
    let disk0_meta_path = path_join_buf(&[&disk0.path().to_string_lossy(), bucket, "m-orphan", STORAGE_FORMAT_FILE]);
    let disk1_meta_path = path_join_buf(&[&disk1.path().to_string_lossy(), bucket, "m-orphan", STORAGE_FORMAT_FILE]);
    assert_ne!(disk0_meta_path, disk1_meta_path, "disks must have distinct mount paths");

    let source = DataUsageCacheSource::new(0, 0);
    let plan = crate::DataUsageScanPlanDigest([7; 32]);
    let mut identity = crate::DataUsageScanIdentity {
        version: 1,
        bucket_incarnation: Uuid::from_u128(99),
        set_layout: crate::DataUsageScanPlanDigest([8; 32]),
        publication_epoch: 1,
        tier_registry_generation: 0,
        scan_mode: HealScanMode::Normal,
    };

    // Cycle 1 on Disk 0 while `m-orphan` is fresh (<30s): records Disk 0's mount-path key in `failed_objects`.
    let mut cache_1 = DataUsageCache::default();
    cache_1.prepare_bucket_checkpoint(bucket, 1, 1, source, plan, identity);
    let ctx_1 = CancellationToken::new();
    let budget_1 = ScannerCycleBudget::new(&ctx_1, Default::default());
    let ScannerError::PartialCache(mut partial_1) = scan_data_folder_scoped_with_set_width(
        ctx_1,
        budget_1,
        all_disks.clone(),
        Some(4),
        disk0.clone(),
        cache_1,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
        None,
        None,
        None,
        Default::default(),
    )
    .await
    .expect_err("fresh orphan on disk 0 must keep cycle 1 partial") else {
        panic!("expected PartialCache from disk 0 cycle 1");
    };
    if let Some(generation) = partial_1.info.tier_registry_generation {
        identity.tier_registry_generation = generation;
        if let Some(saved) = &mut partial_1.info.scan_identity {
            saved.tier_registry_generation = generation;
        }
    }
    assert!(
        partial_1.info.failed_objects.contains_key(&disk0_meta_path),
        "cycle 1 on disk 0 must persist disk 0 mount-path key: {disk0_meta_path:?} in {:?}",
        partial_1.info.failed_objects
    );
    partial_1.info.pending_heals.push(PendingScannerHeal {
        kind: PendingScannerHealKind::Object,
        bucket: bucket.to_string(),
        object: Some("m-orphan".to_string()),
        version_id: None,
        scan_mode: HealScanMode::Normal,
        first_seen: FolderScanner::now_secs(),
        last_attempt: FolderScanner::now_secs(),
        attempts: 1,
        last_admission_result: "full".to_string(),
        last_admission_reason: "queue_full".to_string(),
    });

    // Verify remote-grace cross-disk helper recognizes Disk 0's aged `failed_objects` timestamp when Disk 1 checks it.
    let (mut remote_grace_scanner, remote_grace_tmp) = build_test_scanner().await;
    remote_grace_scanner.root = disk1.path().to_string_lossy().to_string();
    remote_grace_scanner.local_disk = disk1.clone();
    remote_grace_scanner.disks = all_disks.clone();
    remote_grace_scanner
        .old_cache
        .info
        .failed_objects
        .insert(disk0_meta_path.clone(), 1_000);
    let candidate_paths = remote_grace_scanner.erasure_metadata_paths_for_folder(&CachedFolder {
        name: format!("{bucket}/m-orphan"),
        parent: None,
        object_heal_prob_div: 1,
    });
    assert!(
        !remote_grace_scanner.orphan_observed_past_grace_across_roots(&candidate_paths, 1_010, 30),
        "remote cross-disk grace check must stay RepairableDebt before 30s"
    );
    assert!(
        remote_grace_scanner.orphan_observed_past_grace_across_roots(&candidate_paths, 1_035, 30),
        "remote cross-disk grace check must match peer Disk 0's failed_objects entry once past 30s"
    );
    let _ = tokio::fs::remove_dir_all(&remote_grace_tmp).await;

    // Backdate `m-orphan` mtime on all 4 disks past the 30s in-flight rename grace window.
    let aged = SystemTime::now() - Duration::from_secs(120);
    for dir in &disk_dirs {
        std::fs::File::open(dir.path().join(bucket).join("m-orphan"))
            .expect("open orphan object dir")
            .set_modified(aged)
            .expect("backdate orphan object dir mtime");
    }

    // Cycle 2 Turn A switches to Disk 1 and stops after 2 objects to establish a real `resume_frontier`.
    let mut cache_2a = *partial_1;
    let outcome_2a = cache_2a.prepare_bucket_checkpoint_with_coverage(bucket, 2, 1, source, plan, plan, identity);
    assert_eq!(outcome_2a, crate::DataUsageCachePrepareOutcome::Reused);
    let ctx_2a = CancellationToken::new();
    let budget_2a = ScannerCycleBudget::new(
        &ctx_2a,
        crate::scanner_budget::ScannerCycleBudgetConfig {
            max_objects: Some(2),
            ..Default::default()
        },
    );
    let ScannerError::PartialCache(partial_2a) = scan_data_folder_scoped_with_set_width(
        budget_2a.token(),
        budget_2a,
        all_disks.clone(),
        Some(4),
        disk1.clone(),
        cache_2a,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
        None,
        None,
        None,
        Default::default(),
    )
    .await
    .expect_err("budgeted turn 2a on disk 1 must stop partially with resume frontier") else {
        panic!("expected PartialCache from disk 1 turn 2a");
    };
    assert!(
        partial_2a.validated_scan_frontier().is_some(),
        "disk 1 turn 2a must persist a validated resume_frontier"
    );
    assert!(
        partial_2a.info.failed_objects.contains_key(&disk0_meta_path),
        "turn 2a stopped before m-orphan so Disk 0's failed_objects key must still be present"
    );

    // Cycle 2 Turn B resumes on Disk 1 (`resume_frontier.is_some()`): proving `ProvenUnhealableOrphan`
    // MUST clear Disk 0's `<disk0>/.../xl.meta` key from `failed_objects` and certify immediately.
    let mut cache_2b = *partial_2a;
    let outcome_2b = cache_2b.prepare_bucket_checkpoint_with_coverage(bucket, 3, 1, source, plan, plan, identity);
    assert_eq!(outcome_2b, crate::DataUsageCachePrepareOutcome::Reused);
    assert!(cache_2b.validated_scan_frontier().is_some());
    let ctx_2b = CancellationToken::new();
    let budget_2b = ScannerCycleBudget::new(&ctx_2b, Default::default());
    let certified = scan_data_folder_scoped_with_set_width(
        ctx_2b,
        budget_2b,
        all_disks,
        Some(4),
        disk1,
        cache_2b,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
        None,
        None,
        None,
        Default::default(),
    )
    .await
    .expect("resumed disk 1 turn 2b must clear Disk 0's cross-disk failed_objects key and certify");

    assert!(certified.info.snapshot_complete, "cross-disk resumed turn must complete snapshot");
    assert!(
        certified.info.failed_objects.is_empty(),
        "Disk 0's failed_objects entry must be removed when Disk 1 proves ProvenUnhealableOrphan: {:?}",
        certified.info.failed_objects
    );
    assert!(
        certified.info.pending_heals.is_empty(),
        "stale pending_heals entry must be cleared across disk switch: {:?}",
        certified.info.pending_heals
    );
    assert_eq!(certified.info.orphan_erasure_objects.len(), 1);
    let flat = certified
        .checked_flatten_complete_scope(bucket)
        .expect("complete cross-disk resumed bucket scope");
    assert_eq!(flat.objects, 3);
    assert_eq!(flat.size, 3);
}
