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
use crate::scanner_budget::ScannerCycleBudgetConfig;
use crate::scanner_io::{ScannerDiskScanOptions, ScannerDiskScanOutcome, ScannerIODisk};
use crate::storage_api::scanner_io::ObjectIO;
use crate::{DataUsageCacheSource, DataUsageScanPlanDigest};
use std::io::Cursor;
use tokio::io::AsyncReadExt;

mod completed_compaction;
pub(in crate::scanner_folder) mod deep_compacted;
mod memory_budget;
mod periodic_snapshot;
mod segment_observation;
mod stale_policy_cache;

const CACHE_NAME: &str = "bucket/checkpoint-fixture.bin";
const STATIC_OBJECTS: u64 = 24;
const MAX_CACHE_BYTES: u64 = 1024 * 1024;
const SOURCE: DataUsageCacheSource = DataUsageCacheSource::new(0, 0);
const PLAN: DataUsageScanPlanDigest = DataUsageScanPlanDigest([17; 32]);

fn scan_options(scan_mode: HealScanMode) -> ScannerDiskScanOptions {
    // These fixtures walk thousands of synthetic objects through the real
    // local-disk path; the per-disk I/O budget would only slow them down.
    crate::SCANNER_SLEEPER.disable_disk_io_budget_for_tests();
    ScannerDiskScanOptions {
        scan_mode,
        prefix_scan_scope: None,
        checkpoint_tx: None,
        local_stop: None,
        set_drive_count: None,
    }
}

/// Real cache persistence codec and CAS calls, backed by two bounded local files.
#[derive(Debug)]
pub(super) struct FixtureStore {
    root: std::path::PathBuf,
    _owned_root: Option<tempfile::TempDir>,
    reject_save: AtomicBool,
    publication_epoch: u64,
}

impl FixtureStore {
    fn new() -> Arc<Self> {
        let root = tempfile::tempdir().expect("checkpoint fixture storage directory");
        Arc::new(Self {
            root: root.path().to_path_buf(),
            _owned_root: Some(root),
            reject_save: AtomicBool::new(false),
            publication_epoch: 0,
        })
    }

    pub(super) fn reopen(root: std::path::PathBuf) -> Arc<Self> {
        Self::reopen_at_epoch(root, 0)
    }

    pub(super) fn reopen_at_epoch(root: std::path::PathBuf, publication_epoch: u64) -> Arc<Self> {
        assert!(root.is_dir(), "reopen only an existing checkpoint fixture directory");
        Arc::new(Self {
            root,
            _owned_root: None,
            reject_save: AtomicBool::new(false),
            publication_epoch,
        })
    }

    fn path(&self, object: &str) -> std::path::PathBuf {
        if object == rustfs_data_usage::bucket_scan_progress_path("bucket") {
            return self.root.join("progress");
        }
        assert!(object.ends_with(CACHE_NAME) || object.ends_with(&format!("{CACHE_NAME}.bkp")));
        self.root.join(if object.ends_with(".bkp") { "backup" } else { "main" })
    }

    async fn strict_load(&self) -> DataUsageCache {
        let bytes = tokio::fs::read(self.root.join("main"))
            .await
            .expect("saved checkpoint fixture must exist");
        decode_fixture(&bytes).expect("saved checkpoint fixture must contain a valid bucket root")
    }
}

#[async_trait::async_trait]
impl ObjectIO for FixtureStore {
    type Error = crate::EcstoreError;
    type RangeSpec = crate::storage_api::scanner_io::HTTPRangeSpec;
    type HeaderMap = http::HeaderMap;
    type ObjectOptions = crate::ScannerObjectOptions;
    type ObjectInfo = crate::ScannerObjectInfo;
    type GetObjectReader = crate::ScannerGetObjectReader;
    type PutObjectReader = crate::ScannerPutObjReader;

    async fn get_object_reader(
        &self,
        _bucket: &str,
        object: &str,
        _range: Option<Self::RangeSpec>,
        _headers: Self::HeaderMap,
        _options: &Self::ObjectOptions,
    ) -> crate::EcstoreResult<Self::GetObjectReader> {
        let bytes = tokio::fs::read(self.path(object)).await.map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                crate::EcstoreError::FileNotFound
            } else {
                crate::EcstoreError::from(error)
            }
        })?;
        assert!(u64::try_from(bytes.len()).expect("cache length") <= MAX_CACHE_BYTES);
        Ok(crate::ScannerGetObjectReader {
            stream: Box::new(Cursor::new(bytes)),
            object_info: crate::ScannerObjectInfo {
                etag: Some("fixture".into()),
                ..Default::default()
            },
            buffered_body: None,
            body_source: Default::default(),
        })
    }

    async fn put_object(
        &self,
        _bucket: &str,
        object: &str,
        data: &mut Self::PutObjectReader,
        options: &Self::ObjectOptions,
    ) -> crate::EcstoreResult<Self::ObjectInfo> {
        if self.reject_save.load(Ordering::SeqCst) {
            return Err(crate::EcstoreError::PreconditionFailed);
        }
        let path = self.path(object);
        let exists = tokio::fs::try_exists(&path).await?;
        let preconditions = options.http_preconditions.as_ref().expect("checkpoint writes must use CAS");
        if (exists && preconditions.if_none_match_value() == Some("*"))
            || (!exists && preconditions.if_match_value().is_some())
            || (exists && preconditions.if_match_value() != Some("fixture"))
        {
            return Err(crate::EcstoreError::PreconditionFailed);
        }
        let mut bytes = Vec::new();
        (&mut data.stream).take(MAX_CACHE_BYTES + 1).read_to_end(&mut bytes).await?;
        assert!(u64::try_from(bytes.len()).expect("cache length") <= MAX_CACHE_BYTES);
        tokio::fs::write(path, bytes).await?;
        Ok(crate::ScannerObjectInfo {
            etag: Some("fixture".into()),
            ..Default::default()
        })
    }
}

#[async_trait::async_trait]
impl crate::ScannerConfigObjectDelete for FixtureStore {
    async fn scanner_data_usage_movement_generation(&self) -> Option<u64> {
        Some(0)
    }
    async fn delete_config_object(
        &self,
        _bucket: &str,
        _object: &str,
        _options: crate::ScannerObjectOptions,
    ) -> crate::EcstoreResult<crate::ScannerObjectInfo> {
        Err(crate::EcstoreError::NotImplemented)
    }

    async fn scanner_data_usage_publication_admission(&self) -> Option<crate::ScannerDataUsagePublicationAdmission> {
        Some(crate::ScannerDataUsagePublicationAdmission::unfenced_at_epoch(self.publication_epoch))
    }
}

fn decode_fixture(bytes: &[u8]) -> Result<DataUsageCache, &'static str> {
    if bytes.is_empty() || bytes.len() > usize::try_from(MAX_CACHE_BYTES).expect("fixture bound") {
        return Err("missing or oversized checkpoint fixture");
    }
    let cache = DataUsageCache::unmarshal(bytes).map_err(|_| "corrupt checkpoint fixture")?;
    if cache.info.name != "bucket" || cache.checked_flatten("bucket").is_none() {
        return Err("checkpoint fixture has no valid bucket root");
    }
    Ok(cache)
}

fn retained(cache: &DataUsageCache) -> u64 {
    assert!(
        !cache.root().is_some_and(|root| root.compacted),
        "a compacted bucket root cannot prove static-prefix coverage"
    );
    cache
        .checked_flatten("bucket/static")
        .map_or(0, |entry| u64::try_from(entry.objects).expect("fixture object count fits u64"))
}

#[derive(Debug, PartialEq, Eq)]
enum CoverageDiagnosis {
    Progress,
    NoNewWork,
    LostAtPrepare,
    LostAtReload,
    WalkWithoutRetention,
}

fn diagnose(previous: u64, prepared: u64, walked: u64, scanned: u64, reloaded: u64) -> CoverageDiagnosis {
    if reloaded < scanned {
        CoverageDiagnosis::LostAtReload
    } else if prepared < previous {
        CoverageDiagnosis::LostAtPrepare
    } else if walked > 0 && reloaded <= previous {
        CoverageDiagnosis::WalkWithoutRetention
    } else if reloaded > previous {
        CoverageDiagnosis::Progress
    } else {
        CoverageDiagnosis::NoNewWork
    }
}

#[test]
fn checkpoint_fixture_diagnosis_rejects_walk_without_retention() {
    assert_eq!(diagnose(4, 4, 9, 8, 8), CoverageDiagnosis::Progress);
    assert_eq!(diagnose(4, 4, 9, 4, 4), CoverageDiagnosis::WalkWithoutRetention);
    assert_eq!(diagnose(4, 0, 9, 4, 4), CoverageDiagnosis::LostAtPrepare);
    assert_eq!(diagnose(4, 4, 9, 8, 4), CoverageDiagnosis::LostAtReload);
    assert_eq!(diagnose(4, 4, 0, 4, 4), CoverageDiagnosis::NoNewWork);
}

#[test]
fn checkpoint_fixture_missing_and_corrupt_inputs_fail() {
    for bytes in [
        vec![],
        vec![0xc1],
        DataUsageCache::default().marshal_msg().expect("empty cache encoding"),
        vec![0; usize::try_from(MAX_CACHE_BYTES + 1).expect("oversized fixture")],
    ] {
        assert!(decode_fixture(&bytes).is_err(), "invalid fixture must not become an empty complete root");
    }
}

#[test]
fn checkpoint_fixture_compaction_preserves_aggregate_not_child_enumeration() {
    let mut cache = DataUsageCache::default();
    cache.info.name = "bucket".to_string();
    cache.replace("bucket", "", DataUsageEntry::default());
    cache.replace("bucket/static", "bucket", DataUsageEntry::default());
    for index in 0..4 {
        cache.replace(
            &format!("bucket/static/{index}"),
            "bucket/static",
            DataUsageEntry {
                objects: 1,
                ..Default::default()
            },
        );
    }
    cache.reduce_children_of(&hash_path("bucket/static"), 1, true);
    let decoded = decode_fixture(&cache.marshal_msg().expect("encode compacted cache")).expect("decode compacted fixture");
    let entry = decoded
        .find("bucket/static")
        .expect("compaction must retain the static subtree root");
    assert!(entry.compacted);
    assert!(entry.children.is_empty());
    assert_eq!(
        retained(&decoded),
        4,
        "compaction retains aggregate coverage even when leaf keys are absent"
    );
}

fn bound_checkpoint() -> (DataUsageCache, crate::DataUsageScanIdentity) {
    let identity = crate::DataUsageScanIdentity {
        version: 1,
        bucket_incarnation: Uuid::from_u128(1),
        set_layout: DataUsageScanPlanDigest([41; 32]),
        publication_epoch: 0,
        tier_registry_generation: 7,
        scan_mode: HealScanMode::Normal,
    };
    let mut cache = DataUsageCache::default();
    cache.prepare_bucket_checkpoint("bucket", 11, 7, SOURCE, PLAN, identity);
    cache.replace("bucket", "", DataUsageEntry::default());
    cache.replace(
        "bucket/static",
        "bucket",
        DataUsageEntry {
            objects: 3,
            ..Default::default()
        },
    );
    cache.info.scan_resume_after = Some("bucket/static".into());
    cache.info.scan_checkpoint = Some(DataUsageScanCheckpoint::new(
        "bucket/static".into(),
        DataUsageScanCheckpointReason::Objects,
    ));
    cache
        .seal_scan_frontier(Some("bucket/static"))
        .expect("completed fixture prefix receipt");
    (cache, identity)
}

#[tokio::test]
async fn display_progress_only_advances_after_a_durable_primary_commit() {
    let directory = tempfile::tempdir().expect("owned checkpoint storage");
    let writer = FixtureStore::reopen(directory.path().to_owned());
    let (mut cache, _) = bound_checkpoint();
    cache.info.last_update = Some(SystemTime::now());
    cache.info.scan_directory_source = Some("fixture".into());
    let revisions = DataUsageCache::default()
        .load_with_revisions(writer.clone(), CACHE_NAME)
        .await
        .expect("missing primary revisions");
    cache
        .save_with_revisions_for_epoch(writer.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
        .await
        .expect("commit primary and display sample");
    let before = tokio::fs::read(directory.path().join("progress"))
        .await
        .expect("saved progress");
    let revisions = DataUsageCache::default()
        .load_with_revisions(writer.clone(), CACHE_NAME)
        .await
        .expect("committed revisions");
    cache.info.leader_epoch += 1;
    cache.info.last_update = Some(SystemTime::now());
    writer.reject_save.store(true, Ordering::SeqCst);
    assert!(
        cache
            .save_with_revisions_for_epoch(writer.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
            .await
            .is_err()
    );
    assert_eq!(
        tokio::fs::read(directory.path().join("progress"))
            .await
            .expect("unchanged progress"),
        before
    );
    drop(writer);
    let cold_reader = FixtureStore::reopen(directory.path().to_owned());
    let mut loaded = DataUsageCache::default();
    loaded
        .load(cold_reader.clone(), CACHE_NAME)
        .await
        .expect("cold primary reload");
    let sample: rustfs_data_usage::BucketScanProgressSource = serde_json::from_slice(
        &tokio::fs::read(cold_reader.root.join("progress"))
            .await
            .expect("cold display reload"),
    )
    .expect("valid cold display sample");
    assert_eq!(loaded.display_scan_progress(0), Some(sample));
}

#[tokio::test]
async fn display_progress_keeps_reference_during_executor_enumeration_then_replaces_it_on_completion() {
    let directory = tempfile::tempdir().expect("owned checkpoint storage");
    let writer = FixtureStore::reopen(directory.path().to_owned());
    let (mut cache, _) = bound_checkpoint();
    let original_time = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
    cache.info.last_update = Some(original_time);
    cache.info.scan_coverage_measured_at = Some(10_000);
    cache.info.scan_directory_source = Some("first-executor".into());
    let mut revisions = DataUsageCache::default()
        .load_with_revisions(writer.clone(), CACHE_NAME)
        .await
        .expect("initial revision");
    cache
        .save_with_revisions_for_epoch(writer.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
        .await
        .expect("save accepted prefix");
    revisions = DataUsageCache::read_revisions(writer.clone(), CACHE_NAME)
        .await
        .expect("accepted revision");
    cache.cache.clear();
    cache.replace("bucket", "", DataUsageEntry::default());
    cache.info.scan_resume_after = None;
    cache.info.scan_checkpoint = None;
    cache.info.scan_coverage_receipt = None;
    cache.info.scan_directory_source = Some("next-executor".into());
    cache.info.leader_epoch += 1;
    cache.info.last_update = Some(original_time + Duration::from_secs(10));
    assert_eq!(cache.display_scan_progress(0).expect("enumeration sample").objects, None);
    for _ in 0..2 {
        cache
            .save_with_revisions_for_epoch(writer.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
            .await
            .expect("save reenumeration");
        revisions = DataUsageCache::read_revisions(writer.clone(), CACHE_NAME)
            .await
            .expect("enumeration revision");
        let bytes = tokio::fs::read(directory.path().join("progress"))
            .await
            .expect("shared reference sample");
        let sample: rustfs_data_usage::BucketScanProgressSource = serde_json::from_slice(&bytes).expect("reference progress");
        assert_eq!(sample.objects, Some(3));
        assert_eq!(sample.updated_at, 10_000, "carrying an observation never refreshes its measurement time");
    }
    cache.info.snapshot_complete = true;
    cache.replace(
        "bucket",
        "",
        DataUsageEntry {
            objects: 1,
            size: 11,
            ..Default::default()
        },
    );
    cache
        .save_with_revisions_for_epoch(writer, CACHE_NAME, &revisions, 0, CancellationToken::new())
        .await
        .expect("save completed smaller measurement");
    let bytes = tokio::fs::read(directory.path().join("progress"))
        .await
        .expect("completed sample");
    let sample: rustfs_data_usage::BucketScanProgressSource = serde_json::from_slice(&bytes).expect("completed progress");
    assert_eq!(
        (sample.objects, sample.size),
        (Some(1), Some(11)),
        "completion replaces old samples even after deletions"
    );
    assert_eq!(sample.stage, rustfs_data_usage::BucketScanStage::Completed);
}

#[test]
fn checkpoint_fixture_roundtrip_retains_verified_scope_but_old_reader_rebuilds() {
    let (cache, identity) = bound_checkpoint();
    let mut cache = decode_fixture(&cache.marshal_msg().expect("encode bound progress")).expect("read bound progress");
    let next_plan = DataUsageScanPlanDigest([42; 32]);
    assert_eq!(
        cache.prepare_bucket_checkpoint("bucket", 11, 7, SOURCE, next_plan, identity),
        crate::DataUsageCachePrepareOutcome::Reused
    );
    assert_eq!(retained(&cache), 3);
    assert_eq!(cache.info.scan_identity, Some(identity));
    assert_eq!(
        cache.info.scan_progress,
        Some(crate::DataUsageScanProgress {
            started_plan: PLAN,
            requested_plan: next_plan
        })
    );
    assert!(cache.info.scan_plan_digest.is_none());
    let mut old_wire = serde_json::to_value(&cache).expect("map-encoded compatibility fixture");
    let old_info = old_wire["info"].as_object_mut().expect("cache info is a map");
    old_info.remove("scan_identity");
    old_info.remove("scan_progress");
    old_info.remove("scan_coverage_receipt");
    let mut old_view: DataUsageCache = serde_json::from_value(old_wire).expect("old writer drops unknown metadata");
    assert_eq!(
        old_view.prepare_for_scan("bucket", 11, 7, SOURCE, next_plan, true),
        crate::DataUsageCachePrepareOutcome::Reset
    );
    assert!(old_view.cache.is_empty());
    assert!(!old_view.info.snapshot_complete);
}

#[test]
fn checkpoint_fixture_optional_coverage_metadata_roundtrips_together() {
    let (mut cache, _) = bound_checkpoint();
    cache.info.scan_coverage_digest = Some(DataUsageScanPlanDigest([77; 32]));
    let encoded = cache.marshal_msg().expect("encode every optional coverage field");
    let decoded = DataUsageCache::unmarshal(&encoded).expect("decode combined W03/W04 metadata map");
    assert_eq!(decoded.info.scan_identity, cache.info.scan_identity);
    assert_eq!(decoded.info.scan_progress, cache.info.scan_progress);
    assert_eq!(decoded.info.scan_coverage_receipt, cache.info.scan_coverage_receipt);
    assert_eq!(decoded.info.scan_coverage_digest, cache.info.scan_coverage_digest);
    assert_eq!(decoded.validated_scan_frontier(), Some("bucket/static"));
    assert!(!decoded.info.snapshot_complete);
}

#[test]
fn checkpoint_fixture_unchanged_complete_plan_keeps_existing_rescan_policy() {
    let (mut cache, identity) = bound_checkpoint();
    cache.info.scan_progress = None;
    cache.info.scan_plan_digest = Some(PLAN);
    cache.info.scan_resume_after = None;
    cache.info.scan_checkpoint = None;
    cache.info.scan_coverage_receipt = None;
    cache.info.snapshot_complete = true;
    assert_eq!(
        cache.prepare_bucket_checkpoint("bucket", 12, 7, SOURCE, PLAN, identity),
        crate::DataUsageCachePrepareOutcome::Reused
    );
    assert!(
        cache.info.scan_progress.is_none(),
        "unchanged complete coverage needs no forced verification sweep"
    );
    assert_eq!(cache.info.scan_plan_digest, Some(PLAN));
    assert_eq!(retained(&cache), 3);
    let next = DataUsageScanPlanDigest([44; 32]);
    cache.prepare_bucket_checkpoint("bucket", 12, 7, SOURCE, next, identity);
    assert_eq!(cache.info.scan_progress.expect("changed plan must be verified").started_plan, next);
    assert!(cache.info.scan_plan_digest.is_none());
    assert!(!cache.info.snapshot_complete);
}

#[test]
fn checkpoint_fixture_sweep_without_position_restarts_under_requested_plan() {
    let (mut cache, identity) = bound_checkpoint();
    // State saved when a mixed sweep reaches the end: observations stay, the
    // position is cleared, and the finishing cycle's plan is recorded.
    let finished = DataUsageScanPlanDigest([45; 32]);
    cache.info.scan_progress = Some(crate::DataUsageScanProgress {
        started_plan: finished,
        requested_plan: finished,
    });
    cache.info.scan_resume_after = None;
    cache.info.scan_checkpoint = None;
    cache.info.scan_coverage_receipt = None;
    let next = DataUsageScanPlanDigest([46; 32]);
    assert_eq!(
        cache.prepare_bucket_checkpoint("bucket", 12, 7, SOURCE, next, identity),
        crate::DataUsageCachePrepareOutcome::Reused
    );
    assert_eq!(
        cache.info.scan_progress,
        Some(crate::DataUsageScanProgress {
            started_plan: next,
            requested_plan: next
        }),
        "a sweep that restarts from the first entry observes nothing under the finished plan"
    );
    assert_eq!(retained(&cache), 3, "observations survive until the new sweep replaces them");
    assert!(cache.info.scan_plan_digest.is_none());
    assert!(!cache.info.snapshot_complete);
}

#[test]
fn checkpoint_fixture_sweep_with_position_keeps_its_started_plan() {
    let (cache, identity) = bound_checkpoint();
    let next = DataUsageScanPlanDigest([47; 32]);

    let mut frontier = cache.clone();
    frontier.prepare_bucket_checkpoint("bucket", 12, 7, SOURCE, next, identity);
    assert_eq!(frontier.validated_scan_frontier(), Some("bucket/static"));
    assert_eq!(
        frontier.info.scan_progress,
        Some(crate::DataUsageScanProgress {
            started_plan: PLAN,
            requested_plan: next
        }),
        "a resumed prefix was observed under the started plan"
    );

    let mut raw_cursor = cache;
    raw_cursor.info.scan_resume_after = None;
    raw_cursor.info.scan_checkpoint = None;
    raw_cursor.info.scan_coverage_receipt = None;
    let cursor = DataUsageRawEnumerationCursor::new("bucket/static".into(), Some("0002".into()), 3, [9; 32]);
    raw_cursor.info.scan_raw_enumeration_cursor = Some(cursor.clone());
    raw_cursor.prepare_bucket_checkpoint("bucket", 12, 7, SOURCE, next, identity);
    assert_eq!(raw_cursor.info.scan_raw_enumeration_cursor, Some(cursor));
    assert_eq!(
        raw_cursor
            .info
            .scan_progress
            .expect("raw cursor resumes the sweep")
            .started_plan,
        PLAN,
        "a raw enumeration cursor is a position too"
    );
    assert!(raw_cursor.info.scan_plan_digest.is_none());
}

#[test]
fn checkpoint_fixture_mixed_sweep_stays_mixed_when_plan_returns_to_started_plan() {
    let (mut cache, identity) = bound_checkpoint();
    let dirty_plan = DataUsageScanPlanDigest([48; 32]);
    let dirty_plan_2 = DataUsageScanPlanDigest([49; 32]);

    // Cycle 2: mutation fallback marks the resumed sweep mixed (PLAN -> dirty_plan).
    assert_eq!(
        cache.prepare_bucket_checkpoint_with_coverage("bucket", 12, 7, SOURCE, dirty_plan, dirty_plan, identity),
        crate::DataUsageCachePrepareOutcome::Reused
    );
    assert_eq!(
        cache.info.scan_progress,
        Some(crate::DataUsageScanProgress {
            started_plan: PLAN,
            requested_plan: dirty_plan,
        })
    );

    // Cycle 3: re-acquiring a usage watch returns checkpoint_plan_digest == PLAN.
    // The resumed sweep already bridged a mutation and must stay mixed.
    assert_eq!(
        cache.prepare_bucket_checkpoint_with_coverage("bucket", 13, 7, SOURCE, PLAN, PLAN, identity),
        crate::DataUsageCachePrepareOutcome::Reused
    );
    assert_eq!(
        cache.info.scan_progress,
        Some(crate::DataUsageScanProgress {
            started_plan: PLAN,
            requested_plan: dirty_plan,
        }),
        "returning to started_plan must not erase mixed coverage on a positioned sweep"
    );
    assert!(cache.info.scan_plan_digest.is_none());

    // Cycle 4: a newer distinct dirty plan updates requested_plan while staying mixed.
    assert_eq!(
        cache.prepare_bucket_checkpoint_with_coverage("bucket", 14, 7, SOURCE, dirty_plan_2, dirty_plan_2, identity),
        crate::DataUsageCachePrepareOutcome::Reused
    );
    assert_eq!(
        cache.info.scan_progress,
        Some(crate::DataUsageScanProgress {
            started_plan: PLAN,
            requested_plan: dirty_plan_2,
        })
    );

    // A sweep that started without a watch (started_plan == dirty_plan) and later
    // observed a watch plan also stays mixed if a subsequent cycle returns dirty_plan.
    let mut no_watch_start = bound_checkpoint().0;
    no_watch_start.info.scan_progress = Some(crate::DataUsageScanProgress {
        started_plan: dirty_plan,
        requested_plan: dirty_plan,
    });
    no_watch_start
        .seal_scan_frontier(Some("bucket/static"))
        .expect("seal frontier");
    assert_eq!(
        no_watch_start.prepare_bucket_checkpoint_with_coverage("bucket", 12, 7, SOURCE, PLAN, PLAN, identity),
        crate::DataUsageCachePrepareOutcome::Reused
    );
    assert_eq!(
        no_watch_start.info.scan_progress,
        Some(crate::DataUsageScanProgress {
            started_plan: dirty_plan,
            requested_plan: PLAN,
        })
    );
    assert_eq!(
        no_watch_start.prepare_bucket_checkpoint_with_coverage("bucket", 13, 7, SOURCE, dirty_plan, dirty_plan, identity),
        crate::DataUsageCachePrepareOutcome::Reused
    );
    assert_eq!(
        no_watch_start.info.scan_progress,
        Some(crate::DataUsageScanProgress {
            started_plan: dirty_plan,
            requested_plan: PLAN,
        })
    );

    // Once the position is cleared (new sweep from scratch), returning to PLAN resets cleanly.
    cache.info.scan_resume_after = None;
    cache.info.scan_checkpoint = None;
    cache.info.scan_coverage_receipt = None;
    assert!(!cache.has_scan_position());
    assert_eq!(
        cache.prepare_bucket_checkpoint_with_coverage("bucket", 15, 7, SOURCE, PLAN, PLAN, identity),
        crate::DataUsageCachePrepareOutcome::Reused
    );
    assert_eq!(
        cache.info.scan_progress,
        Some(crate::DataUsageScanProgress {
            started_plan: PLAN,
            requested_plan: PLAN,
        })
    );
}

#[test]
fn checkpoint_fixture_identity_changes_and_future_state_fail_closed() {
    let (cache, identity) = bound_checkpoint();
    for next_identity in [
        crate::DataUsageScanIdentity {
            bucket_incarnation: Uuid::from_u128(2),
            ..identity
        },
        crate::DataUsageScanIdentity {
            set_layout: DataUsageScanPlanDigest([9; 32]),
            ..identity
        },
        crate::DataUsageScanIdentity {
            tier_registry_generation: 8,
            ..identity
        },
        crate::DataUsageScanIdentity {
            scan_mode: HealScanMode::Deep,
            ..identity
        },
    ] {
        let mut next = cache.clone();
        assert_eq!(
            next.prepare_bucket_checkpoint("bucket", 12, 8, SOURCE, PLAN, next_identity),
            crate::DataUsageCachePrepareOutcome::Reset
        );
        assert!(next.cache.is_empty());
        assert!(next.info.scan_checkpoint.is_none());
        assert!(!next.info.snapshot_complete);
    }
    let mut source_mismatch = cache.clone();
    assert_eq!(
        source_mismatch.prepare_bucket_checkpoint("bucket", 12, 8, crate::DataUsageCacheSource::new(1, 0), PLAN, identity,),
        crate::DataUsageCachePrepareOutcome::Reset
    );
    assert!(source_mismatch.cache.is_empty());
    for cycle in [11, 12] {
        let mut handed_off = cache.clone();
        assert_eq!(
            handed_off.prepare_bucket_checkpoint("bucket", cycle, 8, SOURCE, PLAN, identity),
            crate::DataUsageCachePrepareOutcome::Reused
        );
        assert_eq!(handed_off.info.next_cycle, cycle);
        assert_eq!(handed_off.info.leader_epoch, 8);
        assert_eq!(handed_off.validated_scan_frontier(), Some("bucket/static"));
        assert_eq!(retained(&handed_off), 3);
    }
    // A cold restart or a leader handoff moves the process-local publication
    // epoch. The durable bucket scope is unchanged, so the cursor is adopted.
    let restarted_identity = crate::DataUsageScanIdentity {
        publication_epoch: identity.publication_epoch + 7,
        ..identity
    };
    for (cycle, epoch) in [(12, 7), (12, 8), (13, 8)] {
        let mut restarted = cache.clone();
        assert_eq!(
            restarted.prepare_bucket_checkpoint("bucket", cycle, epoch, SOURCE, PLAN, restarted_identity),
            crate::DataUsageCachePrepareOutcome::Reused,
            "publication epoch must not fence a durable cursor"
        );
        assert_eq!(restarted.validated_scan_frontier(), Some("bucket/static"));
        assert_eq!(retained(&restarted), 3);
    }

    let mut unverified = cache.clone();
    unverified.info.scan_resume_after = None;
    unverified.info.scan_checkpoint = None;
    unverified.info.scan_coverage_receipt = None;
    assert_eq!(
        unverified.prepare_bucket_checkpoint("bucket", 12, 8, SOURCE, PLAN, identity),
        crate::DataUsageCachePrepareOutcome::Reset,
        "a cross-epoch cache without a durable frontier proof must rebuild"
    );
    assert!(unverified.cache.is_empty());
    for (cycle, epoch, expected) in [
        (10, 7, crate::DataUsageCachePrepareOutcome::RejectedNewerCycle),
        (10, 8, crate::DataUsageCachePrepareOutcome::RejectedNewerCycle),
        (11, 6, crate::DataUsageCachePrepareOutcome::RejectedNewerLeader),
        (12, 6, crate::DataUsageCachePrepareOutcome::RejectedNewerLeader),
    ] {
        let mut next = cache.clone();
        assert_eq!(next.prepare_bucket_checkpoint("bucket", cycle, epoch, SOURCE, PLAN, identity), expected);
        assert_eq!(
            serde_json::to_value(&next).expect("current cache"),
            serde_json::to_value(&cache).expect("saved cache")
        );
    }
    for invalid in [
        crate::DataUsageScanIdentity { version: 2, ..identity },
        crate::DataUsageScanIdentity {
            bucket_incarnation: Uuid::nil(),
            ..identity
        },
    ] {
        let mut next = cache.clone();
        crate::scanner_io::current_cache_root_or_prepare_with_generation(
            &mut next,
            "bucket",
            SOURCE,
            11,
            7,
            PLAN,
            crate::scanner_io::DataUsageCacheReuseOptions {
                checkpoint_identity: Some(invalid),
                ..Default::default()
            },
        );
        assert!(next.cache.is_empty(), "unsupported identity must not retain coverage");
    }
}

#[test]
fn checkpoint_fixture_cursor_without_receipt_survives_leadership_change() {
    let (mut cache, identity) = bound_checkpoint();
    // A partial sweep that stopped before any child completed has a durable
    // cursor but no receipt signing the prefix. The cursor must still resume;
    // the missing receipt only forbids treating the prefix as covered.
    cache.info.scan_coverage_receipt = None;
    assert!(cache.validated_scan_frontier().is_none());
    assert_eq!(cache.validated_bare_scan_cursor(), Some("bucket/static"));
    let next_identity = crate::DataUsageScanIdentity {
        publication_epoch: identity.publication_epoch + 3,
        ..identity
    };
    assert_eq!(
        cache.prepare_bucket_checkpoint("bucket", 12, 8, SOURCE, PLAN, next_identity),
        crate::DataUsageCachePrepareOutcome::Reused,
        "an unproven prefix must not discard a valid enumeration cursor"
    );
    assert_eq!(cache.info.scan_resume_after.as_deref(), Some("bucket/static"));
    assert_eq!(
        cache
            .info
            .scan_checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.resume_after.as_str()),
        Some("bucket/static")
    );
    assert!(
        cache.validated_scan_frontier().is_none(),
        "adoption must not turn a cursor into coverage proof"
    );
    assert_eq!(retained(&cache), 3);

    // Caches written before the checkpoint envelope persisted only the resume
    // hint. Its format and namespace are still a valid position.
    let (mut legacy, _) = bound_checkpoint();
    legacy.info.scan_coverage_receipt = None;
    legacy.info.scan_checkpoint = None;
    assert_eq!(legacy.validated_bare_scan_cursor(), Some("bucket/static"));
    assert_eq!(
        legacy.prepare_bucket_checkpoint("bucket", 12, 8, SOURCE, PLAN, next_identity),
        crate::DataUsageCachePrepareOutcome::Reused
    );
    assert_eq!(legacy.info.scan_resume_after.as_deref(), Some("bucket/static"));
    assert_eq!(retained(&legacy), 3);

    legacy.info.scan_resume_after = Some("bucket".into());
    assert_eq!(legacy.validated_bare_scan_cursor(), Some("bucket"));
    assert!(legacy.validated_scan_frontier().is_none());
}

#[test]
fn checkpoint_fixture_corrupt_cursor_restarts_validation_without_claiming_completion() {
    let (cache, identity) = bound_checkpoint();
    for resume in ["other/static", "bucket/missing"] {
        let mut next = cache.clone();
        next.info.scan_resume_after = Some(resume.into());
        next.info.scan_checkpoint = Some(DataUsageScanCheckpoint::new(resume.into(), DataUsageScanCheckpointReason::Objects));
        let plan = DataUsageScanPlanDigest([43; 32]);
        next.prepare_bucket_checkpoint("bucket", 11, 7, SOURCE, plan, identity);
        assert_eq!(retained(&next), 3, "observations may survive an invalid cursor");
        assert!(next.info.scan_resume_after.is_none());
        assert!(next.info.scan_checkpoint.is_none());
        assert_eq!(next.info.scan_progress.expect("new verification sweep").started_plan, plan);
        assert!(!next.info.snapshot_complete);
        assert!(next.info.scan_plan_digest.is_none());
    }
}

#[test]
fn checkpoint_fixture_receipt_binds_covered_prefix_not_unvisited_suffix() {
    let (mut cache, _) = bound_checkpoint();
    cache.replace(
        "bucket/z-unvisited",
        "bucket",
        DataUsageEntry {
            objects: 99,
            ..Default::default()
        },
    );
    assert_eq!(cache.validated_scan_frontier(), Some("bucket/static"));
    let saved = decode_fixture(&cache.marshal_msg().expect("persist receipt")).expect("load receipt");
    assert_eq!(saved.validated_scan_frontier(), Some("bucket/static"));
    cache.cache.get_mut("bucket/static").expect("covered prefix").objects = 100;
    assert!(
        cache.validated_scan_frontier().is_none(),
        "altered covered content must invalidate the receipt"
    );
}

#[tokio::test]
#[serial]
async fn checkpoint_fixture_existing_uncovered_cursor_cannot_skip_to_complete() {
    let (scanner, root) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(root.clone()),
    };
    for (object, size) in [
        ("a-done/object", 1),
        ("b-pending/first", 7),
        ("b-pending/second", 1),
        ("z-stale/object", 2),
    ] {
        write_checkpoint_object(&root, object, &[(None, size)]).await;
    }
    let identity = crate::DataUsageScanIdentity {
        tier_registry_generation: crate::runtime_tier_registry_for_cycle(11, 7).await.generation,
        ..bound_checkpoint().1
    };
    for tamper_receipt_path in [false, true] {
        let store = FixtureStore::new();
        let mut cache = DataUsageCache::default();
        let revisions = cache
            .load_with_revisions(store.clone(), CACHE_NAME)
            .await
            .expect("empty fixture revisions");
        cache.prepare_bucket_checkpoint("bucket", 11, 7, SOURCE, PLAN, identity);
        cache.replace("bucket", "", DataUsageEntry::default());
        for (prefix, objects) in [("a-done", 1), ("b-pending", 99), ("z-stale", 99)] {
            cache.replace(
                &format!("bucket/{prefix}"),
                "bucket",
                DataUsageEntry {
                    objects,
                    size: objects,
                    compacted: true,
                    ..Default::default()
                },
            );
        }
        cache
            .seal_scan_frontier(Some("bucket/a-done"))
            .expect("actual completed prefix receipt");
        cache.info.scan_resume_after = Some("bucket/z-stale".into());
        cache.info.scan_checkpoint = Some(DataUsageScanCheckpoint::new(
            "bucket/z-stale".into(),
            DataUsageScanCheckpointReason::Objects,
        ));
        if tamper_receipt_path {
            cache.info.scan_coverage_receipt.as_mut().expect("receipt").through = "bucket/z-stale".into();
        }
        cache
            .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
            .await
            .expect("persist corrupted existing cursor");
        let mut loaded = store.strict_load().await;
        let revisions = loaded
            .load_with_revisions(store.clone(), CACHE_NAME)
            .await
            .expect("corrupt cursor CAS revision");
        assert!(loaded.validated_scan_frontier().is_none());
        loaded.prepare_bucket_checkpoint("bucket", 11, 7, SOURCE, PLAN, identity);
        assert!(loaded.info.scan_resume_after.is_none());
        loaded.info.skip_healing = true;
        let parent = CancellationToken::new();
        let budget = ScannerCycleBudget::new_with_progress_tracking(
            &parent,
            ScannerCycleBudgetConfig {
                max_objects: Some(2),
                ..Default::default()
            },
        );
        let outcome = scanner
            .local_disk
            .clone()
            .nsscanner_disk(
                budget.token(),
                budget.clone(),
                vec![scanner.local_disk.clone()],
                loaded,
                None,
                scan_options(HealScanMode::Normal),
            )
            .await
            .expect("scan must revisit the prefix");
        let ScannerDiskScanOutcome::Partial(cache) = outcome else {
            panic!("uncovered suffix must not become complete")
        };
        assert_eq!(budget.progress().0, 2);
        assert_eq!(cache.checked_flatten("bucket/b-pending").expect("revisited prefix").size, 7);
        assert!(!cache.info.snapshot_complete);
        cache
            .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
            .await
            .expect("persist verified partial");
        assert!(!store.strict_load().await.info.snapshot_complete);
    }
}

#[tokio::test]
#[serial]
async fn checkpoint_fixture_failed_child_prevents_receipt_advancing_past_gap() {
    let (scanner, root) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(root.clone()),
    };
    for object in ["a-good", "b-skipped", "c-later"] {
        write_checkpoint_object(&root, object, &[(None, 1)]).await;
    }
    let identity = crate::DataUsageScanIdentity {
        tier_registry_generation: crate::runtime_tier_registry_for_cycle(11, 7).await.generation,
        ..bound_checkpoint().1
    };
    let mut cache = DataUsageCache::default();
    cache.prepare_bucket_checkpoint("bucket", 11, 7, SOURCE, PLAN, identity);
    cache.info.skip_healing = true;
    cache.info.failed_objects.insert(
        root.join("bucket/b-skipped/xl.meta").to_string_lossy().into_owned(),
        FolderScanner::now_secs(),
    );
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &parent,
        ScannerCycleBudgetConfig {
            max_objects: Some(2),
            ..Default::default()
        },
    );
    let result = scanner
        .local_disk
        .clone()
        .nsscanner_disk(
            budget.token(),
            budget,
            vec![scanner.local_disk.clone()],
            cache,
            None,
            scan_options(HealScanMode::Normal),
        )
        .await
        .expect("scan with a known failed child");
    let ScannerDiskScanOutcome::Partial(cache) = result else {
        panic!("skipped failure is not complete")
    };
    assert_eq!(cache.validated_scan_frontier(), Some("bucket/a-good"));
    assert!(!cache.info.failed_objects.is_empty());
    assert!(!cache.info.snapshot_complete);
}

#[tokio::test]
#[serial]
async fn checkpoint_fixture_complete_sampling_partial_resumes_with_fixed_budget() {
    check_complete_sampling_resumption(HealScanMode::Normal).await;
}

#[tokio::test]
#[serial]
async fn checkpoint_fixture_normal_partial_reenters_prefix_for_deep_scan() {
    check_complete_sampling_resumption(HealScanMode::Deep).await;
}

async fn check_complete_sampling_resumption(resume_mode: HealScanMode) {
    let (scanner, root) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(root.clone()),
    };
    for index in 0..9 {
        write_checkpoint_object(&root, &format!("prefix/{index:04}"), &[(None, 1)]).await;
    }
    let identity = crate::DataUsageScanIdentity {
        tier_registry_generation: crate::runtime_tier_registry_for_cycle(11, 7).await.generation,
        ..bound_checkpoint().1
    };
    let mut cache = DataUsageCache::default();
    cache.prepare_bucket_checkpoint("bucket", 11, 7, SOURCE, PLAN, identity);
    cache.info.skip_healing = true;
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&parent, Default::default());
    // Seed an existing complete baseline; every recovery attempt below is bounded.
    let baseline = scanner
        .local_disk
        .clone()
        .nsscanner_disk(
            budget.token(),
            budget,
            vec![scanner.local_disk.clone()],
            cache,
            None,
            scan_options(HealScanMode::Normal),
        )
        .await
        .expect("initial complete baseline");
    let ScannerDiskScanOutcome::Complete(mut cache) = baseline else { panic!("baseline is complete") };
    let mut deep_current = cache.clone();
    let deep_identity = crate::DataUsageScanIdentity {
        scan_mode: HealScanMode::Deep,
        ..identity
    };
    let state = crate::scanner_io::current_cache_root_or_prepare_with_generation(
        &mut deep_current,
        "bucket",
        SOURCE,
        11,
        7,
        PLAN,
        crate::scanner_io::DataUsageCacheReuseOptions {
            checkpoint_identity: Some(deep_identity),
            ..Default::default()
        },
    );
    assert!(
        matches!(state, crate::scanner_io::DataUsageCacheScanState::Prepared { .. }),
        "Normal complete is not Deep Current"
    );
    // The first sweep already compacts this prefix. Select its sampling
    // cycle so the bounded scan exercises interruption rather than reuse.
    let sampling_cycles = data_usage_update_dir_cycles();
    let sampling_cycle = (12..12 + sampling_cycles)
        .find(|cycle| hash_path("bucket/prefix").mod_(*cycle, sampling_cycles))
        .expect("one prefix sampling cycle per rotation");
    cache.prepare_bucket_checkpoint("bucket", u64::from(sampling_cycle), 7, SOURCE, PLAN, identity);
    assert!(cache.info.scan_progress.is_none(), "complete unchanged baseline uses existing sampling");
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &parent,
        ScannerCycleBudgetConfig {
            max_objects: Some(3),
            ..Default::default()
        },
    );
    let outcome = scanner
        .local_disk
        .clone()
        .nsscanner_disk(
            budget.token(),
            budget,
            vec![scanner.local_disk.clone()],
            cache,
            None,
            scan_options(HealScanMode::Normal),
        )
        .await
        .expect("sampling interruption");
    let ScannerDiskScanOutcome::Partial(cache) = outcome else {
        panic!("sampling must exhaust the three-object budget")
    };
    assert!(cache.info.scan_progress.is_none());
    assert_eq!(cache.info.scan_plan_digest, Some(PLAN));
    assert!(cache.info.scan_checkpoint.is_some());
    let store = FixtureStore::new();
    let mut loaded = DataUsageCache::default();
    let revisions = loaded
        .load_with_revisions(store.clone(), CACHE_NAME)
        .await
        .expect("fixture revision");
    cache
        .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
        .await
        .expect("persist sampling partial");
    if resume_mode == HealScanMode::Deep {
        write_checkpoint_object(&root, "prefix/0000", &[(None, 7)]).await;
    }
    let resumed_identity = crate::DataUsageScanIdentity {
        scan_mode: resume_mode,
        ..identity
    };
    for round in 0..16 {
        let mut loaded = DataUsageCache::default();
        let revisions = loaded
            .load_with_revisions(store.clone(), CACHE_NAME)
            .await
            .expect("reload partial each recovery round");
        loaded.prepare_bucket_checkpoint("bucket", u64::from(sampling_cycle), 7, SOURCE, PLAN, resumed_identity);
        assert!(loaded.info.scan_progress.is_some(), "sampling partial must enter forward validation");
        loaded.info.skip_healing = true;
        let parent = CancellationToken::new();
        let budget = ScannerCycleBudget::new_with_progress_tracking(
            &parent,
            ScannerCycleBudgetConfig {
                max_objects: Some(3),
                ..Default::default()
            },
        );
        let result = scanner
            .local_disk
            .clone()
            .nsscanner_disk(
                budget.token(),
                budget,
                vec![scanner.local_disk.clone()],
                loaded,
                None,
                scan_options(resume_mode),
            )
            .await
            .expect("bounded recovery scan");
        let (cache, complete) = match result {
            ScannerDiskScanOutcome::Partial(cache) => (cache, false),
            ScannerDiskScanOutcome::Complete(cache) => (cache, true),
            _ => panic!("fixture namespace remains present"),
        };
        if round == 0 && resume_mode == HealScanMode::Deep {
            assert_eq!(cache.find("bucket/prefix/0000").expect("Deep revisits earlier prefix").size, 7);
        }
        cache
            .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
            .await
            .expect("save bounded recovery");
        if complete {
            let root = store.strict_load().await.checked_flatten("bucket").expect("certified root");
            assert_eq!(root.objects, 9);
            assert_eq!(root.size, if resume_mode == HealScanMode::Deep { 15 } else { 9 });
            return;
        }
    }
    panic!("sampling interruption must recover with the unchanged three-object budget");
}

#[tokio::test]
#[serial]
async fn checkpoint_fixture_save_reload_resume_across_cycles_and_leaders() {
    run_checkpoint_fixture(false, |cycle, epoch| std::future::ready((cycle + 1, epoch + 1))).await;
}

#[tokio::test]
#[serial]
async fn checkpoint_fixture_hot_digest_retains_partial_progress() {
    run_checkpoint_fixture(true, |cycle, epoch| std::future::ready((cycle + 1, epoch + 1))).await;
}

/// A bucket written between every cycle requests a new plan each round. Once
/// a budget-cut sweep has ended as mixed, the next sweep starts from the first
/// entry and must certify under its own plan instead of staying mixed forever.
#[tokio::test]
#[serial]
async fn checkpoint_fixture_hot_bucket_certifies_first_full_sweep_after_mixed_end() {
    hot_bucket_certifies_first_full_sweep_after_mixed_end(false).await;
}

#[tokio::test]
#[serial]
async fn checkpoint_fixture_hot_bucket_certifies_after_mixed_end_and_leader_handoff() {
    hot_bucket_certifies_first_full_sweep_after_mixed_end(true).await;
}

async fn hot_bucket_certifies_first_full_sweep_after_mixed_end(advance_epoch: bool) {
    let logs = CapturedLogs::default();
    logs.capture(tracing::Level::DEBUG, run_hot_bucket_certification(advance_epoch, &logs))
        .await;
}

async fn run_hot_bucket_certification(advance_epoch: bool, logs: &CapturedLogs) {
    let (scanner, root) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(root.clone()),
    };
    for index in 0..STATIC_OBJECTS {
        write_checkpoint_object(&root, &format!("static/{index:04}"), &[(None, 1)]).await;
    }
    let identity = crate::DataUsageScanIdentity {
        version: 1,
        bucket_incarnation: Uuid::from_u128(1),
        set_layout: DataUsageScanPlanDigest([41; 32]),
        publication_epoch: 0,
        tier_registry_generation: crate::runtime_tier_registry_for_cycle(11, 7).await.generation,
        scan_mode: HealScanMode::Normal,
    };
    let store = FixtureStore::new();
    // (object budget, expected complete): a budget-cut sweep, its unbounded
    // tail that ends mixed, then fresh unbounded sweeps under new plans.
    let rounds = [(Some(4), false), (None, false), (None, true), (None, true)];
    for (round, (max_objects, expect_complete)) in (0_u64..).zip(rounds) {
        let cycle = 11 + round;
        let leader_epoch = if advance_epoch { 7 + round } else { 7 };
        write_checkpoint_object(&root, "hot/current", &[(None, 1)]).await;
        let plan = crate::scanner_io::checkpoint_fixture_bucket_digest(PLAN, Some(round));
        let mut cache = DataUsageCache::default();
        let revisions = cache
            .load_with_revisions(store.clone(), CACHE_NAME)
            .await
            .expect("load checkpoint revisions");
        crate::scanner_io::current_cache_root_or_prepare_with_generation(
            &mut cache,
            "bucket",
            SOURCE,
            cycle,
            leader_epoch,
            plan,
            crate::scanner_io::DataUsageCacheReuseOptions {
                require_source: true,
                tier_registry_generation: Some(identity.tier_registry_generation),
                checkpoint_identity: Some(identity),
                checkpoint_plan_digest: None,
                completed_checkpoint_cycle_floor: None,
                has_active_lifecycle: false,
            },
        );
        cache.info.skip_healing = true;
        let parent = CancellationToken::new();
        let budget = ScannerCycleBudget::new_with_progress_tracking(
            &parent,
            ScannerCycleBudgetConfig {
                max_objects,
                ..Default::default()
            },
        );
        let outcome = scanner
            .local_disk
            .clone()
            .nsscanner_disk(
                budget.token(),
                budget.clone(),
                vec![scanner.local_disk.clone()],
                cache,
                None,
                scan_options(HealScanMode::Normal),
            )
            .await
            .expect("hot bucket sweep outcome");
        let (cache, complete) = match outcome {
            ScannerDiskScanOutcome::Complete(cache) => (cache, true),
            ScannerDiskScanOutcome::Partial(cache) => (cache, false),
            ScannerDiskScanOutcome::NamespaceNotFound(_) => panic!("fixture namespace exists"),
        };
        assert_eq!(budget.budget_elapsed(), max_objects.is_some(), "round {round} budget");
        cache
            .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
            .await
            .expect("save hot bucket sweep");
        let saved = store.strict_load().await;
        assert_eq!(complete, expect_complete, "round {round} outcome");
        assert_eq!(saved.info.snapshot_complete, expect_complete, "round {round} saved completion");
        assert_eq!(saved.info.next_cycle, cycle);
        assert_eq!(saved.info.leader_epoch, leader_epoch);
        if round == 1 {
            assert!(saved.info.scan_resume_after.is_none());
            assert!(saved.info.scan_checkpoint.is_none());
            assert!(saved.info.scan_raw_enumeration_cursor.is_none());
            assert!(saved.info.scan_raw_enumeration_page_index.is_none());
            assert!(saved.info.scan_coverage_receipt.is_none());
            let observation = saved
                .completed_bucket_observation()
                .expect("mixed EOF stores a separate complete observation");
            assert_eq!((observation.entry.objects, observation.entry.size), (25, 25));
            assert_eq!(observation.completed_epoch, leader_epoch);
            assert_eq!(observation.completed_cycle, cycle);
            assert_ne!(observation.started_plan, observation.requested_plan);
            assert!(
                !saved.info.lkg_snapshot_complete,
                "mixed EOF must not masquerade as a legacy canonical value"
            );
            let progress = saved.info.scan_progress.expect("mixed tail retains a verification plan");
            assert_eq!(progress.started_plan, plan);
            assert_eq!(progress.requested_plan, plan);
        }
        if expect_complete {
            assert!(
                saved.info.scan_bucket_observations.is_empty(),
                "fresh complete supersedes the older mixed observation"
            );
            assert_eq!(saved.info.scan_plan_digest, Some(plan), "round {round} certifies its own plan");
            assert!(saved.info.scan_progress.is_none());
            let total = saved.checked_flatten("bucket").expect("complete bucket root");
            assert_eq!((total.objects, total.versions, total.size), (25, 0, 25));
        } else {
            assert!(saved.info.scan_plan_digest.is_none(), "round {round} must not certify");
        }
    }
    let captured = logs.contents();
    let all_events = captured
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("scanner JSON event"))
        .collect::<Vec<_>>();
    let admissions = all_events
        .iter()
        .filter(|event| event["fields"]["state"] == "bucket_checkpoint_prepared")
        .collect::<Vec<_>>();
    assert_eq!(admissions.len(), 4, "every sweep must identify fresh versus resumed admission");
    for (round, event) in admissions.iter().enumerate() {
        let fields = &event["fields"];
        let round_cycle = 11 + u64::try_from(round).expect("round fits u64");
        assert_eq!(fields["cycle"], round_cycle);
        assert_eq!(fields["leader_epoch"], if advance_epoch { round_cycle - 4 } else { 7 });
        assert_eq!(fields["previous_cycle"], if round == 0 { 0 } else { round_cycle - 1 });
        assert_eq!(
            fields["previous_leader_epoch"],
            if round == 0 {
                0
            } else if advance_epoch {
                round_cycle - 5
            } else {
                7
            }
        );
        assert_eq!(fields["resume_position"], round == 1);
        assert_eq!(fields["mixed_coverage"], round == 1);
    }
    let events = all_events
        .iter()
        .filter(|event| event["fields"]["state"] == "bucket_sweep_incomplete")
        .collect::<Vec<_>>();
    assert_eq!(events.len(), 1, "only the mixed tail needs a verification-sweep diagnostic");
    let fields = &events[0]["fields"];
    assert_eq!(fields["bucket"], "bucket");
    assert_eq!(fields["pool"], 0);
    assert_eq!(fields["set"], 0);
    assert_eq!(fields["cycle"], 12);
    assert_eq!(fields["leader_epoch"], if advance_epoch { 8 } else { 7 });
    assert_eq!(fields["resume_position_on_entry"], true);
    assert_eq!(fields["resume_position"], false);
    assert_eq!(fields["mixed_coverage"], true);
    assert_eq!(fields["unresolved_objects"], false);
    assert_eq!(fields["coverage_gap"], false);
    assert_eq!(fields["failed_objects"], 0);
    assert_eq!(fields["size_reconciliation_entries"], 0);
}

#[tokio::test(flavor = "current_thread")]
#[serial]
async fn checkpoint_admission_log_capture_survives_another_future_dispatcher() {
    let logs = CapturedLogs::default();
    let (mut cache, identity) = bound_checkpoint();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let captured = logs.capture(tracing::Level::DEBUG, async move {
        entered_tx.send(()).expect("announce captured future");
        ready_rx.await.expect("competing dispatcher is installed");
        for cycle in 100..104 {
            cache.prepare_bucket_checkpoint("bucket", cycle, 9, SOURCE, PLAN, identity);
            assert_eq!(cache.info.next_cycle, cycle);
        }
        done_tx.send(()).expect("announce checkpoint completion");
    });
    let competing = async {
        entered_rx.await.expect("captured future has yielded");
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::ERROR)
            .with_writer(std::io::sink)
            .finish();
        // An unrelated future keeps a quieter thread-local default while
        // the captured future resumes on this same runtime thread.
        let _guard = tracing::subscriber::set_default(subscriber);
        ready_tx.send(()).expect("announce competing dispatcher");
        done_rx.await.expect("checkpoint preparation has completed");
    };
    tokio::join!(captured, competing);

    let events = logs
        .contents()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("scanner JSON event"))
        .filter(|event| event["fields"]["state"] == "bucket_checkpoint_prepared")
        .collect::<Vec<_>>();
    assert_eq!(events.len(), 4, "all checkpoint admissions must use the captured dispatcher");
    for (cycle, event) in (100..104).zip(events) {
        assert_eq!(event["fields"]["cycle"], cycle);
    }
}

pub(super) async fn write_checkpoint_object(root: &std::path::Path, object: &str, versions: &[(Option<Uuid>, i64)]) {
    let mut metadata = FileMeta::new();
    for (index, (version_id, size)) in versions.iter().enumerate() {
        let mut info = FileInfo::new(object, 4, 2);
        info.volume = "bucket".into();
        info.version_id = *version_id;
        info.versioned = version_id.is_some();
        info.size = *size;
        info.mod_time = Some(
            OffsetDateTime::from_unix_timestamp(1_700_000_000 + i64::try_from(index).expect("fixture index"))
                .expect("non-sentinel fixture modification time"),
        );
        metadata.add_version(info).expect("fixture version");
    }
    write_test_object_metadata_bytes(root, "bucket", object, &metadata.marshal_msg().expect("fixture metadata")).await;
}

pub(super) async fn scan_budgeted_metadata_repair_tail() -> DataUsageCache {
    let (scanner, root) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(root.clone()),
    };
    for index in 0..8 {
        write_checkpoint_object(&root, &format!("static/{index:04}"), &[(None, 1)]).await;
    }
    let tail = "static/zz-failed";
    write_test_object_metadata_bytes(&root, "bucket", tail, b"not-valid-filemeta").await;
    let identity = crate::DataUsageScanIdentity {
        version: 1,
        bucket_incarnation: Uuid::from_u128(1),
        set_layout: DataUsageScanPlanDigest([41; 32]),
        publication_epoch: 0,
        tier_registry_generation: crate::runtime_tier_registry_for_cycle(11, 7).await.generation,
        scan_mode: HealScanMode::Normal,
    };
    let store = FixtureStore::new();
    let mut retained_prefix = 0;
    for round in 0..12_u64 {
        let mut cache = DataUsageCache::default();
        let revisions = cache
            .load_with_revisions(store.clone(), CACHE_NAME)
            .await
            .expect("load repair-tail checkpoint");
        assert_eq!(
            cache.prepare_bucket_checkpoint("bucket", 11 + round, 7 + round, SOURCE, PLAN, identity),
            if round == 0 {
                crate::DataUsageCachePrepareOutcome::Reset
            } else {
                crate::DataUsageCachePrepareOutcome::Reused
            },
            "a bounded repair scan must keep its verified prefix across the handoff"
        );
        cache.info.skip_healing = false;
        let ctx = CancellationToken::new();
        let budget = ScannerCycleBudget::new_with_progress_tracking(
            &ctx,
            ScannerCycleBudgetConfig {
                max_objects: Some(4),
                ..Default::default()
            },
        );
        let outcome = scanner
            .local_disk
            .clone()
            .nsscanner_disk(
                budget.token(),
                budget.clone(),
                vec![scanner.local_disk.clone()],
                cache,
                None,
                scan_options(HealScanMode::Normal),
            )
            .await
            .expect("required metadata repair must produce a partial scan");
        let ScannerDiskScanOutcome::Partial(cache) = outcome else {
            panic!("unrepaired metadata cannot certify a complete bucket")
        };
        assert!(!cache.info.skip_healing);
        assert!(!cache.info.snapshot_complete);
        cache
            .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
            .await
            .expect("persist scanner repair obligation with CAS");
        let saved = store.strict_load().await;
        if let Some(pending) = saved
            .info
            .pending_heals
            .iter()
            .find(|entry| entry.object.as_deref() == Some(tail))
        {
            assert!(round > 0, "the repair target must be outside the first bounded prefix");
            assert_eq!(pending.bucket, "bucket");
            assert_eq!(pending.kind, PendingScannerHealKind::Object);
            assert!(!saved.info.snapshot_complete);
            assert!(retained_prefix >= 4, "the saved prefix must advance before discovering the tail");
            return saved;
        }
        let retained_now = retained(&saved);
        assert!(retained_now > retained_prefix, "the bounded scan must retain new prefix observations");
        retained_prefix = retained_now;
    }
    panic!("required metadata repair at the budgeted tail was never discovered");
}

pub(crate) async fn run_checkpoint_fixture<Handoff, Step>(change_digest: bool, mut handoff: Handoff) -> DataUsageCache
where
    Handoff: FnMut(u64, u64) -> Step,
    Step: std::future::Future<Output = (u64, u64)>,
{
    let (scanner, root) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(root.clone()),
    };
    for index in 0..STATIC_OBJECTS {
        write_checkpoint_object(&root, &format!("static/{index:04}"), &[(None, 1)]).await;
    }
    let identity = crate::DataUsageScanIdentity {
        version: 1,
        bucket_incarnation: Uuid::from_u128(1),
        set_layout: DataUsageScanPlanDigest([41; 32]),
        publication_epoch: 0,
        tier_registry_generation: crate::runtime_tier_registry_for_cycle(11, 7).await.generation,
        scan_mode: HealScanMode::Normal,
    };
    let store = FixtureStore::new();
    let mut previous = 0;
    let mut visited = 0;
    let mut cycle = 11;
    let mut epoch = 7;
    for round in 0..3_u8 {
        write_checkpoint_object(&root, "hot/current", &[(None, 1)]).await;
        let mut cache = DataUsageCache::default();
        let revisions = cache
            .load_with_revisions(store.clone(), CACHE_NAME)
            .await
            .expect("load checkpoint revisions");
        if round > 0 {
            assert_eq!(retained(&store.strict_load().await), previous);
        }
        let plan = crate::scanner_io::checkpoint_fixture_bucket_digest(PLAN, change_digest.then_some(u64::from(round)));
        // A timed-out cycle advances both the cycle and the leader epoch.
        crate::scanner_io::current_cache_root_or_prepare_with_generation(
            &mut cache,
            "bucket",
            SOURCE,
            cycle,
            epoch,
            plan,
            crate::scanner_io::DataUsageCacheReuseOptions {
                require_source: true,
                tier_registry_generation: None,
                checkpoint_identity: Some(identity),
                checkpoint_plan_digest: None,
                completed_checkpoint_cycle_floor: None,
                has_active_lifecycle: false,
            },
        );
        let prepared = retained(&cache);
        cache.info.skip_healing = true;
        let parent = CancellationToken::new();
        let budget = ScannerCycleBudget::new_with_progress_tracking(
            &parent,
            ScannerCycleBudgetConfig {
                max_objects: Some(4),
                ..Default::default()
            },
        );
        let outcome = scanner
            .local_disk
            .clone()
            .nsscanner_disk(
                budget.token(),
                budget.clone(),
                vec![scanner.local_disk.clone()],
                cache,
                None,
                ScannerDiskScanOptions {
                    scan_mode: HealScanMode::Normal,
                    prefix_scan_scope: None,
                    checkpoint_tx: None,
                    local_stop: None,
                    set_drive_count: None,
                },
            )
            .await
            .expect("budgeted local disk scan returns partial cache");
        let ScannerDiskScanOutcome::Partial(cache) = outcome else {
            panic!("budgeted fixture must remain partial")
        };
        assert!(!cache.info.snapshot_complete, "partial must never publish a complete root");
        assert_eq!(budget.reason(), Some(crate::scanner_budget::ScannerCycleBudgetReason::Objects));
        let scanned = retained(&cache);
        cache
            .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
            .await
            .expect("persist partial checkpoint");
        let mut loaded = DataUsageCache::default();
        loaded
            .load(store.clone(), CACHE_NAME)
            .await
            .expect("reload persisted partial checkpoint");
        let reloaded = retained(&loaded);
        assert_eq!(reloaded, retained(&store.strict_load().await));
        assert_eq!(scanned, reloaded, "save/load must retain static subtree coverage");
        assert!(!loaded.info.snapshot_complete);
        visited += budget.entries_visited();
        let diagnosis = diagnose(previous, prepared, budget.entries_visited(), scanned, reloaded);
        eprintln!(
            "checkpoint_fixture round={round} hot_digest={change_digest} visited_total={visited} before={previous} prepared={prepared} scanned={scanned} reloaded={reloaded} diagnosis={diagnosis:?}"
        );
        assert_eq!(
            diagnosis,
            CoverageDiagnosis::Progress,
            "visited growth must produce durable static coverage"
        );
        assert!(loaded.info.scan_plan_digest.is_none(), "old readers must rebuild an uncertified sweep");
        crate::remote_scanner::checkpoint_fixture_partial_return(budget.progress(), budget.entries_visited()).await;
        previous = reloaded;
        (cycle, epoch) = handoff(loaded.info.next_cycle, loaded.info.leader_epoch).await;
    }
    assert!(visited > 0, "fixture must exercise the directory walk");
    assert!(previous > 0, "fixture must retain and enumerate static subtree entries");

    let mut loaded = DataUsageCache::default();
    let revisions = loaded
        .load_with_revisions(store.clone(), CACHE_NAME)
        .await
        .expect("load final checkpoint");
    let before = tokio::fs::read(store.root.join("main"))
        .await
        .expect("read durable checkpoint bytes");
    let epoch_error = loaded
        .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 1, CancellationToken::new())
        .await
        .expect_err("stale publication epoch must reject persistence");
    assert!(epoch_error.to_string().contains(crate::SCANNER_PUBLICATION_EPOCH_CHANGED));
    store.reject_save.store(true, Ordering::SeqCst);
    loaded.info.next_cycle += 1;
    loaded
        .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
        .await
        .expect_err("injected save failure must not report durable progress");
    assert_eq!(
        tokio::fs::read(store.root.join("main"))
            .await
            .expect("read unchanged checkpoint bytes"),
        before
    );

    let parent = CancellationToken::new();
    parent.cancel();
    let budget = ScannerCycleBudget::new(&parent, Default::default());
    let result = scanner
        .local_disk
        .clone()
        .nsscanner_disk(
            budget.token(),
            budget.clone(),
            vec![scanner.local_disk.clone()],
            loaded.clone(),
            None,
            ScannerDiskScanOptions {
                scan_mode: HealScanMode::Normal,
                prefix_scan_scope: None,
                checkpoint_tx: None,
                local_stop: None,
                set_drive_count: None,
            },
        )
        .await;
    assert!(result.is_err(), "pre-scan cancellation must not produce a complete root");
    assert_eq!(budget.reason(), None, "parent cancellation is not object budget exhaustion");

    store.reject_save.store(false, Ordering::SeqCst);
    write_checkpoint_object(&root, "static/0000", &[(Some(Uuid::from_u128(2)), 7), (Some(Uuid::from_u128(3)), 3)]).await;
    tokio::fs::remove_dir_all(root.join("bucket/static/0001"))
        .await
        .expect("remove previously scanned fixture object");
    write_checkpoint_object(&root, "hot/later", &[(None, 1)]).await;
    let final_plan = crate::scanner_io::checkpoint_fixture_bucket_digest(PLAN, Some(3));
    let mut saw_mixed_sweep_end = false;
    for _ in 0..32 {
        let mut cache = DataUsageCache::default();
        let revisions = cache
            .load_with_revisions(store.clone(), CACHE_NAME)
            .await
            .expect("reload every bounded round");
        crate::scanner_io::current_cache_root_or_prepare_with_generation(
            &mut cache,
            "bucket",
            SOURCE,
            cycle,
            epoch,
            final_plan,
            crate::scanner_io::DataUsageCacheReuseOptions {
                require_source: true,
                tier_registry_generation: Some(identity.tier_registry_generation),
                checkpoint_identity: Some(identity),
                checkpoint_plan_digest: None,
                completed_checkpoint_cycle_floor: None,
                has_active_lifecycle: false,
            },
        );
        cache.info.skip_healing = true;
        let parent = CancellationToken::new();
        let budget = ScannerCycleBudget::new_with_progress_tracking(
            &parent,
            ScannerCycleBudgetConfig {
                max_objects: Some(4),
                ..Default::default()
            },
        );
        let outcome = scanner
            .local_disk
            .clone()
            .nsscanner_disk(
                budget.token(),
                budget.clone(),
                vec![scanner.local_disk.clone()],
                cache,
                None,
                scan_options(HealScanMode::Normal),
            )
            .await
            .expect("bounded sweep outcome");
        let (cache, complete) = match outcome {
            ScannerDiskScanOutcome::Complete(cache) => (cache, true),
            ScannerDiskScanOutcome::Partial(cache) => (cache, false),
            ScannerDiskScanOutcome::NamespaceNotFound(_) => panic!("fixture namespace exists"),
        };
        cache
            .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
            .await
            .expect("save each bounded sweep");
        let saved = store.strict_load().await;
        if complete {
            assert!(
                saw_mixed_sweep_end,
                "a clean tail must first finish as partial before a new validation sweep"
            );
            assert!(saved.info.snapshot_complete);
            assert!(saved.info.scan_progress.is_none());
            assert!(saved.info.scan_checkpoint.is_none());
            assert_eq!(saved.info.scan_plan_digest, Some(final_plan));
            let total = saved.checked_flatten("bucket").expect("complete bucket root");
            assert_eq!((total.objects, total.versions, total.size), (25, 2, 34));
            assert_eq!(saved.checked_flatten("bucket/static").expect("static subtree").objects, 23);
            assert_eq!(saved.checked_flatten("bucket/hot").expect("hot subtree").objects, 2);
            return saved;
        }
        assert!(!saved.info.snapshot_complete);
        assert!(saved.info.scan_plan_digest.is_none());
        if !budget.budget_elapsed() {
            saw_mixed_sweep_end = true;
        }
        (cycle, epoch) = handoff(saved.info.next_cycle, saved.info.leader_epoch).await;
    }
    panic!("finite stable fixture must converge using the same four-object budget without an unbounded final sweep");
}

fn emit_first_registration_capture_event() {
    tracing::debug!(
        target: "rustfs::scanner::folder",
        event = EVENT_SCANNER_FOLDER_STATE,
        component = LOG_COMPONENT_SCANNER,
        subsystem = LOG_SUBSYSTEM_FOLDER,
        state = "first_registration_capture",
        "Scanner test capture exercised first callsite registration"
    );
}

#[tokio::test(flavor = "current_thread")]
#[serial]
async fn checkpoint_log_capture_survives_first_registration_on_unsubscribed_thread() {
    let logs = CapturedLogs::default();
    // Construct the capture before polling it: its subscriber must be live
    // when the other thread first registers this otherwise unused callsite.
    let captured = logs.capture(tracing::Level::DEBUG, async {
        emit_first_registration_capture_event();
    });
    std::thread::spawn(emit_first_registration_capture_event)
        .join()
        .expect("unsubscribed first-registration thread");
    captured.await;
    let events = logs
        .contents()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("scanner JSON event"))
        .filter(|event| event["fields"]["state"] == "first_registration_capture")
        .count();
    assert_eq!(
        events, 1,
        "first registration without a subscriber must not disable the captured callsite"
    );
}
