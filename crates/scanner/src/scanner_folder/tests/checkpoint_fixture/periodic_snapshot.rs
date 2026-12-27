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

//! Periodic snapshots captured while nested traversal frames are still active.

use super::super::enumeration_restart::{REQUEST_ENV, read_bounded};
use super::*;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use tokio::sync::Notify;

const OBJECTS: u64 = 8;

fn prepare_scanner(scanner: &mut FolderScanner, cache: DataUsageCache) {
    scanner.resume_frontier = cache.validated_scan_frontier().map(str::to_owned);
    scanner.coverage_frontier = scanner.resume_frontier.clone();
    scanner.resume_failed_paths = failed_scan_paths(&cache);
    scanner.new_cache = DataUsageCache {
        info: cache.info.clone(),
        ..Default::default()
    };
    scanner.old_cache = cache;
    scanner.is_erasure_mode = true;
    scanner.skip_heal.store(true, Ordering::SeqCst);
    scanner.sleeper = DynamicSleeper::new(rustfs_config::ScannerSpeed::Fastest);
}

#[tokio::test]
#[serial]
async fn periodic_maintenance_revisit_cannot_replace_a_saved_frontier_without_work() {
    use super::super::super::directory_cursor::DirectoryCheckpoint;
    use crate::data_usage_define::{MaintenancePolicies, MaintenancePolicy};

    let (mut scanner, root) = build_test_scanner().await;
    let _guard = TestGuard { temp_dir: Some(root) };
    let mut cache = DataUsageCache::default();
    cache.prepare_bucket_checkpoint("bucket", 11, 7, SOURCE, PLAN, bound_checkpoint().1);
    cache.info.scan_progress.as_mut().expect("active sweep").requested_plan = DataUsageScanPlanDigest([97; 32]);
    cache.info.scan_directory_source = Some("fixture-disk".to_owned());
    cache.replace("bucket", "", DataUsageEntry::default());
    cache.replace(
        "bucket/z",
        "bucket",
        DataUsageEntry {
            objects: 1,
            size: 1,
            ..Default::default()
        },
    );
    cache.seal_scan_frontier(Some("bucket/z")).expect("saved linked prefix");
    let [receipt, _] = DirectoryCheckpoint::storage_fixture(&cache.info, 4, [1, 1]).await;
    scanner
        .directory_checkpoints
        .entry("bucket".to_owned())
        .or_default()
        .insert("fixture-disk".to_owned(), Arc::new(std::sync::Mutex::new(Some(receipt.clone()))));
    cache.info.scan_directory_work = vec![receipt];
    let store = FixtureStore::new();
    let revisions = DataUsageCache::default()
        .load_with_revisions(store.clone(), CACHE_NAME)
        .await
        .expect("initial revisions");
    let revisions = cache
        .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
        .await
        .expect("persist the pre-rewind frontier")
        .expect("saved revision");
    prepare_scanner(&mut scanner, cache);
    scanner.maintenance_policies = MaintenancePolicies {
        lifecycle: MaintenancePolicy::Active(DataUsageScanPlanDigest([98; 32])),
        ..Default::default()
    };
    scanner.start_linked_maintenance_revisit();

    let folder = CachedFolder {
        name: "bucket".to_owned(),
        parent: None,
        object_heal_prob_div: 1,
    };
    assert!(
        scanner
            .checkpoint_snapshot(&folder, &hash_path("bucket"), &DataUsageEntry::default())
            .is_none(),
        "the same saved receipt is not periodic progress on a newly started revisit"
    );
    assert_eq!(store.strict_load().await.validated_scan_frontier(), Some("bucket/z"));

    let mut root = DataUsageEntry::default();
    root.add_child(&hash_path("bucket/a"));
    scanner.new_cache.replace(
        "bucket/a",
        "bucket",
        DataUsageEntry {
            objects: 1,
            size: 1,
            ..Default::default()
        },
    );
    scanner.record_completed_child("bucket/a");
    let snapshot = scanner
        .checkpoint_snapshot(&folder, &hash_path("bucket"), &root)
        .expect("completed work can be persisted before reaching the old frontier");
    snapshot
        .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
        .await
        .expect("persist the new frontier");
    let saved = store.strict_load().await;
    assert_eq!(saved.validated_scan_frontier(), Some("bucket/a"));
    assert_eq!(saved.checked_flatten("bucket").expect("saved accounting").objects, 1);
    scanner.last_revisit_checkpoint = Some(Arc::new(snapshot));
    assert!(
        scanner.checkpoint_snapshot(&folder, &hash_path("bucket"), &root).is_none(),
        "the old baseline must not let a duplicate periodic position through"
    );
}

async fn nested_periodic_snapshot(
    corrupt_first: bool,
    root_scalars: (usize, usize),
) -> (DataUsageCache, crate::DataUsageScanIdentity, FolderScanner, TestGuard) {
    let (mut scanner, root) = build_test_scanner().await;
    let guard = TestGuard {
        temp_dir: Some(root.clone()),
    };
    for branch in ["a", "b"] {
        for object in 0..4 {
            write_checkpoint_object(&root, &format!("prefix/{branch}/{object:04}"), &[(None, 1)]).await;
        }
    }
    if corrupt_first {
        write_test_object_metadata_bytes(&root, "bucket", "prefix/a/0000", b"not-valid-filemeta").await;
    }
    let identity = crate::DataUsageScanIdentity {
        tier_registry_generation: crate::runtime_tier_registry_for_cycle(11, 7).await.generation,
        ..bound_checkpoint().1
    };
    let mut cache = DataUsageCache::default();
    cache.prepare_bucket_checkpoint("bucket", 11, 7, SOURCE, PLAN, identity);
    prepare_scanner(&mut scanner, cache);
    let (checkpoint_tx, mut checkpoint_rx) = mpsc::channel(1);
    scanner.checkpoint_tx = Some(checkpoint_tx);
    scanner.checkpoint_objects = SCANNER_CHECKPOINT_OBJECT_INTERVAL - 2;
    scanner.last_checkpoint_at = scanner
        .sleeper
        .runtime()
        .now_instant()
        .checked_sub(SCANNER_CHECKPOINT_MIN_INTERVAL)
        .expect("seed elapsed checkpoint interval");
    let paused = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let pause_path = if corrupt_first {
        "bucket/prefix/a/0003"
    } else {
        "bucket/prefix/a/0002"
    };
    scanner.update_current_path = Arc::new({
        let paused = paused.clone();
        let release = release.clone();
        move |path: &str| {
            let pause_here = path == pause_path;
            let paused = paused.clone();
            let release = release.clone();
            Box::pin(async move {
                if pause_here {
                    paused.notify_one();
                    release.notified().await;
                }
            })
        }
    });
    let parent = CancellationToken::new();
    scanner.budget = ScannerCycleBudget::new_with_progress_tracking(&parent, Default::default());
    let budget = scanner.budget.clone();
    let mut entry = DataUsageEntry {
        objects: root_scalars.0,
        size: root_scalars.1,
        ..Default::default()
    };
    let snapshot = {
        let scan = scanner.scan_folder(
            parent.clone(),
            CachedFolder {
                name: "bucket".to_string(),
                parent: None,
                object_heal_prob_div: 1,
            },
            &mut entry,
        );
        tokio::pin!(scan);
        let snapshot = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                snapshot = checkpoint_rx.recv() => snapshot.expect("real walk emits periodic snapshot"),
                result = &mut scan => panic!("walk finished before periodic snapshot: {result:?}"),
            }
        })
        .await
        .expect("bounded nested checkpoint emission");
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                () = paused.notified() => {},
                result = &mut scan => panic!("nested ancestors unwound before capture: {result:?}"),
            }
        })
        .await
        .expect("walk pauses before third healthy object");
        assert_eq!(budget.progress().0, 2, "capture must precede ancestor unwind and further object reads");
        assert!(!parent.is_cancelled(), "periodic capture must not use cancellation linking");
        Arc::unwrap_or_clone(snapshot)
    };
    assert!(!snapshot.info.snapshot_complete);
    assert!(
        snapshot.validated_raw_enumeration_cursor().is_some() || snapshot.validated_raw_enumeration_page_index().is_some(),
        "enumeration progress must coexist with completed subtree coverage"
    );
    let totals = snapshot
        .checked_flatten_complete_scope("bucket")
        .expect("periodic snapshot must connect every active ancestor to the bucket root");
    assert_eq!(
        totals.objects,
        2 + root_scalars.0,
        "snapshot must retain suspended ancestor and current frame object accounting"
    );
    assert_eq!(
        totals.size,
        2 + root_scalars.1,
        "suspended ancestor and current frame scalar bytes must survive snapshot construction"
    );
    let store = FixtureStore::new();
    let revisions = DataUsageCache::default()
        .load_with_revisions(store.clone(), CACHE_NAME)
        .await
        .expect("initial periodic fixture revisions");
    snapshot
        .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
        .await
        .expect("persist real mid-walk periodic snapshot");
    let mut loaded = DataUsageCache::default();
    loaded
        .load(store.clone(), CACHE_NAME)
        .await
        .expect("reload real periodic snapshot");
    assert_eq!(loaded.info.scan_coverage_receipt, snapshot.info.scan_coverage_receipt);
    assert_eq!(loaded.info.scan_raw_enumeration_cursor, snapshot.info.scan_raw_enumeration_cursor);
    assert_eq!(
        loaded
            .checked_flatten_complete_scope("bucket")
            .expect("reloaded complete scope")
            .objects,
        2 + root_scalars.0
    );
    assert_eq!(
        loaded.prepare_bucket_checkpoint("bucket", 11, 8, SOURCE, PLAN, identity),
        crate::DataUsageCachePrepareOutcome::Reused,
        "a higher leader must adopt the persisted periodic snapshot"
    );
    (loaded, identity, scanner, guard)
}

async fn finish_resumed_walk_scanner(
    cache: DataUsageCache,
    original: &FolderScanner,
) -> (FolderScanner, DataUsageEntry, TestGuard) {
    let (mut scanner, unused_root) = build_test_scanner().await;
    let guard = TestGuard {
        temp_dir: Some(unused_root),
    };
    scanner.root = original.root.clone();
    scanner.local_disk = original.local_disk.clone();
    prepare_scanner(&mut scanner, cache);
    scanner.failed_object_ttl_secs = original.failed_object_ttl_secs;
    scanner.failed_objects_max = original.failed_objects_max;
    let parent = CancellationToken::new();
    scanner.budget = ScannerCycleBudget::new_with_progress_tracking(&parent, Default::default());
    let mut entry = DataUsageEntry::default();
    scanner
        .scan_folder(
            parent,
            CachedFolder {
                name: "bucket".to_string(),
                parent: None,
                object_heal_prob_div: 1,
            },
            &mut entry,
        )
        .await
        .expect("finish resumed nested periodic walk");
    (scanner, entry, guard)
}

async fn finish_resumed_walk(cache: DataUsageCache, original: &FolderScanner) -> (DataUsageCache, u64, TestGuard) {
    let (scanner, _entry, guard) = finish_resumed_walk_scanner(cache, original).await;
    let visits = scanner.budget.progress().0;
    (scanner.new_cache, visits, guard)
}

#[tokio::test]
#[serial]
async fn periodic_mixed_tail_requires_terminal_persistence_before_fresh_certification() {
    let (directory, backend) = crate::scanner_io::tests::setup_local_scanner_store(1, 1).await;
    let store = backend.pools[0].disk_set[0].clone();
    let epoch = crate::ScannerConfigObjectDelete::scanner_data_usage_movement_generation(store.as_ref())
        .await
        .expect("physical cache owner epoch");
    let (mut periodic, identity, scanner, guard) = nested_periodic_snapshot(false, (0, 0)).await;
    assert!(periodic.has_scan_position(), "real periodic snapshot retains traversal position");
    // The physical cache owner admits only saves for the live generation of the bucket.
    backend
        .make_bucket("bucket", &MakeBucketOptions::default())
        .await
        .expect("bucket that owns the cache");
    let identity = crate::DataUsageScanIdentity {
        bucket_incarnation: store
            .bucket_incarnation_id_from_disk("bucket")
            .await
            .expect("live bucket generation"),
        ..identity
    };
    periodic.info.scan_identity = Some(identity);
    let initial = DataUsageCache::default()
        .load_with_revisions(store.clone(), CACHE_NAME)
        .await
        .expect("initial periodic fixture revisions");
    periodic
        .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &initial, epoch, CancellationToken::new())
        .await
        .expect("seed durable periodic snapshot");

    let mut delayed_writer = None;
    let mut snapshots = Vec::new();
    for round in 0..3 {
        let cycle = 12 + round;
        let leader_epoch = 9 + round;
        let plan = crate::scanner_io::checkpoint_fixture_bucket_digest(PLAN, Some(cycle));
        write_checkpoint_object(std::path::Path::new(&scanner.root), "prefix/b/0003", &[(None, 1)]).await;
        let mut cache = DataUsageCache::default();
        let revisions = cache
            .load_with_revisions(store.clone(), CACHE_NAME)
            .await
            .expect("reload last successful save");
        cache.prepare_bucket_checkpoint("bucket", cycle, leader_epoch, SOURCE, plan, identity);
        assert_eq!(
            cache.has_scan_position(),
            round < 2,
            "only a saved terminal clears the inherited position"
        );
        assert_eq!(
            cache
                .info
                .scan_progress
                .is_some_and(|progress| progress.started_plan != progress.requested_plan),
            round < 2,
            "a surviving periodic prefix must remain mixed under a changed plan"
        );
        cache.info.skip_healing = true;
        let parent = CancellationToken::new();
        let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, Default::default());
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
            .expect("finish the periodic tail or fresh verification sweep");
        let (terminal, complete) = match outcome {
            ScannerDiskScanOutcome::Partial(cache) => (cache, false),
            ScannerDiskScanOutcome::Complete(cache) => (cache, true),
            ScannerDiskScanOutcome::NamespaceNotFound(_) => panic!("fixture namespace exists"),
        };
        assert!(!budget.budget_elapsed());
        assert_eq!(complete, round == 2);
        assert!(!terminal.has_scan_position(), "completed traversal clears every position before saving");
        let totals = terminal.checked_flatten("bucket").expect("connected terminal root");
        assert_eq!(totals.objects, usize::try_from(OBJECTS).expect("fixture count"));
        assert_eq!(totals.size, usize::try_from(OBJECTS).expect("fixture bytes"));

        // Reject the first candidate before its terminal CAS can become durable.
        let expected = if round == 0 { &initial } else { &revisions };
        let saved = terminal
            .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, expected, epoch, CancellationToken::new())
            .await;
        let mut retained = DataUsageCache::default();
        let durable = retained
            .load_with_revisions(store.clone(), CACHE_NAME)
            .await
            .expect("reopen the committed cache");
        if round == 0 {
            assert!(matches!(saved, Err(crate::StorageError::PreconditionFailed)));
            assert!(terminal.completed_bucket_observation().is_some());
            assert_eq!(durable, revisions);
            assert!(
                retained.info.scan_bucket_observations.is_empty(),
                "a failed CAS cannot publish the terminal companion"
            );
            assert_eq!(retained.info.scan_coverage_receipt, periodic.info.scan_coverage_receipt);
            assert_eq!(retained.info.scan_checkpoint, periodic.info.scan_checkpoint);
            assert!(
                retained.has_scan_position(),
                "failed terminal save must leave periodic recovery state intact"
            );
            delayed_writer = Some((terminal, revisions));
        } else {
            saved.expect("persist terminal sweep");
            assert!(!retained.has_scan_position());
            assert_eq!(retained.info.snapshot_complete, round == 2);
            assert_eq!(retained.completed_bucket_observation().is_some(), round == 1);
            if round == 1 {
                let observation = retained.completed_bucket_observation().expect("successor's observation");
                assert_eq!(observation.completed_epoch, leader_epoch);
                assert!(retained.info.scan_progress.is_some(), "mixed EOF keeps fresh-sweep responsibility");
                let (old, old_revisions) = delayed_writer.take().expect("previous owner's uncommitted terminal");
                assert!(old.completed_bucket_observation().unwrap().completed_epoch < leader_epoch);
                let late = old
                    .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &old_revisions, epoch, CancellationToken::new())
                    .await;
                assert!(matches!(late, Err(crate::StorageError::PreconditionFailed)));
                let mut restarted = DataUsageCache::default();
                assert_eq!(restarted.load_with_revisions(store.clone(), CACHE_NAME).await.unwrap(), durable);
                assert_eq!(
                    serde_json::to_value(restarted.completed_bucket_observation().expect("recovered observation")).unwrap(),
                    serde_json::to_value(observation).unwrap()
                );
                assert_eq!(restarted.info.scan_progress, retained.info.scan_progress);
            }
        }
        snapshots.push(serde_json::json!({"leader_epoch": leader_epoch, "cursor": retained.has_scan_position(),
            "observation": retained.completed_bucket_observation().is_some(), "fresh_sweep_debt": retained.info.scan_progress.is_some(),
            "complete": retained.info.snapshot_complete}));
    }
    let walked_path = guard.temp_dir.as_ref().unwrap().clone();
    drop(scanner);
    drop(guard);
    drop(store);
    drop(backend);
    let path = directory.path().to_path_buf();
    directory.close().expect("remove checkpoint storage");
    assert!(!walked_path.exists() && !path.exists());
    println!(
        "usage_assertion: {}",
        serde_json::json!({"case_id":"USAGE-10","assertion_id":"USAGE-10-A01","status":"PASS","evidence":{"disk_reloads":snapshots}})
    );
    println!(
        "usage_assertion: {}",
        serde_json::json!({"case_id":"USAGE-10","assertion_id":"USAGE-10-A02","status":"PASS","evidence":{"delayed_writer_rejected":true,"successor_kept_mixed_observation":true,"fresh_objects":OBJECTS}})
    );
    println!("usage_cleanup: {}", serde_json::json!({"case_id":"USAGE-10","status":"PASS"}));
}

#[tokio::test]
#[serial]
async fn periodic_nested_snapshot_resumes_after_leader_handoff_with_exact_totals() {
    let (loaded, _, original, _guard) = nested_periodic_snapshot(false, (0, 0)).await;
    assert_eq!(loaded.validated_scan_frontier(), Some("bucket/prefix/a/0000"));
    let (finished, visits, _unused_guard) = finish_resumed_walk(loaded, &original).await;
    assert_eq!(visits, OBJECTS - 1, "the completed nested sibling must skip its metadata read");
    let totals = finished
        .checked_flatten_complete_scope("bucket")
        .expect("finished connected root");
    assert_eq!(u64::try_from(totals.objects).expect("object count"), OBJECTS);
    assert_eq!(u64::try_from(totals.size).expect("byte count"), OBJECTS);
    assert_eq!(totals.failed_objects, 0);
}

#[tokio::test]
#[serial]
async fn periodic_nested_snapshot_resumes_healthy_progress_after_a_failed_object() {
    let (loaded, _, original, _guard) = nested_periodic_snapshot(true, (0, 0)).await;
    assert_eq!(
        loaded.validated_scan_frontier(),
        Some("bucket/prefix/a/0001"),
        "object health debt must not freeze completed traversal coverage"
    );
    assert!(!loaded.info.failed_objects.is_empty(), "persisted failure debt must survive handoff");
    let (finished, visits, _unused_guard) = finish_resumed_walk(loaded, &original).await;
    assert_eq!(visits, OBJECTS - 2, "the healthy covered sibling must skip its metadata read");
    let totals = finished
        .checked_flatten_complete_scope("bucket")
        .expect("failed sweep still has connected accounting");
    assert_eq!(u64::try_from(totals.objects).expect("healthy count"), OBJECTS - 1);
    assert_eq!(u64::try_from(totals.size).expect("healthy bytes"), OBJECTS - 1);
    assert_eq!(totals.failed_objects, 1, "the retried failed subtree must retain its debt");
    assert!(!finished.info.failed_objects.is_empty(), "unrepaired metadata must remain pending");
}

#[tokio::test]
#[serial]
async fn periodic_nested_snapshot_preserves_suspended_ancestor_scalars_through_reload() {
    let (loaded, _, _, _guard) = nested_periodic_snapshot(false, (3, 21)).await;
    let root = loaded.root().expect("reloaded root accumulator");
    assert_eq!(root.objects, 3, "suspended root object accounting must not become an empty topology node");
    assert_eq!(root.size, 21, "suspended root bytes must remain independent of descendant totals");
    let totals = loaded
        .checked_flatten_complete_scope("bucket")
        .expect("reloaded ancestor accounting");
    assert_eq!(totals.objects, 5);
    assert_eq!(totals.size, 23);
    assert_eq!(loaded.validated_scan_frontier(), Some("bucket/prefix/a/0000"));
}

#[tokio::test]
#[serial]
async fn periodic_nested_snapshot_keeps_durable_frontier_across_early_repeated_handoffs() {
    let (cache, identity, original, _guard) = nested_periodic_snapshot(false, (0, 0)).await;
    let store = FixtureStore::new();
    let revisions = DataUsageCache::default()
        .load_with_revisions(store.clone(), CACHE_NAME)
        .await
        .expect("initial repeated-handoff revisions");
    cache
        .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
        .await
        .expect("save the inherited valid subtree frontier");
    let (mut scanner, unused_root) = build_test_scanner().await;
    let _unused_guard = TestGuard {
        temp_dir: Some(unused_root),
    };
    scanner.root = original.root.clone();
    scanner.local_disk = original.local_disk.clone();
    prepare_scanner(&mut scanner, cache);
    let (checkpoint_tx, mut checkpoint_rx) = mpsc::channel(1);
    scanner.checkpoint_tx = Some(checkpoint_tx);
    scanner.checkpoint_objects = SCANNER_CHECKPOINT_OBJECT_INTERVAL;
    scanner.last_checkpoint_at = scanner
        .sleeper
        .runtime()
        .now_instant()
        .checked_sub(SCANNER_CHECKPOINT_MIN_INTERVAL)
        .expect("early resumed emitter cadence");
    let folder = CachedFolder {
        name: "bucket".to_string(),
        parent: None,
        object_heal_prob_div: 1,
    };
    scanner.record_raw_enumeration_entry("bucket", "prefix");
    scanner.maybe_send_checkpoint(&folder, &hash_path("bucket"), &DataUsageEntry::default());
    assert!(
        matches!(checkpoint_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
        "an early raw-only snapshot must not overwrite inherited completed coverage"
    );
    assert_eq!(scanner.last_checkpoint_objects, SCANNER_CHECKPOINT_OBJECT_INTERVAL);
    let mut inherited = DataUsageCache::default();
    let revisions = inherited
        .load_with_revisions(store.clone(), CACHE_NAME)
        .await
        .expect("reload unchanged durable frontier after deferred early emission");
    assert_eq!(inherited.validated_scan_frontier(), Some("bucket/prefix/a/0000"));
    assert_eq!(
        inherited.prepare_bucket_checkpoint("bucket", 11, 9, SOURCE, PLAN, identity),
        crate::DataUsageCachePrepareOutcome::Reused
    );
    assert_eq!(inherited.validated_scan_frontier(), Some("bucket/prefix/a/0000"));
    prepare_scanner(&mut scanner, inherited);
    scanner.checkpoint_objects = SCANNER_CHECKPOINT_OBJECT_INTERVAL - 2;
    scanner.last_checkpoint_objects = 0;
    scanner.last_checkpoint_at = scanner
        .sleeper
        .runtime()
        .now_instant()
        .checked_sub(SCANNER_CHECKPOINT_MIN_INTERVAL)
        .expect("later useful resumed emitter cadence");
    let parent = CancellationToken::new();
    scanner.budget = ScannerCycleBudget::new_with_progress_tracking(&parent, Default::default());
    let mut entry = DataUsageEntry::default();
    let candidate = {
        let scan = scanner.scan_folder(parent, folder, &mut entry);
        tokio::pin!(scan);
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                checkpoint = checkpoint_rx.recv() => checkpoint.expect("resumed walk can later emit useful coverage"),
                result = &mut scan => {
                    result.expect("later resumed walk completes");
                    checkpoint_rx.try_recv().expect("completed walk emitted a useful periodic checkpoint")
                }
            }
        })
        .await
        .expect("bounded later useful emission")
    };
    assert_eq!(candidate.validated_scan_frontier(), Some("bucket/prefix/a/0001"));
    assert_eq!(
        candidate
            .checked_flatten_complete_scope("bucket")
            .expect("later snapshot connected accounting")
            .objects,
        3,
        "inherited completed object and both newly read objects must survive"
    );
    candidate
        .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
        .await
        .expect("persist later coverage without losing the inherited prefix");
    let mut latest = DataUsageCache::default();
    latest
        .load(store, CACHE_NAME)
        .await
        .expect("reload later periodic checkpoint");
    assert_eq!(
        latest.prepare_bucket_checkpoint("bucket", 11, 10, SOURCE, PLAN, identity),
        crate::DataUsageCachePrepareOutcome::Reused
    );
    assert_eq!(latest.validated_scan_frontier(), Some("bucket/prefix/a/0001"));
}

#[tokio::test]
#[serial]
async fn periodic_nested_snapshot_defers_unfinished_paths_at_or_before_completed_frontier() {
    let (mut scanner, root) = build_test_scanner().await;
    let _guard = TestGuard { temp_dir: Some(root) };
    let (_, identity) = bound_checkpoint();
    let mut cache = DataUsageCache::default();
    cache.prepare_bucket_checkpoint("bucket", 11, 7, SOURCE, PLAN, identity);
    cache.replace("bucket", "", DataUsageEntry::default());
    cache.replace(
        "bucket/z",
        "bucket",
        DataUsageEntry {
            objects: 3,
            size: 9,
            ..Default::default()
        },
    );
    cache
        .seal_scan_frontier(Some("bucket/z"))
        .expect("completed later sibling coverage");
    prepare_scanner(&mut scanner, cache.clone());
    scanner.new_cache = cache;
    let (checkpoint_tx, mut checkpoint_rx) = mpsc::channel(1);
    scanner.checkpoint_tx = Some(checkpoint_tx);
    let partial = DataUsageEntry {
        objects: 2,
        size: 5,
        ..Default::default()
    };
    for active in ["bucket/a", "bucket/z"] {
        scanner.record_raw_enumeration_entry(active, STORAGE_FORMAT_FILE);
        scanner.checkpoint_objects += SCANNER_CHECKPOINT_OBJECT_INTERVAL;
        scanner.last_checkpoint_at = scanner
            .sleeper
            .runtime()
            .now_instant()
            .checked_sub(SCANNER_CHECKPOINT_MIN_INTERVAL)
            .expect("unordered active path cadence");
        scanner.maybe_send_checkpoint(
            &CachedFolder {
                name: active.to_string(),
                parent: Some(hash_path("bucket")),
                object_heal_prob_div: 1,
            },
            &hash_path(active),
            &partial,
        );
        assert!(
            matches!(checkpoint_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
            "unfinished path {active} must not become certified completed coverage"
        );
        assert_eq!(
            scanner.last_checkpoint_objects, scanner.checkpoint_objects,
            "deferred paths still consume cadence"
        );
    }
    scanner.new_cache.replace("bucket/a", "bucket", partial);
    let root_entry = scanner.new_cache.root().expect("completed subtree owner");
    scanner.checkpoint_objects += SCANNER_CHECKPOINT_OBJECT_INTERVAL;
    scanner.last_checkpoint_at = scanner
        .sleeper
        .runtime()
        .now_instant()
        .checked_sub(SCANNER_CHECKPOINT_MIN_INTERVAL)
        .expect("completed owner cadence");
    scanner.maybe_send_checkpoint(
        &CachedFolder {
            name: "bucket".to_string(),
            parent: None,
            object_heal_prob_div: 1,
        },
        &hash_path("bucket"),
        &root_entry,
    );
    let checkpoint = checkpoint_rx.try_recv().expect("completed subtree owner may safely emit");
    assert_eq!(checkpoint.validated_scan_frontier(), Some("bucket/z"));
    let totals = checkpoint
        .checked_flatten_complete_scope("bucket")
        .expect("both completed sibling links remain reachable");
    assert_eq!(totals.objects, 5);
    assert_eq!(totals.size, 14);
    assert_eq!(checkpoint.cache.len(), 3);
}

#[tokio::test]
#[serial]
async fn periodic_nested_snapshot_checks_suspended_ancestors_before_certifying_frontier() {
    for (ancestor, frontier, may_emit) in [
        ("bucket/z", "bucket/z", false),
        ("bucket/a", "bucket/a-", false),
        ("bucket/a", "bucket/a/done", true),
    ] {
        let (mut scanner, root) = build_test_scanner().await;
        let _guard = TestGuard { temp_dir: Some(root) };
        let (_, identity) = bound_checkpoint();
        let mut cache = DataUsageCache::default();
        cache.prepare_bucket_checkpoint("bucket", 11, 7, SOURCE, PLAN, identity);
        cache.replace("bucket", "", DataUsageEntry::default());
        cache.replace(ancestor, "bucket", DataUsageEntry::default());
        let completed = format!("{ancestor}/done");
        cache.replace(
            &completed,
            ancestor,
            DataUsageEntry {
                objects: 3,
                size: 9,
                ..Default::default()
            },
        );
        let sibling_frontier = frontier != ancestor && frontier != completed;
        if sibling_frontier {
            cache.replace(
                frontier,
                "bucket",
                DataUsageEntry {
                    objects: 3,
                    size: 9,
                    ..Default::default()
                },
            );
        }
        cache.seal_scan_frontier(Some(frontier)).expect("initial completed coverage");
        prepare_scanner(&mut scanner, cache);
        scanner.new_cache.replace("bucket", "", DataUsageEntry::default());
        scanner
            .new_cache
            .copy_with_children(&scanner.old_cache, &hash_path(&completed), &Some(hash_path(ancestor)));
        if sibling_frontier {
            scanner
                .new_cache
                .copy_with_children(&scanner.old_cache, &hash_path(frontier), &Some(hash_path("bucket")));
        }
        let root_entry = scanner.new_cache.root().expect("suspended root owner");
        let mut ancestor_entry = scanner.new_cache.find(ancestor).expect("suspended subtree owner").clone();
        ancestor_entry.objects = 1;
        ancestor_entry.size = 2;
        scanner.checkpoint_ancestors = vec![
            ScannerCheckpointAncestor {
                hash: hash_path("bucket"),
                entry: root_entry,
            },
            ScannerCheckpointAncestor {
                hash: hash_path(ancestor),
                entry: ancestor_entry,
            },
        ];
        scanner.checkpoint_depth = 2;
        let current = format!("{ancestor}/next");
        assert!(
            current.as_str() > frontier,
            "the current-folder-only guard must not already reject this fixture"
        );
        scanner.record_raw_enumeration_entry(&current, STORAGE_FORMAT_FILE);
        let (checkpoint_tx, mut checkpoint_rx) = mpsc::channel(1);
        scanner.checkpoint_tx = Some(checkpoint_tx);
        scanner.checkpoint_objects = SCANNER_CHECKPOINT_OBJECT_INTERVAL;
        scanner.last_checkpoint_at = scanner
            .sleeper
            .runtime()
            .now_instant()
            .checked_sub(SCANNER_CHECKPOINT_MIN_INTERVAL)
            .expect("suspended ancestor emitter cadence");
        scanner.maybe_send_checkpoint(
            &CachedFolder {
                name: current.clone(),
                parent: Some(hash_path(ancestor)),
                object_heal_prob_div: 1,
            },
            &hash_path(&current),
            &DataUsageEntry {
                objects: 2,
                size: 5,
                ..Default::default()
            },
        );
        assert_eq!(scanner.last_checkpoint_objects, SCANNER_CHECKPOINT_OBJECT_INTERVAL);
        if may_emit {
            let snapshot = checkpoint_rx
                .try_recv()
                .expect("an ancestor containing the frontier may safely emit");
            assert_eq!(snapshot.validated_scan_frontier(), Some(frontier));
            let totals = snapshot
                .checked_flatten_complete_scope("bucket")
                .expect("all suspended and current accounting connected");
            assert_eq!(totals.objects, 6);
            assert_eq!(totals.size, 16);
            assert_eq!(snapshot.cache.len(), 4);
        } else {
            assert!(
                matches!(checkpoint_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
                "unfinished ancestor {ancestor} must not be certified through {frontier}"
            );
        }
    }
}

#[tokio::test]
#[serial]
async fn periodic_nested_snapshot_partial_preservation_invalidates_covered_child_but_keeps_inner_frontier() {
    for (child, frontier, frontier_inside_child, expected_objects) in [
        ("bucket/a", "bucket/z", false, 5),
        ("bucket/z", "bucket/z", false, 2),
        ("bucket/parent", "bucket/parent/done", true, 5),
    ] {
        let (mut scanner, root) = build_test_scanner().await;
        let _guard = TestGuard { temp_dir: Some(root) };
        let (_, identity) = bound_checkpoint();
        let mut cache = DataUsageCache::default();
        cache.prepare_bucket_checkpoint("bucket", 11, 7, SOURCE, PLAN, identity);
        cache.replace("bucket", "", DataUsageEntry::default());
        if frontier_inside_child {
            cache.replace(child, "bucket", DataUsageEntry::default());
        }
        cache.replace(
            frontier,
            if frontier_inside_child { child } else { "bucket" },
            DataUsageEntry {
                objects: 3,
                size: 9,
                ..Default::default()
            },
        );
        cache
            .seal_scan_frontier(Some(frontier))
            .expect("initial completed child coverage");
        prepare_scanner(&mut scanner, cache.clone());
        scanner.new_cache = cache;
        let mut parent_entry = scanner.new_cache.root().expect("partial child owner");
        let child_entry = DataUsageEntry {
            objects: 2,
            size: 5,
            ..Default::default()
        };
        scanner
            .preserve_partial_child_progress(&Some(hash_path("bucket")), &hash_path(child), &mut parent_entry, &child_entry)
            .await;
        let retained_frontier = scanner.coverage_frontier.clone();
        scanner.new_cache.replace_hashed(&hash_path("bucket"), &None, &parent_entry);
        scanner
            .new_cache
            .seal_scan_frontier(retained_frontier.as_deref())
            .expect("seal the final partial cache after child preservation");
        let totals = scanner
            .new_cache
            .checked_flatten_complete_scope("bucket")
            .expect("preserved partial child and completed siblings remain connected");
        assert_eq!(totals.objects, expected_objects, "partial child {child} must be counted once");
        assert_eq!(totals.size, if expected_objects == 2 { 5 } else { 14 });
        if frontier_inside_child {
            assert!(!scanner.coverage_gap);
            assert_eq!(scanner.new_cache.validated_scan_frontier(), Some(frontier));
        } else {
            assert!(
                scanner.coverage_gap,
                "unfinished covered child {child} must block further frontier advancement"
            );
            assert!(retained_frontier.is_none());
            assert!(scanner.new_cache.info.scan_coverage_receipt.is_none());
            assert!(scanner.new_cache.validated_scan_frontier().is_none());
        }
    }
}

async fn assert_nested_frame_restoration(max_objects: Option<u64>) {
    let (mut scanner, root) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(root.clone()),
    };
    for branch in ["a", "b"] {
        for object in 0..4 {
            write_checkpoint_object(&root, &format!("prefix/{branch}/{object:04}"), &[(None, 1)]).await;
        }
    }
    let (_, identity) = bound_checkpoint();
    let mut cache = DataUsageCache::default();
    cache.prepare_bucket_checkpoint("bucket", 11, 7, SOURCE, PLAN, identity);
    prepare_scanner(&mut scanner, cache);
    let (checkpoint_tx, _checkpoint_rx) = mpsc::channel(1);
    scanner.checkpoint_tx = Some(checkpoint_tx);
    let parent = CancellationToken::new();
    scanner.budget = ScannerCycleBudget::new_with_progress_tracking(
        &parent,
        ScannerCycleBudgetConfig {
            max_objects,
            ..Default::default()
        },
    );
    let mut entry = DataUsageEntry {
        objects: usize::from(max_objects.is_some()) * 3,
        size: usize::from(max_objects.is_some()) * 21,
        ..Default::default()
    };
    let result = scanner
        .scan_folder(
            scanner.budget.token(),
            CachedFolder {
                name: "bucket".to_string(),
                parent: None,
                object_heal_prob_div: 1,
            },
            &mut entry,
        )
        .await;
    match max_objects {
        Some(_) => {
            assert!(result.is_err(), "object budget must interrupt the actual nested walk");
            assert_eq!(scanner.budget.reason(), Some(crate::scanner_budget::ScannerCycleBudgetReason::Objects));
            assert!(
                scanner.budget.token().is_cancelled(),
                "partial preservation must follow actual cancellation"
            );
            assert_eq!(
                entry.objects, 3,
                "suspended root object accounting must be restored before returning the error"
            );
            assert_eq!(
                entry.size, 21,
                "suspended root byte accounting must be restored before cancellation linking"
            );
        }
        None => result.expect("complete real nested walk with periodic sender enabled"),
    }
    let totals = scanner
        .new_cache
        .checked_flatten_complete_scope("bucket")
        .expect("complete nested accounting");
    let expected = max_objects.unwrap_or(OBJECTS);
    assert_eq!(u64::try_from(totals.objects).expect("object count"), expected);
    assert_eq!(u64::try_from(totals.size).expect("byte count"), expected);
    assert_eq!(scanner.checkpoint_depth, 0, "every completed child must restore its parent frame");
    assert_eq!(
        scanner.checkpoint_ancestors.len(),
        3,
        "sibling count must not increase depth-bounded spare storage"
    );
    for spare in &scanner.checkpoint_ancestors {
        assert!(spare.hash.0.is_empty(), "reusable frame must release its suspended path");
        assert!(
            !data_usage_root_has_progress(&spare.entry),
            "completed frame must not retain ancestor accounting"
        );
        assert!(!spare.entry.compacted);
        assert!(spare.entry.obj_sizes.is_empty());
        assert!(spare.entry.obj_versions.is_empty());
        assert!(spare.entry.tier_accounting_proof.is_none());
    }
}

#[tokio::test]
#[serial]
async fn periodic_nested_snapshot_reuses_empty_ancestor_frames_after_complete_walk() {
    assert_nested_frame_restoration(None).await;
}

#[tokio::test]
#[serial]
async fn periodic_nested_snapshot_restores_ancestor_frames_before_cancellation_linking() {
    assert_nested_frame_restoration(Some(2)).await;
}

#[tokio::test]
#[serial]
async fn periodic_nested_snapshot_adoption_records_checkpoint_used_on_real_scan_startup() {
    let (scanner, root) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(root.clone()),
    };
    tokio::fs::create_dir_all(root.join("bucket/static"))
        .await
        .expect("create the real cached subtree directory");
    let (mut cache, _) = bound_checkpoint();
    cache.info.scan_directory_source = Some(
        directory_cursor::physical_source(&scanner.local_disk, &cache.info)
            .await
            .expect("fixture disk source"),
    );
    cache.info.skip_healing = true;
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &parent,
        ScannerCycleBudgetConfig {
            max_directories: Some(1),
            ..Default::default()
        },
    );
    let before = global_metrics().report().await.scan_checkpoint_used;
    let completed = scan_data_folder(
        budget.token(),
        budget.clone(),
        vec![scanner.local_disk.clone()],
        scanner.local_disk,
        cache,
        None,
        HealScanMode::Normal,
        DynamicSleeper::new(rustfs_config::ScannerSpeed::Fastest),
    )
    .await
    .expect("validated frontier must skip the child within a root-only directory budget");
    let after = global_metrics().report().await.scan_checkpoint_used;
    assert_eq!(after, before + 1, "adopting a verified forward-sweep frontier must be observable");
    assert!(completed.info.snapshot_complete);
    assert_eq!(
        completed
            .checked_flatten_complete_scope("bucket")
            .expect("completed adopted scope")
            .objects,
        3
    );
    assert_eq!(budget.progress().1, 1, "adoption must avoid entering the completed subtree");
    assert_eq!(budget.reason(), None);
}

#[tokio::test]
#[serial]
async fn periodic_compacted_checkpoint_survives_a_crash_inside_the_first_quantum() {
    use super::super::{enumeration_restart::seed_flat_bucket, fair_prefix_quantum::run_until_finished};
    let (mut scanner, root) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(root.clone()),
    };
    // seed_flat_bucket creates its directory; retain the allocated native
    // disk and initialize this already-created bucket in the same shape.
    let template = tempfile::tempdir().expect("fixture directory");
    let cache = seed_flat_bucket(&template.path().join("initial"), 0).await;
    for index in 0..40 {
        write_checkpoint_object(&root, &format!("object-{index:04}"), &[(Some(Uuid::from_u128(index + 1)), 3)]).await;
    }
    prepare_scanner(&mut scanner, cache);
    let (tx, mut rx) = mpsc::channel(1);
    scanner.checkpoint_tx = Some(tx);
    scanner.checkpoint_objects = SCANNER_CHECKPOINT_OBJECT_INTERVAL - 1;
    scanner.last_checkpoint_at = scanner
        .sleeper
        .runtime()
        .now_instant()
        .checked_sub(SCANNER_CHECKPOINT_MIN_INTERVAL)
        .expect("checkpoint interval");
    let ctx = CancellationToken::new();
    scanner.budget = ScannerCycleBudget::new_with_progress_tracking(&ctx, Default::default());
    let mut entry = DataUsageEntry::default();
    super::super::super::TEST_FORCE_COMPACTION_WIDTH
        .scope(16, async {
            let checkpoint = {
                let scan = scanner.scan_folder(
                    ctx.clone(),
                    CachedFolder {
                        name: "bucket".to_owned(),
                        parent: None,
                        object_heal_prob_div: 1,
                    },
                    &mut entry,
                );
                tokio::pin!(scan);
                tokio::select! {
                    checkpoint=rx.recv()=>checkpoint.expect("compacted owner emitted a periodic checkpoint"),
                    result=&mut scan=>panic!("scan returned before it checkpointed a completed compacted child: {result:?}"),
                }
            };
            assert!(!ctx.is_cancelled());
            assert!(!checkpoint.info.snapshot_complete);
            assert!(
                checkpoint
                    .info
                    .scan_directory_work
                    .iter()
                    .any(|receipt| receipt.progress(&checkpoint.info).is_some())
            );
            let total = checkpoint.checked_flatten("bucket").expect("connected partial root");
            assert!((1..40).contains(&total.objects));
            assert_eq!(total.size, total.objects * 3);
            let bytes = checkpoint.marshal_msg().expect("persist running checkpoint");
            drop(scanner);
            let durable = DataUsageCache::unmarshal(&bytes).expect("reload checkpoint after crash");
            let resumed = run_until_finished(
                &root,
                durable,
                ScannerCycleBudgetConfig {
                    max_objects: Some(6),
                    ..Default::default()
                },
                12,
            )
            .await;
            let complete = resumed.checked_flatten("bucket").expect("restarted compacted root");
            assert_eq!((complete.objects, complete.size, complete.versions), (40, 120, 40));
        })
        .await;
}

#[tokio::test]
#[serial]
async fn periodic_nested_snapshot_does_not_publish_shared_compacted_accumulator_under_child_path() {
    let (mut scanner, root) = build_test_scanner().await;
    let _guard = TestGuard {
        temp_dir: Some(root.clone()),
    };
    for object in 0..4 {
        write_checkpoint_object(&root, &format!("prefix/nested/{object:04}"), &[(None, 1)]).await;
    }
    let (_, identity) = bound_checkpoint();
    let mut cache = DataUsageCache::default();
    cache.prepare_bucket_checkpoint("bucket", 11, 7, SOURCE, PLAN, identity);
    prepare_scanner(&mut scanner, cache);
    let (checkpoint_tx, mut checkpoint_rx) = mpsc::channel(1);
    scanner.checkpoint_tx = Some(checkpoint_tx);
    scanner.checkpoint_objects = SCANNER_CHECKPOINT_OBJECT_INTERVAL - 2;
    scanner.last_checkpoint_at = scanner
        .sleeper
        .runtime()
        .now_instant()
        .checked_sub(SCANNER_CHECKPOINT_MIN_INTERVAL)
        .expect("seed compacted checkpoint interval");
    let mut entry = DataUsageEntry {
        compacted: true,
        ..Default::default()
    };
    scanner
        .scan_folder(
            CancellationToken::new(),
            CachedFolder {
                name: "bucket".to_string(),
                parent: None,
                object_heal_prob_div: 1,
            },
            &mut entry,
        )
        .await
        .expect("walk with shared compacted owner accumulator");
    assert_eq!(entry.objects, 4);
    assert_eq!(entry.size, 4);
    assert!(
        entry.children.is_empty(),
        "compacted totals must not acquire independently accounted child links"
    );
    assert!(
        matches!(checkpoint_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
        "a shared compacted parent accumulator must not be snapshotted as the current child"
    );
}

#[tokio::test]
#[serial]
async fn periodic_failed_object_debt_survives_diagnostic_eviction_and_clears_after_repair() {
    let (mut loaded, _, mut original, _guard) = nested_periodic_snapshot(true, (0, 0)).await;
    loaded.info.failed_objects.clear();
    original.failed_object_ttl_secs = 0;
    let (failed, visits, _unused_guard) = finish_resumed_walk(loaded.clone(), &original).await;
    let totals = failed
        .checked_flatten_complete_scope("bucket")
        .expect("failed resumed accounting");
    assert_eq!(visits, OBJECTS - 2);
    assert_eq!(totals.objects, usize::try_from(OBJECTS - 1).expect("healthy objects"));
    assert_eq!(totals.failed_objects, 1, "uncapped entry debt must survive without diagnostic entries");
    assert!(failed.info.failed_objects.is_empty(), "TTL zero must not be needed for correctness");

    write_checkpoint_object(std::path::Path::new(&original.root), "prefix/a/0000", &[(None, 1)]).await;
    let (repaired, visits, _repair_guard) = finish_resumed_walk(loaded, &original).await;
    let totals = repaired
        .checked_flatten_complete_scope("bucket")
        .expect("repaired resumed accounting");
    assert_eq!(
        visits,
        OBJECTS - 1,
        "repair must reread the failed object and retain the covered healthy sibling"
    );
    assert_eq!(totals.objects, usize::try_from(OBJECTS).expect("all objects"));
    assert_eq!(totals.size, usize::try_from(OBJECTS).expect("all bytes"));
    assert_eq!(totals.failed_objects, 0);
}

#[tokio::test]
#[serial]
async fn periodic_failed_subtree_resumes_healthy_descendants_and_compacted_debt() {
    let (loaded, identity, original, _guard) = nested_periodic_snapshot(true, (0, 0)).await;
    let (mut complete_walk, _, _unused_guard) = finish_resumed_walk(loaded, &original).await;
    complete_walk.info.failed_objects.clear();
    complete_walk
        .seal_scan_frontier(Some("bucket/prefix/a"))
        .expect("seal completed unhealthy parent");
    for compacted in [false, true] {
        let mut cache = complete_walk.clone();
        if compacted {
            cache.reduce_children_of(&hash_path("bucket/prefix/a"), 1, true);
            assert!(cache.find("bucket/prefix/a").expect("compacted parent").compacted);
            cache
                .seal_scan_frontier(Some("bucket/prefix/a"))
                .expect("reseal compacted accounting");
        }
        let store = FixtureStore::new();
        let revisions = DataUsageCache::default()
            .load_with_revisions(store.clone(), CACHE_NAME)
            .await
            .expect("fresh revisions");
        cache
            .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
            .await
            .expect("persist failure-bearing coverage");
        let mut adopted = DataUsageCache::default();
        adopted
            .load(store, CACHE_NAME)
            .await
            .expect("reload failure-bearing coverage");
        assert_eq!(
            adopted.prepare_bucket_checkpoint("bucket", 11, 9, SOURCE, PLAN, identity),
            crate::DataUsageCachePrepareOutcome::Reused
        );
        let (finished, visits, _resumed_guard) = finish_resumed_walk(adopted, &original).await;
        assert_eq!(
            visits,
            if compacted { OBJECTS - 1 } else { 4 },
            "only healthy independently cached covered subtrees may skip reads"
        );
        let totals = finished
            .checked_flatten_complete_scope("bucket")
            .expect("resumed failed parent accounting");
        assert_eq!(totals.objects, usize::try_from(OBJECTS - 1).expect("healthy objects"));
        assert_eq!(totals.size, usize::try_from(OBJECTS - 1).expect("healthy bytes"));
        assert_eq!(totals.failed_objects, 1);
    }
}

const DEBT_FRONTIER: &str = "bucket/prefix/a中";
const DEBT_COMPLETED_FRONTIER: &str = "bucket/prefix";

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointDebtRequest {
    workspace: PathBuf,
    round: u32,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointDebtState {
    writer_pid: u32,
    root_id: Uuid,
    disk_root: PathBuf,
    cache_root: PathBuf,
    identity: crate::DataUsageScanIdentity,
}

fn checkpoint_debt_observation(
    cache: &DataUsageCache,
    identity: crate::DataUsageScanIdentity,
    frontier: &str,
    failed_objects: usize,
) -> serde_json::Value {
    assert_eq!(cache.validated_scan_frontier(), Some(frontier));
    assert_eq!(cache.info.scan_identity, Some(identity));
    assert_eq!(cache.info.source, Some(SOURCE));
    assert!(cache.info.failed_objects.is_empty(), "entry debt must not depend on diagnostic records");
    assert!(!cache.info.snapshot_complete, "this fixture does not certify a complete sweep");
    let totals = cache
        .checked_flatten_complete_scope("bucket")
        .expect("connected checkpoint accounting");
    let healthy = usize::try_from(OBJECTS).expect("healthy originals plus Unicode sibling") + usize::from(failed_objects == 0);
    assert_eq!((totals.objects, totals.size, totals.failed_objects), (healthy, healthy, failed_objects));
    serde_json::json!({
        "frontier": cache.validated_scan_frontier(),
        "receipt": cache.info.scan_coverage_receipt,
        "leader_epoch": cache.info.leader_epoch,
        "objects": totals.objects, "bytes": totals.size, "failed_objects": totals.failed_objects,
        "diagnostics": cache.info.failed_objects.len(), "snapshot_complete": cache.info.snapshot_complete,
    })
}

/// The existing restart driver runs this exact test in four sequential processes:
/// writer, two leader handoffs, and a final handoff that repairs the original file.
async fn checkpoint_debt_restart_round(request: &CheckpointDebtRequest) -> serde_json::Value {
    assert!(request.round < 4);
    let workspace = tokio::fs::canonicalize(&request.workspace)
        .await
        .expect("existing restart workspace");
    assert_eq!(workspace, request.workspace);
    assert_eq!(
        tokio::fs::canonicalize(std::env::temp_dir())
            .await
            .expect("worker temporary root"),
        workspace,
        "the driver must own every fixture directory"
    );
    let state_path = workspace.join("checkpoint-state.json");
    let (state, mut original, mut root_guard, prepared, mut visits) = if request.round == 0 {
        assert!(!state_path.exists(), "the writer requires a fresh workspace");
        let (mut loaded, identity, mut original, guard) = nested_periodic_snapshot(true, (0, 0)).await;
        loaded.info.failed_objects.clear();
        original.failed_object_ttl_secs = 0;
        original.failed_objects_max = 0;
        write_checkpoint_object(Path::new(&original.root), "prefix/a中", &[(None, 1)]).await;
        let (mut cache, visits, _walk_guard) = finish_resumed_walk(loaded, &original).await;
        assert_eq!(visits, 7, "the writer must finish the original partial walk and Unicode sibling");
        cache
            .seal_scan_frontier(Some(DEBT_FRONTIER))
            .expect("seal completed Unicode sibling");
        let state = CheckpointDebtState {
            writer_pid: std::process::id(),
            root_id: Uuid::new_v4(),
            disk_root: tokio::fs::canonicalize(&original.root).await.expect("original disk root"),
            cache_root: workspace.join("cache"),
            identity,
        };
        assert!(state.disk_root.starts_with(&workspace) && state.disk_root != workspace);
        tokio::fs::write(state.disk_root.join("checkpoint-root-id"), state.root_id.to_string())
            .await
            .expect("persist original fixture identity");
        (state, original, guard, Some(cache), visits)
    } else {
        let state: CheckpointDebtState =
            serde_json::from_slice(&read_bounded(&state_path).await).expect("original fixture state");
        assert_ne!(state.writer_pid, std::process::id(), "handoff must run after the writer process exits");
        let (mut original, unused_root) = build_test_scanner().await;
        let guard = TestGuard {
            temp_dir: Some(unused_root),
        };
        assert_eq!(
            tokio::fs::canonicalize(&state.disk_root).await.expect("reopen original disk"),
            state.disk_root
        );
        let endpoint = Endpoint::try_from(state.disk_root.to_string_lossy().as_ref()).expect("original fixture endpoint");
        original.root = state.disk_root.to_string_lossy().to_string();
        original.local_disk = new_disk(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("reopen original disk in a fresh process");
        (state, original, guard, None, 0)
    };
    original.failed_object_ttl_secs = 0;
    original.failed_objects_max = 0;
    assert!(!state.root_id.is_nil());
    assert!(state.disk_root.starts_with(&workspace) && state.disk_root != workspace);
    assert_eq!(state.cache_root, workspace.join("cache"));
    assert_eq!(
        tokio::fs::canonicalize(&state.cache_root).await.expect("original cache root"),
        state.cache_root
    );
    assert_eq!(
        read_bounded(&state.disk_root.join("checkpoint-root-id")).await,
        state.root_id.to_string().as_bytes(),
        "each process must reopen the original fixture"
    );
    let store = FixtureStore::reopen(state.cache_root.clone());
    let main_path = store.path(CACHE_NAME);
    if request.round == 0 {
        assert!(!main_path.exists(), "writer must not overwrite a previous checkpoint");
    }
    let mut cache = DataUsageCache::default();
    let revisions = cache
        .load_with_revisions(store.clone(), CACHE_NAME)
        .await
        .expect("reload actual checkpoint revisions");
    let mut before = serde_json::Value::Null;
    if let Some(prepared) = prepared {
        cache = prepared;
    } else {
        let frontier = if request.round == 1 {
            DEBT_FRONTIER
        } else {
            DEBT_COMPLETED_FRONTIER
        };
        before = checkpoint_debt_observation(&cache, state.identity, frontier, 1);
        before["cache_sha256"] = serde_json::json!(Sha256::digest(read_bounded(&main_path).await).to_vec());
        let previous: serde_json::Value =
            serde_json::from_slice(&read_bounded(&workspace.join(format!("round-{}.json", request.round - 1))).await)
                .expect("previous successful process report");
        assert_eq!(previous["round"], request.round - 1);
        assert_eq!(previous["root_id"], serde_json::json!(state.root_id));
        assert_eq!(
            previous["after"], before,
            "serialized frontier, receipt, and entry debt must survive process exit"
        );
        assert_eq!(cache.info.leader_epoch, 7 + u64::from(request.round));
        let receipt = cache.info.scan_coverage_receipt.clone();
        assert_eq!(
            cache.prepare_bucket_checkpoint("bucket", 11, 8 + u64::from(request.round), SOURCE, PLAN, state.identity),
            crate::DataUsageCachePrepareOutcome::Reused,
        );
        assert_eq!(
            cache.info.scan_coverage_receipt, receipt,
            "leader adoption must retain the original receipt"
        );
        assert_eq!(cache.validated_scan_frontier(), Some(frontier));
    }
    let bad_metadata_path = state.disk_root.join("bucket/prefix/a/0000/xl.meta");
    let metadata_before = read_bounded(&bad_metadata_path).await;
    assert_eq!(
        metadata_before, b"not-valid-filemeta",
        "failure debt must refer to the original unrepaired file"
    );
    if request.round == 3 {
        write_checkpoint_object(&state.disk_root, "prefix/a/0000", &[(None, 1)]).await;
    }
    if request.round > 0 {
        let receipt = cache.info.scan_coverage_receipt.clone();
        let (scanner, root, _walk_guard) = finish_resumed_walk_scanner(cache, &original).await;
        visits = scanner.budget.progress().0;
        assert_eq!(
            visits,
            match request.round {
                1 => 4,
                2 => 0,
                3 => 1,
                _ => unreachable!("bounded resumed round"),
            },
            "covered healthy descendants must skip reads"
        );
        assert!(!scanner.coverage_gap, "only proven completed coverage may be checkpointed");
        assert_eq!(scanner.checkpoint_depth, 0, "the completed root has no suspended ancestors");
        assert_eq!(scanner.coverage_frontier.as_deref(), Some(DEBT_COMPLETED_FRONTIER));
        let totals = scanner
            .new_cache
            .checked_flatten_complete_scope("bucket")
            .expect("resumed accounting before checkpoint sealing");
        let healthy = usize::try_from(OBJECTS).expect("healthy originals plus Unicode sibling") + usize::from(request.round == 3);
        assert_eq!(
            (totals.objects, totals.size, totals.failed_objects),
            (healthy, healthy, usize::from(request.round != 3))
        );
        // A low-level walk advances resume hints without sealing its mutable
        // cache. Persist the same snapshot primitive used by periodic emission.
        cache = scanner
            .checkpoint_snapshot(
                &CachedFolder {
                    name: "bucket".to_string(),
                    parent: None,
                    object_heal_prob_div: 1,
                },
                &hash_path("bucket"),
                &root,
            )
            .expect("seal the real completed root checkpoint");
        if request.round == 2 {
            assert_eq!(
                cache.info.scan_coverage_receipt, receipt,
                "an unchanged completed range must retain the same receipt"
            );
        } else {
            assert_ne!(
                cache.info.scan_coverage_receipt, receipt,
                "new completed coverage or repaired entry accounting must change the receipt"
            );
        }
    }
    let failed_objects = usize::from(request.round != 3);
    let frontier = if request.round == 0 {
        DEBT_FRONTIER
    } else {
        DEBT_COMPLETED_FRONTIER
    };
    let expected = checkpoint_debt_observation(&cache, state.identity, frontier, failed_objects);
    assert_eq!(cache.info.leader_epoch, 8 + u64::from(request.round));
    cache
        .save_with_revisions_for_epoch(store.clone(), CACHE_NAME, &revisions, 0, CancellationToken::new())
        .await
        .expect("persist combined healthy coverage and failure debt with CAS");
    let saved = store.strict_load().await;
    let mut after = checkpoint_debt_observation(&saved, state.identity, frontier, failed_objects);
    assert_eq!(after, expected, "the saved codec must retain the complete checkpoint observation");
    after["cache_sha256"] = serde_json::json!(Sha256::digest(read_bounded(&main_path).await).to_vec());
    let metadata_after = read_bounded(&bad_metadata_path).await;
    if request.round == 3 {
        assert_ne!(metadata_after, metadata_before, "repair must replace the actual bad metadata");
    } else {
        assert_eq!(metadata_after, metadata_before, "handoffs must leave the failed source unrepaired");
    }
    if request.round == 0 {
        tokio::fs::write(&state_path, serde_json::to_vec(&state).expect("fixture state JSON"))
            .await
            .expect("persist original disk/cache identity");
        root_guard.temp_dir = None; // The driver-owned workspace outlives this writer process.
    }
    serde_json::json!({
        "schema": 1, "mode": "checkpoint_debt", "pid": std::process::id(), "round": request.round,
        "writer_pid": state.writer_pid, "root_id": state.root_id,
        "disk_root": state.disk_root, "cache_root": state.cache_root, "identity": state.identity,
        "source": SOURCE, "before": before, "after": after, "objects_processed": visits,
        "diagnostic_ttl_secs": original.failed_object_ttl_secs,
        "metadata_repaired": request.round == 3,
        "metadata_sha256_before": Sha256::digest(metadata_before).to_vec(),
        "metadata_sha256_after": Sha256::digest(metadata_after).to_vec(),
    })
}

#[tokio::test]
#[serial]
async fn periodic_resume_uses_traversal_order_for_punctuation_siblings() {
    if let Some(path) = std::env::var_os(REQUEST_ENV) {
        let request: CheckpointDebtRequest =
            serde_json::from_slice(&read_bounded(Path::new(&path)).await).expect("bounded checkpoint-debt restart request");
        let report = checkpoint_debt_restart_round(&request).await;
        tokio::fs::write(
            request.workspace.join(format!("round-{}.json", request.round)),
            serde_json::to_vec(&report).expect("checkpoint-debt report JSON"),
        )
        .await
        .expect("write checkpoint-debt restart report");
        return;
    }
    for sibling in ["prefix/a-", "prefix/a中"] {
        let (loaded, _, original, _guard) = nested_periodic_snapshot(true, (0, 0)).await;
        write_checkpoint_object(std::path::Path::new(&original.root), sibling, &[(None, 1)]).await;
        let (mut cache, _, _walk_guard) = finish_resumed_walk(loaded, &original).await;
        cache.info.failed_objects.clear();
        let frontier = format!("bucket/{sibling}");
        cache
            .seal_scan_frontier(Some(&frontier))
            .expect("seal completed punctuation or Unicode sibling");
        assert_eq!(cache.validated_scan_frontier(), Some(frontier.as_str()));
        let (finished, visits, _resumed_guard) = finish_resumed_walk(cache, &original).await;
        assert_eq!(visits, 4, "healthy children of the earlier failed sibling must remain covered");
        let totals = finished
            .checked_flatten_complete_scope("bucket")
            .expect("punctuation or Unicode sibling accounting");
        assert_eq!(totals.objects, usize::try_from(OBJECTS).expect("healthy originals plus sibling"));
        assert_eq!(totals.size, totals.objects);
        assert_eq!(totals.failed_objects, 1);
    }
}

#[tokio::test]
#[serial]
async fn periodic_failed_nested_entries_cannot_certify_a_bucket_with_diagnostics_disabled() {
    let logs = CapturedLogs::default();
    logs.capture(tracing::Level::DEBUG, periodic_failed_entries_with_captured_logs(&logs))
        .await;
}

async fn periodic_failed_entries_with_captured_logs(logs: &CapturedLogs) {
    let (loaded, _, original, _guard) = nested_periodic_snapshot(true, (0, 0)).await;
    let result = temp_env::async_with_vars([(ENV_FAILED_OBJECT_TTL_SECS, Some("0"))], async {
        let mut cache = loaded;
        cache.info.failed_objects.clear();
        cache.info.skip_healing = true;
        let parent = CancellationToken::new();
        let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, Default::default());
        scan_data_folder(
            parent,
            budget,
            vec![original.local_disk.clone()],
            original.local_disk.clone(),
            cache,
            None,
            HealScanMode::Normal,
            DynamicSleeper::new(rustfs_config::ScannerSpeed::Fastest),
        )
        .await
    })
    .await;
    let Err(ScannerError::PartialCache(cache)) = result else {
        panic!("nested unresolved object must keep the bucket partial");
    };
    assert!(!cache.info.snapshot_complete);
    assert!(cache.info.failed_objects.is_empty());
    assert_eq!(
        cache
            .checked_flatten_complete_scope("bucket")
            .expect("partial accounting")
            .failed_objects,
        1
    );
    let events = logs
        .contents()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("scanner JSON event"))
        .filter(|event| event["fields"]["state"] == "bucket_sweep_incomplete")
        .collect::<Vec<_>>();
    assert_eq!(events.len(), 1, "the completed sweep must identify its uncapped failure debt");
    let fields = &events[0]["fields"];
    assert_eq!(fields["coverage_gap"], false);
    assert_eq!(fields["root_failed_objects"], 0);
    assert_eq!(fields["failed_objects"], 0);
    assert_eq!(fields["size_reconciliation_entries"], 0);
    assert_eq!(fields["mixed_coverage"], false);
    assert_eq!(
        fields["unresolved_objects"], true,
        "child-entry failure debt remains a certification blocker"
    );
}

#[tokio::test]
#[serial]
async fn periodic_resume_debt_index_and_frontier_keep_subtree_boundaries() {
    let (mut scanner, root) = build_test_scanner().await;
    let _guard = TestGuard { temp_dir: Some(root) };
    scanner.resume_failed_paths = vec!["bucket/a-".into(), "bucket/a/z".into(), "bucket/b".into()];
    assert!(
        scanner.resume_subtree_has_failures("bucket/a"),
        "punctuation sibling must not hide a failing descendant"
    );
    assert!(scanner.resume_subtree_has_failures("bucket/b"));
    assert!(!scanner.resume_subtree_has_failures("bucket/ab"));
    assert!(!scanner.resume_subtree_has_failures("bucket/a/healthy"));
    let (cache, _) = bound_checkpoint();
    prepare_scanner(&mut scanner, cache);
    scanner.coverage_frontier = Some("bucket/prefix/a".into());
    scanner.record_completed_child("bucket/prefix/a/0000");
    assert_eq!(
        scanner.coverage_frontier.as_deref(),
        Some("bucket/prefix/a"),
        "debt retry must not narrow inherited coverage"
    );
    scanner.record_completed_child("bucket/prefix");
    assert_eq!(
        scanner.coverage_frontier.as_deref(),
        Some("bucket/prefix"),
        "completed ancestor widens coverage"
    );
    scanner.coverage_frontier = Some("bucket/a-".into());
    assert!(scan_frontier_covers_path("bucket/a/healthy", "bucket/a-"));
    scanner.record_completed_child("bucket/a/healthy");
    assert_eq!(
        scanner.coverage_frontier.as_deref(),
        Some("bucket/a-"),
        "component order must preserve a later sibling's frontier"
    );
    scanner.coverage_gap = true;
    scanner.record_completed_child("bucket/z");
    assert_eq!(
        scanner.coverage_frontier.as_deref(),
        Some("bucket/a-"),
        "structural gaps must still freeze coverage"
    );
}
