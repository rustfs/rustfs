// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::enumeration_restart::{install_raw_entry_observer, observed_raw_entries, seed_flat_bucket};
use super::*;
use crate::scanner_budget::ScannerCycleBudgetConfig;
use std::cell::Cell;
use std::path::PathBuf;

#[cfg(feature = "e2e-test-hooks")]
mod large_directory;

const PHYSICAL_READ_COST: Duration = Duration::from_secs(60);

tokio::task_local! {
    static SLOW_DIRECTORY: (PathBuf, Cell<usize>);
    static BEFORE_VERIFY_CURRENT_HOOK: std::cell::RefCell<Option<(String, Box<dyn FnOnce() + Send>)>>;
    static FORCED_UNFINISHED_FOLDER: std::cell::RefCell<Option<String>>;
}

pub(in crate::scanner_folder) fn run_before_verify_current_hook(folder_name: &str) {
    let _ = BEFORE_VERIFY_CURRENT_HOOK.try_with(|slot| {
        let should_fire = slot.borrow().as_ref().is_some_and(|(target, _)| target == folder_name);
        if should_fire && let Some((_, hook)) = slot.borrow_mut().take() {
            hook();
        }
    });
}

pub(in crate::scanner_folder) fn take_forced_unfinished_listing(folder_name: &str) -> bool {
    FORCED_UNFINISHED_FOLDER
        .try_with(|slot| {
            let matches = slot.borrow().as_deref() == Some(folder_name);
            if matches {
                *slot.borrow_mut() = None;
            }
            matches
        })
        .unwrap_or(false)
}

pub(in crate::scanner_folder) fn is_slow_directory(path: &str) -> bool {
    SLOW_DIRECTORY.try_with(|(directory, _)| directory.as_path() == std::path::Path::new(path)) == Ok(true)
}

/// Charge every read attempt (including replay and EOF) before entries leave
/// the native buffer, so cancelling a simulated slow read cannot skip a name.
pub(in crate::scanner_folder) async fn charge_physical_read() {
    SLOW_DIRECTORY.with(|(_, reads)| reads.set(reads.get() + 1));
    tokio::time::advance(PHYSICAL_READ_COST).await;
}

async fn open_fixture_disk(disk_root: &std::path::Path) -> Arc<Disk> {
    let endpoint = Endpoint::try_from(disk_root.to_string_lossy().as_ref()).expect("fixture endpoint");
    new_disk(
        &endpoint,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .expect("open synthetic disk")
}

#[tokio::test(start_paused = true)]
#[serial]
async fn completing_a_sweep_retires_its_parked_work_on_the_previous_replica() {
    let temp = tempfile::tempdir().expect("fixture directory");
    let first = temp.path().join("first");
    let second = temp.path().join("second");
    let cache = seed_flat_bucket(&first, 40).await;
    seed_flat_bucket(&second, 40).await;
    let a = open_fixture_disk(&first).await;
    let b = open_fixture_disk(&second).await;
    let disks = vec![a.clone(), b.clone()];
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &parent,
        ScannerCycleBudgetConfig {
            max_objects: Some(6),
            ..Default::default()
        },
    );
    let Err(ScannerError::PartialCache(partial)) = scan_data_folder(
        budget.token(),
        budget,
        disks.clone(),
        a.clone(),
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await
    else {
        panic!("the first replica must stop on its budget");
    };
    let first_bucket = first.join("bucket");
    let first_bucket = first_bucket.to_str().expect("fixture path");
    assert!(super::super::directory_cursor::is_parked(first_bucket));
    let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, Default::default());
    let finished = scan_data_folder(
        budget.token(),
        budget,
        disks,
        b,
        *partial,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await
    .expect("the second replica completes the sweep");
    assert!(finished.info.snapshot_complete);
    assert!(
        !super::super::directory_cursor::is_parked(first_bucket),
        "a completed sweep may not leave another replica's work eligible for future adoption"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial]
async fn parked_directory_cannot_cross_a_sweep_completed_in_another_process() {
    const CHILD_ROOT: &str = "RUSTFS_TEST_PARKED_SWEEP_CHILD_ROOT";
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    let walk = async {
        if let Some(root) = std::env::var_os(CHILD_ROOT).map(PathBuf::from) {
            let first = tokio::fs::read(root.join("first.cache"))
                .await
                .expect("read first sweep checkpoint");
            let cache = DataUsageCache::unmarshal(&first).expect("decode first sweep checkpoint");
            let plan = cache.info.scan_progress.expect("first sweep plan").started_plan;
            let a = root.join("a");
            let b = root.join("b");
            let finished = scan_one_replica_round(&b, Some(&a), cache, Default::default()).await;
            assert!(finished.finished, "the second process must complete the first sweep");
            let mut next = finished.outcome;
            let identity = next.info.scan_identity.expect("bucket identity");
            let source = next.info.source.expect("logical source");
            // A different reuse plan requires a new walk without changing the traversal plan.
            next.prepare_bucket_checkpoint_with_coverage(
                "bucket",
                2,
                next.info.leader_epoch,
                source,
                crate::DataUsageScanPlanDigest([99; 32]),
                plan,
                identity,
            );
            assert!(!next.has_scan_position(), "the old sweep's positions were retired");
            let second = scan_one_replica_round(&b, Some(&a), next, config).await;
            assert!(!second.finished && second.outcome.has_scan_position());
            tokio::fs::write(
                root.join("second.cache"),
                second.outcome.marshal_msg().expect("encode second sweep checkpoint"),
            )
            .await
            .expect("pass the second sweep checkpoint to the first process");
            return;
        }

        let temp = tempfile::tempdir().expect("fixture directory");
        let root = temp.path();
        let a = root.join("a");
        let b = root.join("b");
        let initial = seed_flat_bucket(&a, 40).await;
        seed_flat_bucket(&b, 40).await;
        let bucket = a.join("bucket");
        if !directory_fixture_has_birth(&bucket) {
            return;
        }
        set_directory_fixture_time(&bucket, 0);
        let disk = open_fixture_disk(&a).await;
        let peer = open_fixture_disk(&b).await;
        let disks = vec![disk.clone(), peer];
        let parent = CancellationToken::new();
        let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, config);
        let Err(ScannerError::PartialCache(first)) = scan_data_folder(
            budget.token(),
            budget,
            disks.clone(),
            disk.clone(),
            initial,
            None,
            HealScanMode::Normal,
            SCANNER_SLEEPER.clone(),
        )
        .await
        else {
            panic!("the first process must park a partial sweep");
        };
        let bucket_path = bucket.to_str().expect("fixture path");
        assert!(super::super::directory_cursor::is_parked(bucket_path));
        tokio::fs::write(root.join("first.cache"), first.marshal_msg().expect("encode first sweep checkpoint"))
            .await
            .expect("pass the first sweep checkpoint to the second process");

        let name = format!(
            "{}::parked_directory_cannot_cross_a_sweep_completed_in_another_process",
            module_path!().split_once("::").expect("crate-qualified module").1,
        );
        let mut child = tokio::process::Command::new(std::env::current_exe().expect("current libtest binary"));
        child.arg("--exact").arg(name).env(CHILD_ROOT, root).kill_on_drop(true);
        let output = tokio::time::timeout(Duration::from_secs(30), child.output())
            .await
            .expect("bounded child process")
            .expect("launch second scanner process");
        assert!(
            output.status.success(),
            "second scanner process: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert!(
            super::super::directory_cursor::is_parked(bucket_path),
            "another process cannot retire this slot"
        );

        let bytes = tokio::fs::read(root.join("second.cache"))
            .await
            .expect("read second sweep checkpoint");
        let second = DataUsageCache::unmarshal(&bytes).expect("decode second sweep checkpoint");
        super::checkpoint_fixture::write_checkpoint_object(&a, "object-new", &[(Some(Uuid::from_u128(100)), 9)]).await;
        set_directory_fixture_time(&bucket, 1);
        let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, Default::default());
        let observed = match scan_data_folder(
            budget.token(),
            budget,
            disks,
            disk,
            second,
            None,
            HealScanMode::Normal,
            SCANNER_SLEEPER.clone(),
        )
        .await
        {
            Ok(cache) => cache,
            Err(ScannerError::PartialCache(cache)) => *cache,
            Err(error) => panic!("the second sweep must return an observation: {error}"),
        };
        let usage = observed.checked_flatten("bucket").expect("second sweep usage");
        assert_eq!((usage.objects, usage.size), (41, 49), "the second sweep must read the new child");
    };
    super::super::TEST_FORCE_COMPACTION_WIDTH.scope(16, walk).await;
}

#[tokio::test(start_paused = true)]
#[serial]
async fn wide_directory_runtime_budget_reaches_eof() {
    const WIDTH: usize = 48;
    const ROUNDS: usize = 16;
    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let mut cache = seed_flat_bucket(&disk_root, WIDTH).await;
    let disk = open_fixture_disk(&disk_root).await;
    let mut anchor = FileInfo::new("large", 4, 2);
    anchor.volume = "bucket".to_owned();
    anchor.version_id = Some(Uuid::from_u128(1000));
    anchor.versioned = true;
    anchor.mod_time = Some(OffsetDateTime::now_utc());
    anchor.size = 4096;
    let mut metadata = FileMeta::new();
    metadata.add_version(anchor).expect("large fixture object");
    write_test_object_metadata_bytes(&disk_root, "bucket", "large", &metadata.marshal_msg().expect("encode large object")).await;
    let parent = CancellationToken::new();
    let expected = (WIDTH + 1, WIDTH + 4096);
    let scan = async {
        for prior_timeouts in 0..ROUNDS {
            let budget = ScannerCycleBudget::new_with_progress_tracking(
                &parent,
                ScannerCycleBudgetConfig {
                    max_duration: Some(8 * PHYSICAL_READ_COST),
                    ..Default::default()
                },
            );
            let result = scan_data_folder(
                budget.token(),
                budget.clone(),
                vec![disk.clone()],
                disk.clone(),
                cache.clone(),
                None,
                HealScanMode::Normal,
                SCANNER_SLEEPER.clone(),
            )
            .await;
            match result {
                Ok(complete) => {
                    assert!(prior_timeouts >= 2, "the wide directory must span multiple actual runtime deadlines");
                    assert!(complete.info.snapshot_complete);
                    let totals = complete.checked_flatten("bucket").expect("complete bucket root");
                    assert_eq!((totals.objects, totals.size), expected);
                    return;
                }
                Err(ScannerError::PartialCache(partial)) => {
                    assert!(!partial.info.snapshot_complete);
                    cache = DataUsageCache::unmarshal(&partial.marshal_msg().expect("persist partial")).expect("reload partial");
                }
                Err(ScannerError::Other(message)) if budget.token().is_cancelled() && message == "Operation cancelled" => {}
                Err(error) => panic!("unexpected scan failure: {error}"),
            }
            assert_eq!(budget.reason(), Some(crate::scanner_budget::ScannerCycleBudgetReason::Runtime));
        }
        let reads = SLOW_DIRECTORY.with(|(_, count)| count.get());
        let totals = cache.checked_flatten("bucket").expect("last partial root");
        panic!(
            "wide directory still incomplete after {ROUNDS} fixed runtime deadlines and {reads} physical reads: {} objects, {} bytes",
            totals.objects, totals.size
        );
    };
    SLOW_DIRECTORY.scope((disk.path().join("bucket"), Cell::new(0)), scan).await;
}

#[cfg(target_os = "linux")]
#[tokio::test(start_paused = true)]
#[serial]
async fn changed_parked_directory_reaches_eof_across_runtime_deadlines() {
    assert_changed_parked_directory_converges(false).await;
}

#[cfg(target_os = "linux")]
#[tokio::test(start_paused = true)]
#[serial]
async fn changed_parked_directory_keeps_compacted_child_progress() {
    assert_changed_parked_directory_converges(true).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial]
async fn changed_parked_directory_reclassifies_erasure_candidates() {
    use super::super::FolderScanMode;
    use super::super::directory_cursor::{DirectoryScope, ScannerDirectory, is_parked};
    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let cache = seed_flat_bucket(&disk_root, 2).await;
    let disk = open_fixture_disk(&disk_root).await;
    let name = "bucket/01234567-89ab-cdef-0123-456789abcdef";
    let path = disk_root.join(name);
    std::fs::create_dir(&path).expect("candidate directory");
    if !directory_fixture_has_birth(&path) {
        return;
    }
    set_directory_fixture_time(&path, 0);
    let mode = FolderScanMode::ErasureCandidate {
        reuse_namespace: false,
        parent_has_metadata: false,
    };
    let scope = || DirectoryScope::new(&disk, &cache, mode, None).expect("candidate scope");
    let path_str = path.to_str().expect("candidate path");
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, Default::default());
    let mut initial = ScannerDirectory::open(path_str, name, Some(scope()), budget.clone(), None)
        .await
        .expect("open before mutation");
    assert!(initial.peek_entry().await.expect("read empty candidate").is_none());
    assert!(initial.finished_listing());
    budget.cancel_for_runtime();
    drop(initial);
    assert!(is_parked(path_str));

    std::fs::write(path.join("part.1"), b"fixture").expect("add a part between scanner turns");
    set_directory_fixture_time(&path, 1);
    let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, Default::default());
    let mut reopened = ScannerDirectory::open(path_str, name, Some(scope()), budget, None)
        .await
        .expect("open after mutation");
    let part = reopened
        .peek_entry()
        .await
        .expect("read part")
        .expect("new part must be detected");
    assert_eq!(part.file_name(), "part.1");
    assert!(!reopened.continues_stream());
}

#[cfg(target_os = "linux")]
fn set_directory_fixture_time(path: &std::path::Path, turn: u64) {
    let modified = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000 + turn * 2);
    std::fs::File::open(path)
        .expect("open fixture directory")
        .set_modified(modified)
        .expect("set fixture directory modification time");
}

#[cfg(target_os = "linux")]
fn directory_fixture_has_birth(path: &std::path::Path) -> bool {
    let available = std::fs::metadata(path).expect("fixture directory metadata").created().is_ok();
    if !available {
        eprintln!("skipping creation-time-dependent assertions on this filesystem");
    }
    available
}

#[cfg(target_os = "linux")]
async fn assert_changed_parked_directory_converges(compact: bool) {
    const WIDTH: usize = 40;
    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let mut cache = seed_flat_bucket(&disk_root, WIDTH).await;
    let disk = open_fixture_disk(&disk_root).await;
    let bucket = disk_root.join("bucket");
    if !directory_fixture_has_birth(&bucket) {
        return;
    }
    let marker = bucket.join("transient-empty-directory");
    let parent = CancellationToken::new();
    let config = ScannerCycleBudgetConfig {
        max_duration: (!compact).then_some(8 * PHYSICAL_READ_COST),
        max_objects: Some(6),
        ..Default::default()
    };
    let walk = async {
        for turn in 0..24 {
            if turn % 2 == 1 {
                std::fs::create_dir(&marker).expect("add a direct child between turns");
            } else if turn != 0 {
                std::fs::remove_dir(&marker).expect("delete a direct child between turns");
            }
            set_directory_fixture_time(&bucket, turn);
            let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, config);
            let result = scan_data_folder(
                budget.token(),
                budget,
                vec![disk.clone()],
                disk.clone(),
                cache,
                None,
                HealScanMode::Normal,
                SCANNER_SLEEPER.clone(),
            )
            .await;
            let Err(ScannerError::PartialCache(partial)) = result else {
                panic!("turn {turn} must stay uncertified while the directory changes: {result:?}");
            };
            assert!(!partial.info.snapshot_complete);
            assert!(!partial.info.lkg_snapshot_complete);
            if let Some(observation) = partial.completed_bucket_observation() {
                assert!(turn >= 2, "the test must cross multiple budget boundaries");
                assert_eq!((observation.entry.objects, observation.entry.size), (WIDTH, WIDTH));
                let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, Default::default());
                let complete = scan_data_folder(
                    budget.token(),
                    budget,
                    vec![disk.clone()],
                    disk.clone(),
                    *partial,
                    None,
                    HealScanMode::Normal,
                    SCANNER_SLEEPER.clone(),
                )
                .await
                .expect("verify usage after changes stop");
                assert!(complete.info.snapshot_complete);
                let total = complete
                    .checked_flatten_complete_scope("bucket")
                    .expect("verified bucket usage");
                assert_eq!((total.objects, total.size), (WIDTH, WIDTH));
                return;
            }
            cache = DataUsageCache::unmarshal(&partial.marshal_msg().expect("persist partial progress"))
                .expect("reload partial progress");
        }
        panic!("directory mutation prevented an observation across 24 bounded turns (compacted: {compact})");
    };
    if compact {
        super::super::TEST_FORCE_COMPACTION_WIDTH.scope(16, walk).await;
    } else {
        SLOW_DIRECTORY.scope((bucket.clone(), Cell::new(0)), walk).await;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test(start_paused = true)]
#[serial]
async fn restart_after_mutation_keeps_linked_child_progress() {
    assert_restart_after_mutation_converges(false).await;
}

#[cfg(target_os = "linux")]
#[tokio::test(start_paused = true)]
#[serial]
async fn restart_after_mutation_keeps_compacted_child_progress() {
    assert_restart_after_mutation_converges(true).await;
}

/// One process lifetime, and how many native reads it spent on the bucket.
#[cfg(target_os = "linux")]
async fn restart_and_count_reads(
    disk_root: &std::path::Path,
    cache: DataUsageCache,
    config: ScannerCycleBudgetConfig,
) -> (RestartRound, usize) {
    let bucket = disk_root.join("bucket").canonicalize().expect("physical bucket path");
    SLOW_DIRECTORY
        .scope((bucket, Cell::new(0)), async {
            let round = scan_one_restart_round(disk_root, cache, config).await;
            (round, SLOW_DIRECTORY.with(|(_, reads)| reads.get()))
        })
        .await
}

/// Every round uses a new disk handle and a decoded cache, so no in-memory
/// listing can help. A direct child changes before each of them.
#[cfg(target_os = "linux")]
async fn assert_restart_after_mutation_converges(compact: bool) {
    use super::checkpoint_fixture::write_checkpoint_object;
    const WIDTH: usize = 40;
    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let initial = seed_flat_bucket(&disk_root, WIDTH).await;
    let bucket = disk_root.join("bucket");
    if !directory_fixture_has_birth(&bucket) {
        return;
    }
    set_directory_fixture_time(&bucket, 0);
    let marker = bucket.join("transient-empty-directory");
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    let walk = async {
        let first = scan_one_restart_round(&disk_root, initial.clone(), config).await;
        assert!(!first.finished);
        assert!(
            first.outcome.info.scan_directory_work[0].listing_position().1,
            "the listing must be complete"
        );
        let mut cache = first.outcome;
        // This key sorts inside the counted range and belongs to the next sweep.
        write_checkpoint_object(&disk_root, "object-0000-late", &[(Some(Uuid::from_u128(900)), 11)]).await;
        let mut observed = None;
        for round in 1..12 {
            if round % 2 == 1 {
                std::fs::create_dir(&marker).expect("add a direct child between processes");
            } else {
                std::fs::remove_dir(&marker).expect("delete a direct child between processes");
            }
            set_directory_fixture_time(&bucket, round);
            let before = cache.durable_scan_progress();
            let (step, reads) = restart_and_count_reads(&disk_root, cache, config).await;
            assert!(!step.finished, "a sweep that spans a change must stay uncertified");
            assert!(!step.outcome.info.snapshot_complete && !step.outcome.info.lkg_snapshot_complete);
            assert_eq!(reads, 0, "round {round} listed the completed directory again");
            cache = step.outcome;
            if let Some(observation) = cache.completed_bucket_observation() {
                observed = Some((observation.entry.objects, observation.entry.size));
                break;
            }
            assert!(
                cache.durable_scan_progress().advanced_from(&before),
                "round {round} lost its counted children"
            );
            let progress = cache.info.scan_progress.expect("active sweep");
            assert_ne!(progress.started_plan, progress.requested_plan, "round {round} saved a clean partial");
        }
        assert_eq!(observed, Some((WIDTH, WIDTH)), "the sweep must count its original membership");
        let settled = run_until_finished(&disk_root, cache, config, 12).await;
        let fresh = run_until_finished(&disk_root, initial, Default::default(), 1).await;
        let total = |cache: &DataUsageCache| {
            let total = cache.checked_flatten("bucket").expect("verified bucket usage");
            (total.objects, total.size)
        };
        assert_eq!(total(&settled), (WIDTH + 1, WIDTH + 11));
        assert_eq!(total(&settled), total(&fresh));
    };
    if compact {
        super::super::TEST_FORCE_COMPACTION_WIDTH.scope(16, walk).await;
    } else {
        walk.await;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test(start_paused = true)]
#[serial]
async fn restart_after_mutation_rejects_counts_from_an_unproven_directory() {
    let temp = tempfile::tempdir().expect("fixture directory");
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    super::super::TEST_FORCE_COMPACTION_WIDTH
        .scope(16, async {
            for case in ["same", "legacy", "reused-inode", "different-birth-only", "replaced"] {
                let disk_root = temp.path().join(case);
                let mut cache = seed_flat_bucket(&disk_root, 40).await;
                let bucket = disk_root.join("bucket");
                if matches!(case, "same" | "reused-inode" | "different-birth-only") && !directory_fixture_has_birth(&bucket) {
                    continue;
                }
                set_directory_fixture_time(&bucket, 0);
                for _ in 0..2 {
                    cache = scan_one_restart_round(&disk_root, cache, config).await.outcome;
                }
                let counted = cache.checked_flatten("bucket").expect("partial bucket").objects;
                assert!(counted > 6, "{case}: the fixture must hold counted children");
                match case {
                    "legacy" => cache.info.scan_directory_work[0].replace_birth(None),
                    "reused-inode" | "different-birth-only" => {
                        cache.info.scan_directory_work[0].replace_birth(Some(std::time::SystemTime::UNIX_EPOCH));
                    }
                    "replaced" => {
                        std::fs::rename(&bucket, disk_root.join("previous")).expect("move the listed directory away");
                        std::fs::create_dir(&bucket).expect("create its successor");
                        for entry in std::fs::read_dir(disk_root.join("previous")).expect("previous children") {
                            let entry = entry.expect("previous child");
                            std::fs::rename(entry.path(), bucket.join(entry.file_name())).expect("move child");
                        }
                    }
                    _ => {}
                }
                if case != "different-birth-only" {
                    std::fs::create_dir(bucket.join("transient-empty-directory")).expect("change the directory");
                    set_directory_fixture_time(&bucket, 1);
                }
                let (next, reads) = restart_and_count_reads(&disk_root, cache, config).await;
                let total = next.outcome.checked_flatten("bucket").expect("resumed bucket").objects;
                if case == "same" {
                    assert_eq!(reads, 0);
                    assert!(total > counted);
                } else {
                    assert!(reads > 40, "{case}: the directory must be listed again, not read {reads} times");
                    assert!(total <= 6, "{case}: kept {total} objects counted for another directory");
                }
            }
        })
        .await;
}

/// A native read position is only valid for unchanged contents.
#[cfg(target_os = "linux")]
#[tokio::test(start_paused = true)]
#[serial]
async fn restart_resumes_an_unfinished_listing_only_without_a_mutation() {
    let temp = tempfile::tempdir().expect("fixture directory");
    let config = ScannerCycleBudgetConfig {
        max_entries: Some(8),
        ..Default::default()
    };
    let mut reads = Vec::new();
    for changed in [false, true] {
        let disk_root = temp.path().join(changed.to_string());
        let cache = seed_flat_bucket(&disk_root, 40).await;
        set_directory_fixture_time(&disk_root.join("bucket"), 0);
        let first = scan_one_restart_round(&disk_root, cache, config).await.outcome;
        let position = |cache: &DataUsageCache| cache.info.scan_directory_work[0].listing_position();
        assert_eq!(position(&first), (8, false));
        if changed {
            std::fs::create_dir(disk_root.join("bucket/transient-empty-directory")).expect("change the directory");
            set_directory_fixture_time(&disk_root.join("bucket"), 1);
        }
        let (next, count) = restart_and_count_reads(&disk_root, first, config).await;
        assert!(!position(&next.outcome).1);
        reads.push(count);
    }
    assert!(reads[0] <= 10, "an unchanged listing must continue from its position: {reads:?}");
    assert!(reads[1] >= reads[0] + 8, "a changed listing must start over: {reads:?}");
}

/// A count budget is the operator's total work limit. It must also stop the
/// first listing of a directory far wider than that budget, instead of letting
/// one read_dir pass finish before the first object is charged.
#[tokio::test]
#[serial]
async fn fair_prefix_quantum_count_budget_bounds_the_first_directory_build() {
    const OBJECTS: usize = 300;
    const FIRST_BUILD_FLOOR: u64 = 128;
    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let cache = seed_flat_bucket(&disk_root, OBJECTS).await;
    let disk = open_fixture_disk(&disk_root).await;
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &parent,
        ScannerCycleBudgetConfig {
            max_objects: Some(8),
            ..Default::default()
        },
    );
    let _observation = install_raw_entry_observer(disk.path());

    let result = scan_data_folder(
        budget.token(),
        budget.clone(),
        vec![disk.clone()],
        disk,
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await;

    assert!(
        matches!(result, Err(ScannerError::PartialCache(_))),
        "an exhausted first build must return recoverable progress"
    );
    assert!(
        observed_raw_entries() <= FIRST_BUILD_FLOOR,
        "first build read {} raw entries under an 8-object budget",
        observed_raw_entries()
    );
}

struct RestartRound {
    outcome: DataUsageCache,
    finished: bool,
    observed_entries: u64,
}

/// One scanner lifetime: the input was decoded from persisted bytes, and the
/// result is encoded and decoded again before the next round may use it.
async fn scan_one_restart_round(
    disk_root: &std::path::Path,
    cache: DataUsageCache,
    config: ScannerCycleBudgetConfig,
) -> RestartRound {
    scan_one_replica_round(disk_root, None, cache, config).await
}

async fn scan_one_replica_round(
    disk_root: &std::path::Path,
    peer: Option<&std::path::Path>,
    cache: DataUsageCache,
    config: ScannerCycleBudgetConfig,
) -> RestartRound {
    let disk = open_fixture_disk(disk_root).await;
    let mut disks = vec![disk.clone()];
    if let Some(peer) = peer {
        disks.push(open_fixture_disk(peer).await);
    }
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, config);
    let _observation = install_raw_entry_observer(disk.path());
    let result = scan_data_folder(
        budget.token(),
        budget.clone(),
        disks,
        disk,
        cache.clone(),
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await;
    let observed_entries = observed_raw_entries();
    let (returned, finished) = match result {
        Ok(cache) => (cache, true),
        Err(ScannerError::PartialCache(cache)) => (*cache, false),
        Err(error) => panic!("a budget stop must keep recoverable progress: {error}"),
    };
    let encoded = returned.marshal_msg().expect("encode returned cache");
    RestartRound {
        outcome: DataUsageCache::unmarshal(&encoded).expect("decode returned cache"),
        finished,
        observed_entries,
    }
}

pub(super) async fn run_until_finished(
    disk_root: &std::path::Path,
    mut cache: DataUsageCache,
    config: ScannerCycleBudgetConfig,
    rounds: usize,
) -> DataUsageCache {
    for round in 0..rounds {
        let result = scan_one_restart_round(disk_root, cache, config).await;
        if let Some(limit) = config.max_entries {
            assert!(result.observed_entries <= limit, "round {round} read {} entries", result.observed_entries);
        }
        cache = result.outcome;
        if result.finished {
            assert!(cache.info.snapshot_complete, "a finished sweep must certify its bucket");
            return cache;
        }
    }
    panic!("the sweep did not finish in {rounds} restarts");
}

/// Both a wide bucket root and a wide nested prefix must keep their indexes:
/// losing either one recharges its replay and a fixed budget stops advancing.
#[tokio::test]
#[serial]
async fn fair_prefix_quantum_nested_wide_directories_converge_across_restarts() {
    const WIDTH: usize = 40;
    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let cache = seed_flat_bucket(&disk_root, WIDTH).await;
    for index in 0..WIDTH {
        let object = format!("wide/nested-{index:04}");
        let version = Uuid::from_u128(u128::try_from(index).expect("fixture index") + 1000);
        let bytes = metadata_for_object_version("bucket", &object, Some(version));
        write_test_object_metadata_bytes(&disk_root, "bucket", &object, &bytes).await;
    }
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(8),
        max_entries: Some(8),
        ..Default::default()
    };
    // 41 root and 40 prefix entries at 8 per round, then 80 objects at the 7
    // that survive each object-budget stop. Rebuilding a dropped index costs
    // a full prefix enumeration per classification round and overruns this.
    const ROUND_BOUND: usize = 6 + 5 + 12 + 2;
    let finished = run_until_finished(&disk_root, cache, config, ROUND_BOUND).await;
    let totals = finished.checked_flatten("bucket").expect("bucket root");
    let expected = u64::try_from(WIDTH * 2).expect("fixture size");
    assert_eq!((totals.objects as u64, totals.versions as u64), (expected, expected));
    assert!(finished.info.scan_raw_enumeration_page_index.is_none());
    assert!(finished.info.scan_raw_enumeration_path_page_indexes.is_empty());
}

/// A name-byte share stops a listing the same way an entry share does, and the
/// bytes kept for the next restart grow only by what each round charged.
#[tokio::test]
#[serial]
async fn fair_prefix_quantum_name_bytes_bound_each_round_and_its_checkpoint_growth() {
    const OBJECTS: usize = 64;
    const NAME_BYTES_PER_ROUND: u64 = 88;
    const INDEX_BYTES_PER_NAME_BYTE: usize = 16;
    let temp = tempfile::tempdir().expect("fixture directory");
    for name in ["disk".to_owned(), "volume-prefix".repeat(16)] {
        let disk_root = temp.path().join(name);
        let mut cache = seed_flat_bucket(&disk_root, OBJECTS).await;
        let config = ScannerCycleBudgetConfig {
            max_entry_name_bytes: Some(NAME_BYTES_PER_ROUND),
            ..Default::default()
        };
        let mut indexed = 0;
        let mut encoded_before = cache.marshal_msg().expect("encode initial cache").len();
        for _ in 0..8 {
            let result = scan_one_restart_round(&disk_root, cache, config).await;
            assert!(!result.finished);
            assert_eq!(result.observed_entries, 8, "each entry name in this fixture is 11 bytes");
            cache = result.outcome;
            let committed = cache
                .validated_raw_enumeration_page_index()
                .expect("durable index")
                .committed_entries()
                .expect("committed entries")
                .len();
            assert_eq!(committed, indexed + 8, "every charged entry must become durable");
            indexed = committed;
            let encoded = cache.marshal_msg().expect("encode cache").len();
            let growth = encoded.saturating_sub(encoded_before);
            assert!(
                growth <= usize::try_from(NAME_BYTES_PER_ROUND).expect("fixture size") * INDEX_BYTES_PER_NAME_BYTE,
                "checkpoint grew {growth} bytes in one round"
            );
            encoded_before = encoded;
        }
    }
}

/// Stopping for an entry share must leave the same exact totals a full sweep
/// produces, and a Deep request must not inherit Normal raw coverage.
#[tokio::test]
#[serial]
async fn fair_prefix_quantum_budget_stop_keeps_progress_without_certifying_it() {
    const OBJECTS: usize = 24;
    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let cache = seed_flat_bucket(&disk_root, OBJECTS).await;
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(4),
        max_entries: Some(4),
        ..Default::default()
    };
    let round = scan_one_restart_round(&disk_root, cache, config).await;
    assert!(!round.finished);
    assert!(!round.outcome.info.snapshot_complete, "budget stops are progress-only");
    assert!(round.outcome.info.scan_plan_digest.is_none(), "a partial sweep must not be reusable");
    assert!(round.outcome.has_scan_position(), "the saved cache must carry the resume position");

    let mut deep = round.outcome.clone();
    let mut identity = deep.info.scan_identity.expect("checkpoint identity");
    identity.scan_mode = HealScanMode::Deep;
    let plan = crate::data_usage_define::DataUsageScanPlanDigest([31; 32]);
    let source = crate::data_usage_define::DataUsageCacheSource::new(0, 0);
    deep.prepare_bucket_checkpoint("bucket", 2, 0, source, plan, identity);
    assert!(!deep.has_scan_position(), "Normal raw coverage must not carry into a Deep sweep");
    assert!(deep.info.scan_raw_enumeration_path_page_indexes.is_empty());

    let finished = run_until_finished(&disk_root, round.outcome, config, 16).await;
    let totals = finished.checked_flatten("bucket").expect("bucket root");
    let expected = u64::try_from(OBJECTS).expect("fixture size");
    assert_eq!((totals.objects as u64, totals.versions as u64), (expected, expected));
}

/// Active rules must not send a mixed sweep back over its counted prefix. It
/// ends with an observation; the next sweep visits every object again.
#[tokio::test]
#[serial]
async fn mixed_sweep_with_active_rules_finishes_without_rewinding() {
    use super::checkpoint_fixture::write_checkpoint_object;
    use crate::DataUsageScanPlanDigest;
    use rustfs_gateway_types::persistence::{
        PersistedLifecycleConfiguration, PersistedLifecycleExpiration, PersistedLifecycleRule,
    };

    const OBJECTS: usize = 40;
    let temp = tempfile::tempdir().expect("fixture directory");
    let budget = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    for (case, width, replicated) in [
        ("linked-lifecycle", usize::MAX, false),
        ("linked-replication", usize::MAX, true),
        ("compacted-lifecycle", 16, false),
        ("compacted-replication", 16, true),
    ] {
        let root = temp.path().join(case);
        let walk = async {
            let mut cache = seed_flat_bucket(&root, OBJECTS).await;
            if replicated {
                cache.info.replication = Some(Arc::new(
                    serde_json::from_value(serde_json::json!({
                        "config": { "role": "", "rules": [{
                            "destination": { "bucket": "arn:test" }, "id": "all", "prefix": "", "priority": 1, "status": "Enabled"
                        }] },
                        "remotes": crate::storage_api::EcstoreBucketTargets::default(),
                    }))
                    .expect("active replication rule"),
                ));
            } else {
                cache.info.lifecycle = Some(Arc::new(PersistedLifecycleConfiguration {
                    rules: vec![PersistedLifecycleRule {
                        id: Some("all".to_string()),
                        status: "Enabled".to_string(),
                        expiration: Some(PersistedLifecycleExpiration {
                            days: Some(3650),
                            ..Default::default()
                        }),
                        abort_incomplete_multipart_upload: None,
                        del_marker_expiration: None,
                        filter: None,
                        noncurrent_version_expiration: None,
                        noncurrent_version_transitions: None,
                        prefix: None,
                        transitions: None,
                    }],
                    ..Default::default()
                }));
            }
            let source = cache.info.source.expect("fixture source");
            // Match the scanner's registry, or every resume discards the checkpoint.
            let tiers = runtime_tier_registry_for_cycle(cache.info.next_cycle, cache.info.leader_epoch).await;
            let identity = crate::DataUsageScanIdentity {
                tier_registry_generation: tiers.generation,
                ..cache.info.scan_identity.expect("fixture identity")
            };
            cache.info.scan_identity = Some(identity);
            cache.info.tier_registry_generation = Some(tiers.generation);
            cache = scan_one_restart_round(&root, cache, budget).await.outcome;
            // Changed after it was counted: only a fresh sweep can see this size.
            write_checkpoint_object(&root, "object-0000", &[(Some(Uuid::from_u128(1)), 100)]).await;

            let mut plan = 40;
            while cache.completed_bucket_observation().is_none() {
                plan += 1;
                assert!(plan < 52, "{case}: the mixed sweep did not finish");
                let cycle = cache.info.next_cycle + 1;
                cache.prepare_bucket_checkpoint("bucket", cycle, 1, source, DataUsageScanPlanDigest([plan; 32]), identity);
                let step = scan_one_restart_round(&root, cache, budget).await;
                assert!(!step.finished, "{case}: a mixed sweep cannot certify");
                cache = step.outcome;
            }
            let observed = &cache.completed_bucket_observation().expect("mixed observation").entry;
            assert_eq!((observed.objects, observed.size), (OBJECTS, OBJECTS), "{case}");

            let cycle = cache.info.next_cycle + 1;
            cache.prepare_bucket_checkpoint("bucket", cycle, 1, source, DataUsageScanPlanDigest([plan; 32]), identity);
            let next = scan_one_restart_round(&root, cache, Default::default()).await;
            assert!(next.finished && next.outcome.info.snapshot_complete, "{case}");
            let total = next.outcome.checked_flatten("bucket").expect("certified bucket");
            assert_eq!(
                (total.objects, total.size),
                (OBJECTS, OBJECTS - 1 + 100),
                "{case}: the next sweep starts over"
            );
        };
        super::super::TEST_FORCE_COMPACTION_WIDTH.scope(width, walk).await;
    }
}

#[tokio::test]
#[serial]
async fn cold_compacted_directory_totals_progress_after_every_executor_restart() {
    let temp = tempfile::tempdir().expect("fixture directory");
    let root = temp.path().join("disk");
    let mut cache = seed_flat_bucket(&root, 40).await;
    let budget = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    super::super::TEST_FORCE_COMPACTION_WIDTH
        .scope(16, async {
            let mut partial_counts = Vec::new();
            for round in 0..16 {
                let step = scan_one_restart_round(&root, cache.clone(), budget).await;
                if !step.finished {
                    assert!(
                        step.outcome
                            .durable_scan_progress()
                            .advanced_from(&cache.durable_scan_progress()),
                        "each cold compacted round must earn a coordinator service turn, round {round}"
                    );
                }
                cache = step.outcome;
                let total = cache.checked_flatten("bucket").expect("connected compact bucket");
                if step.finished {
                    assert!(round > 1);
                    assert!(cache.info.snapshot_complete);
                    assert_eq!((total.objects, total.size, total.versions), (40, 40, 40));
                    return;
                }
                assert!(!cache.info.snapshot_complete);
                partial_counts.push(total.objects);
            }
            panic!("cold compacted scan did not finish in 16 rounds; objects per partial: {partial_counts:?}");
        })
        .await;
}

#[cfg(unix)]
#[tokio::test]
#[serial]
async fn interrupted_metadata_admission_retains_the_compacted_checkpoint() {
    use crate::storage_api::owner::{EcstoreLocalPublicationPause, EcstoreLocalPublicationStage};

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("disk");
    let initial = seed_flat_bucket(&root, 40).await;
    let disk = open_fixture_disk(&root).await;
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    super::super::TEST_FORCE_COMPACTION_WIDTH
        .scope(16, async {
            let first = scan_one_restart_round(&root, initial, config).await;
            assert!(!first.finished);
            let saved = first.outcome;
            let committed = "bucket/object-0000";
            assert!(
                saved
                    .info
                    .scan_directory_work
                    .iter()
                    .any(|d| d.covers_bound_path(&saved.info, committed))
            );
            let mut held_read = EcstoreLocalPublicationPause::install(
                disk.as_ref(),
                "bucket",
                "object-0000/xl.meta",
                EcstoreLocalPublicationStage::MetadataReadAfterOpen,
            )
            .expect("hold the background disk permit for an in-flight read");
            let probe_disk = disk.clone();
            let admitted = tokio::spawn(crate::storage_api::ecstore_with_background_disk_io(
                CancellationToken::new(),
                async move {
                    crate::storage_api::EcstoreDiskAPI::read_metadata(probe_disk.as_ref(), "bucket", "object-0000/xl.meta").await
                },
            ));
            tokio::time::timeout(Duration::from_secs(3), held_read.entered())
                .await
                .expect("the first read must hold the permit")
                .expect("the physical read reached the fixture");
            let admission = CancellationToken::new();
            admission.cancel();
            let budget = ScannerCycleBudget::new_with_progress_tracking(&CancellationToken::new(), config);
            let interrupted = crate::storage_api::ecstore_with_background_disk_io(
                admission,
                scan_data_folder(
                    budget.token(),
                    budget,
                    vec![disk.clone()],
                    disk,
                    saved,
                    None,
                    HealScanMode::Normal,
                    SCANNER_SLEEPER.clone(),
                ),
            )
            .await;
            drop(held_read);
            admitted.await.expect("join the held read").expect("complete the held read");
            let Err(ScannerError::PartialCache(paused)) = interrupted else {
                panic!("cancelled disk admission must preserve a partial checkpoint");
            };
            assert!(paused.info.scan_resource_deferred);
            assert!(paused.info.failed_objects.is_empty());
            assert!(
                paused
                    .info
                    .scan_directory_work
                    .iter()
                    .any(|d| d.covers_bound_path(&paused.info, committed))
            );
            let completed = run_until_finished(&root, *paused, config, 12).await;
            assert_eq!(completed.checked_flatten("bucket").unwrap().objects, 40);
        })
        .await;
}

#[tokio::test]
#[serial]
async fn crash_revalidation_recounts_overwrites_and_bounds_retries() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("disk");
    let mut initial = seed_flat_bucket(&root, 40).await;
    let tier = runtime_tier_registry_for_cycle(initial.info.next_cycle, initial.info.leader_epoch).await;
    initial.info.scan_identity.as_mut().unwrap().tier_registry_generation = tier.generation;
    initial.info.tier_registry_generation = Some(tier.generation);
    let budget = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    super::super::TEST_FORCE_COMPACTION_WIDTH
        .scope(16, async {
            let mut cache = scan_one_restart_round(&root, initial, budget).await.outcome;
            let prefix = "bucket/object-0000";
            assert!(
                cache
                    .info
                    .scan_directory_work
                    .iter()
                    .any(|d| d.covers_bound_path(&cache.info, prefix))
            );
            let mut updated = FileInfo::new("object-0000", 4, 2);
            updated.volume = "bucket".into();
            updated.version_id = Some(Uuid::from_u128(1));
            updated.versioned = true;
            updated.mod_time = Some(OffsetDateTime::now_utc());
            updated.size = 4096;
            let mut metadata = FileMeta::new();
            metadata.add_version(updated).unwrap();
            write_test_object_metadata_bytes(&root, "bucket", "object-0000", &metadata.marshal_msg().unwrap()).await;
            let new_plan = crate::DataUsageScanPlanDigest([99; 32]);
            let identity = cache.info.scan_identity.unwrap();
            let source = cache.info.source.unwrap();
            assert_eq!(
                cache.prepare_bucket_checkpoint("bucket", 2, 1, source, new_plan, identity),
                crate::data_usage_define::DataUsageCachePrepareOutcome::Reused
            );
            crate::scanner_io::bind_usage_watch_to_checkpoint(&mut cache, None, new_plan);
            assert!(cache.info.scan_directory_work.iter().any(DirectoryCheckpoint::is_circular));
            let tail = scan_one_restart_round(&root, cache, budget).await;
            assert!(!tail.finished);
            let info = &tail.outcome.info;
            assert!(tail.outcome.validated_scan_frontier().is_none());
            assert!(
                info.scan_directory_work.iter().all(|d| !d.covers_bound_path(info, prefix)),
                "the earlier object has not been revalidated yet"
            );
            assert!(
                info.scan_directory_work
                    .iter()
                    .any(|d| d.covers_bound_path(info, "bucket/object-0008"))
            );
            // The returning producer's last pending write closes after the
            // first revalidation has acknowledged part of the suffix.
            let mut second = tail.outcome;
            let mut updated = FileInfo::new("object-0008", 4, 2);
            updated.volume = "bucket".into();
            updated.version_id = Some(Uuid::from_u128(9));
            updated.versioned = true;
            updated.mod_time = Some(OffsetDateTime::now_utc());
            updated.size = 2048;
            let mut metadata = FileMeta::new();
            metadata.add_version(updated).unwrap();
            write_test_object_metadata_bytes(&root, "bucket", "object-0008", &metadata.marshal_msg().unwrap()).await;
            let stable_plan = crate::DataUsageScanPlanDigest([100; 32]);
            let cycle = second.info.next_cycle + 1;
            assert_eq!(
                second.prepare_bucket_checkpoint("bucket", cycle, 1, source, stable_plan, identity),
                crate::data_usage_define::DataUsageCachePrepareOutcome::Reused
            );
            crate::scanner_io::bind_usage_watch_to_checkpoint(&mut second, None, stable_plan);
            assert_eq!(second.info.scan_progress.unwrap().started_plan, stable_plan);
            assert!(
                second
                    .info
                    .scan_directory_work
                    .iter()
                    .all(|d| !d.covers_bound_path(&second.info, "bucket/object-0008"))
            );
            let stable = scan_one_restart_round(&root, second, budget).await.outcome;
            assert!(
                stable
                    .info
                    .scan_directory_work
                    .iter()
                    .any(DirectoryCheckpoint::revalidation_retry_used)
            );

            let mut unstable = stable.clone();
            let another_plan = crate::DataUsageScanPlanDigest([101; 32]);
            let cycle = unstable.info.next_cycle + 1;
            assert_eq!(
                unstable.prepare_bucket_checkpoint("bucket", cycle, 1, source, another_plan, identity),
                crate::data_usage_define::DataUsageCachePrepareOutcome::Reused
            );
            crate::scanner_io::bind_usage_watch_to_checkpoint(&mut unstable, None, another_plan);
            let coverage = unstable.info.scan_progress.unwrap();
            assert_eq!(coverage.started_plan, stable_plan);
            assert_eq!(coverage.requested_plan, another_plan);

            let complete = run_until_finished(&root, stable, budget, 12).await;
            let totals = complete.checked_flatten("bucket").unwrap();
            assert_eq!((totals.objects, totals.versions, totals.size), (40, 40, 4096 + 2048 + 38));
            assert_eq!(complete.info.scan_plan_digest, Some(stable_plan));
        })
        .await;
}

#[tokio::test]
#[serial]
async fn cold_compacted_replicas_finish_within_their_independent_object_budgets() {
    let temp = tempfile::tempdir().expect("fixture directory");
    let first = temp.path().join("a");
    let other = temp.path().join("b");
    let mut cache = seed_flat_bucket(&first, 40).await;
    tokio::fs::create_dir_all(&other).await.expect("fresh replica");
    for index in (0..40).rev() {
        let name = format!("object-{index:04}");
        let metadata = tokio::fs::read(first.join("bucket").join(&name).join("xl.meta"))
            .await
            .expect("original metadata");
        write_test_object_metadata_bytes(&other, "bucket", &name, &metadata).await;
    }
    let budget = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    super::super::TEST_FORCE_COMPACTION_WIDTH
        .scope(16, async {
            for round in 0..(2 * 40_usize.div_ceil(6) + 1) {
                let root = if round % 2 == 0 { &first } else { &other };
                let peer = if round % 2 == 0 { &other } else { &first };
                let step = scan_one_replica_round(root, Some(peer), cache.clone(), budget).await;
                if !step.finished {
                    assert!(
                        step.outcome
                            .durable_scan_progress()
                            .advanced_from(&cache.durable_scan_progress()),
                        "cross-disk compacted work should advance durable scheduling, round {round}"
                    );
                }
                cache = step.outcome;
                let sample = cache.display_scan_progress(0).expect("durable cross-executor display sample");
                if let (Some(objects), Some(size)) = (sample.objects, sample.size) {
                    assert!(objects <= 40, "physical replicas cannot inflate logical progress");
                    assert_eq!(size, objects);
                }
                let encoded = cache.marshal_msg().expect("persist cross-executor display source");
                let cold = DataUsageCache::unmarshal(&encoded).expect("cold cross-executor display source");
                assert_eq!(cold.display_scan_progress(0), Some(sample));
                if step.finished {
                    assert!(round > 1);
                    assert!(cache.info.snapshot_complete);
                    let total = cache.checked_flatten("bucket").expect("complete switched source");
                    assert_eq!((total.objects, total.size), (40, 40));
                    return;
                }
            }
            panic!("two cold physical replicas did not converge within two independent object work budgets");
        })
        .await;
}

/// Each turn runs in another OS process and alternates the physical executor.
/// Only the committed checkpoint and compact display object cross turns.
#[tokio::test]
#[serial]
async fn display_progress_survives_process_restarts_leader_changes_and_repeated_reads() {
    use super::checkpoint_fixture::FixtureStore;
    const CHILD_ROOT: &str = "RUSTFS_TEST_SCAN_PROGRESS_CHILD_ROOT";
    const CHILD_ROUND: &str = "RUSTFS_TEST_SCAN_PROGRESS_CHILD_ROUND";
    const CACHE_NAME: &str = "bucket/checkpoint-fixture.bin";
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        let root = std::path::PathBuf::from(root);
        assert!(
            root.file_name()
                .expect("owned temporary root")
                .to_string_lossy()
                .starts_with("rustfs-progress-restart-")
        );
        let round: u64 = std::env::var(CHILD_ROUND)
            .expect("explicit child round")
            .parse()
            .expect("numeric round");
        let store = FixtureStore::reopen_at_epoch(root.join("cache"), round + 1);
        let mut cache = DataUsageCache::default();
        let revisions = cache
            .load_with_revisions(store.clone(), CACHE_NAME)
            .await
            .expect("cold shared checkpoint load");
        let identity = crate::DataUsageScanIdentity {
            publication_epoch: round + 1,
            ..cache.info.scan_identity.expect("durable bucket identity")
        };
        let coverage = crate::scanner_io::scanner_single_bucket_coverage_digest(
            &crate::storage_api::scanner_io::BucketInfo {
                name: "bucket".into(),
                ..Default::default()
            },
            crate::DataUsageCacheSource::new(0, 0),
            Some(identity),
            crate::DataUsageScanPlanDigest([31; 32]),
        );
        let prepared = cache.prepare_bucket_checkpoint(
            "bucket",
            round + 2,
            round + 1,
            crate::DataUsageCacheSource::new(0, 0),
            coverage,
            identity,
        );
        if round > 0 {
            assert_eq!(prepared, crate::data_usage_define::DataUsageCachePrepareOutcome::Reused);
        }
        // Synthetic disks have no healing metadata. Reapply the fixture's
        // scan options after prepare, which may reset the initial empty cache.
        cache.info.skip_healing = true;
        SCANNER_SLEEPER.disable_disk_io_budget_for_tests();
        let (active, peer) = if round.is_multiple_of(2) {
            (root.join("a"), root.join("b"))
        } else {
            (root.join("b"), root.join("a"))
        };
        let step = super::super::TEST_FORCE_COMPACTION_WIDTH
            .scope(
                16,
                scan_one_replica_round(
                    &active,
                    Some(&peer),
                    cache,
                    ScannerCycleBudgetConfig {
                        max_objects: Some(6),
                        ..Default::default()
                    },
                ),
            )
            .await;
        step.outcome
            .save_with_revisions_for_epoch(store, CACHE_NAME, &revisions, identity.publication_epoch, CancellationToken::new())
            .await
            .expect("commit checkpoint and display progress");
        let bytes = tokio::fs::read(root.join("cache/progress"))
            .await
            .expect("durable progress after primary commit");
        let sample: rustfs_data_usage::BucketScanProgressSource =
            serde_json::from_slice(&bytes).expect("decode durable display sample");
        if let Some(objects) = sample.objects {
            assert!(objects <= 40, "physical replicas cannot double count objects");
            assert_eq!(sample.size, Some(objects));
        }
        let repeated: rustfs_data_usage::BucketScanProgressSource = serde_json::from_slice(
            &tokio::fs::read(root.join("cache/progress"))
                .await
                .expect("repeat independent progress read"),
        )
        .expect("decode repeated sample");
        assert_eq!(sample, repeated);
        if step.finished {
            assert_eq!((sample.objects, sample.size), (Some(40), Some(40)));
            assert_eq!(sample.stage, rustfs_data_usage::BucketScanStage::Completed);
        }
        tokio::fs::write(
            root.join("result.json"),
            serde_json::to_vec(&serde_json::json!({
                "pid": std::process::id(), "finished": step.finished, "sample": sample,
            }))
            .expect("encode child result"),
        )
        .await
        .expect("commit child result");
        return;
    }
    let temp = tempfile::Builder::new()
        .prefix("rustfs-progress-restart-")
        .tempdir()
        .expect("owned restart fixture");
    let root = temp.path();
    let mut initial = seed_flat_bucket(&root.join("a"), 40).await;
    seed_flat_bucket(&root.join("b"), 40).await;
    let mut identity = initial.info.scan_identity.expect("initial identity");
    identity.publication_epoch = 0;
    identity.tier_registry_generation = crate::runtime_tier_registry_for_cycle(1, 0).await.generation;
    initial.prepare_bucket_checkpoint(
        "bucket",
        1,
        0,
        crate::DataUsageCacheSource::new(0, 0),
        crate::DataUsageScanPlanDigest([31; 32]),
        identity,
    );
    initial.replace("bucket", "", DataUsageEntry::default());
    tokio::fs::create_dir(root.join("cache"))
        .await
        .expect("fresh checkpoint storage");
    tokio::fs::write(root.join("cache/main"), initial.marshal_msg().expect("initial checkpoint encoding"))
        .await
        .expect("persist initial checkpoint");
    let name = format!(
        "{}::display_progress_survives_process_restarts_leader_changes_and_repeated_reads",
        module_path!().split_once("::").expect("crate-qualified module").1
    );
    let mut pids = std::collections::HashSet::new();
    for round in 0..20 {
        let mut command = tokio::process::Command::new(std::env::current_exe().expect("current libtest binary"));
        command
            .arg("--exact")
            .arg(&name)
            .arg("--nocapture")
            .env(CHILD_ROOT, root)
            .env(CHILD_ROUND, round.to_string())
            .kill_on_drop(true);
        let output = tokio::time::timeout(Duration::from_secs(30), command.output())
            .await
            .expect("bounded child scan turn")
            .expect("launch child process");
        assert!(
            output.status.success(),
            "child round {round}: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let result: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(root.join("result.json")).await.expect("child result exists"))
                .expect("decode child result");
        let pid = result["pid"].as_u64().expect("child process id");
        assert_ne!(pid, u64::from(std::process::id()));
        assert!(pids.insert(pid), "every turn must run after the previous executor exits");
        if result["finished"] == true {
            assert!(round > 1, "the fixed six-object budget must require multiple process restarts");
            assert_eq!(result["sample"]["objects"], 40);
            assert_eq!(result["sample"]["size"], 40);
            return;
        }
    }
    panic!("cold alternating executors must finish within their fixed per-turn budgets");
}

#[tokio::test]
#[serial]
async fn cold_compacted_identical_names_do_not_mix_replica_version_sizes() {
    use super::checkpoint_fixture::write_checkpoint_object;
    let temp = tempfile::tempdir().expect("fixture directory");
    let a = temp.path().join("a");
    let b = temp.path().join("b");
    let start = seed_flat_bucket(&a, 40).await;
    seed_flat_bucket(&b, 40).await;
    write_checkpoint_object(&b, "object-0000", &[(Some(Uuid::from_u128(100)), 11), (Some(Uuid::from_u128(101)), 23)]).await;
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    super::super::TEST_FORCE_COMPACTION_WIDTH
        .scope(16, async {
            let first = scan_one_replica_round(&a, Some(&b), start, config).await;
            assert!(!first.finished);
            let mut cache = first.outcome;
            for _ in 0..10 {
                let round = scan_one_replica_round(&b, Some(&a), cache, config).await;
                cache = round.outcome;
                if round.finished {
                    break;
                }
            }
            let complete = cache;
            assert!(complete.info.snapshot_complete);
            let counted = complete.checked_flatten("bucket").expect("complete B accounting");
            // 39 one-byte objects and both retained versions of the remaining key.
            assert_eq!((counted.objects, counted.size, counted.versions), (40, 73, 41));
        })
        .await;
}

#[tokio::test]
#[serial]
async fn legacy_unbound_partial_restarts_on_the_actual_physical_replica() {
    use super::checkpoint_fixture::write_checkpoint_object;
    let temp = tempfile::tempdir().expect("fixture");
    let a = temp.path().join("a");
    let b = temp.path().join("b");
    let cache = seed_flat_bucket(&a, 40).await;
    seed_flat_bucket(&b, 40).await;
    write_checkpoint_object(&b, "object-0000", &[(Some(Uuid::from_u128(200)), 12), (Some(Uuid::from_u128(201)), 31)]).await;
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    let first = scan_one_restart_round(&a, cache, config).await;
    let mut legacy = first.outcome;
    assert!(legacy.validated_scan_frontier().is_some());
    legacy.info.scan_directory_source = None;
    legacy.info.scan_directory_work.clear();
    legacy.info.scan_source_trees.clear();
    let upgraded = run_until_finished(&b, legacy, config, 10).await;
    let total = upgraded.checked_flatten("bucket").expect("B complete");
    assert_eq!((total.objects, total.size, total.versions), (40, 82, 41));
}

#[tokio::test]
#[serial]
async fn cold_linked_prefixes_resume_their_own_replica_coverage() {
    use super::checkpoint_fixture::write_checkpoint_object;
    let temp = tempfile::tempdir().expect("fixture directory");
    let a = temp.path().join("a");
    let b = temp.path().join("b");
    let mut cache = seed_flat_bucket(&a, 40).await;
    seed_flat_bucket(&b, 40).await;
    write_checkpoint_object(&b, "object-0000", &[(Some(Uuid::from_u128(100)), 11), (Some(Uuid::from_u128(101)), 23)]).await;
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    // Six turns per disk leave one final B quantum. Each cold process must
    // recover that disk's linked tree as well as its complete child coverage.
    for round in 0..(2 * 40_usize.div_ceil(6) + 1) {
        let (root, peer) = if round < 12 && round % 2 == 0 { (&a, &b) } else { (&b, &a) };
        let round = u64::try_from(round).expect("bounded round");
        let (cycle, epoch) = (round + 2, round + 1);
        let identity = crate::DataUsageScanIdentity {
            tier_registry_generation: crate::runtime_tier_registry_for_cycle(cycle, epoch).await.generation,
            publication_epoch: round + 10,
            ..cache.info.scan_identity.expect("retained bucket identity")
        };
        cache.prepare_bucket_checkpoint(
            "bucket",
            cycle,
            epoch,
            crate::DataUsageCacheSource::new(0, 0),
            crate::DataUsageScanPlanDigest([31; 32]),
            identity,
        );
        cache.info.skip_healing = true;
        let previous_source = cache.info.scan_directory_source.clone();
        let before = cache.durable_scan_progress();
        let result = scan_one_replica_round(root, Some(peer), cache, config).await;
        if !result.finished {
            assert!(
                result.outcome.durable_scan_progress().advanced_from(&before),
                "linked source must earn another turn, round {round}"
            );
        }
        cache = result.outcome;
        if round == 1 {
            let previous_source = previous_source.expect("A's physical source");
            let endpoints = [a.display().to_string(), b.display().to_string()].into_iter().collect();
            let mut only_switched = cache.clone();
            only_switched.activate_directory_source(previous_source, &endpoints);
            assert!(only_switched.validated_scan_frontier().is_some(), "A's linked coverage is retained");
            assert!(
                !only_switched
                    .durable_scan_progress()
                    .advanced_from(&cache.durable_scan_progress()),
                "moving a linked source between active and dormant earns no new turn"
            );
        }

        if result.finished {
            assert_eq!(root, &b);
            assert!(cache.info.snapshot_complete);
            let root = cache.find("bucket").expect("complete linked bucket");
            assert!(!root.compacted);
            assert_eq!(root.children.len(), 40);
            let counted = cache.checked_flatten("bucket").expect("full B view");
            assert_eq!((counted.objects, counted.size, counted.versions), (40, 73, 41));
            return;
        }
    }
    panic!("two independent cold linked prefix scans did not converge");
}

#[tokio::test]
#[serial]
async fn cold_compacted_changed_replica_does_not_import_another_disks_totals() {
    let temp = tempfile::tempdir().expect("fixture directory");
    let first = temp.path().join("a");
    let other = temp.path().join("b");
    let baseline = seed_flat_bucket(&first, 40).await;
    seed_flat_bucket(&other, 40).await;
    // Object zero was already counted on A but never existed in B's view.
    // Importing A's subtotal based only on a matching child boundary would
    // produce 40 objects on B even though its authoritative listing has 39.
    tokio::fs::remove_dir_all(other.join("bucket/object-0000"))
        .await
        .expect("different replica membership");
    let config = ScannerCycleBudgetConfig {
        max_objects: Some(6),
        ..Default::default()
    };
    super::super::TEST_FORCE_COMPACTION_WIDTH
        .scope(16, async {
            let first = scan_one_restart_round(&first, baseline, config).await;
            assert!(!first.finished);
            let complete = run_until_finished(&other, first.outcome, config, 14).await;
            let root = complete.checked_flatten("bucket").expect("finished replica");
            assert_eq!((root.objects, root.versions, root.size), (39, 39, 39));
        })
        .await;
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test(start_paused = true)]
#[serial]
async fn cold_wide_listing_rotates_physical_endpoints_before_eof() {
    let temp = tempfile::tempdir().expect("fixture directory");
    let first = temp.path().join("a");
    let other = temp.path().join("b");
    let mut cache = seed_flat_bucket(&first, 49).await;
    seed_flat_bucket(&other, 49).await;
    let config = ScannerCycleBudgetConfig {
        max_duration: Some(8 * PHYSICAL_READ_COST),
        ..Default::default()
    };
    for round in 0..22 {
        let disk = if round % 2 == 0 { &first } else { &other };
        let peer = if round % 2 == 0 { &other } else { &first };
        let physical = disk.join("bucket").canonicalize().expect("physical directory");
        let before = cache.durable_scan_progress();
        let step = SLOW_DIRECTORY
            .scope((physical, Cell::new(0)), scan_one_replica_round(disk, Some(peer), cache, config))
            .await;
        if !step.finished {
            assert!(
                step.outcome.durable_scan_progress().advanced_from(&before),
                "each independent native resume must advance durable scheduling, round {round}"
            );
        }
        cache = step.outcome;
        if step.finished {
            assert!(round > 2);
            assert!(cache.info.snapshot_complete);
            let total = cache.checked_flatten("bucket").expect("switched cold listing");
            assert_eq!((total.objects, total.size), (49, 49));
            return;
        }
    }
    panic!("rotating before EOF repeatedly overwrote an endpoint's physical progress");
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test(start_paused = true)]
#[serial]
async fn cold_wide_listing_reaches_eof_after_every_executor_restart() {
    let temp = tempfile::tempdir().expect("fixture directory");
    let root = temp.path().join("disk");
    let mut cache = seed_flat_bucket(&root, 49).await;
    let budget = ScannerCycleBudgetConfig {
        max_duration: Some(8 * PHYSICAL_READ_COST),
        ..Default::default()
    };
    SLOW_DIRECTORY
        .scope((root.join("bucket").canonicalize().expect("physical path"), Cell::new(0)), async {
            for round in 0..16 {
                let step = scan_one_restart_round(&root, cache.clone(), budget).await;
                cache = step.outcome;
                if step.finished {
                    assert!(round > 1);
                    assert!(cache.info.snapshot_complete);
                    let total = cache.checked_flatten("bucket").expect("complete bucket");
                    assert_eq!((total.objects, total.size), (49, 49));
                    return;
                }
                assert!(!cache.info.snapshot_complete);
            }
            let reads = SLOW_DIRECTORY.with(|(_, reads)| reads.get());
            panic!("cold physical listing did not reach EOF after 16 rounds and {reads} directory reads");
        })
        .await;
}

#[tokio::test]
#[serial]
async fn wide_compacted_directory_reuses_only_finished_children() {
    const WIDTH: usize = 40;
    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let mut cache = seed_flat_bucket(&disk_root, WIDTH).await;
    let disk = open_fixture_disk(&disk_root).await;
    let parent = CancellationToken::new();
    super::super::TEST_FORCE_COMPACTION_WIDTH
        .scope(16, async {
            for round in 0..16 {
                let budget = ScannerCycleBudget::new_with_progress_tracking(
                    &parent,
                    ScannerCycleBudgetConfig {
                        max_objects: Some(6),
                        ..Default::default()
                    },
                );
                let result = scan_data_folder(
                    budget.token(),
                    budget,
                    vec![disk.clone()],
                    disk.clone(),
                    cache.clone(),
                    None,
                    HealScanMode::Normal,
                    SCANNER_SLEEPER.clone(),
                )
                .await;
                match result {
                    Ok(completed) => {
                        assert!(round > 1);
                        assert!(completed.info.snapshot_complete);
                        let root = completed.find("bucket").expect("compacted bucket");
                        assert!(root.compacted);
                        assert_eq!((root.objects, root.size), (WIDTH, WIDTH));
                        return;
                    }
                    Err(ScannerError::PartialCache(partial)) => {
                        cache = DataUsageCache::unmarshal(&partial.marshal_msg().expect("save compacted checkpoint"))
                            .expect("reload partial");
                    }
                    Err(error) => panic!("unexpected compacted scan failure: {error}"),
                }
            }
            panic!("fixed object budget failed to finish compacted children");
        })
        .await;
}

#[tokio::test]
#[serial]
async fn wide_directory_replacement_invalidates_parked_entries() {
    const WIDTH: usize = 48;
    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let initial = seed_flat_bucket(&disk_root, WIDTH).await;
    let disk = open_fixture_disk(&disk_root).await;
    let parent = CancellationToken::new();
    let config = ScannerCycleBudgetConfig {
        max_entries: Some(3),
        ..Default::default()
    };
    let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, config);
    let Err(ScannerError::PartialCache(partial)) = scan_data_folder(
        budget.token(),
        budget,
        vec![disk.clone()],
        disk.clone(),
        initial,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await
    else {
        panic!("the original listing must stop before EOF")
    };
    assert!(
        super::super::parked_bucket_disks("bucket")
            .iter()
            .any(|scope| scope.ptr_eq(&Arc::downgrade(&disk)))
    );
    let mut cache = *partial;
    // Rename pins the old inode. Reusing its open stream or its name pages
    // would visit the vanished objects and omit this replacement's metadata.
    tokio::fs::rename(disk_root.join("bucket"), temp.path().join("previous"))
        .await
        .expect("move old namespace");
    let metadata = metadata_for_object_version("bucket", "successor", Some(Uuid::from_u128(100)));
    write_test_object_metadata_bytes(&disk_root, "bucket", "successor", &metadata).await;
    for _ in 0..6 {
        let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, config);
        match scan_data_folder(
            budget.token(),
            budget,
            vec![disk.clone()],
            disk.clone(),
            cache.clone(),
            None,
            HealScanMode::Normal,
            SCANNER_SLEEPER.clone(),
        )
        .await
        {
            Ok(complete) => {
                assert!(complete.info.snapshot_complete);
                let total = complete.checked_flatten("bucket").expect("current root");
                assert_eq!((total.objects, total.size), (1, 1));
                assert!(complete.find("bucket/successor").is_some());
                assert!(
                    !super::super::parked_bucket_disks("bucket")
                        .iter()
                        .any(|scope| scope.ptr_eq(&Arc::downgrade(&disk)))
                );
                return;
            }
            Err(ScannerError::PartialCache(partial)) => cache = *partial,
            Err(error) => panic!("replacement scan failed: {error}"),
        }
    }
    panic!("replacement directory never finished");
}

#[tokio::test]
#[serial]
async fn wide_directory_deleted_bucket_releases_a_slot_under_pressure() {
    use super::super::directory_cursor::{DirectoryScope, PARKED_DIRECTORIES_PER_DISK, ScannerDirectory, is_parked};

    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let cache = seed_flat_bucket(&disk_root, 0).await;
    let disk = open_fixture_disk(&disk_root).await;
    let scope = DirectoryScope::new(&disk, &cache, FolderScanMode::Namespace, None).expect("physical source and owner");
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, ScannerCycleBudgetConfig::default());
    budget.cancel_for_runtime();
    let retired = disk_root.join("retired");
    for index in 0..PARKED_DIRECTORIES_PER_DISK {
        let path = retired.join(index.to_string());
        tokio::fs::create_dir_all(&path).await.expect("create parked directory");
        let path = path.to_str().expect("fixture path");
        let directory = ScannerDirectory::open(path, "bucket", Some(scope.clone()), budget.clone(), None)
            .await
            .expect("open source");
        drop(directory);
        assert!(is_parked(path));
    }
    let next = disk_root.join("replacement");
    tokio::fs::create_dir(&next).await.expect("current source");
    let next = next.to_str().expect("fixture path");
    let directory = ScannerDirectory::open(next, "bucket", Some(scope.clone()), budget.clone(), None)
        .await
        .expect("open next source");
    drop(directory);
    assert!(!is_parked(next), "active owners retain their bounded slots");
    tokio::fs::remove_dir_all(retired).await.expect("retire directories");
    let directory = ScannerDirectory::open(next, "bucket", Some(scope), budget, None)
        .await
        .expect("admit after retirement");
    drop(directory);
    assert!(is_parked(next), "an obsolete source must not indefinitely exclude new work");
    super::super::directory_cursor::forget_bucket(&cache.info);
}

#[tokio::test]
#[serial]
async fn parked_directory_pressure_evicts_superseded_sweeps_but_not_other_owners() {
    use super::super::directory_cursor::{DirectoryScope, PARKED_DIRECTORIES_PER_DISK, ScannerDirectory, is_parked};

    let temp = tempfile::tempdir().expect("fixture directory");
    let root = temp.path().join("disk");
    let current = seed_flat_bucket(&root, 0).await;
    let disk = open_fixture_disk(&root).await;
    let mut old = current.clone();
    old.info.next_cycle -= 1;
    old.info.scan_sweep_id = Some(Uuid::new_v4());
    let mut newer = current.clone();
    newer.info.next_cycle += 1;
    newer.info.scan_sweep_id = Some(Uuid::new_v4());
    let mut other_bucket = old.clone();
    other_bucket.info.name = "other-bucket".to_owned();
    let mut same_owner = old.clone();
    same_owner.info.next_cycle = current.info.next_cycle;
    let budget = ScannerCycleBudget::new_with_progress_tracking(&CancellationToken::new(), ScannerCycleBudgetConfig::default());
    budget.cancel_for_runtime();
    let mut protected = Vec::new();
    for i in 0..PARKED_DIRECTORIES_PER_DISK {
        let cache = match i {
            0 => &newer,
            1 => &other_bucket,
            2 => &same_owner,
            _ => &old,
        };
        let path = root.join(format!("parked-{i}"));
        tokio::fs::create_dir(&path).await.expect("create directory");
        let scope = DirectoryScope::new(&disk, cache, FolderScanMode::Namespace, None).expect("parked scope");
        let directory =
            ScannerDirectory::open(path.to_str().expect("fixture path"), &cache.info.name, Some(scope), budget.clone(), None)
                .await
                .expect("open directory");
        drop(directory);
        assert!(is_parked(path.to_str().expect("fixture path")));
        if i < 3 {
            protected.push(path);
        }
    }

    let path = root.join("current");
    tokio::fs::create_dir(&path)
        .await
        .expect("create directory for the current sweep");
    let path = path.to_str().expect("fixture path");
    let scope = DirectoryScope::new(&disk, &current, FolderScanMode::Namespace, None).expect("current scope");
    let directory = ScannerDirectory::open(path, "bucket", Some(scope), budget, None)
        .await
        .expect("open new directory");
    drop(directory);
    assert!(is_parked(path), "a live directory from an older sweep must release its slot");
    for path in protected {
        assert!(is_parked(path.to_str().expect("fixture path")), "{path:?} is not superseded");
    }
    super::super::directory_cursor::forget_bucket(&newer.info);
    super::super::directory_cursor::forget_bucket(&other_bucket.info);
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial]
async fn parked_directory_pressure_reclaims_changed_erasure_candidates() {
    use super::super::directory_cursor::{DirectoryScope, PARKED_DIRECTORIES_PER_DISK, ScannerDirectory, is_parked};

    let temp = tempfile::tempdir().expect("fixture directory");
    let root = temp.path().join("disk");
    let cache = seed_flat_bucket(&root, 0).await;
    let disk = open_fixture_disk(&root).await;
    let mode = FolderScanMode::ErasureCandidate {
        reuse_namespace: false,
        parent_has_metadata: false,
    };
    let scope = DirectoryScope::new(&disk, &cache, mode, None).expect("candidate scope");
    let budget = ScannerCycleBudget::new_with_progress_tracking(&CancellationToken::new(), ScannerCycleBudgetConfig::default());
    budget.cancel_for_runtime();
    let mut candidates = Vec::new();
    for i in 0..PARKED_DIRECTORIES_PER_DISK {
        let path = root.join(format!("candidate-{i}"));
        tokio::fs::create_dir(&path).await.expect("create candidate directory");
        set_directory_fixture_time(&path, 0);
        let directory =
            ScannerDirectory::open(path.to_str().expect("fixture path"), "bucket", Some(scope.clone()), budget.clone(), None)
                .await
                .expect("open candidate");
        drop(directory);
        candidates.push(path);
    }
    for path in candidates {
        assert!(is_parked(path.to_str().expect("fixture path")));
        tokio::fs::write(path.join("part.2"), b"fixture")
            .await
            .expect("change candidate");
        set_directory_fixture_time(&path, 1);
    }
    let path = root.join("current");
    tokio::fs::create_dir(&path).await.expect("create directory for current work");
    let path = path.to_str().expect("fixture path");
    let directory = ScannerDirectory::open(path, "bucket", Some(scope), budget, None)
        .await
        .expect("open new directory");
    drop(directory);
    assert!(is_parked(path), "a candidate that must be reclassified cannot retain its slot");
    super::super::directory_cursor::forget_bucket(&cache.info);
}

#[tokio::test]
#[serial]
async fn raw_directory_replay_reports_discovery_without_recharging_known_entries() {
    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let mut cache = seed_flat_bucket(&disk_root, 0).await;
    let mut index =
        RawEnumerationPageWriter::new(RawEnumerationPageIndex::new("bucket", 16).expect("raw index")).expect("raw index writer");
    for n in 0..64 {
        tokio::fs::create_dir_all(disk_root.join("bucket").join(format!("object-{n:04}")))
            .await
            .expect("existing directory member");
        index.record_entry(&format!("object-{n:04}")).expect("known directory member");
    }
    cache.info.scan_raw_enumeration_page_index = Some(index.checkpoint().expect("persist logical enumeration"));
    assert_eq!(
        cache
            .validated_raw_enumeration_page_index()
            .expect("valid logical checkpoint")
            .committed_entries()
            .expect("known entries")
            .len(),
        64
    );
    let disk = open_fixture_disk(&disk_root).await;
    cache.info.scan_directory_source = Some(
        super::super::directory_cursor::physical_source(&disk, &cache.info)
            .await
            .expect("bind the retained logical index to its physical source"),
    );
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &parent,
        ScannerCycleBudgetConfig {
            max_entries: Some(1),
            ..Default::default()
        },
    );
    let complete = scan_data_folder(
        budget.token(),
        budget.clone(),
        vec![disk.clone()],
        disk.clone(),
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await
    .expect("known entries do not exhaust the one-entry budget");
    assert_eq!(budget.reason(), None);
    assert_eq!(complete.checked_flatten("bucket").expect("bucket root").objects, 0);
    assert_eq!(
        budget.entries_visited(),
        64,
        "real directory discovery must keep the remote stream alive while replaying known names"
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
#[serial]
async fn ordinary_owner_cancellation_persists_directory_position_for_cold_resume() {
    use super::super::directory_cursor::is_parked;
    use super::enumeration_restart::install_raw_entry_owner_cancel;

    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let mut cache = seed_flat_bucket(&disk_root, 64).await;
    let tier = runtime_tier_registry_for_cycle(cache.info.next_cycle, cache.info.leader_epoch).await;
    cache
        .info
        .scan_identity
        .as_mut()
        .expect("scan identity")
        .tier_registry_generation = tier.generation;
    cache.info.tier_registry_generation = Some(tier.generation);
    let disk = open_fixture_disk(&disk_root).await;
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, ScannerCycleBudgetConfig::default());
    let observer = install_raw_entry_owner_cancel(disk.path(), 16, parent.clone());
    let result = scan_data_folder(
        budget.token(),
        budget.clone(),
        vec![disk.clone()],
        disk.clone(),
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await;
    drop(observer);
    assert!(parent.is_cancelled());
    assert_eq!(budget.reason(), None, "the owner stopped independently of the cycle budget");
    let Err(ScannerError::PartialCache(partial)) = result else {
        panic!("ordinary cancellation must retain a partial cache");
    };
    assert_eq!(partial.info.scan_directory_work.len(), 1, "retain the physical directory receipt");
    let saved = serde_json::to_value(&partial.info.scan_directory_work[0]).expect("directory receipt");
    assert_eq!(saved["entries_read"], 16);
    assert!(!is_parked(disk.path().join("bucket").to_str().expect("fixture path")));
    let path = temp.path().join("checkpoint.bin");
    tokio::fs::write(&path, partial.marshal_msg().expect("serialize partial checkpoint"))
        .await
        .expect("persist partial checkpoint");
    let mut cache =
        DataUsageCache::unmarshal(&tokio::fs::read(&path).await.expect("read cold checkpoint")).expect("reload cold checkpoint");
    let identity = cache.info.scan_identity.expect("checkpoint identity");
    let source = cache.info.source.expect("checkpoint source");
    let plan = crate::DataUsageScanPlanDigest([31; 32]);
    assert_eq!(
        cache.prepare_bucket_checkpoint("bucket", 2, 1, source, plan, identity),
        crate::data_usage_define::DataUsageCachePrepareOutcome::Reused
    );
    let cold_disk = open_fixture_disk(&disk_root).await;
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &parent,
        ScannerCycleBudgetConfig {
            max_entries: Some(1),
            ..Default::default()
        },
    );
    let used_before = global_metrics().report().await.scan_checkpoint_used;
    let result = scan_data_folder(
        budget.token(),
        budget,
        vec![cold_disk.clone()],
        cold_disk.clone(),
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await;
    let Err(ScannerError::PartialCache(partial)) = result else {
        panic!("one newly charged entry must stop the cold continuation");
    };
    assert!(global_metrics().report().await.scan_checkpoint_used > used_before);
    let resumed = serde_json::to_value(&partial.info.scan_directory_work[0]).expect("resumed directory receipt");
    assert_eq!(
        resumed["entries_read"], 17,
        "the cold reader must continue after its saved native position"
    );
    assert_eq!(resumed["physical"], saved["physical"]);
    let mut cache = DataUsageCache::unmarshal(&partial.marshal_msg().expect("serialize resumed checkpoint"))
        .expect("reload resumed checkpoint");
    cache.prepare_bucket_checkpoint("bucket", 3, 2, source, plan, identity);
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, ScannerCycleBudgetConfig::default());
    let complete = scan_data_folder(
        budget.token(),
        budget,
        vec![cold_disk.clone()],
        cold_disk,
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await
    .expect("cold continuation finishes the bucket");
    let total = complete.checked_flatten("bucket").expect("complete bucket root");
    assert_eq!((total.objects, total.size), (64, 64));
    assert!(complete.info.snapshot_complete);
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
#[serial]
async fn changed_directory_listing_clears_its_physical_receipt() {
    use super::super::directory_cursor::{DirectoryScope, ScannerDirectory};

    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let cache = seed_flat_bucket(&disk_root, 16).await;
    let disk = open_fixture_disk(&disk_root).await;
    let scope = DirectoryScope::new(&disk, &cache, FolderScanMode::Namespace, None).expect("directory scope");
    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, ScannerCycleBudgetConfig::default());
    let saved = Arc::new(std::sync::Mutex::new(None));
    let path = disk_root.join("bucket");
    let mut directory =
        ScannerDirectory::open(path.to_str().expect("fixture path"), "bucket", Some(scope), budget, Some(saved.clone()))
            .await
            .expect("open physical directory");
    for _ in 0..8 {
        directory
            .peek_entry()
            .await
            .expect("read physical entry")
            .expect("directory member");
        directory.accept_entry();
    }
    directory.work().expect("indexed directory").checkpoint();
    assert!(saved.lock().expect("receipt").is_some());
    tokio::fs::rename(&path, disk_root.join("retired"))
        .await
        .expect("replace physical directory");
    tokio::fs::create_dir(&path).await.expect("create successor directory");
    let error = directory.verify_current().await.expect_err("the old listing is invalid");
    assert!(directory_cursor::is_directory_changed_io_error(&error));
    drop(directory);
    assert!(
        saved.lock().expect("receipt").is_none(),
        "an invalid listing cannot retain a resumable receipt"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial]
async fn parked_directory_relists_changed_circular_work_without_a_subtotal() {
    use super::super::directory_cursor::{DirectoryScope, ScannerDirectory, is_parked};

    let temp = tempfile::tempdir().expect("fixture directory");
    for counted in [false, true] {
        let root = temp.path().join(if counted { "counted" } else { "uncounted" });
        let mut cache = seed_flat_bucket(&root, 3).await;
        let bucket = root.join("bucket");
        if !directory_fixture_has_birth(&bucket) {
            return;
        }
        set_directory_fixture_time(&bucket, 0);
        let disk = open_fixture_disk(&root).await;
        let source = directory_cursor::physical_source(&disk, &cache.info)
            .await
            .expect("physical source");
        cache.info.scan_directory_source = Some(source.clone());
        let mut scope = DirectoryScope::new(&disk, &cache, FolderScanMode::Namespace, None).expect("directory scope");
        scope.bind_source(Some(&source));
        let parent = CancellationToken::new();
        let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, ScannerCycleBudgetConfig::default());
        let path = bucket.to_str().expect("bucket path");
        let saved = Arc::new(std::sync::Mutex::new(None));
        let mut directory = ScannerDirectory::open(path, "bucket", Some(scope), budget, Some(saved.clone()))
            .await
            .expect("open the first sweep");
        while directory.peek_entry().await.expect("enumerate directory").is_some() {
            directory.accept_entry();
        }
        let work = directory.work().expect("indexed directory");
        let name = work.next_name().expect("first child");
        work.compacted_total.objects = 1;
        work.acknowledge(&name, false, true);
        drop(directory);

        let plan = crate::DataUsageScanPlanDigest([99; 32]);
        let progress = crate::DataUsageScanProgress {
            started_plan: plan,
            requested_plan: plan,
        };
        {
            let mut receipt = saved.lock().expect("first receipt");
            *receipt = Some(
                receipt
                    .as_ref()
                    .expect("sealed directory checkpoint")
                    .restart_at_counted_child(&cache.info, progress, None)
                    .expect("start circular revalidation from the counted child"),
            );
        }
        cache.info.scan_progress = Some(progress);
        cache.info.scan_sweep_id = Some(Uuid::new_v4());
        let mut scope = DirectoryScope::new(&disk, &cache, FolderScanMode::Namespace, None).expect("revalidation scope");
        scope.bind_source(Some(&source));
        let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, ScannerCycleBudgetConfig::default());
        let mut directory = ScannerDirectory::open(path, "bucket", Some(scope.clone()), budget.clone(), Some(saved.clone()))
            .await
            .expect("open saved circular work");
        assert!(directory.continues_stream() && directory.finished_listing());
        let work = directory.work().expect("indexed directory");
        let name = work.next_name().expect("first child in circular order");
        if counted {
            work.compacted_total.objects = 1;
            work.acknowledge(&name, false, true);
        }
        budget.cancel_for_runtime();
        drop(directory);
        assert!(is_parked(path));

        let added = "late-object";
        tokio::fs::create_dir(bucket.join(added))
            .await
            .expect("change directory membership");
        set_directory_fixture_time(&bucket, 1);
        let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, ScannerCycleBudgetConfig::default());
        let mut reopened = ScannerDirectory::open(path, "bucket", Some(scope), budget, Some(saved))
            .await
            .expect("resume with changed membership");
        assert_eq!(reopened.continues_stream(), counted);
        assert_eq!(reopened.resumed_after_mutation, counted);
        if counted {
            assert_eq!(reopened.work().expect("resumed work").compacted_total.objects, 1);
        } else {
            let mut found = false;
            while let Some(entry) = reopened.peek_entry().await.expect("read fresh membership") {
                found |= entry.file_name() == added;
                reopened.accept_entry();
            }
            assert!(found, "the new member must be seen before any old subtotal was counted");
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
#[serial]
async fn parked_directory_listing_reuses_across_mixed_plan_and_refreshes_checkpoint_scope() {
    use super::super::directory_cursor::{DirectoryScope, ScannerDirectory, forget_bucket, is_parked};
    use crate::scanner_io::ScannerUsageWatchProof;
    use crate::storage_api::scanner_io::ScannerUsageWatchKnown;
    use std::collections::BTreeMap;

    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let mut cache = seed_flat_bucket(&disk_root, 16).await;
    let disk = open_fixture_disk(&disk_root).await;
    let path = disk_root.join("bucket");
    let path_str = path.to_str().expect("fixture path");
    let incarnation = cache.info.scan_identity.expect("identity").bucket_incarnation;
    let plan_1 = cache.info.scan_progress.expect("initial progress").started_plan;
    let plan_2 = crate::DataUsageScanPlanDigest([77; 32]);
    let make_watch = |revision: u64| {
        let owner = Uuid::from_u128(1);
        ScannerUsageWatchProof {
            version: 1,
            bucket: "bucket".into(),
            bucket_incarnation: incarnation,
            structure: plan_1,
            peers: BTreeMap::from([(
                owner,
                ScannerUsageWatchKnown {
                    owner_id: owner,
                    session_id: Uuid::from_u128(2),
                    watch_id: Uuid::from_u128(3 + u128::from(revision)),
                    bucket_incarnation: incarnation,
                    revision,
                    inflight: 0,
                    coverage_version: 1,
                    coverage_epoch: 1,
                    lease_remaining_ms: 600_000,
                },
            )]),
        }
    };
    let watch_1 = make_watch(1);
    let watch_2 = make_watch(2);
    assert!(watch_1.is_well_formed() && watch_2.is_well_formed());
    assert_ne!(watch_1.digest(), watch_2.digest());

    // Cycle 1: clean watched start; read 4 entries and park on runtime budget.
    cache.info.next_cycle = 1;
    cache.info.scan_usage_watch = Some(watch_1.clone());
    let scope_1 = DirectoryScope::new(&disk, &cache, FolderScanMode::Namespace, None).expect("scope 1");
    let parent_1 = CancellationToken::new();
    let budget_1 = ScannerCycleBudget::new_with_progress_tracking(&parent_1, ScannerCycleBudgetConfig::default());
    let saved_1 = Arc::new(std::sync::Mutex::new(None));
    let mut dir_1 = ScannerDirectory::open(path_str, "bucket", Some(scope_1), budget_1.clone(), Some(saved_1.clone()))
        .await
        .expect("open cycle 1");
    for _ in 0..4 {
        assert!(dir_1.peek_entry().await.expect("peek 1").is_some());
        dir_1.accept_entry();
    }
    budget_1.cancel_for_runtime();
    drop(dir_1);
    assert!(is_parked(path_str), "cycle 1 listing must park on runtime budget");
    let cp_1 = saved_1.lock().expect("slot 1").clone().expect("cycle 1 checkpoint");
    cache.info.scan_directory_work = vec![cp_1.clone()];
    assert!(cache.has_scan_position());

    // Negative fence: clean opener with a different watch must not reuse parked clean listing.
    let mut wrong_watch_cache = cache.clone();
    wrong_watch_cache.info.next_cycle = 2;
    wrong_watch_cache.info.scan_usage_watch = Some(watch_2.clone());
    let wrong_watch_scope =
        DirectoryScope::new(&disk, &wrong_watch_cache, FolderScanMode::Namespace, None).expect("wrong watch scope");
    let parent_w = CancellationToken::new();
    let budget_w = ScannerCycleBudget::new_with_progress_tracking(&parent_w, ScannerCycleBudgetConfig::default());
    let dir_wrong = ScannerDirectory::open(path_str, "bucket", Some(wrong_watch_scope), budget_w, None)
        .await
        .expect("open wrong watch");
    assert!(
        !dir_wrong.continues_stream(),
        "a clean sweep with a different watch digest must not adopt a parked clean listing"
    );
    drop(dir_wrong);

    // Negative fence: a later mixed sweep under a different watch (e.g. after
    // an earlier sweep parked on this disk and later completed on another disk
    // without clearing this disk's PARKED entry) must never hijack the stale
    // PARKED listing or skip its already-acked entries.
    for (label, cross_watch) in [("different watch_2", Some(watch_2.clone())), ("unwatched None", None)] {
        let mut repark_for_hijack = cache.clone();
        repark_for_hijack.info.scan_directory_work.clear();
        let repark_scope = DirectoryScope::new(&disk, &repark_for_hijack, FolderScanMode::Namespace, None).expect("repark scope");
        let repark_parent = CancellationToken::new();
        let repark_budget = ScannerCycleBudget::new_with_progress_tracking(&repark_parent, ScannerCycleBudgetConfig::default());
        let mut repark_dir = ScannerDirectory::open(path_str, "bucket", Some(repark_scope), repark_budget.clone(), None)
            .await
            .expect("repark cycle 1");
        for _ in 0..4 {
            assert!(repark_dir.peek_entry().await.expect("peek repark").is_some());
            repark_dir.accept_entry();
        }
        repark_budget.cancel_for_runtime();
        drop(repark_dir);
        assert!(is_parked(path_str), "stale watch_1 listing must be parked before {label}");

        let mut cross_mixed = cache.clone();
        cross_mixed.info.next_cycle = 2;
        cross_mixed.info.scan_progress = Some(crate::DataUsageScanProgress {
            started_plan: plan_1,
            requested_plan: plan_2,
        });
        cross_mixed.info.scan_usage_watch = cross_watch;
        cross_mixed.info.scan_directory_work.clear();
        cross_mixed.info.scan_resume_after = Some("bucket/0003".to_string());
        let cross_scope = DirectoryScope::new(&disk, &cross_mixed, FolderScanMode::Namespace, None).expect("cross mixed scope");
        let cross_parent = CancellationToken::new();
        let cross_budget = ScannerCycleBudget::new_with_progress_tracking(&cross_parent, ScannerCycleBudgetConfig::default());
        let mut dir_cross = ScannerDirectory::open(path_str, "bucket", Some(cross_scope), cross_budget, None)
            .await
            .expect("open cross-watch mixed");
        assert!(
            !dir_cross.continues_stream(),
            "mixed sweep with {label} must not adopt a stale parked listing from watch_1"
        );
        let mut full_entries = 0usize;
        while dir_cross.peek_entry().await.expect("peek cross-watch mixed").is_some() {
            dir_cross.accept_entry();
            full_entries += 1;
        }
        assert_eq!(
            full_entries, 16,
            "cross-watch mixed sweep ({label}) must read all 16 entries without skipping"
        );
    }

    // Re-park cycle 1 cleanly before verifying clean -> mixed reuse + recorder scope refresh.
    let mut repark_cache = cache.clone();
    repark_cache.info.scan_directory_work.clear();
    let scope_1b = DirectoryScope::new(&disk, &repark_cache, FolderScanMode::Namespace, None).expect("scope 1b");
    let parent_1b = CancellationToken::new();
    let budget_1b = ScannerCycleBudget::new_with_progress_tracking(&parent_1b, ScannerCycleBudgetConfig::default());
    let saved_1b = Arc::new(std::sync::Mutex::new(None));
    let mut dir_1b = ScannerDirectory::open(path_str, "bucket", Some(scope_1b), budget_1b.clone(), Some(saved_1b.clone()))
        .await
        .expect("reopen cycle 1");
    for _ in 0..4 {
        assert!(dir_1b.peek_entry().await.expect("peek 1b").is_some());
        dir_1b.accept_entry();
    }
    budget_1b.cancel_for_runtime();
    drop(dir_1b);
    let cp_1b = saved_1b.lock().expect("slot 1b").clone().expect("cycle 1b checkpoint");

    // Cycle 2: mixed coverage (plan_1 -> plan_2, keeping starting watch_1 per
    // io_cache.rs:1846-1848) must reuse PARKED listing and refresh recorder.scope
    // so the saved checkpoint is signed with mixed scope under watch_1.
    let mut mixed_cache = cache.clone();
    mixed_cache.info.next_cycle = 2;
    mixed_cache.info.scan_progress = Some(crate::DataUsageScanProgress {
        started_plan: plan_1,
        requested_plan: plan_2,
    });
    mixed_cache.info.scan_usage_watch = Some(watch_1.clone());
    mixed_cache.info.scan_directory_work = vec![cp_1b.clone()];
    let mixed_cache = DataUsageCache::unmarshal(&mixed_cache.marshal_msg().expect("encode handoff cache"))
        .expect("decode handoff cache with its sweep identity");
    let scope_2 = DirectoryScope::new(&disk, &mixed_cache, FolderScanMode::Namespace, None).expect("scope 2");
    let parent_2 = CancellationToken::new();
    let budget_2 = ScannerCycleBudget::new_with_progress_tracking(&parent_2, ScannerCycleBudgetConfig::default());
    let saved_2 = Arc::new(std::sync::Mutex::new(Some(cp_1b)));
    let mut dir_2 = ScannerDirectory::open(path_str, "bucket", Some(scope_2), budget_2.clone(), Some(saved_2.clone()))
        .await
        .expect("open cycle 2");
    assert!(
        dir_2.continues_stream(),
        "clean -> mixed transition with the same started_plan and starting watch must reuse the parked listing"
    );
    for _ in 0..4 {
        assert!(dir_2.peek_entry().await.expect("peek 2").is_some());
        dir_2.accept_entry();
    }
    budget_2.cancel_for_runtime();
    drop(dir_2);
    assert!(is_parked(path_str), "cycle 2 listing must re-park on runtime budget");
    let cp_2 = saved_2.lock().expect("slot 2").clone().expect("cycle 2 refreshed checkpoint");

    // Negative fence: a clean sweep cannot adopt a parked mixed listing.
    let mut clean_after_mixed = mixed_cache.clone();
    clean_after_mixed.info.next_cycle = 3;
    clean_after_mixed.info.scan_progress = Some(crate::DataUsageScanProgress {
        started_plan: plan_1,
        requested_plan: plan_1,
    });
    clean_after_mixed.info.scan_usage_watch = Some(watch_1.clone());
    let clean_scope = DirectoryScope::new(&disk, &clean_after_mixed, FolderScanMode::Namespace, None).expect("clean scope");
    let parent_c = CancellationToken::new();
    let budget_c = ScannerCycleBudget::new_with_progress_tracking(&parent_c, ScannerCycleBudgetConfig::default());
    let dir_clean = ScannerDirectory::open(path_str, "bucket", Some(clean_scope), budget_c, None)
        .await
        .expect("open clean after mixed");
    assert!(!dir_clean.continues_stream(), "a clean sweep must never adopt a parked mixed listing");
    drop(dir_clean);

    // Negative fence (cold restore without PARKED): a mixed sweep with a different
    // watch_2 must not adopt cp_2 saved under watch_1.
    let mut cross_cold_cache = mixed_cache.clone();
    cross_cold_cache.info.next_cycle = 3;
    cross_cold_cache.info.scan_usage_watch = Some(watch_2);
    cross_cold_cache.info.scan_directory_work = vec![cp_2.clone()];
    forget_bucket(&mixed_cache.info);
    assert!(!is_parked(path_str));
    let cross_cold_scope =
        DirectoryScope::new(&disk, &cross_cold_cache, FolderScanMode::Namespace, None).expect("cross cold scope");
    let cross_cold_parent = CancellationToken::new();
    let cross_cold_budget =
        ScannerCycleBudget::new_with_progress_tracking(&cross_cold_parent, ScannerCycleBudgetConfig::default());
    let dir_cross_cold = ScannerDirectory::open(
        path_str,
        "bucket",
        Some(cross_cold_scope),
        cross_cold_budget,
        Some(Arc::new(std::sync::Mutex::new(Some(cp_2.clone())))),
    )
    .await
    .expect("cold open cross-watch mixed");
    assert!(
        !dir_cross_cold.continues_stream(),
        "cold restore must reject a mixed checkpoint saved under a different usage watch"
    );
    drop(dir_cross_cold);

    // Cycle 3 (cold restore without PARKED): mixed sweep keeping starting watch_1 adopts cp_2
    // saved by the reused recorder and finishes the remaining 8 entries without restarting.
    let mut cycle_3_cache = mixed_cache.clone();
    cycle_3_cache.info.next_cycle = 3;
    cycle_3_cache.info.scan_usage_watch = Some(watch_1);
    cycle_3_cache.info.scan_directory_work = vec![cp_2.clone()];
    forget_bucket(&cycle_3_cache.info);
    assert!(!is_parked(path_str));
    let scope_3 = DirectoryScope::new(&disk, &cycle_3_cache, FolderScanMode::Namespace, None).expect("scope 3");
    let parent_3 = CancellationToken::new();
    let budget_3 = ScannerCycleBudget::new_with_progress_tracking(&parent_3, ScannerCycleBudgetConfig::default());
    let saved_3 = Arc::new(std::sync::Mutex::new(Some(cp_2)));
    let mut dir_3 = ScannerDirectory::open(path_str, "bucket", Some(scope_3), budget_3, Some(saved_3))
        .await
        .expect("cold open cycle 3");
    assert!(
        dir_3.continues_stream(),
        "cold restore must adopt the mixed checkpoint whose recorder.scope was refreshed on parked reuse"
    );
    let mut remaining = 0usize;
    while dir_3.peek_entry().await.expect("peek 3").is_some() {
        dir_3.accept_entry();
        remaining += 1;
    }
    assert_eq!(remaining, 8, "cycle 3 must read only the remaining 8 of 16 entries");
    assert_eq!(dir_3.folder_count(), Some(16));
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn insert_after_eof(root: &std::path::Path, key: &str) -> Box<dyn FnOnce() + Send> {
    let object = root.join("bucket").join(key);
    let metadata = metadata_for_object_version("bucket", key, Some(Uuid::from_u128(999)));
    Box::new(move || {
        std::fs::create_dir(&object).expect("create concurrent object");
        std::fs::write(object.join(STORAGE_FORMAT_FILE), metadata).expect("commit concurrent object");
    })
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
#[serial]
async fn live_root_mutation_during_traversal_records_uncertified_observation() {
    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let mut cache = seed_flat_bucket(&disk_root, 16).await;
    // Seed an old-cache child that is absent on disk; live mutation must skip
    // AbandonedFolders healing on the concurrently mutated bucket root.
    cache.replace(
        "bucket/stale-abandoned-child",
        "bucket",
        DataUsageEntry {
            objects: 1,
            size: 1,
            ..Default::default()
        },
    );
    let source = cache.info.source.expect("fixture source");
    let identity = cache.info.scan_identity.expect("fixture identity");
    let plan = crate::DataUsageScanPlanDigest([31; 32]);
    let result = BEFORE_VERIFY_CURRENT_HOOK
        .scope(
            std::cell::RefCell::new(Some(("bucket".to_owned(), insert_after_eof(&disk_root, "live-mpu-object")))),
            scan_one_restart_round(&disk_root, cache, Default::default()),
        )
        .await;
    assert!(!result.finished);
    let partial = result.outcome;
    assert!(
        !partial.info.snapshot_complete,
        "a traversal whose directory changed mid-walk must never certify snapshot_complete"
    );
    assert!(
        partial.info.scan_plan_digest.is_none(),
        "an uncertified mutated sweep must require a fresh verification pass"
    );
    let observation = partial
        .completed_bucket_observation()
        .expect("a change after EOF must record an uncertified observation");
    assert_eq!((observation.entry.objects, observation.entry.size), (16, 16));
    assert_ne!(
        observation.started_plan, observation.requested_plan,
        "recorded observation must carry mixed/unverified plan provenance"
    );

    // Next quiet cycle without concurrent directory writes must re-verify from
    // the beginning, count the newly committed object (17 total), certify, and
    // clear the companion observation.
    let mut next_cache = partial;
    assert_eq!(
        next_cache.prepare_bucket_checkpoint("bucket", 2, 0, source, plan, identity),
        crate::data_usage_define::DataUsageCachePrepareOutcome::Reset,
        "an uncertified completed observation must start a clean verification pass from scratch"
    );
    assert!(
        next_cache.completed_bucket_observation().is_some(),
        "preparing the clean verification pass must retain the recorded companion observation"
    );
    let result = scan_one_restart_round(&disk_root, next_cache, Default::default()).await;
    assert!(result.finished, "quiet follow-up pass must certify");
    let complete = result.outcome;
    let total = complete.checked_flatten("bucket").expect("certified bucket root");
    assert_eq!((total.objects, total.size), (17, 17));
    assert!(complete.info.snapshot_complete);
    assert!(
        complete.completed_bucket_observation().is_none(),
        "certifying the bucket must clear the temporary companion observation"
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
#[serial]
async fn compacted_child_directory_mutation_isolates_without_hard_bucket_failure() {
    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let cache = seed_flat_bucket(&disk_root, 4).await;
    // Create a nested prefix child under a pre-compacted root entry so queue_walk
    // propagates the unfinished listing to scan_data_folder.
    let nested_meta = metadata_for_object_version("bucket", "stream/seg-0001", Some(Uuid::from_u128(501)));
    write_test_object_metadata_bytes(&disk_root, "bucket", "stream/seg-0001", &nested_meta).await;

    let source = cache.info.source.expect("fixture source");
    let identity = cache.info.scan_identity.expect("fixture identity");
    let plan = crate::DataUsageScanPlanDigest([31; 32]);
    let prior = BEFORE_VERIFY_CURRENT_HOOK
        .scope(
            std::cell::RefCell::new(Some(("bucket".to_owned(), insert_after_eof(&disk_root, "late")))),
            scan_one_restart_round(&disk_root, cache, Default::default()),
        )
        .await;
    assert!(!prior.finished);
    let mut resumed = prior.outcome;
    let observed_at = resumed
        .completed_bucket_observation()
        .expect("prior observation")
        .completed_at;
    resumed.prepare_bucket_checkpoint("bucket", 2, 0, source, plan, identity);
    resumed.replace(
        "bucket",
        "",
        DataUsageEntry {
            compacted: true,
            ..Default::default()
        },
    );

    let result = FORCED_UNFINISHED_FOLDER
        .scope(
            std::cell::RefCell::new(Some("bucket/stream".to_owned())),
            scan_one_restart_round(&disk_root, resumed, Default::default()),
        )
        .await;
    assert!(!result.finished);
    let partial = result.outcome;
    assert!(!partial.info.snapshot_complete);
    assert!(partial.info.scan_plan_digest.is_none());
    assert!(!partial.has_scan_position());
    assert_eq!(
        partial
            .completed_bucket_observation()
            .expect("retained observation")
            .completed_at,
        observed_at,
        "prior valid bucket observation must remain available across transient directory churn"
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
#[serial]
async fn multi_quantum_resume_preserves_live_directory_mutation_taint_across_budget_split() {
    assert_live_directory_mutation_across_budget_split(false).await;
    super::super::TEST_FORCE_COMPACTION_WIDTH
        .scope(2, assert_live_directory_mutation_across_budget_split(false))
        .await;
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
#[serial]
async fn failed_partial_save_cannot_certify_a_parked_compacted_subtotal() {
    super::super::TEST_FORCE_COMPACTION_WIDTH
        .scope(2, assert_live_directory_mutation_across_budget_split(true))
        .await;
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
async fn assert_live_directory_mutation_across_budget_split(discard_partial: bool) {
    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let cache = seed_flat_bucket(&disk_root, 0).await;
    for prefix in ["a", "b"] {
        for idx in 0..8u128 {
            let key = format!("{prefix}/obj-{idx:02}");
            let meta = metadata_for_object_version("bucket", &key, Some(Uuid::from_u128(1000 + idx)));
            write_test_object_metadata_bytes(&disk_root, "bucket", &key, &meta).await;
        }
    }

    let source = cache.info.source.expect("fixture source");
    let plan = crate::DataUsageScanPlanDigest([31; 32]);
    let mut identity = cache.info.scan_identity.expect("fixture identity");
    let disk = open_fixture_disk(&disk_root).await;

    // Quantum 1 stops mid-way inside child prefix `bucket/a` so `bucket/a` has a saved
    // resume cursor / parked directory scope on Quantum 2.
    let parent1 = CancellationToken::new();
    let budget1 = ScannerCycleBudget::new_with_progress_tracking(
        &parent1,
        ScannerCycleBudgetConfig {
            max_objects: Some(3),
            ..Default::default()
        },
    );
    let Err(ScannerError::PartialCache(q1_partial)) = scan_data_folder(
        budget1.token(),
        budget1,
        vec![disk.clone()],
        disk.clone(),
        cache,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await
    else {
        panic!("Quantum 1 must stop mid-prefix inside bucket/a");
    };
    assert!(q1_partial.has_scan_position());
    assert_eq!(q1_partial.info.scan_progress.expect("initial plan").started_plan, plan);

    // Match the runtime tier registry generation stamped by `scan_data_folder` (just like
    // production `prepare_bucket_checkpoint_with_coverage` does across quanta).
    if let Some(tier_gen) = q1_partial.info.tier_registry_generation {
        identity.tier_registry_generation = tier_gen;
    }

    // Quantum 2 resumes `bucket/a` (which now opens an indexed `DirectoryScope`), mutates
    // `bucket/a` right before its post-EOF `verify_current()`, commits `bucket/a` and advances
    // `coverage_frontier`, then hits budget stop inside sibling `bucket/b`.
    let mut q2_input = DataUsageCache::unmarshal(&q1_partial.marshal_msg().expect("marshal q1")).expect("unmarshal q1");
    q2_input.info.scan_identity = Some(identity);
    assert_eq!(
        q2_input.prepare_bucket_checkpoint("bucket", 1, 0, source, plan, identity),
        crate::data_usage_define::DataUsageCachePrepareOutcome::Reused
    );
    let clean_retry = discard_partial.then(|| q2_input.clone());
    let live_meta = metadata_for_object_version("bucket", "a/live-obj-99", Some(Uuid::from_u128(1999)));
    let disk_root_for_hook = disk_root.clone();
    let hook: Box<dyn FnOnce() + Send> = Box::new(move || {
        let obj_dir = disk_root_for_hook.join("bucket").join("a").join("live-obj-99");
        std::fs::create_dir_all(&obj_dir).expect("create concurrent object in a/");
        std::fs::write(obj_dir.join(STORAGE_FORMAT_FILE), &live_meta).expect("write concurrent metadata");
    });

    let parent2 = CancellationToken::new();
    let budget2 = ScannerCycleBudget::new_with_progress_tracking(
        &parent2,
        ScannerCycleBudgetConfig {
            max_objects: Some(10),
            ..Default::default()
        },
    );
    let q2_res = BEFORE_VERIFY_CURRENT_HOOK
        .scope(
            std::cell::RefCell::new(Some(("bucket/a".to_owned(), hook))),
            scan_data_folder(
                budget2.token(),
                budget2,
                vec![disk.clone()],
                disk.clone(),
                q2_input,
                None,
                HealScanMode::Normal,
                SCANNER_SLEEPER.clone(),
            ),
        )
        .await;

    let Err(ScannerError::PartialCache(q2_partial)) = q2_res else {
        panic!("Quantum 2 must exit with PartialCache after sibling budget split: {q2_res:?}");
    };
    assert!(
        q2_partial.has_scan_position(),
        "Quantum 2 must persist a durable resume position after completing child a/"
    );
    // Read just the fields understood by a pre-upgrade scanner. An additive
    // marker alone cannot prevent those readers from certifying a stale prefix.
    #[derive(serde::Deserialize)]
    struct LegacyInfo {
        scan_progress: crate::DataUsageScanProgress,
    }
    let legacy: LegacyInfo = rmp_serde::from_slice(&rmp_serde::to_vec(&q2_partial.info).expect("encode checkpoint info"))
        .expect("legacy checkpoint info");
    assert_ne!(legacy.scan_progress.started_plan, plan);
    assert_eq!(legacy.scan_progress.requested_plan, plan);

    if let Some(retry) = clean_retry {
        use super::super::directory_cursor::{DirectoryScope, ScannerDirectory, is_parked};

        let root = disk_root.join("bucket");
        let path = root.to_str().expect("bucket path");
        assert!(is_parked(path));
        assert!(
            q2_partial
                .info
                .scan_directory_work
                .iter()
                .any(|work| work.covers_bound_path(&q2_partial.info, "bucket/a")),
            "the compacted ancestor must have accepted the changed child before stopping"
        );
        // Q2 was not published: the only durable state authorized for this
        // retry is the clean Q1 receipt. Test the memory gate without a cold
        // fallback, which otherwise can mask adoption of the stale subtotal.
        let mut scope = DirectoryScope::new(&disk, &retry, FolderScanMode::Namespace, None).expect("clean retry scope");
        scope.bind_source(retry.info.scan_directory_source.as_deref());
        let budget =
            ScannerCycleBudget::new_with_progress_tracking(&CancellationToken::new(), ScannerCycleBudgetConfig::default());
        let directory = ScannerDirectory::open(path, "bucket", Some(scope), budget, None)
            .await
            .expect("open ancestor against the prior cache");
        assert!(!directory.continues_stream(), "a clean retry must not adopt Q2's parked subtotal");
        drop(directory);

        let scan = |input| {
            let budget =
                ScannerCycleBudget::new_with_progress_tracking(&CancellationToken::new(), ScannerCycleBudgetConfig::default());
            scan_data_folder(
                budget.token(),
                budget,
                vec![disk.clone()],
                disk.clone(),
                input,
                None,
                HealScanMode::Normal,
                SCANNER_SLEEPER.clone(),
            )
        };
        let complete = match scan(retry).await {
            Ok(complete) => complete,
            Err(ScannerError::PartialCache(mut partial)) => {
                assert!(!partial.info.snapshot_complete);
                partial.prepare_bucket_checkpoint("bucket", 2, 0, source, plan, identity);
                scan(*partial).await.expect("quiet verification after the retry")
            }
            Err(error) => panic!("retry from clean cache failed: {error}"),
        };
        assert!(complete.info.snapshot_complete);
        let total = complete.checked_flatten("bucket").expect("certified root");
        assert_eq!((total.objects, total.size), (17, 17));
        return;
    }

    // Quantum 3 round-trips through on-disk MessagePack serialization and resumes in the
    // SAME cycle with ZERO further mutations; it reuses cached `bucket/a` and finishes `bucket/b`.
    let mut q3_input = DataUsageCache::unmarshal(&q2_partial.marshal_msg().expect("marshal q2")).expect("unmarshal q2");
    assert_eq!(q3_input.info.scan_progress, Some(legacy.scan_progress));
    assert_eq!(
        q3_input.prepare_bucket_checkpoint("bucket", 1, 0, source, plan, identity),
        crate::data_usage_define::DataUsageCachePrepareOutcome::Reused,
        "Quantum 3 must reuse Quantum 2's checkpoint in the same cycle"
    );
    assert_eq!(q3_input.info.scan_progress, Some(legacy.scan_progress));

    let parent3 = CancellationToken::new();
    let budget3 = ScannerCycleBudget::new_with_progress_tracking(&parent3, ScannerCycleBudgetConfig::default());
    let q3_res = scan_data_folder(
        budget3.token(),
        budget3,
        vec![disk.clone()],
        disk.clone(),
        q3_input,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await;

    let Err(ScannerError::PartialCache(q3_partial)) = q3_res else {
        panic!("Quantum 3 resuming a mutated Quantum 2 checkpoint MUST NOT falsely certify snapshot_complete: {q3_res:?}");
    };
    assert!(!q3_partial.info.snapshot_complete);
    assert_eq!(q3_partial.info.scan_progress.expect("fresh sweep").started_plan, plan);
    assert!(!q3_partial.has_scan_position());
    assert!(q3_partial.info.scan_observation_recorded_this_turn);
    assert_eq!(
        q3_partial
            .completed_bucket_observation()
            .expect("mixed observation")
            .entry
            .objects,
        16
    );

    // Quantum 4 starts fresh from scratch with no mutations and certifies all 17 objects (8 + 1 + 8).
    let mut q4_input = DataUsageCache::unmarshal(&q3_partial.marshal_msg().expect("marshal q3")).expect("unmarshal q3");
    assert_eq!(
        q4_input.prepare_bucket_checkpoint("bucket", 2, 0, source, plan, identity),
        crate::data_usage_define::DataUsageCachePrepareOutcome::Reused
    );
    assert!(
        !q4_input.has_scan_position(),
        "Quantum 4 must start a fresh full verification pass from the beginning"
    );
    assert_eq!(
        q4_input.info.scan_progress.map(|p| (p.started_plan, p.requested_plan)),
        Some((plan, plan))
    );
    let parent4 = CancellationToken::new();
    let budget4 = ScannerCycleBudget::new_with_progress_tracking(&parent4, ScannerCycleBudgetConfig::default());
    let certified = scan_data_folder(
        budget4.token(),
        budget4,
        vec![disk.clone()],
        disk,
        q4_input,
        None,
        HealScanMode::Normal,
        SCANNER_SLEEPER.clone(),
    )
    .await
    .expect("quiet verification pass after mutated multi-quantum sweep must certify");
    assert!(certified.info.snapshot_complete);
    let total = certified.checked_flatten("bucket").expect("certified root");
    assert_eq!((total.objects, total.size), (17, 17));
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
#[serial]
async fn live_directory_mutation_preserves_unseen_failed_objects_and_size_reconciliation_debt() {
    let temp = tempfile::tempdir().expect("fixture directory");
    let disk_root = temp.path().join("disk");
    let mut cache = seed_flat_bucket(&disk_root, 4).await;
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("unix clock")
        .as_secs();
    cache
        .info
        .failed_objects
        .insert("bucket/unseen-failed-obj".to_owned(), now_secs);
    cache.info.size_reconciliation.insert(
        "bucket/unseen-reconcile-obj".to_owned(),
        crate::data_usage_define::SizeReconciliationEntry {
            key: "bucket/unseen-reconcile-obj".to_owned(),
            bucket: "bucket".to_owned(),
            object: "unseen-reconcile-obj".to_owned(),
            reason: "untrusted_logical_size".to_owned(),
            first_seen: now_secs,
            attempts: 1,
            ..Default::default()
        },
    );
    let disk = open_fixture_disk(&disk_root).await;

    let hook: Box<dyn FnOnce() + Send> = Box::new({
        let bucket_dir = disk_root.join("bucket");
        move || {
            let marker = bucket_dir.join(".rustfs-touch-debt-probe");
            std::fs::write(&marker, b"x").expect("touch marker");
            std::fs::remove_file(&marker).expect("remove marker");
        }
    });

    let parent = CancellationToken::new();
    let budget = ScannerCycleBudget::new_with_progress_tracking(&parent, ScannerCycleBudgetConfig::default());
    let result = BEFORE_VERIFY_CURRENT_HOOK
        .scope(
            std::cell::RefCell::new(Some(("bucket".to_owned(), hook))),
            scan_data_folder(
                budget.token(),
                budget,
                vec![disk.clone()],
                disk,
                cache,
                None,
                HealScanMode::Normal,
                SCANNER_SLEEPER.clone(),
            ),
        )
        .await;

    let Err(ScannerError::PartialCache(partial)) = result else {
        panic!("mutated sweep with pre-existing debt must return PartialCache: {result:?}");
    };
    assert!(!partial.info.snapshot_complete);
    assert!(
        partial.info.failed_objects.contains_key("bucket/unseen-failed-obj"),
        "a mutated sweep must never prune unseen failed_objects debt"
    );
    assert!(
        partial.info.size_reconciliation.contains_key("bucket/unseen-reconcile-obj"),
        "a mutated sweep must never prune unseen size_reconciliation debt"
    );
    assert!(
        partial.completed_bucket_observation().is_none(),
        "a mutated sweep carrying unresolved debt must not record a clean observation"
    );
    assert!(!partial.info.scan_observation_recorded_this_turn);
}

#[test]
fn typed_directory_changed_error_distinguishes_raw_interrupted() {
    let typed = directory_cursor::directory_changed_io_error("scanner directory changed during traversal");
    assert_eq!(typed.kind(), std::io::ErrorKind::Interrupted);
    assert!(directory_cursor::is_directory_changed_io_error(&typed));

    let raw_eintr = std::io::Error::new(std::io::ErrorKind::Interrupted, "EINTR");
    assert!(!directory_cursor::is_directory_changed_io_error(&raw_eintr));

    let bare_interrupted = std::io::Error::from(std::io::ErrorKind::Interrupted);
    assert!(!directory_cursor::is_directory_changed_io_error(&bare_interrupted));
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod live_mutation {
    use super::*;

    async fn fixture(root: &std::path::Path) -> DataUsageCache {
        let mut cache = seed_flat_bucket(root, 4).await;
        let tier = runtime_tier_registry_for_cycle(1, 0).await;
        cache
            .info
            .scan_identity
            .as_mut()
            .expect("fixture identity")
            .tier_registry_generation = tier.generation;
        cache.info.tier_registry_generation = Some(tier.generation);
        cache
    }

    fn resume(cache: &mut DataUsageCache, cycle: u64, plan: crate::DataUsageScanPlanDigest) {
        let identity = cache.info.scan_identity.expect("fixture identity");
        let source = cache.info.source.expect("fixture source");
        assert_eq!(
            cache.prepare_bucket_checkpoint("bucket", cycle, 0, source, plan, identity),
            crate::data_usage_define::DataUsageCachePrepareOutcome::Reused
        );
        crate::scanner_io::bind_usage_watch_to_checkpoint(cache, None, plan);
    }

    #[tokio::test]
    #[serial]
    async fn mutated_prefix_stays_uncertified_across_replica_handoff_and_compacted_resume() {
        check_mutated_prefix(1, crate::DataUsageScanPlanDigest([31; 32])).await;
    }

    #[tokio::test]
    #[serial]
    async fn cross_cycle_mutation_preserves_durable_progress_under_a_new_requested_plan() {
        check_mutated_prefix(2, crate::DataUsageScanPlanDigest([42; 32])).await;
    }

    #[tokio::test]
    #[serial]
    async fn first_live_mutation_after_clean_replica_handoff_preserves_dormant_source_and_progress() {
        for (cycle, plan) in [
            (1, crate::DataUsageScanPlanDigest([31; 32])),
            (2, crate::DataUsageScanPlanDigest([42; 32])),
        ] {
            check_first_mutation_after_clean_replica_handoff(cycle, plan).await;
        }
    }

    async fn check_first_mutation_after_clean_replica_handoff(cycle: u64, plan: crate::DataUsageScanPlanDigest) {
        let temp = tempfile::tempdir().expect("fixture");
        let root = temp.path().join("disk");
        let peer = temp.path().join("peer");
        let cache = fixture(&root).await;
        populate_first_prefix(&root).await;
        seed_flat_bucket(&peer, 4).await;
        populate_first_prefix(&peer).await;

        let initial_plan = cache.info.scan_progress.expect("initial plan").started_plan;

        // Quantum 1 (Replica A): complete `bucket/aaa` (10 objects) cleanly with zero
        // mutations, then stop on budget in a later root entry so `bucket/aaa` is sealed.
        let first_a = scan_one_replica_round(
            &root,
            Some(&peer),
            cache,
            ScannerCycleBudgetConfig {
                max_objects: Some(11),
                ..Default::default()
            },
        )
        .await;
        assert!(!first_a.finished);
        let mut cache = first_a.outcome;
        assert!(
            cache
                .validated_scan_frontier()
                .is_some_and(|through| scan_frontier_covers_path("bucket/aaa", through)),
            "Replica A must hold a clean coverage frontier covering bucket/aaa"
        );
        assert!(cache.info.scan_mutation_origin.is_none());
        let original = cache.info.scan_directory_source.clone().expect("Replica A source");

        // Quantum 2 (Replica B): hand off cleanly to `peer` (parking Replica A's linked
        // `SourceTree` in `scan_source_trees[original]`) and pause mid-enumeration inside
        // `peer`'s `bucket/aaa` so `peer` owns an active directory stamp.
        resume(&mut cache, 1, initial_plan);
        let first_b = scan_one_replica_round(
            &peer,
            Some(&root),
            cache,
            ScannerCycleBudgetConfig {
                max_entries: Some(12),
                ..Default::default()
            },
        )
        .await;
        assert!(!first_b.finished);
        cache = first_b.outcome;
        assert!(cache.info.scan_source_trees.contains_key(&original));
        assert!(cache.raw_enumeration_page_index_for_parent("bucket/aaa").is_some());
        assert_eq!(cache.info.scan_progress.expect("clean handoff").started_plan, initial_plan);

        // Quantum 3 (Replica B): resume on `peer` (same-cycle or cross-cycle), trigger the
        // FIRST post-EOF live mutation in `bucket/aaa` across both replicas, and hit budget
        // stop in a sibling. Replica A's dormant `SourceTree` must be downgraded (not cleared)
        // and `durable_scan_progress().advanced_from(&before)` must hold.
        resume(&mut cache, cycle, plan);
        let before = cache.durable_scan_progress();
        let mut dropped_dormant = cache.clone();
        dropped_dormant.info.scan_source_trees.remove(&original);
        assert!(
            !dropped_dormant.durable_scan_progress().advanced_from(&before),
            "before mutation, dropping Replica A from scan_source_trees must fail advanced_from"
        );

        let peer_disk = open_fixture_disk(&peer).await;
        let root_disk = open_fixture_disk(&root).await;
        let owner = CancellationToken::new();
        let budget = ScannerCycleBudget::new_with_progress_tracking(
            &owner,
            ScannerCycleBudgetConfig {
                max_objects: Some(12),
                ..Default::default()
            },
        );
        let (tx, mut rx) = mpsc::channel(32);
        let force = crate::scanner_io::tests::checkpoint_retry::force("bucket", 1);
        let mutate_peer = insert_after_eof(&peer, "aaa/late");
        let mutate_root = insert_after_eof(&root, "aaa/late");
        let hook: Box<dyn FnOnce() + Send> = Box::new(move || {
            mutate_peer();
            mutate_root();
        });
        let mutated_b = BEFORE_VERIFY_CURRENT_HOOK
            .scope(
                std::cell::RefCell::new(Some(("bucket/aaa".to_owned(), hook))),
                scan_data_folder_scoped(
                    budget.token(),
                    budget,
                    vec![peer_disk.clone(), root_disk],
                    peer_disk,
                    cache,
                    None,
                    HealScanMode::Normal,
                    SCANNER_SLEEPER.clone(),
                    None,
                    Some(tx),
                    None,
                ),
            )
            .await;
        drop(force);
        let Err(ScannerError::PartialCache(partial)) = mutated_b else {
            panic!("expected a budget checkpoint on Replica B after first live mutation");
        };
        let mut cache = DataUsageCache::unmarshal(&partial.marshal_msg().expect("save checkpoint")).expect("reload checkpoint");
        let progress = cache.info.scan_progress.expect("downgraded sweep");
        assert_eq!(progress.started_plan, initial_plan.unverified_after_mutation());
        assert_eq!(progress.requested_plan, plan);
        assert_eq!(cache.info.scan_mutation_origin, Some(initial_plan));
        assert!(
            cache.info.scan_source_trees.contains_key(&original),
            "first live mutation on Replica B must downgrade and retain Replica A's parked SourceTree"
        );
        assert!(
            cache.durable_scan_progress().advanced_from(&before),
            "first live mutation after clean replica handoff lost durable progress on cycle {cycle}"
        );

        let mut saw_periodic = false;
        while let Ok(periodic) = rx.try_recv() {
            if periodic.info.scan_progress == Some(progress) {
                assert!(
                    periodic.info.scan_source_trees.contains_key(&original),
                    "periodic checkpoint after first mutation must retain downgraded dormant SourceTree"
                );
                assert!(periodic.durable_scan_progress().advanced_from(&before));
                saw_periodic = true;
            }
        }
        assert!(saw_periodic, "expected periodic checkpoint after first live mutation on Replica B");

        // Quantum 4 (Replica A): hand back to Replica A. It must reuse its downgraded
        // 10-object `bucket/aaa` frontier (observing 14 objects rather than recounting 15),
        // refuse to certify `snapshot_complete`, and record the 14-object mixed observation.
        resume(&mut cache, cycle, plan);
        let tail = scan_one_replica_round(&root, Some(&peer), cache, Default::default()).await;
        assert!(!tail.finished && !tail.outcome.info.snapshot_complete);
        let mut cache = tail.outcome;
        assert_eq!(
            cache.completed_bucket_observation().expect("mixed observation").entry.objects,
            14,
            "Replica A must reuse its parked 10-object aaa/ coverage + 4 root objects"
        );
        assert!(!cache.has_scan_position());
        assert!(cache.info.scan_mutation_origin.is_none());

        // Quantum 5 (Replica A): clean verification pass from scratch counts all 15 objects and certifies.
        resume(&mut cache, cycle, plan);
        let clean = scan_one_restart_round(&root, cache, Default::default()).await;
        assert!(clean.finished && clean.outcome.info.snapshot_complete);
        assert_eq!(clean.outcome.checked_flatten("bucket").expect("clean root").objects, 15);
        assert!(clean.outcome.completed_bucket_observation().is_none());
    }

    async fn check_mutated_prefix(cycle: u64, plan: crate::DataUsageScanPlanDigest) {
        for compacted in [false, true] {
            let width = if compacted { 5 } else { usize::MAX };
            super::super::super::TEST_FORCE_COMPACTION_WIDTH
                .scope(width, check_resumed_prefix(compacted, cycle, plan))
                .await;
        }
    }

    async fn check_resumed_prefix(compacted: bool, cycle: u64, plan: crate::DataUsageScanPlanDigest) {
        let temp = tempfile::tempdir().expect("fixture");
        let root = temp.path().join("disk");
        let cache = fixture(&root).await;
        populate_first_prefix(&root).await;
        // Interrupt enumeration inside the first prefix so it owns a directory stamp.
        let first = scan_one_restart_round(
            &root,
            cache,
            ScannerCycleBudgetConfig {
                max_entries: Some(12),
                ..Default::default()
            },
        )
        .await;
        assert!(!first.finished);
        let mut cache = first.outcome;
        let started = cache.info.scan_progress.expect("initial plan").started_plan;
        resume(&mut cache, cycle, plan);
        let resumed = cache.info.scan_progress.expect("resumed plan");
        assert_eq!((resumed.started_plan, resumed.requested_plan), (started, plan));
        assert_eq!(started != plan, cycle != 1);
        assert!(cache.raw_enumeration_page_index_for_parent("bucket/aaa").is_some());
        let before = cache.durable_scan_progress();

        // Change the prefix after EOF, then exhaust the budget in a later sibling.
        let disk = open_fixture_disk(&root).await;
        let owner = CancellationToken::new();
        let budget = ScannerCycleBudget::new_with_progress_tracking(
            &owner,
            ScannerCycleBudgetConfig {
                max_objects: Some(12),
                ..Default::default()
            },
        );
        let (tx, mut rx) = mpsc::channel(32);
        let force = crate::scanner_io::tests::checkpoint_retry::force("bucket", 1);
        let second = BEFORE_VERIFY_CURRENT_HOOK
            .scope(
                std::cell::RefCell::new(Some(("bucket/aaa".to_owned(), insert_after_eof(&root, "aaa/late")))),
                scan_data_folder_scoped(
                    budget.token(),
                    budget,
                    vec![disk.clone()],
                    disk,
                    cache,
                    None,
                    HealScanMode::Normal,
                    SCANNER_SLEEPER.clone(),
                    None,
                    Some(tx),
                    None,
                ),
            )
            .await;
        drop(force);
        let Err(ScannerError::PartialCache(partial)) = second else {
            panic!("expected a budget checkpoint after the mutation");
        };
        let mut cache = DataUsageCache::unmarshal(&partial.marshal_msg().expect("save checkpoint")).expect("reload checkpoint");
        assert!(
            cache.durable_scan_progress().advanced_from(&before),
            "lost durable progress on cycle {cycle}, compacted={compacted}"
        );
        assert!(cache.completed_bucket_observation().is_none());
        let progress = cache.info.scan_progress.expect("saved sweep");
        assert_eq!(progress.started_plan, started.unverified_after_mutation());
        assert_eq!(cache.info.scan_mutation_origin, Some(started));
        assert_eq!(progress.requested_plan, plan);
        assert_ne!(progress.started_plan, progress.requested_plan);
        let mut saw_periodic = false;
        while let Ok(periodic) = rx.try_recv() {
            if periodic
                .validated_scan_frontier()
                .is_some_and(|through| scan_frontier_covers_path("bucket/aaa", through))
                || periodic
                    .info
                    .scan_directory_work
                    .iter()
                    .any(|d| d.covers_bound_path(&periodic.info, "bucket/aaa"))
            {
                assert_eq!(periodic.info.scan_progress, Some(progress));
                assert_eq!(periodic.info.scan_mutation_origin, Some(started));
                saw_periodic = true;
            }
        }
        assert!(saw_periodic, "a periodic checkpoint must cover the changed prefix");
        let peer = temp.path().join("peer");
        if compacted {
            assert!(
                cache
                    .info
                    .scan_directory_work
                    .iter()
                    .any(|d| d.covers_bound_path(&cache.info, "bucket/aaa"))
            );
        } else {
            assert!(
                cache
                    .validated_scan_frontier()
                    .is_some_and(|through| scan_frontier_covers_path("bucket/aaa", through))
            );
            // A changed root can discard its directory receipt before a pacing
            // stop. On the peer, all remaining positions then belong to the
            // parked source tree until this disk is selected again.
            cache.info.scan_directory_work.clear();
            let original = cache.info.scan_directory_source.clone().expect("original source");
            seed_flat_bucket(&peer, 4).await;
            populate_first_prefix(&peer).await;
            resume(&mut cache, cycle, plan);
            let switched = scan_one_replica_round(
                &peer,
                Some(&root),
                cache,
                ScannerCycleBudgetConfig {
                    max_entries: Some(12),
                    ..Default::default()
                },
            )
            .await;
            assert!(!switched.finished);
            cache = switched.outcome;
            assert!(cache.info.scan_source_trees.contains_key(&original));
            assert_eq!(cache.info.scan_progress, Some(progress));
            resume(&mut cache, cycle, plan);
            let peer_before = cache.durable_scan_progress();
            let peer_result = BEFORE_VERIFY_CURRENT_HOOK
                .scope(
                    std::cell::RefCell::new(Some(("bucket/aaa".to_owned(), insert_after_eof(&peer, "aaa/late")))),
                    scan_one_replica_round(
                        &peer,
                        Some(&root),
                        cache,
                        ScannerCycleBudgetConfig {
                            max_objects: Some(12),
                            ..Default::default()
                        },
                    ),
                )
                .await;
            assert!(!peer_result.finished);
            cache = peer_result.outcome;
            assert!(
                cache.info.scan_source_trees.contains_key(&original),
                "a second mutation discarded the parked replica"
            );
            assert!(cache.durable_scan_progress().advanced_from(&peer_before));
            assert_eq!(cache.info.scan_progress, Some(progress));
        }
        resume(&mut cache, cycle, plan);
        if compacted && started != plan {
            // Without a producer watch, a changed request restarts a compacted
            // walk at its pivot. Only membership survives that restart.
            assert!(cache.info.scan_directory_work.iter().any(DirectoryCheckpoint::is_circular));
            assert!(
                cache
                    .info
                    .scan_directory_work
                    .iter()
                    .all(|d| d.progress(&cache.info).is_none())
            );
            let recount = scan_one_restart_round(&root, cache, Default::default()).await;
            assert!(recount.finished && recount.outcome.info.snapshot_complete);
            assert!(recount.outcome.info.scan_mutation_origin.is_none());
            assert_eq!(recount.outcome.checked_flatten("bucket").expect("recounted root").objects, 15);
            assert!(recount.outcome.completed_bucket_observation().is_none());
            return;
        }
        let tail = scan_one_replica_round(&root, (!compacted).then_some(peer.as_path()), cache, Default::default()).await;
        assert!(!tail.finished && !tail.outcome.info.snapshot_complete);
        let mut cache = tail.outcome;
        assert_eq!(cache.completed_bucket_observation().expect("mixed observation").entry.objects, 14);
        assert!(!cache.has_scan_position());
        assert!(cache.info.scan_mutation_origin.is_none());
        resume(&mut cache, cycle, plan);
        let clean = scan_one_restart_round(&root, cache, Default::default()).await;
        assert!(clean.finished && clean.outcome.info.snapshot_complete);
        assert_eq!(clean.outcome.checked_flatten("bucket").expect("clean root").objects, 15);
        assert!(clean.outcome.completed_bucket_observation().is_none());
    }

    async fn populate_first_prefix(root: &std::path::Path) {
        for n in 0..10 {
            let key = format!("aaa/obj-{n:04}");
            let data = metadata_for_object_version("bucket", &key, Some(Uuid::from_u128(100 + n)));
            write_test_object_metadata_bytes(root, "bucket", &key, &data).await;
        }
    }
}
