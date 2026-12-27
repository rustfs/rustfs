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

use super::dirty_usage::{
    DirtyUsageBucketScope, clear_dirty_usage_buckets_for_tests, dirty_usage_bucket_scopes_for_tests,
    dirty_usage_buckets_for_tests,
};
use super::io_disk::tier_stats_template;
use super::*;
use crate::scanner_budget::ScannerCycleBudgetConfig;
use crate::scanner_folder::ScannerItem;
use crate::storage_api::EcstoreScannerPeerDirtyUsageSnapshot;
use crate::storage_api::owner::{
    EcstorePoolDecommissionInfo, EcstoreRebalStatus, EcstoreRebalanceInfo, EcstoreRebalanceMeta, EcstoreRebalanceStats,
    WriteCommitGuard, WriteCompletion, ecstore_hold_namespace_commit, ecstore_namespace_commits_pending,
};
use crate::storage_api::scan::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions, ObjectIO as _};
use crate::{
    BUCKET_META_PREFIX, DATA_USAGE_BLOOM_NAME_PATH, DiskOption, ECStore, Endpoint, EndpointServerPools, Endpoints,
    InstanceContext, PoolEndpoints, ScannerObjectOptions, ScannerPutObjReader, UNKNOWN_TIER,
    init_bucket_metadata_sys_for_scanner_tests, init_ecstore_config_for_scanner_tests, init_local_disks_with_instance_ctx,
    new_disk, path2_bucket_object_with_base_path, save_config,
};
use rustfs_concurrency::{
    AdmissionState, WorkloadAdmissionRegistrySnapshot, WorkloadAdmissionSnapshot, WorkloadAdmissionSnapshotProvider,
    WorkloadClass,
};
use rustfs_filemeta::FileInfo;
use serial_test::serial;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use temp_env::with_var;
use time::OffsetDateTime;
use uuid::Uuid;

pub(crate) mod bucket_deletion_fence;
mod checkpoint_coverage_identity;
#[cfg(unix)]
mod checkpoint_owner;
pub(crate) mod checkpoint_retry;
mod cold_bucket_service;
mod collector_lifecycle;
mod cycle_collector_diagnostics;
mod expiry_lock;
mod listing_window_scope;
pub(super) mod local_drive_recovery;
mod node_admission;
mod partial_bucket_carry;
mod per_bucket_certification;
mod scoped_entry_fallback;
mod service_cohort;
pub(crate) mod source_turn_retirement;
pub(crate) mod usage_candidate_seal;
mod usage_expiration;
pub(crate) mod usage_remote_drain;
mod usage_watch_cycle;

#[derive(Clone)]
struct FixedWorkloadProvider {
    snapshot: WorkloadAdmissionRegistrySnapshot,
}

impl WorkloadAdmissionSnapshotProvider for FixedWorkloadProvider {
    fn workload_admission_snapshot(&self) -> WorkloadAdmissionRegistrySnapshot {
        self.snapshot.clone()
    }
}

fn install_scanner_workload_provider(snapshot: WorkloadAdmissionRegistrySnapshot) {
    crate::set_scanner_workload_admission_snapshot_provider(Arc::new(FixedWorkloadProvider { snapshot }));
}

fn bucket_info(name: &str) -> BucketInfo {
    BucketInfo {
        name: name.to_string(),
        created: None,
        deleted: None,
        versioning: false,
        object_locking: false,
    }
}

#[test]
fn scanner_activity_preflight_defers_a_temporarily_offline_peer() {
    let preflight = scanner_activity_preflight(Err("peer rustfs-node3:9000 is temporarily offline".to_string()));

    match preflight {
        ScannerActivityPreflight::ActivityBaselineUnavailable(error) => {
            assert_eq!(error, "peer rustfs-node3:9000 is temporarily offline");
        }
        ScannerActivityPreflight::Ready(_) | ScannerActivityPreflight::DataMovement => {
            panic!("an unavailable activity baseline must defer the scanner cycle");
        }
    }
}

#[test]
fn scanner_segment_reuse_activation_preflight_reports_release_gate_inputs() {
    let before = global_metrics().scan_observation().snapshot();
    let preflight = scanner_segment_reuse_activation_preflight();

    assert!(preflight.production_activation);
    assert!(!preflight.scanner_segment_reuse_activated);
    assert!(!scanner_segment_reuse_activated());
    assert_eq!(preflight.proof_inputs, SCANNER_SEGMENT_ACTIVATION_PROOF_INPUTS);
    assert_eq!(preflight.fail_closed_checks, SCANNER_SEGMENT_ACTIVATION_FAIL_CLOSED_CHECKS);
    assert_eq!(
        preflight.fail_closed_blockers().collect::<Vec<_>>(),
        vec![
            "missing_producer_identity",
            "missing_durable_journal_replay",
            "restart_gap",
            "generation_gap",
            "overflow",
            "stale_ack_generation",
            "missing_cold_zero_walk_oracle",
            "distributed_without_peer_invalidation",
        ]
    );
    let after = global_metrics().scan_observation().snapshot();
    assert_eq!(after.prefix_scope_resolution.evaluated, before.prefix_scope_resolution.evaluated);
    assert_eq!(after.prefix_cycle_completion.evaluated, before.prefix_cycle_completion.evaluated);
}

#[test]
fn scanner_segment_reuse_activation_requires_every_preflight_proof() {
    let complete_proof = ScannerSegmentReuseActivationProof {
        production_activation: true,
        producer_identity_coverage_complete: true,
        durable_producer_identity: true,
        durable_dirty_producer_journal: true,
        restart_gap_absent: true,
        generation_window_bound: true,
        overflow_absent: true,
        ack_generation_guard: true,
        cold_zero_walk_oracle: true,
        distributed_peer_invalidation: true,
    };

    let mut production_disabled = complete_proof;
    production_disabled.production_activation = false;
    let preflight = scanner_segment_reuse_activation_preflight_from_proof(production_disabled);
    assert!(!preflight.production_activation);
    assert!(!preflight.scanner_segment_reuse_activated);
    assert_eq!(preflight.fail_closed_blockers().collect::<Vec<_>>(), Vec::<&str>::new());

    let preflight = scanner_segment_reuse_activation_preflight_from_proof(complete_proof);
    assert!(preflight.production_activation);
    assert!(preflight.scanner_segment_reuse_activated);
    assert_eq!(preflight.fail_closed_blockers().collect::<Vec<_>>(), Vec::<&str>::new());

    let mut missing_identity = complete_proof;
    missing_identity.producer_identity_coverage_complete = false;
    assert_segment_reuse_activation_blocked_by(missing_identity, "missing_producer_identity");

    let mut non_durable_identity = complete_proof;
    non_durable_identity.durable_producer_identity = false;
    assert_segment_reuse_activation_blocked_by(non_durable_identity, "missing_producer_identity");

    let mut missing_durable_journal = complete_proof;
    missing_durable_journal.durable_dirty_producer_journal = false;
    assert_segment_reuse_activation_blocked_by(missing_durable_journal, "missing_durable_journal_replay");

    let mut restart_gap = complete_proof;
    restart_gap.restart_gap_absent = false;
    assert_segment_reuse_activation_blocked_by(restart_gap, "restart_gap");

    let mut generation_gap = complete_proof;
    generation_gap.generation_window_bound = false;
    assert_segment_reuse_activation_blocked_by(generation_gap, "generation_gap");

    let mut overflow = complete_proof;
    overflow.overflow_absent = false;
    assert_segment_reuse_activation_blocked_by(overflow, "overflow");

    let mut stale_ack_generation = complete_proof;
    stale_ack_generation.ack_generation_guard = false;
    assert_segment_reuse_activation_blocked_by(stale_ack_generation, "stale_ack_generation");

    let mut missing_cold_oracle = complete_proof;
    missing_cold_oracle.cold_zero_walk_oracle = false;
    assert_segment_reuse_activation_blocked_by(missing_cold_oracle, "missing_cold_zero_walk_oracle");

    let mut missing_distributed_invalidation = complete_proof;
    missing_distributed_invalidation.distributed_peer_invalidation = false;
    assert_segment_reuse_activation_blocked_by(missing_distributed_invalidation, "distributed_without_peer_invalidation");
}

#[test]
fn scanner_segment_reuse_activation_preflight_for_cycle_reports_cycle_inputs_without_activation() {
    let dirty_usage_snapshot = DirtyUsageSnapshot {
        buckets: Arc::new(DirtyUsageBuckets::from([("photos".to_string(), 7)])),
        scopes: Arc::new(DirtyUsageBucketScopes::default()),
        generation: 7,
        covers_all_pending: true,
        covers_listed_pending: true,
    };
    let distributed_evidence = DistributedSegmentInvalidationEvidence {
        invalidation_domain: crate::segment_invalidation::SegmentInvalidationDomain::DistributedEc,
        distributed_ec_invalidation: true,
        peer_count: 2,
        dirty_peer_count: 1,
        same_window_remote_proof: true,
        all_peers_bound_to_generation_window: true,
    };

    let preflight = scanner_segment_reuse_activation_preflight_for_cycle(
        &dirty_usage_snapshot,
        complete_process_local_producer_evidence(),
        true,
        Some(distributed_evidence),
        true,
    );

    assert!(preflight.production_activation);
    assert!(!preflight.scanner_segment_reuse_activated);
    assert_eq!(
        preflight.fail_closed_blockers().collect::<Vec<_>>(),
        vec!["missing_producer_identity", "missing_durable_journal_replay", "restart_gap"]
    );
}

#[test]
fn scanner_segment_reuse_activation_preflight_for_cycle_blocks_unbounded_inputs() {
    let dirty_usage_snapshot = DirtyUsageSnapshot {
        buckets: Arc::new(DirtyUsageBuckets::default()),
        scopes: Arc::new(DirtyUsageBucketScopes::default()),
        generation: u64::MAX,
        covers_all_pending: false,
        covers_listed_pending: false,
    };

    let preflight = scanner_segment_reuse_activation_preflight_for_cycle(
        &dirty_usage_snapshot,
        DirtyUsageProducerEvidence::default(),
        true,
        None,
        false,
    );

    assert!(preflight.production_activation);
    assert!(!preflight.scanner_segment_reuse_activated);
    assert_eq!(
        preflight.fail_closed_blockers().collect::<Vec<_>>(),
        vec![
            "missing_producer_identity",
            "missing_durable_journal_replay",
            "restart_gap",
            "generation_gap",
            "overflow",
            "missing_cold_zero_walk_oracle",
            "distributed_without_peer_invalidation",
        ]
    );
}

#[test]
fn scanner_segment_reuse_activation_preflight_for_cycle_skips_distributed_blocker_for_local_scan() {
    let dirty_usage_snapshot = DirtyUsageSnapshot {
        buckets: Arc::new(DirtyUsageBuckets::from([("photos".to_string(), 7)])),
        scopes: Arc::new(DirtyUsageBucketScopes::default()),
        generation: 7,
        covers_all_pending: true,
        covers_listed_pending: true,
    };

    let preflight = scanner_segment_reuse_activation_preflight_for_cycle(
        &dirty_usage_snapshot,
        complete_process_local_producer_evidence(),
        false,
        None,
        true,
    );

    assert!(preflight.production_activation);
    assert!(!preflight.scanner_segment_reuse_activated);
    assert_eq!(
        preflight.fail_closed_blockers().collect::<Vec<_>>(),
        vec!["missing_producer_identity", "missing_durable_journal_replay", "restart_gap"]
    );
}

#[test]
#[serial]
fn scanner_durable_segment_invalidation_evidence_requires_matching_complete_set_proofs() {
    use crate::segment_invalidation::SegmentInvalidationProducerIdentity;

    clear_dirty_usage_buckets_for_tests();
    record_dirty_usage_bucket_from_producers("photos", SegmentInvalidationProducerIdentity::REQUIRED_PRODUCTION);
    let dirty_usage_snapshot = snapshot_dirty_usage_buckets(&[bucket_info("photos")], dirty_usage_generation());
    let process_proof = dirty_usage_producer_evidence(&dirty_usage_snapshot)
        .segment_invalidation_proof()
        .expect("complete process-local producer coverage should produce proof metadata");
    let expected_sources = HashSet::from([DataUsageCacheSource::new(0, 0), DataUsageCacheSource::new(0, 1)]);
    let results = vec![
        complete_set_cache_with_segment_proof(DataUsageCacheSource::new(0, 0), process_proof.clone()),
        complete_set_cache_with_segment_proof(DataUsageCacheSource::new(0, 1), process_proof),
    ];

    let durable_evidence = scanner_durable_segment_invalidation_evidence(&dirty_usage_snapshot, &results, &expected_sources);

    assert!(durable_evidence.producer_identity_coverage_complete);
    assert!(durable_evidence.durable_producer_identity);
    assert!(!durable_evidence.durable_dirty_producer_journal);
    assert!(durable_evidence.restart_gap_absent);

    let mut stale_epoch = results.clone();
    stale_epoch[0]
        .info
        .segment_invalidation_proof
        .as_mut()
        .expect("proof fixture should exist")
        .process_epoch = "stale-process".to_string();
    let stale_evidence = scanner_durable_segment_invalidation_evidence(&dirty_usage_snapshot, &stale_epoch, &expected_sources);
    assert!(stale_evidence.producer_identity_coverage_complete);
    assert!(!stale_evidence.durable_producer_identity);
    assert!(!stale_evidence.durable_dirty_producer_journal);
    assert!(!stale_evidence.restart_gap_absent);

    record_dirty_usage_bucket("videos");
    let changed_evidence = scanner_durable_segment_invalidation_evidence(&dirty_usage_snapshot, &results, &expected_sources);
    assert!(!changed_evidence.producer_identity_coverage_complete);
    assert!(!changed_evidence.durable_producer_identity);
    assert!(!changed_evidence.durable_dirty_producer_journal);
    assert!(!changed_evidence.restart_gap_absent);
    clear_dirty_usage_buckets_for_tests();
}

#[test]
#[serial]
fn scanner_segment_reuse_activation_replays_cold_durable_baseline() {
    use crate::segment_invalidation::SegmentInvalidationProducerIdentity;

    clear_dirty_usage_buckets_for_tests();
    for producer in SegmentInvalidationProducerIdentity::REQUIRED_PRODUCTION {
        record_dirty_usage_object_from_producer("photos", "2026/object", producer);
    }
    let replay_generation = dirty_usage_generation();
    replay_durable_dirty_usage_producer_record(
        &encode_durable_dirty_usage_producer_replay_record(vec![ScannerDurableDirtyUsageReplayEntry {
            bucket: "photos".to_string(),
            generation: replay_generation,
            scope: ScannerDurableDirtyUsageReplayScope::TopLevelEntries {
                entries: BTreeSet::from(["2026".to_string()]),
            },
            producers: SegmentInvalidationProducerIdentity::REQUIRED_PRODUCTION.into_iter().collect(),
        }])
        .expect("durable producer replay should encode"),
    )
    .expect("durable producer replay should restore restart authority");
    let dirty_usage_snapshot =
        snapshot_dirty_usage_buckets(&[bucket_info("photos"), bucket_info("archive")], dirty_usage_generation());
    let mut segment_proof = dirty_usage_producer_evidence(&dirty_usage_snapshot)
        .segment_invalidation_proof()
        .expect("complete process-local producer coverage should produce proof metadata");
    segment_proof.cold_zero_walk_oracle = true;
    let scan_plan_digest = DataUsageScanPlanDigest([6; 32]);
    let expected_sources = HashSet::from([DataUsageCacheSource::new(0, 0), DataUsageCacheSource::new(0, 1)]);
    let baseline = DataUsageInfo {
        last_update: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(10)),
        scanner_cycle: Some(7),
        scanner_epoch: Some(11),
        buckets_count: 2,
        buckets_usage: HashMap::from([
            ("photos".to_string(), Default::default()),
            ("archive".to_string(), Default::default()),
        ]),
        usage_snapshot_complete: true,
        usage_snapshot_converged: Some(true),
        usage_snapshot_set_states: expected_sources
            .iter()
            .map(|source| DataUsageSnapshotSetState {
                pool_index: u64::try_from(source.pool_index).expect("test pool index should fit"),
                set_index: u64::try_from(source.set_index).expect("test set index should fit"),
                scanner_cycle: Some(7),
                scanner_epoch: Some(11),
                scan_plan_digest: Some(scan_plan_digest.0),
                complete: true,
                tombstone: false,
                observation_only: false,
                segment_invalidation_proof: Some(segment_proof.clone()),
            })
            .collect(),
        ..Default::default()
    };
    let baseline = Bytes::from(serde_json::to_vec(&baseline).expect("baseline should encode"));

    let preflight = scanner_segment_reuse_activation_preflight_for_baseline(
        &dirty_usage_snapshot,
        false,
        ScannerCacheBaselineProof {
            authoritative_data: Some(&baseline),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest,
        },
    );

    assert!(preflight.production_activation);
    assert!(preflight.scanner_segment_reuse_activated);
    assert_eq!(preflight.fail_closed_blockers().collect::<Vec<_>>(), Vec::<&str>::new());

    let mut missing_cold_baseline =
        serde_json::from_slice::<DataUsageInfo>(&baseline).expect("baseline should decode for negative case");
    missing_cold_baseline.usage_snapshot_set_states[0]
        .segment_invalidation_proof
        .as_mut()
        .expect("proof should exist")
        .cold_zero_walk_oracle = false;
    let missing_cold_baseline = Bytes::from(serde_json::to_vec(&missing_cold_baseline).expect("negative baseline should encode"));
    let preflight = scanner_segment_reuse_activation_preflight_for_baseline(
        &dirty_usage_snapshot,
        false,
        ScannerCacheBaselineProof {
            authoritative_data: Some(&missing_cold_baseline),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest,
        },
    );

    assert!(preflight.production_activation);
    assert!(!preflight.scanner_segment_reuse_activated);
    assert_eq!(
        preflight.fail_closed_blockers().collect::<Vec<_>>(),
        vec!["missing_cold_zero_walk_oracle"]
    );

    clear_dirty_usage_buckets(dirty_usage_snapshot.buckets.as_ref());
    record_dirty_usage_object_from_producer("photos", "2027/object", SegmentInvalidationProducerIdentity::PutObject);
    let later_dirty_usage_snapshot =
        snapshot_dirty_usage_buckets(&[bucket_info("photos"), bucket_info("archive")], dirty_usage_generation());
    let preflight = scanner_segment_reuse_activation_preflight_for_baseline(
        &later_dirty_usage_snapshot,
        false,
        ScannerCacheBaselineProof {
            authoritative_data: Some(&baseline),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest,
        },
    );
    assert!(!preflight.scanner_segment_reuse_activated);
    assert_eq!(
        preflight.fail_closed_blockers().collect::<Vec<_>>(),
        vec!["missing_durable_journal_replay"]
    );

    record_dirty_usage_bucket("photos");
    let unidentified_snapshot =
        snapshot_dirty_usage_buckets(&[bucket_info("photos"), bucket_info("archive")], dirty_usage_generation());
    let preflight = scanner_segment_reuse_activation_preflight_for_baseline(
        &unidentified_snapshot,
        false,
        ScannerCacheBaselineProof {
            authoritative_data: Some(&baseline),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest,
        },
    );
    assert!(!preflight.scanner_segment_reuse_activated);
    assert!(
        preflight
            .fail_closed_blockers()
            .any(|blocker| blocker == "missing_producer_identity")
    );
    clear_dirty_usage_buckets_for_tests();
}

#[test]
fn scanner_cycle_result_returns_segment_reuse_activation_preflight() {
    let proof = ScannerSegmentReuseActivationProof {
        production_activation: true,
        producer_identity_coverage_complete: true,
        durable_producer_identity: true,
        durable_dirty_producer_journal: true,
        restart_gap_absent: true,
        generation_window_bound: true,
        overflow_absent: true,
        ack_generation_guard: true,
        cold_zero_walk_oracle: true,
        distributed_peer_invalidation: true,
    };
    let preflight = scanner_segment_reuse_activation_preflight_from_proof(proof);

    let result = ScannerCycleResult::new(ScannerCycleStatus::Complete, None).with_segment_reuse_activation_preflight(preflight);

    assert_eq!(result.segment_reuse_activation_preflight, preflight);
}

fn assert_segment_reuse_activation_blocked_by(proof: ScannerSegmentReuseActivationProof, blocker: &'static str) {
    let preflight = scanner_segment_reuse_activation_preflight_from_proof(proof);

    assert!(preflight.production_activation);
    assert!(!preflight.scanner_segment_reuse_activated);
    assert_eq!(preflight.fail_closed_blockers().collect::<Vec<_>>(), vec![blocker]);
}

fn complete_process_local_producer_evidence() -> DirtyUsageProducerEvidence {
    DirtyUsageProducerEvidence {
        producer_identity_coverage_complete: true,
        durable_producer_identity: false,
        durable_dirty_producer_journal: false,
        restart_gap_absent: false,
        generation_window_bound: true,
        generation_start: 7,
        generation_end: 7,
    }
}

fn complete_set_cache_with_segment_proof(
    source: DataUsageCacheSource,
    proof: crate::DataUsageSegmentInvalidationProof,
) -> DataUsageCache {
    DataUsageCache {
        info: DataUsageCacheInfo {
            name: DATA_USAGE_ROOT.to_string(),
            next_cycle: 7,
            last_update: Some(SystemTime::UNIX_EPOCH),
            leader_epoch: 11,
            source: Some(source),
            snapshot_complete: true,
            scan_plan_digest: Some(DataUsageScanPlanDigest([3; 32])),
            segment_invalidation_proof: Some(proof),
            ..Default::default()
        },
        cache: HashMap::new(),
    }
}

async fn setup_two_pool_scanner_store() -> (tempfile::TempDir, Arc<ECStore>) {
    setup_local_scanner_store(2, 4).await
}

pub(crate) async fn setup_local_scanner_store(pool_count: usize, drives_per_set: usize) -> (tempfile::TempDir, Arc<ECStore>) {
    init_ecstore_config_for_scanner_tests();
    let temp_dir = tempfile::tempdir().expect("multi-pool scanner test directory should be created");
    let store = open_local_scanner_store(temp_dir.path(), pool_count, drives_per_set, false).await;
    (temp_dir, store)
}

// The RPC entry point resolves a process-wide store. Serial worker tests share the resolver,
// but each test owns its store and can drop the entire disk fixture.
pub(crate) fn select_test_rpc_store(store: &Arc<ECStore>) {
    static CURRENT: StdMutex<std::sync::Weak<ECStore>> = StdMutex::new(std::sync::Weak::new());
    static REGISTER: std::sync::Once = std::sync::Once::new();
    REGISTER.call_once(|| {
        assert!(crate::storage_api::owner::ecstore_set_object_store_resolver(Arc::new(|| {
            CURRENT.lock().unwrap().upgrade()
        })));
    });
    *CURRENT.lock().unwrap() = Arc::downgrade(store);
}

#[tokio::test]
async fn epoch_fenced_cache_save_uses_background_admission_on_every_disk() {
    #[derive(Clone)]
    struct AdmissionRecorder {
        root: String,
        counts: Arc<std::sync::Mutex<HashMap<String, Arc<AtomicU64>>>>,
    }
    impl metrics::Recorder for AdmissionRecorder {
        fn describe_counter(&self, _: metrics::KeyName, _: Option<metrics::Unit>, _: metrics::SharedString) {}
        fn describe_gauge(&self, _: metrics::KeyName, _: Option<metrics::Unit>, _: metrics::SharedString) {}
        fn describe_histogram(&self, _: metrics::KeyName, _: Option<metrics::Unit>, _: metrics::SharedString) {}
        fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
            if key.name() != "rustfs_disk_io_admission_total"
                || !key
                    .labels()
                    .any(|label| label.key() == "class" && label.value() == "background")
            {
                return metrics::Counter::noop();
            }
            let Some(disk) = key
                .labels()
                .find(|label| label.key() == "disk" && label.value().starts_with(&self.root))
            else {
                return metrics::Counter::noop();
            };
            metrics::Counter::from_arc(
                self.counts
                    .lock()
                    .expect("admission counters")
                    .entry(disk.value().to_string())
                    .or_default()
                    .clone(),
            )
        }
        fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
            metrics::Gauge::noop()
        }
        fn register_histogram(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Histogram {
            metrics::Histogram::noop()
        }
    }
    let (root, store) = setup_local_scanner_store(1, 4).await;
    let set = store.pools[0].disk_set[0].clone();
    let epoch = scanner_publication_epoch(set.clone()).await.expect("publication epoch");
    store
        .make_bucket("background-admission", &MakeBucketOptions::default())
        .await
        .expect("bucket that owns the cache");
    let cache_name = "background-admission/.usage-cache.bin";
    let mut cache = DataUsageCache::default();
    cache.info.name = "background-admission".to_string();
    let recorder = AdmissionRecorder {
        root: root.path().to_str().expect("fixture path").to_string(),
        counts: Arc::default(),
    };
    let counts = recorder.counts.clone();
    // nextest runs this test in its own process; the recorder also observes the
    // detached commit tasks and filters out every disk outside this fixture.
    metrics::set_global_recorder(recorder).expect("native save recorder");
    cache.save(set.clone(), cache_name).await.expect("unclassified control save");
    assert!(counts.lock().expect("control counters").is_empty());
    let revisions = DataUsageCache::read_revisions(set.clone(), cache_name)
        .await
        .expect("cache revisions");
    cache.info.next_cycle = 7;
    cache
        .save_with_revisions_for_epoch(set.clone(), cache_name, &revisions, epoch, CancellationToken::new())
        .await
        .expect("background primary and backup save");
    {
        let counts = counts.lock().expect("background counters");
        assert_eq!(counts.len(), 4, "every local disk must receive background cache I/O");
        assert!(counts.values().all(|counter| counter.load(Ordering::Relaxed) > 0));
    }
    for name in [cache_name.to_string(), format!("{cache_name}.bkp")] {
        let body = crate::read_config(set.clone(), &path_join_buf(&[crate::BUCKET_META_PREFIX, &name]))
            .await
            .expect("persisted cache copy");
        let saved: DataUsageCache = rmp_serde::from_slice(&body).expect("decode persisted cache");
        assert_eq!(saved.info.name, cache.info.name);
        assert_eq!(saved.info.next_cycle, 7);
    }
}

async fn open_local_scanner_store(
    root: &std::path::Path,
    pool_count: usize,
    drives_per_set: usize,
    process_boot: bool,
) -> Arc<ECStore> {
    init_ecstore_config_for_scanner_tests();
    let mut pools = Vec::new();
    for pool_index in 0..pool_count {
        let mut endpoints = Vec::new();
        for disk_index in 0..drives_per_set {
            let disk_path = root.join(format!("pool{pool_index}-disk{disk_index}"));
            tokio::fs::create_dir_all(&disk_path)
                .await
                .expect("multi-pool scanner test disk should be created");
            let mut endpoint =
                Endpoint::try_from(disk_path.to_str().expect("disk path should be utf8")).expect("endpoint should parse");
            endpoint.set_pool_index(pool_index);
            endpoint.set_set_index(0);
            endpoint.set_disk_index(disk_index);
            endpoints.push(endpoint);
        }
        pools.push(PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set,
            endpoints: Endpoints::from(endpoints),
            cmd_line: format!("scanner-cycle-pool-{pool_index}"),
            platform: format!("OS: {} | Arch: {}", std::env::consts::OS, std::env::consts::ARCH),
        });
    }

    let endpoint_pools = EndpointServerPools::from(pools);
    if process_boot {
        crate::storage_api::ecstore_init_local_disks(endpoint_pools.clone())
            .await
            .expect("process disk registry");
        let store = ECStore::new("127.0.0.1:0".parse().expect("test address"), endpoint_pools, CancellationToken::new())
            .await
            .expect("process scanner store");
        init_bucket_metadata_sys_for_scanner_tests(store.clone()).await;
        return store;
    }
    let instance_ctx = Arc::new(InstanceContext::new());
    instance_ctx.set_endpoints(endpoint_pools.clone());
    init_local_disks_with_instance_ctx(&instance_ctx, endpoint_pools.clone())
        .await
        .expect("multi-pool local disks should initialize");
    let store = ECStore::new_with_instance_ctx(
        "127.0.0.1:0".parse().expect("test address should parse"),
        endpoint_pools,
        CancellationToken::new(),
        instance_ctx,
    )
    .await
    .expect("multi-pool ECStore should initialize");
    init_bucket_metadata_sys_for_scanner_tests(store.clone()).await;
    assert_eq!(
        store
            .instance_endpoints()
            .expect("scanner fixture must publish its instance endpoints")
            .0
            .len(),
        pool_count
    );
    let owner = store
        .scanner_usage_watch_store_handle()
        .await
        .expect("scanner fixture must expose its live metadata owner");
    assert!(Arc::ptr_eq(&owner, &store), "scanner watch metadata owner must be this fixture");

    store
}

#[tokio::test]
#[serial]
async fn checkpoint_uses_global_cycle_fence_with_set_scoped_cache_revisions() {
    let (_temp_dir, store) = setup_two_pool_scanner_store().await;
    store
        .make_bucket("checkpoint-bucket", &MakeBucketOptions::default())
        .await
        .expect("bucket that owns the checkpoint");
    let cycle = 41341;
    let leader_epoch = 17;
    save_config(
        store.clone(),
        DATA_USAGE_BLOOM_NAME_PATH.as_str(),
        crate::scanner::encode_scanner_cycle_fence_for_test(cycle, leader_epoch),
    )
    .await
    .expect("persist cycle fence through global scanner store");
    crate::remote_scanner::validate_remote_scanner_request_fence_with_store(cycle, leader_epoch, store.clone())
        .await
        .expect("global scanner store must read the fence");
    let ctx = CancellationToken::new();
    let cache_name = "checkpoint-bucket/.usage-cache.bin";
    let mut checkpoint = DataUsageCache::default();
    checkpoint.info.name = "checkpoint-bucket".to_string();
    checkpoint.info.next_cycle = cycle;
    checkpoint.info.leader_epoch = leader_epoch;
    let mut mismatched_sets = 0;
    for (pool_index, pool) in store.pools.iter().enumerate() {
        for (set_index, set) in pool.disk_set.iter().enumerate() {
            let publication_epoch = scanner_publication_epoch(set.clone())
                .await
                .expect("set publication admission");
            DataUsageCache::default()
                .save(set.clone(), cache_name)
                .await
                .expect("seed set-scoped cache");
            let mut revisions = DataUsageCache::read_revisions(set.clone(), cache_name)
                .await
                .expect("initial set-scoped revisions");
            let initial_revisions = revisions.clone();
            let make_context = || ScannerCheckpointPersistContext {
                ctx: &ctx,
                expected_publication_epoch: publication_epoch,
                cycle,
                leader_epoch,
            };
            if crate::remote_scanner::validate_remote_scanner_request_fence_with_store(cycle, leader_epoch, set.clone())
                .await
                .is_err()
            {
                mismatched_sets += 1;
                assert!(
                    matches!(
                        persist_scanner_checkpoint(
                            set.clone(),
                            set.clone(),
                            make_context(),
                            cache_name,
                            &Arc::new(checkpoint.clone()),
                            &mut revisions,
                        )
                        .await,
                        ScannerCheckpointPersistResult::FenceChanged
                    ),
                    "set-scoped cycle lookup must reproduce the original failure for pool={pool_index}, set={set_index}"
                );
            }
            assert_eq!(revisions, initial_revisions, "rejected checkpoint must not update revisions");
            for skip_healing in [false, true] {
                checkpoint.info.skip_healing = skip_healing;
                let before_save = revisions.clone();
                assert!(
                    matches!(
                        persist_scanner_checkpoint(
                            set.clone(),
                            store.clone(),
                            make_context(),
                            cache_name,
                            &Arc::new(checkpoint.clone()),
                            &mut revisions,
                        )
                        .await,
                        ScannerCheckpointPersistResult::Saved
                    ),
                    "checkpoint helper must use the global cycle fence"
                );
                assert_ne!(revisions, before_save, "new checkpoint content must advance cache revisions");
            }
            let saved_revisions = revisions.clone();
            for rejected_context in [
                ScannerCheckpointPersistContext {
                    cycle: cycle - 1,
                    ..make_context()
                },
                ScannerCheckpointPersistContext {
                    leader_epoch: leader_epoch - 1,
                    ..make_context()
                },
                ScannerCheckpointPersistContext {
                    expected_publication_epoch: publication_epoch + 1,
                    ..make_context()
                },
            ] {
                assert!(
                    matches!(
                        persist_scanner_checkpoint(
                            set.clone(),
                            store.clone(),
                            rejected_context,
                            cache_name,
                            &Arc::new(checkpoint.clone()),
                            &mut revisions,
                        )
                        .await,
                        ScannerCheckpointPersistResult::FenceChanged
                    ),
                    "stale cycle, leader or publication epoch must reject checkpoint persistence"
                );
                assert_eq!(revisions, saved_revisions, "rejected writer must not refresh revisions");
                assert_eq!(
                    DataUsageCache::read_revisions(set.clone(), cache_name)
                        .await
                        .expect("read rejected checkpoint"),
                    saved_revisions,
                    "rejected writer must not mutate persisted caches"
                );
            }

            let mut newer = checkpoint.clone();
            newer.info.next_cycle = cycle + 1;
            newer
                .save(set.clone(), cache_name)
                .await
                .expect("simulate a newer cache writer");
            let newer_revisions = DataUsageCache::read_revisions(set.clone(), cache_name)
                .await
                .expect("capture newer cache revisions");
            assert_ne!(newer_revisions, saved_revisions);
            assert!(
                matches!(
                    persist_scanner_checkpoint(
                        set.clone(),
                        store.clone(),
                        make_context(),
                        cache_name,
                        &Arc::new(checkpoint.clone()),
                        &mut revisions,
                    )
                    .await,
                    ScannerCheckpointPersistResult::RetryBucket(StorageError::PreconditionFailed)
                ),
                "matching global fence must not authorize stale cache CAS revisions"
            );
            assert_eq!(revisions, saved_revisions, "CAS failure must not refresh the stale writer");
            assert_eq!(
                DataUsageCache::read_revisions(set.clone(), cache_name)
                    .await
                    .expect("read cache after CAS failure"),
                newer_revisions,
                "CAS failure must preserve the newer persisted caches"
            );
        }
    }
    assert!(mismatched_sets > 0, "multi-pool fixture must expose a set-scoped cycle fence mismatch");
}

#[derive(Debug)]
struct CheckpointFaultStore {
    set: Arc<SetDisks>,
    fail_put: AtomicBool,
    lose_primary_response: AtomicBool,
    omit_primary_etag: AtomicBool,
    backup_unavailable: AtomicBool,
    reads: std::sync::atomic::AtomicUsize,
    backup_puts: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl crate::storage_api::owner::ObjectIO for CheckpointFaultStore {
    type Error = crate::EcstoreError;
    type RangeSpec = crate::storage_api::owner::HTTPRangeSpec;
    type HeaderMap = http::HeaderMap;
    type ObjectOptions = crate::ScannerObjectOptions;
    type ObjectInfo = crate::ScannerObjectInfo;
    type GetObjectReader = crate::ScannerGetObjectReader;
    type PutObjectReader = crate::ScannerPutObjReader;

    async fn get_object_reader(
        &self,
        bucket: &str,
        object: &str,
        range: Option<Self::RangeSpec>,
        headers: Self::HeaderMap,
        opts: &Self::ObjectOptions,
    ) -> crate::EcstoreResult<Self::GetObjectReader> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if object.ends_with(".bkp") && self.backup_unavailable.load(Ordering::SeqCst) {
            return Err(StorageError::InsufficientReadQuorum(bucket.to_string(), object.to_string()));
        }
        self.set.get_object_reader(bucket, object, range, headers, opts).await
    }

    async fn put_object(
        &self,
        bucket: &str,
        object: &str,
        data: &mut Self::PutObjectReader,
        opts: &Self::ObjectOptions,
    ) -> crate::EcstoreResult<Self::ObjectInfo> {
        if self.fail_put.swap(false, Ordering::SeqCst) {
            return Err(StorageError::Lock(LockError::Timeout {
                resource: object.to_string(),
                timeout: Duration::from_secs(5),
            }));
        }
        if object.ends_with(".bkp") {
            self.backup_puts.fetch_add(1, Ordering::SeqCst);
            if self.backup_unavailable.load(Ordering::SeqCst) {
                return Err(StorageError::PreconditionFailed);
            }
        }
        let mut committed = self.set.put_object(bucket, object, data, opts).await?;
        if !object.ends_with(".bkp") {
            if self.lose_primary_response.swap(false, Ordering::SeqCst) {
                return Err(StorageError::Io(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "injected lost primary PUT response",
                )));
            }
            if self.omit_primary_etag.swap(false, Ordering::SeqCst) {
                committed.etag = None;
            }
        }
        Ok(committed)
    }
}

#[async_trait::async_trait]
impl crate::ScannerConfigObjectDelete for CheckpointFaultStore {
    async fn delete_config_object(
        &self,
        bucket: &str,
        object: &str,
        opts: ScannerObjectOptions,
    ) -> crate::EcstoreResult<crate::ScannerObjectInfo> {
        crate::ScannerConfigObjectDelete::delete_config_object(self.set.as_ref(), bucket, object, opts).await
    }

    async fn scanner_data_usage_publication_admission(&self) -> Option<crate::ScannerDataUsagePublicationAdmission> {
        crate::ScannerConfigObjectDelete::scanner_data_usage_publication_admission(self.set.as_ref()).await
    }
}

#[tokio::test]
#[serial]
async fn checkpoint_advances_only_with_confirmed_commit_revisions() {
    let (_temp_dir, fence_store) = setup_local_scanner_store(1, 4).await;
    let cycle = 8457;
    let leader_epoch = 19;
    save_config(
        fence_store.clone(),
        DATA_USAGE_BLOOM_NAME_PATH.as_str(),
        crate::scanner::encode_scanner_cycle_fence_for_test(cycle, leader_epoch),
    )
    .await
    .expect("seed global cycle fence");
    let set = fence_store.pools[0].disk_set[0].clone();
    let publication_epoch = scanner_publication_epoch(set.clone()).await.expect("read publication epoch");
    let cache_name = "checkpoint-recovery/.usage-cache.bin";
    DataUsageCache::default()
        .save(set.clone(), cache_name)
        .await
        .expect("seed cache");
    let mut revisions = DataUsageCache::read_revisions(set.clone(), cache_name)
        .await
        .expect("read initial revisions");
    let initial_revisions = revisions.clone();
    let store = Arc::new(CheckpointFaultStore {
        set: set.clone(),
        fail_put: AtomicBool::new(true),
        lose_primary_response: AtomicBool::new(false),
        omit_primary_etag: AtomicBool::new(false),
        backup_unavailable: AtomicBool::new(false),
        reads: std::sync::atomic::AtomicUsize::new(0),
        backup_puts: std::sync::atomic::AtomicUsize::new(0),
    });
    let ctx = CancellationToken::new();
    let context = || ScannerCheckpointPersistContext {
        ctx: &ctx,
        expected_publication_epoch: publication_epoch,
        cycle,
        leader_epoch,
    };
    let mut checkpoint = DataUsageCache::default();
    checkpoint.info.name = "checkpoint-recovery".to_string();
    checkpoint.info.source = Some(DataUsageCacheSource::new(0, 0));
    checkpoint.info.scan_checkpoint = Some(crate::DataUsageScanCheckpoint::new(
        "checkpoint-recovery/first".to_string(),
        crate::DataUsageScanCheckpointReason::Objects,
    ));
    assert!(matches!(
        persist_scanner_checkpoint(
            store.clone(),
            fence_store.clone(),
            context(),
            cache_name,
            &Arc::new(checkpoint.clone()),
            &mut revisions
        )
        .await,
        ScannerCheckpointPersistResult::Skipped
    ));
    assert_eq!(revisions, initial_revisions);
    assert_eq!(
        DataUsageCache::read_revisions(set.clone(), cache_name)
            .await
            .expect("read after failed save"),
        initial_revisions
    );

    checkpoint
        .info
        .scan_checkpoint
        .as_mut()
        .expect("checkpoint cursor")
        .resume_after = "checkpoint-recovery/second".to_string();
    let reads = store.reads.load(Ordering::SeqCst);
    assert!(matches!(
        persist_scanner_checkpoint(
            store.clone(),
            fence_store.clone(),
            context(),
            cache_name,
            &Arc::new(checkpoint.clone()),
            &mut revisions
        )
        .await,
        ScannerCheckpointPersistResult::Saved
    ));
    assert_eq!(store.reads.load(Ordering::SeqCst), reads, "successful PUTs supply both revisions");
    assert_ne!(revisions, initial_revisions);
    let mut loaded = DataUsageCache::default();
    loaded.load(set.clone(), cache_name).await.expect("load recovered checkpoint");
    assert_eq!(
        loaded.info.scan_checkpoint, checkpoint.info.scan_checkpoint,
        "next snapshot must become durable"
    );

    let path = path_join_buf(&[crate::BUCKET_META_PREFIX, cache_name]);
    let backup_path = format!("{path}.bkp");
    let backup_before = crate::data_usage_define::read_config_revision(set.clone(), &backup_path)
        .await
        .expect("read backup before losing quorum");
    let backup_puts_before = store.backup_puts.load(Ordering::SeqCst);
    for (cursor, backup_unavailable, expected_puts) in [
        ("degraded", true, backup_puts_before + 1),
        ("quorum-restored", false, backup_puts_before + 1),
        ("backup-updated", false, backup_puts_before + 2),
    ] {
        checkpoint.info.scan_checkpoint = Some(crate::DataUsageScanCheckpoint::new(
            format!("checkpoint-recovery/{cursor}"),
            crate::DataUsageScanCheckpointReason::Objects,
        ));
        store.backup_unavailable.store(backup_unavailable, Ordering::SeqCst);
        if cursor == "quorum-restored" {
            assert!(
                revisions
                    .matches_current_for_resume(store.clone(), cache_name)
                    .await
                    .expect("revalidate the primary with a now-readable backup"),
                "backup recovery must allow the same walk to resume after yielding the cache lease"
            );
        }
        let result = persist_scanner_checkpoint(
            store.clone(),
            fence_store.clone(),
            context(),
            cache_name,
            &Arc::new(checkpoint.clone()),
            &mut revisions,
        )
        .await;
        assert!(matches!(result, ScannerCheckpointPersistResult::Saved), "{cursor}: {result:?}");
        assert_eq!(
            store.backup_puts.load(Ordering::SeqCst),
            expected_puts,
            "{cursor}: only attempt a backup write with a known revision"
        );
        loaded
            .load(set.clone(), cache_name)
            .await
            .expect("load latest durable cursor");
        assert_eq!(loaded.info.scan_checkpoint, checkpoint.info.scan_checkpoint, "{cursor}");
    }
    let backup_after = crate::data_usage_define::read_config_revision(set.clone(), &backup_path)
        .await
        .expect("read backup after it becomes writable again");
    assert_ne!(backup_before, backup_after);

    checkpoint
        .info
        .scan_checkpoint
        .as_mut()
        .expect("checkpoint cursor")
        .resume_after = "checkpoint-recovery/lost-response".to_string();
    let reads = store.reads.load(Ordering::SeqCst);
    store.lose_primary_response.store(true, Ordering::SeqCst);
    assert!(matches!(
        persist_scanner_checkpoint(
            store.clone(),
            fence_store.clone(),
            context(),
            cache_name,
            &Arc::new(checkpoint.clone()),
            &mut revisions
        )
        .await,
        ScannerCheckpointPersistResult::Saved
    ));
    assert_eq!(
        store.reads.load(Ordering::SeqCst),
        reads + 1,
        "reconciliation supplies the matching object's ETag"
    );
    assert_eq!(
        revisions,
        DataUsageCache::read_revisions(set.clone(), cache_name)
            .await
            .expect("committed revisions")
    );

    let saved_revisions = revisions.clone();
    checkpoint
        .info
        .scan_checkpoint
        .as_mut()
        .expect("checkpoint cursor")
        .resume_after = "checkpoint-recovery/third".to_string();
    let reads = store.reads.load(Ordering::SeqCst);
    store.omit_primary_etag.store(true, Ordering::SeqCst);
    assert!(matches!(
        persist_scanner_checkpoint(
            store.clone(),
            fence_store,
            context(),
            cache_name,
            &Arc::new(checkpoint.clone()),
            &mut revisions
        )
        .await,
        ScannerCheckpointPersistResult::RetryBucket(_)
    ));
    assert_eq!(
        store.reads.load(Ordering::SeqCst),
        reads,
        "do not adopt a primary revision from a later read"
    );
    assert_eq!(revisions, saved_revisions, "a missing commit revision must not rebase the writer");
    loaded
        .load(set.clone(), cache_name)
        .await
        .expect("load committed checkpoint after refresh failure");
    assert_eq!(
        loaded.info.scan_checkpoint, checkpoint.info.scan_checkpoint,
        "PUT completed before revision refresh failed"
    );
    assert_ne!(
        DataUsageCache::read_revisions(set, cache_name)
            .await
            .expect("read committed revisions"),
        saved_revisions
    );
}

#[derive(Debug)]
struct CheckpointFenceStore {
    before: Vec<u8>,
    after: Vec<u8>,
    fail_on_read: Option<usize>,
    reads: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl crate::storage_api::owner::ObjectIO for CheckpointFenceStore {
    type Error = crate::EcstoreError;
    type RangeSpec = crate::storage_api::owner::HTTPRangeSpec;
    type HeaderMap = http::HeaderMap;
    type ObjectOptions = crate::ScannerObjectOptions;
    type ObjectInfo = crate::ScannerObjectInfo;
    type GetObjectReader = crate::ScannerGetObjectReader;
    type PutObjectReader = crate::ScannerPutObjReader;

    async fn get_object_reader(
        &self,
        bucket: &str,
        object: &str,
        _range: Option<Self::RangeSpec>,
        _headers: Self::HeaderMap,
        _opts: &Self::ObjectOptions,
    ) -> crate::EcstoreResult<Self::GetObjectReader> {
        assert_eq!(bucket, RUSTFS_META_BUCKET);
        assert_eq!(object, DATA_USAGE_BLOOM_NAME_PATH.as_str(), "global store must only read the cycle fence");
        let read = self.reads.fetch_add(1, Ordering::SeqCst);
        if self.fail_on_read == Some(read) {
            return Err(crate::EcstoreError::other("injected global fence read failure"));
        }
        let state = if read == 0 { &self.before } else { &self.after };
        Ok(crate::ScannerGetObjectReader {
            stream: Box::new(std::io::Cursor::new(state.clone())),
            object_info: crate::ScannerObjectInfo::default(),
            buffered_body: None,
            body_source: Default::default(),
        })
    }

    async fn put_object(
        &self,
        _bucket: &str,
        _object: &str,
        _data: &mut Self::PutObjectReader,
        _opts: &Self::ObjectOptions,
    ) -> crate::EcstoreResult<Self::ObjectInfo> {
        panic!("checkpoint persistence must never write through the global fence store");
    }
}

#[tokio::test]
#[serial]
async fn checkpoint_rejects_unreadable_or_changed_global_fence() {
    let (_temp_dir, store) = setup_two_pool_scanner_store().await;
    store
        .make_bucket("checkpoint-bucket", &MakeBucketOptions::default())
        .await
        .expect("bucket that owns the checkpoint");
    let set = &store.pools[1].disk_set[0];
    let publication_epoch = scanner_publication_epoch(set.clone()).await.expect("idle set admission");
    let cycle = 41341;
    let leader_epoch = 17;
    let valid = crate::scanner::encode_scanner_cycle_fence_for_test(cycle, leader_epoch);
    let ctx = CancellationToken::new();
    let mut checkpoint = DataUsageCache::default();
    checkpoint.info.name = "checkpoint-bucket".to_string();
    checkpoint.info.next_cycle = cycle;
    checkpoint.info.leader_epoch = leader_epoch;

    for (case, before, after, fail_on_read, expected_reads) in [
        (
            "cycle_changed",
            valid.clone(),
            crate::scanner::encode_scanner_cycle_fence_for_test(cycle + 1, leader_epoch),
            None,
            2,
        ),
        (
            "leader_changed",
            valid.clone(),
            crate::scanner::encode_scanner_cycle_fence_for_test(cycle, leader_epoch + 1),
            None,
            2,
        ),
        ("post_save_corrupt", valid.clone(), vec![0; 7], None, 2),
        ("post_save_read_failure", valid.clone(), valid.clone(), Some(1), 2),
        ("pre_save_corrupt", vec![0; 7], valid.clone(), None, 1),
        ("pre_save_read_failure", valid.clone(), valid.clone(), Some(0), 1),
    ] {
        let cache_name = format!("checkpoint-bucket/{case}/.usage-cache.bin");
        DataUsageCache::default()
            .save(set.clone(), &cache_name)
            .await
            .expect("seed checkpoint cache");
        let mut revisions = DataUsageCache::read_revisions(set.clone(), &cache_name)
            .await
            .expect("read seeded revisions");
        let initial = revisions.clone();
        let fence_store = Arc::new(CheckpointFenceStore {
            before,
            after,
            fail_on_read,
            reads: std::sync::atomic::AtomicUsize::new(0),
        });
        assert!(
            matches!(
                persist_scanner_checkpoint(
                    set.clone(),
                    fence_store.clone(),
                    ScannerCheckpointPersistContext {
                        ctx: &ctx,
                        expected_publication_epoch: publication_epoch,
                        cycle,
                        leader_epoch
                    },
                    &cache_name,
                    &Arc::new(checkpoint.clone()),
                    &mut revisions,
                )
                .await,
                ScannerCheckpointPersistResult::FenceChanged
            ),
            "unreadable or changed global fence must reject checkpoint success: {case}"
        );
        assert_eq!(fence_store.reads.load(Ordering::SeqCst), expected_reads, "global fence checks: {case}");
        assert_eq!(revisions, initial, "rejected checkpoint must not refresh caller revisions: {case}");
        let persisted = DataUsageCache::read_revisions(set.clone(), &cache_name)
            .await
            .expect("read persisted checkpoint");
        if expected_reads == 1 {
            assert_eq!(persisted, initial, "pre-save rejection must not mutate persisted caches: {case}");
        } else {
            assert_ne!(persisted, initial, "post-save fence check must run after a real cache write: {case}");
        }
    }
}

pub(crate) async fn wait_for_namespace_commit_tails(store: &ECStore) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while ecstore_namespace_commits_pending(store) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("namespace commit tails should drain before the scanner fixture runs");
}

#[tokio::test]
#[serial]
async fn checkpoint_fixture_bucket_identity_uses_its_set_instance_owner() {
    let (_first_dir, first) = setup_two_pool_scanner_store().await;
    first
        .make_bucket("checkpoint-identity", &MakeBucketOptions::default())
        .await
        .expect("first instance bucket");
    let first_identity =
        scanner_bucket_checkpoint_identity(&first.pools[0].disk_set[0], "checkpoint-identity", 0, 7, HealScanMode::Normal)
            .await
            .expect("first durable identity lookup")
            .expect("first durable identity");
    let (_second_dir, second) = setup_two_pool_scanner_store().await;
    second
        .make_bucket("checkpoint-identity", &MakeBucketOptions::default())
        .await
        .expect("second instance bucket");
    let second_identity =
        scanner_bucket_checkpoint_identity(&second.pools[0].disk_set[0], "checkpoint-identity", 0, 7, HealScanMode::Normal)
            .await
            .expect("second durable identity lookup")
            .expect("second durable identity");
    assert_ne!(first_identity.bucket_incarnation, second_identity.bucket_incarnation);
    assert_eq!(
        scanner_bucket_checkpoint_identity(&first.pools[0].disk_set[0], "checkpoint-identity", 0, 7, HealScanMode::Normal)
            .await
            .expect("first owner remains bound"),
        Some(first_identity)
    );
    assert!(
        scanner_bucket_checkpoint_identity(&first.pools[0].disk_set[0], "missing-checkpoint-bucket", 0, 7, HealScanMode::Normal)
            .await
            .expect("missing identity must be distinguished from a read failure")
            .is_none()
    );
}

#[tokio::test]
#[serial]
async fn scanner_cache_locks_block_same_source_workers() {
    let (_temp_dir, store) = setup_two_pool_scanner_store().await;
    let set = &store.pools[0].disk_set[0];
    let source = DataUsageCacheSource::new(0, 0);
    let cache_name = "photos/.usage-cache.bin";

    let guards = acquire_scanner_cache_locks(set.as_ref(), cache_name, source)
        .await
        .expect("scanner cache locks should be acquired");
    let scoped_lock = set
        .new_ns_lock(RUSTFS_META_BUCKET, &scanner_cache_lock_resource(cache_name, source))
        .await
        .expect("scoped scanner cache lock should be created");
    let scoped_err = scoped_lock
        .get_write_lock_quiet(Duration::from_millis(100))
        .await
        .expect_err("same-source workers must be blocked while scanner cache lock is held");
    assert!(matches!(scoped_err, LockError::Timeout { .. } | LockError::AlreadyLocked { .. }));

    drop(guards);
    acquire_scanner_cache_locks(set.as_ref(), cache_name, source)
        .await
        .expect("scanner cache locks should be released when guards drop");
}

#[tokio::test]
#[serial]
async fn scanner_cache_locks_allow_cross_source_workers() {
    let (_temp_dir, store) = setup_two_pool_scanner_store().await;
    let first_set = &store.pools[0].disk_set[0];
    let second_set = &store.pools[1].disk_set[0];
    let cache_name = "photos/.usage-cache.bin";

    let first = acquire_scanner_cache_locks(first_set.as_ref(), cache_name, DataUsageCacheSource::new(0, 0))
        .await
        .expect("first source scanner cache locks should be acquired");
    let second = acquire_scanner_cache_locks(second_set.as_ref(), cache_name, DataUsageCacheSource::new(1, 0))
        .await
        .expect("different source scanner cache locks should not contend");

    assert!(!first.is_lock_lost());
    assert!(!second.is_lock_lost());
}

#[tokio::test]
async fn scanner_set_cache_admission_tracks_owner_snapshot_and_fails_closed() {
    let (_temp_dir, store) = setup_two_pool_scanner_store().await;
    let set = store.pools[0].disk_set[0].clone();

    assert!(
        set.scanner_data_usage_publication_admission_guard().await.is_some(),
        "a set should refresh the idle owner snapshot before its first publication"
    );
    assert!(!store.scanner_data_usage_publication_blocked().await);
    assert!(
        set.scanner_data_usage_publication_admission_guard().await.is_some(),
        "an idle owner snapshot should admit the set cache"
    );

    let mut pool_stats = vec![EcstoreRebalanceStats::default(); store.pools.len()];
    pool_stats[0] = EcstoreRebalanceStats {
        participating: true,
        info: EcstoreRebalanceInfo {
            start_time: Some(OffsetDateTime::now_utc()),
            status: EcstoreRebalStatus::Started,
            ..Default::default()
        },
        ..Default::default()
    };
    *store.rebalance_meta.write().await = Some(EcstoreRebalanceMeta {
        id: Uuid::new_v4().to_string(),
        pool_stats,
        ..Default::default()
    });
    assert!(store.scanner_data_usage_publication_blocked().await);
    assert!(
        set.scanner_data_usage_publication_admission_guard().await.is_none(),
        "active movement must keep set cache publication blocked"
    );

    *store.rebalance_meta.write().await = None;
    assert!(!store.scanner_data_usage_publication_blocked().await);
    assert!(
        set.scanner_data_usage_publication_admission_guard().await.is_some(),
        "an idle owner refresh must make set cache publication live again"
    );
}

#[tokio::test]
#[serial]
async fn scanner_cycle_is_deferred_while_rebalance_is_active() {
    let (_temp_dir, store) = setup_two_pool_scanner_store().await;
    let mut pool_stats = vec![EcstoreRebalanceStats::default(); store.pools.len()];
    pool_stats[0] = EcstoreRebalanceStats {
        participating: true,
        info: EcstoreRebalanceInfo {
            start_time: Some(OffsetDateTime::now_utc()),
            status: EcstoreRebalStatus::Started,
            ..Default::default()
        },
        ..Default::default()
    };
    *store.rebalance_meta.write().await = Some(EcstoreRebalanceMeta {
        id: Uuid::new_v4().to_string(),
        pool_stats,
        ..Default::default()
    });
    assert!(store.scanner_data_movement_active().await);

    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default());
    let (updates, mut receiver) = mpsc::channel(1);
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        ScannerIOCycle::nsscanner_with_status(store.as_ref(), ctx, budget, updates, 1, 1, HealScanMode::Normal),
    )
    .await
    .expect("rebalance-deferred scanner cycle should finish")
    .expect("rebalance-deferred scanner cycle should succeed");

    assert_eq!(result.status, ScannerCycleStatus::Deferred(ScannerCycleDeferReason::DataMovement));
    assert!(receiver.recv().await.is_none(), "rebalance-deferred cycle must not publish usage");
}

#[tokio::test]
#[serial]
async fn scanner_cycle_is_deferred_while_terminal_decommission_is_blocked() {
    let (_temp_dir, store) = setup_two_pool_scanner_store().await;
    for decommission in [
        EcstorePoolDecommissionInfo {
            failed: true,
            ..Default::default()
        },
        EcstorePoolDecommissionInfo {
            canceled: true,
            ..Default::default()
        },
    ] {
        store.pool_meta.write().await.pools[0].decommission = Some(decommission);
        assert!(store.scanner_data_usage_publication_blocked().await);

        let ctx = CancellationToken::new();
        let budget = ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default());
        let (updates, mut receiver) = mpsc::channel(1);
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            ScannerIOCycle::nsscanner_with_status(store.as_ref(), ctx, budget, updates, 1, 1, HealScanMode::Normal),
        )
        .await
        .expect("terminal-decommission-deferred scanner cycle should finish")
        .expect("terminal-decommission-deferred scanner cycle should succeed");

        assert_eq!(result.status, ScannerCycleStatus::Deferred(ScannerCycleDeferReason::DataMovement));
        assert!(receiver.recv().await.is_none(), "blocked cycle must not publish usage");
    }
}

#[tokio::test]
#[serial]
async fn scoped_scan_production_entry_preserves_deep_and_full_maintenance_work() {
    let (_temp_dir, store) = setup_two_pool_scanner_store().await;
    clear_dirty_usage_buckets_for_tests();
    for bucket in ["hot-bucket", "cold-bucket"] {
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut reader = ScannerPutObjReader::from_vec(b"initial".to_vec());
        store.pools[0].disk_set[0]
            .put_object(bucket, "initial", &mut reader, &ScannerObjectOptions::default())
            .await
            .expect("initial object should persist");
    }
    wait_for_namespace_commit_tails(store.as_ref()).await;
    let mut baseline = None;
    for (index, (scan_mode, requires_full_scan, explicit_scope)) in [
        (HealScanMode::Normal, true, false),
        (HealScanMode::Normal, false, false),
        (HealScanMode::Deep, false, false),
        (HealScanMode::Normal, true, false),
        (HealScanMode::Deep, false, true),
        (HealScanMode::Normal, true, true),
    ]
    .into_iter()
    .enumerate()
    {
        if index > 0 {
            let mutated_bucket = if index == 1 { "hot-bucket" } else { "cold-bucket" };
            let mut reader = ScannerPutObjReader::from_vec(b"maintenance".to_vec());
            store.pools[0].disk_set[0]
                .put_object(mutated_bucket, &format!("added-{index}"), &mut reader, &ScannerObjectOptions::default())
                .await
                .expect("maintenance object should persist");
            wait_for_namespace_commit_tails(store.as_ref()).await;
            // Only the hot bucket is in the dirty-usage hint. The ordinary
            // dirty cycle exercises bucket-scoped reuse; object-level segment
            // hints remain activation-gated.
            if index == 1 {
                record_dirty_usage_object("hot-bucket", &format!("added-{index}"));
            } else {
                record_dirty_usage_bucket("hot-bucket");
            }
        }
        let requested_scope = if explicit_scope {
            ScannerBucketScanScope::from_dirty_buckets(
                HashSet::from(["hot-bucket".to_string()]),
                HashMap::new(),
                DataUsageScanPlanDigest([7; 32]),
            )
        } else {
            ScannerBucketScanScope::default()
        };
        let ctx = CancellationToken::new();
        let budget = ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default());
        let (updates, mut receiver) = mpsc::channel(1);
        let (observer, observed_scope) = tokio::sync::oneshot::channel();
        let cycle = u64::try_from(index + 1).expect("test cycle should fit");
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            nsscanner_with_storage_status_scoped(
                store.as_ref(),
                ScannerCycleRequest {
                    owner_ctx: ctx.clone(),
                    ctx,
                    budget,
                    updates,
                    want_cycle: cycle,
                    leader_epoch: 11,
                    scan_mode,
                    scan_scope: requested_scope,
                    persisted_usage_baseline: baseline,
                    completed_bucket_baseline: Ok(None),
                    observed_usage_candidate: None,
                    requires_full_scan,
                    resolved_scope_observer: Some(observer),
                    post_walk_hook: None,
                    post_walk_gate: None,
                    peer_observations: None,
                    service_cohort: None,
                },
            ),
        )
        .await
        .expect("cycle should finish within the test deadline")
        .expect("cycle should succeed");
        assert_eq!(result.status, ScannerCycleStatus::Complete, "cycle {cycle}");
        let resolved = observed_scope.await.expect("production resolver should report its scope");
        if index == 1 {
            assert_eq!(
                resolved.selected_buckets.as_deref(),
                Some(&HashSet::from(["hot-bucket".to_string()])),
                "ordinary dirty work must retain the existing planner"
            );
            assert!(
                resolved.prefix_scope_for("hot-bucket").is_none(),
                "production segment reuse must remain disabled before activation"
            );
        } else {
            assert!(resolved.is_default(), "cycle {cycle} must visit the full maintenance scope");
        }
        let mut snapshot = receiver.recv().await.expect("cycle should publish a snapshot");
        assert!(snapshot.usage_snapshot_complete, "cycle {cycle}");
        let expected_hot_count = if index >= 1 { 2 } else { 1 };
        let expected_cold_count = if index >= 2 {
            u64::try_from(index).expect("count should fit")
        } else {
            1
        };
        assert_eq!(snapshot.buckets_usage["cold-bucket"].objects_count, expected_cold_count);
        assert_eq!(snapshot.buckets_usage["hot-bucket"].objects_count, expected_hot_count);
        assert_eq!(snapshot.scanner_cycle, Some(cycle));
        assert_eq!(snapshot.scanner_epoch, Some(11));
        snapshot.usage_snapshot_converged = Some(true);
        baseline = Some(Bytes::from(serde_json::to_vec(&snapshot).expect("complete baseline should encode")));
    }
    clear_dirty_usage_buckets_for_tests();
}

#[tokio::test]
#[serial]
async fn scoped_scan_same_cycle_maintenance_rewalks_after_root_delivery_failure() {
    for (scan_mode, requires_full_scan) in [
        (HealScanMode::Normal, false),
        (HealScanMode::Deep, false),
        (HealScanMode::Normal, true),
    ] {
        let (_temp_dir, store) = setup_two_pool_scanner_store().await;
        clear_dirty_usage_buckets_for_tests();
        for bucket in ["hot-bucket", "cold-bucket"] {
            store
                .make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("bucket should be created");
            let mut reader = ScannerPutObjReader::from_vec(b"initial".to_vec());
            store.pools[0].disk_set[0]
                .put_object(bucket, "initial", &mut reader, &ScannerObjectOptions::default())
                .await
                .expect("initial object should persist");
            let lock = store.pools[0].disk_set[0]
                .new_ns_lock(bucket, "initial")
                .await
                .expect("fixture namespace lock should be created");
            let _settled = lock
                .get_write_lock(Duration::from_secs(30))
                .await
                .expect("fixture rename tail should finish before the usage scan");
        }
        wait_for_namespace_commit_tails(&store).await;
        let ctx = CancellationToken::new();
        let budget = ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default());
        let (updates, receiver) = mpsc::channel(1);
        drop(receiver);
        let failed = tokio::time::timeout(
            Duration::from_secs(30),
            nsscanner_with_storage_status_scoped(
                store.as_ref(),
                ScannerCycleRequest {
                    owner_ctx: ctx.clone(),
                    ctx,
                    budget,
                    updates,
                    want_cycle: 7,
                    leader_epoch: 11,
                    scan_mode: HealScanMode::Normal,
                    scan_scope: ScannerBucketScanScope::default(),
                    persisted_usage_baseline: None,
                    completed_bucket_baseline: Ok(None),
                    observed_usage_candidate: None,
                    requires_full_scan: false,
                    resolved_scope_observer: None,
                    post_walk_hook: None,
                    post_walk_gate: None,
                    peer_observations: None,
                    service_cohort: None,
                },
            ),
        )
        .await
        .expect("normal scan should finish")
        .expect_err("root delivery must fail after bucket cache persistence");
        assert!(failed.to_string().contains("receiver closed"), "{failed}");
        let cache_name = path_join_buf(&["cold-bucket", DATA_USAGE_CACHE_NAME]);
        let mut cached = DataUsageCache::default();
        cached
            .load(store.pools[0].disk_set[0].clone(), &cache_name)
            .await
            .expect("normal bucket cache should have committed");
        assert!(cached.info.snapshot_complete);
        assert_eq!(cached.info.next_cycle, 7);
        assert_eq!(
            cached
                .checked_flatten("cold-bucket")
                .expect("cached root should be valid")
                .objects,
            1
        );

        let mut reader = ScannerPutObjReader::from_vec(b"maintenance".to_vec());
        store.pools[0].disk_set[0]
            .put_object("cold-bucket", "new", &mut reader, &ScannerObjectOptions::default())
            .await
            .expect("new cold object should persist");
        wait_for_namespace_commit_tails(&store).await;
        record_dirty_usage_bucket("hot-bucket");
        if scan_mode == HealScanMode::Normal && !requires_full_scan {
            record_dirty_usage_bucket("cold-bucket");
        }
        let ctx = CancellationToken::new();
        let budget = ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default());
        let (updates, mut receiver) = mpsc::channel(1);
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            nsscanner_with_storage_status_scoped(
                store.as_ref(),
                ScannerCycleRequest {
                    owner_ctx: ctx.clone(),
                    ctx,
                    budget,
                    updates,
                    want_cycle: 7,
                    leader_epoch: 11,
                    scan_mode,
                    scan_scope: ScannerBucketScanScope::default(),
                    persisted_usage_baseline: None,
                    completed_bucket_baseline: Ok(None),
                    observed_usage_candidate: None,
                    requires_full_scan,
                    resolved_scope_observer: None,
                    post_walk_hook: None,
                    post_walk_gate: None,
                    peer_observations: None,
                    service_cohort: None,
                },
            ),
        )
        .await
        .expect("maintenance scan should finish")
        .expect("maintenance scan should succeed");
        assert_eq!(result.status, ScannerCycleStatus::Complete);
        let snapshot = receiver.recv().await.expect("maintenance snapshot should be published");
        assert_eq!(snapshot.scanner_cycle, Some(7));
        assert_eq!(
            snapshot.buckets_usage["cold-bucket"].objects_count, 2,
            "{scan_mode:?}/full={requires_full_scan} must not replay the same-cycle Normal root"
        );
        clear_dirty_usage_buckets_for_tests();
    }
}

#[tokio::test]
async fn data_usage_publish_fails_when_receiver_is_closed() {
    let (updates, receiver) = mpsc::channel(1);
    drop(receiver);

    let err = send_data_usage_update(&updates, DataUsageInfo::default())
        .await
        .expect_err("closed usage receiver must reject the scanner update");

    assert!(err.to_string().contains("receiver closed"));
}

#[tokio::test]
async fn data_usage_publish_rejects_a_second_terminal_update_without_blocking() {
    for (status, data_usage_info) in [
        (ScannerCycleStatus::Complete, DataUsageInfo::default()),
        (
            ScannerCycleStatus::Superseded,
            DataUsageInfo {
                scanner_cycle: Some(7),
                ..Default::default()
            },
        ),
    ] {
        let (updates, mut receiver) = mpsc::channel(1);
        let pending = ScannerCyclePendingBuckets::new();
        assert!(
            publish_usage_snapshot(&updates, status, &pending, data_usage_info)
                .await
                .expect("first terminal update should be accepted")
        );

        let err = tokio::time::timeout(
            Duration::from_secs(1),
            publish_usage_snapshot(&updates, status, &pending, DataUsageInfo::default()),
        )
        .await
        .expect("a full terminal update must fail without waiting")
        .expect_err("a second terminal update must be rejected");
        assert!(err.to_string().contains("already queued"));
        assert!(receiver.try_recv().is_ok(), "the first terminal update must remain owned by the receiver");
        assert!(receiver.try_recv().is_err(), "the rejected second update must not enter the channel");
    }
}

#[tokio::test]
#[serial]
async fn multi_pool_scanner_cycle_publishes_combined_usage() {
    let (_temp_dir, store) = setup_two_pool_scanner_store().await;
    let bucket = format!("scanner-union-{}", Uuid::new_v4().simple());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("bucket should be created across both pools");

    for (pool_index, (object, body)) in [("pool-a", b"first".as_slice()), ("pool-b", b"second".as_slice())]
        .into_iter()
        .enumerate()
    {
        let mut reader = ScannerPutObjReader::from_vec(body.to_vec());
        store.pools[pool_index].disk_set[0]
            .put_object(&bucket, object, &mut reader, &ScannerObjectOptions::default())
            .await
            .expect("object should be written to its selected pool");

        // Quorum ACK can precede tail publication on the disk chosen to scan.
        let lock = store.pools[pool_index].disk_set[0]
            .new_ns_lock(&bucket, object)
            .await
            .expect("fixture namespace lock should be created");
        let _settled = lock
            .get_write_lock(Duration::from_secs(30))
            .await
            .expect("fixture rename tail should finish before the usage scan");
    }

    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default());
    let (updates, mut receiver) = mpsc::channel(1);
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        ScannerIOCycle::nsscanner_with_status(store.as_ref(), ctx, budget, updates, 1, 1, HealScanMode::Normal),
    )
    .await
    .expect("multi-pool scanner cycle should finish")
    .expect("multi-pool scanner cycle should succeed");

    assert_eq!(result.status, ScannerCycleStatus::Complete);
    let usage = receiver.recv().await.expect("complete scanner cycle should publish usage");
    let bucket_usage = usage
        .buckets_usage
        .get(&bucket)
        .expect("combined bucket usage should be present");
    assert_eq!(bucket_usage.objects_count, 2, "{usage:?}");
    assert_eq!(bucket_usage.size, 11);
    assert_eq!(usage.objects_total_count, 2);
    assert_eq!(usage.objects_total_size, 11);
    assert!(
        receiver.recv().await.is_none(),
        "a scanner cycle must publish at most one terminal usage snapshot"
    );
}

#[tokio::test]
#[serial]
async fn pending_put_commit_keeps_scanner_walk_live_and_publishes_authority() {
    let (_temp_dir, store) = setup_two_pool_scanner_store().await;
    let bucket = format!("scanner-pending-put-{}", Uuid::new_v4().simple());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("bucket should be created across both pools");
    for (pool_index, (object, body)) in [("pool-a", b"first".as_slice()), ("pool-b", b"second".as_slice())]
        .into_iter()
        .enumerate()
    {
        let mut reader = ScannerPutObjReader::from_vec(body.to_vec());
        let set = &store.pools[pool_index].disk_set[0];
        let lock = set.new_ns_lock(&bucket, object).await.expect("fixture namespace lock");
        let guard = WriteCommitGuard::acquire(&lock, Duration::from_secs(30))
            .await
            .expect("fixture write owner");
        let mut opts = ScannerObjectOptions {
            write_completion: WriteCompletion::TailDrained,
            ..Default::default()
        };
        opts.add_write_commit_guard(&guard);
        set.put_object(&bucket, object, &mut reader, &opts)
            .await
            .expect("fixture objects must finish their rename fanouts before scanning");
    }

    let mut pending = Some(ecstore_hold_namespace_commit(store.as_ref()));
    let mut previous_activity_digest = None;
    let mut structural_plan_digest = None;
    for (cycle, commit_pending) in [(1, true), (2, false)] {
        if !commit_pending {
            drop(pending.take());
        }
        assert_eq!(ecstore_namespace_commits_pending(store.as_ref()), commit_pending);
        assert!(
            !store.scanner_data_usage_publication_blocked().await,
            "an ordinary PUT commit is namespace activity, not a publication barrier"
        );
        assert!(!store.scanner_data_movement_pause_status().await.paused);
        let activity = crate::scanner::probe_scanner_activity(store.as_ref(), false)
            .await
            .expect("the fixture activity should be observable");
        let activity_digest = crate::scanner::scanner_activity_snapshot_digest(&activity);
        if let Some(previous) = previous_activity_digest.replace(activity_digest) {
            assert_ne!(previous, activity_digest, "draining a namespace commit must change the publication proof");
        }
        let ctx = CancellationToken::new();
        let budget = ScannerCycleBudget::new_with_progress_tracking(&ctx, ScannerCycleBudgetConfig::default());
        let (updates, mut receiver) = mpsc::channel(1);
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            ScannerIOCycle::nsscanner_with_status(
                store.as_ref(),
                ctx,
                Arc::clone(&budget),
                updates,
                cycle,
                1,
                HealScanMode::Normal,
            ),
        )
        .await
        .expect("namespace scanning must finish while a PUT commit is pending")
        .expect("namespace scanning must remain available during a pending PUT commit");
        assert_eq!(result.activity_digest(), Some(activity_digest));
        if commit_pending {
            assert_eq!(budget.progress().0, 2, "the pending commit must not suppress actual object traversal");
        }
        assert_eq!(
            result.status,
            ScannerCycleStatus::Complete,
            "a pending PUT commit shades its bucket; it no longer supersedes the walk"
        );
        let usage = receiver
            .recv()
            .await
            .expect("the completed walk should produce a usage candidate");
        assert_eq!(usage.usage_snapshot_converged, Some(true));
        assert!(!usage.usage_snapshot_observational);
        assert_eq!(usage.scanner_cycle, Some(cycle));
        assert_eq!(usage.objects_total_count, 2);
        assert_eq!(usage.objects_total_size, 11);
        assert_eq!(usage.usage_snapshot_set_states.len(), 2);
        for state in &usage.usage_snapshot_set_states {
            let digest = state
                .scan_plan_digest
                .expect("each set must retain its structural cache identity");
            assert_eq!(*structural_plan_digest.get_or_insert(digest), digest);
        }
        let bucket_usage = usage.buckets_usage.get(&bucket).expect("the walked bucket must be present");
        assert_eq!(bucket_usage.objects_count, 2);
        assert_eq!(bucket_usage.size, 11);
        assert!(receiver.recv().await.is_none(), "each walk must emit exactly one terminal candidate");
    }
}

#[tokio::test]
#[serial]
async fn multi_pool_scanner_cycle_zero_fills_bucket_absent_from_first_pool() {
    let (_temp_dir, store) = setup_two_pool_scanner_store().await;
    let bucket = format!("scanner-second-pool-{}", Uuid::new_v4().simple());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("bucket and its authoritative metadata should be created");
    let body = b"second-only";
    let mut reader = ScannerPutObjReader::from_vec(body.to_vec());
    store.pools[1]
        .put_object(&bucket, "pool-b", &mut reader, &ScannerObjectOptions::default())
        .await
        .expect("object should be written only to the second pool");
    {
        let lock = store.pools[1].disk_set[0]
            .new_ns_lock(&bucket, "pool-b")
            .await
            .expect("fixture namespace lock should be created");
        let _settled = lock
            .get_write_lock(Duration::from_secs(30))
            .await
            .expect("fixture rename tail should finish before the usage scan");
    }
    store.pools[0]
        .delete_bucket(&bucket, &DeleteBucketOptions::default())
        .await
        .expect("bucket should be removed from the first pool only");
    init_bucket_metadata_sys_for_scanner_tests(store.clone()).await;

    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default());
    let (updates, mut receiver) = mpsc::channel(1);
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        ScannerIOCycle::nsscanner_with_status(store.as_ref(), ctx, budget, updates, 1, 1, HealScanMode::Normal),
    )
    .await
    .expect("second-pool-only scanner cycle should finish")
    .expect("second-pool-only scanner cycle should succeed");

    assert_eq!(result.status, ScannerCycleStatus::Complete);
    let usage = receiver.recv().await.expect("complete scanner cycle should publish usage");
    let bucket_usage = usage
        .buckets_usage
        .get(&bucket)
        .expect("second-pool-only bucket usage should be present");
    assert_eq!(bucket_usage.objects_count, 1);
    assert_eq!(bucket_usage.size, u64::try_from(body.len()).expect("test body length should fit u64"));
    assert_eq!(usage.objects_total_count, 1);
    assert_eq!(
        usage.objects_total_size,
        u64::try_from(body.len()).expect("test body length should fit u64")
    );
}

#[tokio::test]
async fn scanner_item_object_lock_uses_cached_config() {
    let temp_dir = std::env::temp_dir();
    let cached = Arc::new(ObjectLockConfiguration {
        object_lock_enabled: Some("Enabled".to_owned()),
        ..Default::default()
    });
    let item = ScannerItem {
        path: temp_dir.join("object").to_string_lossy().to_string(),
        bucket: "bucket".to_string(),
        prefix: String::new(),
        object_name: "object".to_string(),
        file_type: std::fs::metadata(&temp_dir)
            .expect("temp dir metadata should be readable")
            .file_type(),
        lifecycle: None,
        hourly_lifecycle: None,
        object_lock: Some(cached.clone()),
        replication: None,
        heal_scope: None,
        heal_enabled: false,
        heal_bitrot: false,
        debug: false,
        notification_bucket_incarnation: None,
    };

    let resolved = object_lock_config_for_scanner_item(&item)
        .await
        .expect("cached object-lock config should resolve");

    assert!(Arc::ptr_eq(&resolved, &cached));
}

#[test]
fn object_lock_config_enabled_accepts_enabled_only() {
    let enabled = ObjectLockConfiguration {
        object_lock_enabled: Some("Enabled".to_owned()),
        ..Default::default()
    };

    assert!(object_lock_config_enabled(&enabled));
    assert!(!object_lock_config_enabled(&ObjectLockConfiguration::default()));
}

#[test]
#[serial]
fn dirty_usage_snapshot_clear_preserves_newer_generation() {
    clear_dirty_usage_buckets_for_tests();
    record_dirty_usage_bucket("photos");
    let buckets = vec![bucket_info("photos")];
    let snapshot = snapshot_dirty_usage_buckets(&buckets, dirty_usage_generation());

    record_dirty_usage_bucket("photos");
    clear_dirty_usage_buckets(&snapshot.buckets);

    assert_eq!(dirty_usage_bucket_count(), 1);
    clear_dirty_usage_buckets_for_tests();
}

#[test]
#[serial]
fn dirty_usage_generation_acknowledgement_preserves_newer_mutations() {
    clear_dirty_usage_buckets_for_tests();
    record_dirty_usage_bucket("photos");
    let acknowledged_generation = scanner_dirty_usage_state().generation;
    record_dirty_usage_bucket("videos");

    acknowledge_dirty_usage_generation(scanner_activity_epoch(), acknowledged_generation)
        .expect("a matching process and prior generation should be acknowledged");
    acknowledge_dirty_usage_generation(scanner_activity_epoch(), acknowledged_generation)
        .expect("replaying an acknowledged generation should be idempotent");

    let pending = dirty_usage_buckets_for_tests();
    assert!(!pending.contains_key("photos"));
    assert!(pending.contains_key("videos"));
    assert!(scanner_dirty_usage_state().pending);
    drop(pending);

    let remaining_generation = scanner_dirty_usage_state().generation;
    acknowledge_dirty_usage_generation(scanner_activity_epoch(), remaining_generation)
        .expect("the remaining generation should be acknowledged");
    assert!(!scanner_dirty_usage_state().pending);
    clear_dirty_usage_buckets_for_tests();
}

#[test]
#[serial]
fn dirty_usage_snapshot_is_sorted_and_reports_its_cutoff() {
    clear_dirty_usage_buckets_for_tests();
    let empty = scanner_dirty_usage_snapshot(0);
    assert_eq!(empty.pending_bucket_count, 0);
    assert!(empty.complete);
    assert!(empty.buckets.is_empty());

    record_dirty_usage_bucket("videos");
    record_dirty_usage_bucket("photos");
    let expected_generation = scanner_dirty_usage_state().generation;

    let snapshot = scanner_dirty_usage_snapshot(2);

    assert_eq!(snapshot.generation, expected_generation);
    assert_eq!(snapshot.pending_bucket_count, 2);
    assert!(snapshot.complete);
    assert_eq!(
        snapshot
            .buckets
            .iter()
            .map(|bucket| bucket.bucket.as_str())
            .collect::<Vec<_>>(),
        vec!["photos", "videos"]
    );
    assert!(snapshot.buckets.iter().all(|bucket| bucket.generation <= snapshot.generation));
    clear_dirty_usage_buckets_for_tests();
}

#[test]
#[serial]
fn dirty_usage_object_marks_only_its_top_level_entry_until_the_scope_becomes_ambiguous() {
    clear_dirty_usage_buckets_for_tests();

    record_dirty_usage_object("photos", "2026/january/object-a");
    record_dirty_usage_object("photos", "archive/object-b");
    let scopes = dirty_usage_bucket_scopes_for_tests();
    assert_eq!(
        scopes.get("photos"),
        Some(&DirtyUsageBucketScope::TopLevelEntries(HashSet::from([
            "2026".to_string(),
            "archive".to_string(),
        ])))
    );
    drop(scopes);

    record_dirty_usage_object("photos", "../ambiguous");
    assert_eq!(
        dirty_usage_bucket_scopes_for_tests().get("photos"),
        Some(&DirtyUsageBucketScope::WholeBucket)
    );
    clear_dirty_usage_buckets_for_tests();
}

#[test]
#[serial]
fn dirty_usage_object_expands_an_overfull_prefix_journal_to_the_whole_bucket() {
    clear_dirty_usage_buckets_for_tests();

    for index in 0..129 {
        record_dirty_usage_object("photos", &format!("prefix-{index}/object"));
    }

    assert_eq!(
        dirty_usage_bucket_scopes_for_tests().get("photos"),
        Some(&DirtyUsageBucketScope::WholeBucket)
    );
    clear_dirty_usage_buckets_for_tests();
}

#[test]
#[serial]
fn dirty_usage_snapshot_marks_truncated_results_incomplete() {
    clear_dirty_usage_buckets_for_tests();
    record_dirty_usage_bucket("archive");
    record_dirty_usage_bucket("photos");

    let snapshot = scanner_dirty_usage_snapshot(1);

    assert_eq!(snapshot.pending_bucket_count, 2);
    assert!(!snapshot.complete);
    assert!(snapshot.buckets.is_empty(), "incomplete snapshots must not expose a partial bucket list");
    clear_dirty_usage_buckets_for_tests();
}

#[test]
#[serial]
fn dirty_usage_generation_acknowledgement_rejects_stale_process_and_future_generation() {
    clear_dirty_usage_buckets_for_tests();
    record_dirty_usage_bucket("photos");
    let generation = scanner_dirty_usage_state().generation;

    assert_eq!(
        acknowledge_dirty_usage_generation("stale-process", generation),
        Err(ScannerDirtyUsageAckError::ProcessChanged)
    );
    assert_eq!(
        acknowledge_dirty_usage_generation(scanner_activity_epoch(), 0),
        Err(ScannerDirtyUsageAckError::InvalidGeneration)
    );
    assert_eq!(
        acknowledge_dirty_usage_generation(scanner_activity_epoch(), u64::MAX),
        Err(ScannerDirtyUsageAckError::InvalidGeneration)
    );
    assert_eq!(
        acknowledge_dirty_usage_generation(
            scanner_activity_epoch(),
            generation.checked_add(1).expect("test generation should not be exhausted")
        ),
        Err(ScannerDirtyUsageAckError::InvalidGeneration)
    );
    assert!(dirty_usage_buckets_for_tests().contains_key("photos"));
    clear_dirty_usage_buckets_for_tests();
}

#[test]
#[serial]
fn dirty_usage_snapshot_detects_uncovered_generation() {
    clear_dirty_usage_buckets_for_tests();
    record_dirty_usage_bucket("photos");
    let buckets = vec![bucket_info("photos")];
    let snapshot = snapshot_dirty_usage_buckets(&buckets, dirty_usage_generation());

    assert_eq!(dirty_usage_snapshot_status(&snapshot), DirtyUsageSnapshotStatus::Current);

    record_dirty_usage_bucket("photos");

    assert_eq!(dirty_usage_snapshot_status(&snapshot), DirtyUsageSnapshotStatus::Changed);
    clear_dirty_usage_buckets_for_tests();
}

#[test]
#[serial]
fn dirty_usage_producer_evidence_tracks_process_local_coverage_without_durable_restart_authority() {
    use crate::segment_invalidation::SegmentInvalidationProducerIdentity;

    clear_dirty_usage_buckets_for_tests();
    record_dirty_usage_bucket_from_producers("photos", SegmentInvalidationProducerIdentity::REQUIRED_PRODUCTION);
    let snapshot = snapshot_dirty_usage_buckets(&[bucket_info("photos")], dirty_usage_generation());

    let evidence = dirty_usage_producer_evidence(&snapshot);

    assert!(evidence.generation_window_bound);
    assert!(evidence.producer_identity_coverage_complete);
    assert!(!evidence.durable_producer_identity);
    assert!(!evidence.durable_dirty_producer_journal);
    assert!(!evidence.restart_gap_absent);
    assert_eq!(evidence.generation_start, snapshot.buckets["photos"]);
    assert_eq!(evidence.generation_end, snapshot.buckets["photos"]);

    record_dirty_usage_bucket_from_producer("videos", SegmentInvalidationProducerIdentity::PutObject);
    let stale_evidence = dirty_usage_producer_evidence(&snapshot);
    assert!(!stale_evidence.generation_window_bound);
    assert!(!stale_evidence.producer_identity_coverage_complete);
    clear_dirty_usage_buckets_for_tests();
}

#[test]
fn generation_saturates_instead_of_wrapping() {
    let generation = AtomicU64::new(u64::MAX - 1);

    assert_eq!(advance_generation(&generation), u64::MAX);
    assert_eq!(advance_generation(&generation), u64::MAX);
    assert_eq!(generation.load(Ordering::Acquire), u64::MAX);
}

#[test]
#[serial]
fn dirty_usage_snapshot_clears_a_stably_absent_bucket_after_durable_save() {
    clear_dirty_usage_buckets_for_tests();
    record_dirty_usage_bucket("photos");
    record_dirty_usage_bucket("temporarily-omitted");
    let generation_before_bucket_list = dirty_usage_generation();

    let snapshot = snapshot_dirty_usage_buckets(&[bucket_info("photos")], generation_before_bucket_list);

    assert!(snapshot.buckets.contains_key("photos"));
    assert!(snapshot.buckets.contains_key("temporarily-omitted"));
    assert!(dirty_usage_buckets().contains_key("temporarily-omitted"));
    assert_eq!(dirty_usage_snapshot_status(&snapshot), DirtyUsageSnapshotStatus::Current);

    let acknowledgements =
        ScannerCycleResult::new(ScannerCycleStatus::Complete, Some(snapshot.buckets.as_ref().clone())).clear_verified_usage();
    assert!(acknowledgements.is_empty());
    assert!(!dirty_usage_buckets().contains_key("temporarily-omitted"));
    clear_dirty_usage_buckets_for_tests();
}

#[test]
#[serial]
fn dirty_usage_snapshot_preserves_an_absent_bucket_recorded_after_listing_started() {
    clear_dirty_usage_buckets_for_tests();
    let generation_before_bucket_list = dirty_usage_generation();
    record_dirty_usage_bucket("new-or-racing-bucket");

    let snapshot = snapshot_dirty_usage_buckets(&[], generation_before_bucket_list);

    assert!(!snapshot.buckets.contains_key("new-or-racing-bucket"));
    assert_eq!(dirty_usage_snapshot_status(&snapshot), DirtyUsageSnapshotStatus::Changed);
    assert!(dirty_usage_buckets().contains_key("new-or-racing-bucket"));
    clear_dirty_usage_buckets_for_tests();
}

#[test]
#[serial]
fn deleting_a_clean_bucket_invalidates_an_inflight_usage_snapshot() {
    clear_dirty_usage_buckets_for_tests();
    let snapshot = snapshot_dirty_usage_buckets(&[bucket_info("photos")], dirty_usage_generation());
    assert_eq!(dirty_usage_snapshot_status(&snapshot), DirtyUsageSnapshotStatus::Current);

    record_dirty_usage_bucket("photos");

    assert_eq!(dirty_usage_snapshot_status(&snapshot), DirtyUsageSnapshotStatus::Changed);
    assert!(dirty_usage_buckets().contains_key("photos"));
    clear_dirty_usage_buckets_for_tests();
}

#[test]
#[serial]
fn deleting_a_bucket_during_listing_invalidates_the_resulting_usage_snapshot() {
    clear_dirty_usage_buckets_for_tests();
    let generation_before_bucket_list = dirty_usage_generation();

    record_dirty_usage_bucket("photos");
    let snapshot = snapshot_dirty_usage_buckets(&[bucket_info("photos")], generation_before_bucket_list);

    assert_eq!(dirty_usage_snapshot_status(&snapshot), DirtyUsageSnapshotStatus::Changed);
    assert!(dirty_usage_buckets().contains_key("photos"));
    clear_dirty_usage_buckets_for_tests();
}

#[test]
#[serial]
fn scanner_maintenance_change_advances_generation_and_marks_usage_dirty() {
    clear_dirty_usage_buckets_for_tests();
    let generation = scanner_maintenance_generation();

    record_scanner_maintenance_change("photos");

    assert!(scanner_maintenance_generation() > generation);
    assert!(dirty_usage_buckets().contains_key("photos"));
    clear_dirty_usage_buckets_for_tests();
}

#[test]
#[serial]
fn dirty_usage_clear_excludes_failed_buckets() {
    clear_dirty_usage_buckets_for_tests();
    record_dirty_usage_bucket("photos");
    record_dirty_usage_bucket("videos");
    let buckets = vec![bucket_info("photos"), bucket_info("videos")];
    let snapshot = snapshot_dirty_usage_buckets(&buckets, dirty_usage_generation());
    let failed_buckets = HashSet::from(["videos".to_string()]);
    let clear_snapshot = dirty_usage_buckets_excluding_failed(&snapshot.buckets, &failed_buckets);

    clear_dirty_usage_buckets(&clear_snapshot);

    let dirty_buckets = dirty_usage_buckets();
    assert!(!dirty_buckets.contains_key("photos"));
    assert!(dirty_buckets.contains_key("videos"));
    drop(dirty_buckets);
    clear_dirty_usage_buckets_for_tests();
}

#[test]
fn dirty_usage_clear_plan_excludes_cache_save_failures() {
    let snapshot = DirtyUsageBuckets::from([("photos".to_string(), 1), ("videos".to_string(), 2)]);
    let failed_buckets = HashSet::from(["videos".to_string()]);

    let clear_snapshot = should_clear_dirty_usage_snapshot(true, true, true, &snapshot, &failed_buckets)
        .expect("successful completed cycle should produce a clear snapshot");

    assert!(clear_snapshot.contains_key("photos"));
    assert!(!clear_snapshot.contains_key("videos"));
}

#[test]
#[serial]
fn dirty_usage_is_acknowledged_only_after_durable_usage_confirmation() {
    clear_dirty_usage_buckets_for_tests();
    record_dirty_usage_bucket("photos");
    let snapshot = snapshot_dirty_usage_buckets(&[bucket_info("photos")], dirty_usage_generation());

    let unconfirmed = ScannerCycleResult::new(ScannerCycleStatus::Complete, Some(snapshot.buckets.as_ref().clone()));
    drop(unconfirmed);
    assert!(dirty_usage_buckets().contains_key("photos"));

    let confirmed = ScannerCycleResult::new(ScannerCycleStatus::Complete, Some(snapshot.buckets.as_ref().clone()));
    let acknowledgements = confirmed.clear_verified_usage();
    assert!(acknowledgements.is_empty());
    assert!(!dirty_usage_buckets().contains_key("photos"));
    clear_dirty_usage_buckets_for_tests();
}

#[test]
#[serial]
fn clear_dirty_usage_bucket_removes_deleted_bucket_marker() {
    clear_dirty_usage_buckets_for_tests();
    record_dirty_usage_bucket("photos");
    record_dirty_usage_bucket("videos");

    clear_dirty_usage_bucket("photos");

    let buckets = vec![bucket_info("photos"), bucket_info("videos")];
    let snapshot = snapshot_dirty_usage_buckets(&buckets, dirty_usage_generation());
    assert!(!snapshot.buckets.contains_key("photos"));
    assert!(snapshot.buckets.contains_key("videos"));
    assert_eq!(dirty_usage_bucket_count(), 1);
    clear_dirty_usage_buckets_for_tests();
}

#[test]
fn bucket_usage_scan_order_prioritizes_dirty_buckets() {
    let buckets = vec![bucket_info("missing"), bucket_info("cached"), bucket_info("dirty")];
    let mut old_cache = DataUsageCache {
        info: DataUsageCacheInfo {
            name: DATA_USAGE_ROOT.to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    old_cache.replace("cached", DATA_USAGE_ROOT, DataUsageEntry::default());
    old_cache.replace("dirty", DATA_USAGE_ROOT, DataUsageEntry::default());

    let dirty_buckets = HashMap::from([("dirty".to_string(), 1)]);
    let ordered = bucket_usage_scan_order(&buckets, &old_cache, &dirty_buckets);
    let names = ordered.iter().map(|bucket| bucket.name.as_str()).collect::<Vec<_>>();

    assert_eq!(names, vec!["dirty", "missing", "cached"]);
}

fn complete_set_usage_cache(buckets: &[(&str, usize)], scan_plan_digest: DataUsageScanPlanDigest) -> DataUsageCache {
    let mut cache = DataUsageCache {
        info: DataUsageCacheInfo {
            name: DATA_USAGE_ROOT.to_string(),
            next_cycle: 7,
            last_update: Some(SystemTime::now()),
            leader_epoch: 11,
            source: Some(DataUsageCacheSource::new(1, 2)),
            snapshot_complete: true,
            scan_plan_digest: Some(scan_plan_digest),
            scan_coverage_digest: Some(scan_plan_digest),
            cache_key_format: DATA_USAGE_CACHE_KEY_FORMAT,
            tier_registry_generation: Some(13),
            ..Default::default()
        },
        ..Default::default()
    };
    cache.replace(DATA_USAGE_ROOT, "", DataUsageEntry::default());
    for (bucket, size) in buckets {
        cache.replace(
            bucket,
            DATA_USAGE_ROOT,
            DataUsageEntry {
                size: *size,
                objects: 1,
                ..Default::default()
            },
        );
    }
    cache
}

fn test_bucket_incarnations(buckets: &[&str]) -> HashMap<String, Uuid> {
    buckets
        .iter()
        .enumerate()
        .map(|(index, bucket)| {
            (
                (*bucket).to_string(),
                Uuid::from_u128(u128::try_from(index).expect("test index should fit") + 1),
            )
        })
        .collect()
}

#[derive(Clone)]
struct SetCacheLogWriter(Arc<StdMutex<Vec<u8>>>);

impl std::io::Write for SetCacheLogWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("set cache log buffer").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn capture_set_cache_logs<F: std::future::Future>(future: F) -> (F::Output, Vec<serde_json::Value>) {
    use tracing::instrument::WithSubscriber as _;

    let buffer = Arc::new(StdMutex::new(Vec::new()));
    let writer = Arc::clone(&buffer);
    let subscriber = tracing_subscriber::fmt()
        .json()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .with_writer(move || SetCacheLogWriter(Arc::clone(&writer)))
        .finish();
    // Avoid a cached Never interest when other tests use an unsubscribed dispatcher.
    let _interest_guard = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let result = future.with_subscriber(subscriber).await;
    let logs = buffer.lock().expect("set cache log buffer");
    let events = std::str::from_utf8(&logs)
        .expect("set cache logs should be UTF-8")
        .lines()
        .map(|line| serde_json::from_str(line).expect("set cache log should be JSON"))
        .collect();
    (result, events)
}

fn set_cache_event<'a>(events: &'a [serde_json::Value], state: &str) -> &'a serde_json::Value {
    let matching = events
        .iter()
        .filter(|event| event["fields"]["state"] == state)
        .collect::<Vec<_>>();
    assert_eq!(matching.len(), 1, "expected one {state} event: {events:?}");
    &matching[0]["fields"]
}

fn assert_set_cache_context(fields: &serde_json::Value, source: Option<(usize, usize)>) {
    assert_eq!(fields["store_pool"], 0);
    assert_eq!(fields["store_set"], 0);
    assert_eq!(fields["snapshot_cycle"], 7);
    assert_eq!(fields["snapshot_leader_epoch"], 11);
    if let Some((pool, set)) = source {
        assert_eq!(fields["snapshot_source_pool"], pool);
        assert_eq!(fields["snapshot_source_set"], set);
    } else {
        assert!(fields.get("snapshot_source_pool").is_none());
        assert!(fields.get("snapshot_source_set").is_none());
    }
}

async fn set_cache_log_fixture() -> (tempfile::TempDir, Arc<ECStore>, DataUsageCache, u64) {
    let (temp_dir, store) = setup_two_pool_scanner_store().await;
    let set = Arc::clone(&store.pools[0].disk_set[0]);
    let epoch = scanner_publication_epoch(Arc::clone(&set)).await.expect("idle set admission");
    let mut cache = complete_set_usage_cache(&[("photos", 5)], DataUsageScanPlanDigest([1; 32]));
    cache.info.source = Some(DataUsageCacheSource::new(0, 0));
    cache.info.scan_execution_digest = Some(DataUsageScanPlanDigest([2; 32]));
    cache.save(set, DATA_USAGE_CACHE_NAME).await.expect("seed set cache");
    (temp_dir, store, cache, epoch)
}

#[tokio::test]
#[serial]
async fn set_cache_missing_metadata_logs_receiver_and_snapshot() {
    let (_temp_dir, store, cache, epoch) = set_cache_log_fixture().await;
    let set = Arc::clone(&store.pools[0].disk_set[0]);
    let cycle_floor = AtomicU64::new(cache.info.next_cycle);
    let (tx, _rx) = mpsc::channel(1);

    for missing in ["source", "coverage_digest", "execution_digest", "plan_digest"] {
        let mut candidate = cache.clone();
        match missing {
            "source" => candidate.info.source = None,
            "coverage_digest" => candidate.info.scan_coverage_digest = None,
            "execution_digest" => {
                candidate.info.source = Some(DataUsageCacheSource::new(1, 2));
                candidate.info.scan_execution_digest = None;
            }
            "plan_digest" => candidate.info.scan_plan_digest = None,
            _ => unreachable!("fixture only uses the four checked metadata fields"),
        }
        let source = candidate.info.source.map(|source| (source.pool_index, source.set_index));
        let (result, events) = capture_set_cache_logs(persist_and_publish_cache_snapshot(
            Arc::clone(&set),
            &tx,
            candidate,
            None,
            &cycle_floor,
            epoch,
        ))
        .await;
        assert!(result.is_none(), "missing {missing} should retain the existing rejection");
        let fields = set_cache_event(&events, "snapshot_metadata_missing");
        assert_eq!(fields["reason"], missing);
        assert_set_cache_context(fields, source);
    }
}

#[tokio::test]
#[serial]
async fn set_cache_revision_rejection_logs_receiver_and_snapshot() {
    let (_temp_dir, store, mut cache, epoch) = set_cache_log_fixture().await;
    let set = Arc::clone(&store.pools[0].disk_set[0]);
    cache.info.scan_execution_digest = Some(DataUsageScanPlanDigest([3; 32]));
    let cycle_floor = AtomicU64::new(cache.info.next_cycle);
    let (tx, mut rx) = mpsc::channel(1);
    let (result, events) =
        capture_set_cache_logs(persist_and_publish_cache_snapshot(set, &tx, cache, None, &cycle_floor, epoch)).await;
    assert!(result.is_none());
    assert!(matches!(rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
    assert_set_cache_context(set_cache_event(&events, "scan_baseline_revision_changed"), Some((0, 0)));
}

#[tokio::test]
#[serial]
async fn set_cache_send_failure_logs_receiver_and_snapshot_without_changing_return() {
    let (_temp_dir, store, cache, epoch) = set_cache_log_fixture().await;
    let set = Arc::clone(&store.pools[0].disk_set[0]);
    let cycle_floor = AtomicU64::new(cache.info.next_cycle);
    let (tx, rx) = mpsc::channel(1);
    drop(rx);
    let (result, events) =
        capture_set_cache_logs(persist_and_publish_cache_snapshot(set, &tx, cache, None, &cycle_floor, epoch)).await;
    assert!(
        result.is_some(),
        "the existing return value must not be treated as receiver acknowledgement"
    );
    assert_set_cache_context(set_cache_event(&events, "publish_failed"), Some((0, 0)));
}

#[tokio::test]
#[serial]
async fn set_snapshot_accepts_backup_catchup_to_the_same_decoded_primary() {
    use crate::data_usage_define::read_config_with_revision;

    let (_temp_dir, store, cache, epoch) = set_cache_log_fixture().await;
    let set = Arc::clone(&store.pools[0].disk_set[0]);
    let primary_path = path_join_buf(&[BUCKET_META_PREFIX, DATA_USAGE_CACHE_NAME]);
    let backup_path = format!("{primary_path}.bkp");
    let (primary_body, _) = read_config_with_revision(Arc::clone(&set), &primary_path)
        .await
        .expect("read decoded primary bytes");
    let primary_body = primary_body.expect("primary exists");
    let mut older = cache.clone();
    older.info.scan_execution_digest = Some(DataUsageScanPlanDigest([8; 32]));
    save_config(Arc::clone(&set), &backup_path, older.marshal_msg().expect("encode older backup"))
        .await
        .expect("seed a lagging backup");
    let mut loaded = DataUsageCache::default();
    let initial = loaded
        .load_with_baseline_revisions(Arc::clone(&set), DATA_USAGE_CACHE_NAME)
        .await
        .expect("capture primary with lagging backup");
    save_config(Arc::clone(&set), &backup_path, primary_body)
        .await
        .expect("backup catches up without changing primary");
    let current = loaded
        .load_with_baseline_revisions(Arc::clone(&set), DATA_USAGE_CACHE_NAME)
        .await
        .expect("capture the reconciled backup");
    assert_ne!(initial.revisions(), current.revisions());
    assert!(current.permits_unchanged_baseline_since(&initial));

    let mut candidate = cache;
    candidate.info.next_cycle += 1;
    candidate.info.scan_execution_digest = Some(DataUsageScanPlanDigest([3; 32]));
    candidate.replace(
        "photos",
        DATA_USAGE_ROOT,
        DataUsageEntry {
            size: 20,
            objects: 1,
            ..Default::default()
        },
    );
    let cycle = candidate.info.next_cycle;
    let cycle_floor = AtomicU64::new(cycle);
    let (tx, mut rx) = mpsc::channel(1);
    assert!(
        persist_and_publish_cache_snapshot(Arc::clone(&set), &tx, candidate, Some(&initial), &cycle_floor, epoch)
            .await
            .is_some(),
        "content-preserving backup catchup must not veto the new snapshot"
    );
    let published = rx.try_recv().expect("new snapshot reached the collector");
    assert_eq!(published.info.next_cycle, cycle);
    assert_eq!(published.find("photos").expect("new bucket entry").size, 20);
    let (primary, primary_revision) = read_config_with_revision(Arc::clone(&set), &primary_path)
        .await
        .expect("read new primary");
    let (backup, backup_revision) = read_config_with_revision(set, &backup_path).await.expect("read new backup");
    assert_eq!(primary, backup, "backup CAS must use the reconciled current revision");
    assert_eq!(primary_revision, backup_revision);
    let persisted = DataUsageCache::unmarshal(&primary.expect("new primary body")).expect("decode new primary");
    assert_eq!(persisted.info.next_cycle, cycle);
    assert_eq!(persisted.find("photos").expect("persisted new entry").size, 20);
}

#[tokio::test]
#[serial]
async fn set_snapshot_backup_catchup_keeps_revision_provenance_and_epoch_fences() {
    use crate::data_usage_define::read_config_with_revision;

    for case in ["different_backup", "different_primary", "corrupt_primary", "changed_epoch"] {
        let (_temp_dir, store, cache, epoch) = set_cache_log_fixture().await;
        let set = Arc::clone(&store.pools[0].disk_set[0]);
        let primary_path = path_join_buf(&[BUCKET_META_PREFIX, DATA_USAGE_CACHE_NAME]);
        let backup_path = format!("{primary_path}.bkp");
        let (primary_body, _) = read_config_with_revision(Arc::clone(&set), &primary_path)
            .await
            .expect("read original primary");
        let primary_body = primary_body.expect("original primary exists");
        let mut older = cache.clone();
        older.info.scan_execution_digest = Some(DataUsageScanPlanDigest([8; 32]));
        save_config(Arc::clone(&set), &backup_path, older.marshal_msg().expect("encode lagging backup"))
            .await
            .expect("seed lagging backup");
        if case == "corrupt_primary" {
            save_config(Arc::clone(&set), &primary_path, b"corrupt-primary".to_vec())
                .await
                .expect("inject primary corruption before the initial load");
        }
        let mut loaded = DataUsageCache::default();
        let initial = loaded
            .load_with_baseline_revisions(Arc::clone(&set), DATA_USAGE_CACHE_NAME)
            .await
            .expect("capture original baseline source and revisions");
        let mut replacement = cache.clone();
        replacement.info.scan_execution_digest = Some(DataUsageScanPlanDigest([9; 32]));
        match case {
            "different_backup" => {
                save_config(Arc::clone(&set), &backup_path, replacement.marshal_msg().expect("encode changed backup"))
                    .await
                    .expect("backup changes to different contents");
            }
            "different_primary" => {
                let body = replacement.marshal_msg().expect("encode changed primary");
                save_config(Arc::clone(&set), &primary_path, body.clone())
                    .await
                    .expect("primary advances");
                save_config(Arc::clone(&set), &backup_path, body)
                    .await
                    .expect("backup follows changed primary");
            }
            "corrupt_primary" => {
                save_config(Arc::clone(&set), &backup_path, b"corrupt-primary".to_vec())
                    .await
                    .expect("backup matches the corrupt primary ETag without a decoded primary proof");
            }
            "changed_epoch" => {
                save_config(Arc::clone(&set), &backup_path, primary_body)
                    .await
                    .expect("backup catches up before epoch refusal");
            }
            _ => unreachable!("fixed test cases"),
        }
        let before_primary = read_config_with_revision(Arc::clone(&set), &primary_path)
            .await
            .expect("current primary");
        let before_backup = read_config_with_revision(Arc::clone(&set), &backup_path)
            .await
            .expect("current backup");
        let mut candidate = cache;
        candidate.info.scan_execution_digest = Some(DataUsageScanPlanDigest([3; 32]));
        let cycle_floor = AtomicU64::new(candidate.info.next_cycle);
        let requested_epoch = if case == "changed_epoch" {
            epoch.checked_add(1).expect("fixture epoch can advance")
        } else {
            epoch
        };
        let (tx, mut rx) = mpsc::channel(1);
        let (result, events) = capture_set_cache_logs(persist_and_publish_cache_snapshot(
            Arc::clone(&set),
            &tx,
            candidate,
            Some(&initial),
            &cycle_floor,
            requested_epoch,
        ))
        .await;
        assert!(result.is_none(), "{case} must still refuse publication");
        assert!(
            matches!(rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
            "{case} forwards no snapshot"
        );
        let expected_state = if case == "changed_epoch" {
            "save_failed"
        } else {
            "scan_baseline_revision_changed"
        };
        assert_set_cache_context(set_cache_event(&events, expected_state), Some((0, 0)));
        assert_eq!(
            read_config_with_revision(Arc::clone(&set), &primary_path)
                .await
                .expect("protected primary"),
            before_primary,
            "{case} does not overwrite primary"
        );
        assert_eq!(
            read_config_with_revision(set, &backup_path).await.expect("protected backup"),
            before_backup,
            "{case} does not overwrite backup"
        );
    }
}

#[tokio::test]
#[serial]
async fn set_cache_cas_preserves_updates_after_backup_catchup_validation() {
    use crate::data_usage_define::read_config_with_revision;

    for changed_copy in ["primary", "backup"] {
        let (_temp_dir, store, cache, epoch) = set_cache_log_fixture().await;
        let set = Arc::clone(&store.pools[0].disk_set[0]);
        let primary_path = path_join_buf(&[BUCKET_META_PREFIX, DATA_USAGE_CACHE_NAME]);
        let backup_path = format!("{primary_path}.bkp");
        let (primary_body, _) = read_config_with_revision(Arc::clone(&set), &primary_path)
            .await
            .expect("read initial primary");
        let mut lagging = cache.clone();
        lagging.info.scan_execution_digest = Some(DataUsageScanPlanDigest([8; 32]));
        save_config(Arc::clone(&set), &backup_path, lagging.marshal_msg().expect("lagging backup bytes"))
            .await
            .expect("seed backup lag");
        let mut loaded = DataUsageCache::default();
        let initial = loaded
            .load_with_baseline_revisions(Arc::clone(&set), DATA_USAGE_CACHE_NAME)
            .await
            .expect("read initial baseline");
        save_config(Arc::clone(&set), &backup_path, primary_body.expect("initial primary exists"))
            .await
            .expect("finish backup catchup");
        let current = loaded
            .load_with_baseline_revisions(Arc::clone(&set), DATA_USAGE_CACHE_NAME)
            .await
            .expect("read reconciled baseline");
        assert!(current.permits_unchanged_baseline_since(&initial));
        let changed_path = if changed_copy == "primary" {
            &primary_path
        } else {
            &backup_path
        };
        let mut concurrent = cache.clone();
        concurrent.info.scan_execution_digest = Some(DataUsageScanPlanDigest([9; 32]));
        let concurrent_body = concurrent.marshal_msg().expect("encode concurrent update");
        save_config(Arc::clone(&set), changed_path, concurrent_body.clone())
            .await
            .expect("copy changes after the baseline validation");
        let mut candidate = cache;
        candidate.info.next_cycle += 1;
        candidate.info.scan_execution_digest = Some(DataUsageScanPlanDigest([3; 32]));
        let result = candidate
            .save_with_revisions_for_epoch(
                Arc::clone(&set),
                DATA_USAGE_CACHE_NAME,
                current.revisions(),
                epoch,
                CancellationToken::new(),
            )
            .await;
        if changed_copy == "primary" {
            assert!(result.is_err(), "primary CAS refuses the intervening update");
        } else {
            result.expect("primary remains durable when the best-effort backup CAS refuses an update");
        }
        let (protected, _) = read_config_with_revision(Arc::clone(&set), changed_path)
            .await
            .expect("read protected concurrent copy");
        assert_eq!(
            protected,
            Some(concurrent_body),
            "{changed_copy} CAS must not overwrite the concurrent update"
        );
        let (primary, _) = read_config_with_revision(set, &primary_path)
            .await
            .expect("read resulting primary");
        let primary = DataUsageCache::unmarshal(&primary.expect("primary exists")).expect("primary remains decodable");
        assert_eq!(
            primary.info.scan_execution_digest,
            Some(DataUsageScanPlanDigest([if changed_copy == "primary" { 9 } else { 3 }; 32])),
        );
    }
}

#[tokio::test]
#[serial]
async fn set_snapshot_reuse_requires_execution_identity_and_fences_stale_writers() {
    let (_temp_dir, store) = setup_two_pool_scanner_store().await;
    let set = Arc::clone(&store.pools[0].disk_set[0]);
    let epoch = scanner_publication_epoch(Arc::clone(&set)).await.expect("idle set admission");
    let mut legacy = complete_set_usage_cache(&[("photos", 5)], DataUsageScanPlanDigest([1; 32]));
    legacy.info.source = Some(DataUsageCacheSource::new(0, 0));
    legacy
        .save(Arc::clone(&set), DATA_USAGE_CACHE_NAME)
        .await
        .expect("seed legacy set cache");
    let mut persisted = DataUsageCache::default();
    let initial = persisted
        .load_with_baseline_revisions(Arc::clone(&set), DATA_USAGE_CACHE_NAME)
        .await
        .expect("capture the shared starting revision");
    let mut fresh = legacy.clone();
    fresh.info.scan_execution_digest = Some(DataUsageScanPlanDigest([2; 32]));
    fresh.replace(
        "photos",
        DATA_USAGE_ROOT,
        DataUsageEntry {
            size: 20,
            objects: 1,
            ..Default::default()
        },
    );
    let cycle_floor = AtomicU64::new(fresh.info.next_cycle);
    let (tx, mut rx) = mpsc::channel(1);
    assert!(
        persist_and_publish_cache_snapshot(Arc::clone(&set), &tx, fresh.clone(), Some(&initial), &cycle_floor, epoch)
            .await
            .is_some(),
        "a legacy cache without execution identity must be refreshed"
    );
    let published = rx.try_recv().expect("fresh snapshot should be forwarded");
    assert_eq!(published.find("photos").expect("published bucket").size, 20);
    assert_eq!(published.info.scan_execution_digest, fresh.info.scan_execution_digest);
    let current = persisted
        .load_with_baseline_revisions(Arc::clone(&set), DATA_USAGE_CACHE_NAME)
        .await
        .expect("capture the current revision for the unidentified execution");

    let mut stale = legacy.clone();
    stale.info.scan_execution_digest = Some(DataUsageScanPlanDigest([3; 32]));
    for (candidate, revisions) in [(stale, &initial), (legacy, &current)] {
        assert!(
            persist_and_publish_cache_snapshot(Arc::clone(&set), &tx, candidate, Some(revisions), &cycle_floor, epoch)
                .await
                .is_none(),
            "a stale or unidentified execution must not replace the newer snapshot"
        );
        assert!(matches!(rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
    }
    fresh.info.scan_execution_digest = Some(DataUsageScanPlanDigest([4; 32]));
    assert!(
        persist_and_publish_cache_snapshot(Arc::clone(&set), &tx, fresh.clone(), None, &cycle_floor, epoch)
            .await
            .is_none(),
        "an unreadable starting revision must not authorize an overwrite"
    );

    fresh.info.scan_execution_digest = published.info.scan_execution_digest;
    fresh.replace("photos", DATA_USAGE_ROOT, DataUsageEntry::default());
    assert!(
        persist_and_publish_cache_snapshot(Arc::clone(&set), &tx, fresh, Some(&initial), &cycle_floor, epoch)
            .await
            .is_some(),
        "an overlapping identical execution must reuse the completed snapshot"
    );
    assert_eq!(
        rx.try_recv()
            .expect("reused snapshot")
            .find("photos")
            .expect("reused bucket")
            .size,
        20
    );
    persisted
        .load(Arc::clone(&set), DATA_USAGE_CACHE_NAME)
        .await
        .expect("read the final durable set cache");
    assert_eq!(persisted.find("photos").expect("durable bucket").size, 20);
    assert_eq!(persisted.info.scan_execution_digest, published.info.scan_execution_digest);

    let ctx = CancellationToken::new();
    let empty_execution = DataUsageScanPlanDigest([5; 32]);
    let segment_invalidation_proof = crate::DataUsageSegmentInvalidationProof {
        process_epoch: scanner_activity_epoch().to_string(),
        generation_start: 8,
        generation_end: 8,
        producer_identity_coverage_complete: true,
        cold_zero_walk_oracle: false,
    };
    set.nsscanner_cache(
        ctx.clone(),
        ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default()),
        ScannerBucketScanPlan {
            owner_ctx: ctx.clone(),
            usage_watch_store: None,
            service_cohort: None,
            buckets: Vec::new(),
            all_buckets: Arc::new(Vec::new()),
            scope: ScannerBucketScanScope::default(),
            digest: DataUsageScanPlanDigest([6; 32]),
            bucket_coverage_digest: DataUsageScanPlanDigest([6; 32]),
            checkpoint_coverage_digest: DataUsageScanPlanDigest([6; 32]),
            checkpoint_maintenance_coverage_digest: None,
            checkpoint_coverage_tracks_all_producers: false,
            local_activity_dirty_usage_generation: None,
            completed_checkpoint_cycle_floor: None,
            requires_full_scan: false,
            execution_digest: empty_execution,
            leader_epoch: 11,
            tier_registry_generation: 13,
            publication_epoch: Some(epoch),
            dirty_usage_buckets: Arc::new(HashMap::new()),
            bucket_failures: ScannerBucketFailureState::default(),
            bucket_completions: None,
            pending_maintenance_work: Arc::new(AtomicBool::new(false)),
            cache_cycle_floor: Arc::new(AtomicU64::new(8)),
            cold_zero_walk_reuse_observed: Arc::new(AtomicBool::new(false)),
            segment_invalidation_proof: Some(segment_invalidation_proof.clone()),
        },
        tx,
        8,
        HealScanMode::Normal,
    )
    .await
    .expect("empty set scope should replace its prior nonempty cache");
    let empty = rx.try_recv().expect("empty set snapshot should be published");
    assert_eq!(empty.info.scan_execution_digest, Some(empty_execution));
    assert_eq!(empty.info.segment_invalidation_proof, Some(segment_invalidation_proof));
    assert!(empty.info.snapshot_complete);
    let root = empty.checked_flatten(DATA_USAGE_ROOT).expect("complete empty root");
    assert_eq!((root.size, root.objects), (0, 0));
}

fn complete_usage_baseline(
    source: DataUsageCacheSource,
    scan_plan_digest: DataUsageScanPlanDigest,
    scanner_cycle: u64,
    scanner_epoch: u64,
) -> bytes::Bytes {
    let baseline = DataUsageInfo {
        last_update: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(10)),
        scanner_cycle: Some(scanner_cycle),
        scanner_epoch: Some(scanner_epoch),
        buckets_count: 1,
        buckets_usage: HashMap::from([("photos".to_string(), Default::default())]),
        usage_snapshot_complete: true,
        usage_snapshot_converged: Some(true),
        usage_snapshot_set_states: vec![DataUsageSnapshotSetState {
            pool_index: u64::try_from(source.pool_index).expect("test pool index should fit"),
            set_index: u64::try_from(source.set_index).expect("test set index should fit"),
            scanner_cycle: Some(scanner_cycle),
            scanner_epoch: Some(scanner_epoch),
            scan_plan_digest: Some(scan_plan_digest.0),
            complete: true,
            tombstone: false,
            observation_only: false,
            segment_invalidation_proof: None,
        }],
        ..Default::default()
    };
    bytes::Bytes::from(serde_json::to_vec(&baseline).expect("test baseline should encode"))
}

fn complete_segment_reuse_baseline(
    source: DataUsageCacheSource,
    scan_plan_digest: DataUsageScanPlanDigest,
    scanner_cycle: u64,
    scanner_epoch: u64,
    evidence: DirtyUsageProducerEvidence,
    buckets: &[&str],
) -> bytes::Bytes {
    let mut proof = evidence
        .segment_invalidation_proof()
        .expect("durable producer evidence should produce segment proof");
    proof.cold_zero_walk_oracle = true;
    let baseline = DataUsageInfo {
        last_update: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(10)),
        scanner_cycle: Some(scanner_cycle),
        scanner_epoch: Some(scanner_epoch),
        buckets_count: u64::try_from(buckets.len()).expect("test bucket count should fit"),
        buckets_usage: buckets
            .iter()
            .map(|bucket| ((*bucket).to_string(), Default::default()))
            .collect(),
        usage_snapshot_complete: true,
        usage_snapshot_converged: Some(true),
        usage_snapshot_set_states: vec![DataUsageSnapshotSetState {
            pool_index: u64::try_from(source.pool_index).expect("test pool index should fit"),
            set_index: u64::try_from(source.set_index).expect("test set index should fit"),
            scanner_cycle: Some(scanner_cycle),
            scanner_epoch: Some(scanner_epoch),
            scan_plan_digest: Some(scan_plan_digest.0),
            complete: true,
            tombstone: false,
            observation_only: false,
            segment_invalidation_proof: Some(proof),
        }],
        ..Default::default()
    };
    bytes::Bytes::from(serde_json::to_vec(&baseline).expect("test baseline should encode"))
}

#[test]
fn scoped_scan_includes_the_baseline_pending_buckets() {
    let source = DataUsageCacheSource::new(1, 2);
    let expected_sources = HashSet::from([source]);
    let scan_plan_digest = DataUsageScanPlanDigest([9; 32]);
    let mut baseline: DataUsageInfo =
        serde_json::from_slice(&complete_usage_baseline(source, scan_plan_digest, 7, 11)).expect("test baseline should decode");
    baseline.buckets_usage.insert("stale".to_string(), Default::default());
    baseline.buckets_count = 2;
    baseline.usage_snapshot_converged = Some(false);
    baseline.usage_snapshot_pending_buckets = vec!["stale".to_string(), "deleted".to_string()];
    baseline.usage_snapshot_pending_bucket_count = 2;
    let baseline = bytes::Bytes::from(serde_json::to_vec(&baseline).expect("test baseline should encode"));
    let proof = ScannerCacheBaselineProof {
        authoritative_data: Some(&baseline),
        observed_candidate_data: None,
        expected_sources: &expected_sources,
        leader_epoch: 11,
        want_cycle: 8,
        scan_plan_digest,
    };
    let all_buckets = vec![bucket_info("photos"), bucket_info("stale"), bucket_info("cold")];

    // A bucket the last publication left pending (a partial walk that
    // published its last certified value) is walked with the dirty buckets.
    let scope = scoped_scan_scope_from_dirty_buckets(
        ScannerBucketScanScope::default(),
        HashSet::from(["photos".to_string()]),
        None,
        true,
        false,
        &all_buckets,
        proof,
    );
    assert_eq!(
        scope.selected_buckets_for_tests(),
        Some(&HashSet::from(["photos".to_string(), "stale".to_string()])),
        "pending buckets join the dirty scope; a deleted bucket is dropped"
    );

    // With nothing dirty, the pending list alone scopes the walk.
    let scope = scoped_scan_scope_from_dirty_buckets(
        ScannerBucketScanScope::default(),
        HashSet::new(),
        None,
        true,
        false,
        &all_buckets,
        proof,
    );
    assert_eq!(
        scope.selected_buckets_for_tests(),
        Some(&HashSet::from(["stale".to_string()])),
        "a pending bucket is rescanned without a dirty wake"
    );
}

#[test]
fn scoped_scan_requires_a_complete_authoritative_baseline_with_exact_set_provenance() {
    let source = DataUsageCacheSource::new(1, 2);
    let expected_sources = HashSet::from([source]);
    let scan_plan_digest = DataUsageScanPlanDigest([9; 32]);
    let baseline = complete_usage_baseline(source, scan_plan_digest, 7, 11);

    assert_eq!(
        complete_scanner_cache_baseline_plan_digest(ScannerCacheBaselineProof {
            authoritative_data: Some(&baseline),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest,
        }),
        Some(scan_plan_digest)
    );

    // A complete cycle that left buckets pending publishes unconverged on
    // the authoritative object and is still the structural baseline: its
    // pending buckets stay dirty and are rescanned, the rest reuse.
    let mut pending = serde_json::from_slice::<DataUsageInfo>(&baseline).expect("test baseline should decode");
    pending.usage_snapshot_converged = Some(false);
    pending.usage_snapshot_pending_buckets = vec!["bucket-a".to_string()];
    pending.usage_snapshot_pending_bucket_count = 1;
    let pending = bytes::Bytes::from(serde_json::to_vec(&pending).expect("test baseline should encode"));
    assert_eq!(
        complete_scanner_cache_baseline_plan_digest(ScannerCacheBaselineProof {
            authoritative_data: Some(&pending),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest,
        }),
        Some(scan_plan_digest)
    );

    let mut observational = serde_json::from_slice::<DataUsageInfo>(&baseline).expect("test baseline should decode");
    observational.usage_snapshot_converged = Some(false);
    observational.usage_snapshot_observational = true;
    let observational = bytes::Bytes::from(serde_json::to_vec(&observational).expect("test baseline should encode"));
    assert_eq!(
        complete_scanner_cache_baseline_plan_digest(ScannerCacheBaselineProof {
            authoritative_data: Some(&observational),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest,
        }),
        None,
        "an observational snapshot in the authoritative slot is not a baseline"
    );

    let mut wrong_provenance = serde_json::from_slice::<DataUsageInfo>(&baseline).expect("test baseline should decode");
    wrong_provenance.usage_snapshot_set_states[0].scan_plan_digest = Some([8; 32]);
    let wrong_provenance = bytes::Bytes::from(serde_json::to_vec(&wrong_provenance).expect("test baseline should encode"));
    assert_eq!(
        complete_scanner_cache_baseline_plan_digest(ScannerCacheBaselineProof {
            authoritative_data: Some(&wrong_provenance),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest,
        }),
        None
    );
}

#[test]
fn scoped_scan_baseline_rejections_preserve_the_existing_first_failed_check() {
    let source = DataUsageCacheSource::new(1, 2);
    let expected_sources = HashSet::from([source]);
    let digest = DataUsageScanPlanDigest([9; 32]);
    let baseline = complete_usage_baseline(source, digest, 7, 11);
    let snapshot: DataUsageInfo = serde_json::from_slice(&baseline).expect("decode complete baseline");
    let proof = ScannerCacheBaselineProof {
        authoritative_data: Some(&baseline),
        observed_candidate_data: None,
        expected_sources: &expected_sources,
        leader_epoch: 11,
        want_cycle: 8,
        scan_plan_digest: digest,
    };
    type RejectionCase = (ScannerBaselineRejection, fn(&mut DataUsageInfo));
    let cases: [RejectionCase; 13] = [
        (ScannerBaselineRejection::Incomplete, |s| s.usage_snapshot_complete = false),
        (ScannerBaselineRejection::Partial, |s| s.usage_snapshot_partial = true),
        (ScannerBaselineRejection::Marks, |s| s.usage_snapshot_converged = None),
        (ScannerBaselineRejection::Epoch, |s| s.scanner_epoch = Some(10)),
        (ScannerBaselineRejection::SourceCount, |s| s.usage_snapshot_set_states.clear()),
        (ScannerBaselineRejection::PlanMissing, |s| {
            s.usage_snapshot_set_states[0].scan_plan_digest = None
        }),
        (ScannerBaselineRejection::PlanMismatch, |s| {
            s.usage_snapshot_set_states[0].scan_plan_digest = Some([8; 32])
        }),
        (ScannerBaselineRejection::SourceMembership, |s| {
            s.usage_snapshot_set_states[0].set_index = 3
        }),
        (ScannerBaselineRejection::SetIncomplete, |s| {
            s.usage_snapshot_set_states[0].complete = false
        }),
        (ScannerBaselineRejection::SetTombstone, |s| {
            s.usage_snapshot_set_states[0].tombstone = true
        }),
        (ScannerBaselineRejection::SetEpoch, |s| {
            s.usage_snapshot_set_states[0].scanner_epoch = None
        }),
        (ScannerBaselineRejection::SetCycle, |s| {
            s.usage_snapshot_set_states[0].scanner_cycle = Some(9)
        }),
        (ScannerBaselineRejection::SetCycle, |s| {
            s.usage_snapshot_set_states[0].scanner_cycle = None
        }),
    ];
    assert_eq!(validate_scanner_cache_snapshot_plan_digest(&snapshot, proof, None), Ok(digest));
    for (expected, mutate) in cases {
        let mut invalid = snapshot.clone();
        mutate(&mut invalid);
        assert_eq!(validate_scanner_cache_snapshot_plan_digest(&invalid, proof, None), Err(expected));
        assert_eq!(complete_scanner_cache_snapshot_plan_digest(&invalid, proof, None), None);
    }
    let mut invalid = snapshot.clone();
    invalid.usage_snapshot_partial = true;
    invalid.scanner_epoch = Some(10);
    assert_eq!(
        validate_scanner_cache_snapshot_plan_digest(&invalid, proof, None),
        Err(ScannerBaselineRejection::Partial)
    );

    let two_sources = HashSet::from([source, DataUsageCacheSource::new(1, 3)]);
    let mut two_sets = snapshot.clone();
    two_sets
        .usage_snapshot_set_states
        .push(two_sets.usage_snapshot_set_states[0].clone());
    let two_set_proof = ScannerCacheBaselineProof {
        expected_sources: &two_sources,
        ..proof
    };
    assert_eq!(
        validate_scanner_cache_snapshot_plan_digest(&two_sets, two_set_proof, None),
        Err(ScannerBaselineRejection::SourceDuplicate)
    );
    two_sets.usage_snapshot_set_states[1].set_index = 3;
    two_sets.usage_snapshot_set_states[1].scan_plan_digest = Some([8; 32]);
    assert_eq!(
        validate_scanner_cache_snapshot_plan_digest(&two_sets, two_set_proof, None),
        Err(ScannerBaselineRejection::SetPlan)
    );

    let undecodable = Bytes::from_static(b"not-json");
    for (data, expected) in [
        (None, ScannerBaselineRejection::Missing),
        (Some(&undecodable), ScannerBaselineRejection::Decode),
    ] {
        assert_eq!(
            validate_scanner_cache_baseline_plan_digest(ScannerCacheBaselineProof {
                authoritative_data: data,
                ..proof
            }),
            Err(ScannerBaselineValidationFailure {
                authoritative: expected,
                observed: None
            })
        );
    }
    let mut wrong_epoch = snapshot;
    wrong_epoch.scanner_epoch = Some(10);
    let wrong_epoch = Bytes::from(serde_json::to_vec(&wrong_epoch).expect("encode stale epoch baseline"));
    let stale_proof = ScannerCacheBaselineProof {
        authoritative_data: Some(&wrong_epoch),
        ..proof
    };
    assert_eq!(
        validate_scanner_cache_baseline_plan_digest(stale_proof),
        Err(ScannerBaselineValidationFailure {
            authoritative: ScannerBaselineRejection::Epoch,
            observed: Some(ScannerBaselineRejection::Missing),
        })
    );
    assert_eq!(
        validate_scanner_cache_baseline_plan_digest(ScannerCacheBaselineProof {
            observed_candidate_data: Some(&undecodable),
            ..stale_proof
        }),
        Err(ScannerBaselineValidationFailure {
            authoritative: ScannerBaselineRejection::Epoch,
            observed: Some(ScannerBaselineRejection::Decode)
        })
    );
}

#[test]
fn scoped_scan_accepts_only_a_complete_observation_tied_to_the_authoritative_baseline() {
    let source = DataUsageCacheSource::new(1, 2);
    let expected_sources = HashSet::from([source]);
    let scan_plan_digest = DataUsageScanPlanDigest([9; 32]);
    let authoritative = complete_usage_baseline(source, scan_plan_digest, 7, 11);
    let authoritative_info =
        serde_json::from_slice::<DataUsageInfo>(&authoritative).expect("authoritative baseline should decode");
    let bootstrap_authoritative_info =
        crate::scanner::scanner_usage_bootstrap_marker(SystemTime::UNIX_EPOCH + Duration::from_secs(9), Some(11));
    let bootstrap_authoritative =
        bytes::Bytes::from(serde_json::to_vec(&bootstrap_authoritative_info).expect("bootstrap baseline should encode"));
    let mut observed_info = authoritative_info.clone();
    observed_info.last_update = Some(SystemTime::UNIX_EPOCH + Duration::from_secs(11));
    observed_info.scanner_cycle = Some(8);
    observed_info.usage_snapshot_converged = Some(false);
    observed_info.usage_snapshot_authoritative_baseline = Some(bootstrap_authoritative_info.snapshot_identity());
    observed_info.usage_snapshot_set_states[0].scanner_cycle = Some(8);
    let observed = bytes::Bytes::from(serde_json::to_vec(&observed_info).expect("observation should encode"));

    macro_rules! proof {
        ($authoritative:expr, $candidate:expr) => {
            ScannerCacheBaselineProof {
                authoritative_data: Some($authoritative),
                observed_candidate_data: $candidate,
                expected_sources: &expected_sources,
                leader_epoch: 11,
                want_cycle: 9,
                scan_plan_digest,
            }
        };
    }
    assert_eq!(
        complete_scanner_cache_baseline_plan_digest(proof!(&bootstrap_authoritative, Some(&observed))),
        Some(scan_plan_digest)
    );

    observed_info.usage_snapshot_authoritative_baseline = Some(DataUsageInfo::default().snapshot_identity());
    let mismatched_baseline = bytes::Bytes::from(serde_json::to_vec(&observed_info).expect("observation should encode"));
    assert_eq!(
        complete_scanner_cache_baseline_plan_digest(proof!(&bootstrap_authoritative, Some(&mismatched_baseline))),
        None
    );

    observed_info = serde_json::from_slice(&observed).expect("observation should decode");
    observed_info.usage_snapshot_partial = true;
    let partial = bytes::Bytes::from(serde_json::to_vec(&observed_info).expect("partial observation should encode"));
    assert_eq!(
        complete_scanner_cache_baseline_plan_digest(proof!(&bootstrap_authoritative, Some(&partial))),
        None
    );

    observed_info = serde_json::from_slice(&observed).expect("observation should decode");
    observed_info.usage_snapshot_converged = Some(true);
    let converged = bytes::Bytes::from(serde_json::to_vec(&observed_info).expect("converged observation should encode"));
    assert_eq!(
        complete_scanner_cache_baseline_plan_digest(proof!(&bootstrap_authoritative, Some(&converged))),
        None
    );

    let mut legacy_authoritative = authoritative_info.clone();
    legacy_authoritative.usage_snapshot_converged = None;
    let mut stale_info = serde_json::from_slice::<DataUsageInfo>(&observed).expect("observation should decode");
    stale_info.scanner_cycle = Some(7);
    stale_info.usage_snapshot_set_states[0].scanner_cycle = Some(7);
    stale_info.usage_snapshot_authoritative_baseline = Some(legacy_authoritative.snapshot_identity());
    let legacy_authoritative =
        bytes::Bytes::from(serde_json::to_vec(&legacy_authoritative).expect("legacy baseline should encode"));
    let stale = bytes::Bytes::from(serde_json::to_vec(&stale_info).expect("stale observation should encode"));
    assert_eq!(
        complete_scanner_cache_baseline_plan_digest(proof!(&legacy_authoritative, Some(&stale))),
        None
    );

    let malformed = bytes::Bytes::from_static(b"not data usage json");
    assert_eq!(
        complete_scanner_cache_baseline_plan_digest(proof!(&bootstrap_authoritative, Some(&malformed))),
        None
    );

    let mut nonconverged_authoritative = authoritative_info;
    nonconverged_authoritative.usage_snapshot_converged = Some(false);
    let mut observation_of_nonconverged_authoritative = nonconverged_authoritative.clone();
    observation_of_nonconverged_authoritative.last_update = Some(SystemTime::UNIX_EPOCH + Duration::from_secs(12));
    observation_of_nonconverged_authoritative.scanner_cycle = Some(8);
    observation_of_nonconverged_authoritative.usage_snapshot_set_states[0].scanner_cycle = Some(8);
    observation_of_nonconverged_authoritative.usage_snapshot_authoritative_baseline =
        Some(nonconverged_authoritative.snapshot_identity());
    observation_of_nonconverged_authoritative.usage_snapshot_observational = true;
    let mut observational_in_authoritative_slot = nonconverged_authoritative.clone();
    observational_in_authoritative_slot.usage_snapshot_observational = true;
    let nonconverged_authoritative =
        bytes::Bytes::from(serde_json::to_vec(&nonconverged_authoritative).expect("nonconverged baseline should encode"));
    let observational_in_authoritative_slot = bytes::Bytes::from(
        serde_json::to_vec(&observational_in_authoritative_slot).expect("observational baseline should encode"),
    );
    let observation_of_nonconverged_authoritative =
        bytes::Bytes::from(serde_json::to_vec(&observation_of_nonconverged_authoritative).expect("observation should encode"));
    // The unconverged authoritative snapshot is itself the baseline, so the
    // observation chained on it is not consulted.
    assert_eq!(
        complete_scanner_cache_baseline_plan_digest(ScannerCacheBaselineProof {
            authoritative_data: Some(&nonconverged_authoritative),
            observed_candidate_data: Some(&observation_of_nonconverged_authoritative),
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 9,
            scan_plan_digest,
        }),
        Some(scan_plan_digest)
    );
    // An observational snapshot that somehow sits in the authoritative slot
    // is neither a baseline nor an anchor for a chained observation.
    assert_eq!(
        complete_scanner_cache_baseline_plan_digest(ScannerCacheBaselineProof {
            authoritative_data: Some(&observational_in_authoritative_slot),
            observed_candidate_data: Some(&observation_of_nonconverged_authoritative),
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 9,
            scan_plan_digest,
        }),
        None
    );
}

#[test]
fn scoped_scan_selects_only_current_dirty_buckets_after_baseline_validation() {
    let source = DataUsageCacheSource::new(1, 2);
    let expected_sources = HashSet::from([source]);
    let baseline_scan_plan_digest = DataUsageScanPlanDigest([4; 32]);
    let current_scan_plan_digest = DataUsageScanPlanDigest([5; 32]);
    let baseline = complete_usage_baseline(source, current_scan_plan_digest, 7, 11);
    let scope = scoped_scan_scope_from_dirty_buckets(
        ScannerBucketScanScope::default(),
        HashSet::from(["photos".to_string(), "deleted".to_string()]),
        None,
        true,
        false,
        &[bucket_info("photos")],
        ScannerCacheBaselineProof {
            authoritative_data: Some(&baseline),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest: current_scan_plan_digest,
        },
    );

    assert_eq!(scope.baseline_scan_plan_digest, Some(current_scan_plan_digest));
    assert_eq!(
        scope
            .selected_buckets
            .as_deref()
            .expect("validated scope should select a bucket"),
        &HashSet::from(["photos".to_string()])
    );
    assert_ne!(scope.baseline_scan_plan_digest, Some(baseline_scan_plan_digest));
}

#[test]
fn bucket_checkpoint_binds_walk_mode_and_prefixes_instead_of_forcing_flags() {
    let activity = DataUsageScanPlanDigest([9; 32]);
    let normal = HealScanMode::Normal;
    let full_sweep = scanner_bucket_checkpoint_work_digest(activity, normal, None);
    assert_eq!(full_sweep, scanner_bucket_work_digest(activity, normal, false));
    assert_ne!(full_sweep, scanner_bucket_work_digest(activity, normal, true));
    assert_ne!(scanner_bucket_checkpoint_work_digest(activity, HealScanMode::Deep, None), full_sweep);

    let prefixes = |name: &str| ScannerBucketPrefixScanScope::from_dirty_top_level_entries(HashSet::from([name.into()])).unwrap();
    let prefix = prefixes("photos");
    let scoped = scanner_bucket_checkpoint_work_digest(activity, normal, Some(&prefix));
    assert_ne!(scoped, full_sweep);
    assert_ne!(scoped, scanner_bucket_checkpoint_work_digest(activity, normal, Some(&prefixes("videos"))));
}

#[test]
fn scoped_scan_baseline_work_proof_requires_uniform_known_set_identity() {
    let source = DataUsageCacheSource::new(1, 2);
    let second_source = DataUsageCacheSource::new(1, 3);
    let sources = HashSet::from([source, second_source]);
    let structural = DataUsageScanPlanDigest([9; 32]);
    let full = scanner_bucket_work_digest(structural, HealScanMode::Normal, true);
    let deep = scanner_bucket_work_digest(structural, HealScanMode::Deep, true);
    let encoded = complete_usage_baseline(source, full, 7, 11);
    let baseline: DataUsageInfo = serde_json::from_slice(&encoded).expect("baseline should decode");
    for (second_plan, expected) in [(full, Some(full)), (deep, None), (DataUsageScanPlanDigest([8; 32]), None)] {
        let mut candidate = baseline.clone();
        let mut second = candidate.usage_snapshot_set_states[0].clone();
        second.set_index = 3;
        second.scan_plan_digest = Some(second_plan.0);
        candidate.usage_snapshot_set_states.push(second);
        let data = Bytes::from(serde_json::to_vec(&candidate).expect("candidate should encode"));
        assert_eq!(
            complete_scanner_cache_baseline_plan_digest(ScannerCacheBaselineProof {
                authoritative_data: Some(&data),
                observed_candidate_data: None,
                expected_sources: &sources,
                leader_epoch: 11,
                want_cycle: 8,
                scan_plan_digest: structural,
            }),
            expected
        );
    }
}

#[test]
fn scoped_scan_prefix_hints_require_segment_reuse_activation() {
    let source = DataUsageCacheSource::new(1, 2);
    let expected_sources = HashSet::from([source]);
    let scan_plan_digest = DataUsageScanPlanDigest([6; 32]);
    let baseline = complete_usage_baseline(source, scan_plan_digest, 7, 11);
    let dirty_scopes = HashMap::from([
        (
            "photos".to_string(),
            DirtyUsageBucketScope::TopLevelEntries(HashSet::from(["2026".to_string()])),
        ),
        ("videos".to_string(), DirtyUsageBucketScope::WholeBucket),
    ]);

    let locally_scoped = scoped_scan_scope_from_dirty_buckets(
        ScannerBucketScanScope::default(),
        HashSet::from(["photos".to_string(), "videos".to_string()]),
        Some(&dirty_scopes),
        true,
        false,
        &[bucket_info("photos"), bucket_info("videos")],
        ScannerCacheBaselineProof {
            authoritative_data: Some(&baseline),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest,
        },
    );
    assert_eq!(
        locally_scoped.selected_buckets.as_deref(),
        Some(&HashSet::from(["photos".to_string(), "videos".to_string()]))
    );
    assert!(
        locally_scoped.prefix_scope_for("photos").is_none(),
        "production must not consume segment hints before activation"
    );
    assert!(locally_scoped.prefix_scope_for("videos").is_none());

    let activated = scoped_scan_scope_from_dirty_buckets(
        ScannerBucketScanScope::default(),
        HashSet::from(["photos".to_string(), "videos".to_string()]),
        Some(&dirty_scopes),
        true,
        true,
        &[bucket_info("photos"), bucket_info("videos")],
        ScannerCacheBaselineProof {
            authoritative_data: Some(&baseline),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest,
        },
    );
    assert!(activated.prefix_scope_for("photos").is_some());
    assert!(activated.prefix_scope_for("videos").is_none());

    let distributed_scope = scoped_scan_scope_from_dirty_buckets(
        ScannerBucketScanScope::default(),
        HashSet::from(["photos".to_string(), "videos".to_string()]),
        None,
        true,
        true,
        &[bucket_info("photos"), bucket_info("videos")],
        ScannerCacheBaselineProof {
            authoritative_data: Some(&baseline),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest,
        },
    );
    assert!(distributed_scope.prefix_scope_for("photos").is_none());
}

#[test]
fn remote_dirty_usage_invalidates_local_prefix_hints_until_distributed_proof_exists() {
    let source = DataUsageCacheSource::new(1, 2);
    let expected_sources = HashSet::from([source]);
    let scan_plan_digest = DataUsageScanPlanDigest([6; 32]);
    let baseline = complete_usage_baseline(source, scan_plan_digest, 7, 11);
    let expected_peers = HashMap::from([(
        "node-a:9000".to_string(),
        ScannerPeerDirtyUsageExpectation {
            instance_id: "instance-a".to_string(),
            generation: 7,
            pending: true,
        },
    )]);
    let remote_dirty_usage = verified_remote_dirty_usage(
        &expected_peers,
        vec![(
            "node-a:9000".to_string(),
            peer_dirty_usage_snapshot("instance-a", 7, true, &[("photos", 7)]),
        )],
    )
    .expect("fixture remote dirty usage should verify at bucket granularity");
    let dirty_scopes = HashMap::from([(
        "photos".to_string(),
        DirtyUsageBucketScope::TopLevelEntries(HashSet::from(["2026".to_string()])),
    )]);
    let dirty_usage_snapshot = DirtyUsageSnapshot {
        buckets: Arc::new(HashMap::from([("photos".to_string(), 7)])),
        scopes: Arc::new(dirty_scopes.clone()),
        generation: 7,
        covers_all_pending: true,
        covers_listed_pending: true,
    };
    let locally_scoped = scoped_scan_scope_from_dirty_buckets(
        ScannerBucketScanScope::default(),
        HashSet::from(["photos".to_string()]),
        Some(&dirty_scopes),
        true,
        true,
        &[bucket_info("photos")],
        ScannerCacheBaselineProof {
            authoritative_data: Some(&baseline),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest,
        },
    );
    assert!(
        locally_scoped.prefix_scope_for("photos").is_some(),
        "local-only evidence may narrow to a direct child segment"
    );

    let distributed = resolve_remote_dirty_usage_scope(
        ScannerBucketScanScope::default(),
        &dirty_usage_snapshot,
        remote_dirty_usage,
        &[bucket_info("photos")],
        ScannerCacheBaselineProof {
            authoritative_data: Some(&baseline),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest,
        },
    );

    assert_eq!(
        distributed
            .scope
            .selected_buckets
            .as_deref()
            .expect("distributed invalidation still selects the dirty bucket"),
        &HashSet::from(["photos".to_string()])
    );
    assert!(
        distributed.scope.prefix_scope_for("photos").is_none(),
        "peer dirty state is not a distributed segment invalidation proof"
    );
    assert_eq!(distributed.remote_dirty_usage_acknowledgements.len(), 1);
    let evidence = distributed
        .distributed_segment_invalidation_evidence
        .expect("same-window peer snapshot and scoped ACK capability form distributed evidence");
    assert_eq!(evidence.peer_count, 1);
    assert_eq!(evidence.dirty_peer_count, 1);
    assert_eq!(
        evidence.invalidation_domain,
        crate::segment_invalidation::SegmentInvalidationDomain::DistributedEc
    );
    assert!(evidence.distributed_ec_invalidation);
    assert!(evidence.same_window_remote_proof);
    assert!(evidence.all_peers_bound_to_generation_window);
}

#[test]
#[serial]
fn distributed_segment_reuse_activation_keeps_remote_dirty_buckets_at_bucket_scope() {
    clear_dirty_usage_buckets_for_tests();
    let source = DataUsageCacheSource::new(1, 2);
    let expected_sources = HashSet::from([source]);
    let scan_plan_digest = DataUsageScanPlanDigest([9; 32]);
    let entries = BTreeSet::from(["2026".to_string()]);
    let bytes = encode_durable_dirty_usage_producer_replay_record(vec![ScannerDurableDirtyUsageReplayEntry {
        bucket: "photos".to_string(),
        generation: 7,
        scope: ScannerDurableDirtyUsageReplayScope::TopLevelEntries { entries },
        producers: crate::segment_invalidation::SegmentInvalidationProducerIdentity::REQUIRED_PRODUCTION
            .iter()
            .copied()
            .collect(),
    }])
    .expect("durable dirty usage replay record should encode");
    replay_durable_dirty_usage_producer_record(&bytes).expect("durable dirty usage replay should restore producer proof");
    let dirty_usage_snapshot =
        snapshot_dirty_usage_buckets(&[bucket_info("photos"), bucket_info("archive")], dirty_usage_generation());
    let evidence = dirty_usage_producer_evidence(&dirty_usage_snapshot);
    let baseline = complete_segment_reuse_baseline(source, scan_plan_digest, 7, 11, evidence, &["photos", "archive"]);
    let expected_peers = HashMap::from([(
        "node-a:9000".to_string(),
        ScannerPeerDirtyUsageExpectation {
            instance_id: "instance-a".to_string(),
            generation: 3,
            pending: true,
        },
    )]);
    let remote_dirty_usage = verified_remote_dirty_usage(
        &expected_peers,
        vec![(
            "node-a:9000".to_string(),
            peer_dirty_usage_snapshot("instance-a", 3, true, &[("archive", 3)]),
        )],
    )
    .expect("fixture remote dirty usage should verify at bucket granularity");

    let result = resolve_remote_dirty_usage_scope(
        ScannerBucketScanScope::default(),
        &dirty_usage_snapshot,
        remote_dirty_usage,
        &[bucket_info("photos"), bucket_info("archive")],
        ScannerCacheBaselineProof {
            authoritative_data: Some(&baseline),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest,
        },
    );

    assert_eq!(
        result
            .scope
            .selected_buckets
            .as_deref()
            .expect("distributed reuse still selects both dirty buckets"),
        &HashSet::from(["photos".to_string(), "archive".to_string()])
    );
    assert!(
        result.scope.prefix_scope_for("photos").is_some(),
        "durable local producer proof may activate local segment reuse after distributed ACK capability evidence"
    );
    assert!(
        result
            .segment_reuse_activation_preflight
            .expect("actual scope proof is retained for observation")
            .scanner_segment_reuse_activated
    );
    assert!(
        result.scope.prefix_scope_for("archive").is_none(),
        "remote dirty usage has only bucket-granularity evidence and must not be narrowed to a local prefix"
    );
    assert_eq!(result.remote_dirty_usage_acknowledgements.len(), 1);
    assert!(result.distributed_segment_invalidation_evidence.is_some());
    clear_dirty_usage_buckets_for_tests();
}

fn peer_dirty_usage_snapshot(
    instance_id: &str,
    generation: u64,
    complete: bool,
    buckets: &[(&str, u64)],
) -> EcstoreScannerPeerDirtyUsageSnapshot {
    EcstoreScannerPeerDirtyUsageSnapshot {
        owner_id: uuid::Uuid::from_u128(0x11111111111111111111111111111111).to_string(),
        instance_id: instance_id.to_string(),
        generation,
        pending_bucket_count: u64::try_from(buckets.len()).expect("test bucket count should fit"),
        protocol_version: crate::SCANNER_DIRTY_USAGE_SNAPSHOT_PROTOCOL_VERSION,
        complete,
        buckets: buckets
            .iter()
            .map(|(bucket, generation)| {
                (
                    (*bucket).to_string(),
                    crate::storage_api::EcstoreScannerPeerDirtyUsageBucket {
                        bucket_incarnation: uuid::Uuid::from_u128(0x22222222222222222222222222222222),
                        generation: *generation,
                    },
                )
            })
            .collect(),
    }
}

#[test]
fn verified_remote_dirty_usage_buckets_merges_only_complete_current_snapshots() {
    let expected_peers = HashMap::from([
        (
            "node-a:9000".to_string(),
            ScannerPeerDirtyUsageExpectation {
                instance_id: "instance-a".to_string(),
                generation: 7,
                pending: true,
            },
        ),
        (
            "node-b:9000".to_string(),
            ScannerPeerDirtyUsageExpectation {
                instance_id: "instance-b".to_string(),
                generation: 3,
                pending: true,
            },
        ),
    ]);

    assert_eq!(
        verified_remote_dirty_usage(
            &expected_peers,
            vec![
                (
                    "node-a:9000".to_string(),
                    peer_dirty_usage_snapshot("instance-a", 7, true, &[("photos", 7)]),
                ),
                (
                    "node-b:9000".to_string(),
                    peer_dirty_usage_snapshot("instance-b", 3, true, &[("archive", 3)]),
                ),
            ],
        ),
        Some(VerifiedRemoteDirtyUsage {
            dirty_buckets: HashSet::from(["photos".to_string(), "archive".to_string()]),
            acknowledgements: vec![
                crate::scanner::ScannerDirtyUsageAcknowledgement {
                    host: "node-a:9000".to_string(),
                    instance_id: "instance-a".to_string(),
                    kind: crate::scanner::ScannerDirtyUsageAcknowledgementKind::Scoped {
                        owner_id: uuid::Uuid::from_u128(0x11111111111111111111111111111111).to_string(),
                        entries: vec![crate::storage_api::EcstoreScannerScopedDirtyUsageAckEntry {
                            bucket: "photos".to_string(),
                            bucket_incarnation: uuid::Uuid::from_u128(0x22222222222222222222222222222222),
                            generation: 7,
                        }],
                    },
                },
                crate::scanner::ScannerDirtyUsageAcknowledgement {
                    host: "node-b:9000".to_string(),
                    instance_id: "instance-b".to_string(),
                    kind: crate::scanner::ScannerDirtyUsageAcknowledgementKind::Scoped {
                        owner_id: uuid::Uuid::from_u128(0x11111111111111111111111111111111).to_string(),
                        entries: vec![crate::storage_api::EcstoreScannerScopedDirtyUsageAckEntry {
                            bucket: "archive".to_string(),
                            bucket_incarnation: uuid::Uuid::from_u128(0x22222222222222222222222222222222),
                            generation: 3,
                        }],
                    },
                },
            ],
            peer_count: 2,
            dirty_peer_count: 2,
        })
    );
}

#[test]
fn verified_remote_dirty_usage_rejects_peer_snapshot_that_contradicts_activity_pending_state() {
    let expected_peers = HashMap::from([(
        "node-a:9000".to_string(),
        ScannerPeerDirtyUsageExpectation {
            instance_id: "instance-a".to_string(),
            generation: 7,
            pending: false,
        },
    )]);

    assert!(
        verified_remote_dirty_usage(
            &expected_peers,
            vec![(
                "node-a:9000".to_string(),
                peer_dirty_usage_snapshot("instance-a", 7, true, &[("photos", 7)]),
            )],
        )
        .is_none(),
        "a clean activity window cannot authorize a dirty peer snapshot or scoped ACK"
    );
}

#[test]
fn scanner_scoped_dirty_usage_ack_cost_threshold_is_single_protocol_batch() {
    let acknowledgement = |entry_count: usize| crate::scanner::ScannerDirtyUsageAcknowledgement {
        host: "node-a:9000".to_string(),
        instance_id: "instance-a".to_string(),
        kind: crate::scanner::ScannerDirtyUsageAcknowledgementKind::Scoped {
            owner_id: uuid::Uuid::from_u128(0x11111111111111111111111111111111).to_string(),
            entries: (0..entry_count)
                .map(|index| crate::storage_api::EcstoreScannerScopedDirtyUsageAckEntry {
                    bucket: format!("bucket-{index:02}"),
                    bucket_incarnation: uuid::Uuid::from_u128(0x22222222222222222222222222222222),
                    generation: 7,
                })
                .collect(),
        },
    };

    assert!(!scanner_scoped_dirty_usage_ack_exceeds_cost_threshold(&[acknowledgement(
        crate::SCANNER_SCOPED_DIRTY_USAGE_ACK_MAX_ENTRIES
    )]));
    assert!(scanner_scoped_dirty_usage_ack_exceeds_cost_threshold(&[acknowledgement(
        crate::SCANNER_SCOPED_DIRTY_USAGE_ACK_MAX_ENTRIES + 1
    )]));
}

#[test]
fn remote_dirty_usage_scope_resolution_falls_back_when_ack_batch_exceeds_threshold() {
    let source = DataUsageCacheSource::new(1, 2);
    let expected_sources = HashSet::from([source]);
    let scan_plan_digest = DataUsageScanPlanDigest([7; 32]);
    let baseline = complete_usage_baseline(source, scan_plan_digest, 7, 11);
    let bucket_names = (0..=crate::SCANNER_SCOPED_DIRTY_USAGE_ACK_MAX_ENTRIES)
        .map(|index| format!("remote-{index:02}"))
        .collect::<Vec<_>>();
    let bucket_refs = bucket_names.iter().map(|bucket| (bucket.as_str(), 7)).collect::<Vec<_>>();
    let all_buckets = bucket_names.iter().map(|bucket| bucket_info(bucket)).collect::<Vec<_>>();
    let expected_peers = HashMap::from([(
        "node-a:9000".to_string(),
        ScannerPeerDirtyUsageExpectation {
            instance_id: "instance-a".to_string(),
            generation: 7,
            pending: true,
        },
    )]);
    let remote_dirty_usage = verified_remote_dirty_usage(
        &expected_peers,
        vec![("node-a:9000".to_string(), peer_dirty_usage_snapshot("instance-a", 7, true, &bucket_refs))],
    )
    .expect("fixture peer state should verify before the resolver cost gate");

    let result = resolve_remote_dirty_usage_scope(
        ScannerBucketScanScope::default(),
        &DirtyUsageSnapshot {
            buckets: Arc::new(HashMap::new()),
            scopes: Arc::new(HashMap::new()),
            generation: 7,
            covers_all_pending: true,
            covers_listed_pending: true,
        },
        remote_dirty_usage,
        &all_buckets,
        ScannerCacheBaselineProof {
            authoritative_data: Some(&baseline),
            observed_candidate_data: None,
            expected_sources: &expected_sources,
            leader_epoch: 11,
            want_cycle: 8,
            scan_plan_digest,
        },
    );

    assert!(
        result.scope.is_default(),
        "oversized scoped ACK batches must force the production resolver back to a full scan"
    );
    assert!(
        result.remote_dirty_usage_acknowledgements.is_empty(),
        "full-scan fallback must not send a scoped ACK that peers would reject or split"
    );
    assert!(result.distributed_segment_invalidation_evidence.is_none());
}

#[test]
fn verified_remote_dirty_usage_buckets_rejects_incomplete_or_stale_peer_state() {
    let expected_peers = HashMap::from([(
        "node-a:9000".to_string(),
        ScannerPeerDirtyUsageExpectation {
            instance_id: "instance-a".to_string(),
            generation: 7,
            pending: true,
        },
    )]);

    for snapshot in [
        peer_dirty_usage_snapshot("instance-a", 7, false, &[("photos", 7)]),
        peer_dirty_usage_snapshot("instance-a", 6, true, &[("photos", 6)]),
        peer_dirty_usage_snapshot("instance-b", 7, true, &[("photos", 7)]),
        peer_dirty_usage_snapshot("instance-a", 7, true, &[]),
    ] {
        assert!(
            verified_remote_dirty_usage(&expected_peers, vec![("node-a:9000".to_string(), snapshot)]).is_none(),
            "incomplete, stale, mismatched, or empty pending peer state must fall back to a full scan"
        );
    }
}

#[tokio::test]
#[serial]
async fn distributed_scoped_scan_falls_back_when_remote_ack_exceeds_protocol_batch() {
    let (_temp_dir, store) = setup_two_pool_scanner_store().await;
    clear_dirty_usage_buckets_for_tests();
    record_dirty_usage_bucket("local-dirty");
    let local_generation = dirty_usage_generation();
    let remote_dirty_buckets = (0..=crate::SCANNER_SCOPED_DIRTY_USAGE_ACK_MAX_ENTRIES)
        .map(|index| (format!("remote-{index:02}"), 7))
        .collect::<Vec<_>>();
    let mut all_buckets = vec![bucket_info_with_created_time("local-dirty")];
    all_buckets.extend(
        remote_dirty_buckets
            .iter()
            .map(|(bucket, _)| bucket_info_with_created_time(bucket)),
    );
    let snapshot_buckets = remote_dirty_buckets
        .iter()
        .map(|(bucket, generation)| (bucket.as_str(), *generation))
        .collect::<Vec<_>>();
    let baseline_digest = DataUsageScanPlanDigest([8; 32]);
    let baseline = complete_usage_baseline(DataUsageCacheSource::new(1, 2), baseline_digest, 7, 11);
    let expected_sources = HashSet::from([DataUsageCacheSource::new(1, 2)]);
    let dirty_usage_snapshot = snapshot_dirty_usage_buckets(&all_buckets, local_generation);
    let activity_before = BTreeMap::from([(
        "node-a:9000".to_string(),
        crate::scanner::scanner_node_activity_for_tests("instance-a", 5, 7, true),
    )]);

    let result = super::io_cycle::resolve_scanner_bucket_scan_scope_for_tests(
        store.as_ref(),
        true,
        super::io_cycle::ScannerBucketScopeResolution {
            remote_window: None,
            requested_scope: ScannerBucketScanScope::default(),
            baseline_proof: ScannerCacheBaselineProof {
                authoritative_data: Some(&baseline),
                observed_candidate_data: None,
                expected_sources: &expected_sources,
                leader_epoch: 11,
                want_cycle: 8,
                scan_plan_digest: baseline_digest,
            },
            activity_before: &activity_before,
            dirty_usage_snapshot: &dirty_usage_snapshot,
            all_buckets: &all_buckets,
            requires_full_scan: false,
            test_peer_snapshots: Some(vec![(
                "node-a:9000".to_string(),
                peer_dirty_usage_snapshot("instance-a", 7, true, &snapshot_buckets),
            )]),
            test_scoped_dirty_usage_capability: Some(true),
        },
    )
    .await;

    assert!(
        result.scope.is_default(),
        "remote scoped acknowledgements above one protocol batch must force a full scan"
    );
    assert!(
        result.remote_dirty_usage_acknowledgements.is_empty(),
        "full-scan fallback must not send scoped remote acknowledgements"
    );
    clear_dirty_usage_buckets_for_tests();
}

#[tokio::test]
async fn distributed_scoped_scan_falls_back_when_remote_scoped_ack_capability_is_rejected() {
    let (_temp_dir, store) = setup_two_pool_scanner_store().await;
    let source = DataUsageCacheSource::new(1, 2);
    let expected_sources = HashSet::from([source]);
    let scan_plan_digest = DataUsageScanPlanDigest([7; 32]);
    let baseline = complete_usage_baseline(source, scan_plan_digest, 7, 11);
    let dirty_usage_snapshot = DirtyUsageSnapshot {
        buckets: Arc::new(HashMap::new()),
        scopes: Arc::new(HashMap::new()),
        generation: 7,
        covers_all_pending: true,
        covers_listed_pending: true,
    };
    let activity_before = BTreeMap::from([(
        "node-a:9000".to_string(),
        crate::scanner::scanner_node_activity_for_tests("instance-a", 5, 7, true),
    )]);

    for (capability, expected_buckets, expected_ack_count) in
        [(true, Some(HashSet::from(["photos".to_string()])), 1), (false, None, 0)]
    {
        let result = super::io_cycle::resolve_scanner_bucket_scan_scope_for_tests(
            store.as_ref(),
            true,
            super::io_cycle::ScannerBucketScopeResolution {
                remote_window: None,
                requested_scope: ScannerBucketScanScope::default(),
                baseline_proof: ScannerCacheBaselineProof {
                    authoritative_data: Some(&baseline),
                    observed_candidate_data: None,
                    expected_sources: &expected_sources,
                    leader_epoch: 11,
                    want_cycle: 8,
                    scan_plan_digest,
                },
                activity_before: &activity_before,
                dirty_usage_snapshot: &dirty_usage_snapshot,
                all_buckets: &[bucket_info_with_created_time("photos")],
                requires_full_scan: false,
                test_peer_snapshots: Some(vec![(
                    "node-a:9000".to_string(),
                    peer_dirty_usage_snapshot("instance-a", 7, true, &[("photos", 7)]),
                )]),
                test_scoped_dirty_usage_capability: Some(capability),
            },
        )
        .await;

        assert_eq!(result.scope.selected_buckets.as_deref(), expected_buckets.as_ref());
        assert_eq!(result.remote_dirty_usage_acknowledgements.len(), expected_ack_count);
        assert_eq!(
            result.distributed_segment_invalidation_evidence.is_some(),
            capability,
            "distributed evidence requires an authenticated scoped ACK capability probe"
        );
    }
}

fn bucket_info_with_created_time(name: &str) -> BucketInfo {
    BucketInfo {
        created: Some(time::OffsetDateTime::UNIX_EPOCH),
        ..bucket_info(name)
    }
}

#[test]
fn scoped_set_scan_rebuilds_selected_buckets_and_drops_deleted_buckets() {
    let baseline_digest = DataUsageScanPlanDigest([1; 32]);
    let current_digest = DataUsageScanPlanDigest([2; 32]);
    let mut old_cache = complete_set_usage_cache(&[("stable", 10), ("dirty", 20), ("deleted", 30)], baseline_digest);
    old_cache.replace(
        "stable/prefix",
        "stable",
        DataUsageEntry {
            size: 5,
            objects: 1,
            ..Default::default()
        },
    );
    let all_buckets = vec![
        bucket_info_with_created_time("stable"),
        bucket_info_with_created_time("dirty"),
    ];
    let selected_buckets = Arc::new(HashSet::from(["stable".to_string(), "dirty".to_string(), "deleted".to_string()]));

    let prepared = prepare_scoped_set_scan(
        &old_cache,
        &all_buckets,
        &all_buckets,
        &ScannerBucketScanScope {
            selected_buckets: Some(selected_buckets),
            selected_bucket_prefixes: None,
            baseline_scan_plan_digest: Some(baseline_digest),
        },
        ScannerSetCacheGeneration {
            want_cycle: 8,
            leader_epoch: 11,
            tier_registry_generation: 13,
            source: DataUsageCacheSource::new(1, 2),
            scan_plan_digest: current_digest,
        },
        None,
    )
    .expect("complete matching set cache should support a scoped scan");

    assert_eq!(
        prepared.buckets.iter().map(|bucket| bucket.name.as_str()).collect::<Vec<_>>(),
        ["stable", "dirty"]
    );
    let stable = prepared
        .cache
        .checked_flatten("stable")
        .expect("selected bucket placeholder should exist");
    assert_eq!((stable.size, stable.objects), (0, 0));
    let observation = rustfs_scanner_metrics::scan_observation::ScannerScanObservation::default();
    prepared.record_cold_bucket_reuse(&observation);
    assert_eq!(observation.snapshot().bucket_reuse["scoped_cold_bucket"].count, 0);

    assert!(prepared.cache.find("stable/prefix").is_none());
    assert_eq!(prepared.cache.find("dirty").map(|entry| (entry.size, entry.objects)), Some((0, 0)));
    assert!(prepared.cache.find("deleted").is_none());
    assert_eq!(prepared.cache.info.scan_plan_digest, Some(current_digest));
    assert_eq!(prepared.cache.info.next_cycle, 8);
    assert!(!prepared.cache.info.snapshot_complete);
    assert!(prepared.cache.info.lkg_snapshot_complete);
    assert_eq!(prepared.cache.info.lkg_next_cycle, Some(7));
    assert_eq!(prepared.cache.info.lkg_scan_plan_digest, Some(baseline_digest));
}

#[test]
fn cold_bucket_reuse_observation_rejects_unbound_or_failed_preparation() {
    let baseline_digest = DataUsageScanPlanDigest([1; 32]);
    let mut old_cache = complete_set_usage_cache(&[("stable", 10), ("dirty", 20)], baseline_digest);
    old_cache.info.scan_bucket_incarnations = test_bucket_incarnations(&["stable", "dirty"]);
    let incarnations = old_cache.info.scan_bucket_incarnations.clone();
    let buckets = vec![
        bucket_info_with_created_time("stable"),
        bucket_info_with_created_time("dirty"),
    ];
    let scope = ScannerBucketScanScope {
        selected_buckets: Some(Arc::new(HashSet::from(["dirty".to_string()]))),
        selected_bucket_prefixes: None,
        baseline_scan_plan_digest: Some(baseline_digest),
    };
    let generation = ScannerSetCacheGeneration {
        want_cycle: 8,
        leader_epoch: 11,
        tier_registry_generation: 13,
        source: DataUsageCacheSource::new(1, 2),
        scan_plan_digest: DataUsageScanPlanDigest([2; 32]),
    };
    let observation = rustfs_scanner_metrics::scan_observation::ScannerScanObservation::default();
    let prepared = prepare_scoped_set_scan(&old_cache, &buckets, &buckets, &scope, generation, Some(&incarnations))
        .expect("bound complete cache permits a cold bucket copy");
    prepared.record_cold_bucket_reuse(&observation);
    assert_eq!(observation.snapshot().bucket_reuse["scoped_cold_bucket"].count, 1);

    for case in ["incomplete", "duplicate", "nil_incarnation"] {
        let mut invalid_cache = old_cache.clone();
        let mut invalid_buckets = buckets.clone();
        let mut invalid_incarnations = incarnations.clone();
        match case {
            "incomplete" => invalid_cache.info.snapshot_complete = false,
            "duplicate" => invalid_buckets.push(buckets[0].clone()),
            "nil_incarnation" => {
                invalid_incarnations.insert("stable".to_string(), Uuid::nil());
            }
            _ => unreachable!("fixed test cases"),
        }
        let prepared = prepare_scoped_set_scan(
            &invalid_cache,
            &invalid_buckets,
            &invalid_buckets,
            &scope,
            generation,
            Some(&invalid_incarnations),
        );
        assert!(prepared.is_none(), "{case} must not return a reusable prepared cache");
        if let Some(prepared) = prepared {
            prepared.record_cold_bucket_reuse(&observation);
        }
        assert_eq!(
            observation.snapshot().bucket_reuse["scoped_cold_bucket"].count,
            1,
            "{case} does not count completed reuse"
        );
    }
}

#[tokio::test]
async fn current_root_reuse_counts_only_successful_collector_delivery() {
    use rustfs_scanner_metrics::scan_observation::ScannerScanObservation;

    let observation = ScannerScanObservation::default();
    let cache = DataUsageCache::default();
    let pending = AtomicBool::new(false);
    let root = || DataUsageEntryInfo {
        name: "bucket".to_string(),
        parent: DATA_USAGE_ROOT.to_string(),
        entry: DataUsageEntry {
            size: 10,
            objects: 2,
            ..Default::default()
        },
        bucket_incarnation: Some(Uuid::from_u128(7)),
        tier_registry_generation: None,
        value_origin: None,
    };
    let (sender, mut receiver) = mpsc::channel(1);
    super::io_cache::send_current_cache_root_entry(&sender, root(), &cache, &pending, &observation)
        .await
        .expect("current root is delivered to the collector");
    let delivered = receiver.recv().await.expect("collector received the root");
    assert_eq!((delivered.entry.size, delivered.entry.objects), (10, 2));
    assert_eq!(observation.snapshot().bucket_reuse["current_root"].count, 1);
    drop(receiver);
    assert!(
        super::io_cache::send_current_cache_root_entry(&sender, root(), &cache, &pending, &observation)
            .await
            .is_err()
    );
    assert_eq!(
        observation.snapshot().bucket_reuse["current_root"].count,
        1,
        "closed collector is not completed reuse"
    );

    let (sender, _receiver) = mpsc::channel(1);
    sender.send(root()).await.expect("fill bounded collector channel");
    {
        let mut send = std::pin::pin!(super::io_cache::send_current_cache_root_entry(
            &sender,
            root(),
            &cache,
            &pending,
            &observation,
        ));
        assert!(futures::poll!(send.as_mut()).is_pending(), "full collector keeps reuse unfinished");
    }
    assert_eq!(
        observation.snapshot().bucket_reuse["current_root"].count,
        1,
        "dropping unfinished delivery is not reuse"
    );
    assert_eq!(observation.snapshot().bucket_reuse["scoped_cold_bucket"].count, 0);
}

#[test]
fn scoped_set_scan_reuses_unselected_buckets_with_matching_incarnations() {
    let baseline_digest = DataUsageScanPlanDigest([1; 32]);
    let current_digest = DataUsageScanPlanDigest([2; 32]);
    let mut old_cache = complete_set_usage_cache(&[("stable", 10), ("dirty", 20)], baseline_digest);
    old_cache.replace(
        "stable/prefix",
        "stable",
        DataUsageEntry {
            size: 5,
            objects: 1,
            ..Default::default()
        },
    );
    old_cache.info.scan_bucket_incarnations = test_bucket_incarnations(&["stable", "dirty"]);
    let current_incarnations = old_cache.info.scan_bucket_incarnations.clone();
    let all_buckets = vec![
        bucket_info_with_created_time("stable"),
        bucket_info_with_created_time("dirty"),
    ];

    let prepared = prepare_scoped_set_scan(
        &old_cache,
        &all_buckets,
        &all_buckets,
        &ScannerBucketScanScope {
            selected_buckets: Some(Arc::new(HashSet::from(["dirty".to_string()]))),
            selected_bucket_prefixes: None,
            baseline_scan_plan_digest: Some(baseline_digest),
        },
        ScannerSetCacheGeneration {
            want_cycle: 8,
            leader_epoch: 11,
            tier_registry_generation: 13,
            source: DataUsageCacheSource::new(1, 2),
            scan_plan_digest: current_digest,
        },
        Some(&current_incarnations),
    )
    .expect("matching bucket incarnations should authorize cold bucket reuse");

    let observation = rustfs_scanner_metrics::scan_observation::ScannerScanObservation::default();
    prepared.record_cold_bucket_reuse(&observation);
    let observed = observation.snapshot();
    assert_eq!(observed.bucket_reuse["scoped_cold_bucket"].count, 1);
    assert_eq!(observed.bucket_reuse["current_root"].count, 0);
    assert!(observed.cache_reuse.values().all(|reuse| reuse.count == 0));
    assert_eq!(prepared.buckets.iter().map(|bucket| bucket.name.as_str()).collect::<Vec<_>>(), ["dirty"]);
    let stable = prepared
        .cache
        .checked_flatten("stable")
        .expect("unselected stable bucket should be copied with children");
    assert_eq!((stable.size, stable.objects), (15, 2));
    assert_eq!(prepared.cache.find("dirty").map(|entry| (entry.size, entry.objects)), Some((0, 0)));
    assert_eq!(prepared.cache.info.scan_bucket_incarnations, current_incarnations);
    let proof = prepared
        .cold_bucket_reuse_proof
        .as_ref()
        .expect("cold bucket reuse should be explicitly bound");
    assert_eq!(proof.baseline_scan_plan_digest, baseline_digest);
    assert_eq!(proof.source, DataUsageCacheSource::new(1, 2));
    assert_eq!(proof.bucket_incarnations, HashMap::from([("stable".to_string(), Uuid::from_u128(1))]));
}

#[test]
fn scoped_set_scan_reuses_all_cold_buckets_with_matching_incarnations() {
    let baseline_digest = DataUsageScanPlanDigest([1; 32]);
    let current_digest = DataUsageScanPlanDigest([2; 32]);
    let mut old_cache = complete_set_usage_cache(&[("stable", 10), ("archive", 20)], baseline_digest);
    old_cache.info.scan_bucket_incarnations = test_bucket_incarnations(&["stable", "archive"]);
    let current_incarnations = old_cache.info.scan_bucket_incarnations.clone();
    let all_buckets = vec![
        bucket_info_with_created_time("stable"),
        bucket_info_with_created_time("archive"),
    ];

    let prepared = prepare_scoped_set_scan(
        &old_cache,
        &all_buckets,
        &all_buckets,
        &ScannerBucketScanScope {
            selected_buckets: Some(Arc::new(HashSet::from(["dirty-on-another-set".to_string()]))),
            selected_bucket_prefixes: None,
            baseline_scan_plan_digest: Some(baseline_digest),
        },
        ScannerSetCacheGeneration {
            want_cycle: 8,
            leader_epoch: 11,
            tier_registry_generation: 13,
            source: DataUsageCacheSource::new(1, 2),
            scan_plan_digest: current_digest,
        },
        Some(&current_incarnations),
    )
    .expect("a set with only cold buckets should reuse the complete bound baseline");

    assert!(prepared.buckets.is_empty());
    assert_eq!(prepared.cache.find("stable").map(|entry| entry.size), Some(10));
    assert_eq!(prepared.cache.find("archive").map(|entry| entry.size), Some(20));
    assert_eq!(
        prepared
            .cold_bucket_reuse_proof
            .as_ref()
            .expect("all cold bucket reuse should carry incarnation proof")
            .bucket_incarnations,
        current_incarnations
    );
}

#[test]
fn scoped_set_scan_rejects_unbound_bucket_incarnations() {
    let baseline_digest = DataUsageScanPlanDigest([1; 32]);
    let old_cache = complete_set_usage_cache(&[("stable", 10), ("dirty", 20)], baseline_digest);
    let scope = ScannerBucketScanScope {
        selected_buckets: Some(Arc::new(HashSet::from(["dirty".to_string()]))),
        selected_bucket_prefixes: None,
        baseline_scan_plan_digest: Some(baseline_digest),
    };
    let generation = ScannerSetCacheGeneration {
        want_cycle: 8,
        leader_epoch: 11,
        tier_registry_generation: 13,
        source: DataUsageCacheSource::new(1, 2),
        scan_plan_digest: DataUsageScanPlanDigest([2; 32]),
    };
    for created in [
        None,
        Some(OffsetDateTime::UNIX_EPOCH),
        Some(OffsetDateTime::UNIX_EPOCH + time::Duration::days(1)),
    ] {
        let mut stable = bucket_info("stable");
        stable.created = created;
        let buckets = vec![stable, bucket_info_with_created_time("dirty")];
        assert!(
            prepare_scoped_set_scan(&old_cache, &buckets, &buckets, &scope, generation, None).is_none(),
            "missing identity, volume timestamps and same-name recreation must all rebuild"
        );
    }
    let mut mismatched = test_bucket_incarnations(&["stable", "dirty"]);
    mismatched.insert("stable".to_string(), Uuid::from_u128(99));
    let mut old_cache = old_cache;
    old_cache.info.scan_bucket_incarnations = test_bucket_incarnations(&["stable", "dirty"]);
    let buckets = vec![
        bucket_info_with_created_time("stable"),
        bucket_info_with_created_time("dirty"),
    ];
    assert!(
        prepare_scoped_set_scan(&old_cache, &buckets, &buckets, &scope, generation, Some(&mismatched)).is_none(),
        "a same-name unselected bucket with a different incarnation must rebuild"
    );
}

pub(crate) fn assert_incarnation_change_rejects_carry_and_old_certificate(old: Uuid, current: Uuid) {
    use crate::DataUsageBucketValueOrigin;
    use rustfs_data_usage::TierAccountingProof;
    assert_ne!(old, current);
    let digest = DataUsageScanPlanDigest([1; 32]);
    let mut old_cache = complete_set_usage_cache(&[("bucket", 10), ("dirty", 20)], digest);
    old_cache.info.scan_bucket_incarnations = HashMap::from([("bucket".into(), old), ("dirty".into(), Uuid::from_u128(3))]);
    let mut identities = old_cache.info.scan_bucket_incarnations.clone();
    let buckets = vec![
        bucket_info_with_created_time("bucket"),
        bucket_info_with_created_time("dirty"),
    ];
    let scope = ScannerBucketScanScope {
        selected_buckets: Some(Arc::new(HashSet::from(["dirty".into()]))),
        selected_bucket_prefixes: None,
        baseline_scan_plan_digest: Some(digest),
    };
    let generation = ScannerSetCacheGeneration {
        want_cycle: 8,
        leader_epoch: 11,
        tier_registry_generation: 13,
        source: DataUsageCacheSource::new(1, 2),
        scan_plan_digest: DataUsageScanPlanDigest([2; 32]),
    };
    assert!(prepare_scoped_set_scan(&old_cache, &buckets, &buckets, &scope, generation, Some(&identities)).is_some());
    identities.insert("bucket".into(), current);
    assert!(
        prepare_scoped_set_scan(&old_cache, &buckets, &buckets, &scope, generation, Some(&identities)).is_none(),
        "an old source root cannot be carried across recreation"
    );

    for bucket in ["bucket", "dirty"] {
        let mut entry = old_cache.checked_flatten(bucket).unwrap();
        entry.tier_accounting_proof = Some(TierAccountingProof {
            logical_total: entry.size as u64,
            logical_known: entry.size as u64,
            ..Default::default()
        });
        old_cache.replace(bucket, DATA_USAGE_ROOT, entry);
        old_cache.info.scan_bucket_value_origins.insert(
            bucket.into(),
            DataUsageBucketValueOrigin {
                epoch: 11,
                cycle: 7,
                completed_at: old_cache.info.last_update.unwrap(),
                carried: false,
            },
        );
    }
    let sources = HashSet::from([generation.source]);
    let names = vec!["bucket".into(), "dirty".into()];
    let build = |cache: DataUsageCache, cycle| {
        completed_usage_candidate(
            &[cache],
            &ScannerSnapshotScope {
                sources: &sources,
                buckets: &names,
                identity: ScannerSnapshotIdentity {
                    cycle,
                    leader_epoch: 11,
                    plan_digest: digest,
                    coverage_digest: digest,
                    tier_registry_generation: Some(13),
                },
            },
            &[],
            true,
            false,
        )
        .expect("valid exact source root")
    };
    let (baseline, _) = build(old_cache.clone(), 7).prepare(ScannerCycleStatus::Complete, &ScannerCyclePendingBuckets::new());
    assert!(baseline.buckets_usage["bucket"].usage_certification.is_some());
    old_cache.info.next_cycle = 8;
    old_cache.info.scan_bucket_incarnations = identities;
    for origin in old_cache.info.scan_bucket_value_origins.values_mut() {
        origin.carried = true;
    }
    let mut successor = build(old_cache, 8);
    successor.retain_carried_certifications(&baseline);
    let (successor, _) = successor.prepare(ScannerCycleStatus::Complete, &ScannerCyclePendingBuckets::from(["bucket".into()]));
    assert_eq!(successor.buckets_usage["bucket"].size, baseline.buckets_usage["bucket"].size);
    assert!(
        successor.buckets_usage["bucket"].usage_certification.is_none(),
        "equal counters do not transfer a dead incarnation's certificate"
    );
}

#[test]
fn scoped_set_scan_falls_back_when_an_unselected_bucket_has_no_baseline() {
    let baseline_digest = DataUsageScanPlanDigest([3; 32]);
    let old_cache = complete_set_usage_cache(&[("stable", 10)], baseline_digest);
    let all_buckets = vec![bucket_info_with_created_time("stable"), bucket_info_with_created_time("new")];

    assert!(
        prepare_scoped_set_scan(
            &old_cache,
            &all_buckets,
            &all_buckets,
            &ScannerBucketScanScope {
                selected_buckets: Some(Arc::new(HashSet::from(["dirty".to_string()]))),
                selected_bucket_prefixes: None,
                baseline_scan_plan_digest: Some(baseline_digest),
            },
            ScannerSetCacheGeneration {
                want_cycle: 8,
                leader_epoch: 11,
                tier_registry_generation: 13,
                source: DataUsageCacheSource::new(1, 2),
                scan_plan_digest: DataUsageScanPlanDigest([4; 32]),
            },
            Some(&test_bucket_incarnations(&["stable", "new"])),
        )
        .is_none()
    );

    let mut missing_entry = complete_set_usage_cache(&[("stable", 10)], baseline_digest);
    missing_entry.info.scan_bucket_incarnations = test_bucket_incarnations(&["stable", "new"]);
    assert!(
        prepare_scoped_set_scan(
            &missing_entry,
            &all_buckets,
            &all_buckets,
            &ScannerBucketScanScope {
                selected_buckets: Some(Arc::new(HashSet::from(["dirty".to_string()]))),
                selected_bucket_prefixes: None,
                baseline_scan_plan_digest: Some(baseline_digest),
            },
            ScannerSetCacheGeneration {
                want_cycle: 8,
                leader_epoch: 11,
                tier_registry_generation: 13,
                source: DataUsageCacheSource::new(1, 2),
                scan_plan_digest: DataUsageScanPlanDigest([4; 32]),
            },
            Some(&missing_entry.info.scan_bucket_incarnations),
        )
        .is_none(),
        "an incarnation without a durable bucket entry must not authorize a cold skip"
    );
}

#[test]
fn scoped_set_scan_requires_an_exact_complete_baseline() {
    let baseline_digest = DataUsageScanPlanDigest([5; 32]);
    let all_buckets = vec![bucket_info_with_created_time("dirty")];
    let scope = ScannerBucketScanScope {
        selected_buckets: Some(Arc::new(HashSet::from(["dirty".to_string()]))),
        selected_bucket_prefixes: None,
        baseline_scan_plan_digest: Some(baseline_digest),
    };
    let generation = ScannerSetCacheGeneration {
        want_cycle: 8,
        leader_epoch: 11,
        tier_registry_generation: 13,
        source: DataUsageCacheSource::new(1, 2),
        scan_plan_digest: DataUsageScanPlanDigest([6; 32]),
    };

    let mut incomplete = complete_set_usage_cache(&[("dirty", 10)], baseline_digest);
    incomplete.info.snapshot_complete = false;
    assert!(prepare_scoped_set_scan(&incomplete, &all_buckets, &all_buckets, &scope, generation, None).is_none());

    let mut not_durable = complete_set_usage_cache(&[("dirty", 10)], baseline_digest);
    not_durable.info.last_update = None;
    assert!(prepare_scoped_set_scan(&not_durable, &all_buckets, &all_buckets, &scope, generation, None).is_none());

    let mut unscoped_usage = complete_set_usage_cache(&[("dirty", 10)], baseline_digest);
    unscoped_usage.cache.get_mut(DATA_USAGE_ROOT).expect("set root").objects = 1;
    assert!(prepare_scoped_set_scan(&unscoped_usage, &all_buckets, &all_buckets, &scope, generation, None).is_none());

    let mut wrong_digest = complete_set_usage_cache(&[("dirty", 10)], baseline_digest);
    wrong_digest.info.scan_plan_digest = Some(DataUsageScanPlanDigest([7; 32]));
    assert!(prepare_scoped_set_scan(&wrong_digest, &all_buckets, &all_buckets, &scope, generation, None).is_none());

    let empty_scope = ScannerBucketScanScope {
        selected_buckets: Some(Arc::new(HashSet::new())),
        selected_bucket_prefixes: None,
        baseline_scan_plan_digest: Some(baseline_digest),
    };
    let complete = complete_set_usage_cache(&[("dirty", 10)], baseline_digest);
    assert!(prepare_scoped_set_scan(&complete, &all_buckets, &all_buckets, &empty_scope, generation, None).is_none());
    assert!(prepare_scoped_set_scan(&complete, &all_buckets, &all_buckets, &scope, generation, None).is_some());

    let unidentified_buckets = vec![bucket_info("dirty")];
    assert!(
        prepare_scoped_set_scan(&complete, &unidentified_buckets, &unidentified_buckets, &scope, generation, None).is_some(),
        "fully selected buckets are rebuilt without reusing an unproven incarnation"
    );

    let mut future_cache = complete_set_usage_cache(&[("dirty", 10)], baseline_digest);
    future_cache.info.next_cycle = generation.want_cycle.saturating_add(1);
    assert!(prepare_scoped_set_scan(&future_cache, &all_buckets, &all_buckets, &scope, generation, None).is_none());
}

#[test]
fn record_set_scan_failure_preserves_first_error() {
    let mut first = None;
    record_set_scan_failure(&mut first, Error::other("first"));
    record_set_scan_failure(&mut first, Error::other("second"));

    let first = first.expect("first error should be recorded");
    assert!(first.to_string().contains("first"));
}

#[tokio::test]
async fn scanner_task_join_error_includes_stage() {
    let handle = tokio::spawn(async {
        tokio::time::sleep(Duration::from_secs(60)).await;
    });
    handle.abort();

    let join_err = handle.await.expect_err("aborted task should return a join error");
    let err = scanner_task_join_error("scanner set", join_err);

    assert!(err.to_string().contains("scanner set task join failed"));
}

#[test]
fn finalize_nsscanner_result_returns_ok_when_any_set_succeeds() {
    let mut results = vec![DataUsageCache::default(), DataUsageCache::default()];
    results[1].info.last_update = Some(SystemTime::now());

    let result = finalize_nsscanner_result(&results, Some(Error::other("set failed")));
    assert!(result.is_ok());
}

#[test]
fn finalize_nsscanner_result_returns_first_error_when_all_sets_fail() {
    let results = vec![DataUsageCache::default(), DataUsageCache::default()];

    let err = finalize_nsscanner_result(&results, Some(Error::other("set failed")))
        .expect_err("all failed sets should bubble first error");
    assert!(err.to_string().contains("set failed"));
}

#[test]
fn scanner_cycle_status_requires_a_clean_complete_snapshot() {
    assert_eq!(
        classify_nsscanner_cycle(
            true,
            false,
            ScannerBucketScanStatus::Complete,
            DirtyUsageSnapshotStatus::Current,
            ScannerCycleActivityStatus::Unchanged,
        ),
        ScannerCycleStatus::Complete
    );
    // Dirty-usage movement during the walk shades buckets; it is certified
    // per bucket and no longer supersedes a walk the guardrail accepted.
    assert_eq!(
        classify_nsscanner_cycle(
            true,
            false,
            ScannerBucketScanStatus::Complete,
            DirtyUsageSnapshotStatus::Changed,
            ScannerCycleActivityStatus::Unchanged,
        ),
        ScannerCycleStatus::Complete
    );
    for dirty_usage_status in [DirtyUsageSnapshotStatus::Current, DirtyUsageSnapshotStatus::Changed] {
        assert_eq!(
            classify_nsscanner_cycle(
                true,
                false,
                ScannerBucketScanStatus::Complete,
                dirty_usage_status,
                ScannerCycleActivityStatus::Changed,
            ),
            ScannerCycleStatus::Superseded,
            "a guardrail veto supersedes regardless of dirty state ({dirty_usage_status:?})"
        );
    }
    assert_eq!(
        classify_nsscanner_cycle(
            true,
            false,
            ScannerBucketScanStatus::Complete,
            DirtyUsageSnapshotStatus::Current,
            ScannerCycleActivityStatus::Unverified,
        ),
        ScannerCycleStatus::Deferred(ScannerCycleDeferReason::ActivityBaselineUnavailable)
    );

    for status in [
        classify_nsscanner_cycle(
            false,
            false,
            ScannerBucketScanStatus::Complete,
            DirtyUsageSnapshotStatus::Current,
            ScannerCycleActivityStatus::Unchanged,
        ),
        classify_nsscanner_cycle(
            true,
            true,
            ScannerBucketScanStatus::Complete,
            DirtyUsageSnapshotStatus::Current,
            ScannerCycleActivityStatus::Unchanged,
        ),
        classify_nsscanner_cycle(
            true,
            false,
            ScannerBucketScanStatus::Failed,
            DirtyUsageSnapshotStatus::Current,
            ScannerCycleActivityStatus::Changed,
        ),
        classify_nsscanner_cycle(
            false,
            false,
            ScannerBucketScanStatus::Partial,
            DirtyUsageSnapshotStatus::Changed,
            ScannerCycleActivityStatus::Changed,
        ),
    ] {
        assert_eq!(status, ScannerCycleStatus::Incomplete);
    }
}

#[test]
fn carried_partial_buckets_complete_the_cycle_as_pending() {
    for dirty_usage_status in [DirtyUsageSnapshotStatus::Current, DirtyUsageSnapshotStatus::Changed] {
        assert_eq!(
            classify_nsscanner_cycle(
                true,
                false,
                ScannerBucketScanStatus::PartialCarried,
                dirty_usage_status,
                ScannerCycleActivityStatus::Unchanged,
            ),
            ScannerCycleStatus::Complete,
            "a partial walk behind a certified value is pending, not incomplete ({dirty_usage_status:?})"
        );
    }
    assert_eq!(
        classify_nsscanner_cycle(
            true,
            false,
            ScannerBucketScanStatus::PartialCarried,
            DirtyUsageSnapshotStatus::Current,
            ScannerCycleActivityStatus::Changed,
        ),
        ScannerCycleStatus::Superseded,
        "the guardrail still vetoes a carried cycle"
    );
    assert_eq!(
        classify_nsscanner_cycle(
            true,
            false,
            ScannerBucketScanStatus::PartialCarried,
            DirtyUsageSnapshotStatus::Current,
            ScannerCycleActivityStatus::Unverified,
        ),
        ScannerCycleStatus::Deferred(ScannerCycleDeferReason::ActivityBaselineUnavailable)
    );
    for (completed_all_sets, cancelled, bucket_status) in [
        (false, false, ScannerBucketScanStatus::PartialCarried),
        (true, true, ScannerBucketScanStatus::PartialCarried),
        (true, false, ScannerBucketScanStatus::Partial),
    ] {
        assert_eq!(
            classify_nsscanner_cycle(
                completed_all_sets,
                cancelled,
                bucket_status,
                DirtyUsageSnapshotStatus::Current,
                ScannerCycleActivityStatus::Unchanged,
            ),
            ScannerCycleStatus::Incomplete,
            "a missing set, owner cancellation, or an uncovered partial walk stays incomplete \
             ({completed_all_sets}, {cancelled}, {bucket_status:?})"
        );
    }
    for bucket_status in [ScannerBucketScanStatus::Partial, ScannerBucketScanStatus::PartialCarried] {
        assert!(
            scanner_partial_progress_is_usable(true, true, bucket_status, false, false),
            "{bucket_status:?} saved checkpoints the retry can resume"
        );
    }
}

#[test]
fn checkpoint_fixture_superseded_is_distinct_from_partial_and_cancel() {
    for (cancelled, bucket, expected) in [
        (false, ScannerBucketScanStatus::Complete, ScannerCycleStatus::Superseded),
        (false, ScannerBucketScanStatus::Partial, ScannerCycleStatus::Incomplete),
        (true, ScannerBucketScanStatus::Partial, ScannerCycleStatus::Incomplete),
    ] {
        assert_eq!(
            classify_nsscanner_cycle(
                true,
                cancelled,
                bucket,
                DirtyUsageSnapshotStatus::Changed,
                ScannerCycleActivityStatus::Changed
            ),
            expected,
        );
    }
    // A bucket dirty change retains pending responsibility without superseding
    // a complete root when the activity guardrail is unchanged. Owner
    // cancellation still rejects that root even after full coverage.
    // Pending propagation and ACK retention are verified by separate tests.
    for (cancelled, expected) in [(false, ScannerCycleStatus::Complete), (true, ScannerCycleStatus::Incomplete)] {
        assert_eq!(
            classify_nsscanner_cycle(
                true,
                cancelled,
                ScannerBucketScanStatus::Complete,
                DirtyUsageSnapshotStatus::Changed,
                ScannerCycleActivityStatus::Unchanged
            ),
            expected,
        );
    }
}

#[test]
fn unverified_activity_defers_partial_and_floor_cycles() {
    let expected = ScannerCycleStatus::Deferred(ScannerCycleDeferReason::ActivityBaselineUnavailable);

    assert_eq!(
        classify_nsscanner_cycle(
            true,
            false,
            ScannerBucketScanStatus::Partial,
            DirtyUsageSnapshotStatus::Current,
            ScannerCycleActivityStatus::Unverified,
        ),
        expected
    );
    assert_eq!(
        classify_nsscanner_cycle(
            false,
            false,
            ScannerBucketScanStatus::Complete,
            DirtyUsageSnapshotStatus::Current,
            ScannerCycleActivityStatus::Unverified,
        ),
        expected
    );
}

#[tokio::test]
async fn structurally_complete_superseded_cycles_publish_without_claiming_convergence() {
    let (updates, mut receiver) = mpsc::channel(3);
    let no_pending = ScannerCyclePendingBuckets::new();
    let pending = ScannerCyclePendingBuckets::from(["hot-b".to_string(), "hot-a".to_string()]);

    assert!(
        publish_usage_snapshot(&updates, ScannerCycleStatus::Complete, &no_pending, DataUsageInfo::default())
            .await
            .expect("complete snapshot publication should succeed")
    );
    assert!(
        publish_usage_snapshot(&updates, ScannerCycleStatus::Complete, &pending, DataUsageInfo::default())
            .await
            .expect("complete snapshot with pending buckets should publish")
    );
    // A vetoed cycle never carries a pending list even when one is supplied.
    assert!(
        publish_usage_snapshot(&updates, ScannerCycleStatus::Superseded, &pending, DataUsageInfo::default())
            .await
            .expect("superseded snapshot publication should succeed")
    );
    assert!(
        !publish_usage_snapshot(&updates, ScannerCycleStatus::Incomplete, &no_pending, DataUsageInfo::default())
            .await
            .expect("incomplete snapshot suppression should succeed")
    );
    assert!(
        !publish_usage_snapshot(
            &updates,
            ScannerCycleStatus::Deferred(ScannerCycleDeferReason::ActivityBaselineUnavailable),
            &no_pending,
            DataUsageInfo::default(),
        )
        .await
        .expect("unverified activity suppression should succeed")
    );

    let converged = receiver.recv().await.expect("complete update should be sent");
    assert_eq!(converged.usage_snapshot_converged, Some(true));
    assert!(!converged.usage_snapshot_observational);
    assert!(converged.usage_snapshot_pending_buckets.is_empty());
    assert_eq!(converged.usage_snapshot_pending_bucket_count, 0);

    let certified = receiver
        .recv()
        .await
        .expect("complete update with pending buckets should be sent");
    assert_eq!(certified.usage_snapshot_converged, Some(false));
    assert!(!certified.usage_snapshot_observational, "pending buckets keep the authoritative route");
    assert_eq!(certified.usage_snapshot_pending_buckets, vec!["hot-a".to_string(), "hot-b".to_string()]);
    assert_eq!(certified.usage_snapshot_pending_bucket_count, 2);

    let superseded = receiver.recv().await.expect("superseded update should be sent");
    assert_eq!(superseded.usage_snapshot_converged, Some(false));
    assert!(superseded.usage_snapshot_observational);
    assert!(superseded.usage_snapshot_pending_buckets.is_empty());
    assert_eq!(superseded.usage_snapshot_pending_bucket_count, 0);
}

#[tokio::test]
async fn post_scan_activity_failure_retains_complete_usage_as_observation() {
    let (updates, mut receiver) = mpsc::channel(1);
    let status = ScannerCycleStatus::Deferred(ScannerCycleDeferReason::ActivityBaselineUnavailable);

    assert!(should_publish_observational_snapshot(status));
    assert!(
        publish_observational_snapshot(
            &updates,
            DataUsageInfo {
                last_update: Some(SystemTime::now()),
                scanner_cycle: Some(7),
                objects_total_count: 3,
                objects_total_size: 12,
                usage_snapshot_complete: true,
                ..Default::default()
            },
        )
        .await
        .expect("post-scan activity failure should retain an observation")
    );

    let observed = receiver.recv().await.expect("observational update should be queued");
    assert!(!observed.usage_snapshot_complete);
    assert!(observed.usage_snapshot_partial);
    assert_eq!(observed.usage_snapshot_converged, Some(false));
    assert_eq!(observed.objects_total_count, 3);
    assert_eq!(observed.objects_total_size, 12);
}

#[test]
fn only_unverified_activity_allows_post_scan_observation() {
    assert!(should_publish_observational_snapshot(ScannerCycleStatus::Deferred(
        ScannerCycleDeferReason::ActivityBaselineUnavailable
    )));
    assert!(!should_publish_observational_snapshot(ScannerCycleStatus::Deferred(
        ScannerCycleDeferReason::DataMovement
    )));
    assert!(!should_publish_observational_snapshot(ScannerCycleStatus::Incomplete));
}

#[test]
fn scanner_cycle_fails_closed_for_namespace_disappearance() {
    for activity_status in [ScannerCycleActivityStatus::Changed, ScannerCycleActivityStatus::Unchanged] {
        assert_eq!(
            classify_nsscanner_cycle(
                false,
                false,
                ScannerBucketScanStatus::NamespaceNotFound,
                DirtyUsageSnapshotStatus::Changed,
                activity_status,
            ),
            ScannerCycleStatus::Incomplete
        );
    }
    assert_eq!(
        classify_nsscanner_cycle(
            false,
            false,
            ScannerBucketScanStatus::NamespaceNotFound,
            DirtyUsageSnapshotStatus::Changed,
            ScannerCycleActivityStatus::Unverified,
        ),
        ScannerCycleStatus::Deferred(ScannerCycleDeferReason::ActivityBaselineUnavailable)
    );
    assert_eq!(
        classify_nsscanner_cycle(
            true,
            false,
            ScannerBucketScanStatus::NamespaceNotFound,
            DirtyUsageSnapshotStatus::Changed,
            ScannerCycleActivityStatus::Changed,
        ),
        ScannerCycleStatus::Incomplete
    );
}

#[test]
fn scanner_cycle_fails_closed_when_dirty_generation_is_unverified() {
    assert_eq!(
        classify_nsscanner_cycle(
            true,
            false,
            ScannerBucketScanStatus::Complete,
            DirtyUsageSnapshotStatus::Unverified,
            ScannerCycleActivityStatus::Unchanged,
        ),
        ScannerCycleStatus::Incomplete
    );
}

#[test]
fn carried_execution_identity_differs_from_a_full_walk_and_is_order_independent() {
    let execution = DataUsageScanPlanDigest([7; 32]);
    assert_eq!(super::cache::scanner_carried_execution_digest(execution, &[]), execution);
    let carried = super::cache::scanner_carried_execution_digest(execution, &["b".to_string(), "a".to_string()]);
    assert_ne!(carried, execution, "a set that stood in for a bucket is not the full walk's execution");
    assert_eq!(
        carried,
        super::cache::scanner_carried_execution_digest(execution, &["a".to_string(), "b".to_string()])
    );
    assert_ne!(carried, super::cache::scanner_carried_execution_digest(execution, &["a".to_string()]));
}

#[test]
fn scanner_bucket_failure_status_preserves_the_strongest_failure() {
    assert_eq!(scanner_bucket_scan_status(false, false, false, false), ScannerBucketScanStatus::Complete);
    assert_eq!(
        scanner_bucket_scan_status(false, false, true, false),
        ScannerBucketScanStatus::NamespaceNotFound
    );
    assert_eq!(scanner_bucket_scan_status(false, true, true, false), ScannerBucketScanStatus::Partial);
    assert_eq!(scanner_bucket_scan_status(true, true, true, false), ScannerBucketScanStatus::Failed);
    // A partial walk covered by its last certified value may complete, but
    // never ahead of an uncovered partial walk, a failure, or a missing
    // namespace.
    assert_eq!(
        scanner_bucket_scan_status(false, false, false, true),
        ScannerBucketScanStatus::PartialCarried
    );
    assert_eq!(scanner_bucket_scan_status(false, true, false, true), ScannerBucketScanStatus::Partial);
    assert_eq!(
        scanner_bucket_scan_status(false, false, true, true),
        ScannerBucketScanStatus::NamespaceNotFound
    );
    assert_eq!(scanner_bucket_scan_status(true, false, false, true), ScannerBucketScanStatus::Failed);
}

#[test]
fn scanner_cycle_surfaces_persisted_pending_heal_work() {
    let clean = DataUsageCache::default();
    assert!(!scanner_results_have_pending_maintenance_work(std::slice::from_ref(&clean)));

    let mut pending = clean;
    pending.info.pending_heals.push(crate::PendingScannerHeal {
        kind: crate::PendingScannerHealKind::Object,
        bucket: "photos".to_string(),
        object: Some("image.jpg".to_string()),
        version_id: None,
        scan_mode: HealScanMode::Normal,
        first_seen: 1,
        last_attempt: 1,
        attempts: 1,
        last_admission_result: "queue_full".to_string(),
        last_admission_reason: "capacity".to_string(),
    });

    assert!(scanner_results_have_pending_maintenance_work(&[pending]));
}

#[tokio::test]
async fn bucket_cache_pending_heal_reaches_cycle_maintenance_state() {
    let pending_maintenance_work = Arc::new(AtomicBool::new(false));
    let mut bucket_cache = DataUsageCache {
        info: DataUsageCacheInfo {
            name: "photos".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    bucket_cache.replace("photos", DATA_USAGE_ROOT, DataUsageEntry::default());
    bucket_cache.info.pending_heals.push(crate::PendingScannerHeal {
        kind: crate::PendingScannerHealKind::Object,
        bucket: "photos".to_string(),
        object: Some("image.jpg".to_string()),
        version_id: None,
        scan_mode: HealScanMode::Normal,
        first_seen: 1,
        last_attempt: 1,
        attempts: 1,
        last_admission_result: "queue_full".to_string(),
        last_admission_reason: "capacity".to_string(),
    });
    let (sender, mut receiver) = mpsc::channel(1);

    send_cache_root_entry_info(&sender, &bucket_cache, &pending_maintenance_work)
        .await
        .expect("bucket result should send");

    let cycle_pending = pending_maintenance_work_for_cycle(&pending_maintenance_work, &[]);
    assert!(cycle_pending);
    assert_eq!(
        crate::scanner::scanner_cycle_outcome_with_pending_maintenance(
            crate::scanner::ScannerCycleOutcome::Completed,
            cycle_pending,
        ),
        crate::scanner::ScannerCycleOutcome::CompletedWithPendingMaintenance
    );
    assert!(receiver.recv().await.is_some());
}

#[test]
#[serial]
fn scanner_concurrency_limit_preserves_available_when_unconfigured() {
    crate::reset_foreground_read_activity_for_test();
    crate::workload_admission::clear_scanner_workload_admission_snapshot_provider_for_test();
    assert_eq!(scanner_concurrency_limit(0, 4), 4);
}

#[test]
#[serial]
fn scanner_concurrency_limit_caps_to_configured_value() {
    crate::reset_foreground_read_activity_for_test();
    crate::workload_admission::clear_scanner_workload_admission_snapshot_provider_for_test();
    assert_eq!(scanner_concurrency_limit(2, 4), 2);
}

#[test]
#[serial]
fn scanner_concurrency_limit_never_exceeds_available_work() {
    crate::reset_foreground_read_activity_for_test();
    crate::workload_admission::clear_scanner_workload_admission_snapshot_provider_for_test();
    assert_eq!(scanner_concurrency_limit(8, 4), 4);
}

#[test]
#[serial]
fn scanner_concurrency_limit_handles_no_available_work() {
    crate::reset_foreground_read_activity_for_test();
    crate::workload_admission::clear_scanner_workload_admission_snapshot_provider_for_test();
    assert_eq!(scanner_concurrency_limit(2, 0), 0);
}

#[test]
#[serial]
fn scanner_concurrency_limit_is_stable_across_foreground_read_transitions() {
    crate::reset_foreground_read_activity_for_test();
    crate::workload_admission::clear_scanner_workload_admission_snapshot_provider_for_test();
    for foreground_activity in [0, 1, 8, 0] {
        crate::set_foreground_read_activity(foreground_activity);
        assert_eq!(scanner_concurrency_limit(0, 4), 4);
        assert_eq!(scanner_concurrency_limit(3, 4), 3);
        assert_eq!(scanner_concurrency_limit(1, 4), 1);
        assert_eq!(scanner_concurrency_limit(8, 0), 0);
        assert_eq!(scanner_budgeted_concurrency_limit(scanner_concurrency_limit(3, 4), true), 1);
        assert_eq!(scanner_budgeted_concurrency_limit(scanner_concurrency_limit(3, 4), false), 3);
    }
    crate::reset_foreground_read_activity_for_test();
}

#[test]
#[serial]
fn scanner_concurrency_limit_is_stable_across_shared_foreground_pressure() {
    crate::reset_foreground_read_activity_for_test();
    crate::workload_admission::clear_scanner_workload_admission_snapshot_provider_for_test();
    for (state, active) in [
        (AdmissionState::Open, Some(0)),
        (AdmissionState::Open, Some(2)),
        (AdmissionState::Saturated, None),
        (AdmissionState::Open, Some(0)),
    ] {
        install_scanner_workload_provider(WorkloadAdmissionRegistrySnapshot::new(vec![
            WorkloadAdmissionSnapshot::new(WorkloadClass::ForegroundWrite, state).with_counts(active, None, Some(16)),
        ]));
        assert_eq!(scanner_concurrency_limit(0, 4), 4);
        assert_eq!(scanner_concurrency_limit(3, 4), 3);
    }
    crate::workload_admission::clear_scanner_workload_admission_snapshot_provider_for_test();
}

#[test]
#[serial]
fn scanner_dispatch_limits_preserve_configured_caps_during_streaming_reads() {
    crate::reset_foreground_read_activity_for_test();
    crate::workload_admission::clear_scanner_workload_admission_snapshot_provider_for_test();
    temp_env::with_vars(
        [
            (ENV_SCANNER_MAX_CONCURRENT_SET_SCANS, Some("3")),
            (ENV_SCANNER_MAX_CONCURRENT_DISK_SCANS, Some("2")),
        ],
        || {
            crate::runtime_config::refresh_scanner_runtime_config_for_tests();
            for streaming in [false, true, false] {
                let _guard = streaming.then(crate::ForegroundReadGuard::new);
                assert_eq!(scanner_max_concurrent_set_scans(4), 3);
                assert_eq!(scanner_max_concurrent_disk_scans(4), 2);
                assert_eq!(scanner_budgeted_concurrency_limit(scanner_max_concurrent_set_scans(4), true), 1);
                assert_eq!(scanner_budgeted_concurrency_limit(scanner_max_concurrent_disk_scans(4), true), 1);
            }
        },
    );
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

#[test]
fn decrement_atomic_usize_saturates_at_zero() {
    let counter = AtomicUsize::new(1);
    assert_eq!(decrement_atomic_usize(&counter), 0);
    assert_eq!(decrement_atomic_usize(&counter), 0);
}

#[test]
fn increment_atomic_usize_saturates_at_max() {
    let counter = AtomicUsize::new(usize::MAX);
    assert_eq!(increment_atomic_usize(&counter), usize::MAX);
    assert_eq!(counter.load(Ordering::Relaxed), usize::MAX);
}

#[test]
#[serial]
fn scanner_max_concurrent_set_scans_uses_env_cap() {
    with_var(ENV_SCANNER_MAX_CONCURRENT_SET_SCANS, Some("2"), || {
        crate::runtime_config::refresh_scanner_runtime_config_for_tests();
        assert_eq!(scanner_max_concurrent_set_scans(4), 2);
    });
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

#[test]
#[serial]
fn scanner_max_concurrent_disk_scans_uses_env_cap() {
    with_var(ENV_SCANNER_MAX_CONCURRENT_DISK_SCANS, Some("1"), || {
        crate::runtime_config::refresh_scanner_runtime_config_for_tests();
        assert_eq!(scanner_max_concurrent_disk_scans(4), 1);
    });
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

#[test]
#[cfg(windows)]
fn is_xl_meta_path_accepts_windows_separator() {
    assert!(is_xl_meta_path("D:\\data\\bucket\\object\\xl.meta"));
}

#[test]
fn is_xl_meta_path_accepts_forward_separator() {
    assert!(is_xl_meta_path("/data/bucket/object/xl.meta"));
}

#[test]
fn tier_stats_template_seeds_tiers_and_standard_classes() {
    let template = tier_stats_template(&["WARM".to_string(), "COLD".to_string()]);

    assert_eq!(template.len(), 5);
    for tier in ["WARM", "COLD", storageclass::STANDARD, storageclass::RRS, UNKNOWN_TIER] {
        assert_eq!(template.get(tier), Some(&TierStats::default()), "missing seed for tier {tier}");
    }
}

#[test]
fn tier_stats_template_stays_empty_without_tiers() {
    let template = tier_stats_template(&[]);

    assert!(template.is_empty());
}

#[tokio::test]
async fn get_size_treats_missing_metadata_as_skip_file() {
    let temp_dir = std::env::temp_dir().join(format!("rustfs-scanner-missing-meta-{}", Uuid::new_v4()));
    let bucket = "bucket";
    let object = "object";
    let object_dir = temp_dir.join(bucket).join(object);
    let metadata_path = object_dir.join(STORAGE_FORMAT_FILE);

    tokio::fs::create_dir_all(&object_dir)
        .await
        .expect("failed to create object directory");
    tokio::fs::write(&metadata_path, [])
        .await
        .expect("failed to create metadata placeholder");

    let endpoint = Endpoint::try_from(temp_dir.to_string_lossy().as_ref()).expect("failed to create endpoint");
    let disk = new_disk(
        &endpoint,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .expect("failed to open local disk");

    let relative_path = metadata_path.to_string_lossy().to_string();
    let (_, scanner_path) = path2_bucket_object_with_base_path(temp_dir.to_string_lossy().as_ref(), relative_path.as_str());
    let file_type = tokio::fs::metadata(&metadata_path)
        .await
        .expect("failed to stat metadata placeholder")
        .file_type();

    tokio::fs::remove_dir_all(&object_dir)
        .await
        .expect("failed to remove object directory");

    let item = ScannerItem {
        path: scanner_path,
        bucket: bucket.to_string(),
        prefix: object.to_string(),
        object_name: STORAGE_FORMAT_FILE.to_string(),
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

    let before = global_metrics().scan_observation().snapshot().metadata_reads;
    let err = disk
        .get_size(item.clone())
        .await
        .expect_err("missing metadata should be skipped instead of reported as a scanner failure");
    assert!(matches!(err, StorageError::FileNotFound));

    let missing = global_metrics().scan_observation().snapshot().metadata_reads;
    assert_eq!(missing.attempts, before.attempts + 1);
    assert_eq!(missing.not_found, before.not_found + 1);
    assert_eq!(missing.bytes, before.bytes);

    #[cfg(unix)]
    {
        tokio::fs::create_dir_all(&object_dir)
            .await
            .expect("recreate object directory");
        std::os::unix::fs::symlink(STORAGE_FORMAT_FILE, &metadata_path).expect("inject a metadata symlink loop");
        let err = disk
            .get_size(item)
            .await
            .expect_err("symlink loop must remain a read failure");
        assert!(is_scanner_metadata_transient_error(&err), "read error: {err:?}");
        let failed = global_metrics().scan_observation().snapshot().metadata_reads;
        assert_eq!(failed.attempts, missing.attempts + 1);
        assert_eq!(failed.errors, missing.errors + 1);
        assert_eq!(failed.succeeded, before.succeeded);
        assert_eq!(failed.bytes, before.bytes);
    }

    let _ = tokio::fs::remove_dir_all(&temp_dir).await;
}

static TEST_METADATA_TIMEOUT_FAULTS: std::sync::LazyLock<StdMutex<HashMap<String, usize>>> =
    std::sync::LazyLock::new(|| StdMutex::new(HashMap::new()));
static TEST_METADATA_READ_ATTEMPTS: std::sync::LazyLock<StdMutex<HashMap<String, usize>>> =
    std::sync::LazyLock::new(|| StdMutex::new(HashMap::new()));
type TestMetadataBackoffHook = Box<dyn FnOnce() -> futures::future::BoxFuture<'static, ()> + Send>;
static TEST_METADATA_BACKOFF_HOOKS: std::sync::LazyLock<StdMutex<HashMap<String, TestMetadataBackoffHook>>> =
    std::sync::LazyLock::new(|| StdMutex::new(HashMap::new()));

pub(super) fn record_test_metadata_read_attempt(bucket: &str) {
    let mut map = TEST_METADATA_READ_ATTEMPTS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *map.entry(bucket.to_string()).or_insert(0) += 1;
}

fn take_test_metadata_read_attempts(bucket: &str) -> usize {
    TEST_METADATA_READ_ATTEMPTS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(bucket)
        .unwrap_or(0)
}

pub(super) async fn on_test_metadata_timeout_backoff(bucket: &str) {
    let hook = TEST_METADATA_BACKOFF_HOOKS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(bucket);
    if let Some(hook) = hook {
        hook().await;
    }
}

pub(super) fn take_test_metadata_timeout_fault(bucket: &str) -> bool {
    let mut map = TEST_METADATA_TIMEOUT_FAULTS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(rem) = map.get_mut(bucket)
        && *rem > 0
    {
        *rem -= 1;
        if *rem == 0 {
            map.remove(bucket);
        }
        return true;
    }
    false
}

async fn setup_metadata_timeout_item(bucket: &str) -> (tempfile::TempDir, Arc<ECStore>, Arc<Disk>, ScannerItem) {
    let (temp_dir, store) = setup_local_scanner_store(1, 1).await;
    let object = "shard-0001/obj.bin";
    let set = store.pools[0].disk_set[0].clone();
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    let mut reader = ScannerPutObjReader::from_vec(b"million-scale".to_vec());
    set.put_object(bucket, object, &mut reader, &ScannerObjectOptions::default())
        .await
        .expect("write object");

    let disk = set.disks.read().await[0].clone().expect("online local disk");
    let disk_root = disk.path();
    let metadata_path = disk_root.join(bucket).join(object).join(STORAGE_FORMAT_FILE);
    let relative_path = metadata_path.to_string_lossy().to_string();
    let (_, scanner_path) = path2_bucket_object_with_base_path(disk_root.to_string_lossy().as_ref(), relative_path.as_str());
    let file_type = tokio::fs::metadata(&metadata_path).await.expect("stat xl.meta").file_type();
    let item = ScannerItem {
        path: scanner_path,
        bucket: bucket.to_string(),
        prefix: object.to_string(),
        object_name: STORAGE_FORMAT_FILE.to_string(),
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
    (temp_dir, store, disk, item)
}

#[tokio::test]
async fn get_size_retries_transient_background_metadata_timeout_on_healthy_drive() {
    let bucket = format!("transient-timeout-{}", Uuid::new_v4().simple());
    let (_temp_dir, _store, disk, item) = setup_metadata_timeout_item(&bucket).await;

    // Two transient DiskError::Timeout stalls must recover cleanly on attempt 3.
    let _ = take_test_metadata_read_attempts(&bucket);
    TEST_METADATA_TIMEOUT_FAULTS.lock().unwrap().insert(bucket.clone(), 2);
    let summary = disk
        .get_size(item.clone())
        .await
        .expect("healthy drive must recover from transient background metadata timeouts");
    assert_eq!(summary.total_size, 13);
    assert_eq!(take_test_metadata_read_attempts(&bucket), 3);

    // Exhausting all 4 attempts still surfaces scanner_metadata_transient_error cleanly.
    TEST_METADATA_TIMEOUT_FAULTS.lock().unwrap().insert(bucket.clone(), 4);
    let err = disk
        .get_size(item)
        .await
        .expect_err("persistent metadata timeout must fail closed after bounded retries");
    assert!(is_scanner_metadata_transient_error(&err), "unexpected error: {err:?}");
    assert_eq!(take_test_metadata_read_attempts(&bucket), 4);
    TEST_METADATA_TIMEOUT_FAULTS.lock().unwrap().remove(&bucket);
}

#[tokio::test]
async fn get_size_metadata_timeout_retry_aborts_on_backoff_cancellation_without_retrying() {
    let bucket = format!("transient-timeout-cancel-{}", Uuid::new_v4().simple());
    let (_temp_dir, _store, disk, item) = setup_metadata_timeout_item(&bucket).await;
    let cancel = CancellationToken::new();
    let entered_backoff = Arc::new(tokio::sync::Notify::new());
    let entered_for_hook = entered_backoff.clone();

    let _ = take_test_metadata_read_attempts(&bucket);
    TEST_METADATA_TIMEOUT_FAULTS.lock().unwrap().insert(bucket.clone(), 2);
    TEST_METADATA_BACKOFF_HOOKS.lock().unwrap().insert(
        bucket.clone(),
        Box::new(move || {
            Box::pin(async move {
                entered_for_hook.notify_one();
            })
        }),
    );

    // Pause Tokio time after setup disk I/O so 5 ms vs 25 ms backoff cannot
    // race under scheduler contention.
    tokio::time::pause();
    let cancel_task = {
        let cancel = cancel.clone();
        tokio::spawn(async move {
            entered_backoff.notified().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
            cancel.cancel();
        })
    };

    let err = crate::workload_admission::scope_scanner_node_operation_cancellation_for_test(cancel, disk.get_size(item))
        .await
        .expect_err("cancellation during metadata retry backoff must abort without retrying");
    cancel_task.await.expect("cancel task");
    assert!(
        matches!(&err, StorageError::Io(io_err) if io_err.kind() == std::io::ErrorKind::Interrupted),
        "expected Interrupted cancellation error, got: {err:?}"
    );
    assert_eq!(
        take_test_metadata_read_attempts(&bucket),
        1,
        "cancellation during backoff must not launch a second metadata read"
    );
    TEST_METADATA_TIMEOUT_FAULTS.lock().unwrap().remove(&bucket);
}

#[tokio::test]
async fn get_size_metadata_timeout_retry_aborts_when_drive_becomes_ineligible_between_attempts() {
    let bucket = format!("transient-timeout-retire-{}", Uuid::new_v4().simple());
    let (_temp_dir, _store, disk, item) = setup_metadata_timeout_item(&bucket).await;
    let disk_to_retire = disk.clone();

    let _ = take_test_metadata_read_attempts(&bucket);
    TEST_METADATA_TIMEOUT_FAULTS.lock().unwrap().insert(bucket.clone(), 2);
    TEST_METADATA_BACKOFF_HOOKS.lock().unwrap().insert(
        bucket.clone(),
        Box::new(move || {
            Box::pin(async move {
                crate::storage_api::owner::EcstoreDiskAPI::close(disk_to_retire.as_ref())
                    .await
                    .expect("retire local drive handle during retry backoff");
            })
        }),
    );

    let err = disk
        .get_size(item)
        .await
        .expect_err("retired/ineligible drive must abort metadata retry without a second read");
    assert!(
        is_scanner_source_unavailable(&err),
        "expected scanner source unavailable error after drive retirement, got: {err:?}"
    );
    assert_eq!(
        take_test_metadata_read_attempts(&bucket),
        1,
        "loss of drive eligibility between attempts must not launch another metadata read"
    );
    TEST_METADATA_TIMEOUT_FAULTS.lock().unwrap().remove(&bucket);
}

#[tokio::test]
async fn get_size_marks_corrupt_metadata_for_heal() {
    let temp_dir = std::env::temp_dir().join(format!("rustfs-scanner-corrupt-meta-{}", Uuid::new_v4()));
    let bucket = "bucket";
    let object = "object";
    let object_dir = temp_dir.join(bucket).join(object);
    let metadata_path = object_dir.join(STORAGE_FORMAT_FILE);

    tokio::fs::create_dir_all(&object_dir)
        .await
        .expect("failed to create object directory");
    tokio::fs::write(&metadata_path, b"")
        .await
        .expect("empty metadata fixture should be created");
    let endpoint = Endpoint::try_from(temp_dir.to_string_lossy().as_ref()).expect("failed to create endpoint");
    let disk = new_disk(
        &endpoint,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .expect("failed to open local disk");

    let relative_path = metadata_path.to_string_lossy().to_string();
    let (_, scanner_path) = path2_bucket_object_with_base_path(temp_dir.to_string_lossy().as_ref(), relative_path.as_str());
    let file_type = tokio::fs::metadata(&metadata_path)
        .await
        .expect("failed to stat metadata")
        .file_type();

    let item = ScannerItem {
        path: scanner_path,
        bucket: bucket.to_string(),
        prefix: object.to_string(),
        object_name: STORAGE_FORMAT_FILE.to_string(),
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

    let before = global_metrics().scan_observation().snapshot().metadata_reads;
    for contents in [b"".as_slice(), b"not-valid-filemeta".as_slice()] {
        tokio::fs::write(&metadata_path, contents)
            .await
            .expect("corrupt metadata fixture should be written");
        let err = disk
            .get_size(item.clone())
            .await
            .expect_err("corrupt metadata should be surfaced as scanner-heal work");
        assert!(matches!(err, StorageError::FileCorrupt));
    }

    let reads = global_metrics().scan_observation().snapshot().metadata_reads;
    assert_eq!(reads.attempts, before.attempts + 2);
    assert_eq!(
        reads.succeeded,
        before.succeeded + 2,
        "storage reads succeed before decoding rejects corruption"
    );
    assert_eq!(reads.errors, before.errors);
    assert_eq!(reads.bytes, before.bytes + 18);

    let mut unsupported = FileMeta::default().marshal_msg().expect("encode supported metadata");
    unsupported[4..6].copy_from_slice(&u16::MAX.to_le_bytes());
    tokio::fs::write(&metadata_path, &unsupported)
        .await
        .expect("write unknown format");
    let err = disk.get_size(item).await.expect_err("unknown format must remain unresolved");
    assert!(
        matches!(err, StorageError::Io(_)),
        "unsupported metadata must not trigger corruption repair: {err}"
    );

    let _ = tokio::fs::remove_dir_all(&temp_dir).await;
}

#[tokio::test]
async fn get_size_counts_delete_markers_separately_from_versions() {
    let temp_dir = std::env::temp_dir().join(format!("rustfs-scanner-versioned-usage-{}", Uuid::new_v4()));
    let bucket = "bucket";
    let object = "object";
    let object_dir = temp_dir.join(bucket).join(object);
    let metadata_path = object_dir.join(STORAGE_FORMAT_FILE);

    tokio::fs::create_dir_all(&object_dir)
        .await
        .expect("failed to create object directory");

    let mut meta = FileMeta::new();
    for (size, timestamp) in [(10, 10), (20, 20)] {
        let mut fi = FileInfo::new(object, 1, 1);
        fi.version_id = Some(Uuid::new_v4());
        fi.mod_time = Some(OffsetDateTime::from_unix_timestamp(timestamp).expect("timestamp should be valid"));
        fi.size = size;
        meta.add_version(fi).expect("object version should be added");
    }

    // A real delete marker carries no erasure geometry (delete paths build it as
    // `FileInfo { deleted: true, .. }`). Construct it that way so it classifies as a
    // storage delete marker rather than a purge-pending payload object.
    let delete_marker = FileInfo {
        name: object.to_string(),
        version_id: Some(Uuid::new_v4()),
        mod_time: Some(OffsetDateTime::from_unix_timestamp(30).expect("timestamp should be valid")),
        deleted: true,
        ..Default::default()
    };
    meta.add_version(delete_marker).expect("delete marker should be added");

    tokio::fs::write(&metadata_path, meta.marshal_msg().expect("metadata should marshal"))
        .await
        .expect("failed to write metadata");

    let endpoint = Endpoint::try_from(temp_dir.to_string_lossy().as_ref()).expect("failed to create endpoint");
    let disk = new_disk(
        &endpoint,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .expect("failed to open local disk");

    let relative_path = metadata_path.to_string_lossy().to_string();
    let (_, scanner_path) = path2_bucket_object_with_base_path(temp_dir.to_string_lossy().as_ref(), relative_path.as_str());
    let file_type = tokio::fs::metadata(&metadata_path)
        .await
        .expect("failed to stat metadata")
        .file_type();
    let item = ScannerItem {
        path: scanner_path,
        bucket: bucket.to_string(),
        prefix: object.to_string(),
        object_name: STORAGE_FORMAT_FILE.to_string(),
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

    let before = global_metrics().scan_observation().snapshot().metadata_reads;
    let expected_bytes = tokio::fs::metadata(&metadata_path).await.expect("stat stored metadata").len();
    let summary = disk.get_size(item).await.expect("scanner should read versioned metadata");

    assert_eq!(summary.versions, 2);
    assert_eq!(summary.delete_markers, 1);
    assert_eq!(summary.total_size, 30);
    let reads = global_metrics().scan_observation().snapshot().metadata_reads;
    assert_eq!(reads.attempts, before.attempts + 1);
    assert_eq!(reads.succeeded, before.succeeded + 1);
    assert_eq!(reads.bytes, before.bytes + expected_bytes);

    let _ = tokio::fs::remove_dir_all(&temp_dir).await;
}

#[test]
fn cache_root_entry_info_flattens_bucket_children() {
    let mut cache = DataUsageCache {
        info: DataUsageCacheInfo {
            name: "bucket".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    cache.replace(
        "bucket",
        DATA_USAGE_ROOT,
        DataUsageEntry {
            size: 10,
            objects: 1,
            ..Default::default()
        },
    );
    cache.replace(
        "bucket/prefix",
        "bucket",
        DataUsageEntry {
            size: 20,
            objects: 2,
            ..Default::default()
        },
    );

    let info = cache_root_entry_info(&cache).expect("valid cache should flatten");

    assert_eq!(info.name, "bucket");
    assert_eq!(info.parent, DATA_USAGE_ROOT);
    assert_eq!(info.entry.size, 30);
    assert_eq!(info.entry.objects, 3);
    assert!(info.entry.children.is_empty());
}

#[test]
fn cache_root_entry_info_rejects_missing_or_dangling_roots() {
    let missing_root = DataUsageCache {
        info: DataUsageCacheInfo {
            name: "bucket".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(cache_root_entry_info(&missing_root).is_err());

    let mut dangling = missing_root;
    let mut root = DataUsageEntry::default();
    root.add_child(&crate::hash_path("bucket/missing"));
    dangling.replace("bucket", DATA_USAGE_ROOT, root);
    assert!(cache_root_entry_info(&dangling).is_err());

    let mut detached = DataUsageCache {
        info: DataUsageCacheInfo {
            name: DATA_USAGE_ROOT.to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    detached.replace("bucket", DATA_USAGE_ROOT, DataUsageEntry::default());
    detached.replace(
        "bucket/detached",
        "",
        DataUsageEntry {
            objects: 1,
            ..Default::default()
        },
    );
    assert!(cache_root_entry_info(&detached).is_err());

    let mut detached_bucket = DataUsageCache {
        info: DataUsageCacheInfo {
            name: "bucket".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    detached_bucket.replace(
        "bucket",
        DATA_USAGE_ROOT,
        DataUsageEntry {
            objects: 1,
            ..Default::default()
        },
    );
    detached_bucket.replace(
        "bucket/detached",
        "",
        DataUsageEntry {
            objects: 1,
            ..Default::default()
        },
    );
    assert!(cache_root_entry_info(&detached_bucket).is_err());

    let mut compacted_with_child = DataUsageCache {
        info: DataUsageCacheInfo {
            name: "bucket".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    compacted_with_child.replace(
        "bucket",
        DATA_USAGE_ROOT,
        DataUsageEntry {
            compacted: true,
            ..Default::default()
        },
    );
    compacted_with_child.replace("bucket/prefix", "bucket", DataUsageEntry::default());
    assert!(cache_root_entry_info(&compacted_with_child).is_err());
}

#[tokio::test]
async fn completed_bucket_results_count_distinct_current_roots_even_after_cancellation() {
    const BUCKETS: usize = 53;
    for (cancel_after, fill_missing) in [None, Some(0), Some(26)]
        .into_iter()
        .flat_map(|cancel_after| [false, true].map(|fill_missing| (cancel_after, fill_missing)))
    {
        let ctx = CancellationToken::new();
        if cancel_after == Some(0) {
            ctx.cancel();
        }
        let mut cache = DataUsageCache {
            info: DataUsageCacheInfo {
                name: DATA_USAGE_ROOT.to_string(),
                tier_registry_generation: Some(7),
                ..Default::default()
            },
            ..Default::default()
        };
        cache.replace(
            "missing",
            DATA_USAGE_ROOT,
            DataUsageEntry {
                size: 3,
                ..Default::default()
            },
        );
        let (tx, rx) = mpsc::channel(1);
        let collector =
            AbortOnDropHandle::new(tokio::spawn(super::io_cache::collect_completed_bucket_results(ctx.clone(), cache, rx)));
        let mut entries = (0..BUCKETS - 1)
            .map(|index| (format!("bucket-{index:02}"), 7, 1))
            .collect::<Vec<_>>();
        entries.extend([("bucket-00".to_string(), 7, 2), ("missing".to_string(), 8, 11)]);
        if fill_missing {
            entries.push(("missing".to_string(), 7, 5));
        }
        for (index, (bucket, generation, size)) in entries.into_iter().enumerate() {
            if cancel_after == Some(index) {
                ctx.cancel();
            }
            tokio::time::timeout(
                Duration::from_secs(5),
                tx.send(DataUsageEntryInfo {
                    name: bucket,
                    parent: DATA_USAGE_ROOT.to_string(),
                    entry: DataUsageEntry {
                        size,
                        ..Default::default()
                    },
                    bucket_incarnation: None,
                    tier_registry_generation: Some(generation),
                    value_origin: None,
                }),
            )
            .await
            .expect("collector must continue receiving after cancellation")
            .expect("fixture result channel");
        }
        drop(tx);
        let (cache, complete) = tokio::time::timeout(Duration::from_secs(5), collector)
            .await
            .expect("collector must drain the closed channel after cancellation")
            .expect("collector should join");
        let mut expected = (0..BUCKETS - 1)
            .map(|index| format!("bucket-{index:02}"))
            .collect::<HashSet<_>>();
        if fill_missing {
            expected.insert("missing".to_string());
        }
        assert_eq!(complete, expected, "duplicate and wrong-tier roots cannot fill the missing bucket");
        assert_eq!(complete.len(), if fill_missing { 53 } else { 52 });
        assert_eq!(should_publish_completed_snapshot(complete.len(), BUCKETS, false), fill_missing);
        assert!(
            !should_publish_completed_snapshot(complete.len(), BUCKETS, true),
            "drained coverage must not override cancellation"
        );
        assert_eq!(cache.find("bucket-00").expect("applied duplicate root").size, 2);
        assert_eq!(
            cache.find("missing").expect("retained or completed root").size,
            if fill_missing { 5 } else { 3 }
        );
    }
}

#[test]
fn apply_bucket_result_to_cache_updates_bucket_entry() {
    let mut cache = DataUsageCache {
        info: DataUsageCacheInfo {
            name: DATA_USAGE_ROOT.to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    cache.replace(
        "bucket",
        DATA_USAGE_ROOT,
        DataUsageEntry {
            size: 5,
            objects: 1,
            ..Default::default()
        },
    );

    let update_time = SystemTime::now();
    let bucket = "bucket".to_string();
    let bucket_name_ptr = bucket.as_ptr();
    let applied_bucket = apply_bucket_result_to_cache(
        &mut cache,
        DataUsageEntryInfo {
            name: bucket,
            parent: DATA_USAGE_ROOT.to_string(),
            entry: DataUsageEntry {
                size: 10,
                objects: 2,
                ..Default::default()
            },
            bucket_incarnation: Some(Uuid::from_u128(7)),
            tier_registry_generation: None,
            value_origin: None,
        },
        update_time,
    )
    .expect("accepted result returns its bucket name");
    assert_eq!(applied_bucket, "bucket");
    assert_eq!(applied_bucket.as_ptr(), bucket_name_ptr, "reuse the result's name allocation");

    assert_eq!(cache.info.last_update, Some(update_time));
    let entry = cache.find("bucket").expect("bucket entry should remain present");
    assert_eq!(entry.size, 10);
    assert_eq!(entry.objects, 2);
    assert_eq!(cache.info.scan_bucket_incarnations.get("bucket"), Some(&Uuid::from_u128(7)));
}

#[test]
fn apply_bucket_result_to_cache_rejects_a_different_tier_generation() {
    let mut cache = DataUsageCache {
        info: DataUsageCacheInfo {
            name: DATA_USAGE_ROOT.to_string(),
            tier_registry_generation: Some(7),
            ..Default::default()
        },
        ..Default::default()
    };
    cache.replace(
        "bucket",
        DATA_USAGE_ROOT,
        DataUsageEntry {
            size: 3,
            ..Default::default()
        },
    );

    let applied = apply_bucket_result_to_cache(
        &mut cache,
        DataUsageEntryInfo {
            name: "bucket".to_string(),
            parent: DATA_USAGE_ROOT.to_string(),
            entry: DataUsageEntry {
                size: 11,
                ..Default::default()
            },
            bucket_incarnation: Some(Uuid::from_u128(7)),
            tier_registry_generation: Some(8),
            value_origin: None,
        },
        SystemTime::now(),
    );

    assert!(applied.is_none());
    assert_eq!(cache.find("bucket").map(|entry| entry.size), Some(3));
    assert!(cache.info.last_update.is_none());
}

#[tokio::test]
#[serial]
async fn replication_maintenance_refreshes_compacted_stats_across_cycles_and_retries() {
    use crate::storage_api::owner::ObjectOperations as _;
    for same_cycle in [false, true] {
        let (_temp_dir, store) = setup_local_scanner_store(1, 1).await;
        // Bucket metadata lookups must follow the fresh store on the retry too.
        select_test_rpc_store(&store);
        clear_dirty_usage_buckets_for_tests();
        let bucket = "status-bucket";
        let object = "cold/object";
        let set = store.pools[0].disk_set[0].clone();
        store
            .make_bucket(
                bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create status bucket");
        let mut reader = ScannerPutObjReader::from_vec(b"initial".to_vec());
        set.put_object(
            bucket,
            object,
            &mut reader,
            &ScannerObjectOptions {
                versioned: true,
                ..Default::default()
            },
        )
        .await
        .expect("persist initial object");
        wait_for_namespace_commit_tails(store.as_ref()).await;

        // The first scan must cache the same active rule the retry reads from bucket metadata.
        // A registered target without credentials keeps the accounting local.
        crate::storage_api::scanner_io::update_bucket_metadata(
            bucket,
            crate::storage_api::scanner_io::BUCKET_REPLICATION_CONFIG,
            br#"<ReplicationConfiguration><Role></Role><Rule><ID>status</ID><Priority>1</Priority><Status>Enabled</Status><Prefix></Prefix><Destination><Bucket>arn:test</Bucket></Destination></Rule></ReplicationConfiguration>"#.to_vec(),
        )
        .await
        .expect("persist the replication accounting rule");
        let targets = BucketTargetSys::get();
        let remotes = crate::storage_api::EcstoreBucketTargets {
            targets: vec![serde_json::from_value(serde_json::json!({ "arn": "arn:test" })).expect("local accounting target")],
        };
        targets.update_all_targets(bucket, Some(&remotes)).await;

        let ctx = CancellationToken::new();
        let (updates, mut receiver) = mpsc::channel(1);
        let initial = nsscanner_with_storage_status_scoped(
            store.as_ref(),
            ScannerCycleRequest {
                owner_ctx: ctx.clone(),
                budget: ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default()),
                ctx,
                updates,
                want_cycle: 1,
                leader_epoch: 11,
                scan_mode: HealScanMode::Normal,
                scan_scope: ScannerBucketScanScope::default(),
                persisted_usage_baseline: None,
                completed_bucket_baseline: Ok(None),
                observed_usage_candidate: None,
                requires_full_scan: true,
                service_cohort: None,
                resolved_scope_observer: None,
                post_walk_hook: None,
                post_walk_gate: None,
                peer_observations: None,
            },
        )
        .await
        .expect("initial full usage scan");
        assert_eq!(initial.status, ScannerCycleStatus::Complete);
        let baseline = receiver.recv().await.expect("initial usage publication");
        assert!(baseline.buckets_usage[bucket].replication_info.is_empty());

        let cache_name = path_join_buf(&[bucket, DATA_USAGE_CACHE_NAME]);
        let mut cache = DataUsageCache::default();
        cache
            .load(set.clone(), &cache_name)
            .await
            .expect("load complete bucket cache");
        assert!(cache.info.snapshot_complete);
        // A complete compacted prefix is eligible for normal usage sampling.
        let mut compacted = cache.checked_flatten(bucket).expect("complete cached usage");
        compacted.children.clear();
        compacted.compacted = true;
        cache.cache.clear();
        cache.replace(bucket, "", DataUsageEntry::default());
        cache.replace("status-bucket/cold", bucket, compacted);
        cache
            .save(set.clone(), &cache_name)
            .await
            .expect("persist compacted prefix fixture");
        let cycle = (2..18)
            .find(|cycle| {
                !rustfs_data_usage::hash_path("status-bucket/cold")
                    .mod_(*cycle, crate::scanner_folder::data_usage_update_dir_cycles())
            })
            .expect("choose a cycle outside the compacted prefix sampling window");

        let mut metadata = HashMap::new();
        rustfs_utils::http::metadata_compat::insert_str(
            &mut metadata,
            rustfs_utils::http::metadata_compat::SUFFIX_REPLICATION_STATUS,
            "arn:test=COMPLETED;".to_string(),
        );
        let updated = set
            .put_object_metadata(
                bucket,
                object,
                &ScannerObjectOptions {
                    eval_metadata: Some(metadata),
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("persist replication-only metadata update");
        assert_eq!(updated.replication_status.as_str(), "COMPLETED");
        assert!(updated.version_id.is_some_and(|version| !version.is_nil()));
        let persisted = set
            .get_object_info(
                bucket,
                object,
                &ScannerObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("read back status writeback");
        assert_eq!(persisted.replication_status.as_str(), "COMPLETED");
        let namespace_generation = dirty_usage_generation();
        record_status_class_mutation(
            bucket,
            object,
            crate::segment_invalidation::SegmentInvalidationProducerIdentity::Replication,
        );
        assert_eq!(dirty_usage_generation(), namespace_generation);

        let ctx = CancellationToken::new();
        let (updates, mut receiver) = mpsc::channel(1);
        let result = nsscanner_with_storage_status_scoped(
            store.as_ref(),
            ScannerCycleRequest {
                owner_ctx: ctx.clone(),
                budget: ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default()),
                ctx,
                updates,
                want_cycle: if same_cycle { 1 } else { u64::from(cycle) },
                leader_epoch: 11,
                scan_mode: HealScanMode::Normal,
                scan_scope: ScannerBucketScanScope::default(),
                persisted_usage_baseline: None,
                completed_bucket_baseline: Ok(None),
                observed_usage_candidate: None,
                requires_full_scan: true,
                service_cohort: None,
                resolved_scope_observer: None,
                post_walk_hook: None,
                post_walk_gate: None,
                peer_observations: None,
            },
        )
        .await
        .expect("normal scan must refresh the status bucket");
        targets.update_all_targets(bucket, None).await;
        assert_eq!(result.status, ScannerCycleStatus::Complete);
        let refreshed = receiver.recv().await.expect("refreshed usage publication");
        assert_eq!(refreshed.buckets_usage[bucket].objects_count, 1);
        assert_eq!(refreshed.buckets_usage[bucket].size, 7);
        assert_eq!(
            refreshed.buckets_usage[bucket]
                .replication_info
                .get("arn:test")
                .map_or(0, |target| target.replicated_size),
            7,
            "a replication maintenance walk must refresh compacted statistics before publishing"
        );
        clear_dirty_usage_buckets_for_tests();
    }
}

pub(super) struct CoordinatorBucketScanProbe {
    active: AtomicUsize,
    peak: AtomicUsize,
    hold: Duration,
}

static COORDINATOR_BUCKET_SCAN_PROBE: std::sync::Mutex<Option<Arc<CoordinatorBucketScanProbe>>> = std::sync::Mutex::new(None);

/// Called by the coordinator walker loop once a bucket scan is admitted on
/// its disk. The hook is absent from non-test builds and a no-op until a test
/// installs a probe; the probe then holds the walker so overlapping
/// admissions become observable as a peak.
pub(super) async fn observe_coordinator_bucket_scan_admitted(worker_index: usize, bucket: &str) {
    collector_lifecycle::observe_bucket_admission(worker_index, bucket).await;
    let probe = COORDINATOR_BUCKET_SCAN_PROBE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let Some(probe) = probe else { return };
    let active = probe.active.fetch_add(1, Ordering::SeqCst) + 1;
    probe.peak.fetch_max(active, Ordering::SeqCst);
    tokio::time::sleep(probe.hold).await;
    probe.active.fetch_sub(1, Ordering::SeqCst);
}

static FAILING_COORDINATOR_BUCKETS: std::sync::LazyLock<StdMutex<HashSet<String>>> =
    std::sync::LazyLock::new(|| StdMutex::new(HashSet::new()));

pub(super) fn coordinator_bucket_scan_fails(bucket: &str) -> bool {
    FAILING_COORDINATOR_BUCKETS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains(bucket)
}

pub(crate) struct FailingCoordinatorBucket(String);

impl Drop for FailingCoordinatorBucket {
    fn drop(&mut self) {
        FAILING_COORDINATOR_BUCKETS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.0);
    }
}

pub(crate) fn fail_coordinator_bucket_scan(bucket: &str) -> FailingCoordinatorBucket {
    FAILING_COORDINATOR_BUCKETS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(bucket.to_string());
    FailingCoordinatorBucket(bucket.to_string())
}

pub(super) async fn observe_coordinator_bucket_worker_started(worker_index: usize) {
    collector_lifecycle::observe_worker_start(worker_index).await;
}

fn install_coordinator_bucket_scan_probe(hold: Duration) -> Arc<CoordinatorBucketScanProbe> {
    let probe = Arc::new(CoordinatorBucketScanProbe {
        active: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        hold,
    });
    *COORDINATOR_BUCKET_SCAN_PROBE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(probe.clone());
    probe
}

fn clear_coordinator_bucket_scan_probe() {
    *COORDINATOR_BUCKET_SCAN_PROBE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
}

#[test]
fn namespace_scanner_walkers_multiply_local_disks_and_share_their_admission() {
    let server_epoch = Uuid::from_u128(7);
    let capabilities = crate::storage_api::scanner_io::NsScannerCapabilities {
        server_epoch,
        supports_durable_progress: false,
        supports_complete_observation: false,
        supports_usage_watch: false,
        supports_tier_registry_preflight: false,
    };
    let workers = vec![
        ("local-a", NamespaceScannerWorkerMode::Coordinator),
        ("local-b", NamespaceScannerWorkerMode::Coordinator),
        ("legacy-peer", NamespaceScannerWorkerMode::Coordinator),
        ("v4-peer", NamespaceScannerWorkerMode::RemoteV4(capabilities)),
    ];
    let is_local = |disk: &&str| disk.starts_with("local");

    let walkers = namespace_scanner_walkers(workers.clone(), 3, is_local);
    assert_eq!(walkers.len(), 2 * 3 + 2, "two local disks fan out, both remote disks keep one walker");
    let local_a: Vec<_> = walkers.iter().filter(|walker| walker.disk == "local-a").collect();
    assert_eq!(local_a.len(), 3);
    let share = local_a[0]
        .local_admission
        .as_ref()
        .expect("local walkers carry an admission share");
    assert!(
        local_a
            .iter()
            .all(|walker| walker.local_admission.as_ref().is_some_and(|other| Arc::ptr_eq(other, share))),
        "walkers of one disk share one admission"
    );
    let local_b = walkers
        .iter()
        .find(|walker| walker.disk == "local-b")
        .expect("local-b walker");
    assert!(
        !Arc::ptr_eq(local_b.local_admission.as_ref().expect("local-b share"), share),
        "each disk owns its own admission share"
    );
    assert!(
        walkers
            .iter()
            .filter(|walker| !is_local(&walker.disk))
            .all(|walker| walker.local_admission.is_none()),
        "remote disks admit through the peer, not a local share"
    );
    assert_eq!(
        walkers
            .iter()
            .filter(|walker| walker.mode == NamespaceScannerWorkerMode::RemoteV4(capabilities))
            .count(),
        1
    );
    // The walker count, not the disk count, is the available work the
    // configured cap applies to; the disk count stays the floor.
    assert_eq!(scanner_concurrency_limit(0, walkers.len()), 8);
    assert_eq!(scanner_concurrency_limit(4, walkers.len()), 4);
    for factor in [0, 1] {
        let walkers = namespace_scanner_walkers(workers.clone(), factor, is_local);
        assert_eq!(walkers.len(), workers.len(), "factor {factor} keeps one walker per disk");
        assert_eq!(scanner_concurrency_limit(0, walkers.len()), workers.len());
    }
}

async fn run_full_cycle(store: &Arc<ECStore>, cycle: u64) -> ScannerCycleStatus {
    run_full_cycle_with_usage(store, cycle).await.0.status
}

pub(crate) async fn run_full_cycle_with_usage(store: &Arc<ECStore>, cycle: u64) -> (ScannerCycleResult, Option<DataUsageInfo>) {
    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&ctx, ScannerCycleBudgetConfig::default());
    let (updates, mut receiver) = mpsc::channel(8);
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        nsscanner_with_storage_status_scoped(
            store.as_ref(),
            ScannerCycleRequest {
                owner_ctx: ctx.clone(),
                ctx,
                budget,
                updates,
                want_cycle: cycle,
                leader_epoch: 11,
                scan_mode: HealScanMode::Normal,
                scan_scope: ScannerBucketScanScope::default(),
                persisted_usage_baseline: None,
                completed_bucket_baseline: Ok(None),
                observed_usage_candidate: None,
                requires_full_scan: true,
                resolved_scope_observer: None,
                service_cohort: None,
                post_walk_hook: None,
                post_walk_gate: None,
                peer_observations: None,
            },
        ),
    )
    .await
    .expect("cycle should finish within the test deadline")
    .expect("cycle should succeed");
    let mut snapshot = None;
    while let Ok(update) = receiver.try_recv() {
        snapshot = Some(update);
    }
    (result, snapshot)
}

#[tokio::test]
#[serial]
async fn walkers_per_disk_lets_one_disk_walk_two_buckets_concurrently() {
    let (_temp_dir, store) = setup_local_scanner_store(1, 1).await;
    clear_dirty_usage_buckets_for_tests();
    for bucket in ["walk-a", "walk-b"] {
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut reader = ScannerPutObjReader::from_vec(b"object".to_vec());
        store
            .put_object(bucket, "object", &mut reader, &ScannerObjectOptions::default())
            .await
            .expect("object should persist");
    }
    wait_for_namespace_commit_tails(store.as_ref()).await;

    // The probe holds every admitted bucket scan long enough that two walkers
    // on the one disk must overlap; a single walker cannot overlap with itself.
    let hold = Duration::from_millis(750);
    for (cycle, factor, expected_peak) in [(1, "1", 1), (2, "2", 2)] {
        let probe = install_coordinator_bucket_scan_probe(hold);
        let status = temp_env::async_with_vars([(ENV_SCANNER_WALKERS_PER_DISK, Some(factor))], async {
            crate::runtime_config::refresh_scanner_runtime_config_for_tests();
            run_full_cycle(&store, cycle).await
        })
        .await;
        crate::runtime_config::refresh_scanner_runtime_config_for_tests();
        clear_coordinator_bucket_scan_probe();
        assert_eq!(status, ScannerCycleStatus::Complete, "walkers_per_disk={factor}");
        assert_eq!(
            probe.peak.load(Ordering::SeqCst),
            expected_peak,
            "walkers_per_disk={factor}: concurrent bucket scans admitted on the single disk"
        );
        assert_eq!(probe.active.load(Ordering::SeqCst), 0, "every admitted scan left the probe");
    }
}
