// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::*;
use crate::storage_api::owner::ObjectOperations as _;
use rustfs_data_usage::{BucketUsageCertification, BucketUsageInfo, CertifiedBucketsScope, CertifiedBucketsSource};

async fn fixture() -> (tempfile::TempDir, Arc<ECStore>, DataUsageInfo, DataUsageInfo) {
    let (directory, store) = setup_scanner_cycle_store_with_usage_baseline(false).await;
    // Bucket creation advances the persisted namespace fence. Create the full
    // fixture inventory before seeding the primary and its sidecar candidate.
    for name in ["large", "small", "scanning"] {
        store
            .make_bucket(name, &Default::default())
            .await
            .expect("create snapshot fixture bucket");
    }
    let large_id = store
        .bucket_incarnation_id_from_disk("large")
        .await
        .expect("large incarnation");
    let small_id = store
        .bucket_incarnation_id_from_disk("small")
        .await
        .expect("small incarnation");
    let measured_at = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(10);
    let mut large = BucketUsageInfo {
        objects_count: 10,
        size: 100,
        bucket_incarnation: Some(large_id.to_string()),
        ..Default::default()
    };
    large.certify(BucketUsageCertification {
        epoch: 9,
        cycle: 1,
        certified_at: measured_at,
    });
    let mut primary = DataUsageInfo {
        last_update: Some(measured_at),
        scanner_epoch: Some(9),
        scanner_cycle: Some(1),
        usage_snapshot_complete: true,
        usage_snapshot_initial_view_version: Some(1),
        buckets_count: 1,
        buckets_usage: HashMap::from([("large".into(), large)]),
        ..Default::default()
    };
    assert!(primary.checked_calculate_totals());
    save_config(
        store.clone(),
        DATA_USAGE_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&primary).expect("primary encoding"),
    )
    .await
    .expect("persist fixture primary");
    let set = store.all_set_disks().into_iter().next().expect("source set");
    let mut digest = Sha256::new();
    digest.update(set.format.id.as_bytes());
    for disk in &set.format.erasure.sets[set.set_index] {
        digest.update(disk.as_bytes());
    }
    let layout: [u8; 32] = digest.finalize().into();
    let updated_at = measured_at + Duration::from_secs(10);
    let mut small = BucketUsageInfo {
        objects_count: 3,
        size: 30,
        bucket_incarnation: Some(small_id.to_string()),
        ..Default::default()
    };
    small.certify(BucketUsageCertification {
        epoch: 9,
        cycle: 2,
        certified_at: updated_at,
    });
    let mut candidate = DataUsageInfo {
        last_update: Some(updated_at),
        scanner_epoch: Some(9),
        scanner_cycle: Some(2),
        usage_snapshot_partial: true,
        usage_snapshot_converged: Some(false),
        buckets_count: 1,
        buckets_usage: HashMap::from([("small".into(), small)]),
        usage_snapshot_authoritative_baseline: Some(primary.snapshot_identity()),
        usage_snapshot_certified_buckets: Some(CertifiedBucketsScope {
            version: 1,
            baseline: primary.snapshot_identity(),
            baseline_initial_bootstrap: false,
            baseline_bootstrap_pending: false,
            baseline_rebuild_generation: None,
            movement_generation: store
                .scanner_data_usage_movement_generation()
                .await
                .expect("durable movement"),
            sources: vec![CertifiedBucketsSource {
                pool_index: 0,
                set_index: 0,
                layout,
            }],
            bucket_incarnations: HashMap::from([("large".into(), large_id.to_string()), ("small".into(), small_id.to_string())]),
        }),
        ..Default::default()
    };
    assert!(candidate.checked_calculate_totals());
    assert!(candidate.is_certified_buckets_snapshot());
    (directory, store, primary, candidate)
}

async fn publish(store: Arc<ECStore>, candidate: DataUsageInfo) -> usage_store::DataUsagePublicationResult {
    let epoch = scanner_publication_epoch(store.clone()).await.expect("publication epoch");
    let (sender, receiver) = mpsc::channel(1);
    sender.send(candidate).await.expect("enqueue completed bucket snapshot");
    drop(sender);
    store_data_usage_in_backend_with_outcome_for_epoch_and_baseline_and_route_probe_for_publication_epoch_and_lease_fence(
        CancellationToken::new(),
        store,
        receiver,
        Some(9),
        None,
        ScannerPublicationFence::new(Some(epoch), None, None),
        || async { None },
    )
    .await
}

#[tokio::test]
#[serial]
async fn completed_bucket_snapshot_persists_history_and_survives_reopen_without_mutating_primary_values() {
    let (_directory, store, primary, candidate) = fixture().await;
    let set = store.all_set_disks().into_iter().next().expect("source set");
    let scope = candidate.usage_snapshot_certified_buckets.as_ref().expect("completed scope");
    let sample = rustfs_data_usage::BucketScanProgressSource {
        version: rustfs_data_usage::BUCKET_SCAN_PROGRESS_VERSION,
        bucket: "scanning".into(),
        bucket_incarnation: store
            .bucket_incarnation_id_from_disk("scanning")
            .await
            .expect("scanning identity")
            .to_string(),
        pool_index: 0,
        set_index: 0,
        set_layout: scope.sources[0].layout,
        publication_epoch: scanner_publication_epoch(store.clone()).await.expect("publication epoch"),
        movement_generation: Some(scope.movement_generation),
        scanner_epoch: 9,
        scanner_cycle: 3,
        updated_at: 1000,
        stage: rustfs_data_usage::BucketScanStage::Scanning,
        objects: Some(7),
        size: Some(70),
        blocker: Some("object_budget".into()),
    };
    save_config(
        set,
        &rustfs_data_usage::bucket_scan_progress_path("scanning"),
        serde_json::to_vec(&sample).unwrap(),
    )
    .await
    .expect("save partial scan");
    let publication = publish(store.clone(), candidate).await;
    let (outcome, proof) = publication.into_parts();
    assert_eq!(outcome, DataUsagePersistOutcome::Saved);
    assert!(proof.is_none(), "a bucket sidecar cannot acknowledge the canonical root");
    let saved: DataUsageInfo = serde_json::from_slice(
        &read_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str())
            .await
            .expect("read primary"),
    )
    .expect("primary JSON");
    assert_eq!(saved.buckets_usage, primary.buckets_usage);
    assert_eq!((saved.last_update, saved.objects_total_count), (primary.last_update, 10));
    assert!(saved.usage_snapshot_noninitial_buckets.contains_key("small"));
    let reopened = restart_scanner_cycle_store_from(&store).await;
    let view = crate::storage_api::ecstore_load_admin_usage_snapshot(
        reopened.clone(),
        &["large".into(), "small".into(), "scanning".into()],
    )
    .await
    .expect("read reopened strict snapshot");
    assert_eq!((view.usage.buckets_count, view.usage.objects_total_count), (2, 13));
    assert_eq!(
        view.usage.buckets_usage["large"].usage_certification,
        primary.buckets_usage["large"].usage_certification
    );
    assert_eq!(view.unmeasured_buckets, ["scanning"]);
    assert_eq!(view.initial_scan_progress.len(), 1);
    assert_eq!(view.initial_scan_progress["scanning"].objects, Some(7));
    assert_eq!(view.usage.buckets_usage["small"].size, 30);
    let visible = crate::storage_api::ecstore_load_admin_usage_snapshot(reopened.clone(), &["scanning".into()])
        .await
        .expect("caller with no access to either measured bucket");
    assert!(visible.usage.buckets_usage.is_empty());
    assert_eq!(visible.usage.objects_total_count, 0);
    assert!(visible.usage.bucket_sizes.is_empty());
    assert!(visible.usage.usage_snapshot_noninitial_buckets.is_empty());
    assert_eq!(visible.initial_scan_progress["scanning"].size, Some(70));
    reopened
        .delete_object(
            RUSTFS_META_BUCKET,
            DATA_USAGE_CERTIFIED_BUCKETS_OBJ_NAME_PATH.as_str(),
            Default::default(),
        )
        .await
        .expect("lose sidecar without losing primary history");
    let lost = crate::storage_api::ecstore_load_admin_usage_snapshot(reopened, &["large".into(), "small".into()])
        .await
        .expect("read primary after sidecar loss");
    assert_eq!(lost.usage.buckets_usage["large"].objects_count, 10);
    assert_eq!(lost.unmeasured_buckets, ["small"]);
    assert!(lost.initial_scan_progress.is_empty());
}

#[tokio::test]
#[serial]
async fn completed_bucket_snapshot_rejects_changed_baseline_without_writing_history_or_sidecar() {
    let (_directory, store, primary, mut candidate) = fixture().await;
    // Clearing the convergence flag must not allow even a valid sidecar to
    // overwrite the canonical root through the ecstore persistence entry point.
    candidate.usage_snapshot_converged = None;
    assert!(
        crate::storage_api::scanner_io::seed_persisted_usage(candidate.clone(), store.clone())
            .await
            .is_err()
    );
    candidate
        .usage_snapshot_certified_buckets
        .as_mut()
        .expect("scope")
        .baseline
        .last_update = Some(std::time::SystemTime::UNIX_EPOCH);
    candidate.usage_snapshot_authoritative_baseline =
        Some(candidate.usage_snapshot_certified_buckets.as_ref().expect("scope").baseline);
    let publication = publish(store.clone(), candidate).await;
    assert_eq!(publication.outcome(), DataUsagePersistOutcome::Failed);
    let saved: DataUsageInfo = serde_json::from_slice(
        &read_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str())
            .await
            .expect("read primary"),
    )
    .expect("primary JSON");
    assert_eq!(saved, primary);
    assert!(matches!(
        read_config(store, DATA_USAGE_CERTIFIED_BUCKETS_OBJ_NAME_PATH.as_str()).await,
        Err(EcstoreError::ConfigNotFound)
    ));
}

#[tokio::test]
#[serial]
async fn mixed_cycle_certified_sidecar_survives_companion_observation_failure_or_tight_lease() {
    use rustfs_data_usage::{
        DATA_USAGE_BUCKET_OBSERVATION_VERSION, DataUsageBucketObservation, DataUsageBucketObservationSource,
        DataUsageSnapshotSetState,
    };
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let (_directory, store, _primary, certified_candidate) = fixture().await;
    let scanning_id = store
        .bucket_incarnation_id_from_disk("scanning")
        .await
        .expect("scanning incarnation")
        .to_string();
    let plan = [9_u8; 32];
    let obs_time = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(25);
    let mut observed_candidate = DataUsageInfo {
        last_update: Some(obs_time),
        scanner_epoch: Some(9),
        scanner_cycle: Some(2),
        usage_snapshot_partial: true,
        usage_snapshot_observational: true,
        usage_snapshot_converged: Some(false),
        usage_snapshot_authoritative_baseline: None,
        usage_snapshot_set_states: vec![DataUsageSnapshotSetState {
            pool_index: 0,
            set_index: 0,
            scanner_epoch: Some(9),
            scanner_cycle: Some(2),
            scan_plan_digest: Some(plan),
            complete: false,
            observation_only: true,
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut scanning_usage = BucketUsageInfo {
        bucket_incarnation: Some(scanning_id.clone()),
        objects_count: 77,
        size: 7700,
        ..Default::default()
    };
    scanning_usage.mark_observed();
    observed_candidate.usage_snapshot_bucket_observations.insert(
        "scanning".into(),
        DataUsageBucketObservation {
            version: DATA_USAGE_BUCKET_OBSERVATION_VERSION,
            usage: scanning_usage,
            snapshot_identity: observed_candidate.snapshot_identity(),
            completed_at: obs_time,
            local_walk_started_at: None,
            sources: vec![DataUsageBucketObservationSource {
                pool_index: 0,
                set_index: 0,
                bucket_incarnation: scanning_id.clone(),
                scanner_epoch: 9,
                scanner_cycle: 2,
                scan_plan_digest: plan,
                started_plan: [1; 32],
                requested_plan: plan,
                completed_at: obs_time,
            }],
        },
    );
    assert!(observed_candidate.is_valid_partial_snapshot());

    // Case 1: route probe defers on the second (companion) message AND invalid companion
    // must NOT clobber the already-committed certified sidecar's `Saved` outcome.
    let epoch = scanner_publication_epoch(store.clone()).await.expect("publication epoch");
    let (sender, receiver) = mpsc::channel(2);
    sender.send(certified_candidate.clone()).await.unwrap();
    let mut malformed_companion = observed_candidate.clone();
    malformed_companion.usage_snapshot_set_states.clear();
    sender.send(malformed_companion).await.unwrap();
    drop(sender);
    let lease_safe = Arc::new(AtomicBool::new(true));
    let probe_calls = Arc::new(AtomicUsize::new(0));
    let probe_counter = Arc::clone(&probe_calls);
    let result =
        store_data_usage_in_backend_with_outcome_for_epoch_and_baseline_and_route_probe_for_publication_epoch_and_lease_fence(
            CancellationToken::new(),
            store.clone(),
            receiver,
            Some(9),
            None,
            ScannerPublicationFence::new(Some(epoch), Some(std::time::Instant::now() + Duration::from_secs(10)), None)
                .with_lease_release_flag(Arc::clone(&lease_safe)),
            move || {
                let call = probe_counter.fetch_add(1, Ordering::SeqCst);
                async move { (call >= 2).then_some(ScannerCycleDeferReason::PublicationLeaseDeadlineExceeded) }
            },
        )
        .await;
    assert_eq!(result.outcome(), DataUsagePersistOutcome::Saved);
    assert!(lease_safe.load(Ordering::Acquire));

    // Case 2: tight lease (< 2s remaining) skips best-effort companion after a new certified cycle
    // so lease headroom is preserved, while healthy lease headroom persists both sidecars.
    let mut cycle3_certified = certified_candidate;
    cycle3_certified.scanner_cycle = Some(3);
    cycle3_certified
        .buckets_usage
        .get_mut("small")
        .unwrap()
        .usage_certification
        .as_mut()
        .unwrap()
        .cycle = 3;
    let mut cycle3_observed = observed_candidate;
    cycle3_observed.scanner_cycle = Some(3);
    cycle3_observed.usage_snapshot_set_states[0].scanner_cycle = Some(3);
    let cycle3_identity = cycle3_observed.snapshot_identity();
    let obs = cycle3_observed
        .usage_snapshot_bucket_observations
        .get_mut("scanning")
        .unwrap();
    obs.sources[0].scanner_cycle = 3;
    obs.snapshot_identity = cycle3_identity;

    let (sender, receiver) = mpsc::channel(2);
    sender.send(cycle3_certified).await.unwrap();
    sender.send(cycle3_observed).await.unwrap();
    drop(sender);
    let healthy_result =
        store_data_usage_in_backend_with_outcome_for_epoch_and_baseline_and_route_probe_for_publication_epoch_and_lease_fence(
            CancellationToken::new(),
            store.clone(),
            receiver,
            Some(9),
            None,
            ScannerPublicationFence::new(Some(epoch), Some(std::time::Instant::now() + Duration::from_secs(15)), None),
            || async { None },
        )
        .await;
    assert_eq!(healthy_result.outcome(), DataUsagePersistOutcome::Saved);

    let view = crate::storage_api::ecstore_load_admin_usage_snapshot(
        store.clone(),
        &["large".into(), "small".into(), "scanning".into()],
    )
    .await
    .expect("load combined snapshot view");
    assert_eq!(view.usage.buckets_usage["large"].objects_count, 10);
    assert_eq!(view.usage.buckets_usage["small"].objects_count, 3);
    assert_eq!(view.observed_buckets["scanning"].objects, 77);
    assert!(!view.initial_scan_progress.contains_key("scanning"));

    // Case 3: epoch fencing (as happens after every runtime-bounded cycle timeout
    // or restart) must retain a valid partial observed snapshot whose rebuild
    // generation and pre-fence baseline match, while still deleting stale
    // observed snapshots that lack valid full-source observations.
    let persisted_observed: DataUsageInfo = serde_json::from_slice(
        &read_config(store.clone(), DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str())
            .await
            .expect("observed snapshot must exist before epoch fence"),
    )
    .expect("decode observed snapshot");
    let baseline_before_fence: DataUsageInfo = serde_json::from_slice(
        &read_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str())
            .await
            .expect("authoritative baseline must exist before epoch fence"),
    )
    .expect("decode authoritative baseline");
    assert_eq!(
        persisted_observed.usage_snapshot_rebuild_generation, baseline_before_fence.usage_snapshot_rebuild_generation,
        "usage_store must propagate rebuild_generation onto observational snapshots"
    );

    fence_scanner_usage_epoch_with_expected_epoch(&CancellationToken::new(), store.clone(), 10, Some(epoch), true, || true)
        .await
        .expect("epoch fence across cycle timeout must succeed");
    assert!(
        read_config(store.clone(), DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str())
            .await
            .is_ok(),
        "epoch fence must preserve valid partial observed bucket companion"
    );
    let view_after_fence =
        crate::storage_api::ecstore_load_admin_usage_snapshot(store, &["large".into(), "small".into(), "scanning".into()])
            .await
            .expect("load combined snapshot view after epoch fence");
    assert_eq!(view_after_fence.usage.buckets_usage["large"].objects_count, 10);
    assert_eq!(view_after_fence.usage.buckets_usage["small"].objects_count, 3);
    assert_eq!(
        view_after_fence.observed_buckets["scanning"].objects, 77,
        "observed bucket must survive leadership/timeout epoch fence without regressing to initial_scan"
    );
    assert!(!view_after_fence.initial_scan_progress.contains_key("scanning"));
}

#[tokio::test]
#[serial]
async fn bootstrap_observed_companion_propagates_rebuild_generation_and_survives_epoch_fence() {
    use rustfs_data_usage::{
        DATA_USAGE_BUCKET_OBSERVATION_VERSION, DataUsageBucketObservation, DataUsageBucketObservationSource,
        DataUsageSnapshotSetState,
    };

    let (_directory, store, _, _) = fixture().await;
    let scanning_id = store
        .bucket_incarnation_id_from_disk("scanning")
        .await
        .expect("scanning incarnation")
        .to_string();
    let boot_time = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(10);
    let rebuild_gen = uuid::Uuid::from_u128(0x10810).to_string();
    let mut bootstrap = DataUsageInfo::bootstrap_marker(boot_time, Some(15));
    bootstrap.usage_snapshot_initial_bootstrap = true;
    bootstrap.usage_snapshot_initial_view_version = Some(1);
    bootstrap.usage_snapshot_rebuild_generation = Some(rebuild_gen.clone());
    save_config(
        store.clone(),
        DATA_USAGE_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&bootstrap).expect("bootstrap encoding"),
    )
    .await
    .expect("persist bootstrap marker");
    crate::storage_api::ecstore_invalidate_data_usage_snapshot_cache().await;

    let plan = [5_u8; 32];
    let obs_time = boot_time + Duration::from_secs(20);
    let mut observed_candidate = DataUsageInfo {
        last_update: Some(obs_time),
        scanner_epoch: Some(15),
        scanner_cycle: Some(7),
        usage_snapshot_partial: true,
        usage_snapshot_observational: true,
        usage_snapshot_converged: Some(false),
        usage_snapshot_authoritative_baseline: None,
        usage_snapshot_set_states: vec![DataUsageSnapshotSetState {
            pool_index: 0,
            set_index: 0,
            scanner_epoch: Some(15),
            scanner_cycle: Some(7),
            scan_plan_digest: Some(plan),
            complete: false,
            observation_only: true,
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut scanning_usage = BucketUsageInfo {
        bucket_incarnation: Some(scanning_id.clone()),
        objects_count: 513,
        size: 16_947,
        ..Default::default()
    };
    scanning_usage.mark_observed();
    observed_candidate.usage_snapshot_bucket_observations.insert(
        "scanning".into(),
        DataUsageBucketObservation {
            version: DATA_USAGE_BUCKET_OBSERVATION_VERSION,
            usage: scanning_usage,
            snapshot_identity: observed_candidate.snapshot_identity(),
            completed_at: obs_time,
            local_walk_started_at: None,
            sources: vec![DataUsageBucketObservationSource {
                pool_index: 0,
                set_index: 0,
                bucket_incarnation: scanning_id,
                scanner_epoch: 15,
                scanner_cycle: 7,
                scan_plan_digest: plan,
                started_plan: [1; 32],
                requested_plan: plan,
                completed_at: obs_time,
            }],
        },
    );

    let epoch = scanner_publication_epoch(store.clone()).await.expect("publication epoch");
    let (sender, receiver) = mpsc::channel(1);
    sender.send(observed_candidate).await.unwrap();
    drop(sender);
    let saved =
        store_data_usage_in_backend_with_outcome_for_epoch_and_baseline_and_route_probe_for_publication_epoch_and_lease_fence(
            CancellationToken::new(),
            store.clone(),
            receiver,
            Some(15),
            None,
            ScannerPublicationFence::new(Some(epoch), None, None),
            || async { None },
        )
        .await;
    assert_eq!(saved.outcome(), DataUsagePersistOutcome::Saved);

    let persisted_observed: DataUsageInfo = serde_json::from_slice(
        &read_config(store.clone(), DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str())
            .await
            .expect("observed snapshot must exist"),
    )
    .expect("decode observed snapshot");
    assert_eq!(
        persisted_observed.usage_snapshot_rebuild_generation.as_deref(),
        Some(rebuild_gen.as_str()),
        "observed snapshot must inherit bootstrap rebuild_generation"
    );

    // Fence epoch 15 -> 16 (simulating a runtime-bounded cycle timeout).
    fence_scanner_usage_epoch_with_expected_epoch(&CancellationToken::new(), store.clone(), 16, Some(epoch), true, || true)
        .await
        .expect("bootstrap epoch fence should succeed");

    let view = crate::storage_api::ecstore_load_admin_usage_snapshot(store.clone(), &["scanning".into()])
        .await
        .expect("load snapshot view after bootstrap fence");
    assert_eq!(view.observed_buckets["scanning"].objects, 513);
    assert!(!view.initial_scan_progress.contains_key("scanning"));

    let admin = crate::storage_api::scanner_io::load_admin_data_usage_from_backend_cached(store)
        .await
        .expect("load admin data usage after bootstrap fence");
    assert_eq!(admin.buckets_usage["scanning"].objects_count, 513);
    assert!(admin.covers_complete_bucket_namespace(&std::collections::HashSet::from(["scanning"])));
}
