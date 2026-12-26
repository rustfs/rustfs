// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::*;
use rustfs_data_usage::{
    BucketUsageCertification, BucketUsageValueState, DATA_USAGE_BUCKET_OBSERVATION_VERSION, DataUsageBucketObservation,
    DataUsageBucketObservationSource, DataUsageSnapshotSetState,
};

mod native_compatibility;

fn companion_snapshot(bucket: &str, incarnation: uuid::Uuid) -> DataUsageInfo {
    let completed_at = SystemTime::UNIX_EPOCH + Duration::from_secs(40);
    let mut snapshot = data_usage_info_for_test(bucket, 10, 100, completed_at + Duration::from_secs(10));
    snapshot.scanner_epoch = Some(2);
    snapshot.scanner_cycle = Some(9);
    snapshot.usage_snapshot_converged = Some(false);
    snapshot.usage_snapshot_pending_buckets = vec![bucket.to_string()];
    snapshot.usage_snapshot_pending_bucket_count = 1;
    let canonical = snapshot.buckets_usage.get_mut(bucket).expect("canonical bucket");
    canonical.bucket_incarnation = Some(incarnation.to_string());
    canonical.certify(BucketUsageCertification {
        epoch: 2,
        cycle: 3,
        certified_at: SystemTime::UNIX_EPOCH + Duration::from_secs(30),
    });
    canonical.mark_carried();
    snapshot.usage_snapshot_set_states = vec![DataUsageSnapshotSetState {
        pool_index: 0,
        set_index: 0,
        scanner_epoch: Some(2),
        scanner_cycle: Some(9),
        scan_plan_digest: Some([1; 32]),
        complete: true,
        ..Default::default()
    }];
    let mut observed = BucketUsageInfo {
        size: 250,
        objects_count: 25,
        versions_count: 25,
        bucket_incarnation: Some(incarnation.to_string()),
        ..Default::default()
    };
    observed.mark_observed();
    snapshot.usage_snapshot_bucket_observations.insert(
        bucket.to_string(),
        DataUsageBucketObservation {
            local_walk_started_at: None,
            version: DATA_USAGE_BUCKET_OBSERVATION_VERSION,
            usage: observed,
            snapshot_identity: snapshot.snapshot_identity(),
            completed_at,
            sources: vec![DataUsageBucketObservationSource {
                pool_index: 0,
                set_index: 0,
                bucket_incarnation: incarnation.to_string(),
                scanner_epoch: 2,
                scanner_cycle: 4,
                scan_plan_digest: [1; 32],
                started_plan: [2; 32],
                requested_plan: [3; 32],
                completed_at,
            }],
        },
    );
    snapshot
}

#[tokio::test]
#[serial_test::serial]
async fn strict_snapshot_observations_require_visible_current_all_source_traversals() {
    use crate::bucket::metadata::save_bucket_incarnation;
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;

    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let name = "hot-observation";
    let allowed = [String::from(name)];
    store.make_bucket(name, &MakeBucketOptions::default()).await.unwrap();
    let id = store.bucket_incarnation_id_from_disk(name).await.unwrap();
    let mut root = companion_snapshot(name, id);
    let save = |path: &'static str, value: &DataUsageInfo| save_config(store.clone(), path, serde_json::to_vec(value).unwrap());
    save(DATA_USAGE_OBJ_NAME_PATH.as_str(), &root).await.unwrap();
    let view = load_admin_usage_snapshot(store.clone(), &allowed).await.unwrap();
    assert_eq!(view.usage.buckets_usage[name].size, 100);
    assert_eq!(view.usage.buckets_usage[name].usage_value_state, Some(BucketUsageValueState::Carried));
    assert_eq!(
        (view.observed_buckets[name].objects, view.observed_buckets[name].size),
        (25, 250),
        "the newer observation is exposed beside the carried certificate"
    );
    assert_eq!(view.observed_buckets[name].sources, 1);
    assert_eq!(view.usage.objects_total_size, 100);

    root.buckets_usage.clear();
    root.bucket_sizes.clear();
    root.buckets_count = 0;
    root.calculate_totals();
    save(DATA_USAGE_OBJ_NAME_PATH.as_str(), &root).await.unwrap();
    let view = load_admin_usage_snapshot(store.clone(), &allowed).await.unwrap();
    assert_eq!((view.observed_buckets[name].objects, view.observed_buckets[name].size), (25, 250));
    assert_eq!(view.unmeasured_buckets, allowed);
    assert_eq!(view.usage.objects_total_size, 0);
    assert!(view.usage.buckets_usage.is_empty());
    assert!(view.usage.usage_snapshot_bucket_observations.is_empty());
    let hidden = load_admin_usage_snapshot(store.clone(), &[]).await.unwrap();
    assert!(hidden.observed_buckets.is_empty());
    assert!(hidden.unmeasured_buckets.is_empty());

    let mut observed = root.clone();
    root.usage_snapshot_bucket_observations.clear();
    save(DATA_USAGE_OBJ_NAME_PATH.as_str(), &root).await.unwrap();
    // The superseded-cycle writer clears pending names even when all sources finished.
    observed.usage_snapshot_observational = true;
    observed.usage_snapshot_pending_buckets.clear();
    observed.usage_snapshot_pending_bucket_count = 0;
    observed.scanner_cycle = Some(10);
    observed.last_update = Some(SystemTime::UNIX_EPOCH + Duration::from_secs(60));
    let identity = observed.snapshot_identity();
    observed
        .usage_snapshot_bucket_observations
        .get_mut(name)
        .unwrap()
        .snapshot_identity = identity;
    save(DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(), &observed).await.unwrap();
    let unbound = load_admin_usage_snapshot(store.clone(), &allowed).await.unwrap();
    assert!(unbound.observed_buckets.is_empty());
    observed.usage_snapshot_authoritative_baseline = Some(root.snapshot_identity());
    save(DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(), &observed).await.unwrap();
    let bound = load_admin_usage_snapshot(store.clone(), &allowed).await.unwrap();
    assert_eq!(
        bound.observed_buckets[name].completed_at,
        SystemTime::UNIX_EPOCH + Duration::from_secs(40)
    );
    assert_eq!(bound.usage.objects_total_size, 0);

    let mut missing = observed.clone();
    missing.usage_snapshot_set_states.push(DataUsageSnapshotSetState {
        set_index: 1,
        ..missing.usage_snapshot_set_states[0].clone()
    });
    save(DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(), &missing).await.unwrap();
    let incomplete = load_admin_usage_snapshot(store.clone(), &allowed).await.unwrap();
    assert!(incomplete.observed_buckets.is_empty());
    save(DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(), &observed).await.unwrap();
    save_bucket_incarnation(store.clone(), name, uuid::Uuid::new_v4())
        .await
        .unwrap();
    let recreated = load_admin_usage_snapshot(store, &allowed).await.unwrap();
    assert!(recreated.observed_buckets.is_empty());
    assert_eq!(recreated.unmeasured_buckets, allowed);
}

#[tokio::test]
#[serial_test::serial]
async fn strict_snapshot_exposes_newer_companion_observation_beside_carried_certificate() {
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;

    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let name = "hot-carried-companion";
    let allowed = [String::from(name)];
    store.make_bucket(name, &MakeBucketOptions::default()).await.unwrap();
    let id = store.bucket_incarnation_id_from_disk(name).await.unwrap();
    let root = companion_snapshot(name, id);
    let baseline = root.snapshot_identity();
    let save = |path: &'static str, value: &DataUsageInfo| save_config(store.clone(), path, serde_json::to_vec(value).unwrap());
    let mut primary = root.clone();
    primary.usage_snapshot_bucket_observations.clear();
    save(DATA_USAGE_OBJ_NAME_PATH.as_str(), &primary).await.unwrap();

    let mut observed = root;
    observed.usage_snapshot_observational = true;
    observed.usage_snapshot_pending_buckets.clear();
    observed.usage_snapshot_pending_bucket_count = 0;
    observed.scanner_cycle = Some(10);
    observed.last_update = Some(SystemTime::UNIX_EPOCH + Duration::from_secs(60));
    observed.usage_snapshot_authoritative_baseline = Some(baseline);
    let identity = observed.snapshot_identity();
    observed
        .usage_snapshot_bucket_observations
        .get_mut(name)
        .unwrap()
        .snapshot_identity = identity;
    save(DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(), &observed).await.unwrap();

    let view = load_admin_usage_snapshot(store.clone(), &allowed).await.unwrap();
    assert_eq!(view.usage.buckets_usage[name].size, 100);
    assert_eq!(view.usage.buckets_usage[name].usage_value_state, Some(BucketUsageValueState::Carried));
    assert_eq!(view.usage.buckets_usage[name].usage_certification.map(|c| c.cycle), Some(3));
    assert_eq!((view.observed_buckets[name].objects, view.observed_buckets[name].size), (25, 250));
    assert_eq!(view.observed_buckets[name].completed_at, SystemTime::UNIX_EPOCH + Duration::from_secs(40));
    assert_eq!(view.observed_buckets[name].sources, 1);
    assert!(view.unmeasured_buckets.is_empty());
    assert_eq!(view.usage.objects_total_size, 100);

    let mut stale = observed;
    stale.usage_snapshot_bucket_observations.get_mut(name).unwrap().sources[0].scanner_cycle = 3;
    stale.buckets_usage.clear();
    stale.bucket_sizes.clear();
    stale.buckets_count = 0;
    stale.calculate_totals();
    save(DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(), &stale).await.unwrap();
    let view = load_admin_usage_snapshot(store, &allowed).await.unwrap();
    assert!(view.observed_buckets.is_empty(), "an observation at the certificate cycle is not newer");
    assert_eq!(view.usage.buckets_usage[name].size, 100);
}

#[tokio::test]
#[serial_test::serial]
async fn strict_snapshot_multisource_observation_requires_source_newer_than_certificate() {
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;

    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let name = "multisource-hot";
    let allowed = [String::from(name)];
    store.make_bucket(name, &MakeBucketOptions::default()).await.unwrap();
    let id = store.bucket_incarnation_id_from_disk(name).await.unwrap();
    let mut root = companion_snapshot(name, id);
    let second_state = DataUsageSnapshotSetState {
        pool_index: 0,
        set_index: 1,
        ..root.usage_snapshot_set_states[0].clone()
    };
    root.usage_snapshot_set_states.push(second_state);
    let observation = root.usage_snapshot_bucket_observations.get_mut(name).unwrap();
    observation.sources[0].scanner_cycle = 2;
    observation.sources[0].completed_at = SystemTime::UNIX_EPOCH + Duration::from_secs(25);
    let mut second_source = observation.sources[0].clone();
    second_source.set_index = 1;
    second_source.scanner_cycle = 4;
    second_source.completed_at = SystemTime::UNIX_EPOCH + Duration::from_secs(40);
    observation.sources.push(second_source);
    observation.completed_at = SystemTime::UNIX_EPOCH + Duration::from_secs(25);
    let save = |path: &'static str, value: &DataUsageInfo| save_config(store.clone(), path, serde_json::to_vec(value).unwrap());
    save(DATA_USAGE_OBJ_NAME_PATH.as_str(), &root).await.unwrap();

    let view = load_admin_usage_snapshot(store.clone(), &allowed).await.unwrap();
    assert_eq!(view.usage.buckets_usage[name].size, 100);
    let observed = &view.observed_buckets[name];
    assert_eq!((observed.objects, observed.size), (25, 250));
    assert_eq!(observed.completed_at, SystemTime::UNIX_EPOCH + Duration::from_secs(25));
    assert_eq!(observed.sources, 2);
    assert_eq!(observed.newest_source, (2, 4));
    let progress = observed.scan_progress().expect("multisource completed progress");
    assert_eq!((progress.sources_observed, progress.sources_total), (2, 2));
    assert_eq!(progress.updated_at, 25_000);

    root.usage_snapshot_bucket_observations.get_mut(name).unwrap().sources[1].scanner_cycle = 3;
    save(DATA_USAGE_OBJ_NAME_PATH.as_str(), &root).await.unwrap();
    let view = load_admin_usage_snapshot(store, &allowed).await.unwrap();
    assert!(
        view.observed_buckets.is_empty(),
        "sources at or below the certificate cycle are not newer"
    );
    assert_eq!(view.usage.buckets_usage[name].size, 100);
}

#[tokio::test]
#[serial_test::serial]
async fn strict_snapshot_backup_recovery_preserves_observations_with_authz_and_quota_isolation() {
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;

    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let visible_hot = "backup-hot-visible";
    let hidden_hot = "backup-hot-hidden";
    let cold = "backup-cold-certified";
    for bucket in [visible_hot, hidden_hot, cold] {
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
    }
    let visible_id = store.bucket_incarnation_id_from_disk(visible_hot).await.unwrap();
    let hidden_id = store.bucket_incarnation_id_from_disk(hidden_hot).await.unwrap();
    let cold_id = store.bucket_incarnation_id_from_disk(cold).await.unwrap();

    let mut backup = companion_snapshot(visible_hot, visible_id);
    backup.buckets_usage.clear();
    let mut cold_usage = BucketUsageInfo {
        size: 1024,
        objects_count: 1,
        versions_count: 1,
        bucket_incarnation: Some(cold_id.to_string()),
        ..Default::default()
    };
    cold_usage.certify(BucketUsageCertification {
        epoch: 2,
        cycle: 9,
        certified_at: SystemTime::UNIX_EPOCH + Duration::from_secs(45),
    });
    backup.buckets_usage.insert(cold.to_owned(), cold_usage);
    backup.bucket_sizes = HashMap::from([(cold.to_owned(), 1024)]);
    backup.buckets_count = 1;
    backup.calculate_totals();
    backup.usage_snapshot_pending_buckets = vec![hidden_hot.to_owned(), visible_hot.to_owned()];
    backup.usage_snapshot_pending_bucket_count = 2;

    let mut hidden_obs = backup.usage_snapshot_bucket_observations[visible_hot].clone();
    hidden_obs.usage.bucket_incarnation = Some(hidden_id.to_string());
    hidden_obs.usage.objects_count = 77;
    hidden_obs.usage.size = 7700;
    hidden_obs.sources[0].bucket_incarnation = hidden_id.to_string();
    backup
        .usage_snapshot_bucket_observations
        .insert(hidden_hot.to_owned(), hidden_obs);

    // Corrupt primary so load_admin_usage_snapshot must recover from backup.
    save_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str(), b"{corrupt".to_vec())
        .await
        .unwrap();
    save_config(store.clone(), DATA_USAGE_OBJ_BACKUP_PATH.as_str(), serde_json::to_vec(&backup).unwrap())
        .await
        .unwrap();
    invalidate_data_usage_snapshot_cache().await;

    let allowed = [visible_hot.to_owned(), cold.to_owned()];
    let view = load_admin_usage_snapshot(store.clone(), &allowed).await.unwrap();
    assert_eq!(view.usage.buckets_usage[cold].objects_count, 1);
    assert_eq!(view.usage.buckets_usage[cold].size, 1024);
    assert!(!view.usage.buckets_usage.contains_key(visible_hot));
    assert_eq!(
        (view.observed_buckets[visible_hot].objects, view.observed_buckets[visible_hot].size),
        (25, 250)
    );
    assert_eq!(view.observed_buckets[visible_hot].completed_at_millis(), Some(40_000));
    assert!(!view.observed_buckets.contains_key(hidden_hot), "unauthorized bucket must stay hidden");
    assert_eq!(view.unmeasured_buckets, vec![visible_hot.to_owned()]);
    assert!(
        view.initial_scan_progress.is_empty(),
        "backup recovery must not enable initial scan progress"
    );
    assert_eq!(
        (view.usage.objects_total_count, view.usage.objects_total_size),
        (1, 1024),
        "observed unmeasured bucket must not leak into measured totals"
    );
    let quota_snapshot = UsageSnapshot::new(backup, false);
    assert_eq!(
        quota_snapshot.bucket_usage_certification(visible_hot, visible_id),
        BucketUsageStatus::Pending(BucketUsagePendingReason::BucketPending),
        "observed unmeasured bucket must not grant quota certification"
    );
    assert_eq!(
        quota_snapshot.bucket_usage_certification(cold, cold_id),
        BucketUsageStatus::Certified(1024),
        "certified bucket retains exact quota certification"
    );
    invalidate_data_usage_snapshot_cache().await;
}

#[tokio::test]
#[serial_test::serial]
async fn strict_snapshot_prefers_newer_source_generation_over_frozen_completion_time() {
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;

    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let name = "frozen-completion-hot";
    let allowed = [String::from(name)];
    store.make_bucket(name, &MakeBucketOptions::default()).await.unwrap();
    let id = store.bucket_incarnation_id_from_disk(name).await.unwrap();
    let mut raw = companion_snapshot(name, id);
    raw.scanner_cycle = Some(14);
    raw.usage_snapshot_set_states[0].scanner_cycle = Some(14);
    let raw_identity = raw.snapshot_identity();
    let baseline = raw_identity;
    let observation = raw.usage_snapshot_bucket_observations.get_mut(name).unwrap();
    observation.sources[0].scanner_cycle = 12;
    observation.sources[0].completed_at = SystemTime::UNIX_EPOCH + Duration::from_secs(17);
    observation.completed_at = SystemTime::UNIX_EPOCH + Duration::from_secs(17);
    observation.snapshot_identity = raw_identity;
    let save = |path: &'static str, value: &DataUsageInfo| save_config(store.clone(), path, serde_json::to_vec(value).unwrap());
    save(DATA_USAGE_OBJ_NAME_PATH.as_str(), &raw).await.unwrap();

    let mut companion = raw;
    companion.usage_snapshot_observational = true;
    companion.usage_snapshot_pending_buckets.clear();
    companion.usage_snapshot_pending_bucket_count = 0;
    companion.scanner_cycle = Some(15);
    companion.last_update = Some(SystemTime::UNIX_EPOCH + Duration::from_secs(60));
    companion.usage_snapshot_authoritative_baseline = Some(baseline);
    let companion_identity = companion.snapshot_identity();
    let observation = companion.usage_snapshot_bucket_observations.get_mut(name).unwrap();
    observation.usage.objects_count = 26;
    observation.usage.size = 260;
    observation.snapshot_identity = companion_identity;
    observation.sources[0].scanner_cycle = 13;
    save(DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(), &companion).await.unwrap();

    let view = load_admin_usage_snapshot(store, &allowed).await.unwrap();
    assert_eq!(view.usage.buckets_usage[name].size, 100);
    assert_eq!(view.usage.buckets_usage[name].usage_certification.map(|c| c.cycle), Some(3));
    let observed = &view.observed_buckets[name];
    assert_eq!(
        (observed.objects, observed.size),
        (26, 260),
        "the newer source generation wins even with the same frozen completion time"
    );
    assert_eq!(observed.completed_at, SystemTime::UNIX_EPOCH + Duration::from_secs(17));
    assert_eq!(observed.newest_source, (2, 13));
}

#[test]
fn bootstrap_leader_change_retains_only_incarnation_checked_admin_observations() {
    let bucket = "cold-bucket";
    let id = uuid::Uuid::from_u128(7);
    let start = SystemTime::UNIX_EPOCH + Duration::from_secs(1);
    let old = DataUsageInfo::bootstrap_marker(start, Some(2));
    let new = DataUsageInfo::bootstrap_marker(start, Some(3));
    let mut observed = companion_snapshot(bucket, id);
    observed.usage_snapshot_complete = false;
    observed.usage_snapshot_partial = true;
    observed.usage_snapshot_authoritative_baseline = Some(old.snapshot_identity());
    assert!(observed_data_usage_is_newer(&observed, &old));
    assert!(!observed_data_usage_is_newer(&observed, &new), "the publication fence still advances");

    let (mut selected, _) = select_admin_data_usage_snapshot(new.clone(), true, Some(observed.clone()));
    assert!(selected.buckets_usage.is_empty());
    assert!(selected.bucket_sizes.is_empty());
    assert!(selected.is_valid_partial_snapshot());
    let mut recreated = selected.clone();
    let different_id = uuid::Uuid::from_u128(8);
    assert_eq!(
        recreated.project_bucket_observations_for_admin(&HashMap::from([(bucket.to_owned(), different_id.to_string())])),
        0
    );
    assert_eq!(
        selected.project_bucket_observations_for_admin(&HashMap::from([(bucket.to_owned(), id.to_string())])),
        1
    );
    assert_eq!(selected.buckets_usage[bucket].size, 250);
    assert_eq!(selected.buckets_usage[bucket].usage_value_state, Some(BucketUsageValueState::Observed));
    assert!(!selected.is_complete_bucket_usage_snapshot());

    let mut nonempty = new.clone();
    nonempty.buckets_usage = observed.buckets_usage.clone();
    for other in [
        nonempty,
        DataUsageInfo::bootstrap_marker(start + Duration::from_secs(1), Some(3)),
    ] {
        let (selected, _) = select_admin_data_usage_snapshot(other.clone(), true, Some(observed.clone()));
        assert_eq!(selected, other);
    }
    let rebuilt = DataUsageInfo {
        usage_snapshot_rebuild_generation: Some(uuid::Uuid::from_u128(17).to_string()),
        ..new.clone()
    };
    assert_eq!(select_admin_data_usage_snapshot(rebuilt.clone(), true, Some(observed.clone())).0, rebuilt);
    let mut same_generation = observed.clone();
    same_generation.usage_snapshot_rebuild_generation = rebuilt.usage_snapshot_rebuild_generation.clone();
    assert!(
        select_admin_data_usage_snapshot(rebuilt, true, Some(same_generation))
            .0
            .is_valid_partial_snapshot()
    );
    assert_eq!(select_admin_data_usage_snapshot(new.clone(), false, Some(observed)).0, new);
}

#[tokio::test]
#[serial]
async fn unshaded_bucket_walk_supersedes_only_prior_admin_mutations() {
    clear_usage_memory_cache_for_test().await;
    let bucket = "unshaded-bucket";
    let id = uuid::Uuid::from_u128(7);
    let mut root = companion_snapshot(bucket, id);
    let start = SystemTime::UNIX_EPOCH + Duration::from_secs(37);
    let observation = root.usage_snapshot_bucket_observations.get_mut(bucket).unwrap();
    observation.local_walk_started_at = Some(start);
    observation.sources[0].scanner_cycle = 9;
    observation.sources[0].started_plan = observation.sources[0].requested_plan;
    let incarnations = HashMap::from([(bucket.to_owned(), id.to_string())]);
    assert!(root.usage_snapshot_bucket_observations[bucket].matches_snapshot(&root, &id.to_string()));
    let starts = HashMap::from([(bucket.to_owned(), start)]);
    for (mutation, expected) in [
        (start - Duration::from_secs(1), 250),
        (start, 99),
        (start + Duration::from_secs(1), 99),
    ] {
        let mut local = cached_bucket_usage_now(BucketUsageInfo {
            size: 99,
            bucket_incarnation: Some(id.to_string()),
            ..Default::default()
        });
        local.authoritative = true;
        local.dirty = true;
        local.usage_updated_at = mutation;
        memory_cache().write().await.insert(bucket.to_owned(), local);
        let mut response = root.clone();
        assert_eq!(response.project_bucket_observations_for_admin(&incarnations), 1);
        apply_bucket_usage_memory_overlay_with_walks(&mut response, true, &starts).await;
        assert_eq!(response.buckets_usage[bucket].size, expected);
        assert_eq!(memory_cache().read().await[bucket].usage.size, 99, "admin projection cannot rebase quota");
    }
    clear_usage_memory_cache_for_test().await;
}

#[test]
fn companion_cannot_backfill_quota_and_projection_is_rejected_at_storage_boundaries() {
    let incarnation = uuid::Uuid::from_u128(31);
    let mut snapshot = companion_snapshot("bucket", incarnation);
    let mut canonical_quota = HashMap::new();
    backfill_degraded_baseline_from_observed(&mut canonical_quota, &snapshot);
    assert_eq!(canonical_quota.get("bucket"), Some(&100), "quota reads only the unchanged main map");
    assert_eq!(
        snapshot.project_bucket_observations_for_admin(&HashMap::from([("bucket".to_string(), incarnation.to_string())])),
        1
    );
    let mut accidental_quota = HashMap::new();
    backfill_degraded_baseline_from_observed(&mut accidental_quota, &snapshot);
    assert!(accidental_quota.is_empty());
    assert!(reject_display_only_usage(&snapshot).is_err());
    let wire = serde_json::to_vec(&snapshot).expect("admin response remains serializable");
    assert!(parse_usage_snapshot(&wire).is_err(), "a serialized response is not a persisted snapshot");
    assert_eq!(
        UsageSnapshot::new(snapshot, false).bucket_usage_certification("bucket", incarnation),
        BucketUsageStatus::Unavailable(BucketUsageUnavailableReason::InvalidSnapshotProof)
    );
}

#[test]
fn companion_only_observed_snapshot_does_not_create_a_legacy_quota_baseline() {
    let incarnation = uuid::Uuid::from_u128(31);
    let mut snapshot = companion_snapshot("bucket", incarnation);
    snapshot.buckets_usage.clear();
    snapshot.bucket_sizes.clear();
    snapshot.buckets_count = 0;
    snapshot.calculate_totals();
    snapshot.usage_snapshot_complete = false;
    snapshot.usage_snapshot_partial = true;
    snapshot.usage_snapshot_observational = true;
    snapshot.usage_snapshot_set_states[0].complete = false;
    let decoded = parse_usage_snapshot(&serde_json::to_vec(&snapshot).expect("encode companion-only snapshot"))
        .expect("read valid partial snapshot");
    assert!(decoded.is_valid_partial_snapshot());
    let mut baseline = HashMap::new();
    backfill_degraded_baseline_from_observed(&mut baseline, &decoded);
    assert!(baseline.is_empty(), "unknown usage must not become either zero or mixed quota usage");
    println!(
        "usage_assertion: {}",
        serde_json::json!({
            "case_id": "USAGE-08", "assertion_id": "USAGE-08-A02", "status": "PASS",
            "evidence": {"primary_buckets": decoded.buckets_usage.len(), "legacy_bucket_sizes": decoded.bucket_sizes.len(), "quota_baseline_buckets": baseline.len(), "companion_buckets": decoded.usage_snapshot_bucket_observations.len(), "partial": decoded.is_valid_partial_snapshot()}
        })
    );
    println!(
        "usage_cleanup: {}",
        serde_json::json!({"case_id": "USAGE-08", "status": "PASS", "scope": "process-local"})
    );
}

#[tokio::test]
async fn namespace_cleanup_preserves_the_observation_of_an_unrelated_bucket() {
    let bucket = "pending-bucket";
    let incarnation = uuid::Uuid::from_u128(31);
    let original = companion_snapshot(bucket, incarnation);
    let observation = &original.usage_snapshot_bucket_observations[bucket];
    let store = UsageCasStore::default();
    store.state.lock().await.object = Some((serde_json::to_vec(&original).expect("encode usage root"), 1));

    remove_bucket_usage_from_object_with_retries(&store, DATA_USAGE_OBJ_NAME_PATH.as_str(), "new-bucket", 0, None, None)
        .await
        .expect("fence the new bucket's namespace");
    let (mut saved, _) = load_data_usage_for_bucket_removal(&store, DATA_USAGE_OBJ_NAME_PATH.as_str())
        .await
        .expect("read updated usage root")
        .expect("usage root remains present");

    assert!(saved.last_update > original.last_update);
    assert_eq!(saved.scanner_cycle, original.scanner_cycle);
    assert_eq!(saved.scanner_epoch, original.scanner_epoch);
    assert_eq!(saved.buckets_usage[bucket], original.buckets_usage[bucket]);
    let retained = &saved.usage_snapshot_bucket_observations[bucket];
    assert_eq!(retained.completed_at, observation.completed_at);
    assert_eq!(retained.sources, observation.sources);
    assert_eq!(
        saved.project_bucket_observations_for_admin(&HashMap::from([(bucket.to_string(), incarnation.to_string())])),
        1
    );
    assert_eq!(saved.buckets_usage[bucket].size, observation.usage.size);
    assert!(!saved.buckets_usage.contains_key("new-bucket"));
}

#[test]
fn namespace_cleanup_cannot_make_a_mismatched_observation_current() {
    let bucket = "pending-bucket";
    let incarnation = uuid::Uuid::from_u128(31);
    let mut snapshot = companion_snapshot(bucket, incarnation);
    let future = SystemTime::now() + Duration::from_secs(3600);
    snapshot.last_update = Some(future);
    let next = future + USAGE_REVISION_STEP;
    assert!(next > future);
    snapshot
        .usage_snapshot_bucket_observations
        .get_mut(bucket)
        .expect("test observation")
        .snapshot_identity
        .last_update = Some(next);

    advance_data_usage_last_update(&mut snapshot);

    assert_eq!(snapshot.last_update, Some(next));
    assert_eq!(
        snapshot.project_bucket_observations_for_admin(&HashMap::from([(bucket.to_string(), incarnation.to_string())])),
        0
    );
    assert_eq!(snapshot.buckets_usage[bucket].size, 100);
}

#[test]
fn bucket_removal_discards_companions_even_without_a_canonical_entry() {
    let mut snapshot = companion_snapshot("bucket", uuid::Uuid::from_u128(31));
    snapshot.buckets_usage.clear();
    snapshot.bucket_sizes.clear();
    assert!(data_usage_contains_bucket(&snapshot, "bucket"));
    assert!(remove_bucket_usage_from_info(&mut snapshot, "bucket"));
    assert!(!data_usage_contains_bucket(&snapshot, "bucket"));
    assert!(snapshot.usage_snapshot_bucket_observations.is_empty());
}

#[test]
fn partial_selection_replaces_value_provenance_together() {
    let incarnation = uuid::Uuid::from_u128(31);
    let authoritative = companion_snapshot("bucket", incarnation);
    let mut observed = authoritative.clone();
    observed.usage_snapshot_authoritative_baseline = Some(authoritative.snapshot_identity());
    observed.scanner_cycle = Some(10);
    observed.last_update = Some(SystemTime::UNIX_EPOCH + Duration::from_secs(60));
    observed.usage_snapshot_complete = false;
    observed.usage_snapshot_partial = true;
    observed.usage_snapshot_observational = true;
    observed.usage_snapshot_bucket_observations.clear();
    let usage = observed.buckets_usage.get_mut("bucket").expect("observed main bucket");
    usage.size = 175;
    usage.mark_observed();
    let (selected, _) = select_admin_data_usage_snapshot(authoritative, true, Some(observed));
    assert_eq!(selected.buckets_usage["bucket"].size, 175);
    assert_eq!(selected.buckets_usage["bucket"].usage_value_state, Some(BucketUsageValueState::Observed));
    assert_eq!(selected.buckets_usage["bucket"].usage_certification, None);
    assert!(
        selected.usage_snapshot_bucket_observations.is_empty(),
        "old root companions cannot cross a baseline change"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn companion_admin_cache_isolated_from_quota_memory_and_persistence() {
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;

    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let bucket = "usage-companion";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket for incarnation validation");
    let incarnation = store
        .bucket_incarnation_id_from_disk(bucket)
        .await
        .expect("trusted incarnation");
    let canonical = companion_snapshot(bucket, incarnation);
    let bytes = serde_json::to_vec(&canonical).expect("encode canonical root with companion");
    save_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str(), bytes.clone())
        .await
        .expect("save canonical root");
    clear_usage_memory_cache_for_test().await;
    invalidate_data_usage_snapshot_cache().await;
    let mut samples = Vec::new();
    let mut rejected_writes = 0;
    for _ in 0..2 {
        let response = load_admin_data_usage_from_backend_cached(store.clone())
            .await
            .expect("read admin cache");
        assert_eq!(response.buckets_usage[bucket].size, 250);
        assert!(response.usage_snapshot_admin_projection);
        replace_bucket_usage_memory_from_info(&response).await;
        assert!(memory_cache().read().await.is_empty(), "response cannot seed quota memory");
        let admin_bytes = response.buckets_usage[bucket].size;
        let rejected = store_data_usage_in_backend(response, store.clone()).await.is_err();
        assert!(rejected);
        rejected_writes += usize::from(rejected);
        let quota = load_data_usage_from_backend_cached(store.clone())
            .await
            .expect("read independent quota cache");
        assert_eq!(quota.buckets_usage[bucket].size, 100);
        assert!(!quota.usage_snapshot_admin_projection);
        samples.push((admin_bytes, quota.buckets_usage[bucket].size));
        invalidate_data_usage_snapshot_cache().await;
    }
    let persisted = read_config(store, DATA_USAGE_OBJ_NAME_PATH.as_str())
        .await
        .expect("read unchanged canonical root");
    assert_eq!(persisted, bytes);
    println!(
        "usage_assertion: {}",
        serde_json::json!({
            "case_id": "USAGE-18", "assertion_id": "USAGE-18-A03", "status": "PASS",
            "evidence": {"admin_and_quota_byte_samples": samples, "rejected_projected_writes": rejected_writes, "quota_memory_entries": memory_cache().read().await.len(), "persisted_canonical_unchanged": persisted == bytes}
        })
    );
    let paths = _dirs.iter().map(|dir| dir.path().to_path_buf()).collect::<Vec<_>>();
    drop(_dirs);
    assert!(paths.iter().all(|path| !path.exists()));
    println!(
        "usage_cleanup: {}",
        serde_json::json!({"case_id": "USAGE-18", "status": "PASS", "fixtures_removed": paths.iter().all(|path| !path.exists())})
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn blocked_companion_identity_stays_unknown_without_delaying_healthy_buckets() {
    use crate::bucket::metadata_sys::{
        acquire_metadata_transaction_guard, init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks,
    };
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;

    // Admin reads also feed spawned metrics collectors across crate boundaries.
    fn assert_send<T: Send>(future: T) -> T {
        future
    }

    let (dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let blocked = "usage-blocked-identity";
    let healthy = "usage-healthy-identity";
    let mut snapshots = Vec::new();
    for bucket in [blocked, healthy] {
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create companion identity fixture");
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("real incarnation");
        snapshots.push(companion_snapshot(bucket, incarnation));
    }
    let mut canonical = snapshots.remove(0);
    let other = snapshots.remove(0);
    canonical.buckets_usage.extend(other.buckets_usage);
    canonical.bucket_sizes.extend(other.bucket_sizes);
    canonical
        .usage_snapshot_bucket_observations
        .extend(other.usage_snapshot_bucket_observations);
    canonical.usage_snapshot_pending_buckets.push(healthy.to_string());
    canonical.usage_snapshot_pending_bucket_count = 2;
    canonical.buckets_count = 2;
    canonical.calculate_totals();
    let completed_at = canonical.usage_snapshot_bucket_observations[healthy].completed_at;
    let certificate = canonical.buckets_usage[healthy]
        .usage_certification
        .expect("persisted certificate");
    save_config(
        store.clone(),
        DATA_USAGE_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&canonical).expect("encode both canonical values and companions"),
    )
    .await
    .expect("persist usage fixture");
    invalidate_data_usage_snapshot_cache().await;
    let blocked_guard = acquire_metadata_transaction_guard(
        store.clone(),
        blocked,
        "admin_identity_timeout_test",
        rustfs_lock::LockType::Exclusive,
    )
    .await
    .expect("hold the real bucket metadata writer lock");
    let collected_at = SystemTime::now();
    assert!(collected_at > completed_at && completed_at > certificate.certified_at);
    let response = tokio::time::timeout(
        ADMIN_USAGE_INCARNATION_TIMEOUT + Duration::from_secs(3),
        assert_send(load_admin_data_usage_from_backend_cached(store.clone())),
    )
    .await
    .expect("optional projection must return before the blocked metadata lock's long timeout")
    .expect("canonical admin response stays available");
    assert!(
        !response.buckets_usage.contains_key(blocked),
        "an unavailable current identity cannot bind the canonical value"
    );
    assert!(!response.bucket_sizes.contains_key(blocked));
    assert!(!response.usage_snapshot_bucket_observations.contains_key(blocked));
    assert_eq!(response.usage_snapshot_bucket_observations[healthy].completed_at, completed_at);
    assert!(response.buckets_usage[healthy].usage_certification.is_none());
    assert_eq!(response.buckets_usage[healthy].size, 250);
    assert_eq!(response.buckets_usage[healthy].usage_value_state, Some(BucketUsageValueState::Observed));
    assert!(response.usage_snapshot_admin_projection);
    assert!(ADMIN_DATA_USAGE_SNAPSHOT_REFRESH.try_lock().is_ok());
    drop(blocked_guard);
    let recovered = load_admin_data_usage_from_backend_cached(store.clone())
        .await
        .expect("refresh after lock recovery");
    assert_eq!(
        recovered.buckets_usage[blocked].size, 250,
        "unavailable identity can recover on a cache hit"
    );
    assert_eq!(recovered.buckets_usage[healthy].size, 250);
    for bucket in [blocked, healthy] {
        assert_eq!(recovered.usage_snapshot_bucket_observations[bucket].completed_at, completed_at);
        assert!(recovered.buckets_usage[bucket].usage_certification.is_none());
    }
    let quota = load_data_usage_from_backend_cached(store)
        .await
        .expect("separate canonical quota read");
    assert_eq!(quota.buckets_usage[blocked].size, 100);
    assert_eq!(quota.buckets_usage[healthy].size, 100);
    for bucket in [blocked, healthy] {
        assert_eq!(quota.buckets_usage[bucket].usage_certification, Some(certificate));
    }
    let evidence = serde_json::json!({
        "collection_started_at": collected_at, "persisted_observation_at": completed_at,
        "retained_certificate_at": certificate.certified_at, "blocked_bucket_unknown": true,
    });
    let paths: Vec<_> = dirs.iter().map(|dir| dir.path().to_path_buf()).collect();
    for dir in dirs {
        dir.close().expect("remove collector timeout fixture");
    }
    assert!(paths.iter().all(|path| !path.exists()));
    println!(
        "usage_assertion: {}",
        serde_json::json!({"case_id":"USAGE-18","assertion_id":"USAGE-18-A02","status":"PASS","evidence":evidence})
    );
    println!("usage_cleanup: {}", serde_json::json!({"case_id":"USAGE-18","status":"PASS"}));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn cached_canonical_admin_usage_rechecks_current_identity_without_peer_invalidation() {
    use crate::bucket::metadata::{load_bucket_incarnation, save_bucket_incarnation};
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;

    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let bucket = "usage-recreated-cache";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create identity fixture");
    let old_identity = store
        .bucket_incarnation_id_from_disk(bucket)
        .await
        .expect("original identity");
    let mut canonical = companion_snapshot(bucket, old_identity);
    canonical.usage_snapshot_bucket_observations.clear();
    canonical.usage_snapshot_converged = Some(true);
    canonical.usage_snapshot_pending_buckets.clear();
    canonical.usage_snapshot_pending_bucket_count = 0;
    canonical
        .buckets_usage
        .get_mut(bucket)
        .expect("canonical bucket")
        .objects_count = 107;
    canonical.calculate_totals();
    let original_bytes = serde_json::to_vec(&canonical).expect("encode canonical old bucket");
    save_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str(), original_bytes.clone())
        .await
        .expect("persist canonical root");
    invalidate_data_usage_snapshot_cache().await;
    let first = load_admin_data_usage_from_backend_cached(store.clone())
        .await
        .expect("prime raw admin cache");
    assert_eq!(first.buckets_usage[bucket].objects_count, 107);
    assert!(first.is_complete_bucket_usage_snapshot());
    let cache_generation = admin_data_usage_snapshot_generation();
    let new_identity = uuid::Uuid::new_v4();
    // Simulate the storage-owned identity changing on another node while this
    // process has not received its invalidation notice. Do not clear the cache.
    save_bucket_incarnation(store.clone(), bucket, new_identity)
        .await
        .expect("publish changed disk identity");
    assert_eq!(
        load_bucket_incarnation(store.clone(), bucket)
            .await
            .expect("read new sidecar"),
        Some(new_identity)
    );
    let second = load_admin_data_usage_from_backend_cached(store.clone())
        .await
        .expect("read raw cache with fresh identity");
    assert_eq!(admin_data_usage_snapshot_generation(), cache_generation);
    assert!(
        !second.buckets_usage.contains_key(bucket),
        "same name cannot retain the predecessor's 107"
    );
    assert!(!second.bucket_sizes.contains_key(bucket));
    assert_eq!(second.usage_snapshot_converged, Some(false));
    assert!(second.usage_snapshot_admin_projection);
    assert!(reject_display_only_usage(&second).is_err());
    assert!(parse_usage_snapshot(&serde_json::to_vec(&second).expect("encode display response")).is_err());
    assert_eq!(
        UsageSnapshot::new(second, false).bucket_usage_certification(bucket, new_identity),
        BucketUsageStatus::Unavailable(BucketUsageUnavailableReason::InvalidSnapshotProof)
    );
    let quota = load_data_usage_from_backend_cached(store.clone())
        .await
        .expect("independent quota baseline");
    assert_eq!(quota.buckets_usage[bucket].objects_count, 107);
    assert_eq!(
        read_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str())
            .await
            .expect("unchanged persisted root"),
        original_bytes
    );
    // Rebinding a cached raw baseline is transient: recovery does not need to
    // reload or permanently blank a healthy bucket's statistics.
    save_bucket_incarnation(store.clone(), bucket, old_identity)
        .await
        .expect("restore fixture identity");
    let recovered = load_admin_data_usage_from_backend_cached(store)
        .await
        .expect("recover on another cache hit");
    assert_eq!(recovered.buckets_usage[bucket].objects_count, 107);
    assert!(recovered.is_complete_bucket_usage_snapshot());
    assert_eq!(admin_data_usage_snapshot_generation(), cache_generation);
    invalidate_data_usage_snapshot_cache().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn admin_memory_overlay_requires_a_measured_scanner_baseline() {
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;

    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    assert!(!runtime_sources::setup_is_dist_erasure().await);
    let bucket = "usage-unmeasured-overlay";
    store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
    let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.unwrap();
    let mut baseline = data_usage_info_for_test(bucket, 1, 100, SystemTime::UNIX_EPOCH);
    let usage = baseline.buckets_usage.get_mut(bucket).unwrap();
    usage.bucket_incarnation = Some(incarnation.to_string());
    let memory_usage = BucketUsageInfo {
        size: 150,
        ..usage.clone()
    };
    clear_usage_memory_cache_for_test().await;
    replace_bucket_usage_memory_from_authoritative(bucket, memory_usage, SystemTime::now()).await;

    // A missing snapshot and a mismatched bucket count both leave usage unknown.
    for (buckets_count, expected_size) in [(None, None), (Some(2), None), (Some(1), Some(150))] {
        if let Some(count) = buckets_count {
            baseline.buckets_count = count;
            save_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str(), serde_json::to_vec(&baseline).unwrap())
                .await
                .unwrap();
        }
        invalidate_data_usage_snapshot_cache().await;
        let response = load_admin_data_usage_with_memory_overlay(store.clone()).await.unwrap();
        assert_eq!(
            response.buckets_usage.get(bucket).map(|usage| usage.size),
            expected_size,
            "baseline count {buckets_count:?}"
        );
        assert_eq!(response.bucket_sizes.get(bucket).copied(), expected_size);
        assert_eq!(response.objects_total_size, expected_size.unwrap_or_default());
        assert_eq!(response.usage_snapshot_admin_projection, expected_size.is_some());
        assert!(!response.is_complete_bucket_usage_snapshot());
        assert!(!response.is_valid_partial_snapshot());
    }
    clear_usage_memory_cache_for_test().await;
    invalidate_data_usage_snapshot_cache().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn admin_identity_filter_does_not_validate_an_unmeasured_partial_snapshot() {
    use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
    use crate::config::com::save_config;

    let (_dirs, store) = isolated_store_over_temp_disks().await;
    let current = "usage-partial-current";
    let stale = "usage-partial-stale";
    let mut baseline = data_usage_info_for_test(current, 5, 100, SystemTime::UNIX_EPOCH);
    baseline.buckets_usage.insert(
        stale.to_owned(),
        BucketUsageInfo {
            size: 200,
            objects_count: 10,
            ..Default::default()
        },
    );
    baseline.bucket_sizes.insert(stale.to_owned(), 200);
    baseline.buckets_count = 2;
    baseline.calculate_totals();
    baseline.usage_snapshot_complete = false;
    baseline.usage_snapshot_partial = true;
    baseline.usage_snapshot_converged = Some(false);
    baseline.scanner_epoch = Some(2);
    baseline.scanner_cycle = Some(9);
    baseline.usage_snapshot_set_states = vec![DataUsageSnapshotSetState {
        scanner_epoch: baseline.scanner_epoch,
        scanner_cycle: baseline.scanner_cycle,
        scan_plan_digest: Some([1; 32]),
        ..Default::default()
    }];
    bind_admin_usage_test_identities(&store, &mut baseline).await;
    let current_incarnation = baseline.buckets_usage[current].bucket_incarnation.clone();
    assert_ne!(current_incarnation, baseline.buckets_usage[stale].bucket_incarnation);
    baseline
        .buckets_usage
        .get_mut(stale)
        .expect("stale bucket fixture")
        .bucket_incarnation = current_incarnation;

    for (case, snapshot, expected_size) in [
        (
            "missing set provenance",
            DataUsageInfo {
                usage_snapshot_set_states: Vec::new(),
                ..baseline.clone()
            },
            None,
        ),
        (
            "mismatched bucket count",
            DataUsageInfo {
                buckets_count: 3,
                ..baseline.clone()
            },
            None,
        ),
        ("valid partial snapshot", baseline, Some(100)),
    ] {
        save_config(
            store.clone(),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            serde_json::to_vec(&snapshot).expect("encode partial snapshot"),
        )
        .await
        .expect("persist partial snapshot");
        invalidate_admin_data_usage_snapshot_cache().await;

        let response = load_admin_data_usage_from_backend_cached(store.clone())
            .await
            .expect("load admin usage through the identity filter");
        assert_eq!(response.buckets_usage.get(current).map(|usage| usage.size), expected_size, "{case}");
        assert_eq!(response.bucket_sizes.get(current).copied(), expected_size, "{case}");
        assert!(!response.buckets_usage.contains_key(stale), "{case}");
        assert!(!response.bucket_sizes.contains_key(stale), "{case}");
        assert_eq!(response.objects_total_size, expected_size.unwrap_or_default(), "{case}");
        assert_eq!(response.usage_snapshot_admin_projection, expected_size.is_some(), "{case}");
    }
    invalidate_admin_data_usage_snapshot_cache().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn admin_memory_overlay_cannot_reintroduce_a_predecessor_identity() {
    use crate::bucket::metadata::save_bucket_incarnation;
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;

    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let bucket = "usage-recreated-overlay";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create overlay identity fixture");
    let old_identity = store
        .bucket_incarnation_id_from_disk(bucket)
        .await
        .expect("original identity");
    let mut canonical = companion_snapshot(bucket, old_identity);
    canonical.usage_snapshot_bucket_observations.clear();
    save_config(
        store.clone(),
        DATA_USAGE_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&canonical).expect("encode canonical root"),
    )
    .await
    .expect("persist overlay fixture");
    invalidate_data_usage_snapshot_cache().await;
    let cached_usage = canonical.buckets_usage[bucket].clone();
    replace_bucket_usage_memory_from_authoritative(bucket, cached_usage, SystemTime::now()).await;
    let new_identity = uuid::Uuid::new_v4();
    save_bucket_incarnation(store.clone(), bucket, new_identity)
        .await
        .expect("publish a replacement identity");
    let response = load_admin_data_usage_with_memory_overlay(store.clone())
        .await
        .expect("project after memory overlay");
    assert!(!response.buckets_usage.contains_key(bucket));
    assert_eq!(response.usage_snapshot_converged, Some(false));
    assert!(response.usage_snapshot_admin_projection);
    clear_usage_memory_cache_for_test().await;
    invalidate_data_usage_snapshot_cache().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn admin_overlay_flags_only_change_keeps_identity_bound_cold_usage() {
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;

    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    assert!(
        !runtime_sources::setup_is_dist_erasure().await,
        "exercise the production single-process overlay"
    );
    let cold = "usage-overlay-cold";
    let unverified = "usage-overlay-unverified";
    for bucket in [cold, unverified] {
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create overlay fixture bucket");
    }
    let identity = store
        .bucket_incarnation_id_from_disk(cold)
        .await
        .expect("cold bucket identity");
    let mut canonical = companion_snapshot(cold, identity);
    canonical.usage_snapshot_bucket_observations.clear();
    canonical.usage_snapshot_converged = Some(true);
    save_config(
        store.clone(),
        DATA_USAGE_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&canonical).expect("encode cold canonical value"),
    )
    .await
    .expect("persist cold baseline");
    clear_usage_memory_cache_for_test().await;
    invalidate_data_usage_snapshot_cache().await;
    memory_cache().write().await.insert(
        unverified.to_string(),
        cached_bucket_usage_from_backend(BucketUsageInfo::default(), SystemTime::UNIX_EPOCH, false),
    );
    record_bucket_object_write_memory(unverified, None, 42).await;
    {
        let cache = memory_cache().read().await;
        assert!(cache[unverified].dirty);
        assert!(!cache[unverified].authoritative);
    }
    let response = load_admin_data_usage_with_memory_overlay(store)
        .await
        .expect("identity-filtered flags-only overlay");
    assert_eq!(response.buckets_usage[cold].size, 100);
    assert_eq!(response.objects_total_size, 100);
    assert_eq!(response.bucket_sizes[cold], 100);
    assert!(!response.buckets_usage.contains_key(unverified));
    assert!(response.usage_snapshot_admin_projection);
    assert_eq!(response.usage_snapshot_converged, Some(false));
    assert!(!response.is_complete_bucket_usage_snapshot());
    assert!(!response.is_valid_partial_snapshot());
    clear_usage_memory_cache_for_test().await;
    invalidate_data_usage_snapshot_cache().await;
}

#[tokio::test]
#[serial]
async fn stalled_admin_refresh_uses_only_a_still_valid_cached_generation() {
    use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
    let (_dirs, store) = isolated_store_over_temp_disks().await;
    invalidate_data_usage_snapshot_cache().await;
    let original = data_usage_info_for_test("existing", 3, 42, SystemTime::UNIX_EPOCH);
    *admin_data_usage_snapshot_cache().write().await = Some(CachedDataUsageSnapshot {
        snapshot: Some(UsageSnapshot::new(original.clone(), false)),
        last_load_failed: false,
        loaded_at: tokio::time::Instant::now() - Duration::from_secs(DATA_USAGE_CACHE_TTL_SECS),
        degraded_baseline: HashMap::new(),
    });
    let _held = ADMIN_DATA_USAGE_SNAPSHOT_REFRESH.lock().await;
    assert_eq!(
        load_admin_data_usage_snapshot_cached(store.clone())
            .await
            .expect("retain the original as-of"),
        (original, None)
    );
    admin_data_usage_snapshot_cache()
        .write()
        .await
        .as_mut()
        .expect("cached snapshot")
        .loaded_at -= Duration::from_secs(DATA_USAGE_CACHE_TTL_SECS);
    assert!(
        matches!(load_admin_data_usage_snapshot_cached(store.clone()).await, Err(Error::Io(io)) if io.kind() == std::io::ErrorKind::TimedOut)
    );
    invalidate_data_usage_snapshot_cache().await;
    let err = load_admin_data_usage_snapshot_cached(store)
        .await
        .expect_err("a retired snapshot cannot be returned");
    assert!(matches!(err, Error::Io(io) if io.kind() == std::io::ErrorKind::TimedOut));
}

#[tokio::test]
#[serial]
async fn default_admin_usage_on_bootstrap_retains_prior_and_new_certified_buckets_alongside_mixed_observation() {
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;
    use sha2::{Digest, Sha256};

    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    clear_usage_memory_cache_for_test().await;
    invalidate_data_usage_snapshot_cache().await;

    let cold_prior = "cold-prior-bucket";
    let cold_new = "cold-new-bucket";
    let hot_mixed = "hot-mixed-bucket";
    let partial_unfinished = "partial-unfinished-bucket";
    let mut incarnations = HashMap::new();
    for name in [cold_prior, cold_new, hot_mixed, partial_unfinished] {
        store.make_bucket(name, &MakeBucketOptions::default()).await.unwrap();
        let id = store.bucket_incarnation_id_from_disk(name).await.unwrap();
        incarnations.insert(name.to_string(), id.to_string());
    }

    let t0 = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
    let baseline = DataUsageInfo {
        last_update: Some(t0),
        scanner_epoch: Some(1),
        usage_snapshot_initial_bootstrap: true,
        usage_snapshot_bootstrap_pending: true,
        usage_snapshot_initial_view_version: Some(1),
        usage_snapshot_converged: Some(false),
        ..Default::default()
    };
    assert!(baseline.has_usage_bootstrap_marker_shape());
    save_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str(), serde_json::to_vec(&baseline).unwrap())
        .await
        .unwrap();

    let mut sources = Vec::new();
    for set in store.all_set_disks() {
        let disks = &set.format.erasure.sets[set.set_index];
        let mut digest = Sha256::new();
        digest.update(set.format.id.as_bytes());
        for disk in disks {
            digest.update(disk.as_bytes());
        }
        sources.push(rustfs_data_usage::CertifiedBucketsSource {
            pool_index: set.pool_index as u64,
            set_index: set.set_index as u64,
            layout: digest.finalize().into(),
        });
    }
    sources.sort_by_key(|s| (s.pool_index, s.set_index));
    let movement = store.scanner_durable_data_movement_generation().await.unwrap();

    let mut prior_row = BucketUsageInfo {
        bucket_incarnation: Some(incarnations[cold_prior].clone()),
        objects_count: 4,
        versions_count: 4,
        size: 40,
        ..Default::default()
    };
    prior_row.certify(BucketUsageCertification {
        epoch: 1,
        cycle: 1,
        certified_at: t0 + Duration::from_secs(10),
    });
    let mut new_row = BucketUsageInfo {
        bucket_incarnation: Some(incarnations[cold_new].clone()),
        objects_count: 7,
        versions_count: 7,
        size: 70,
        ..Default::default()
    };
    new_row.certify(BucketUsageCertification {
        epoch: 1,
        cycle: 2,
        certified_at: t0 + Duration::from_secs(20),
    });
    let certified_sidecar = DataUsageInfo {
        last_update: Some(t0 + Duration::from_secs(20)),
        scanner_epoch: Some(1),
        scanner_cycle: Some(2),
        buckets_count: 2,
        bucket_sizes: HashMap::from([(cold_prior.into(), 40), (cold_new.into(), 70)]),
        buckets_usage: HashMap::from([(cold_prior.into(), prior_row), (cold_new.into(), new_row)]),
        objects_total_count: 11,
        versions_total_count: 11,
        objects_total_size: 110,
        usage_snapshot_partial: true,
        usage_snapshot_observational: false,
        usage_snapshot_converged: Some(false),
        usage_snapshot_authoritative_baseline: Some(baseline.snapshot_identity()),
        usage_snapshot_certified_buckets: Some(rustfs_data_usage::CertifiedBucketsScope {
            version: 1,
            baseline: baseline.snapshot_identity(),
            baseline_initial_bootstrap: true,
            baseline_bootstrap_pending: true,
            baseline_rebuild_generation: None,
            movement_generation: movement,
            sources: sources.clone(),
            bucket_incarnations: HashMap::from([
                (cold_prior.into(), incarnations[cold_prior].clone()),
                (cold_new.into(), incarnations[cold_new].clone()),
            ]),
        }),
        ..Default::default()
    };
    assert!(certified_sidecar.is_certified_buckets_snapshot());
    let certified_path = format!("buckets/{}", rustfs_data_usage::DATA_USAGE_CERTIFIED_BUCKETS_OBJECT_NAME);
    save_config(store.clone(), &certified_path, serde_json::to_vec(&certified_sidecar).unwrap())
        .await
        .unwrap();

    let completed_at = t0 + Duration::from_secs(25);
    let plan_digest = [9u8; 32];
    let set_states: Vec<DataUsageSnapshotSetState> = sources
        .iter()
        .map(|s| DataUsageSnapshotSetState {
            pool_index: s.pool_index,
            set_index: s.set_index,
            scanner_epoch: Some(1),
            scanner_cycle: Some(2),
            scan_plan_digest: Some(plan_digest),
            complete: false,
            tombstone: false,
            observation_only: true,
            segment_invalidation_proof: None,
        })
        .collect();
    let mut observed = DataUsageInfo {
        last_update: Some(completed_at),
        scanner_epoch: Some(1),
        scanner_cycle: Some(2),
        buckets_count: 1,
        bucket_sizes: HashMap::from([(partial_unfinished.into(), 999)]),
        buckets_usage: HashMap::from([(
            partial_unfinished.into(),
            BucketUsageInfo {
                bucket_incarnation: Some(incarnations[partial_unfinished].clone()),
                objects_count: 9,
                size: 999,
                ..Default::default()
            },
        )]),
        objects_total_count: 9,
        objects_total_size: 999,
        usage_snapshot_partial: true,
        usage_snapshot_observational: true,
        usage_snapshot_converged: Some(false),
        usage_snapshot_authoritative_baseline: Some(baseline.snapshot_identity()),
        usage_snapshot_set_states: set_states,
        ..Default::default()
    };
    let mut hot_usage = BucketUsageInfo {
        bucket_incarnation: Some(incarnations[hot_mixed].clone()),
        objects_count: 25,
        versions_count: 25,
        size: 250,
        ..Default::default()
    };
    hot_usage.mark_observed();
    observed.usage_snapshot_bucket_observations.insert(
        hot_mixed.to_string(),
        DataUsageBucketObservation {
            local_walk_started_at: None,
            version: DATA_USAGE_BUCKET_OBSERVATION_VERSION,
            usage: hot_usage,
            snapshot_identity: observed.snapshot_identity(),
            completed_at,
            sources: sources
                .iter()
                .map(|s| DataUsageBucketObservationSource {
                    pool_index: s.pool_index,
                    set_index: s.set_index,
                    bucket_incarnation: incarnations[hot_mixed].clone(),
                    scanner_epoch: 1,
                    scanner_cycle: 2,
                    scan_plan_digest: plan_digest,
                    started_plan: [2; 32],
                    requested_plan: [3; 32],
                    completed_at,
                })
                .collect(),
        },
    );
    save_config(
        store.clone(),
        DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&observed).unwrap(),
    )
    .await
    .unwrap();

    invalidate_data_usage_snapshot_cache().await;
    let admin = load_admin_data_usage_from_backend_cached(store.clone())
        .await
        .expect("default non-snapshot admin datausageinfo on bootstrap with both sidecars");
    assert!(admin.usage_snapshot_admin_projection);
    assert_eq!(
        admin.buckets_usage[cold_prior].usage_value_state,
        Some(BucketUsageValueState::Carried),
        "prior-cycle certified bucket must be retained as Carried"
    );
    assert_eq!(admin.buckets_usage[cold_prior].size, 40);
    assert_eq!(
        admin.buckets_usage[cold_new].usage_value_state,
        Some(BucketUsageValueState::Certified),
        "newly certified cold bucket must remain Certified rather than downgraded to Observed"
    );
    assert_eq!(admin.buckets_usage[cold_new].size, 70);
    assert_eq!(
        admin.buckets_usage[hot_mixed].usage_value_state,
        Some(BucketUsageValueState::Observed),
        "all-source hot bucket observation should still project on default admin view"
    );
    assert_eq!(admin.buckets_usage[hot_mixed].size, 250);
    assert!(
        !admin.buckets_usage.contains_key(partial_unfinished),
        "partial-set buckets_usage must never leak into bootstrap admin response"
    );
    assert_eq!(admin.objects_total_size, 40 + 70 + 250);

    // An invalid/unvalidated companion observation claiming a newer cycle for a
    // certified bucket must NEVER drop the certified row; and when the certified
    // sidecar advances ahead of `observed` (cycle 3 vs cycle 2), the response
    // reflects cycle 3 without cycle skew.
    let mut bad_cold_usage = BucketUsageInfo {
        bucket_incarnation: Some(incarnations[cold_prior].clone()),
        objects_count: 99,
        versions_count: 99,
        size: 990,
        ..Default::default()
    };
    bad_cold_usage.mark_observed();
    observed.usage_snapshot_bucket_observations.insert(
        cold_prior.to_string(),
        DataUsageBucketObservation {
            local_walk_started_at: None,
            version: DATA_USAGE_BUCKET_OBSERVATION_VERSION,
            usage: bad_cold_usage,
            // Mismatched scan_plan_digest forces `matches_snapshot` rejection
            // even though source cycle (99) > certified cycle (1).
            snapshot_identity: observed.snapshot_identity(),
            completed_at,
            sources: sources
                .iter()
                .map(|s| DataUsageBucketObservationSource {
                    pool_index: s.pool_index,
                    set_index: s.set_index,
                    bucket_incarnation: incarnations[cold_prior].clone(),
                    scanner_epoch: 1,
                    scanner_cycle: 99,
                    scan_plan_digest: [0xAA; 32],
                    started_plan: [2; 32],
                    requested_plan: [3; 32],
                    completed_at,
                })
                .collect(),
        },
    );
    let mut newer_certified = certified_sidecar.clone();
    newer_certified.scanner_cycle = Some(3);
    newer_certified.last_update = Some(t0 + Duration::from_secs(30));
    newer_certified
        .buckets_usage
        .get_mut(cold_new)
        .unwrap()
        .certify(BucketUsageCertification {
            epoch: 1,
            cycle: 3,
            certified_at: t0 + Duration::from_secs(30),
        });
    assert!(newer_certified.is_certified_buckets_snapshot());
    save_config(store.clone(), &certified_path, serde_json::to_vec(&newer_certified).unwrap())
        .await
        .unwrap();
    save_config(
        store.clone(),
        DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&observed).unwrap(),
    )
    .await
    .unwrap();
    invalidate_admin_data_usage_snapshot_cache().await;
    let skewed_admin = load_admin_data_usage_from_backend_cached(store.clone())
        .await
        .expect("bootstrap merge with invalid companion and newer certified cycle");
    assert_eq!(skewed_admin.scanner_cycle, Some(3), "certified sidecar cycle must not regress");
    assert_eq!(
        skewed_admin.buckets_usage[cold_prior].size, 40,
        "invalid companion observation must never cause certified bucket to vanish"
    );
    assert_eq!(
        skewed_admin.buckets_usage[cold_prior].usage_value_state,
        Some(BucketUsageValueState::Carried)
    );
    assert_eq!(
        skewed_admin.buckets_usage[cold_new].usage_value_state,
        Some(BucketUsageValueState::Certified)
    );
    assert_eq!(skewed_admin.buckets_usage[hot_mixed].size, 250);
    assert!(!skewed_admin.buckets_usage.contains_key(partial_unfinished));
    assert_eq!(skewed_admin.objects_total_size, 40 + 70 + 250);

    let quota_loaded = load_data_usage_from_backend_with_baseline(store.clone())
        .await
        .expect("quota baseline load");
    assert!(!quota_loaded.observed_unavailable);
    assert!(
        quota_loaded.degraded_baseline.is_empty(),
        "observation_only / partial-set observed snapshot must never backfill degraded quota baseline"
    );

    // Keep the same bootstrap, certified rows and observed values. Once every
    // live set contributes, both consumers must accept the previously hidden row.
    for state in &mut observed.usage_snapshot_set_states {
        state.observation_only = false;
        state.complete = true;
    }
    assert!(observed.is_valid_partial_snapshot());
    save_config(
        store.clone(),
        DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&observed).expect("encode fully covered observation"),
    )
    .await
    .expect("persist fully covered observation");
    invalidate_admin_data_usage_snapshot_cache().await;
    let covered_admin = load_admin_data_usage_from_backend_cached(store.clone())
        .await
        .expect("bootstrap projection with all live sets contributing");
    assert_eq!(covered_admin.buckets_usage[partial_unfinished].size, 999);
    assert_eq!(covered_admin.buckets_usage[cold_prior].size, 40);
    assert_eq!(covered_admin.buckets_usage[cold_new].size, 70);
    assert_eq!(covered_admin.objects_total_size, 40 + 70 + 250 + 999);
    let covered_quota = load_data_usage_from_backend_with_baseline(store.clone())
        .await
        .expect("quota baseline with all live sets contributing");
    assert_eq!(covered_quota.degraded_baseline, HashMap::from([(partial_unfinished.to_string(), 999)]));

    // Non-bootstrap partial snapshot carrying a certified/carried row must still
    // receive single-node authoritative memory overlay updates.
    let mut non_bootstrap_partial = companion_snapshot(cold_prior, uuid::Uuid::parse_str(&incarnations[cold_prior]).unwrap());
    non_bootstrap_partial.usage_snapshot_bucket_observations.clear();
    non_bootstrap_partial.usage_snapshot_complete = false;
    non_bootstrap_partial.usage_snapshot_partial = true;
    save_config(
        store.clone(),
        DATA_USAGE_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&non_bootstrap_partial).unwrap(),
    )
    .await
    .unwrap();
    save_config(
        store.clone(),
        DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&DataUsageInfo::default()).unwrap(),
    )
    .await
    .unwrap();
    let mut overlay_row = non_bootstrap_partial.buckets_usage[cold_prior].clone();
    overlay_row.size = 777;
    replace_bucket_usage_memory_from_authoritative(cold_prior, overlay_row, t0 + Duration::from_secs(120)).await;
    invalidate_admin_data_usage_snapshot_cache().await;
    let overlaid = load_admin_data_usage_with_memory_overlay(store)
        .await
        .expect("non-bootstrap partial snapshot with memory overlay");
    assert_eq!(
        overlaid.buckets_usage[cold_prior].size, 777,
        "non-bootstrap partial snapshot carrying certified rows must not suppress single-node memory overlay"
    );

    clear_usage_memory_cache_for_test().await;
    invalidate_data_usage_snapshot_cache().await;
    invalidate_admin_data_usage_snapshot_cache().await;
}

#[tokio::test]
#[serial]
async fn post_baseline_observation_only_companion_retains_certified_buckets_and_full_source_observations() {
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;

    let (dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    clear_usage_memory_cache_for_test().await;
    invalidate_data_usage_snapshot_cache().await;
    invalidate_admin_data_usage_snapshot_cache().await;

    let cold = "cold-base";
    let hot = "hot-obs";
    let partial = "partial-subset";
    let mut incarnations = HashMap::new();
    for name in [cold, hot, partial] {
        store.make_bucket(name, &MakeBucketOptions::default()).await.unwrap();
        let id = store.bucket_incarnation_id_from_disk(name).await.unwrap();
        incarnations.insert(name.to_string(), id.to_string());
    }
    let t0 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000);
    let plan = [7u8; 32];

    let mut cold_usage = BucketUsageInfo {
        bucket_incarnation: Some(incarnations[cold].clone()),
        objects_count: 4,
        versions_count: 4,
        size: 400,
        ..Default::default()
    };
    cold_usage.certify(BucketUsageCertification {
        epoch: 1,
        cycle: 1,
        certified_at: t0,
    });
    let set_states_base: Vec<DataUsageSnapshotSetState> = (0..2u64)
        .map(|set_index| DataUsageSnapshotSetState {
            pool_index: 0,
            set_index,
            scanner_epoch: Some(1),
            scanner_cycle: Some(1),
            scan_plan_digest: Some(plan),
            complete: true,
            tombstone: false,
            observation_only: false,
            segment_invalidation_proof: None,
        })
        .collect();
    let baseline = DataUsageInfo {
        last_update: Some(t0),
        scanner_epoch: Some(1),
        scanner_cycle: Some(1),
        buckets_count: 1,
        bucket_sizes: HashMap::from([(cold.into(), 400)]),
        buckets_usage: HashMap::from([(cold.into(), cold_usage)]),
        objects_total_count: 4,
        versions_total_count: 4,
        objects_total_size: 400,
        usage_snapshot_complete: true,
        usage_snapshot_converged: Some(true),
        usage_snapshot_set_states: set_states_base.clone(),
        ..Default::default()
    };
    save_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str(), serde_json::to_vec(&baseline).unwrap())
        .await
        .unwrap();

    // Cycle 2 produces a 2-set partial observation companion where live sets are
    // marked `observation_only = true` (as emitted on mixed cycles or
    // observation-only multi-set sweeps). Partial `buckets_usage` must be
    // discarded, while full-source `usage_snapshot_bucket_observations` must
    // be preserved alongside carried certified baseline buckets.
    let completed_at = t0 + Duration::from_secs(30);
    let set_states_obs: Vec<DataUsageSnapshotSetState> = set_states_base
        .iter()
        .map(|s| DataUsageSnapshotSetState {
            scanner_cycle: Some(2),
            complete: false,
            observation_only: true,
            ..s.clone()
        })
        .collect();
    let mut observed = DataUsageInfo {
        last_update: Some(completed_at),
        scanner_epoch: Some(1),
        scanner_cycle: Some(2),
        buckets_count: 1,
        bucket_sizes: HashMap::from([(partial.into(), 999)]),
        buckets_usage: HashMap::from([(
            partial.into(),
            BucketUsageInfo {
                bucket_incarnation: Some(incarnations[partial].clone()),
                objects_count: 9,
                size: 999,
                ..Default::default()
            },
        )]),
        objects_total_count: 9,
        objects_total_size: 999,
        usage_snapshot_partial: true,
        usage_snapshot_observational: true,
        usage_snapshot_converged: Some(false),
        usage_snapshot_authoritative_baseline: Some(baseline.snapshot_identity()),
        usage_snapshot_set_states: set_states_obs,
        ..Default::default()
    };
    let mut hot_usage = BucketUsageInfo {
        bucket_incarnation: Some(incarnations[hot].clone()),
        objects_count: 50,
        versions_count: 50,
        size: 5000,
        ..Default::default()
    };
    hot_usage.mark_observed();
    observed.usage_snapshot_bucket_observations.insert(
        hot.to_string(),
        DataUsageBucketObservation {
            local_walk_started_at: None,
            version: DATA_USAGE_BUCKET_OBSERVATION_VERSION,
            usage: hot_usage,
            snapshot_identity: observed.snapshot_identity(),
            completed_at,
            sources: set_states_base
                .iter()
                .map(|s| DataUsageBucketObservationSource {
                    pool_index: s.pool_index,
                    set_index: s.set_index,
                    bucket_incarnation: incarnations[hot].clone(),
                    scanner_epoch: 1,
                    scanner_cycle: 2,
                    scan_plan_digest: plan,
                    started_plan: [2; 32],
                    requested_plan: [3; 32],
                    completed_at,
                })
                .collect(),
        },
    );

    let assert_canonical_baseline_retained = |admin: &DataUsageInfo, label: &str| {
        assert!(
            admin.is_complete_bucket_usage_snapshot(),
            "{label}: canonical complete baseline must not be downgraded to partial/admin-projection"
        );
        assert_eq!(admin.usage_snapshot_converged, Some(true), "{label}: converged status");
        assert!(!admin.usage_snapshot_admin_projection, "{label}: admin_projection flag");
        assert!(!admin.usage_snapshot_partial, "{label}: partial flag");
        assert_eq!(admin.last_update, Some(t0), "{label}: original baseline timestamp");
        assert_eq!(admin.scanner_epoch, Some(1), "{label}: original baseline epoch");
        assert_eq!(admin.scanner_cycle, Some(1), "{label}: original baseline cycle");
        assert_eq!(admin.objects_total_count, 4, "{label}: original certified object total");
        assert_eq!(admin.objects_total_size, 400, "{label}: original certified size total");
        assert_eq!(admin.buckets_usage[cold].size, 400, "{label}: certified cold bucket size");
        assert_eq!(
            admin.buckets_usage[cold].usage_value_state,
            Some(BucketUsageValueState::Certified),
            "{label}: cold bucket must remain Certified (not Carried)"
        );
        assert!(
            !admin.buckets_usage.contains_key(hot),
            "{label}: rejected hot observation must stay absent"
        );
        assert!(
            !admin.buckets_usage.contains_key(partial),
            "{label}: partial-set buckets_usage must never leak"
        );
    };

    // Negative case 1 (multi-set missing coverage): matching root identity,
    // valid version, matching live incarnation, non-empty sources, but missing
    // set 1 of 2 live sets. Must retain the untouched canonical baseline.
    let mut missing_set_coverage = observed.clone();
    missing_set_coverage
        .usage_snapshot_bucket_observations
        .get_mut(hot)
        .unwrap()
        .sources
        .pop();
    save_config(
        store.clone(),
        DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&missing_set_coverage).unwrap(),
    )
    .await
    .unwrap();
    invalidate_data_usage_snapshot_cache().await;
    invalidate_admin_data_usage_snapshot_cache().await;
    let admin_missing = load_admin_data_usage_from_backend_cached(store.clone())
        .await
        .expect("missing-coverage companion should fall back to canonical baseline");
    assert_canonical_baseline_retained(&admin_missing, "multi-set missing coverage");

    // Negative case 2 (stale incarnation on cold load): full 2-set coverage and
    // matching root identity, but the observation is stamped with a superseded
    // bucket incarnation. Must retain the untouched canonical baseline.
    let stale_inc = uuid::Uuid::from_u128(0xDEAD_BEEF).to_string();
    let mut stale_obs = observed.clone();
    {
        let obs = stale_obs.usage_snapshot_bucket_observations.get_mut(hot).unwrap();
        obs.usage.bucket_incarnation = Some(stale_inc.clone());
        for src in &mut obs.sources {
            src.bucket_incarnation = stale_inc.clone();
        }
    }
    save_config(
        store.clone(),
        DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&stale_obs).unwrap(),
    )
    .await
    .unwrap();
    invalidate_data_usage_snapshot_cache().await;
    invalidate_admin_data_usage_snapshot_cache().await;
    let admin_stale = load_admin_data_usage_from_backend_cached(store.clone())
        .await
        .expect("stale-incarnation companion should fall back to canonical baseline");
    assert_canonical_baseline_retained(&admin_stale, "stale incarnation (cold load)");

    // Positive control: valid 2-set companion with current incarnation projects
    // full-source hot observation alongside carried cold baseline without
    // leaking `partial` or polluting the quota baseline.
    save_config(
        store.clone(),
        DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&observed).unwrap(),
    )
    .await
    .unwrap();

    invalidate_data_usage_snapshot_cache().await;
    invalidate_admin_data_usage_snapshot_cache().await;

    let admin = load_admin_data_usage_from_backend_cached(store.clone())
        .await
        .expect("post-baseline observation_only companion should project full-source observation");
    assert!(admin.usage_snapshot_admin_projection);
    assert!(!admin.is_complete_bucket_usage_snapshot());
    assert_eq!(admin.buckets_usage[cold].size, 400);
    assert_eq!(admin.buckets_usage[cold].usage_value_state, Some(BucketUsageValueState::Carried));
    assert_eq!(admin.buckets_usage[hot].size, 5000);
    assert_eq!(admin.buckets_usage[hot].usage_value_state, Some(BucketUsageValueState::Observed));
    assert!(
        !admin.buckets_usage.contains_key(partial),
        "partial-set buckets_usage must never leak over an authoritative baseline"
    );
    assert_eq!(admin.objects_total_size, 400 + 5000);

    // Stale incarnation on cache hit: recreating `hot` without invalidating
    // the admin snapshot cache must also restore the canonical baseline immediately.
    store.delete_bucket(hot, &Default::default()).await.unwrap();
    store.make_bucket(hot, &MakeBucketOptions::default()).await.unwrap();
    let successor = store
        .bucket_incarnation_id_from_disk(hot)
        .await
        .expect("read recreated bucket identity");
    assert_ne!(successor.to_string(), incarnations[hot]);
    let admin_stale_cached = load_admin_data_usage_from_backend_cached(store.clone())
        .await
        .expect("stale-incarnation cache hit should restore canonical baseline");
    assert_canonical_baseline_retained(&admin_stale_cached, "stale incarnation (cache hit)");

    // Quota baseline must remain completely isolated from observation_only companions:
    // only the authoritative complete baseline bucket (`cold`) may appear, never `partial` or `hot`.
    let quota_loaded = load_data_usage_from_backend_with_baseline(store.clone())
        .await
        .expect("quota load");
    assert_eq!(
        quota_loaded.degraded_baseline,
        HashMap::from([(cold.to_string(), 400)]),
        "observation_only companion must never backfill partial or observed buckets into quota baseline"
    );

    // Forged / mismatched snapshot_identity observations must NOT demote the
    // complete authoritative baseline.
    let mut forged = observed.clone();
    forged
        .usage_snapshot_bucket_observations
        .get_mut(hot)
        .unwrap()
        .snapshot_identity
        .scanner_cycle = Some(999);
    let (selected_forged, _) = select_admin_data_usage_snapshot(baseline.clone(), true, Some(forged));
    assert!(
        selected_forged.is_complete_bucket_usage_snapshot(),
        "forged observation must leave complete authoritative baseline untouched"
    );
    assert!(selected_forged.usage_snapshot_bucket_observations.is_empty());

    clear_usage_memory_cache_for_test().await;
    invalidate_data_usage_snapshot_cache().await;
    invalidate_admin_data_usage_snapshot_cache().await;
    drop(store);
    for dir in dirs {
        dir.close().expect("remove multi-set observation fixture");
    }
    let retained = |snapshot: &DataUsageInfo| {
        serde_json::json!({
            "objects": snapshot.objects_total_count,
            "bytes": snapshot.objects_total_size,
            "timestamp_preserved": snapshot.last_update == baseline.last_update,
            "converged": snapshot.usage_snapshot_converged,
            "complete": snapshot.is_complete_bucket_usage_snapshot(),
            "certified": snapshot.buckets_usage[cold].usage_value_state == Some(BucketUsageValueState::Certified),
            "hot_visible": snapshot.buckets_usage.contains_key(hot),
            "partial_visible": snapshot.buckets_usage.contains_key(partial)
        })
    };
    println!(
        "usage_assertion: {}",
        serde_json::json!({
            "case_id": "USAGE-11", "assertion_id": "USAGE-11-A05", "status": "PASS",
            "evidence": {
                "sets": set_states_base.len(),
                "incomplete_sources": missing_set_coverage.usage_snapshot_bucket_observations[hot].sources.len(),
                "complete_sources": observed.usage_snapshot_bucket_observations[hot].sources.len(),
                "incarnation_changed": successor.to_string() != incarnations[hot],
                "missing_set": retained(&admin_missing),
                "stale_identity": retained(&admin_stale),
                "recreated": retained(&admin_stale_cached),
                "observed_bytes": admin.buckets_usage[hot].size,
                "observed": admin.buckets_usage[hot].usage_value_state == Some(BucketUsageValueState::Observed),
                "display_bytes": admin.objects_total_size,
                "quota_bytes": quota_loaded.degraded_baseline[cold]
            }
        })
    );
    println!("usage_cleanup: {}", serde_json::json!({"case_id": "USAGE-11", "status": "PASS"}));
}

#[tokio::test]
#[serial]
async fn strict_snapshot_retains_bootstrap_observation_across_leader_epoch_fence() {
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;

    let (_temp_dir, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    clear_usage_memory_cache_for_test().await;
    invalidate_data_usage_snapshot_cache().await;
    invalidate_admin_data_usage_snapshot_cache().await;

    let hot = "hot-fenced";
    store.make_bucket(hot, &MakeBucketOptions::default()).await.unwrap();
    let incarnation = store.bucket_incarnation_id_from_disk(hot).await.unwrap().to_string();
    let start = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_100);
    let old_bootstrap = DataUsageInfo::bootstrap_marker(start, Some(2));
    let new_bootstrap = DataUsageInfo::bootstrap_marker(start, Some(3));
    save_config(
        store.clone(),
        DATA_USAGE_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&new_bootstrap).unwrap(),
    )
    .await
    .unwrap();

    let mut observed = companion_snapshot(hot, uuid::Uuid::parse_str(&incarnation).unwrap());
    observed.usage_snapshot_complete = false;
    observed.usage_snapshot_partial = true;
    observed.usage_snapshot_observational = true;
    observed.usage_snapshot_authoritative_baseline = Some(old_bootstrap.snapshot_identity());
    save_config(
        store.clone(),
        DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&observed).unwrap(),
    )
    .await
    .unwrap();

    let view = load_admin_usage_snapshot(store.clone(), &[hot.to_string()])
        .await
        .expect("strict snapshot view across bootstrap epoch fence");
    assert_eq!(
        view.observed_buckets.get(hot).map(|o| (o.objects, o.size)),
        Some((25, 250)),
        "?view=snapshot must preserve same-bootstrap observation across leader epoch fence"
    );
    assert!(view.usage.buckets_usage.is_empty());

    // A different rebuild generation must fence the pre-restart observation.
    let mut rebuilt = new_bootstrap.clone();
    rebuilt.usage_snapshot_rebuild_generation = Some(uuid::Uuid::from_u128(0xAA).to_string());
    save_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str(), serde_json::to_vec(&rebuilt).unwrap())
        .await
        .unwrap();
    let fenced_view = load_admin_usage_snapshot(store.clone(), &[hot.to_string()])
        .await
        .expect("strict snapshot view after rebuild generation change");
    assert!(
        fenced_view.observed_buckets.is_empty(),
        "rebuild generation change must fence bootstrap observation on ?view=snapshot"
    );

    clear_usage_memory_cache_for_test().await;
    invalidate_data_usage_snapshot_cache().await;
    invalidate_admin_data_usage_snapshot_cache().await;
}

#[tokio::test]
#[serial]
async fn observation_only_fallback_preserves_canonical_baseline_embedded_observations_and_walk_starts() {
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;

    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    clear_usage_memory_cache_for_test().await;
    invalidate_data_usage_snapshot_cache().await;
    invalidate_admin_data_usage_snapshot_cache().await;

    let cold = "cold-canonical";
    let embedded_pending = "pending-embedded";
    let invalid_hot = "hot-invalid-companion";
    for bucket in [cold, embedded_pending, invalid_hot] {
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
    }
    let cold_id = store.bucket_incarnation_id_from_disk(cold).await.unwrap().to_string();
    let pending_id = store
        .bucket_incarnation_id_from_disk(embedded_pending)
        .await
        .unwrap()
        .to_string();
    let hot_id = store.bucket_incarnation_id_from_disk(invalid_hot).await.unwrap().to_string();

    let base_time = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_200);
    let walk_start = base_time - Duration::from_secs(2);
    let plan = [0x21; 32];
    let set_state = DataUsageSnapshotSetState {
        pool_index: 0,
        set_index: 0,
        scanner_epoch: Some(2),
        scanner_cycle: Some(4),
        scan_plan_digest: Some(plan),
        complete: true,
        tombstone: false,
        observation_only: false,
        segment_invalidation_proof: None,
    };
    let mut cold_row = BucketUsageInfo {
        size: 400,
        objects_count: 4,
        versions_count: 4,
        bucket_incarnation: Some(cold_id),
        ..Default::default()
    };
    cold_row.certify(BucketUsageCertification {
        epoch: 2,
        cycle: 4,
        certified_at: base_time,
    });

    // Non-converged authoritative complete baseline that owns its own valid
    // embedded observation for `embedded_pending` (with `local_walk_started_at`).
    let mut baseline = DataUsageInfo {
        last_update: Some(base_time),
        scanner_epoch: Some(2),
        scanner_cycle: Some(4),
        buckets_count: 1,
        buckets_usage: HashMap::from([(cold.to_string(), cold_row)]),
        bucket_sizes: HashMap::from([(cold.to_string(), 400)]),
        objects_total_count: 4,
        versions_total_count: 4,
        objects_total_size: 400,
        usage_snapshot_complete: true,
        usage_snapshot_converged: Some(false),
        usage_snapshot_pending_buckets: vec![embedded_pending.to_string()],
        usage_snapshot_pending_bucket_count: 1,
        usage_snapshot_set_states: vec![set_state.clone()],
        ..Default::default()
    };
    let mut embedded_usage = BucketUsageInfo {
        size: 750,
        objects_count: 15,
        versions_count: 15,
        bucket_incarnation: Some(pending_id.clone()),
        ..Default::default()
    };
    embedded_usage.mark_observed();
    baseline.usage_snapshot_bucket_observations.insert(
        embedded_pending.to_string(),
        DataUsageBucketObservation {
            version: DATA_USAGE_BUCKET_OBSERVATION_VERSION,
            usage: embedded_usage,
            snapshot_identity: baseline.snapshot_identity(),
            completed_at: base_time,
            local_walk_started_at: Some(walk_start),
            sources: vec![DataUsageBucketObservationSource {
                pool_index: 0,
                set_index: 0,
                bucket_incarnation: pending_id.clone(),
                scanner_epoch: 2,
                scanner_cycle: 4,
                scan_plan_digest: plan,
                requested_plan: [0x22; 32],
                started_plan: [0x22; 32],
                completed_at: base_time,
            }],
        },
    );
    save_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str(), serde_json::to_vec(&baseline).unwrap())
        .await
        .unwrap();

    // Newer observation-only companion whose only bucket observation has a stale
    // incarnation so `projected_observations == 0` triggers fallback to `baseline`.
    let companion_set_state = DataUsageSnapshotSetState {
        scanner_cycle: Some(5),
        complete: false,
        observation_only: true,
        ..set_state
    };
    let mut companion = DataUsageInfo {
        last_update: Some(base_time + Duration::from_secs(20)),
        scanner_epoch: Some(2),
        scanner_cycle: Some(5),
        usage_snapshot_complete: false,
        usage_snapshot_partial: true,
        usage_snapshot_observational: true,
        usage_snapshot_converged: Some(false),
        usage_snapshot_authoritative_baseline: Some(baseline.snapshot_identity()),
        usage_snapshot_set_states: vec![companion_set_state],
        ..Default::default()
    };
    let stale_hot_id = uuid::Uuid::new_v4().to_string();
    assert_ne!(stale_hot_id, hot_id);
    let mut hot_obs = BucketUsageInfo {
        size: 9999,
        objects_count: 99,
        versions_count: 99,
        bucket_incarnation: Some(stale_hot_id.clone()),
        ..Default::default()
    };
    hot_obs.mark_observed();
    companion.usage_snapshot_bucket_observations.insert(
        invalid_hot.to_string(),
        DataUsageBucketObservation {
            version: DATA_USAGE_BUCKET_OBSERVATION_VERSION,
            usage: hot_obs,
            snapshot_identity: companion.snapshot_identity(),
            completed_at: base_time + Duration::from_secs(20),
            local_walk_started_at: None,
            sources: vec![DataUsageBucketObservationSource {
                pool_index: 0,
                set_index: 0,
                bucket_incarnation: stale_hot_id,
                scanner_epoch: 2,
                scanner_cycle: 5,
                scan_plan_digest: plan,
                requested_plan: [0x33; 32],
                started_plan: [0x33; 32],
                completed_at: base_time + Duration::from_secs(20),
            }],
        },
    );
    save_config(
        store.clone(),
        DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
        serde_json::to_vec(&companion).unwrap(),
    )
    .await
    .unwrap();

    // Seed a stale single-process dirty memory entry older than `walk_start` for
    // `embedded_pending` so we prove `walk_starts` on `baseline` prevents the
    // older memory entry from overwriting the embedded observation.
    let mut stale_local = cached_bucket_usage_now(BucketUsageInfo {
        size: 123,
        objects_count: 2,
        bucket_incarnation: Some(pending_id),
        ..Default::default()
    });
    stale_local.authoritative = true;
    stale_local.dirty = true;
    stale_local.usage_updated_at = walk_start - Duration::from_secs(1);
    memory_cache().write().await.insert(embedded_pending.to_string(), stale_local);

    let admin = load_admin_data_usage_with_memory_overlay(store.clone())
        .await
        .expect("fallback must project canonical baseline's own embedded observations");
    assert_eq!(admin.buckets_usage[cold].objects_count, 4);
    assert_eq!(admin.buckets_usage[cold].size, 400);
    assert_eq!(admin.buckets_usage[cold].usage_value_state, Some(BucketUsageValueState::Certified));
    assert!(
        !admin.buckets_usage.contains_key(invalid_hot),
        "stale companion observation must stay excluded"
    );
    let projected_pending = admin
        .buckets_usage
        .get(embedded_pending)
        .expect("canonical baseline's own valid embedded observation must be projected on fallback");
    assert_eq!(projected_pending.objects_count, 15);
    assert_eq!(
        projected_pending.size, 750,
        "walk_starts from canonical baseline must prevent older dirty memory (123) from overwriting embedded observation (750)"
    );
    assert_eq!(projected_pending.usage_value_state, Some(BucketUsageValueState::Observed));
    assert_eq!(admin.objects_total_count, 19);
    assert_eq!(admin.objects_total_size, 1150);

    clear_usage_memory_cache_for_test().await;
    invalidate_data_usage_snapshot_cache().await;
    invalidate_admin_data_usage_snapshot_cache().await;
}
