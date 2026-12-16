// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[tokio::test]
#[serial]
async fn decommission_keeps_stale_certificates_and_observations_out_of_both_publication_routes() {
    let (directory, store) = candidate_store().await;
    let (first_scan, first) = complete_candidate(&store, PROOF_CYCLE).await;
    let certificate = first.buckets_usage[PROOF_BUCKET]
        .usage_certification
        .expect("measured baseline");
    assert_eq!(
        publish_candidate(&store, &first_scan, first, None).await.outcome(),
        DataUsagePersistOutcome::Saved
    );
    let baseline = read_root(&store).await;
    let companion_path = DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str();
    let previous_companion = read_config_with_revision(store.clone(), companion_path).await.unwrap();

    let mut reader = PutObjReader::from_vec(b"second".to_vec());
    store.pools[0].disk_set[0]
        .put_object(PROOF_BUCKET, "second", &mut reader, &ObjectOptions::default())
        .await
        .unwrap();
    crate::scanner_io::record_dirty_usage_bucket(PROOF_BUCKET);
    let (scan, candidate) = complete_candidate(&store, PROOF_CYCLE + 1).await;
    assert_eq!(candidate.buckets_usage[PROOF_BUCKET].objects_count, 2);
    assert_ne!(candidate.buckets_usage[PROOF_BUCKET].usage_certification, Some(certificate));
    let mut observation = candidate.clone();
    observation.usage_snapshot_converged = Some(false);
    observation.usage_snapshot_observational = true;
    observation.buckets_usage.get_mut(PROOF_BUCKET).unwrap().mark_observed();
    let dirty_before = crate::scanner_io::dirty_usage_buckets_for_tests();

    store.pool_meta.write().await.pools[0].decommission = Some(crate::storage_api::owner::EcstorePoolDecommissionInfo {
        failed: true,
        ..Default::default()
    });
    for pending in [candidate, observation.clone()] {
        let result = publish_candidate(&store, &scan, pending, None).await;
        assert_eq!(result.outcome(), DataUsagePersistOutcome::Deferred(ScannerCycleDeferReason::DataMovement));
        assert_eq!(read_root(&store).await, baseline);
        assert_eq!(
            read_config_with_revision(store.clone(), companion_path).await.unwrap(),
            previous_companion
        );
        assert_eq!(crate::scanner_io::dirty_usage_buckets_for_tests(), dirty_before);
    }
    let published: DataUsageInfo = serde_json::from_slice(baseline.0.as_ref().unwrap()).unwrap();
    assert_eq!(published.buckets_usage[PROOF_BUCKET].objects_count, 1);
    assert_eq!(published.buckets_usage[PROOF_BUCKET].usage_certification, Some(certificate));
    store.pool_meta.write().await.pools[0].decommission = None;
    let released = publish_candidate(&store, &scan, observation, None).await;
    assert!(!matches!(
        released.outcome(),
        DataUsagePersistOutcome::Deferred(_) | DataUsagePersistOutcome::Failed
    ));
    let companion = read_config_with_revision(store.clone(), companion_path).await.unwrap();
    assert_ne!(companion, previous_companion, "the same observation is writable once the fence clears");
    let observed: DataUsageInfo = serde_json::from_slice(companion.0.as_ref().unwrap()).unwrap();
    assert_eq!(observed.buckets_usage[PROOF_BUCKET].objects_count, 2);
    assert!(observed.buckets_usage[PROOF_BUCKET].usage_certification.is_none());
    assert_eq!(read_root(&store).await, baseline);

    crate::scanner_io::clear_dirty_usage_buckets_for_tests();
    drop(store);
    let path = directory.path().to_owned();
    directory.close().expect("remove publication fixtures");
    assert!(!path.exists());
    println!(
        "usage_assertion: {}",
        serde_json::json!({"case_id":"USAGE-15","assertion_id":"USAGE-15-A02","status":"PASS",
            "evidence":{"decommission_fenced":["primary","observed companion"],"certified_objects":1,"candidate_objects":2,
                "retained_dirty_buckets":dirty_before.len(),"companion_released_after_fence":true}})
    );
    println!(
        "usage_cleanup: {}",
        serde_json::json!({"case_id":"USAGE-15","status":"PASS","fixture_removed":true})
    );
}

#[test]
#[serial]
fn usage_drain_lease_and_epoch_loss_reject_real_root_without_restarting_deadline() {
    // Disk workers belong to the runtime and can outlive the last store handle in the test.
    let fixtures = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("create publication fence runtime")
        .block_on(exercise_publication_fence_losses());
    let mut observations = Vec::new();
    for (directory, observation) in fixtures {
        let fixture_path = directory.path().to_path_buf();
        directory.close().expect("remove publication fence physical disk fixture");
        assert!(!fixture_path.exists());
        observations.push(observation);
    }
    assert_eq!(observations.len(), 2);
    println!(
        "usage_assertion: {}",
        serde_json::json!({
            "case_id": "USAGE-13", "assertion_id": "USAGE-13-A04", "status": "PASS",
            "evidence": {"observed_fence_losses": observations},
        })
    );
    println!(
        "usage_cleanup: {}",
        serde_json::json!({"case_id": "USAGE-13", "status": "PASS", "fixture_count_removed": observations.len()})
    );
}

async fn exercise_publication_fence_losses() -> Vec<(tempfile::TempDir, serde_json::Value)> {
    // The real disk transition uses the production grace, not the 50 ms
    // test-only coordinator shortcut. Both phases retain this one deadline.
    let drain_grace = Duration::from_secs(30);
    let mut observations = Vec::new();
    for loss in ["lease", "epoch"] {
        crate::scanner_io::clear_dirty_usage_buckets_for_tests();
        let (directory, store) = setup_scanner_cycle_store_with_pool_count(false, 2).await;
        if loss == "epoch" {
            // Rebalance admission queries the production notification system,
            // which a local disk fixture otherwise never starts. It must see
            // the actual disk capacity before the drain clock starts.
            crate::storage_api::scan::new_global_notification_sys(
                store
                    .instance_endpoints()
                    .expect("the real fixture publishes its local endpoints"),
            )
            .await
            .expect("initialize the real local capacity collector");
            let storage_info = crate::storage_api::scan::StorageAdminApi::storage_info(store.as_ref()).await;
            for pool in 0..store.pools.len() {
                assert!(
                    storage_info
                        .disks
                        .iter()
                        .any(|disk| disk.pool_index == pool as i32 && disk.total_space > 0),
                    "the real collector must report physical capacity for pool {pool}"
                );
            }
        }
        store
            .make_bucket(PROOF_BUCKET, &crate::storage_api::scan::MakeBucketOptions::default())
            .await
            .expect("create publication fence bucket");
        store
            .put_object(
                PROOF_BUCKET,
                "initial",
                &mut PutObjReader::from_vec(b"proof".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("write publication fence object");
        crate::scanner_io::record_dirty_usage_bucket(PROOF_BUCKET);
        let (scan, candidate) = complete_candidate(&store, PROOF_CYCLE).await;
        let root_before = read_root(&store).await;
        let dirty_before = crate::scanner_io::dirty_usage_buckets_for_tests();
        let epoch_before = store.scanner_data_movement_pause_status().await.operation_epoch;
        assert_eq!(scan.publication_epoch(), Some(epoch_before));
        let owner = CancellationToken::new();
        let budget = ScannerCycleBudget::new(
            &owner,
            ScannerCycleBudgetConfig {
                max_objects: Some(1),
                ..Default::default()
            },
        );
        budget.record_object_scanned();
        let original_deadline = budget.drain_deadline(drain_grace).expect("one active drain");
        let lease_deadline = if loss == "lease" {
            Some(std::time::Instant::now())
        } else {
            tokio::time::timeout_at(original_deadline, store.init_rebalance_start(vec![PROOF_BUCKET.to_string()]))
                .await
                .expect("the real movement transition must fit within the original drain")
                .expect("initialize a replacement rebalance through the storage owner");
            None
        };
        let epoch_after = store.scanner_data_movement_pause_status().await.operation_epoch;
        if loss == "epoch" {
            assert!(epoch_after > epoch_before, "a real storage transition must revoke the captured epoch");
        }
        let (sender, receiver) = mpsc::channel(1);
        sender
            .send(candidate)
            .await
            .expect("enqueue the actual sealed scan candidate");
        drop(sender);
        let publication = store_data_usage_in_backend_with_outcome_for_epoch_and_baseline_and_route_probe_for_publication_epoch_and_lease_fence(
            owner.clone(), store.clone(), receiver, Some(PROOF_EPOCH), None,
            ScannerPublicationFence::new(scan.publication_epoch(), lease_deadline, None)
                .with_ack_expectation(scan.publication_expectation()),
            || async { None },
        ).await;
        let expected_reason = if loss == "lease" {
            ScannerCycleDeferReason::PublicationLeaseDeadlineExceeded
        } else {
            ScannerCycleDeferReason::DataMovement
        };
        assert_eq!(publication.outcome(), DataUsagePersistOutcome::Deferred(expected_reason));
        let (_, _, acknowledgements) = finalize_scanner_cycle_result(scan, publication);
        assert!(acknowledgements.is_empty());
        assert_eq!(crate::scanner_io::dirty_usage_buckets_for_tests(), dirty_before);
        assert_eq!(read_root(&store).await, root_before, "a lost fence must reject the real root write");
        budget.cancel_for_runtime();
        assert_eq!(budget.reason(), Some(ScannerCycleBudgetReason::Objects));
        assert_eq!(budget.drain_deadline(drain_grace), Some(original_deadline));
        assert!(
            Instant::now() <= original_deadline,
            "a rejected publication cannot consume a new grace window"
        );
        let observation = serde_json::json!({
            "lost_fence": loss, "publication_outcome": format!("{expected_reason:?}"),
            "epoch_before": epoch_before, "epoch_after": epoch_after,
            "acknowledgements": acknowledgements.len(), "retained_dirty_buckets": dirty_before.len(),
            "remaining_original_drain_milliseconds": original_deadline.saturating_duration_since(Instant::now()).as_millis(),
        });
        crate::scanner_io::clear_dirty_usage_buckets_for_tests();
        observations.push((directory, observation));
    }
    observations
}
