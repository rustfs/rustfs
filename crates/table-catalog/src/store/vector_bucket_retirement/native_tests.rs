// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::tests::prepared_commit::run_native_vector_delete_test;

fn lock_timeout(resource: &str) -> TableCatalogStoreError {
    crate::store::catalog_lock_acquisition_error(
        "read managed bucket",
        rustfs_lock::LockError::timeout(resource, std::time::Duration::from_secs(5)),
    )
}

#[test]
fn catalog_retirement_preserves_timeout_when_authority_cannot_be_verified() {
    for error in [
        TableCatalogStoreError::NotFound("system volume".into()),
        TableCatalogStoreError::Conflict("different bucket incarnation".into()),
        TableCatalogStoreError::Invalid("invalid authority".into()),
    ] {
        let result = retirement_discovery_result(lock_timeout("bucket/@latest"), Err(error));
        assert!(matches!(result, Err(TableCatalogStoreError::LockUnavailable { .. })));
    }
}

async fn discover_retirements(
    store: &evidence::tests::NativeProofStore,
    resource: &VectorMaintenanceResourceV1,
) -> TableCatalogStoreResult<()> {
    let budget = VectorMaintenanceDiscoveryBudget::new(
        tokio_util::sync::CancellationToken::new(),
        tokio::time::Instant::now() + std::time::Duration::from_secs(60),
        NonZeroUsize::new(3).expect("the last discovery call reaches the lifecycle writer"),
    );
    let result = store
        .list_vector_retirement_authorities(
            &resource.identity().unwrap(),
            &Namespace::parse(resource.namespace()).unwrap(),
            &CatalogName::parse(resource.name()).unwrap(),
            None,
            NonZeroU16::new(1).unwrap(),
            &budget,
        )
        .await;
    let error = result
        .err()
        .expect("the lifecycle writer or missing bucket must prevent the read");
    assert_eq!(budget.remaining_calls(), 0);
    ObjectTableCatalogStore::confirm_retired_vector_discovery(&store.backend, resource, error).await
}

#[test]
#[serial_test::serial]
fn catalog_retirement_stops_maintenance_reads_only_after_authority_publication() {
    run_native_vector_delete_test("catalog-retirement-maintenance-read", || async {
        let (store, resource, _fixture) = evidence::tests::completed_native_resource().await;
        let bucket = resource.bucket.to_handle().unwrap();
        let physical = store.backend.store.clone();
        let instance = physical.id;
        let captured = bucket.clone();
        let owner = store.clone();
        let queued = resource.clone();
        physical
            .delete_managed_bucket_with_preparation(&bucket, move |writer| async move {
                // The same lifecycle writer excludes both reads. Only the second has proof
                // that cleanup has taken ownership of this bucket incarnation.
                let before = discover_retirements(&owner, &queued).await;
                assert!(matches!(before, Err(TableCatalogStoreError::LockUnavailable { .. })));
                owner
                    .prepare_vector_bucket_delete(&captured, writer, CatalogCleanupExecution::new(instance).unwrap())
                    .await
                    .unwrap();
                discover_retirements(&owner, &queued).await.unwrap();
                Ok(())
            })
            .await
            .unwrap();
        // A waiter may only resume after physical deletion. Its original identity still has proof.
        discover_retirements(&store, &resource).await.unwrap();
        let metadata = ObjectTableCatalogStore::confirm_retired_vector_discovery(
            &store.backend,
            &resource,
            lock_timeout("bucket-targets/transaction.lock"),
        )
        .await;
        assert!(matches!(metadata, Err(TableCatalogStoreError::LockUnavailable { .. })));
        let mut other = resource.clone();
        other.bucket.bucket_incarnation = Uuid::new_v4();
        let missing = ObjectTableCatalogStore::confirm_retired_vector_discovery(
            &store.backend,
            &other,
            TableCatalogStoreError::NotFound("different incarnation".into()),
        )
        .await;
        assert!(matches!(missing, Err(TableCatalogStoreError::NotFound(_))));
    });
}

#[test]
#[serial_test::serial]
fn retired_vector_worker_loses_its_job_while_the_bucket_writer_still_holds_the_identity() {
    run_native_vector_delete_test("retired-vector-preclaim", || async {
        let (store, resource, _fixture) = evidence::tests::completed_native_resource().await;
        let bucket = resource.bucket.to_handle().expect("native bucket");
        let token = tokio_util::sync::CancellationToken::new();
        let budget = VectorMaintenanceDiscoveryBudget::new(
            token.clone(),
            tokio::time::Instant::now() + std::time::Duration::from_secs(30),
            NonZeroUsize::new(16).expect("job discovery budget"),
        );
        let identity = resource.identity().expect("resource identity");
        let (jobs, _) = store
            .list_vector_maintenance_jobs(&identity, None, NonZeroU16::MIN, &budget)
            .await
            .expect("discover the original job")
            .into_parts();
        let job_id = *jobs.first().expect("native GC job").job().job_id();
        let mut scheduler = VectorMaintenanceScheduler::with_queued_gc_job(store.backend.clone(), resource, job_id);
        let physical = store.backend.store.clone();
        let instance = physical.id;
        let captured = bucket.clone();
        physical
            .delete_managed_bucket_with_preparation(&bucket, move |writer| async move {
                store
                    .prepare_vector_bucket_delete(
                        &captured,
                        writer,
                        CatalogCleanupExecution::new(instance).expect("cleanup owner"),
                    )
                    .await
                    .expect("remove the Catalog records");
                // The physical metadata is still present, so opening the catalog succeeds.
                store
                    .backend
                    .revalidate_bucket_handle(&captured)
                    .await
                    .expect("original bucket is still visible");
                assert!(
                    store
                        .read_vector_maintenance_job(&identity, job_id)
                        .await
                        .expect("check deleted job")
                        .is_none()
                );
                assert_eq!(scheduler.start_ready(&token).await.expect("dispatch queued job"), 1);
                let report = scheduler.drain().await;
                assert_eq!((report.skipped, report.failed, report.completed), (1, 0, 0), "{report:?}");
                assert!(!scheduler.has_failure());
                Ok(())
            })
            .await
            .expect("delete the physical bucket");
    });
}

#[test]
#[serial_test::serial]
fn retired_vector_native_identity_mismatch_preserves_the_conflict_without_authority() {
    run_native_vector_delete_test("retired-vector-identity", || async {
        let (store, mut resource, _fixture) = evidence::tests::completed_native_resource().await;
        resource.bucket.bucket_incarnation = Uuid::new_v4();
        let expected = resource.bucket.to_handle().expect("other incarnation");
        let error = store
            .backend
            .revalidate_bucket_handle(&expected)
            .await
            .expect_err("native identity changed");
        assert!(matches!(error, TableCatalogStoreError::Conflict(_)), "{error:?}");
        let result = ObjectTableCatalogStore::confirm_retired_vector_discovery(&store.backend, &resource, error).await;
        assert!(matches!(result, Err(TableCatalogStoreError::Conflict(_))));
    });
}

#[test]
#[serial_test::serial]
fn retired_vector_empty_registration_stops_discovery_for_only_the_deleted_incarnation() {
    run_native_vector_delete_test("retired-vector-empty", || async {
        let (fixture, _reset) = crate::tests::prepared_commit::native_vector_parent_fixture().await;
        let bucket = fixture.bucket;
        let catalog = fixture.catalog;
        catalog
            .ensure_vector_catalog_parent(&bucket, fixture.guard)
            .await
            .expect("register the parent and namespace without an index");
        let backend = &fixture.backend;
        let meta = catalog.catalog_bucket();
        let id = bucket.storage_bucket_id().as_str();
        let sidecar = format!("buckets/{id}/.bucket-incarnation");
        let metadata = format!("buckets/{id}/.metadata.bin");
        let identity = backend.read_object(meta, &sidecar).await.unwrap().expect("persisted sidecar");
        let original = backend.read_object(meta, &metadata).await.unwrap().expect("bucket metadata");
        let captured = bucket.clone();
        let instance = fixture.storage.id;
        fixture
            .storage
            .delete_managed_bucket_with_preparation(&bucket, move |writer| async move {
                catalog
                    .prepare_vector_bucket_delete(&captured, writer, CatalogCleanupExecution::new(instance).unwrap())
                    .await
                    .expect("delete the empty registration");
                Ok(())
            })
            .await
            .expect("retire the physical bucket");
        let error = fixture
            .backend
            .revalidate_bucket_handle(&bucket)
            .await
            .expect_err("bucket was deleted");
        ObjectTableCatalogStore::confirm_retired_vector_bucket(&fixture.backend, &bucket, error)
            .await
            .expect("a saved discovery cursor can finish after deletion");

        let mut other = VectorBucketBindingV1::from_handle(&bucket).unwrap();
        other.bucket_incarnation = Uuid::new_v4();
        let other = other.to_handle().unwrap();
        let failure = TableCatalogStoreError::NotFound("missing bucket".into());
        let result = ObjectTableCatalogStore::confirm_retired_vector_bucket(&fixture.backend, &other, failure).await;
        assert!(matches!(result, Err(TableCatalogStoreError::NotFound(_))));

        // Replay the two cleanup steps after the physical retirement was committed.
        backend
            .put_object(meta, &sidecar, identity.data, TableCatalogPutPrecondition::IfAbsent)
            .await
            .expect("restore the matching incarnation");
        backend
            .put_object(meta, &metadata, original.data, TableCatalogPutPrecondition::IfAbsent)
            .await
            .expect("restore the live metadata");
        backend.revalidate_bucket_handle(&bucket).await.expect("matching live bucket");
        assert!(!backend.physical_bucket_retired(&bucket).await.unwrap());

        backend
            .delete_object(meta, &metadata)
            .await
            .expect("interrupt cleanup before removing the sidecar");
        let error = backend
            .revalidate_bucket_handle(&bucket)
            .await
            .expect_err("only the sidecar remains");
        assert!(matches!(error, TableCatalogStoreError::NotFound(_)), "{error:?}");
        assert!(
            !fixture
                .storage
                .is_bucket_incarnation_retired(id, bucket.incarnation().as_uuid())
                .await
                .unwrap(),
            "general recovery must still respect the remaining sidecar"
        );
        ObjectTableCatalogStore::confirm_retired_vector_bucket(backend, &bucket, error)
            .await
            .expect("the retirement record covers a saved cursor even when the sidecar remains");

        let record = format!("bucket-retirements/{id}/{}.json", bucket.incarnation().as_uuid());
        backend
            .delete_object(meta, &record)
            .await
            .expect("remove the only retirement proof");
        let error = backend
            .revalidate_bucket_handle(&bucket)
            .await
            .expect_err("sidecar without metadata");
        let result = ObjectTableCatalogStore::confirm_retired_vector_bucket(backend, &bucket, error).await;
        assert!(matches!(result, Err(TableCatalogStoreError::NotFound(_))));
        backend.delete_object(meta, &sidecar).await.expect("finish cleanup");
    });
}

#[test]
#[serial_test::serial]
fn retired_vector_missing_sidecar_requires_matching_authority() {
    run_native_vector_delete_test("retired-vector-sidecar", || async {
        for retired in [false, true] {
            let (store, resource, _fixture) = evidence::tests::completed_native_resource().await;
            let bucket = resource.bucket.to_handle().expect("native bucket");
            if retired {
                // Keep the original binding visible to the in-flight directory scan.
                super::super::tests::seed_catalog_retirement_admission_header(&store, &bucket).await;
            }
            // Physical cleanup can remove the sidecar before the metadata file.
            let key = format!("buckets/{}/.bucket-incarnation", bucket.storage_bucket_id().as_str());
            let original = store
                .backend
                .read_object(store.catalog_bucket(), &key)
                .await
                .unwrap()
                .expect("persisted sidecar");
            store
                .backend
                .delete_object(store.catalog_bucket(), &key)
                .await
                .expect("remove incarnation sidecar");
            let error = store
                .backend
                .revalidate_bucket_handle(&bucket)
                .await
                .expect_err("strict metadata requires the sidecar");
            assert!(
                matches!(
                    error,
                    TableCatalogStoreError::Io {
                        classification: CatalogIoErrorKind::Internal,
                        ..
                    }
                ),
                "{error:?}"
            );
            let result = ObjectTableCatalogStore::confirm_retired_vector_bucket(&store.backend, &bucket, error).await;
            let budget = VectorMaintenanceDiscoveryBudget::new(
                tokio_util::sync::CancellationToken::new(),
                tokio::time::Instant::now() + std::time::Duration::from_secs(30),
                NonZeroUsize::new(256).unwrap(),
            );
            let page = list_vector_maintenance_buckets(&store.backend, None, NonZeroU16::new(64).unwrap(), &budget).await;
            store
                .backend
                .put_object(store.catalog_bucket(), &key, original.data, TableCatalogPutPrecondition::IfAbsent)
                .await
                .expect("restore sidecar for shared directory scans");
            if retired {
                result.expect("published authority covers the missing sidecar");
                assert!(!page.expect("skip retired bucket").into_parts().0.contains(&bucket));
            } else {
                assert!(matches!(
                    page,
                    Err(TableCatalogStoreError::Io {
                        classification: CatalogIoErrorKind::Internal,
                        ..
                    })
                ));
                assert!(matches!(
                    result,
                    Err(TableCatalogStoreError::Io {
                        classification: CatalogIoErrorKind::Internal,
                        ..
                    })
                ));
            }
        }
    });
}

#[test]
#[serial_test::serial]
fn catalog_retirement_used_bucket_retries_production_entry_after_catalog_completion() {
    run_native_vector_delete_test("catalog-retirement-production-retry", || async {
        let (store, resource, _fixture) = evidence::tests::completed_native_resource().await;
        let bucket = resource.bucket.to_handle().unwrap();
        let physical = store.backend.store.clone();
        let instance = physical.id;
        let output = Arc::new(std::sync::Mutex::new(None));
        let callback_output = output.clone();
        let original = store.clone();
        let captured = bucket.clone();
        let first = physical
            .delete_managed_bucket_with_preparation(&bucket, move |writer| async move {
                let result = original
                    .prepare_vector_bucket_delete(&captured, writer, CatalogCleanupExecution::new(instance).unwrap())
                    .await;
                *callback_output.lock().unwrap() = Some(result);
                Err(crate::storage_api::table::StorageError::other(std::io::Error::other(
                    "injected interruption after successful Catalog preparation",
                )))
            })
            .await;
        assert!(first.is_err());
        output
            .lock()
            .unwrap()
            .take()
            .expect("actual native callback was entered")
            .unwrap();
        let fence = TableCatalogObjectMutationFence::default();
        let original_authority = store
            .read_bucket_retirement_authority(&bucket, &fence)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(original_authority.record.resource_count, 1);
        assert!(original_authority.record.target_count > 2);
        // The writer released its lock after deleting the records, before physical deletion.
        let id = resource.identity().unwrap();
        let namespace = Namespace::parse(resource.namespace()).unwrap();
        let name = CatalogName::parse(resource.name()).unwrap();
        let read = store.read_vector_maintenance_resource(&id, &namespace, &name).await;
        let auth = store.read_vector_maintenance_authorization(&id, &namespace, &name).await;
        for error in [read.err(), auth.err()] {
            assert_eq!(error.expect("retired input").retired_maintenance_bucket(), Some(&bucket));
        }
        assert!(
            store
                .next_bucket_catalog_source(&bucket, None, &fence)
                .await
                .unwrap()
                .is_none()
        );

        // The same application factory must reach original authority with both
        // registrations already removed and the physical identity still present.
        let resumed = ObjectTableCatalogStore::for_vector_scope(store.backend.clone(), bucket.clone())
            .await
            .unwrap();
        let observed = resumed
            .read_bucket_retirement_authority(&bucket, &fence)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(observed.record, original_authority.record);
        assert_eq!(observed.reference, original_authority.reference);
        let validated = resumed.validate_bucket_retirement_authority(observed, &fence).await.unwrap();
        let mut original_progress = std::collections::BTreeMap::new();
        let mut cursor = None;
        while let Some(target) = resumed
            .next_bucket_retirement_target(&validated.authority, cursor.as_deref(), &fence)
            .await
            .unwrap()
        {
            let page: VectorBucketCatalogRetirementPlanPageV1 = resumed
                .read_bucket_retirement_record(&target.plan_page, &fence)
                .await
                .unwrap();
            let path = resumed
                .paths
                .vector_bucket_retirement_page_path(&bucket, validated.authority.retirement_id, "progress", page.page_id)
                .unwrap();
            let object = resumed
                .backend
                .read_object_limited(resumed.catalog_bucket(), &path, VECTOR_RETIREMENT_PROGRESS_MAX_BYTES)
                .await
                .unwrap()
                .unwrap();
            let progress: VectorBucketCatalogRetirementProgressPageV1 = decode_vector_maintenance_record(&object.data).unwrap();
            assert!(
                progress
                    .targets
                    .iter()
                    .all(|target| target.state == VectorCatalogRetirementTargetState::DeleteAcknowledged)
            );
            original_progress.insert(path, object);
            cursor = Some(target.target.object_key);
        }
        let callback_store = resumed.clone();
        let captured = bucket.clone();
        physical
            .delete_managed_bucket_with_preparation(&bucket, move |writer| async move {
                callback_store
                    .prepare_vector_bucket_delete(&captured, writer, CatalogCleanupExecution::new(instance).unwrap())
                    .await
                    .map_err(crate::storage_api::table::StorageError::other)
            })
            .await
            .unwrap();

        // Retained evidence is read by captured exact reference after physical deletion.
        let authority: VectorBucketCatalogRetirementV1 = store
            .read_bucket_retirement_record(&(&original_authority.reference).into(), &fence)
            .await
            .unwrap();
        assert_eq!(authority, original_authority.record);
        for (path, original) in original_progress {
            let observed = store
                .backend
                .read_object_limited(store.catalog_bucket(), &path, VECTOR_RETIREMENT_PROGRESS_MAX_BYTES)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(observed, original, "ACK progress identity must survive the new executor");
        }
        store
            .visit_bucket_retirement_plan(&authority, &fence, |_, page| {
                assert!(
                    page.targets
                        .iter()
                        .all(|target| target.resource.as_ref().is_none_or(|owner| owner == &resource))
                );
                Ok(())
            })
            .await
            .unwrap();
        let descriptor = store
            .bucket_retirement_resource_by_identity(&authority, &resource, &fence)
            .await
            .unwrap();
        store
            .visit_bucket_retirement_proof(&authority, &descriptor, &fence, |_| Ok(()))
            .await
            .unwrap();
    });
}

type NativeStore =
    ObjectTableCatalogStore<EcStoreTableCatalogObjectBackend<crate::tests::prepared_commit::NativeVectorParentStorage>>;

async fn prepare_with_actual_bucket_writer(store: &NativeStore, bucket: &BucketHandle) -> TableCatalogStoreResult<()> {
    let physical = store.backend.store.clone();
    let instance = physical.id;
    let output = Arc::new(std::sync::Mutex::new(None));
    let captured_output = output.clone();
    let captured_store = store.clone();
    let captured_bucket = bucket.clone();
    let result = physical
        .delete_managed_bucket_with_preparation(bucket, move |writer| async move {
            let result = captured_store
                .prepare_vector_bucket_delete(&captured_bucket, writer, CatalogCleanupExecution::new(instance).unwrap())
                .await;
            *captured_output.lock().unwrap() = Some(result);
            Err(crate::storage_api::table::StorageError::other(std::io::Error::other(
                "retain physical fixture after Catalog callback",
            )))
        })
        .await;
    assert!(result.is_err());
    output
        .lock()
        .unwrap()
        .take()
        .expect("actual ECStore writer invoked the preparation callback")
}

fn interrupt_one_confirmed_target(
    bucket: VectorBucketBindingV1,
    phase: CatalogRetirementObservedPhase,
) -> (
    CatalogRetirementObservationHandle,
    Arc<parking_lot::Mutex<Option<CatalogRetirementObservation>>>,
) {
    let observed = Arc::new(parking_lot::Mutex::new(None));
    let output = observed.clone();
    let registration = observe_catalog_retirement(
        bucket,
        Arc::new(move |event| {
            let selected = event.phase == phase
                && event.target.as_ref().is_some_and(|target| {
                    matches!(target.fenced_delete, Some(CatalogRetirementObservedOutcome::Succeeded))
                        && matches!(target.subsequent_fence, Some(CatalogRetirementObservedOutcome::Succeeded))
                        && (phase != CatalogRetirementObservedPhase::TargetProgressPublished
                            || matches!(target.progress_publish, Some(CatalogRetirementObservedOutcome::Succeeded))
                                && target.progress.targets[usize::from(target.ordinal)].state
                                    == VectorCatalogRetirementTargetState::DeleteAcknowledged)
                });
            let interrupt = if selected {
                let mut observed = output.lock();
                if observed.is_none() {
                    *observed = Some(event);
                    true
                } else {
                    false
                }
            } else {
                false
            };
            Box::pin(async move {
                if interrupt {
                    Err(TableCatalogStoreError::Unavailable("injected original cleanup owner interruption".into()))
                } else {
                    Ok(())
                }
            })
        }),
    )
    .unwrap();
    (registration, observed)
}

#[test]
#[serial_test::serial]
fn catalog_retirement_native_success_without_durable_ack_blocks_production_retry() {
    run_native_vector_delete_test("catalog-retirement-native-unknown", || async {
        let (store, resource, _fixture) = evidence::tests::completed_native_resource().await;
        let bucket = resource.bucket.to_handle().unwrap();
        let (registration, observed) =
            interrupt_one_confirmed_target(resource.bucket.clone(), CatalogRetirementObservedPhase::TargetNativeReturned);
        let first = prepare_with_actual_bucket_writer(&store, &bucket).await;
        assert!(
            matches!(first, Err(TableCatalogStoreError::Unavailable(message)) if message == "injected original cleanup owner interruption")
        );
        let event = observed
            .lock()
            .clone()
            .expect("actual fenced native delete and final fence completed");
        drop(registration);
        let target = event.target.as_ref().unwrap();
        assert_eq!(
            target.progress.targets[usize::from(target.ordinal)].state,
            VectorCatalogRetirementTargetState::InFlight
        );
        assert!(target.progress.targets[usize::from(target.ordinal)].acknowledged_at.is_none());
        assert!(
            store
                .backend
                .read_object_limited(store.catalog_bucket(), &target.target.object_key, VECTOR_BUCKET_RETIREMENT_PAGE_MAX_BYTES)
                .await
                .unwrap()
                .is_none()
        );
        let original_progress = store
            .backend
            .read_object_limited(
                store.catalog_bucket(),
                &target.progress_ref.object_key,
                VECTOR_RETIREMENT_PROGRESS_MAX_BYTES,
            )
            .await
            .unwrap()
            .unwrap();
        let again = ObjectTableCatalogStore::for_vector_scope(store.backend.clone(), bucket.clone())
            .await
            .unwrap();
        let retry = prepare_with_actual_bucket_writer(&again, &bucket).await;
        assert!(
            matches!(retry, Err(TableCatalogStoreError::Unavailable(message)) if message.contains("unresolved native outcome"))
        );
        let retained = store
            .backend
            .read_object_limited(
                store.catalog_bucket(),
                &target.progress_ref.object_key,
                VECTOR_RETIREMENT_PROGRESS_MAX_BYTES,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(retained, original_progress);
        let fence = TableCatalogObjectMutationFence::default();
        let authority = store
            .read_bucket_retirement_authority(&bucket, &fence)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(authority.record, *event.authority);
        assert_eq!(CatalogMetadataRefRecordV1::from(&authority.reference), event.authority_ref);
    });
}

#[test]
#[serial_test::serial]
fn catalog_retirement_native_ack_resumes_production_entry_with_original_proof() {
    run_native_vector_delete_test("catalog-retirement-native-ack", || async {
        let (store, resource, _fixture) = evidence::tests::completed_native_resource().await;
        let bucket = resource.bucket.to_handle().unwrap();
        let (registration, observed) =
            interrupt_one_confirmed_target(resource.bucket.clone(), CatalogRetirementObservedPhase::TargetProgressPublished);
        let first = prepare_with_actual_bucket_writer(&store, &bucket).await;
        assert!(
            matches!(first, Err(TableCatalogStoreError::Unavailable(message)) if message == "injected original cleanup owner interruption")
        );
        let event = observed
            .lock()
            .clone()
            .expect("real native success and durable ACK were observed");
        drop(registration);
        let target = event.target.as_ref().unwrap();
        let original_ack = target.progress.targets[usize::from(target.ordinal)].clone();
        assert_eq!(original_ack.state, VectorCatalogRetirementTargetState::DeleteAcknowledged);
        assert!(
            store
                .backend
                .read_object_limited(store.catalog_bucket(), &target.target.object_key, VECTOR_BUCKET_RETIREMENT_PAGE_MAX_BYTES)
                .await
                .unwrap()
                .is_none()
        );
        let again = ObjectTableCatalogStore::for_vector_scope(store.backend.clone(), bucket.clone())
            .await
            .unwrap();
        prepare_with_actual_bucket_writer(&again, &bucket).await.unwrap();
        let object = store
            .backend
            .read_object_limited(
                store.catalog_bucket(),
                &target.progress_ref.object_key,
                VECTOR_RETIREMENT_PROGRESS_MAX_BYTES,
            )
            .await
            .unwrap()
            .unwrap();
        let progress: VectorBucketCatalogRetirementProgressPageV1 = decode_vector_maintenance_record(&object.data).unwrap();
        assert_eq!(progress.targets[usize::from(target.ordinal)], original_ack);
        let fence = TableCatalogObjectMutationFence::default();
        let authority = store
            .read_bucket_retirement_authority(&bucket, &fence)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(authority.record, *event.authority);
        assert_eq!(CatalogMetadataRefRecordV1::from(&authority.reference), event.authority_ref);
        let descriptor = store
            .bucket_retirement_resource_by_identity(&authority.record, &resource, &fence)
            .await
            .unwrap();
        store
            .visit_bucket_retirement_proof(&authority.record, &descriptor, &fence, |_| Ok(()))
            .await
            .unwrap();
        assert!(
            store
                .next_bucket_catalog_source(&bucket, None, &fence)
                .await
                .unwrap()
                .is_none()
        );
    });
}
