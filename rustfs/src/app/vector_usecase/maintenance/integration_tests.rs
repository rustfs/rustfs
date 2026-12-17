// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::app::gating_test_env::run_large_stack_test;
use crate::app::vector_usecase::{Backend, tests::Fixture};
use crate::table_catalog::*;
use crate::vector::lance::MaintenancePublicationAuthorizer;
use crate::vector::protocol::Request;
use serde_json::json;
use tokio_util::sync::CancellationToken;

pub(super) async fn fixture() -> (Fixture, MaintenanceExecutor, Arc<Catalog>, VectorCatalogEntry, VectorMaintenanceControl) {
    let fixture = Fixture::new().await;
    let bucket = format!("maintenance-{}", uuid::Uuid::new_v4().simple());
    fixture
        .execute(Request::CreateVectorBucket(
            serde_json::from_value(json!({"vectorBucketName":bucket})).unwrap(),
        ))
        .await
        .unwrap();
    fixture
        .execute(Request::CreateIndex(
            serde_json::from_value(json!({
                "vectorBucketName":bucket,"indexName":"maintenance.index","dataType":"float32",
                "dimension":2,"distanceMetric":"euclidean"
            }))
            .unwrap(),
        ))
        .await
        .unwrap();
    let request = Request::GetIndex(
        serde_json::from_value(json!({
            "vectorBucketName":bucket,"indexName":"maintenance.index"
        }))
        .unwrap(),
    );
    let authorized = fixture.service.admit(fixture.verified(request)).await.unwrap();
    let catalog = authorized.catalog.as_ref().unwrap().clone();
    let (guard, entry) = catalog
        .begin_vector_operation(
            authorized.bucket.as_ref().unwrap(),
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("maintenance.index").unwrap(),
        )
        .await
        .unwrap();
    drop(guard);
    let (identity, _) = resolve_identity(&fixture.app, &fixture.credentials.access_key).await.unwrap();
    let config = VectorMaintenanceRuntimeConfig::default();
    let source = Arc::new(source::MaintenanceSource {
        app: fixture.app.clone(),
        backend: Backend::new_with_managed_candidate_reader(
            fixture.app.object_store(),
            Arc::new(super::super::dataset::CandidateReader::default()),
        ),
        identity: VectorMaintenanceExecutionIdentityV1::try_new(identity.account().into(), *identity.user_generation()).unwrap(),
        policy: VectorMaintenancePolicyV1::try_new(900, 60, 3, 5, 300).unwrap(),
        gc_scan: parking_lot::Mutex::new(None),
    });
    let executor = MaintenanceExecutor::new(fixture.app.clone(), identity, fixture.service.limits, source);
    let control = VectorMaintenanceControl::new(
        CancellationToken::new(),
        tokio::time::Instant::now() + std::time::Duration::from_secs(60),
        VectorMaintenanceBudgets::new(&config, None).unwrap(),
    );
    (fixture, executor, catalog, entry, control)
}

async fn update_text_field(fixture: &Fixture, bucket: &str, operation: &str, field: &str) {
    fixture
        .execute(Request::UpdateMetadataConfiguration(
            serde_json::from_value(json!({
                "vectorBucketName":bucket, "indexName":"maintenance.index",
                (operation):{"textSearchConfigurations":[{"metadataKey":field}]}
            }))
            .expect("parse metadata update"),
        ))
        .await
        .expect("submit metadata update");
}

#[test]
#[serial_test::serial]
fn vector_text_build_dispatches_without_discovery_and_recovers_queue_overflow() {
    use tokio::time::{Duration, timeout};

    run_large_stack_test("vector-targeted-text-maintenance", || async {
        let (fixture, executor, catalog, initial, _) = fixture().await;
        let source = executor.source.clone();
        let config = VectorMaintenanceRuntimeConfig {
            enabled: false,
            execution_account: source.identity.account().to_owned(),
            // One compute slot and one control slot.
            queue_capacity: std::num::NonZeroUsize::new(2).unwrap(),
            text_build_requests: Some(fixture.service.server.text_build_requests.clone()),
            ..Default::default()
        };
        let mut scheduler = VectorMaintenanceScheduler::new(
            config,
            source.backend.clone(),
            source.clone(),
            Arc::new(executor),
            source.identity.clone(),
            None,
        )
        .unwrap();
        let token = CancellationToken::new();
        let bucket = initial.head().resource_identity().vector_bucket().unwrap();
        let name = bucket.public_name().as_str();
        update_text_field(&fixture, name, "add", "title").await;
        assert_eq!(scheduler.start_ready(&token).await.unwrap(), 0, "empty index");
        fixture
            .execute(Request::PutVectors(
                serde_json::from_value(json!({
                    "vectorBucketName":name, "indexName":"maintenance.index",
                    "vectors":[{"key":"existing","data":{"float32":[0.0,1.0]},"metadata":{"body":"amber"}}]
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        update_text_field(&fixture, name, "delete", "title").await;
        assert_eq!(scheduler.start_ready(&token).await.unwrap(), 0, "deletion only");
        update_text_field(&fixture, name, "add", "body").await;

        let checkpoint = async || {
            let (_, entry) = catalog
                .begin_vector_operation(bucket, initial.head().namespace(), initial.head().name())
                .await
                .unwrap();
            source
                .text_build_checkpoint(&VectorMaintenanceHeadV1::from_entry(&entry).unwrap())
                .unwrap()
        };

        // Drive only the queue from the initial publication through activation.
        for completed_batches in [0, 1] {
            assert_eq!(checkpoint().await.unwrap().1, completed_batches);
            assert_eq!(scheduler.start_ready(&token).await.unwrap(), 1);
            let report = scheduler.join_next().await.unwrap();
            assert_eq!(report.completed, 1, "{report:?}");
        }
        assert_eq!(scheduler.start_ready(&token).await.unwrap(), 0, "active index");
        assert!(checkpoint().await.is_none());

        // A stale notification occupies the only compute slot. The new build
        // remains committed and discoverable even though admission was full.
        fixture
            .service
            .server
            .text_build_requests
            .submit(&initial, (uuid::Uuid::new_v4(), 0));
        update_text_field(&fixture, name, "add", "title").await;
        let pending = checkpoint().await.unwrap();
        assert_eq!(scheduler.start_ready(&token).await.unwrap(), 1);
        assert_eq!(scheduler.join_next().await.unwrap().skipped, 1);
        assert_eq!(scheduler.start_ready(&token).await.unwrap(), 0);
        assert_eq!(checkpoint().await, Some(pending));

        let runtime = tokio::spawn(run_vector(
            scheduler,
            fixture.service.server.clone(),
            Duration::from_secs(300),
            Duration::from_secs(30),
            token.clone(),
        ));
        timeout(Duration::from_secs(60), async {
            while checkpoint().await.is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("startup scan recovers a full queue");
        token.cancel();
        runtime.await.unwrap().unwrap();
    });
}

#[test]
#[serial_test::serial]
fn vector_text_build_reopens_after_a_competing_batch_with_periodic_maintenance_disabled() {
    use std::num::{NonZeroU16, NonZeroUsize};
    use tokio::time::{Duration, Instant, timeout};

    temp_env::with_vars(
        [
            (rustfs_config::ENV_S3VECTORS_ENABLE, Some("true")),
            (ENV_S3VECTORS_MAINTENANCE_ENABLE, None),
            (ENV_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT, None),
        ],
        || {
            run_large_stack_test("vector-required-text-maintenance", || async {
                let (mut fixture, _, catalog, initial, _) = fixture().await;
                let resource = initial.head().resource_identity();
                let bucket = resource.vector_bucket().expect("Vector bucket");
                let public_name = bucket.public_name().as_str();
                let read = async || {
                    let (_, entry) = catalog
                        .begin_vector_operation(bucket, initial.head().namespace(), initial.head().name())
                        .await
                        .expect("read current index");
                    entry
                };
                let put = async |key: &str| {
                    fixture
                        .execute(Request::PutVectors(
                            serde_json::from_value(json!({
                                "vectorBucketName":public_name, "indexName":"maintenance.index",
                                "vectors":[{"key":key,"data":{"float32":[0.0,1.0]},"metadata":{"body":"amber"}}]
                            }))
                            .expect("parse put"),
                        ))
                        .await
                        .expect("put vector");
                };
                put("before").await;
                update_text_field(&fixture, public_name, "add", "body").await;
                let discovered = read().await;
                let interrupted = interrupt_text_build(&fixture, &catalog, &discovered).await;
                put("after-discovery").await;
                let (first, second) = tokio::join!(
                    run_text_build_batch(fixture.app.clone(), catalog.clone(), &discovered),
                    run_text_build_batch(fixture.app.clone(), catalog.clone(), &discovered)
                );
                let results = [first.expect("worker one"), second.expect("worker two")];
                assert_eq!(
                    results
                        .iter()
                        .filter(|result| matches!(
                            result,
                            VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Succeeded)
                        ))
                        .count(),
                    1
                );
                assert_eq!(
                    results
                        .iter()
                        .filter(|result| matches!(
                            result,
                            VectorMaintenanceWorkerResult::Skipped(VectorMaintenanceNotEligible::ResourceChanged)
                        ))
                        .count(),
                    1
                );
                let checkpoint = |entry: &VectorCatalogEntry| {
                    LanceManifestAdapter::<Backend>::text_build_checkpoint(entry.head().format_descriptor())
                        .expect("decode checkpoint")
                };
                let pending = read().await;
                assert_eq!(checkpoint(&pending).expect("one batch completed").1, 1);
                let shutdown = CancellationToken::new();
                // A fresh server slot has no pending notification from the accepted API call.
                let reopened = crate::runtime_sources::ServerContextSlot::new();
                assert!(reopened.install(fixture.app.clone()));
                fixture.service.server = reopened.clone();
                let runtime = spawn(reopened, None, &shutdown);
                let wait_active = async || {
                    timeout(Duration::from_secs(60), async {
                        loop {
                            let entry = read().await;
                            // The foreground put superseded the interrupted job.
                            // Its original head is absent from the active checkpoint.
                            let recovered = catalog
                                .read_vector_maintenance_job(resource, interrupted)
                                .await
                                .unwrap()
                                .unwrap();
                            if checkpoint(&entry).is_none() && *recovered.job().state() == VectorMaintenanceJobState::Succeeded {
                                assert_eq!(
                                    *VectorMaintenanceHeadV1::from_entry(&entry)
                                        .expect("active head")
                                        .entry_version(),
                                    3
                                );
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(25)).await;
                        }
                    })
                    .await
                    .expect("restart resolves the superseded job and reaches ACTIVE");
                };
                wait_active().await;
                update_text_field(&fixture, public_name, "add", "title").await;
                wait_active().await;
                crate::startup_shutdown::stop_catalog_background_task(Some(runtime))
                    .await
                    .expect("drain required jobs");
                let budget = VectorMaintenanceDiscoveryBudget::new(
                    CancellationToken::new(),
                    Instant::now() + Duration::from_secs(30),
                    NonZeroUsize::new(64).unwrap(),
                );
                let (jobs, next) = catalog
                    .list_vector_maintenance_jobs(resource, None, NonZeroU16::new(16).unwrap(), &budget)
                    .await
                    .expect("read build jobs")
                    .into_parts();
                assert!(next.is_none());
                assert!(jobs.len() >= 4);
                for job in jobs {
                    assert_eq!(*job.job().kind(), VectorMaintenanceKind::TextBuild);
                    assert_eq!(*job.job().state(), VectorMaintenanceJobState::Succeeded);
                }
            })
        },
    );
}

async fn interrupt_text_build(fixture: &Fixture, catalog: &Catalog, entry: &VectorCatalogEntry) -> uuid::Uuid {
    let head = entry.head();
    let resource = head.resource_identity();
    let observed = catalog
        .read_vector_maintenance_resource(resource, head.namespace(), head.name())
        .await
        .unwrap();
    let (account, _) = resolve_identity(&fixture.app, "").await.unwrap();
    let identity = VectorMaintenanceExecutionIdentityV1::try_new(account.account().into(), *account.user_generation()).unwrap();
    let spec = VectorMaintenanceSemanticSpec::try_new(
        VectorMaintenanceResourceV1::try_new(resource, head.namespace(), head.name()).unwrap(),
        VectorMaintenanceKind::TextBuild,
        VectorMaintenanceOrigin::MetadataUpdate,
        VectorMaintenanceInputV1::try_new(observed.head().cloned(), None, None).unwrap(),
        identity.clone(),
        None,
        VectorMaintenancePolicyV1::try_new(900, 60, 3, 1, 1).unwrap(),
    )
    .unwrap();
    let job = catalog
        .create_vector_maintenance_job(VectorMaintenanceJobSpec::from_semantic(spec).unwrap())
        .await
        .unwrap();
    let id = *job.job().job_id();
    let claim = catalog
        .claim_vector_maintenance_job(
            resource,
            id,
            VectorMaintenanceClaimCondition::from_snapshot(&job, observed),
            VectorMaintenanceWorker::try_new("interrupted-worker".into(), uuid::Uuid::new_v4(), identity).unwrap(),
            uuid::Uuid::new_v4(),
        )
        .await
        .unwrap();
    let VectorMaintenanceClaimOutcome::Acquired(work) = claim else {
        panic!("expected a new text build lease");
    };
    let dispatch = catalog.begin_vector_maintenance_dispatch(work.lease()).await.unwrap();
    let interrupted = catalog
        .finish_vector_maintenance_job(
            &dispatch,
            *work.snapshot().job().revision(),
            VectorMaintenanceExecutionOutcome::Unknown {
                reason: VectorMaintenanceFailureCode::Interrupted,
            },
        )
        .await
        .unwrap();
    assert_eq!(*interrupted.job().state(), VectorMaintenanceJobState::RecoveryRequired);
    id
}

#[test]
#[serial_test::serial]
fn vector_maintenance_preparation_uses_real_iam_and_preserves_manifest() {
    run_large_stack_test("vector-maintenance-preparation", || async {
        let (_fixture, executor, catalog, before, control) = fixture().await;
        let resource = before.head().resource_identity().clone();
        let commit_id =
            vector_maintenance_enroll_commit_id(&resource, &VectorMaintenanceHeadV1::from_entry(&before).unwrap()).unwrap();
        executor
            .prepare(
                catalog.clone(),
                VectorMaintenancePreparationAction::EnrollCurrent {
                    expected: Box::new(before.clone()),
                    commit_id,
                },
                control.clone(),
            )
            .await
            .expect("ordinary Vector IAM permission authorizes real manifest validation");
        let (guard, after) = catalog
            .begin_vector_operation(resource.vector_bucket().unwrap(), before.head().namespace(), before.head().name())
            .await
            .unwrap();
        assert_eq!(*VectorMaintenanceHeadV1::from_entry(&after).unwrap().entry_version(), 4);
        assert_eq!(after.head().metadata(), before.head().metadata());
        drop(guard);
        let head = VectorMaintenanceHeadV1::from_entry(&after).unwrap();
        executor
            .prepare(
                catalog.clone(),
                VectorMaintenancePreparationAction::PrepareGc {
                    resource: VectorMaintenanceResourceV1::try_new(&resource, after.head().namespace(), after.head().name())
                        .unwrap(),
                    kind: VectorMaintenanceKind::HistoryGc,
                    expected_head: Box::new(head.clone()),
                },
                control,
            )
            .await
            .unwrap();
        let snapshot = catalog
            .read_vector_maintenance_resource(&resource, after.head().namespace(), after.head().name())
            .await
            .unwrap();
        assert_eq!(snapshot.head(), Some(&head), "ALL retention does not retire Active history");
    });
}

#[test]
#[serial_test::serial]
fn vector_gc_stale_discovery_preserves_newer_progress() {
    use std::num::NonZeroUsize;

    run_large_stack_test("vector-gc-stale-discovery", || async {
        let (fixture, executor, catalog, initial, control) = fixture().await;
        let entry = initial.head();
        let identity = entry.resource_identity();
        let resource = VectorMaintenanceResourceV1::try_new(identity, entry.namespace(), entry.name()).unwrap();
        let kind = VectorMaintenanceKind::HistoryGc;
        let previous = VectorMaintenanceHeadV1::from_entry(&initial).unwrap();
        executor
            .prepare(
                catalog.clone(),
                VectorMaintenancePreparationAction::EnrollCurrent {
                    expected: Box::new(initial.clone()),
                    commit_id: vector_maintenance_enroll_commit_id(identity, &previous).unwrap(),
                },
                control.clone(),
            )
            .await
            .unwrap();
        let current_head = async || {
            catalog
                .read_vector_maintenance_resource(identity, entry.namespace(), entry.name())
                .await
                .unwrap()
                .head()
                .unwrap()
                .clone()
        };
        let cursor = |head| {
            Arc::new(source::GcContinuation {
                resource: resource.clone(),
                kind,
                head,
                next_key: format!("{}data/a.lance", identity.dataset_prefix()),
                _memory: control.reserve_memory(1024).unwrap(),
            })
        };
        let old = cursor(current_head().await);
        executor.source.replace_gc_continuation(None, Some(old.clone()));
        let discover = async || {
            let budget = VectorMaintenanceDiscoveryBudget::new(
                CancellationToken::new(),
                tokio::time::Instant::now() + std::time::Duration::from_secs(30),
                NonZeroUsize::new(64).unwrap(),
            );
            // The resource listing has ended; only a saved GC page can emit another target.
            executor
                .source
                .next_targets(Some(&VectorMaintenanceDiscoveryCursor::default()), NonZeroUsize::new(1).unwrap(), &budget)
                .await
                .unwrap()
                .targets
        };
        let mut targets = discover().await;
        let Some(VectorMaintenanceTarget::PrepareGc { expected_head, .. }) = targets.pop() else {
            panic!("expected the saved GC page");
        };
        assert_eq!(*expected_head, old.head);
        let prepare = async |head| {
            executor
                .prepare(
                    catalog.clone(),
                    VectorMaintenancePreparationAction::PrepareGc {
                        resource: resource.clone(),
                        kind,
                        expected_head: Box::new(head),
                    },
                    control.clone(),
                )
                .await
        };
        fixture
            .execute(Request::PutVectors(
                serde_json::from_value(json!({
                    "vectorBucketName":identity.vector_bucket().unwrap().public_name().as_str(),
                    "indexName":entry.name().as_str(),
                    "vectors":[{"key":"changed","data":{"float32":[1.0,0.0]}}]
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        let new = cursor(current_head().await);
        assert_ne!(old.head, new.head);
        executor.source.replace_gc_continuation(Some(&old), Some(new.clone()));
        assert!(prepare(old.head.clone()).await.is_err());
        assert!(Arc::ptr_eq(executor.source.gc_scan.lock().as_ref().unwrap(), &new));
        // A previously admitted page must not overwrite the new cursor on completion.
        executor.source.replace_gc_continuation(Some(&old), None);
        assert!(Arc::ptr_eq(executor.source.gc_scan.lock().as_ref().unwrap(), &new));

        executor.source.replace_gc_continuation(Some(&new), Some(old.clone()));
        assert!(prepare(*expected_head).await.is_err());
        assert!(discover().await.is_empty());
        prepare(new.head.clone())
            .await
            .expect("subsequent discovery can start at the new head");
    });
}

#[test]
#[serial_test::serial]
fn vector_maintenance_preparation_rechecks_explicit_deny_before_manifest_access() {
    run_large_stack_test("vector-maintenance-preparation-denied", || async {
        let (fixture, executor, catalog, before, control) = fixture().await;
        fixture
            .set_statements(json!([
                {"Effect":"Allow","Action":"s3vectors:*","Resource":"*"},
                {"Effect":"Deny","Action":"s3vectors:GetVectors","Resource":"*"}
            ]))
            .await;
        let resource = before.head().resource_identity().clone();
        let head = VectorMaintenanceHeadV1::from_entry(&before).unwrap();
        let commit_id = vector_maintenance_enroll_commit_id(&resource, &head).unwrap();
        assert!(
            executor
                .prepare(
                    catalog.clone(),
                    VectorMaintenancePreparationAction::EnrollCurrent {
                        expected: Box::new(before.clone()),
                        commit_id,
                    },
                    control
                )
                .await
                .is_err()
        );
        let snapshot = catalog
            .read_vector_maintenance_resource(&resource, before.head().namespace(), before.head().name())
            .await
            .unwrap();
        assert_eq!(snapshot.head(), Some(&head), "denied preparation must leave the original Catalog head");
        assert!(snapshot.maintenance().is_none());
    });
}

#[test]
#[serial_test::serial]
fn vector_maintenance_publication_rechecks_current_vector_policy() {
    run_large_stack_test("vector-maintenance-publication-policy", || async {
        let (fixture, executor, catalog, before, control) = fixture().await;
        let resource = before.head().resource_identity().clone();
        let commit_id =
            vector_maintenance_enroll_commit_id(&resource, &VectorMaintenanceHeadV1::from_entry(&before).unwrap()).unwrap();
        executor
            .prepare(
                catalog.clone(),
                VectorMaintenancePreparationAction::EnrollCurrent {
                    expected: Box::new(before.clone()),
                    commit_id,
                },
                control,
            )
            .await
            .unwrap();
        let snapshot = catalog
            .read_vector_maintenance_resource(&resource, before.head().namespace(), before.head().name())
            .await
            .unwrap();
        let spec = VectorMaintenanceSemanticSpec::try_new(
            VectorMaintenanceResourceV1::try_new(&resource, before.head().namespace(), before.head().name()).unwrap(),
            VectorMaintenanceKind::AnnBuild,
            VectorMaintenanceOrigin::Periodic,
            VectorMaintenanceInputV1::try_new(snapshot.head().cloned(), None, None).unwrap(),
            executor.source.identity.clone(),
            None,
            executor.source.policy.clone(),
        )
        .unwrap();
        let job = catalog
            .create_vector_maintenance_job(VectorMaintenanceJobSpec::from_semantic(spec).unwrap())
            .await
            .unwrap();
        let claim = catalog
            .claim_vector_maintenance_job(
                &resource,
                *job.job().job_id(),
                VectorMaintenanceClaimCondition::from_snapshot(&job, snapshot),
                VectorMaintenanceWorker::try_new(
                    "publication-test".into(),
                    uuid::Uuid::new_v4(),
                    executor.source.identity.clone(),
                )
                .unwrap(),
                uuid::Uuid::new_v4(),
            )
            .await
            .unwrap();
        let VectorMaintenanceClaimOutcome::Acquired(work) = claim else {
            panic!("the actual maintenance job must be acquired");
        };
        let dispatch = Arc::new(catalog.begin_vector_maintenance_dispatch(work.lease()).await.unwrap());
        let authorization = MaintenancePublicationAuthorization {
            source: executor.source.clone(),
            catalog: catalog.clone(),
            dispatch,
            access: ManagedObjectAccess::try_from_parts(
                resource.vector_bucket().unwrap().clone(),
                resource.table_id().clone(),
                resource.dataset_prefix(),
                std::collections::BTreeSet::from([ManagedObjectOperation::CreateOnly]),
            )
            .unwrap(),
        };
        authorization
            .authorize(&resource, before.head().metadata())
            .await
            .expect("Vector permissions authorize publication while ordinary S3 remains denied");
        fixture
            .set_statements(json!([
                {"Effect":"Allow","Action":"s3vectors:GetVectors","Resource":"*"},
                {"Effect":"Deny","Action":"s3vectors:PutVectors","Resource":"*"}
            ]))
            .await;
        assert!(matches!(
            authorization.authorize(&resource, before.head().metadata()).await,
            Err(crate::vector::lance::LanceManifestError::Catalog(TableCatalogStoreError::Io {
                classification: CatalogIoErrorKind::Denied,
                ..
            }))
        ));
    });
}

fn fresh_control() -> VectorMaintenanceControl {
    VectorMaintenanceControl::new(
        CancellationToken::new(),
        tokio::time::Instant::now() + std::time::Duration::from_secs(60),
        VectorMaintenanceBudgets::new(&VectorMaintenanceRuntimeConfig::default(), None).unwrap(),
    )
}

#[test]
#[serial_test::serial]
fn vector_maintenance_deleted_gc_reuses_complete_proof_after_first_batch() {
    use crate::app::storage_api::object_usecase::StorageObjectOptions;
    use crate::app::storage_api::object_usecase::contract::object::ObjectOperations;
    use crate::app::storage_api::test::RUSTFS_META_BUCKET;
    use crate::app::storage_api::vector_usecase::StorageError;
    use std::num::{NonZeroU16, NonZeroUsize};
    use time::{Duration, OffsetDateTime};

    run_large_stack_test("vector-maintenance-deleted-gc-batches", || async {
        let (fixture, executor, catalog, initial, _) = fixture().await;
        let identity = initial.head().resource_identity().clone();
        let bucket = identity.vector_bucket().unwrap().clone();
        let public_name = bucket.public_name().as_str();
        for index in 0..18 {
            fixture
                .execute(Request::PutVectors(
                    serde_json::from_value(json!({
                        "vectorBucketName":public_name,"indexName":"maintenance.index",
                        "vectors":[{"key":format!("key-{index}"),"data":{"float32":[1.0,2.0]}}]
                    }))
                    .unwrap(),
                ))
                .await
                .unwrap();
        }
        let (guard, current) = catalog
            .begin_vector_operation(&bucket, initial.head().namespace(), initial.head().name())
            .await
            .unwrap();
        drop(guard);
        executor
            .prepare(
                catalog.clone(),
                VectorMaintenancePreparationAction::EnrollCurrent {
                    commit_id: vector_maintenance_enroll_commit_id(
                        &identity,
                        &VectorMaintenanceHeadV1::from_entry(&current).unwrap(),
                    )
                    .unwrap(),
                    expected: Box::new(current),
                },
                fresh_control(),
            )
            .await
            .unwrap();
        let snapshot = catalog
            .read_vector_maintenance_resource(&identity, initial.head().namespace(), initial.head().name())
            .await
            .unwrap();
        let resource =
            VectorMaintenanceResourceV1::try_new(&identity, initial.head().namespace(), initial.head().name()).unwrap();
        let executor = Arc::new(executor);
        let compact = VectorMaintenanceSemanticSpec::try_new(
            resource.clone(),
            VectorMaintenanceKind::Compaction,
            VectorMaintenanceOrigin::Periodic,
            VectorMaintenanceInputV1::try_new(snapshot.head().cloned(), None, None).unwrap(),
            executor.source.identity.clone(),
            None,
            executor.source.policy.clone(),
        )
        .unwrap();
        let compact = catalog
            .create_vector_maintenance_job(VectorMaintenanceJobSpec::from_semantic(compact).unwrap())
            .await
            .unwrap();
        let result = execute_vector_maintenance_job(
            catalog.as_ref().clone(),
            resource.clone(),
            *compact.job().job_id(),
            VectorMaintenanceWorker::try_new("native-compaction".into(), uuid::Uuid::new_v4(), executor.source.identity.clone())
                .unwrap(),
            VectorMaintenanceExecutionContext {
                identity: executor.source.identity.clone(),
                source: executor.source.clone(),
                executor: executor.clone(),
            },
            fresh_control(),
        )
        .await
        .unwrap();
        assert!(matches!(
            result,
            VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Succeeded)
        ));
        let compacted = catalog
            .read_vector_maintenance_resource(&identity, initial.head().namespace(), initial.head().name())
            .await
            .unwrap();
        let rows = fixture
            .execute(Request::GetVectors(
                serde_json::from_value(json!({
                    "vectorBucketName": public_name, "indexName": "maintenance.index",
                    "keys": (0..18).map(|index| format!("key-{index}")).collect::<Vec<_>>(), "returnData": true
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        let crate::vector::protocol::Response::GetVectors(rows) = rows else {
            panic!("the Vector API must return the requested rows after Compaction");
        };
        assert_eq!(rows.vectors.len(), 18, "Compaction must preserve all committed keys");
        assert_ne!(
            compacted.head(),
            snapshot.head(),
            "native Compaction must publish through the authorized Catalog path"
        );
        let guard = catalog.begin_vector_maintenance_resource_operation(&compacted).await.unwrap();
        let observed = catalog
            .read_vector_maintenance_test_job_with_guard(&guard, *compact.job().job_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*observed.job().state(), VectorMaintenanceJobState::Succeeded);
        let observed = catalog
            .inspect_vector_maintenance_evidence_with_guard(&guard, &observed)
            .await
            .expect("the real Compaction result must be observable through its immutable source copies");
        let result = serde_json::to_value(&observed.result.as_ref().unwrap().result).unwrap();
        assert_eq!(result["effect"], "PUBLISHED");
        assert_eq!(result["job_id"], compact.job().job_id().to_string());
        let stages = result["stages"].as_array().unwrap();
        assert_eq!(stages.len(), 2);
        let job = catalog
            .read_vector_maintenance_test_job_with_guard(&guard, *compact.job().job_id())
            .await
            .unwrap()
            .unwrap();
        let prefix = job.observed_object().object_key().as_str().rsplit_once("jobs/").unwrap().0;
        for (stage, name) in stages.iter().zip(["reserve-fragments", "rewrite"]) {
            assert_eq!(stage["stage"], name);
            assert_eq!(stage["outcome"], "COMMITTED");
            assert!(result["commit_refs"].as_array().unwrap().contains(&stage["commit_ref"]));
            let reference: CatalogMetadataRefRecordV1 = serde_json::from_value(stage["commit_ref"].clone()).unwrap();
            let exact = CatalogMetadataRef::try_from(&reference).unwrap();
            assert_eq!(
                exact.object_key().as_str(),
                format!("{prefix}sources/{}.json", exact.content_sha256().to_hex())
            );
            let (log, original) = catalog
                .read_vector_maintenance_test_stage_commit_with_guard(&guard, &job, name)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(serde_json::to_value(&log).unwrap()["commit_id"], stage["commit_id"]);
            assert_eq!(serde_json::to_value(&log).unwrap()["status"], "COMMITTED");
            let copied = executor
                .source
                .backend
                .read_object_limited(
                    RUSTFS_META_BUCKET,
                    exact.object_key().as_str(),
                    usize::try_from(exact.content_length()).unwrap(),
                )
                .await
                .unwrap()
                .unwrap();
            let original_bytes = executor
                .source
                .backend
                .read_object_limited(
                    RUSTFS_META_BUCKET,
                    original.object_key().as_str(),
                    usize::try_from(original.content_length()).unwrap(),
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(CatalogMetadataRef::from_read(exact.object_key().clone(), &copied).unwrap(), exact);
            assert_eq!(
                CatalogMetadataRef::from_read(original.object_key().clone(), &original_bytes).unwrap(),
                original
            );
            assert_eq!(copied.data, original_bytes.data);
        }
        let (bound, adapter) = executor
            .preparation_adapter(
                catalog.clone(),
                guard.clone(),
                uuid::Uuid::new_v4(),
                crate::app::object::ManagedMaintenancePreparationPurpose::GarbageCollectionPlanning,
                fresh_control(),
            )
            .await
            .unwrap();
        let history = bound.read_vector_maintenance_history_with_guard(&guard).await.unwrap();
        let refs = adapter
            .collect_references(history[0].metadata(), history[0].format_descriptor())
            .await
            .unwrap();
        assert!(refs.len() > 32, "the actual Lance graph must require multiple deletion batches");
        drop(adapter);
        drop(bound);
        drop(guard);

        // Backdate native metadata without changing any referenced bytes or body identity.
        let native = fixture.app.object_store();
        let old_time = OffsetDateTime::now_utc() - Duration::seconds(1800);
        for reference in &refs {
            let key = reference.object_key().as_str();
            let mut info = native
                .get_object_info(identity.storage_bucket_id(), key, &StorageObjectOptions::default())
                .await
                .unwrap();
            let body_revision = info.data_dir;
            info.metadata_only = true;
            info.mod_time = Some(old_time);
            let changed = native
                .copy_object(
                    identity.storage_bucket_id(),
                    key,
                    identity.storage_bucket_id(),
                    key,
                    &mut info,
                    &StorageObjectOptions::default(),
                    &StorageObjectOptions {
                        mod_time: Some(old_time),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(changed.data_dir, body_revision, "timestamp injection must retain the referenced body");
            assert_eq!(changed.mod_time, Some(old_time));
        }
        fixture
            .execute(Request::DeleteIndex(
                serde_json::from_value(json!({
                    "vectorBucketName":public_name,"indexName":"maintenance.index"
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        let snapshot = catalog
            .read_vector_maintenance_resource(&identity, initial.head().namespace(), initial.head().name())
            .await
            .unwrap();
        assert_eq!(snapshot.state(), VectorMaintenanceResourceState::Deleted);
        let resource =
            VectorMaintenanceResourceV1::try_new(&identity, initial.head().namespace(), initial.head().name()).unwrap();
        let expected_head = snapshot.head().unwrap().clone();
        let mut completed_batches = 0;
        let mut removed = 0;
        for _ in 0..8 {
            executor
                .prepare(
                    catalog.clone(),
                    VectorMaintenancePreparationAction::PrepareGc {
                        resource: resource.clone(),
                        kind: VectorMaintenanceKind::HistoryGc,
                        expected_head: Box::new(expected_head.clone()),
                    },
                    fresh_control(),
                )
                .await
                .expect("later GC batches must retain the original complete reference proof");
            let budget = VectorMaintenanceDiscoveryBudget::new(
                CancellationToken::new(),
                tokio::time::Instant::now() + std::time::Duration::from_secs(30),
                NonZeroUsize::new(64).unwrap(),
            );
            let (jobs, continuation) = catalog
                .list_vector_maintenance_jobs(&identity, None, NonZeroU16::new(64).unwrap(), &budget)
                .await
                .unwrap()
                .into_parts();
            assert!(continuation.is_none(), "this fixture must fit in one job discovery page");
            for job in jobs
                .into_iter()
                .filter(|job| *job.job().state() == VectorMaintenanceJobState::Queued)
            {
                let result = execute_vector_maintenance_job(
                    catalog.as_ref().clone(),
                    resource.clone(),
                    *job.job().job_id(),
                    VectorMaintenanceWorker::try_new(
                        "gc-batch-test".into(),
                        uuid::Uuid::new_v4(),
                        executor.source.identity.clone(),
                    )
                    .unwrap(),
                    VectorMaintenanceExecutionContext {
                        identity: executor.source.identity.clone(),
                        source: executor.source.clone(),
                        executor: executor.clone(),
                    },
                    fresh_control(),
                )
                .await
                .unwrap();
                assert!(matches!(
                    result,
                    VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Succeeded)
                ));
                completed_batches += 1;
            }
            removed = 0;
            for reference in &refs {
                match native
                    .get_object_info(
                        identity.storage_bucket_id(),
                        reference.object_key().as_str(),
                        &StorageObjectOptions::default(),
                    )
                    .await
                {
                    Ok(_) => {}
                    Err(StorageError::ObjectNotFound(_, _)) => removed += 1,
                    Err(error) => panic!("unexpected native observation error: {error}"),
                }
            }
            if completed_batches == 1 {
                assert!(
                    removed > 0 && removed < refs.len(),
                    "the first physical deletion must precede a later proof preparation"
                );
            }
            if removed == refs.len() {
                break;
            }
        }
        assert!(completed_batches >= 2, "the real worker must complete multiple retirement plans");
        assert_eq!(removed, refs.len(), "every unprotected historical file must be physically removed");
    });
}

#[test]
#[serial_test::serial]
fn vector_maintenance_gc_planning_rechecks_changed_resource_tags() {
    run_large_stack_test("vector-maintenance-gc-tag-policy", || async {
        let (fixture, executor, catalog, initial, _) = fixture().await;
        let identity = initial.head().resource_identity().clone();
        let public_name = identity.vector_bucket().unwrap().public_name().as_str();
        let index = fixture
            .execute(Request::GetIndex(
                serde_json::from_value(json!({
                    "vectorBucketName": public_name, "indexName": "maintenance.index"
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        let crate::vector::protocol::Response::GetIndex(index) = index else {
            panic!("the fixture must expose its actual Index ARN");
        };
        fixture
            .execute(Request::TagResource(
                serde_json::from_value(json!({
                    "resourceArn": index.index.index_arn, "tags": {"project":"search"}
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        fixture
            .set_statements(json!([
                {"Effect":"Allow","Action":"s3vectors:TagResource","Resource":"*"},
                {"Effect":"Allow","Action":["s3vectors:GetVectors","s3vectors:DeleteVectors"],"Resource":"*",
                 "Condition":{"StringEquals":{"aws:ResourceTag/project":"search"}}},
                {"Effect":"Deny","Action":"s3:*","Resource":"*"}
            ]))
            .await;
        let snapshot = catalog
            .read_vector_maintenance_resource(&identity, initial.head().namespace(), initial.head().name())
            .await
            .unwrap();
        let guard = catalog.begin_vector_maintenance_resource_operation(&snapshot).await.unwrap();
        let (_bound, adapter) = executor
            .preparation_adapter(
                catalog.clone(),
                guard.clone(),
                uuid::Uuid::new_v4(),
                crate::app::object::ManagedMaintenancePreparationPurpose::GarbageCollectionPlanning,
                fresh_control(),
            )
            .await
            .unwrap();
        adapter
            .collect_references(initial.head().metadata(), initial.head().format_descriptor())
            .await
            .expect("current resource tags authorize real managed reads");
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            fixture.execute(Request::TagResource(
                serde_json::from_value(json!({"resourceArn":index.index.index_arn,"tags":{"project":"revoked"}})).unwrap(),
            )),
        )
        .await
        .expect("tag mutation must complete while GC planning holds its shared protection")
        .unwrap();
        let error = adapter
            .collect_references(initial.head().metadata(), initial.head().format_descriptor())
            .await
            .expect_err("the same preparation must reject reads after its resource-tag condition is revoked");
        let mut source: Option<&(dyn std::error::Error + 'static)> = Some(&error);
        let mut denied = false;
        while let Some(current) = source {
            let api = match current.downcast_ref::<ManagedObjectError>() {
                Some(ManagedObjectError::Api(api)) => Some(api),
                _ => current.downcast_ref::<ApiError>(),
            };
            if let Some(api) = api {
                denied |= api.code == rustfs_s3_types::S3ErrorCode::AccessDenied;
            }
            source = current.source();
        }
        assert!(denied, "the actual failure must retain the IAM denial: {error:?}");
        guard.check_held().unwrap();
    });
}

#[path = "pagination_session_tests.rs"]
mod pagination_session_tests;

#[test]
#[serial_test::serial]
fn vector_maintenance_deleted_discovery_refreshes_enrolled_intent_before_recovery() {
    use crate::app::storage_api::test::RUSTFS_META_BUCKET;
    use std::num::{NonZeroU16, NonZeroUsize};

    run_large_stack_test("vector-maintenance-deleted-discovery", || async {
        let (fixture, executor, catalog, initial, _) = fixture().await;
        let executor = Arc::new(executor);
        let identity = initial.head().resource_identity().clone();
        fixture
            .execute(Request::DeleteIndex(
                serde_json::from_value(json!({
                    "vectorBucketName": identity.vector_bucket().unwrap().public_name().as_str(),
                    "indexName": initial.head().name().as_str()
                }))
                .expect("valid deletion request"),
            ))
            .await
            .expect("actual logical deletion");
        let budget = |calls| {
            VectorMaintenanceDiscoveryBudget::new(
                CancellationToken::new(),
                tokio::time::Instant::now() + std::time::Duration::from_secs(30),
                NonZeroUsize::new(calls).expect("nonzero discovery calls"),
            )
        };
        let mut page = executor
            .source
            .next_targets(None, NonZeroUsize::new(1).unwrap(), &budget(64))
            .await
            .expect("discover the actual Deleted resource");
        assert!(page.failures.is_empty());
        assert_eq!(page.targets.len(), 1);
        let VectorMaintenanceTarget::Preparation {
            resource,
            kind,
            expected,
        } = page.targets.pop().unwrap()
        else {
            panic!("unenrolled Deleted resource must require preparation");
        };
        assert_eq!(resource.identity().unwrap(), identity);
        assert_eq!(kind, VectorMaintenancePreparationKind::Deleted);
        let previous = CatalogMetadataRef::try_from(&expected).expect("exact pre-enrollment reference");
        let cursor = page.next_cursor.expect("resource discovery remains active");
        assert_eq!(cursor.active_buckets.len(), 1);
        assert_eq!(cursor.active_buckets[0].resource_stage, VectorMaintenanceResourceStage::Recovery);
        let observed = cursor.active_buckets[0].current_resource.as_ref().unwrap();
        assert_eq!(observed.source_intent(), Some(&previous));
        assert!(observed.maintenance().is_none());
        let result = execute_vector_maintenance_preparation(
            catalog.as_ref().clone(),
            resource.clone(),
            kind,
            expected,
            VectorMaintenanceExecutionContext {
                identity: executor.source.identity.clone(),
                source: executor.source.clone(),
                executor: executor.clone(),
            },
            fresh_control(),
        )
        .await
        .expect("real enrollment preparation succeeds");
        assert!(matches!(result, VectorMaintenanceWorkerResult::Prepared));
        let current = catalog
            .read_vector_maintenance_resource(&identity, initial.head().namespace(), initial.head().name())
            .await
            .expect("reread enrolled deletion");
        let current_ref = current.source_intent().expect("current deletion reference").clone();
        assert!(current.maintenance().is_some());
        assert_eq!(current_ref.object_key(), previous.object_key());
        assert!(current_ref.content_length() > previous.content_length());
        assert_ne!(current_ref.content_sha256(), previous.content_sha256());
        assert_ne!(current_ref.body_revision(), previous.body_revision());
        let read = executor
            .source
            .backend
            .read_object_limited(
                RUSTFS_META_BUCKET,
                current_ref.object_key().as_str(),
                usize::try_from(current_ref.content_length()).unwrap(),
            )
            .await
            .expect("read actual enrolled bytes")
            .expect("enrolled intent exists");
        assert_eq!(
            CatalogMetadataRef::from_read(current_ref.object_key().clone(), &read).unwrap(),
            current_ref
        );

        let stale = executor
            .prepare(
                catalog.clone(),
                VectorMaintenancePreparationAction::PrepareRecovery {
                    resource: resource.clone(),
                    kind: VectorMaintenanceKind::DeleteRecovery,
                    expected_source: VectorMaintenanceSourceV1::try_new(
                        VectorMaintenanceSourceKind::DeleteIntent,
                        (&previous).into(),
                    )
                    .unwrap(),
                },
                fresh_control(),
            )
            .await;
        assert!(
            matches!(stale, Err(VectorMaintenanceExecutionError::Catalog(TableCatalogStoreError::Conflict(message)))
            if message == "delete recovery source changed before preparation")
        );
        let (jobs, continuation) = catalog
            .list_vector_maintenance_jobs(&identity, None, NonZeroU16::new(8).unwrap(), &budget(64))
            .await
            .expect("inspect jobs after stale rejection")
            .into_parts();
        assert!(jobs.is_empty() && continuation.is_none());
        assert_eq!(
            catalog
                .read_vector_maintenance_resource(&identity, initial.head().namespace(), initial.head().name())
                .await
                .unwrap(),
            current
        );

        let limited = budget(1);
        let page = executor
            .source
            .next_targets(Some(&cursor), NonZeroUsize::new(1).unwrap(), &limited)
            .await
            .expect("exhausted refresh budget preserves continuation");
        assert!(page.targets.is_empty() && page.failures.is_empty());
        assert_eq!(limited.remaining_calls(), 0);
        let cursor = page.next_cursor.expect("budget exhaustion retains the cursor");
        assert_eq!(cursor.active_buckets[0].resource_stage, VectorMaintenanceResourceStage::Recovery);
        assert_eq!(
            cursor.active_buckets[0].current_resource.as_ref().unwrap().source_intent(),
            Some(&previous)
        );
        let mut page = executor
            .source
            .next_targets(Some(&cursor), NonZeroUsize::new(1).unwrap(), &budget(64))
            .await
            .expect("refresh before deriving the recovery input");
        assert!(page.failures.is_empty());
        assert_eq!(page.targets.len(), 1);
        let VectorMaintenanceTarget::PrepareRecovery {
            resource: selected,
            kind,
            expected_source,
        } = page.targets.pop().unwrap()
        else {
            panic!("enrolled deletion must expose its recovery input");
        };
        assert_eq!(selected, resource);
        assert_eq!(kind, VectorMaintenanceKind::DeleteRecovery);
        assert_eq!(*expected_source.kind(), VectorMaintenanceSourceKind::DeleteIntent);
        assert_eq!(CatalogMetadataRef::try_from(expected_source.reference()).unwrap(), current_ref);
        executor
            .prepare(
                catalog.clone(),
                VectorMaintenancePreparationAction::PrepareRecovery {
                    resource: selected,
                    kind,
                    expected_source,
                },
                fresh_control(),
            )
            .await
            .expect("current exact deletion input prepares recovery");
        let (jobs, continuation) = catalog
            .list_vector_maintenance_jobs(&identity, None, NonZeroU16::new(8).unwrap(), &budget(64))
            .await
            .expect("read the actual recovery job")
            .into_parts();
        assert!(continuation.is_none());
        assert_eq!(jobs.len(), 1);
        let job = jobs[0].job();
        assert_eq!(job.resource(), &resource);
        assert_eq!(*job.kind(), VectorMaintenanceKind::DeleteRecovery);
        assert_eq!(*job.state(), VectorMaintenanceJobState::Queued);
        let copied = CatalogMetadataRef::try_from(job.input().source().as_ref().unwrap().reference()).unwrap();
        assert_ne!(copied.object_key(), current_ref.object_key());
        assert_eq!(copied.content_sha256(), current_ref.content_sha256());
        assert_eq!(copied.content_length(), current_ref.content_length());
        let bytes = executor
            .source
            .backend
            .read_object_limited(
                RUSTFS_META_BUCKET,
                copied.object_key().as_str(),
                usize::try_from(copied.content_length()).unwrap(),
            )
            .await
            .expect("read exact persisted recovery source")
            .expect("immutable recovery source exists");
        assert_eq!(CatalogMetadataRef::from_read(copied.object_key().clone(), &bytes).unwrap(), copied);
        assert_eq!(bytes.data, read.data);
    });
}

#[test]
#[serial_test::serial]
fn vector_system_maintenance_executes_active_dual_gate_history_gc() {
    use crate::app::storage_api::object_usecase::StorageObjectOptions;
    use crate::app::storage_api::object_usecase::contract::object::{ListOperations as _, ObjectOperations as _};
    use crate::app::storage_api::test::RUSTFS_META_BUCKET;
    use crate::app::storage_api::vector_usecase::StorageError;
    use crate::vector::protocol::Response;
    use std::num::{NonZeroU16, NonZeroUsize};
    use time::{Duration, OffsetDateTime};

    run_large_stack_test("vector-system-active-dual-gate-gc", || async {
        let (fixture, _, catalog, initial, _) = fixture().await;
        let identity = initial.head().resource_identity().clone();
        let bucket = identity.vector_bucket().unwrap().clone();
        let public_name = bucket.public_name().as_str();
        let native = fixture.app.object_store();
        let data_prefix = format!("{}data/", identity.dataset_prefix());
        let put = async |vectors: serde_json::Value| {
            fixture
                .execute(Request::PutVectors(
                    serde_json::from_value(json!({
                        "vectorBucketName": public_name, "indexName": "maintenance.index", "vectors": vectors
                    }))
                    .unwrap(),
                ))
                .await
                .unwrap();
        };
        put(json!([{"key":"removed","data":{"float32":[1.0, 0.0]}}])).await;
        let files = native
            .clone()
            .list_objects_v2(identity.storage_bucket_id(), &data_prefix, None, None, 32, false, None, false)
            .await
            .unwrap();
        assert_eq!(files.objects.len(), 1);
        let retired_data = files.objects[0].name.clone();
        fixture
            .execute(Request::DeleteVectors(
                serde_json::from_value(json!({
                    "vectorBucketName":public_name, "indexName":"maintenance.index", "keys":["removed"]
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        put(json!([
            {"key":"cursor-a","data":{"float32":[1.0,0.0]}},
            {"key":"cursor-b","data":{"float32":[0.0,1.0]}}
        ]))
        .await;
        let (guard, idle) = catalog
            .begin_vector_operation(&bucket, initial.head().namespace(), initial.head().name())
            .await
            .unwrap();
        let cursor_manifest = idle.head().metadata().object_key().clone();
        drop(guard);
        let expired_time = OffsetDateTime::now_utc() - Duration::hours(2);
        let backdate = async |bucket: &str, key: &str| {
            native
                .put_object_metadata(
                    bucket,
                    key,
                    &StorageObjectOptions {
                        mod_time: Some(expired_time),
                        ..Default::default()
                    },
                )
                .await
                .expect("backdate immutable fixture without changing its body revision");
        };
        let created = native
            .clone()
            .list_objects_v2(
                identity.storage_bucket_id(),
                &identity.dataset_prefix(),
                None,
                None,
                1000,
                false,
                None,
                false,
            )
            .await
            .unwrap();
        assert!(!created.is_truncated);
        for object in created.objects {
            backdate(identity.storage_bucket_id(), &object.name).await;
        }

        let list = async |token: Option<String>| {
            let response = fixture
                .execute(Request::ListVectors(
                    serde_json::from_value(json!({
                        "vectorBucketName":public_name, "indexName":"maintenance.index", "maxResults":1, "nextToken":token
                    }))
                    .unwrap(),
                ))
                .await
                .expect("list the same snapshot");
            let Response::ListVectors(page) = response else {
                panic!("expected ListVectors response");
            };
            page
        };
        let first_page = list(None).await;
        let token = first_page.next_token.expect("a two-row snapshot must paginate");
        assert_eq!(first_page.vectors.len(), 1);
        for index in 0..18 {
            fixture
                .execute(Request::PutVectors(
                    serde_json::from_value(json!({
                        "vectorBucketName": public_name,
                        "indexName": "maintenance.index",
                        "vectors": [{"key": format!("sys-key-{index}"), "data": {"float32": [1.0, 2.0]}}]
                    }))
                    .unwrap(),
                ))
                .await
                .unwrap();
        }

        let (sys_identity, _) = resolve_identity(&fixture.app, "").await.unwrap();
        assert_eq!(sys_identity.account(), SYSTEM_MAINTENANCE_ACCOUNT);
        let source = Arc::new(source::MaintenanceSource {
            app: fixture.app.clone(),
            backend: Backend::new_with_managed_candidate_reader(
                fixture.app.object_store(),
                Arc::new(super::super::dataset::CandidateReader::default()),
            ),
            identity: VectorMaintenanceExecutionIdentityV1::try_new(
                sys_identity.account().into(),
                *sys_identity.user_generation(),
            )
            .unwrap(),
            policy: VectorMaintenancePolicyV1::try_new(900, 60, 3, 5, 300).unwrap(),
            gc_scan: parking_lot::Mutex::new(None),
        });
        let sys_executor = Arc::new(MaintenanceExecutor::new(
            fixture.app.clone(),
            sys_identity,
            fixture.service.limits,
            source,
        ));

        let (guard, current) = catalog
            .begin_vector_operation(&bucket, initial.head().namespace(), initial.head().name())
            .await
            .unwrap();
        drop(guard);
        sys_executor
            .prepare(
                catalog.clone(),
                VectorMaintenancePreparationAction::EnrollCurrent {
                    commit_id: vector_maintenance_enroll_commit_id(
                        &identity,
                        &VectorMaintenanceHeadV1::from_entry(&current).unwrap(),
                    )
                    .unwrap(),
                    expected: Box::new(current),
                },
                fresh_control(),
            )
            .await
            .expect("built-in sys:vector-maintenance must authorize index enrollment");

        let enrolled = catalog
            .read_vector_maintenance_resource(&identity, initial.head().namespace(), initial.head().name())
            .await
            .unwrap();
        let guard = catalog.begin_vector_maintenance_resource_operation(&enrolled).await.unwrap();
        let history = catalog.read_vector_maintenance_history_with_guard(&guard).await.unwrap();
        assert!(history.len() > 18, "fixture must exceed the 16-version count gate");
        let oldest_manifest = history.last().unwrap().metadata().object_key().as_str().to_owned();
        let cursor_position = history
            .iter()
            .position(|version| version.metadata().object_key() == &cursor_manifest)
            .unwrap();
        assert!(cursor_position >= 16);
        let paths = crate::table_catalog::test_support::vector_catalog_paths();
        for commit in history[cursor_position..].iter().filter_map(|version| version.commit_id()) {
            let key = paths.commit_log_entry_path(identity.storage_bucket_id(), identity.table_id().as_str(), commit.as_str());
            backdate(RUSTFS_META_BUCKET, &key).await;
        }
        drop(guard);

        let resource =
            VectorMaintenanceResourceV1::try_new(&identity, initial.head().namespace(), initial.head().name()).unwrap();
        let run_gc = async |kind: VectorMaintenanceKind| {
            for pass in 0..10 {
                let current_snapshot = catalog
                    .read_vector_maintenance_resource(&identity, initial.head().namespace(), initial.head().name())
                    .await
                    .unwrap();
                let expected_head = current_snapshot.head().unwrap().clone();
                sys_executor
                    .prepare(
                        catalog.clone(),
                        VectorMaintenancePreparationAction::PrepareGc {
                            resource: resource.clone(),
                            kind,
                            expected_head: Box::new(expected_head),
                        },
                        fresh_control(),
                    )
                    .await
                    .unwrap();
                let budget = VectorMaintenanceDiscoveryBudget::new(
                    CancellationToken::new(),
                    tokio::time::Instant::now() + std::time::Duration::from_secs(30),
                    NonZeroUsize::new(64).unwrap(),
                );
                let (jobs, _) = catalog
                    .list_vector_maintenance_jobs(&identity, None, NonZeroU16::new(64).unwrap(), &budget)
                    .await
                    .unwrap()
                    .into_parts();
                for job in jobs
                    .into_iter()
                    .filter(|job| *job.job().state() == VectorMaintenanceJobState::Queued)
                {
                    let plan_ref = CatalogMetadataRef::try_from(job.job().input().plan_ref().as_ref().unwrap()).unwrap();
                    let evidence = catalog.retirement_plan_evidence_for_test(&plan_ref).await;
                    match kind {
                        VectorMaintenanceKind::HistoryGc => assert!(
                            evidence
                                .history_refs()
                                .iter()
                                .all(|reference| reference.object_key.ends_with(".manifest")),
                            "active history batches retire only manifest roots"
                        ),
                        VectorMaintenanceKind::OrphanGc => assert!(
                            evidence.history_refs().is_empty(),
                            "a new orphan plan must not copy history from prior retirement batches"
                        ),
                        _ => unreachable!(),
                    }
                    let outcome = execute_vector_maintenance_job(
                        catalog.as_ref().clone(),
                        resource.clone(),
                        *job.job().job_id(),
                        VectorMaintenanceWorker::try_new(
                            "sys-history-gc".into(),
                            uuid::Uuid::new_v4(),
                            sys_executor.source.identity.clone(),
                        )
                        .unwrap(),
                        VectorMaintenanceExecutionContext {
                            identity: sys_executor.source.identity.clone(),
                            source: sys_executor.source.clone(),
                            executor: sys_executor.clone(),
                        },
                        fresh_control(),
                    )
                    .await
                    .unwrap();
                    assert!(matches!(
                        outcome,
                        VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Succeeded)
                    ));
                }
                if sys_executor.source.gc_scan.lock().is_none() {
                    assert!(pass > 0, "GC must traverse more than one object page");
                    return;
                }
            }
            panic!("GC did not finish its bounded pages");
        };
        run_gc(VectorMaintenanceKind::HistoryGc).await;

        assert!(matches!(
            native
                .get_object_info(identity.storage_bucket_id(), &oldest_manifest, &StorageObjectOptions::default())
                .await,
            Err(StorageError::ObjectNotFound(_, _))
        ));
        native
            .get_object_info(identity.storage_bucket_id(), &retired_data, &StorageObjectOptions::default())
            .await
            .expect("history cleanup retires manifest roots before their data");
        run_gc(VectorMaintenanceKind::OrphanGc).await;
        assert!(matches!(
            native
                .get_object_info(identity.storage_bucket_id(), &retired_data, &StorageObjectOptions::default())
                .await,
            Err(StorageError::ObjectNotFound(_, _))
        ));
        let second_page = list(Some(token)).await;
        assert!(second_page.next_token.is_none());
        assert_eq!(second_page.vectors.len(), 1);
        let mut keys = [first_page.vectors[0].key.as_str(), second_page.vectors[0].key.as_str()];
        keys.sort_unstable();
        assert_eq!(keys, ["cursor-a", "cursor-b"]);
    });
}
