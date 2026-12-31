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
            (ENV_S3VECTORS_MAINTENANCE_ENABLE, Some("off")),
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
                let checkpoint = |entry: &VectorCatalogEntry| {
                    LanceManifestAdapter::<Backend>::text_build_checkpoint(entry.head().format_descriptor())
                        .expect("decode checkpoint")
                };
                let expected = checkpoint(&discovered).expect("pending text build at discovery");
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
                        .filter(|result| match result {
                            VectorMaintenanceWorkerResult::Skipped(VectorMaintenanceNotEligible::ResourceChanged) => true,
                            VectorMaintenanceWorkerResult::TextRetry {
                                resource: deferred,
                                checkpoint: pending,
                                diagnostic: None,
                                ..
                            } => *pending == expected && deferred.identity().is_ok_and(|id| &id == resource),
                            _ => false,
                        })
                        .count(),
                    1,
                    "competing TextBuild worker must skip or defer the same batch: {results:?}"
                );
                let pending = read().await;
                assert_eq!(
                    checkpoint(&pending),
                    Some((expected.0, 1)),
                    "one batch completed for the discovered build"
                );
                let shutdown = CancellationToken::new();
                // A fresh server slot has no pending notification from the accepted API call.
                let reopened = crate::runtime_sources::ServerContextSlot::new();
                assert!(reopened.install(fixture.app.clone()));
                fixture.service.server = reopened.clone();
                let runtime = spawn(reopened, None, &shutdown);
                let wait_active = async |phase_label: &'static str| {
                    let res = timeout(Duration::from_secs(60), async {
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
                    .await;
                    if res.is_err() {
                        let entry = read().await;
                        let recovered = catalog
                            .read_vector_maintenance_job(resource, interrupted)
                            .await
                            .unwrap()
                            .unwrap();
                        panic!(
                            "wait_active({phase_label}) timed out: checkpoint={:?}, entry_version={}, recovered_state={:?}, attempt={}",
                            checkpoint(&entry),
                            VectorMaintenanceHeadV1::from_entry(&entry).unwrap().entry_version(),
                            recovered.job().state(),
                            recovered.job().attempt(),
                        );
                    }
                };
                wait_active("first").await;
                update_text_field(&fixture, public_name, "add", "title").await;
                wait_active("second").await;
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
fn retired_vector_gc_page_is_not_rediscovered_after_another_worker_deletes_the_bucket() {
    use std::num::NonZeroUsize;
    use std::time::Duration;

    run_large_stack_test("retired-vector-gc-page", || async {
        let (fixture, executor, _catalog, initial, control) = fixture().await;
        let entry = initial.head();
        let identity = entry.resource_identity();
        let bucket = identity.vector_bucket().expect("vector bucket");
        let name = bucket.public_name().as_str();
        let source = executor.source.clone();
        let mut scheduler = VectorMaintenanceScheduler::new(
            VectorMaintenanceRuntimeConfig {
                execution_account: source.identity.account().to_owned(),
                ..Default::default()
            },
            source.backend.clone(),
            source.clone(),
            Arc::new(executor),
            source.identity.clone(),
            None,
        )
        .expect("create scheduler");
        let resource =
            VectorMaintenanceResourceV1::try_new(identity, entry.namespace(), entry.name()).expect("original resource");
        let reservation = control.reserve_memory(1024).expect("reserve cursor memory");
        let retained = Arc::downgrade(&reservation);
        source.replace_gc_continuation(
            None,
            Some(Arc::new(source::GcContinuation {
                resource,
                kind: VectorMaintenanceKind::HistoryGc,
                head: VectorMaintenanceHeadV1::from_entry(&initial).expect("original head"),
                next_key: format!("{}data/a.lance", identity.dataset_prefix()),
                _memory: reservation,
            })),
        );
        let token = CancellationToken::new();
        let budget = VectorMaintenanceDiscoveryBudget::new(
            token.clone(),
            tokio::time::Instant::now() + Duration::from_secs(60),
            NonZeroUsize::new(64).expect("discovery budget"),
        );
        let discover = async || {
            source
                .next_targets(Some(&VectorMaintenanceDiscoveryCursor::default()), NonZeroUsize::MIN, &budget)
                .await
                .expect("scan saved GC pages")
                .targets
        };
        let target = discover().await.pop().expect("saved GC page");
        let queued = scheduler
            .prepare_target(target, &budget)
            .await
            .expect("prepare GC")
            .expect("GC work");
        assert!(scheduler.push_test_target(queued).expect("queue GC before deletion"));

        // A separate maintenance runtime reclaims the bucket while the original page is queued.
        fixture
            .execute(Request::DeleteIndex(
                serde_json::from_value(json!({
                    "vectorBucketName": name, "indexName": "maintenance.index"
                }))
                .expect("index deletion request"),
            ))
            .await
            .expect("delete index");
        fixture
            .execute(Request::DeleteVectorBucket(
                serde_json::from_value(json!({
                    "vectorBucketName": name
                }))
                .expect("bucket deletion request"),
            ))
            .await
            .expect("delete bucket");
        let shutdown = CancellationToken::new();
        let mut cleanup = spawn(fixture.service.server.clone(), None, &shutdown);
        let reclaimed = tokio::time::timeout(Duration::from_secs(30), async {
            while lookup_pending_vector_bucket_retirement(&source.backend, bucket)
                .await
                .expect("retirement status")
                .is_some()
            {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await;
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(10), cleanup.join_result())
            .await
            .expect("drain cleanup")
            .expect("cleanup task")
            .expect("cleanup succeeded");
        reclaimed.expect("physical bucket reclaimed");
        assert_eq!(scheduler.start_ready(&token).await.expect("dispatch the old page"), 1);
        let report = scheduler.drain().await;
        assert_eq!((report.skipped, report.failed), (1, 0), "{report:?}");
        assert!(!scheduler.has_failure());
        assert!(discover().await.is_empty(), "retired GC page must not be emitted again");
        assert!(source.gc_scan.lock().is_none());
        assert!(retained.upgrade().is_none(), "cursor reservation must be released");
        let cursor = VectorMaintenanceDiscoveryCursor {
            active_buckets: vec![VectorMaintenanceActiveBucketCursor {
                bucket: bucket.clone(),
                resources: None,
                jobs: None,
                retirements: None,
                current_resource: None,
                resource_stage: VectorMaintenanceResourceStage::ExistingJobs,
                has_succeeded_intent_recovery: false,
            }],
            ..Default::default()
        };
        let page = source
            .next_targets(Some(&cursor), NonZeroUsize::MIN, &budget)
            .await
            .expect("resume cursor");
        assert!(page.failures.is_empty() && page.targets.is_empty() && page.next_cursor.is_none());
    });
}

#[test]
#[serial_test::serial]
fn vector_gc_skips_lance_reads_for_fresh_pages_before_bucket_deletion() {
    use crate::app::storage_api::object_usecase::StorageObjectOptions;
    use crate::app::storage_api::test::contract::object::ObjectOperations as _;

    run_large_stack_test("vector-gc-fresh-page", || async {
        let (fixture, executor, catalog, initial, control) = fixture().await;
        let head = initial.head();
        let identity = head.resource_identity();
        let resource = VectorMaintenanceResourceV1::try_new(identity, head.namespace(), head.name()).unwrap();
        let bucket = identity.vector_bucket().unwrap().public_name().as_str();
        let commit_id =
            vector_maintenance_enroll_commit_id(identity, &VectorMaintenanceHeadV1::from_entry(&initial).unwrap()).unwrap();
        executor
            .prepare(
                catalog.clone(),
                VectorMaintenancePreparationAction::EnrollCurrent {
                    commit_id,
                    expected: Box::new(initial.clone()),
                },
                control,
            )
            .await
            .expect("enroll the new index");

        let prepare = async |kind, state| {
            let snapshot = catalog
                .read_vector_maintenance_resource(identity, head.namespace(), head.name())
                .await
                .unwrap();
            assert_eq!(snapshot.state(), state);
            let control = fresh_control();
            executor
                .prepare(
                    catalog.clone(),
                    VectorMaintenancePreparationAction::PrepareGc {
                        resource: resource.clone(),
                        expected_head: Box::new(snapshot.head().unwrap().clone()),
                        kind,
                    },
                    control.clone(),
                )
                .await
                .expect("prepare GC for a newly created manifest");
            let io = control.telemetry().snapshot();
            assert_eq!(io.io_write_ops, 0, "{state:?} {kind:?}");
            io.io_read_ops
        };
        let history = VectorMaintenanceKind::HistoryGc;
        let orphan = VectorMaintenanceKind::OrphanGc;
        let deleted = VectorMaintenanceResourceState::Deleted;
        assert_eq!(prepare(orphan, VectorMaintenanceResourceState::Active).await, 0);
        fixture
            .execute(Request::DeleteIndex(
                serde_json::from_value(json!({"vectorBucketName":bucket,"indexName":head.name().as_str()})).unwrap(),
            ))
            .await
            .expect("delete the last index");
        assert_eq!(prepare(history, deleted).await, 0);
        assert_eq!(prepare(orphan, deleted).await, 0);

        // One full page of fresh objects precedes a mixed page with an aged orphan.
        let storage = identity.storage_bucket_id();
        let key = |index| format!("{}data/{index:02}.lance", identity.dataset_prefix());
        for index in 0..=32 {
            executor
                .source
                .backend
                .put_object(storage, &key(index), vec![0x42; 32], TableCatalogPutPrecondition::Any)
                .await
                .expect("seed a fresh dataset object");
        }
        fixture
            .app
            .object_store()
            .put_object_metadata(
                storage,
                &key(32),
                &StorageObjectOptions {
                    mod_time: Some(OffsetDateTime::now_utc() - time::Duration::minutes(20)),
                    ..Default::default()
                },
            )
            .await
            .expect("backdate the final orphan");
        assert_eq!(prepare(history, deleted).await, 0);
        assert!(executor.source.gc_scan.lock().is_some(), "continue past the fresh page");
        assert!(prepare(history, deleted).await > 0, "check the mixed page against live references");
        assert!(executor.source.gc_scan.lock().is_none(), "finish the last page");
        fixture
            .execute(Request::DeleteVectorBucket(
                serde_json::from_value(json!({"vectorBucketName":bucket})).unwrap(),
            ))
            .await
            .expect("unbind the empty bucket");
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
        let mut retired = resource.bucket().clone();
        retired.bucket_incarnation = uuid::Uuid::new_v4();
        executor.source.on_bucket_retired(&retired.to_handle().unwrap());
        assert!(Arc::ptr_eq(executor.source.gc_scan.lock().as_ref().unwrap(), &new));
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

#[test]
#[serial_test::serial]
fn vector_compaction_superseded_before_reservation_preserves_foreground_write() {
    use crate::app::storage_api::test::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

    run_large_stack_test("vector-compaction-before-reservation", || async {
        let (fixture, executor, catalog, initial, control) = fixture().await;
        let entry = initial.head();
        let identity = entry.resource_identity();
        let bucket = identity.vector_bucket().expect("Vector bucket").public_name().as_str();
        let resource = VectorMaintenanceResourceV1::try_new(identity, entry.namespace(), entry.name()).expect("resource");
        let original = VectorMaintenanceHeadV1::from_entry(&initial).expect("initial head");
        executor
            .prepare(
                catalog.clone(),
                VectorMaintenancePreparationAction::EnrollCurrent {
                    expected: Box::new(initial.clone()),
                    commit_id: vector_maintenance_enroll_commit_id(identity, &original).expect("enrollment ID"),
                },
                control,
            )
            .await
            .expect("enroll index");
        let put = async |key: &str, data: [f32; 2]| {
            fixture
                .execute(Request::PutVectors(
                    serde_json::from_value(json!({
                        "vectorBucketName":bucket,"indexName":"maintenance.index","vectors":[{"key":key,"data":{"float32":data}}]
                    }))
                    .expect("PutVectors request"),
                ))
                .await
                .expect("commit foreground vector");
        };
        put("first", [1.0, 2.0]).await;
        put("second", [3.0, 4.0]).await;
        let current = async || {
            catalog
                .read_vector_maintenance_resource(identity, entry.namespace(), entry.name())
                .await
                .expect("read active index")
        };
        let before = current().await;
        let base = before.head().expect("compaction input");
        let spec = VectorMaintenanceSemanticSpec::try_new(
            resource.clone(),
            VectorMaintenanceKind::Compaction,
            VectorMaintenanceOrigin::Periodic,
            VectorMaintenanceInputV1::try_new(Some(base.clone()), None, None).expect("compaction input"),
            executor.source.identity.clone(),
            None,
            executor.source.policy.clone(),
        )
        .expect("compaction spec");
        let job = catalog
            .create_vector_maintenance_job(VectorMaintenanceJobSpec::from_semantic(spec).expect("job identity"))
            .await
            .expect("queue compaction");
        let job_id = *job.job().job_id();
        let stage = vector_maintenance_stage_commit_id(job_id, 1, "reserve-fragments").expect("reservation ID");
        let version = std::path::Path::new(&base.binding().metadata.object_key)
            .file_stem()
            .and_then(|stem| stem.to_str())
            .and_then(|stem| stem.parse::<u64>().ok())
            .expect("base manifest version");
        let candidate = format!("{}_versions/{}/{}.manifest", identity.dataset_prefix(), stage.as_str(), version + 1);
        // Hold the exact reservation candidate after Lance checked its input and before Catalog publication.
        let barrier =
            PutObjectCommitBarrier::install(identity.storage_bucket_id(), &candidate, PutObjectCommitPause::AfterNamespace);
        let worker =
            VectorMaintenanceWorker::try_new("compaction".into(), uuid::Uuid::new_v4(), executor.source.identity.clone())
                .expect("maintenance worker");
        let mut run = execute_vector_maintenance_job(
            catalog.as_ref().clone(),
            resource,
            job_id,
            worker,
            VectorMaintenanceExecutionContext {
                identity: executor.source.identity.clone(),
                source: executor.source.clone(),
                executor: Arc::new(executor),
            },
            fresh_control(),
        );
        let foreground = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::select! {
                result = &mut run => panic!("compaction ended before the reservation candidate: {result:?}"),
                () = barrier.wait_until_paused() => {}
            }
            put("first", [5.0, 6.0]).await;
            current().await
        })
        .await
        .expect("timed out waiting for the reservation candidate and foreground update");
        assert_ne!(foreground.head(), before.head());
        barrier.release();
        let result = tokio::time::timeout(std::time::Duration::from_secs(30), run)
            .await
            .expect("compaction worker timed out")
            .expect("a superseded reservation must return its durable outcome");
        assert!(matches!(
            result,
            VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::RecoveryRequired)
        ));
        let guard = catalog
            .begin_vector_maintenance_resource_operation(&foreground)
            .await
            .expect("foreground head must remain current");
        let recorded = catalog
            .read_vector_maintenance_test_job_with_guard(&guard, job_id)
            .await
            .expect("read compaction job")
            .expect("durable compaction job");
        assert_eq!(*recorded.job().state(), VectorMaintenanceJobState::RecoveryRequired);
        assert_eq!(*recorded.job().failure(), Some(VectorMaintenanceFailureCode::Conflict));
        assert!(
            catalog
                .read_vector_maintenance_test_stage_commit_with_guard(&guard, &recorded, "reserve-fragments")
                .await
                .expect("read reservation stage")
                .is_none()
        );
        drop(guard);
        let crate::vector::protocol::Response::GetVectors(mut rows) = fixture
            .execute(Request::GetVectors(
                serde_json::from_value(json!({
                    "vectorBucketName":bucket,"indexName":"maintenance.index","keys":["first","second"],"returnData":true
                }))
                .expect("GetVectors request"),
            ))
            .await
            .expect("read committed vectors")
        else {
            panic!("expected GetVectors response");
        };
        rows.vectors.sort_by(|left, right| left.key.cmp(&right.key));
        assert_eq!(rows.vectors.len(), 2);
        for (row, (key, data)) in rows.vectors.iter().zip([("first", [5.0, 6.0]), ("second", [3.0, 4.0])]) {
            assert_eq!(row.key, key);
            assert_eq!(row.data.as_ref().expect("vector data").float32, data);
        }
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
fn vector_create_recovery_skips_a_published_intent() {
    use crate::app::storage_api::test::RUSTFS_META_BUCKET;

    run_large_stack_test("vector-create-recovery-superseded", || async {
        let (_fixture, executor, catalog, entry, control) = fixture().await;
        let head = entry.head();
        let identity = head.resource_identity();
        let key = format!(
            "{}{}/create-intent.json",
            catalog
                .paths()
                .table_entries_prefix(identity.storage_bucket_id(), head.namespace()),
            head.name().as_str()
        );
        let mut intent = executor
            .source
            .backend
            .read_object(RUSTFS_META_BUCKET, &key)
            .await
            .unwrap()
            .expect("published create intent");
        // Discovery saw a shorter revision before the entry became active.
        assert!(intent.data.pop().is_some());
        let stale = CatalogMetadataRef::from_read(CatalogObjectKey::try_new(key).unwrap(), &intent).unwrap();
        let result = execute_vector_maintenance_action(
            catalog.as_ref().clone(),
            VectorMaintenancePreparationAction::PrepareRecovery {
                resource: VectorMaintenanceResourceV1::try_new(identity, head.namespace(), head.name()).unwrap(),
                kind: VectorMaintenanceKind::CreateRecovery,
                expected_source: VectorMaintenanceSourceV1::try_new(VectorMaintenanceSourceKind::CreateIntent, (&stale).into())
                    .unwrap(),
            },
            VectorMaintenanceExecutionContext {
                identity: executor.source.identity.clone(),
                source: executor.source.clone(),
                executor: Arc::new(executor),
            },
            control,
        )
        .await
        .expect("stale discovery must not poison the scheduler");
        assert!(matches!(
            result,
            VectorMaintenanceWorkerResult::Skipped(VectorMaintenanceNotEligible::ResourceChanged)
        ));
    });
}

#[test]
#[serial_test::serial]
fn vector_create_recovery_rechecks_the_pending_revision() {
    use crate::app::storage_api::test::RUSTFS_META_BUCKET;
    use crate::table_catalog::test_support::TestCatalogObjectBackend;

    run_large_stack_test("vector-create-recovery-recheck", || async {
        let (_fixture, _, live, entry, _) = fixture().await;
        let head = entry.head();
        let identity = head.resource_identity();
        let bucket = identity.vector_bucket().expect("Vector bucket").clone();
        let key = format!(
            "{}{}/create-intent.json",
            live.paths()
                .table_entries_prefix(identity.storage_bucket_id(), head.namespace()),
            head.name().as_str()
        );
        let published = live
            .backend()
            .read_object(RUSTFS_META_BUCKET, &key)
            .await
            .unwrap()
            .expect("published intent");
        let mut reserved: VectorIndexCreateIntentV1 = serde_json::from_slice(&published.data).unwrap();
        reserved.phase = VectorIndexCreatePhase::Reserved;
        reserved.published_head = None;
        reserved.candidate = None;
        let bytes = serde_json::to_vec(&reserved).unwrap();
        assert!(bytes.len() < published.data.len());

        let backend = TestCatalogObjectBackend::default();
        backend
            .state
            .lock()
            .await
            .bucket_handles
            .insert(identity.storage_bucket_id().to_owned(), bucket.clone());
        let catalog = ObjectTableCatalogStore::for_vector_scope(backend.clone(), bucket)
            .await
            .unwrap();
        backend.seed_object(RUSTFS_META_BUCKET, &key, bytes).await;
        let snapshot = catalog
            .read_vector_maintenance_resource(identity, head.namespace(), head.name())
            .await
            .unwrap();
        assert_eq!(snapshot.state(), VectorMaintenanceResourceState::Pending);
        let expected = snapshot.source_intent().expect("pending intent reference");
        let copy = || MaintenanceExecutor::copy_pending_create_source(&catalog, &snapshot, expected);

        // A single missing read is not proof that the resource disappeared.
        *backend.missing_read_object_path.lock().await = Some(key.clone());
        assert!(matches!(copy().await, Err(TableCatalogStoreError::NotFound(_))));

        // Keep the original discovery snapshot while changing the source before
        // each exact copy. Both a larger revision and absence supersede it.
        backend.seed_object(RUSTFS_META_BUCKET, &key, published.data).await;
        assert!(matches!(copy().await, Err(TableCatalogStoreError::Conflict(_))));
        backend.delete_object(RUSTFS_META_BUCKET, &key).await.unwrap();
        assert!(matches!(copy().await, Err(TableCatalogStoreError::Conflict(_))));
        assert!(backend.state.lock().await.objects.is_empty(), "no stale source was copied");
    });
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
        let mut scan_cursor = None;
        let (resource, kind, expected, cursor) = loop {
            let mut page = executor
                .source
                .next_targets(scan_cursor.as_ref(), NonZeroUsize::new(1).unwrap(), &budget(64))
                .await
                .expect("discover the actual Deleted resource");
            assert!(page.failures.is_empty());
            let Some(target) = page.targets.pop() else {
                scan_cursor = Some(page.next_cursor.expect("continue across shared test buckets"));
                continue;
            };
            let target_identity = match &target {
                VectorMaintenanceTarget::NewJob(spec) => spec.resource().identity().unwrap(),
                VectorMaintenanceTarget::TextBuild { resource, .. }
                | VectorMaintenanceTarget::ExistingJob { resource, .. }
                | VectorMaintenanceTarget::Preparation { resource, .. }
                | VectorMaintenanceTarget::PrepareRecovery { resource, .. }
                | VectorMaintenanceTarget::InspectRetirementRecovery { resource, .. }
                | VectorMaintenanceTarget::PrepareGc { resource, .. } => resource.identity().unwrap(),
            };
            if target_identity != identity {
                scan_cursor = Some(page.next_cursor.expect("continue across shared test buckets"));
                continue;
            }
            let VectorMaintenanceTarget::Preparation {
                resource,
                kind,
                expected,
            } = target
            else {
                panic!("unenrolled Deleted resource must require preparation");
            };
            break (resource, kind, expected, page.next_cursor.expect("resource discovery remains active"));
        };
        assert_eq!(resource.identity().unwrap(), identity);
        assert_eq!(kind, VectorMaintenancePreparationKind::Deleted);
        let previous = CatalogMetadataRef::try_from(&expected).expect("exact pre-enrollment reference");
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

#[test]
#[serial_test::serial]
fn delete_index_auto_reclaims_under_default_and_optimization_disabled_with_faults_and_single_quota_release() {
    use super::fault_test::observed_bucket_accounted_usage;
    use crate::app::storage_api::object_usecase::StorageObjectOptions;
    use crate::app::storage_api::test::{
        RUSTFS_META_BUCKET,
        bucket::quota::{BucketQuota, checker::QuotaChecker},
        contract::{
            list::ListOperations as _,
            object::{ObjectIO as _, ObjectOperations as _},
        },
        data_usage::{apply_bucket_usage_memory_overlay, seed_bucket_usage_memory_for_test},
        set_disk::{initialize_quota_ledger_for_test, retry_quota_reconciliation_for_test},
    };
    use crate::vector::protocol::Response;
    use std::collections::BTreeMap;
    use std::num::{NonZeroU16, NonZeroUsize};
    use time::{Duration, OffsetDateTime};
    use tokio::time::{Duration as TokioDuration, Instant, timeout};

    for enable_override in [None, Some("on"), Some("off")] {
        temp_env::with_vars(
            [
                (rustfs_config::ENV_S3VECTORS_ENABLE, Some("true")),
                (ENV_S3VECTORS_MAINTENANCE_ENABLE, enable_override),
                (ENV_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT, None),
            ],
            move || {
                run_large_stack_test("vector-pr01-delete-index-auto-reclaim", move || async move {
                    let mut fixture = Fixture::new().await;
                    let bucket_name = format!("reclaim-{}", uuid::Uuid::new_v4().simple());
                    fixture
                        .execute(Request::CreateVectorBucket(
                            serde_json::from_value(json!({"vectorBucketName": bucket_name})).unwrap(),
                        ))
                        .await
                        .unwrap();

                    let bucket_req =
                        Request::GetVectorBucket(serde_json::from_value(json!({"vectorBucketName": bucket_name})).unwrap());
                    let admitted = fixture.service.admit(fixture.verified(bucket_req)).await.unwrap();
                    let bucket = admitted.bucket.as_ref().unwrap().clone();
                    drop(admitted);

                    let native = fixture.app.object_store();
                    let catalog = Arc::new(
                        Catalog::for_vector_scope(
                            Backend::new_with_managed_candidate_reader(
                                native.clone(),
                                Arc::new(super::super::dataset::CandidateReader::default()),
                            ),
                            bucket.clone(),
                        )
                        .await
                        .unwrap(),
                    );
                    let storage_bucket = bucket.storage_bucket_id().as_str().to_owned();
                    const QUOTA_OVERLAY_BASELINE: u64 = 1_000_000;
                    let observed_overlay_usage = |target_bucket: &str| {
                        let target_bucket = target_bucket.to_owned();
                        async move {
                            let mut usage = rustfs_data_usage::DataUsageInfo::default();
                            apply_bucket_usage_memory_overlay(&mut usage).await;
                            usage.buckets_usage.get(&target_bucket).map(|entry| entry.size)
                        }
                    };
                    seed_bucket_usage_memory_for_test(&storage_bucket, QUOTA_OVERLAY_BASELINE).await;
                    let metadata_sys = crate::app::storage_api::test::get_global_bucket_metadata_sys().unwrap();
                    let mut quota_checker = QuotaChecker::new(metadata_sys);
                    quota_checker
                        .set_quota_config(&storage_bucket, BucketQuota::new(Some(64 * 1024 * 1024)))
                        .await
                        .unwrap();
                    initialize_quota_ledger_for_test(native.clone(), &storage_bucket)
                        .await
                        .unwrap();
                    assert_eq!(
                        observed_bucket_accounted_usage(&fixture.app, &bucket).await,
                        0,
                        "empty Vector bucket must start at zero accounted quota usage"
                    );
                    assert_eq!(
                        observed_overlay_usage(&storage_bucket).await,
                        Some(QUOTA_OVERLAY_BASELINE),
                        "seeded quota overlay must match baseline before writes"
                    );

                    let expired_time = OffsetDateTime::now_utc() - Duration::hours(2);
                    let populate_and_age_index = async |service_fixture: &Fixture, index_name: &str| {
                        service_fixture
                            .execute(Request::CreateIndex(
                                serde_json::from_value(json!({
                                    "vectorBucketName": bucket_name,
                                    "indexName": index_name,
                                    "dataType": "float32",
                                    "dimension": 2,
                                    "distanceMetric": "euclidean"
                                }))
                                .unwrap(),
                            ))
                            .await
                            .unwrap();

                        // Write >1,050 rows across 3 fragments so both ANN (>=1,024 rows) and Compaction (>=2 fragments)
                        // would trigger if performance optimization were active, plus a paginated QueryVectors session.
                        for batch in 0..3_usize {
                            let vectors = (0..360_usize)
                                .map(|offset| {
                                    let id = batch * 360 + offset;
                                    json!({
                                        "key": format!("vec-{id:04}"),
                                        "data": {"float32": [id as f32, batch as f32]},
                                        "metadata": {"batch": batch}
                                    })
                                })
                                .collect::<Vec<_>>();
                            service_fixture
                                .execute(Request::PutVectors(
                                    serde_json::from_value(json!({
                                        "vectorBucketName": bucket_name,
                                        "indexName": index_name,
                                        "vectors": vectors
                                    }))
                                    .unwrap(),
                                ))
                                .await
                                .unwrap();
                        }
                        let Response::QueryVectors(page) = service_fixture
                            .execute(Request::QueryVectors(
                                serde_json::from_value(json!({
                                    "vectorBucketName": bucket_name,
                                    "indexName": index_name,
                                    "topK": 150,
                                    "queryVector": {"float32": [0.0, 0.0]}
                                }))
                                .unwrap(),
                            ))
                            .await
                            .unwrap()
                        else {
                            panic!("expected QueryVectors response");
                        };
                        assert!(page.next_token.is_some(), "paginated query must persist a .session object");

                        let (guard, entry) = catalog
                            .begin_vector_operation(
                                &bucket,
                                &Namespace::parse("indexes").unwrap(),
                                &CatalogName::parse(index_name).unwrap(),
                            )
                            .await
                            .unwrap();
                        let identity = entry.head().resource_identity().clone();
                        drop(guard);

                        let table_prefix = format!(".rustfs-table/{}/", identity.table_id().as_str());
                        let listed = native
                            .clone()
                            .list_objects_v2(&storage_bucket, &table_prefix, None, None, 1000, false, None, false)
                            .await
                            .unwrap();
                        assert!(!listed.is_truncated && listed.objects.len() >= 8);
                        for object in &listed.objects {
                            native
                                .put_object_metadata(
                                    &storage_bucket,
                                    &object.name,
                                    &StorageObjectOptions {
                                        mod_time: Some(expired_time),
                                        ..Default::default()
                                    },
                                )
                                .await
                                .unwrap();
                        }
                        identity
                    };

                    let build_scheduler =
                        |app: Arc<AppContext>, queue_capacity: usize, requests: Option<Arc<VectorTextBuildRequests>>| async move {
                            let (sys_id, _) = resolve_identity(&app, "").await.unwrap();
                            let exec_id =
                                VectorMaintenanceExecutionIdentityV1::try_new(sys_id.account().into(), *sys_id.user_generation())
                                    .unwrap();
                            let effective = VectorMaintenanceRuntimeConfig::default().with_env_overrides().unwrap();
                            let config = VectorMaintenanceRuntimeConfig {
                                enabled: effective.enabled,
                                execution_account: String::new(),
                                queue_capacity: NonZeroUsize::new(queue_capacity).unwrap(),
                                retry_initial_backoff: TokioDuration::from_secs(1),
                                text_build_requests: Some(
                                    requests.unwrap_or_else(|| Arc::new(VectorTextBuildRequests::default())),
                                ),
                                ..Default::default()
                            };
                            let source = Arc::new(source::MaintenanceSource {
                                app: app.clone(),
                                backend: Backend::new_with_managed_candidate_reader(
                                    app.object_store(),
                                    Arc::new(super::super::dataset::CandidateReader::default()),
                                ),
                                identity: exec_id.clone(),
                                policy: config.job_policy().unwrap(),
                                gc_scan: parking_lot::Mutex::new(None),
                            });
                            let executor =
                                Arc::new(MaintenanceExecutor::new(app, sys_id, fixture.service.limits, source.clone()));
                            VectorMaintenanceScheduler::new(config, source.backend.clone(), source, executor, exec_id, None)
                                .unwrap()
                        };

                    // While workers publish receipts, an unavailable page is not evidence of
                    // completion. Both loops still require a complete snapshot before timeout
                    // and verify the durable records again after stopping the workers.
                    let jobs_complete = async |identity: &CatalogResourceIdentity| {
                        let budget = VectorMaintenanceDiscoveryBudget::new(
                            CancellationToken::new(),
                            Instant::now() + TokioDuration::from_secs(10),
                            NonZeroUsize::new(128).unwrap(),
                        );
                        let page = match catalog
                            .list_vector_maintenance_jobs(identity, None, NonZeroU16::new(64).unwrap(), &budget)
                            .await
                        {
                            Ok(page) => page,
                            Err(TableCatalogStoreError::Unavailable(_)) => return false,
                            Err(error) => panic!("failed to observe maintenance jobs: {error}"),
                        };
                        let (jobs, next) = page.into_parts();
                        next.is_none()
                            && !jobs.is_empty()
                            && jobs
                                .iter()
                                .all(|job| *job.job().state() == VectorMaintenanceJobState::Succeeded)
                    };

                    let verify_single_quota_accounting = async |identity: &CatalogResourceIdentity, expected_bytes: u64| {
                        let budget = VectorMaintenanceDiscoveryBudget::new(
                            CancellationToken::new(),
                            Instant::now() + TokioDuration::from_secs(30),
                            NonZeroUsize::new(128).unwrap(),
                        );
                        let (jobs, next) = catalog
                            .list_vector_maintenance_jobs(identity, None, NonZeroU16::new(64).unwrap(), &budget)
                            .await
                            .unwrap()
                            .into_parts();
                        assert!(next.is_none() && !jobs.is_empty());
                        for job in &jobs {
                            if enable_override == Some("off") {
                                assert!(
                                    job.job().kind().is_necessary_maintenance(),
                                    "unexpected performance optimization job {:?} under enable={enable_override:?}",
                                    job.job().kind()
                                );
                            }
                            assert_eq!(*job.job().state(), VectorMaintenanceJobState::Succeeded);
                        }

                        // Inspect every persisted retirement progress & authorization record to ensure no object key
                        // double-released quota and total released bytes equal the exact populated usage.
                        let maintenance_root = jobs[0]
                            .observed_object()
                            .object_key()
                            .as_str()
                            .split_once("/jobs/")
                            .expect("job path under maintenance root")
                            .0;
                        let prefix = format!("{maintenance_root}/progress/");
                        let progress_files = native
                            .clone()
                            .list_objects_v2(RUSTFS_META_BUCKET, &prefix, None, None, 100, false, None, false)
                            .await
                            .unwrap();
                        assert!(!progress_files.objects.is_empty(), "retirement progress must be recorded");
                        let mut accounted_deletes = BTreeMap::<String, usize>::new();
                        let mut total_released_bytes = 0_u64;
                        for item in progress_files.objects {
                            let mut reader = native
                                .get_object_reader(
                                    RUSTFS_META_BUCKET,
                                    &item.name,
                                    None,
                                    http::HeaderMap::new(),
                                    &StorageObjectOptions::default(),
                                )
                                .await
                                .unwrap();
                            let mut bytes = Vec::new();
                            tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut bytes).await.unwrap();
                            let progress = decode_vector_maintenance_record::<VectorRetirementProgressV1>(&bytes).unwrap();
                            assert_eq!(*progress.state(), VectorRetirementProgressState::Completed);
                            let progress_json = serde_json::to_value(&progress).unwrap();
                            let auth_key = progress_json["authorization_ref"]["object_key"]
                                .as_str()
                                .expect("authorization object key");
                            let mut auth_reader = native
                                .get_object_reader(
                                    RUSTFS_META_BUCKET,
                                    auth_key,
                                    None,
                                    http::HeaderMap::new(),
                                    &StorageObjectOptions::default(),
                                )
                                .await
                                .unwrap();
                            let mut auth_bytes = Vec::new();
                            tokio::io::AsyncReadExt::read_to_end(&mut auth_reader, &mut auth_bytes)
                                .await
                                .unwrap();
                            let auth_json: serde_json::Value = serde_json::from_slice(&auth_bytes).unwrap();
                            let auth_targets = auth_json["targets"].as_array().expect("authorization targets");
                            for target in progress.targets() {
                                let receipt = target.receipt().as_ref().expect("completed target receipt");
                                if let Some(accounting) = receipt.accounting() {
                                    let object_key = auth_targets[*target.ordinal() as usize]["object_key"]
                                        .as_str()
                                        .expect("target object_key")
                                        .to_owned();
                                    *accounted_deletes.entry(object_key).or_default() += 1;
                                    let acc_json = serde_json::to_value(accounting).unwrap();
                                    total_released_bytes += acc_json["size"].as_u64().expect("committed accounting size");
                                }
                            }
                        }
                        assert!(!accounted_deletes.is_empty());
                        assert!(
                            accounted_deletes.values().all(|count| *count == 1),
                            "every retired object key must release quota at most once: {accounted_deletes:?}"
                        );
                        assert_eq!(
                            total_released_bytes, expected_bytes,
                            "sum of retired delete accounting receipts must match exact populated index bytes"
                        );
                    };

                    // --- Case 1: Live DeleteIndex notification + duplicate concurrent scheduler execution ---
                    let slot_live = crate::runtime_sources::ServerContextSlot::new();
                    assert!(slot_live.install(fixture.app.clone()));
                    fixture.service.server = slot_live.clone();

                    let direct_id = populate_and_age_index(&fixture, "reclaim.direct").await;
                    let usage_direct = observed_bucket_accounted_usage(&fixture.app, &bucket).await;
                    assert!(usage_direct > 0, "populated index + session must consume quota");
                    assert_eq!(
                        observed_overlay_usage(&storage_bucket).await,
                        Some(QUOTA_OVERLAY_BASELINE + usage_direct),
                        "immediate quota overlay must reflect exact populated index usage"
                    );

                    // Bind the queue after fixture writes so discovery cannot race a changing catalog head.
                    let mut live = build_scheduler(fixture.app.clone(), 16, Some(slot_live.text_build_requests.clone())).await;
                    fixture
                        .execute(Request::DeleteIndex(
                            serde_json::from_value(json!({
                                "vectorBucketName": bucket_name,
                                "indexName": "reclaim.direct"
                            }))
                            .unwrap(),
                        ))
                        .await
                        .unwrap();

                    // Prove the notification starts work before either scheduler can discover the deletion.
                    let shutdown_live = CancellationToken::new();
                    assert_eq!(live.start_ready(&shutdown_live).await.unwrap(), 1);
                    let defaults = VectorMaintenanceRuntimeConfig::default();
                    let runtime_live = CatalogBackgroundTask::start_fallible(&shutdown_live, move |cancellation| {
                        run_vector(live, slot_live, defaults.discovery_interval, defaults.pass_admission_budget, cancellation)
                    });

                    // Race a duplicate scheduler concurrently against the live background worker.
                    let mut duplicate_scheduler = build_scheduler(fixture.app.clone(), 16, None).await;
                    let dup_token = CancellationToken::new();
                    let _ = duplicate_scheduler
                        .run_pass(&dup_token, Instant::now() + TokioDuration::from_secs(30))
                        .await
                        .unwrap();
                    let _ = duplicate_scheduler.drain().await;

                    let direct_prefix = format!(".rustfs-table/{}/", direct_id.table_id().as_str());
                    let direct_wait = timeout(TokioDuration::from_secs(180), async {
                        loop {
                            let remaining = native
                                .clone()
                                .list_objects_v2(&storage_bucket, &direct_prefix, None, None, 32, false, None, false)
                                .await
                                .unwrap();
                            if remaining.objects.is_empty() && jobs_complete(&direct_id).await {
                                break;
                            }
                            let _ = duplicate_scheduler
                                .run_pass(&dup_token, Instant::now() + TokioDuration::from_secs(30))
                                .await;
                            let _ = duplicate_scheduler.drain().await;
                            tokio::time::sleep(TokioDuration::from_millis(40)).await;
                        }
                    })
                    .await;

                    crate::startup_shutdown::stop_catalog_background_task(Some(runtime_live))
                        .await
                        .unwrap();
                    if direct_wait.is_err() {
                        let rem = native
                            .clone()
                            .list_objects_v2(&storage_bucket, &direct_prefix, None, None, 100, false, None, false)
                            .await
                            .unwrap();
                        let poll_budget = VectorMaintenanceDiscoveryBudget::new(
                            CancellationToken::new(),
                            Instant::now() + TokioDuration::from_secs(10),
                            NonZeroUsize::new(128).unwrap(),
                        );
                        let (poll_jobs, _) = catalog
                            .list_vector_maintenance_jobs(&direct_id, None, NonZeroU16::new(64).unwrap(), &poll_budget)
                            .await
                            .unwrap()
                            .into_parts();
                        let job_summaries: Vec<String> = poll_jobs
                            .iter()
                            .map(|j| {
                                let job = j.job();
                                let val = serde_json::to_value(job).unwrap();
                                format!(
                                    "{:?}:{:?}:attempt={}/{}:retry={:?}:fail={}",
                                    job.kind(),
                                    job.state(),
                                    job.attempt(),
                                    job.policy().max_attempts(),
                                    job.next_retry_at(),
                                    val["failure"]
                                )
                            })
                            .collect();
                        panic!(
                            "direct_wait timed out: rem_objs={}, dup_fail={:?}, jobs={job_summaries:?}",
                            rem.objects.len(),
                            duplicate_scheduler.take_failure(),
                        );
                    }
                    assert_eq!(
                        observed_overlay_usage(&storage_bucket).await,
                        Some(QUOTA_OVERLAY_BASELINE),
                        "immediate delete accounting must return exactly to baseline without double-decrement"
                    );
                    retry_quota_reconciliation_for_test(native.clone(), &storage_bucket)
                        .await
                        .unwrap();
                    verify_single_quota_accounting(&direct_id, usage_direct).await;
                    assert_eq!(
                        observed_bucket_accounted_usage(&fixture.app, &bucket).await,
                        0,
                        "durable quota ledger usage must reconcile to zero without double-release"
                    );

                    // --- Case 2: Queue full during DeleteIndex + Node A stops (lease expiry) + Node B lease takeover + duplicate execution ---
                    seed_bucket_usage_memory_for_test(&storage_bucket, QUOTA_OVERLAY_BASELINE).await;
                    let slot_a = crate::runtime_sources::ServerContextSlot::new();
                    assert!(slot_a.install(fixture.app.clone()));
                    fixture.service.server = slot_a.clone();
                    let takeover_id = populate_and_age_index(&fixture, "reclaim.takeover").await;
                    let usage_takeover = observed_bucket_accounted_usage(&fixture.app, &bucket).await;
                    assert!(usage_takeover > 0);
                    assert_eq!(
                        observed_overlay_usage(&storage_bucket).await,
                        Some(QUOTA_OVERLAY_BASELINE + usage_takeover),
                        "immediate quota overlay must reflect exact takeover index usage"
                    );

                    // Node A has queue_capacity = 2 (1 compute slot, 1 control slot). Pre-fill the single control slot
                    // with an unrelated index from a separate bucket so DeleteIndex's notification hits a full queue!
                    let dummy_bucket = format!("dummy-{}", uuid::Uuid::new_v4().simple());
                    fixture
                        .execute(Request::CreateVectorBucket(
                            serde_json::from_value(json!({"vectorBucketName": dummy_bucket})).unwrap(),
                        ))
                        .await
                        .unwrap();
                    fixture
                        .execute(Request::CreateIndex(
                            serde_json::from_value(json!({
                                "vectorBucketName": dummy_bucket,
                                "indexName": "dummy.occupant",
                                "dataType": "float32",
                                "dimension": 2,
                                "distanceMetric": "euclidean"
                            }))
                            .unwrap(),
                        ))
                        .await
                        .unwrap();
                    let dummy_entry = {
                        let req = Request::GetIndex(
                            serde_json::from_value(json!({
                                "vectorBucketName": dummy_bucket,
                                "indexName": "dummy.occupant"
                            }))
                            .unwrap(),
                        );
                        let adm = fixture.service.admit(fixture.verified(req)).await.unwrap();
                        let dummy_cat = adm.catalog.as_ref().unwrap().clone();
                        let (_, entry) = dummy_cat
                            .begin_vector_operation(
                                adm.bucket.as_ref().unwrap(),
                                &Namespace::parse("indexes").unwrap(),
                                &CatalogName::parse("dummy.occupant").unwrap(),
                            )
                            .await
                            .unwrap();
                        entry
                    };
                    let scheduler_a = build_scheduler(fixture.app.clone(), 2, Some(slot_a.text_build_requests.clone())).await;
                    slot_a.text_build_requests.submit_deleted_index(&dummy_entry);

                    // DeleteIndex commits while Node A's control queue is full!
                    fixture
                        .execute(Request::DeleteIndex(
                            serde_json::from_value(json!({
                                "vectorBucketName": bucket_name,
                                "indexName": "reclaim.takeover"
                            }))
                            .unwrap(),
                        ))
                        .await
                        .unwrap();
                    drop(scheduler_a);

                    // Simulate Node A partially advancing cleanup (enrolling + creating & claiming DeleteRecovery and HistoryGc)
                    // and then stopping mid-execution so its leases expire!
                    let (sys_id, _) = resolve_identity(&fixture.app, "").await.unwrap();
                    let exec_id =
                        VectorMaintenanceExecutionIdentityV1::try_new(sys_id.account().into(), *sys_id.user_generation())
                            .unwrap();
                    let policy = VectorMaintenancePolicyV1::try_new(900, 60, 3, 1, 1).unwrap();
                    let source_a = Arc::new(source::MaintenanceSource {
                        app: fixture.app.clone(),
                        backend: Backend::new_with_managed_candidate_reader(
                            native.clone(),
                            Arc::new(super::super::dataset::CandidateReader::default()),
                        ),
                        identity: exec_id.clone(),
                        policy: policy.clone(),
                        gc_scan: parking_lot::Mutex::new(None),
                    });
                    let executor_a =
                        MaintenanceExecutor::new(fixture.app.clone(), sys_id, fixture.service.limits, source_a.clone());
                    let control_a = VectorMaintenanceControl::new(
                        CancellationToken::new(),
                        Instant::now() + TokioDuration::from_secs(60),
                        VectorMaintenanceBudgets::new(&VectorMaintenanceRuntimeConfig::default(), None).unwrap(),
                    );

                    let takeover_ns = Namespace::parse("indexes").unwrap();
                    let takeover_name = CatalogName::parse("reclaim.takeover").unwrap();
                    let takeover_res = VectorMaintenanceResourceV1::try_new(&takeover_id, &takeover_ns, &takeover_name).unwrap();
                    let snap0 = catalog
                        .read_vector_maintenance_resource(&takeover_id, &takeover_ns, &takeover_name)
                        .await
                        .unwrap();
                    let intent_ref = snap0.observed_object().clone();
                    executor_a
                        .prepare(
                            catalog.clone(),
                            VectorMaintenancePreparationAction::EnrollDeleted {
                                resource: takeover_id.clone(),
                                expected_intent: intent_ref.clone(),
                                update_id: vector_maintenance_enroll_deleted_update_id(&takeover_id, &intent_ref).unwrap(),
                            },
                            control_a.clone(),
                        )
                        .await
                        .unwrap();
                    let snap1 = catalog
                        .read_vector_maintenance_resource(&takeover_id, &takeover_ns, &takeover_name)
                        .await
                        .unwrap();
                    executor_a
                        .prepare(
                            catalog.clone(),
                            VectorMaintenancePreparationAction::PrepareRecovery {
                                resource: takeover_res.clone(),
                                kind: VectorMaintenanceKind::DeleteRecovery,
                                expected_source: VectorMaintenanceSourceV1::try_new(
                                    VectorMaintenanceSourceKind::DeleteIntent,
                                    snap1.source_intent().unwrap().into(),
                                )
                                .unwrap(),
                            },
                            control_a.clone(),
                        )
                        .await
                        .unwrap();
                    executor_a
                        .prepare(
                            catalog.clone(),
                            VectorMaintenancePreparationAction::PrepareGc {
                                resource: takeover_res.clone(),
                                kind: VectorMaintenanceKind::HistoryGc,
                                expected_head: Box::new(snap1.head().unwrap().clone()),
                            },
                            control_a.clone(),
                        )
                        .await
                        .unwrap();

                    // Node A claims both jobs (attempt = 1) and stops before finishing; expire both leases on disk!
                    let worker_a =
                        VectorMaintenanceWorker::try_new("stopped-node-a".into(), uuid::Uuid::new_v4(), exec_id.clone()).unwrap();
                    let budget = VectorMaintenanceDiscoveryBudget::new(
                        CancellationToken::new(),
                        Instant::now() + TokioDuration::from_secs(30),
                        NonZeroUsize::new(64).unwrap(),
                    );
                    let (seeded_jobs, _) = catalog
                        .list_vector_maintenance_jobs(&takeover_id, None, NonZeroU16::new(16).unwrap(), &budget)
                        .await
                        .unwrap()
                        .into_parts();
                    assert_eq!(seeded_jobs.len(), 2);
                    let paths = crate::table_catalog::test_support::vector_catalog_paths();
                    let mut delete_intent_job_id = None;
                    let mut partial_gc_job_id = None;
                    let overlay_before_partial = observed_overlay_usage(&storage_bucket).await.unwrap();
                    for seeded in seeded_jobs {
                        let job_id = *seeded.job().job_id();
                        let current_res = catalog
                            .read_vector_maintenance_resource(&takeover_id, &takeover_ns, &takeover_name)
                            .await
                            .unwrap();
                        let VectorMaintenanceClaimOutcome::Acquired(work) = catalog
                            .claim_vector_maintenance_job(
                                &takeover_id,
                                job_id,
                                VectorMaintenanceClaimCondition::from_snapshot(&seeded, current_res),
                                worker_a.clone(),
                                uuid::Uuid::new_v4(),
                            )
                            .await
                            .unwrap()
                        else {
                            panic!("node A must claim initial job");
                        };
                        match *work.snapshot().job().kind() {
                            VectorMaintenanceKind::DeleteRecovery => {
                                // Catalog-only recovery job enters RecoveryRequired (interrupted node stop).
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
                                delete_intent_job_id = Some(job_id);
                            }
                            VectorMaintenanceKind::HistoryGc => {
                                // Node A publishes the retirement authorization and commits 1 real object delete (releasing
                                // partial quota for ordinal 0 while leaving ordinals 1..3 Pending), then crashes with an
                                // expired Running lease on disk!
                                let dispatch = Arc::new(catalog.begin_vector_maintenance_dispatch(work.lease()).await.unwrap());
                                let partial_progress = executor_a
                                    .execute_gc_single_target_for_test(
                                        catalog.clone(),
                                        &work,
                                        control_a.clone().with_dispatch(dispatch),
                                    )
                                    .await
                                    .unwrap();
                                assert_ne!(*partial_progress.state(), VectorRetirementProgressState::Completed);
                                assert!(
                                    partial_progress.targets().len() >= 2,
                                    "HistoryGc must span multiple targets to exercise partial delete takeover"
                                );
                                assert_eq!(*partial_progress.targets()[0].state(), VectorRetirementTargetState::DeleteCommitted);
                                assert!(
                                    partial_progress.targets()[1..]
                                        .iter()
                                        .all(|target| *target.state() == VectorRetirementTargetState::Pending)
                                );
                                let overlay_after_partial = observed_overlay_usage(&storage_bucket).await.unwrap();
                                assert!(
                                    overlay_after_partial < overlay_before_partial
                                        && overlay_after_partial > QUOTA_OVERLAY_BASELINE,
                                    "Node A partial delete must decrement quota for ordinal 0 only before lease takeover"
                                );

                                let latest_job = catalog
                                    .read_vector_maintenance_job(&takeover_id, job_id)
                                    .await
                                    .unwrap()
                                    .unwrap();
                                let mut json_job = serde_json::to_value(latest_job.job()).unwrap();
                                let past_exp = OffsetDateTime::now_utc() - Duration::seconds(5);
                                let past_hb =
                                    past_exp - Duration::seconds(*latest_job.job().policy().lease_timeout_seconds() as i64);
                                let fmt_ts = |ts: OffsetDateTime| {
                                    format!(
                                        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:09}Z",
                                        ts.year(),
                                        u8::from(ts.month()),
                                        ts.day(),
                                        ts.hour(),
                                        ts.minute(),
                                        ts.second(),
                                        ts.nanosecond()
                                    )
                                };
                                let hb_str = fmt_ts(past_hb);
                                let exp_str = fmt_ts(past_exp);
                                json_job["created_at"] = json!(hb_str);
                                json_job["updated_at"] = json!(hb_str);
                                json_job["lease"]["claimed_at"] = json!(hb_str);
                                json_job["lease"]["heartbeat_at"] = json!(hb_str);
                                json_job["lease"]["expires_at"] = json!(exp_str);
                                let expired_bytes = serde_json::to_vec(&json_job).unwrap();
                                let expired_job =
                                    decode_vector_maintenance_record::<VectorMaintenanceJobV1>(&expired_bytes).unwrap();
                                let job_key = latest_job.observed_object().object_key().as_str().to_owned();
                                let _ = &paths;
                                source_a
                                    .backend
                                    .put_object(
                                        RUSTFS_META_BUCKET,
                                        &job_key,
                                        encode_vector_maintenance_record(&expired_job).unwrap(),
                                        TableCatalogPutPrecondition::IfMatch(latest_job.observed_object().etag().unwrap().into()),
                                    )
                                    .await
                                    .unwrap();
                                partial_gc_job_id = Some(job_id);
                            }
                            other => panic!("unexpected seeded job kind: {other:?}"),
                        }
                    }
                    let delete_intent_job_id = delete_intent_job_id.expect("DeleteRecovery(DeleteIntent) seeded");
                    let partial_gc_job_id = partial_gc_job_id.expect("HistoryGc seeded");

                    // Start Node B (fresh ServerContextSlot with zero notifications in memory) AND a duplicate concurrent scheduler!
                    let slot_b = crate::runtime_sources::ServerContextSlot::new();
                    assert!(slot_b.install(fixture.app.clone()));
                    let shutdown_b = CancellationToken::new();
                    let runtime_b = spawn(slot_b.clone(), None, &shutdown_b);
                    let mut duplicate_b = build_scheduler(fixture.app.clone(), 16, None).await;

                    let takeover_prefix = format!(".rustfs-table/{}/", takeover_id.table_id().as_str());
                    let takeover_wait = timeout(TokioDuration::from_secs(180), async {
                        loop {
                            let remaining = native
                                .clone()
                                .list_objects_v2(&storage_bucket, &takeover_prefix, None, None, 32, false, None, false)
                                .await
                                .unwrap();
                            if remaining.objects.is_empty() && jobs_complete(&takeover_id).await {
                                break;
                            }
                            let _ = duplicate_b
                                .run_pass(&dup_token, Instant::now() + TokioDuration::from_secs(30))
                                .await;
                            let _ = duplicate_b.drain().await;
                            tokio::time::sleep(TokioDuration::from_millis(100)).await;
                        }
                    })
                    .await;

                    crate::startup_shutdown::stop_catalog_background_task(Some(runtime_b))
                        .await
                        .unwrap();
                    if takeover_wait.is_err() {
                        let rem = native
                            .clone()
                            .list_objects_v2(&storage_bucket, &takeover_prefix, None, None, 100, false, None, false)
                            .await
                            .unwrap();
                        let poll_budget = VectorMaintenanceDiscoveryBudget::new(
                            CancellationToken::new(),
                            Instant::now() + TokioDuration::from_secs(10),
                            NonZeroUsize::new(128).unwrap(),
                        );
                        let (poll_jobs, _) = catalog
                            .list_vector_maintenance_jobs(&takeover_id, None, NonZeroU16::new(64).unwrap(), &poll_budget)
                            .await
                            .unwrap()
                            .into_parts();
                        let snap = catalog
                            .read_vector_maintenance_resource(&takeover_id, &takeover_ns, &takeover_name)
                            .await
                            .unwrap();
                        let job_summaries: Vec<String> = poll_jobs
                            .iter()
                            .map(|j| {
                                let job = j.job();
                                let val = serde_json::to_value(job).unwrap();
                                format!(
                                    "{:?}:{:?}:attempt={}/{}:retry={:?}:fail={}:worker={:?}",
                                    job.kind(),
                                    job.state(),
                                    job.attempt(),
                                    job.policy().max_attempts(),
                                    job.next_retry_at(),
                                    val["failure"],
                                    job.lease().as_ref().map(|l| l.worker_id())
                                )
                            })
                            .collect();
                        let dup_fail = duplicate_b.take_failure();
                        panic!(
                            "Node B startup Catalog scan + lease takeover timed out: rem_objs={}, snap_state={:?}, dup_fail={dup_fail:?}, jobs={job_summaries:?}",
                            rem.objects.len(),
                            snap.state(),
                        );
                    }
                    assert_eq!(
                        observed_overlay_usage(&storage_bucket).await,
                        Some(QUOTA_OVERLAY_BASELINE),
                        "immediate delete accounting must return exactly to baseline after lease takeover and duplicate execution"
                    );
                    retry_quota_reconciliation_for_test(native.clone(), &storage_bucket)
                        .await
                        .unwrap();

                    // Verify Node B took over DeleteRecovery(DeleteIntent) at attempt >= 2, recovered Node A's partially
                    // executed HistoryGc retirement via DeleteRecovery(RetirementAuthorization) without double-releasing
                    // ordinal 0, and resolved Node A's expired HistoryGc job to Succeeded!
                    let recovered_delete_intent = catalog
                        .read_vector_maintenance_job(&takeover_id, delete_intent_job_id)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(*recovered_delete_intent.job().state(), VectorMaintenanceJobState::Succeeded);
                    assert!(
                        *recovered_delete_intent.job().attempt() >= 2,
                        "lease takeover on catalog-only recovery must advance attempt"
                    );
                    assert_ne!(
                        recovered_delete_intent.job().lease().as_ref().unwrap().worker_id(),
                        "stopped-node-a",
                        "Node B must take over lease ownership from stopped Node A"
                    );

                    let recovered_partial_gc = catalog
                        .read_vector_maintenance_job(&takeover_id, partial_gc_job_id)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(*recovered_partial_gc.job().state(), VectorMaintenanceJobState::Succeeded);

                    let final_budget = VectorMaintenanceDiscoveryBudget::new(
                        CancellationToken::new(),
                        Instant::now() + TokioDuration::from_secs(10),
                        NonZeroUsize::new(128).unwrap(),
                    );
                    let (final_jobs, _) = catalog
                        .list_vector_maintenance_jobs(&takeover_id, None, NonZeroU16::new(64).unwrap(), &final_budget)
                        .await
                        .unwrap()
                        .into_parts();
                    let retirement_recovery = final_jobs
                        .iter()
                        .find(|job| {
                            *job.job().kind() == VectorMaintenanceKind::DeleteRecovery
                                && job
                                    .job()
                                    .input()
                                    .source()
                                    .as_ref()
                                    .is_some_and(|source| *source.kind() == VectorMaintenanceSourceKind::RetirementAuthorization)
                        })
                        .expect("Node B must create and complete DeleteRecovery(RetirementAuthorization) for partial HistoryGc");
                    assert_eq!(*retirement_recovery.job().state(), VectorMaintenanceJobState::Succeeded);
                    assert_ne!(
                        retirement_recovery.job().lease().as_ref().unwrap().worker_id(),
                        "stopped-node-a",
                        "Node B must execute retirement recovery for Node A's partially deleted authorization"
                    );

                    verify_single_quota_accounting(&takeover_id, usage_takeover).await;
                    assert_eq!(
                        observed_bucket_accounted_usage(&fixture.app, &bucket).await,
                        0,
                        "durable quota ledger usage must return to zero exactly once after lease takeover and duplicate execution"
                    );

                    quota_checker
                        .set_quota_config(&storage_bucket, BucketQuota::new(None))
                        .await
                        .unwrap();
                })
            },
        );
    }
}

#[test]
#[serial_test::serial]
fn active_resource_aged_objects_probe_scans_past_fresh_prefixes_without_false_positives() {
    use crate::app::storage_api::object_usecase::StorageObjectOptions;
    use crate::app::storage_api::test::contract::object::ObjectOperations as _;
    use std::num::NonZeroUsize;
    use time::{Duration, OffsetDateTime};
    use tokio::time::{Duration as TokioDuration, Instant};

    run_large_stack_test("vector-pr01-aged-object-probe", || async {
        let (fixture, executor, catalog, initial, _) = fixture().await;
        let identity = initial.head().resource_identity().clone();
        let storage_bucket = identity.storage_bucket_id();
        let table_id = identity.table_id().as_str();
        let native = fixture.app.object_store();
        let make_budget = || {
            VectorMaintenanceDiscoveryBudget::new(
                CancellationToken::new(),
                Instant::now() + TokioDuration::from_secs(10),
                NonZeroUsize::new(32).unwrap(),
            )
        };
        let put_with_age = async |key: &str, age: Duration| {
            executor
                .source
                .backend
                .put_object(storage_bucket, key, vec![0x42; 32], TableCatalogPutPrecondition::Any)
                .await
                .unwrap();
            native
                .put_object_metadata(
                    storage_bucket,
                    key,
                    &StorageObjectOptions {
                        mod_time: Some(OffsetDateTime::now_utc() - age),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        };

        // 1. Fresh index + fresh data file + 20m-old pagination session (< 1h session retention) -> false (no false positive).
        let fresh_data = format!(".rustfs-table/{table_id}/dataset/data/0000-fresh.lance");
        let fresh_session = format!(".rustfs-table/{table_id}/query-results/{}.session", "0".repeat(64));
        put_with_age(&fresh_data, Duration::minutes(2)).await;
        put_with_age(&fresh_session, Duration::minutes(20)).await;
        let observed = catalog
            .read_vector_maintenance_resource(&identity, initial.head().namespace(), initial.head().name())
            .await
            .unwrap();
        assert_eq!(
            executor
                .source
                .active_resource_has_aged_objects(&observed, &make_budget())
                .await
                .unwrap(),
            Some(false),
            "20m-old pagination session (<60m) and fresh data file (<15m) must not trigger aged-object probe"
        );

        // 2. Aged pagination session (>60m) sorting lexicographically AFTER the fresh session -> true.
        let aged_session = format!(".rustfs-table/{table_id}/query-results/{}.session", "f".repeat(64));
        put_with_age(&aged_session, Duration::minutes(65)).await;
        assert_eq!(
            executor
                .source
                .active_resource_has_aged_objects(&observed, &make_budget())
                .await
                .unwrap(),
            Some(true),
            "aged pagination session (>60m) sorting after a fresh session must be discovered"
        );
        native
            .delete_object(storage_bucket, &aged_session, StorageObjectOptions::default())
            .await
            .unwrap();

        // 3. Aged data file (>15m) sorting lexicographically AFTER the fresh data file -> true.
        let aged_data = format!(".rustfs-table/{table_id}/dataset/data/ffff-aged.lance");
        put_with_age(&aged_data, Duration::minutes(20)).await;
        assert_eq!(
            executor
                .source
                .active_resource_has_aged_objects(&observed, &make_budget())
                .await
                .unwrap(),
            Some(true),
            "aged data file (>15m) sorting after fresh data files must be discovered"
        );
        native
            .delete_object(storage_bucket, &aged_data, StorageObjectOptions::default())
            .await
            .unwrap();

        // 4. Orphan transaction file under dataset/_transactions/ (>15m) with no aged _versions/ or data/ -> true.
        let aged_txn = format!(".rustfs-table/{table_id}/dataset/_transactions/0-orphan.txn");
        put_with_age(&aged_txn, Duration::minutes(20)).await;
        assert_eq!(
            executor
                .source
                .active_resource_has_aged_objects(&observed, &make_budget())
                .await
                .unwrap(),
            Some(true),
            "aged orphan transaction file under _transactions/ must be discovered"
        );
    });
}

#[test]
#[serial_test::serial]
fn pr05_default_auto_optimize_concurrent_writes_pagination_text_coordination_and_telemetry() {
    use crate::vector::protocol::Response;
    use std::collections::{BTreeMap, BTreeSet};
    use std::num::{NonZeroU16, NonZeroU64, NonZeroUsize};
    use tokio::time::{Duration, Instant, timeout};

    // Unset ENV_S3VECTORS_MAINTENANCE_ENABLE to prove automatic optimization is enabled by default!
    temp_env::with_vars(
        [
            (rustfs_config::ENV_S3VECTORS_ENABLE, Some("true")),
            (ENV_S3VECTORS_MAINTENANCE_ENABLE, None::<&str>),
            (ENV_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT, None),
        ],
        || {
            run_large_stack_test("vector-pr05-concurrent-optimize", || async {
                let fixture = Fixture::new().await;
                let bucket_name = format!("pr05-opt-{}", uuid::Uuid::new_v4().simple());
                let index_name = "pr05.concurrent";
                fixture
                    .execute(Request::CreateVectorBucket(
                        serde_json::from_value(json!({ "vectorBucketName": bucket_name })).expect("create bucket req"),
                    ))
                    .await
                    .expect("create vector bucket");
                fixture
                    .execute(Request::CreateIndex(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": index_name,
                            "dataType": "float32",
                            "dimension": 4,
                            "distanceMetric": "euclidean"
                        }))
                        .expect("create index req"),
                    ))
                    .await
                    .expect("create vector index");

                // Seed 1,200 vectors across 4 fragments (300 vectors/batch) so both AnnBuild (>= 1,024) and Compaction (>= 2 fragments) apply.
                for batch in 0..4_usize {
                    let vectors: Vec<_> = (0..300_usize)
                        .map(|offset| {
                            let id = batch * 300 + offset;
                            json!({
                                "key": format!("vec-{id:04}"),
                                "data": { "float32": [1.0 + (id as f32) * 0.01, (id % 37) as f32 * 0.01, (batch as f32) * 0.1, 0.5] },
                                "metadata": { "rev": "initial", "body": format!("aurora document {id}") }
                            })
                        })
                        .collect();
                    fixture
                        .execute(Request::PutVectors(
                            serde_json::from_value(json!({
                                "vectorBucketName": bucket_name,
                                "indexName": index_name,
                                "vectors": vectors
                            }))
                            .expect("seed put req"),
                        ))
                        .await
                        .expect("seed put vectors");
                }

                // Capture multi-page ListVectors (maxResults=100) and QueryVectors (topK=160 > 100) page 1 + tokens BEFORE compaction/writes.
                let Response::ListVectors(list_page1) = fixture
                    .execute(Request::ListVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": index_name,
                            "maxResults": 100,
                            "returnData": true,
                            "returnMetadata": true
                        }))
                        .expect("list page 1 req"),
                    ))
                    .await
                    .expect("list page 1")
                else {
                    panic!("expected ListVectors response");
                };
                assert_eq!(list_page1.vectors.len(), 100);
                let mut list_token = list_page1.next_token.expect("1,200 rows must return ListVectors nextToken");

                let query_vec = [1.0_f32, 0.0, 0.0, 0.5];
                let Response::QueryVectors(query_page1) = fixture
                    .execute(Request::QueryVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": index_name,
                            "topK": 160,
                            "queryVector": { "float32": query_vec },
                            "returnDistance": true,
                            "returnMetadata": true
                        }))
                        .expect("query page 1 req"),
                    ))
                    .await
                    .expect("query page 1")
                else {
                    panic!("expected QueryVectors response");
                };
                assert_eq!(query_page1.vectors.len(), 100);
                let query_token = query_page1.next_token.expect("topK=160 must return QueryVectors nextToken");

                // Build scheduler from the unconfigured ServerConfig (`{}`) to exercise the default-enabled path and budget limits.
                let default_runtime =
                    VectorMaintenanceRuntimeConfig::from_server_config(&rustfs_config::server_config::Config::default())
                        .expect("default server config")
                        .with_env_overrides()
                        .expect("default env overrides");
                assert!(default_runtime.enabled, "automatic optimization must be enabled by default");
                let diagnostics = fixture.app.vector_diagnostics();
                let maint_config = VectorMaintenanceRuntimeConfig {
                    diagnostics: Some(diagnostics.clone()),
                    text_build_requests: Some(fixture.service.server.text_build_requests.clone()),
                    memory_bytes: NonZeroU64::new(256 * 1024 * 1024).expect("256 MiB budget"),
                    io_concurrency: NonZeroUsize::new(2).expect("2 I/O permits"),
                    compute_concurrency: NonZeroUsize::MIN,
                    retry_initial_backoff: Duration::from_secs(1),
                    ..default_runtime
                };
                let (backend, exec_ctx) = execution_context(fixture.app.clone(), &maint_config)
                    .await
                    .expect("maintenance execution context");
                let mut scheduler = VectorMaintenanceScheduler::new(
                    maint_config.clone(),
                    backend.clone(),
                    exec_ctx.source.clone(),
                    exec_ctx.executor.clone(),
                    exec_ctx.identity.clone(),
                    None,
                )
                .expect("create default-enabled scheduler");
                let token = CancellationToken::new();

                // Run concurrent foreground PutVectors (inserts + same-key overwrites), DeleteVectors, and QueryVectors
                // interleaved with background AnnBuild & Compaction passes, recording foreground latency!
                let mut fg_latencies_us = Vec::new();
                let overwritten_keys: Vec<String> = (0..12_usize).map(|i| format!("vec-{i:04}")).collect();
                let deleted_keys: Vec<String> = (50..62_usize).map(|i| format!("vec-{i:04}")).collect();
                let inserted_keys: Vec<String> = (0..16_usize).map(|i| format!("fg-new-{i:02}")).collect();

                timeout(Duration::from_secs(180), async {
                    for round in 0..4_usize {
                        let pass_fut = scheduler.run_pass(&token, Instant::now() + Duration::from_secs(30));
                        let fg_fut = async {
                            let mut round_lat = Vec::with_capacity(4);
                            // 1. Insert new keys
                            let ins_slice = &inserted_keys[round * 4..(round + 1) * 4];
                            let ins_vecs: Vec<_> = ins_slice
                                .iter()
                                .enumerate()
                                .map(|(idx, key)| {
                                    let val = 50.0 + (round * 4 + idx) as f32;
                                    json!({
                                        "key": key,
                                        "data": { "float32": [val, 0.25, 0.25, 0.5] },
                                        "metadata": { "rev": "inserted", "body": "fresh insert" }
                                    })
                                })
                                .collect();
                            let t0 = std::time::Instant::now();
                            fixture
                                .execute(Request::PutVectors(
                                    serde_json::from_value(json!({
                                        "vectorBucketName": bucket_name,
                                        "indexName": index_name,
                                        "vectors": ins_vecs
                                    }))
                                    .expect("fg insert req"),
                                ))
                                .await
                                .expect("fg concurrent insert");
                            round_lat.push(t0.elapsed().as_micros() as u64);

                            // 2. Same-key overwrite on existing keys
                            let ov_slice = &overwritten_keys[round * 3..(round + 1) * 3];
                            let ov_vecs: Vec<_> = ov_slice
                                .iter()
                                .enumerate()
                                .map(|(idx, key)| {
                                    let val = 99.0 + (round * 3 + idx) as f32 * 0.1;
                                    json!({
                                        "key": key,
                                        "data": { "float32": [val, 0.5, 0.5, 0.5] },
                                        "metadata": { "rev": "overwritten", "body": "updated content" }
                                    })
                                })
                                .collect();
                            let t1 = std::time::Instant::now();
                            fixture
                                .execute(Request::PutVectors(
                                    serde_json::from_value(json!({
                                        "vectorBucketName": bucket_name,
                                        "indexName": index_name,
                                        "vectors": ov_vecs
                                    }))
                                    .expect("fg overwrite req"),
                                ))
                                .await
                                .expect("fg concurrent overwrite");
                            round_lat.push(t1.elapsed().as_micros() as u64);

                            // 3. Delete existing keys
                            let del_slice = &deleted_keys[round * 3..(round + 1) * 3];
                            let t2 = std::time::Instant::now();
                            fixture
                                .execute(Request::DeleteVectors(
                                    serde_json::from_value(json!({
                                        "vectorBucketName": bucket_name,
                                        "indexName": index_name,
                                        "keys": del_slice
                                    }))
                                    .expect("fg delete req"),
                                ))
                                .await
                                .expect("fg concurrent delete");
                            round_lat.push(t2.elapsed().as_micros() as u64);

                            // 4. Foreground QueryVectors probe
                            let t3 = std::time::Instant::now();
                            fixture
                                .execute(Request::QueryVectors(
                                    serde_json::from_value(json!({
                                        "vectorBucketName": bucket_name,
                                        "indexName": index_name,
                                        "topK": 10,
                                        "queryVector": { "float32": [99.0, 0.5, 0.5, 0.5] },
                                        "returnMetadata": true
                                    }))
                                    .expect("fg query req"),
                                ))
                                .await
                                .expect("fg concurrent query");
                            round_lat.push(t3.elapsed().as_micros() as u64);
                            round_lat
                        };
                        let (pass_res, round_lat) = tokio::join!(pass_fut, fg_fut);
                        pass_res.expect("concurrent discovery pass");
                        fg_latencies_us.extend(round_lat);
                        let _ = scheduler.drain().await;
                    }
                })
                .await
                .expect("concurrent foreground writes + maintenance rounds timed out");

                let admitted = fixture
                    .service
                    .admit(
                        fixture.verified(Request::GetIndex(
                            serde_json::from_value(json!({
                                "vectorBucketName": bucket_name,
                                "indexName": index_name
                            }))
                            .expect("admit GetIndex req"),
                        )),
                    )
                    .await
                    .expect("admit GetIndex");
                let catalog = admitted.catalog.as_ref().expect("admitted catalog").clone();
                let bucket = admitted.bucket.as_ref().expect("admitted bucket").clone();
                drop(admitted);
                let read_entry = async || {
                    let (guard, entry) = catalog
                        .begin_vector_operation(
                            &bucket,
                            &Namespace::parse("indexes").expect("indexes namespace"),
                            &CatalogName::parse(index_name).expect("index catalog name"),
                        )
                        .await
                        .expect("begin vector operation");
                    drop(guard);
                    entry
                };
                let resource_id = read_entry().await.head().resource_identity().clone();
                let list_jobs = async || {
                    let list_budget = VectorMaintenanceDiscoveryBudget::new(
                        CancellationToken::new(),
                        Instant::now() + Duration::from_secs(10),
                        NonZeroUsize::new(512).expect("job scan limit"),
                    );
                    let mut all = Vec::new();
                    let mut cursor = None;
                    loop {
                        let (page, next) = catalog
                            .list_vector_maintenance_jobs(
                                &resource_id,
                                cursor.as_ref(),
                                NonZeroU16::new(64).expect("job page size"),
                                &list_budget,
                            )
                            .await
                            .expect("list maintenance jobs")
                            .into_parts();
                        all.extend(page);
                        match next {
                            Some(c) => cursor = Some(c),
                            None => break,
                        }
                    }
                    all
                };
                let is_opt_converged = async || {
                    let entry = read_entry().await;
                    let Ok(current_head) = crate::table_catalog::VectorMaintenanceHeadV1::from_entry(&entry) else {
                        return false;
                    };
                    let jobs = list_jobs().await;
                    let ann_settled = jobs.iter().any(|j| {
                        *j.job().kind() == VectorMaintenanceKind::AnnBuild
                            && *j.job().state() == VectorMaintenanceJobState::Succeeded
                            && j.job().input().base_head().as_ref() == Some(&current_head)
                    });
                    let compact_settled = jobs.iter().any(|j| {
                        *j.job().kind() == VectorMaintenanceKind::Compaction
                            && *j.job().state() == VectorMaintenanceJobState::Succeeded
                            && j.job().input().base_head().as_ref() == Some(&current_head)
                    });
                    let no_running_jobs = !jobs.iter().any(|j| *j.job().state() == VectorMaintenanceJobState::Running);
                    ann_settled && compact_settled && no_running_jobs
                };

                // Converge background optimization on the settled post-write head (enroll/commit-recovery + AnnBuild + Compaction).
                timeout(Duration::from_secs(300), async {
                    loop {
                        let _ = scheduler.start_ready(&token).await.expect("start ready retries");
                        for _ in 0..12 {
                            scheduler
                                .run_pass(&token, Instant::now() + Duration::from_secs(30))
                                .await
                                .expect("convergence pass");
                            let _ = scheduler.drain().await;
                        }
                        if is_opt_converged().await {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                })
                .await
                .expect("post-write optimization convergence timed out");

                // Verify pre-compaction ListVectors continuation pages remain 100% snapshot-stable!
                let mut snapshot_listed = BTreeMap::new();
                for item in list_page1.vectors {
                    snapshot_listed.insert(item.key, item.metadata);
                }
                timeout(Duration::from_secs(30), async {
                    loop {
                        let Response::ListVectors(page) = fixture
                            .execute(Request::ListVectors(
                                serde_json::from_value(json!({
                                    "vectorBucketName": bucket_name,
                                    "indexName": index_name,
                                    "maxResults": 100,
                                    "nextToken": list_token,
                                    "returnData": true,
                                    "returnMetadata": true
                                }))
                                .expect("list continuation req"),
                            ))
                            .await
                            .expect("list continuation page")
                        else {
                            panic!("expected ListVectors continuation");
                        };
                        for item in page.vectors {
                            assert!(
                                snapshot_listed.insert(item.key.clone(), item.metadata).is_none(),
                                "duplicate key {} across ListVectors snapshot continuation",
                                item.key
                            );
                        }
                        match page.next_token {
                            Some(next) => list_token = next,
                            None => break,
                        }
                    }
                })
                .await
                .expect("ListVectors continuation timed out");
                assert_eq!(snapshot_listed.len(), 1_200, "continuation must observe exact original 1,200 rows");
                for key in &deleted_keys {
                    assert!(snapshot_listed.contains_key(key), "deleted key {key} must remain in pinned snapshot");
                }
                for key in &overwritten_keys {
                    assert_eq!(
                        snapshot_listed[key].as_ref().expect("snapshot metadata")["rev"],
                        "initial",
                        "overwritten key {key} must retain pre-overwrite metadata in pinned snapshot"
                    );
                }
                for key in &inserted_keys {
                    assert!(!snapshot_listed.contains_key(key), "new key {key} must not leak into pinned snapshot");
                }

                // Verify pre-compaction QueryVectors continuation page 2 remains 100% snapshot-stable!
                let Response::QueryVectors(query_page2) = fixture
                    .execute(Request::QueryVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": index_name,
                            "topK": 160,
                            "queryVector": { "float32": query_vec },
                            "nextToken": query_token,
                            "returnDistance": true,
                            "returnMetadata": true
                        }))
                        .expect("query page 2 req"),
                    ))
                    .await
                    .expect("query continuation page 2")
                else {
                    panic!("expected QueryVectors page 2");
                };
                assert_eq!(query_page2.vectors.len(), 60);
                assert!(query_page2.next_token.is_none());
                let page1_keys: BTreeSet<_> = query_page1.vectors.iter().map(|v| v.key.as_str()).collect();
                assert!(query_page2.vectors.iter().all(|v| !page1_keys.contains(v.key.as_str())));

                // Verify fresh reads & queries observe 100% of committed inserts, overwrites, and deletes (never overwritten by stale optimization)!
                let mut probe_keys = Vec::new();
                probe_keys.extend(inserted_keys.iter().cloned());
                probe_keys.extend(overwritten_keys.iter().cloned());
                probe_keys.extend(deleted_keys.iter().cloned());
                let Response::GetVectors(fresh_get) = fixture
                    .execute(Request::GetVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": index_name,
                            "keys": probe_keys,
                            "returnData": true,
                            "returnMetadata": true
                        }))
                        .expect("fresh get req"),
                    ))
                    .await
                    .expect("fresh get")
                else {
                    panic!("expected GetVectors response");
                };
                let fresh_map: BTreeMap<_, _> = fresh_get.vectors.into_iter().map(|v| (v.key.clone(), v)).collect();
                for key in &deleted_keys {
                    assert!(!fresh_map.contains_key(key), "deleted key {key} must stay absent after compaction/ANN");
                }
                for key in &inserted_keys {
                    assert_eq!(fresh_map[key].metadata.as_ref().expect("inserted metadata")["rev"], "inserted");
                }
                for key in &overwritten_keys {
                    assert_eq!(fresh_map[key].metadata.as_ref().expect("overwritten metadata")["rev"], "overwritten");
                }

                // Fresh QueryVectors must hit the built IvfFlat ANN index (`QueryUsedIndex`).
                let t_ann_q = std::time::Instant::now();
                let Response::QueryVectors(ann_q) = fixture
                    .execute(Request::QueryVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": index_name,
                            "topK": 5,
                            "queryVector": { "float32": [99.0, 0.5, 0.5, 0.5] },
                            "returnDistance": true
                        }))
                        .expect("fresh ANN query req"),
                    ))
                    .await
                    .expect("fresh ANN query")
                else {
                    panic!("expected QueryVectors response");
                };
                fg_latencies_us.push(t_ann_q.elapsed().as_micros() as u64);
                assert_eq!(ann_q.vectors.len(), 5);
                assert!(overwritten_keys.contains(&ann_q.vectors[0].key));
                let last_query_diag = diagnostics.snapshot().queries.last().cloned().expect("query diagnostic");
                assert_eq!(last_query_diag.index_state, VectorQueryIndexState::QueryUsedIndex);
                assert_eq!(last_query_diag.ann_index_kind, Some(VectorIndexKind::IvfFlat));
                assert!(last_query_diag.index_used);

                // Inspect Catalog head & idempotency: a full 5-pass bucket sweep with no data change executes 0 optimization tasks!
                let settled_entry = read_entry().await;
                let settled_gen = settled_entry.head().generation();
                let count_opt_jobs = async || {
                    list_jobs()
                        .await
                        .into_iter()
                        .filter(|j| j.job().kind().is_performance_optimization())
                        .count()
                };
                let count_opt_diag_tasks = || {
                    diagnostics
                        .snapshot()
                        .maintenance
                        .into_iter()
                        .filter(|r| {
                            matches!(
                                r.task_kind,
                                crate::table_catalog::VectorMaintenanceTaskType::AnnBuild
                                    | crate::table_catalog::VectorMaintenanceTaskType::Compaction
                            )
                        })
                        .count()
                };
                let settled_opt_jobs = count_opt_jobs().await;
                let settled_opt_tasks = count_opt_diag_tasks();
                let mut total_skipped = 0_u64;
                for _ in 0..16 {
                    let idempotent_report = scheduler
                        .run_pass(&token, Instant::now() + Duration::from_secs(30))
                        .await
                        .expect("idempotent no-change pass");
                    let _ = scheduler.drain().await;
                    total_skipped += idempotent_report.skipped;
                }
                assert!(
                    total_skipped >= 2,
                    "settled AnnBuild and Compaction targets must be skipped on no-change sweep (total_skipped={total_skipped})"
                );
                assert_eq!(
                    count_opt_jobs().await,
                    settled_opt_jobs,
                    "no-change sweep must create 0 optimization jobs"
                );
                assert_eq!(
                    count_opt_diag_tasks(),
                    settled_opt_tasks,
                    "no-change sweep must execute 0 AnnBuild/Compaction tasks"
                );
                assert_eq!(read_entry().await.head().generation(), settled_gen);

                // Force a started (`attempt = 1`) AnnBuild conflict -> RecoveryRequired -> CommitRecovery ->
                // RetryScheduled (`next_retry_at` 300s in the future) on `settled_head`, then advance the head
                // via `UpdateMetadataConfiguration` (`BUILDING`): verify discovery & claim immediately resolve
                // the superseded `RetryScheduled` job to `Succeeded` (`NoWork / Superseded`) even during active
                // `TextBuild`, so zero started jobs remain unresolved and `DeleteVectorBucket` later succeeds!
                let settled_head =
                    crate::table_catalog::VectorMaintenanceHeadV1::from_entry(&settled_entry).expect("settled head");
                let maint_resource = crate::table_catalog::VectorMaintenanceResourceV1::try_new(
                    &resource_id,
                    settled_entry.head().namespace(),
                    settled_entry.head().name(),
                )
                .expect("maint resource");
                let long_backoff_policy =
                    crate::table_catalog::VectorMaintenancePolicyV1::try_new(120, 30, 3, 300, 300).expect("300s backoff policy");
                let conflict_ann_spec = crate::table_catalog::VectorMaintenanceJobSpec::from_semantic(
                    VectorMaintenanceSemanticSpec::try_new(
                        maint_resource.clone(),
                        VectorMaintenanceKind::AnnBuild,
                        VectorMaintenanceOrigin::Periodic,
                        VectorMaintenanceInputV1::try_new(Some(settled_head.clone()), None, None).expect("conflict ann input"),
                        exec_ctx.identity.clone(),
                        Some("pr05-superseded-retry".into()),
                        long_backoff_policy.clone(),
                    )
                    .expect("conflict ann semantic spec"),
                )
                .expect("conflict ann job spec");
                let conflict_ann_id = conflict_ann_spec.job_id();
                let queued_conflict_ann = catalog
                    .create_vector_maintenance_job(conflict_ann_spec)
                    .await
                    .expect("create conflict ann job");
                let observed_settled = catalog
                    .read_vector_maintenance_resource(&resource_id, settled_entry.head().namespace(), settled_entry.head().name())
                    .await
                    .expect("read settled resource");
                let test_worker = VectorMaintenanceWorker::try_new(
                    "pr05-conflict-worker".into(),
                    uuid::Uuid::new_v4(),
                    exec_ctx.identity.clone(),
                )
                .expect("conflict worker");
                let crate::table_catalog::VectorMaintenanceClaimOutcome::Acquired(conflict_work) = catalog
                    .claim_vector_maintenance_job(
                        &resource_id,
                        conflict_ann_id,
                        crate::table_catalog::VectorMaintenanceClaimCondition::from_snapshot(
                            &queued_conflict_ann,
                            observed_settled.clone(),
                        ),
                        test_worker.clone(),
                        uuid::Uuid::new_v4(),
                    )
                    .await
                    .expect("claim conflict ann")
                else {
                    panic!("expected Acquired on conflict ann");
                };
                let conflict_guard = catalog
                    .begin_vector_maintenance_dispatch(conflict_work.lease())
                    .await
                    .expect("begin conflict ann dispatch");
                let unresolved_ann = catalog
                    .finish_vector_maintenance_job(
                        &conflict_guard,
                        *conflict_work.snapshot().job().revision(),
                        crate::table_catalog::VectorMaintenanceExecutionOutcome::Unknown {
                            reason: crate::table_catalog::VectorMaintenanceFailureCode::Conflict,
                        },
                    )
                    .await
                    .expect("finish conflict ann Unknown(Conflict)");
                drop(conflict_guard);
                assert_eq!(*unresolved_ann.job().state(), VectorMaintenanceJobState::RecoveryRequired);

                let original_source = catalog
                    .copy_vector_maintenance_source(&resource_id, unresolved_ann.observed_object())
                    .await
                    .expect("copy unresolved ann source");
                let recovery_spec = crate::table_catalog::VectorMaintenanceJobSpec::from_semantic(
                    VectorMaintenanceSemanticSpec::try_new(
                        maint_resource,
                        VectorMaintenanceKind::CommitRecovery,
                        VectorMaintenanceOrigin::Recovery,
                        VectorMaintenanceInputV1::try_new(
                            None,
                            Some(
                                VectorMaintenanceSourceV1::try_new(
                                    VectorMaintenanceSourceKind::MaintenanceJob,
                                    (&original_source).into(),
                                )
                                .expect("recovery source"),
                            ),
                            None,
                        )
                        .expect("recovery input"),
                        exec_ctx.identity.clone(),
                        None,
                        long_backoff_policy,
                    )
                    .expect("recovery semantic spec"),
                )
                .expect("recovery job spec");
                let recovery_job_id = recovery_spec.job_id();
                let queued_recovery = catalog
                    .create_vector_maintenance_job(recovery_spec)
                    .await
                    .expect("create CommitRecovery job");
                let crate::table_catalog::VectorMaintenanceClaimOutcome::Acquired(recovery_work) = catalog
                    .claim_vector_maintenance_job(
                        &resource_id,
                        recovery_job_id,
                        crate::table_catalog::VectorMaintenanceClaimCondition::from_snapshot(&queued_recovery, observed_settled),
                        test_worker,
                        uuid::Uuid::new_v4(),
                    )
                    .await
                    .expect("claim CommitRecovery")
                else {
                    panic!("expected Acquired on CommitRecovery");
                };
                let recovery_guard = catalog
                    .begin_vector_maintenance_dispatch(recovery_work.lease())
                    .await
                    .expect("begin CommitRecovery dispatch");
                let ann_stage_id =
                    crate::table_catalog::vector_maintenance_stage_commit_id(conflict_ann_id, 1, "ann-build").expect("stage id");
                let not_prepared_stage = crate::table_catalog::VectorMaintenanceStageResultV1::try_new(
                    "ann-build".into(),
                    ann_stage_id.clone(),
                    Some(settled_head),
                    None,
                    crate::table_catalog::VectorMaintenanceStageOutcome::NotPrepared,
                    None,
                )
                .expect("not prepared stage");
                let owned_completion = crate::table_catalog::VectorMaintenanceOwnedCompletion::try_from_completed_operations(
                    conflict_work.lease(),
                    Vec::new(),
                    Vec::new(),
                )
                .expect("owned completion");
                let recovery_evidence = crate::table_catalog::PreparedVectorMaintenanceRecovery::try_from_verified_parts(
                    original_source,
                    recovery_work.lease().clone(),
                    vec![not_prepared_stage],
                    owned_completion,
                )
                .expect("recovery evidence")
                .with_absent_candidates(vec![
                    crate::table_catalog::VectorMaintenanceAbsentStageCandidate::try_new(
                        "ann-build".into(),
                        crate::table_catalog::CatalogObjectKey::try_new(format!(
                            "{}_versions/{}/999999.manifest",
                            resource_id.dataset_prefix(),
                            ann_stage_id.as_str()
                        ))
                        .expect("absent candidate key"),
                    )
                    .expect("absent candidate"),
                ])
                .expect("attach absent candidate");
                let retry_scheduled_ann = catalog
                    .recover_vector_maintenance_job(&recovery_guard, &unresolved_ann, recovery_evidence)
                    .await
                    .expect("recover ann to RetryScheduled");
                assert_eq!(*retry_scheduled_ann.job().state(), VectorMaintenanceJobState::RetryScheduled);
                assert_eq!(*retry_scheduled_ann.job().attempt(), 1);
                let completed_original_ref = catalog
                    .read_vector_maintenance_completed_original_with_guard(&recovery_guard)
                    .await
                    .expect("read completed original")
                    .expect("completed original ref");
                catalog
                    .finish_vector_maintenance_job(
                        &recovery_guard,
                        *recovery_work.snapshot().job().revision(),
                        crate::table_catalog::VectorMaintenanceExecutionOutcome::Completed {
                            result: Box::new(
                                crate::table_catalog::VectorMaintenanceResultV1::try_for_work(
                                    &recovery_work,
                                    crate::table_catalog::VectorMaintenanceResultEffect::Recovered,
                                    Vec::new(),
                                    Vec::new(),
                                    Vec::new(),
                                    vec![(&completed_original_ref).into()],
                                    None,
                                )
                                .expect("recovery result"),
                            ),
                        },
                    )
                    .await
                    .expect("finish CommitRecovery");
                drop(recovery_guard);

                // Coordinate Compaction & AnnBuild during active TextBuild (`BUILDING`):
                // discovery must defer NEW AnnBuild/Compaction until TextBuild finishes, while immediately
                // resolving the superseded `RetryScheduled` optimization job to `Succeeded` (`NoWork / Superseded`)!
                fixture
                    .execute(Request::UpdateMetadataConfiguration(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": index_name,
                            "add": { "textSearchConfigurations": [{ "metadataKey": "body", "language": "en" }] }
                        }))
                        .expect("update metadata config req"),
                    ))
                    .await
                    .expect("start text build");
                let building_entry = read_entry().await;
                assert!(
                    LanceManifestAdapter::<Backend>::text_build_checkpoint(building_entry.head().format_descriptor())
                        .expect("parse text build checkpoint")
                        .is_some(),
                    "populated index must enter BUILDING checkpoint"
                );
                let opt_jobs_before_text = count_opt_jobs().await;

                // Run a full Catalog discovery sweep while `BUILDING` is active:
                // zero new AnnBuild/Compaction jobs may be created, AND the superseded `RetryScheduled` job
                // must resolve immediately to `Succeeded` (`NoWork / Superseded`)!
                let mut paused_text_scheduler = VectorMaintenanceScheduler::new(
                    VectorMaintenanceRuntimeConfig {
                        text_build_requests: None,
                        ..maint_config.clone()
                    },
                    backend.clone(),
                    exec_ctx.source.clone(),
                    exec_ctx.executor.clone(),
                    exec_ctx.identity.clone(),
                    None,
                )
                .expect("create paused text scheduler");
                let directory_runtime = fixture.app.vector_bucket_directory_runtime();
                let retirement_wakeup = directory_runtime.bucket_retirement_notified();
                tokio::pin!(retirement_wakeup);
                retirement_wakeup.as_mut().enable();
                for _ in 0..12 {
                    paused_text_scheduler
                        .run_pass(&token, Instant::now() + Duration::from_secs(30))
                        .await
                        .expect("discovery pass during BUILDING");
                    let _ = paused_text_scheduler
                        .start_ready(&token)
                        .await
                        .expect("start ready during BUILDING");
                    let _ = paused_text_scheduler.drain().await;
                }
                assert_eq!(
                    count_opt_jobs().await,
                    opt_jobs_before_text,
                    "AnnBuild and Compaction must be deferred while TextBuild is BUILDING"
                );
                let resolved_superseded_ann = catalog
                    .read_vector_maintenance_job(&resource_id, conflict_ann_id)
                    .await
                    .expect("read resolved superseded ann")
                    .expect("resolved superseded ann exists");
                assert_eq!(
                    *resolved_superseded_ann.job().state(),
                    VectorMaintenanceJobState::Succeeded,
                    "superseded RetryScheduled optimization job must resolve to Succeeded even during active TextBuild"
                );
                assert!(resolved_superseded_ann.job().result_ref().is_some());
                assert!(
                    diagnostics.snapshot().maintenance.iter().any(|rec| {
                        rec.job_id == Some(conflict_ann_id)
                            && rec.task_kind == crate::table_catalog::VectorMaintenanceTaskType::AnnBuild
                            && rec.outcome == VectorMaintenanceTaskOutcome::NoWork
                            && rec.durable_state == Some(VectorMaintenanceJobState::Succeeded)
                    }),
                    "claim-finalized superseded RetryScheduled optimization job must record NoWork + Succeeded diagnostic"
                );
                timeout(Duration::from_secs(1), retirement_wakeup)
                    .await
                    .expect("finalizing superseded RetryScheduled optimization job on claim must notify bucket retirement");

                // Now complete TextBuild and verify optimization resumes cleanly once TextBuild reaches ACTIVE,
                // compacting multi-fragment + deleted full-text data while preserving the full-text index!
                timeout(Duration::from_secs(60), async {
                    loop {
                        let entry = read_entry().await;
                        if LanceManifestAdapter::<Backend>::text_build_checkpoint(entry.head().format_descriptor())
                            .expect("check text build checkpoint")
                            .is_none()
                        {
                            break;
                        }
                        run_text_build_batch(fixture.app.clone(), catalog.clone(), &entry)
                            .await
                            .expect("run text build batch");
                    }
                })
                .await
                .expect("TextBuild completion timed out");

                // Write 3 new fragments with active full-text `body` terms plus a deletion vector so
                // post-TextBuild `Compaction` executes a real `ReserveFragments` + `Rewrite` commit
                // across both backfilled ("aurora document ...") and freshly ingested ("quasar beacon ...") rows.
                for (frag_key, frag_vec, frag_body) in [
                    ("quasar-keep-0", [205.0_f32, 0.25, 0.25, 0.5], "quasar compaction beacon alpha"),
                    ("quasar-keep-1", [206.0_f32, 0.25, 0.25, 0.5], "quasar compaction beacon beta"),
                    ("quasar-del-0", [207.0_f32, 0.25, 0.25, 0.5], "quasar compaction beacon deleted"),
                ] {
                    fixture
                        .execute(Request::PutVectors(
                            serde_json::from_value(json!({
                                "vectorBucketName": bucket_name,
                                "indexName": index_name,
                                "vectors": [{
                                    "key": frag_key,
                                    "data": { "float32": frag_vec },
                                    "metadata": { "rev": "post-text", "body": frag_body }
                                }]
                            }))
                            .expect("post-text fragment put req"),
                        ))
                        .await
                        .expect("post-text fragment put");
                }
                fixture
                    .execute(Request::DeleteVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": index_name,
                            "keys": ["quasar-del-0"]
                        }))
                        .expect("post-text delete req"),
                    ))
                    .await
                    .expect("post-text delete");
                let pre_post_text_compact_gen = read_entry().await.head().generation().get();

                timeout(Duration::from_secs(60), async {
                    loop {
                        let _ = paused_text_scheduler
                            .start_ready(&token)
                            .await
                            .expect("start ready post-TextBuild retries");
                        for _ in 0..12 {
                            paused_text_scheduler
                                .run_pass(&token, Instant::now() + Duration::from_secs(30))
                                .await
                                .expect("post-TextBuild optimization pass");
                            let _ = paused_text_scheduler.drain().await;
                        }
                        if is_opt_converged().await {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                })
                .await
                .expect("post-TextBuild optimization resume timed out");
                assert!(
                    count_opt_jobs().await > opt_jobs_before_text,
                    "AnnBuild/Compaction must resume automatically once TextBuild becomes ACTIVE"
                );
                let post_compact_entry = read_entry().await;
                assert!(
                    post_compact_entry.head().generation().get() > pre_post_text_compact_gen,
                    "post-TextBuild multi-fragment Compaction must commit a new dataset version"
                );
                let converged_jobs = list_jobs().await;
                for j in &converged_jobs {
                    if *j.job().attempt() > 0 {
                        assert!(
                            matches!(
                                j.job().state(),
                                VectorMaintenanceJobState::Succeeded | VectorMaintenanceJobState::PartialRecovered
                            ),
                            "every started (attempt > 0) job must converge to Succeeded | PartialRecovered, got {:?} on {:?}",
                            j.job().state(),
                            j.job().kind()
                        );
                        assert!(j.job().result_ref().is_some());
                    }
                }
                assert!(
                    diagnostics.snapshot().maintenance.iter().any(|r| {
                        r.task_kind == crate::table_catalog::VectorMaintenanceTaskType::Compaction
                            && r.outcome == crate::table_catalog::VectorMaintenanceTaskOutcome::Completed
                            && r.completed_batches >= 1
                            && r.base_generation.is_some_and(|g| g >= pre_post_text_compact_gen)
                            && r.published_generation.is_some_and(|g| g > pre_post_text_compact_gen)
                    }),
                    "post-TextBuild Compaction must execute a real multi-fragment publication"
                );

                // Verify GetIndex and full-text / hybrid QueryVectors on the committed post-compaction dataset version!
                let Response::GetIndex(post_compact_info) = fixture
                    .execute(Request::GetIndex(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": index_name
                        }))
                        .expect("post-compaction GetIndex req"),
                    ))
                    .await
                    .expect("post-compaction GetIndex")
                else {
                    panic!("expected GetIndex response");
                };
                let text_cfgs = &post_compact_info
                    .index
                    .metadata_configuration
                    .as_ref()
                    .expect("post-compaction metadataConfiguration")
                    .text_search_configurations;
                assert_eq!(text_cfgs.len(), 1);
                assert_eq!(text_cfgs[0].metadata_key, "body");
                assert_eq!(text_cfgs[0].status.as_deref(), Some("ACTIVE"));

                let Response::QueryVectors(ft_new) = fixture
                    .execute(Request::QueryVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": index_name,
                            "topK": 10,
                            "queryTexts": [{ "metadataKey": "body", "text": "quasar compaction beacon" }],
                            "returnScores": true,
                            "returnMetadata": true
                        }))
                        .expect("post-compaction pure full-text query req"),
                    ))
                    .await
                    .expect("post-compaction pure full-text query")
                else {
                    panic!("expected QueryVectors response");
                };
                let ft_new_keys: BTreeSet<_> = ft_new.vectors.iter().map(|v| v.key.as_str()).collect();
                assert_eq!(
                    ft_new_keys,
                    BTreeSet::from(["quasar-keep-0", "quasar-keep-1"]),
                    "compaction must preserve live full-text terms and purge deleted rows"
                );
                for hit in &ft_new.vectors {
                    let scores = hit.scores.as_ref().expect("full-text scores must be present");
                    assert_eq!(scores.bm25_scores.len(), 1);
                    assert_eq!(scores.bm25_scores[0].metadata_key, "body");
                    assert!(scores.bm25_scores[0].score > 0.0);
                    assert_eq!(hit.metadata.as_ref().expect("full-text metadata")["rev"], "post-text");
                }

                let Response::QueryVectors(ft_backfilled) = fixture
                    .execute(Request::QueryVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": index_name,
                            "topK": 10,
                            "queryTexts": [{ "metadataKey": "body", "text": "aurora document" }],
                            "returnScores": true
                        }))
                        .expect("post-compaction backfilled full-text query req"),
                    ))
                    .await
                    .expect("post-compaction backfilled full-text query")
                else {
                    panic!("expected QueryVectors response");
                };
                assert_eq!(
                    ft_backfilled.vectors.len(),
                    10,
                    "compaction must preserve historical backfilled full-text rows"
                );
                assert!(
                    ft_backfilled
                        .vectors
                        .iter()
                        .all(|v| v.scores.as_ref().is_some_and(|s| s.bm25_scores[0].score > 0.0))
                );

                let Response::QueryVectors(hybrid_post_compact) = fixture
                    .execute(Request::QueryVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": index_name,
                            "topK": 5,
                            "queryVector": { "float32": [205.0, 0.25, 0.25, 0.5] },
                            "queryTexts": [{ "metadataKey": "body", "text": "quasar beacon alpha" }],
                            "returnScores": true,
                            "returnDistance": true
                        }))
                        .expect("post-compaction hybrid query req"),
                    ))
                    .await
                    .expect("post-compaction hybrid query")
                else {
                    panic!("expected hybrid QueryVectors response");
                };
                assert_eq!(hybrid_post_compact.vectors[0].key, "quasar-keep-0");
                let top_scores = hybrid_post_compact.vectors[0]
                    .scores
                    .as_ref()
                    .expect("hybrid scores after compaction");
                assert!(top_scores.fused.is_some_and(|f| f > 0.0));
                assert!(top_scores.vector_distance.is_some());
                assert!(!top_scores.bm25_scores.is_empty());

                // Verify foreground latency distribution and background resource budget peaks!
                fg_latencies_us.sort_unstable();
                let p50_us = fg_latencies_us[fg_latencies_us.len() / 2];
                let p95_us = fg_latencies_us[(fg_latencies_us.len() * 95) / 100];
                let max_us = *fg_latencies_us.last().expect("foreground latencies recorded");
                let sched_budgets = scheduler.budgets().clone();
                let paused_budgets = paused_text_scheduler.budgets().clone();
                let budget_peak_bytes = sched_budgets.peak_memory_bytes().max(paused_budgets.peak_memory_bytes());
                drop(scheduler);
                drop(paused_text_scheduler);
                drop(exec_ctx);
                assert_eq!(sched_budgets.reserved_memory_bytes(), 0);
                assert_eq!(sched_budgets.in_flight_io(), 0);
                assert_eq!(paused_budgets.reserved_memory_bytes(), 0);
                assert_eq!(paused_budgets.in_flight_io(), 0);
                assert!(
                    budget_peak_bytes > 0 && budget_peak_bytes <= maint_config.memory_bytes.get(),
                    "peak memory {budget_peak_bytes} must stay within configured budget {}",
                    maint_config.memory_bytes.get()
                );
                let maint_records = diagnostics.snapshot().maintenance;
                let max_task_peak_mem = maint_records.iter().map(|r| r.peak_memory_bytes).max().unwrap_or(0);
                let total_io_read_bytes: u64 = maint_records.iter().map(|r| r.io_read_bytes).sum();
                let total_io_write_bytes: u64 = maint_records.iter().map(|r| r.io_write_bytes).sum();
                assert!(max_task_peak_mem > 0 && total_io_read_bytes > 0 && total_io_write_bytes > 0);
                eprintln!(
                    "[pr05-telemetry] fg_requests={} fg_p50_us={} fg_p95_us={} fg_max_us={} bg_budget_peak_bytes={} bg_task_peak_bytes={} bg_io_read_bytes={} bg_io_write_bytes={}",
                    fg_latencies_us.len(),
                    p50_us,
                    p95_us,
                    max_us,
                    budget_peak_bytes,
                    max_task_peak_mem,
                    total_io_read_bytes,
                    total_io_write_bytes
                );
            })
        },
    );
}

#[test]
#[serial_test::serial]
fn pr05_admin_off_toggle_stops_optimization_while_necessary_maintenance_completes() {
    use crate::app::storage_api::object_usecase::StorageObjectOptions;
    use crate::app::storage_api::test::contract::{list::ListOperations as _, object::ObjectOperations as _};
    use crate::vector::protocol::Response;
    use std::num::{NonZeroU16, NonZeroUsize};
    use time::{Duration as TimeDuration, OffsetDateTime};
    use tokio::time::{Duration, Instant, timeout};

    temp_env::with_vars(
        [
            (rustfs_config::ENV_S3VECTORS_ENABLE, Some("true")),
            (ENV_S3VECTORS_MAINTENANCE_ENABLE, Some("off")),
            (rustfs_config::ENV_S3VECTORS_INVERTED_INDEX_WRITE, Some("true")),
            (rustfs_config::ENV_S3VECTORS_INVERTED_INDEX_FLEET_CONFIRMED, Some("true")),
            (ENV_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT, None),
        ],
        || {
            run_large_stack_test("vector-pr05-admin-off-toggle", || async {
                let fixture = Fixture::new().await;
                let bucket_name = format!("pr05-off-{}", uuid::Uuid::new_v4().simple());
                fixture
                    .execute(Request::CreateVectorBucket(
                        serde_json::from_value(json!({ "vectorBucketName": bucket_name })).expect("create bucket req"),
                    ))
                    .await
                    .expect("create vector bucket");

                for index_name in ["active.no.opt", "deleted.reclaim"] {
                    fixture
                        .execute(Request::CreateIndex(
                            serde_json::from_value(json!({
                                "vectorBucketName": bucket_name,
                                "indexName": index_name,
                                "dataType": "float32",
                                "dimension": 2,
                                "distanceMetric": "euclidean"
                            }))
                            .expect("create index req"),
                        ))
                        .await
                        .expect("create index");
                    // Write 1,080 rows across 3 fragments (>= 1,024 ANN threshold and >= 2 compaction fragments).
                    for batch in 0..3_usize {
                        let vectors: Vec<_> = (0..360_usize)
                            .map(|offset| {
                                let id = batch * 360 + offset;
                                json!({
                                    "key": format!("k-{id:04}"),
                                    "data": { "float32": [1.0 + id as f32, batch as f32] },
                                    "metadata": { "body": format!("necessary backfill {id}") }
                                })
                            })
                            .collect();
                        fixture
                            .execute(Request::PutVectors(
                                serde_json::from_value(json!({
                                    "vectorBucketName": bucket_name,
                                    "indexName": index_name,
                                    "vectors": vectors
                                }))
                                .expect("seed put req"),
                            ))
                            .await
                            .expect("seed put vectors");
                    }
                }

                let admitted = fixture
                    .service
                    .admit(fixture.verified(Request::GetVectorBucket(
                        serde_json::from_value(json!({ "vectorBucketName": bucket_name })).expect("admit GetVectorBucket req"),
                    )))
                    .await
                    .expect("admit GetVectorBucket");
                let bucket = admitted.bucket.as_ref().expect("admitted bucket").clone();
                drop(admitted);
                let native = fixture.app.object_store();
                let catalog = Arc::new(
                    Catalog::for_vector_scope(
                        Backend::new_with_managed_candidate_reader(
                            native.clone(),
                            Arc::new(super::super::dataset::CandidateReader::default()),
                        ),
                        bucket.clone(),
                    )
                    .await
                    .expect("open vector catalog"),
                );
                let index_id = async |name: &str| {
                    let (guard, entry) = catalog
                        .begin_vector_operation(
                            &bucket,
                            &Namespace::parse("indexes").expect("indexes namespace"),
                            &CatalogName::parse(name).expect("index catalog name"),
                        )
                        .await
                        .expect("begin vector operation");
                    drop(guard);
                    entry.head().resource_identity().clone()
                };
                let active_id = index_id("active.no.opt").await;
                let deleted_id = index_id("deleted.reclaim").await;

                // Age objects on `deleted.reclaim` (including a paginated QueryVectors session), then DeleteIndex.
                let Response::QueryVectors(paged) = fixture
                    .execute(Request::QueryVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": "deleted.reclaim",
                            "topK": 140,
                            "queryVector": { "float32": [1.0, 0.0] }
                        }))
                        .expect("paged query req"),
                    ))
                    .await
                    .expect("paged query")
                else {
                    panic!("expected QueryVectors response");
                };
                assert!(paged.next_token.is_some());
                let deleted_prefix = format!(".rustfs-table/{}/", deleted_id.table_id().as_str());
                let storage_bucket = bucket.storage_bucket_id().as_str().to_owned();
                let listed = native
                    .clone()
                    .list_objects_v2(&storage_bucket, &deleted_prefix, None, None, 1000, false, None, false)
                    .await
                    .expect("list deleted index objects");
                let expired = OffsetDateTime::now_utc() - TimeDuration::hours(2);
                for obj in &listed.objects {
                    native
                        .put_object_metadata(
                            &storage_bucket,
                            &obj.name,
                            &StorageObjectOptions {
                                mod_time: Some(expired),
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("age deleted index object");
                }

                let server_off = rustfs_config::server_config::Config::unmarshal(
                    br#"{"s3vectors_maintenance":{"_":[{"key":"enable","value":"off"}]}}"#,
                )
                .expect("unmarshal server_off config");
                let mut config = VectorMaintenanceRuntimeConfig::from_server_config(&server_off)
                    .expect("parse runtime config")
                    .with_env_overrides()
                    .expect("apply env overrides");
                assert!(!config.enabled, "explicit admin off switch must disable optimization");
                config.text_build_requests = Some(fixture.service.server.text_build_requests.clone());
                config.diagnostics = Some(fixture.app.vector_diagnostics());
                config.retry_initial_backoff = Duration::from_secs(1);

                let (backend, exec_ctx) = execution_context(fixture.app.clone(), &config)
                    .await
                    .expect("maintenance execution context");
                let mut scheduler = VectorMaintenanceScheduler::new(
                    config,
                    backend,
                    exec_ctx.source.clone(),
                    exec_ctx.executor.clone(),
                    exec_ctx.identity.clone(),
                    None,
                )
                .expect("create admin-off scheduler");
                let token = CancellationToken::new();

                // Trigger PR 01 necessary maintenance after installing the scheduler queue:
                // TextBuild on `active.no.opt` and DeleteIndex on `deleted.reclaim`.
                fixture
                    .execute(Request::UpdateMetadataConfiguration(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": "active.no.opt",
                            "add": { "textSearchConfigurations": [{ "metadataKey": "body", "language": "en" }] }
                        }))
                        .expect("update metadata req"),
                    ))
                    .await
                    .expect("start text build on active.no.opt");
                fixture
                    .execute(Request::DeleteIndex(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": "deleted.reclaim"
                        }))
                        .expect("delete index req"),
                    ))
                    .await
                    .expect("delete deleted.reclaim");

                timeout(Duration::from_secs(90), async {
                    loop {
                        let _ = scheduler.start_ready(&token).await.expect("start ready jobs");
                        let _ = scheduler
                            .run_pass(&token, Instant::now() + Duration::from_secs(30))
                            .await
                            .expect("run maintenance pass");
                        let _ = scheduler.drain().await;

                        let Response::GetIndex(active_info) = fixture
                            .execute(Request::GetIndex(
                                serde_json::from_value(json!({
                                    "vectorBucketName": bucket_name,
                                    "indexName": "active.no.opt"
                                }))
                                .expect("GetIndex req"),
                            ))
                            .await
                            .expect("GetIndex active.no.opt")
                        else {
                            panic!("expected GetIndex");
                        };
                        let text_active = active_info
                            .index
                            .metadata_configuration
                            .as_ref()
                            .expect("metadata configuration")
                            .text_search_configurations
                            .iter()
                            .all(|c| c.status.as_deref() == Some("ACTIVE"));
                        let rem = native
                            .clone()
                            .list_objects_v2(&storage_bucket, &deleted_prefix, None, None, 32, false, None, false)
                            .await
                            .expect("list remaining deleted objects");
                        if text_active && rem.objects.is_empty() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                })
                .await
                .expect("PR 01 necessary maintenance (TextBuild + DeleteIndex reclamation) must finish when optimization is off");

                // Run two extra sweeps to prove AnnBuild and Compaction NEVER start on `active.no.opt` when `enabled = false`!
                for _ in 0..2 {
                    let _ = scheduler
                        .run_pass(&token, Instant::now() + Duration::from_secs(30))
                        .await
                        .expect("extra verification pass");
                    let _ = scheduler.drain().await;
                }
                let list_budget = VectorMaintenanceDiscoveryBudget::new(
                    CancellationToken::new(),
                    Instant::now() + Duration::from_secs(10),
                    NonZeroUsize::new(128).expect("job scan limit"),
                );
                for id in [&active_id, &deleted_id] {
                    let (jobs, _) = catalog
                        .list_vector_maintenance_jobs(id, None, NonZeroU16::new(64).expect("job page size"), &list_budget)
                        .await
                        .expect("list maintenance jobs")
                        .into_parts();
                    for job in &jobs {
                        assert!(
                            !job.job().kind().is_performance_optimization(),
                            "optimization job {:?} must never run when admin toggle is off",
                            job.job().kind()
                        );
                    }
                }
                let active_prefix = format!(".rustfs-table/{}/dataset/_indices/", active_id.table_id().as_str());
                let index_objs = native
                    .list_objects_v2(&storage_bucket, &active_prefix, None, None, 32, false, None, false)
                    .await
                    .expect("list index objects");
                assert!(
                    !index_objs.is_truncated && !index_objs.objects.is_empty(),
                    "TextBuild must persist inverted files even when optimization is off"
                );
                assert!(
                    index_objs.objects.iter().all(|object| {
                        object
                            .name
                            .strip_prefix(&active_prefix)
                            .and_then(|path| path.strip_suffix("/inverted.rfts"))
                            .is_some_and(|id| {
                                uuid::Uuid::parse_str(id).is_ok_and(|uuid| !uuid.is_nil() && uuid.to_string() == id)
                            })
                    }),
                    "only TextBuild files are permitted, found {:?}",
                    index_objs.objects.iter().map(|obj| &obj.name).collect::<Vec<_>>()
                );
            })
        },
    );
}
