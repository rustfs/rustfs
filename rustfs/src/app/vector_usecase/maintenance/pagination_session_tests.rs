// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::app::storage_api::object_usecase::{StorageObjectOptions, contract::object::ObjectOperations};
use crate::app::vector_usecase::{DefaultVectorUsecase, dataset::IndexRequest};
use crate::vector::pagination::{PaginationSession, ParsedToken, SessionBinding, SessionResults, SessionState};
use crate::vector::protocol::{ErrorCode, Response};
use crate::vector::service::VectorRequestAccess;
use std::num::{NonZeroU16, NonZeroUsize};
use time::Duration;

fn query(bucket: &str, token: Option<String>) -> Request {
    Request::QueryVectors(
        serde_json::from_value(json!({
            "vectorBucketName":bucket,"indexName":"maintenance.index","topK":205,
            "queryVector":{"float32":[0.0,0.0]},"returnDistance":true,"nextToken":token
        }))
        .unwrap(),
    )
}

async fn another_service_page(fixture: &Fixture, request: Request) -> crate::vector::protocol::dto::QueryVectorsOutput {
    let service =
        DefaultVectorUsecase::new(fixture.service.server.clone(), fixture.service.limits, NonZeroUsize::new(3).unwrap()).unwrap();
    let authorization = service.admit(fixture.verified(request.clone())).await.unwrap();
    let Response::QueryVectors(page) = service.execute_authorized(authorization, request).await.unwrap() else {
        panic!("query response");
    };
    page
}

#[test]
#[serial_test::serial]
fn native_pagination_rechecks_iam_and_retires_only_expired_sessions() {
    run_large_stack_test("native-pagination-session", || async {
        let (fixture, executor, catalog, initial, _) = fixture().await;
        let identity = initial.head().resource_identity().clone();
        let bucket = identity.vector_bucket().unwrap();
        let public = bucket.public_name().as_str();
        fixture
            .execute(Request::PutVectors(
                serde_json::from_value(json!({
                    "vectorBucketName":public,"indexName":"maintenance.index",
                    "vectors":(0..205).map(|i| json!({"key":format!("row-{i:03}"),"data":{"float32":[i,0]}})).collect::<Vec<_>>()
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        fixture
            .execute(Request::PutVectors(
                serde_json::from_value(json!({
                    "vectorBucketName":public,"indexName":"maintenance.index",
                    "vectors":[{"key":"row-204","data":{"float32":[204.0,0.0]}}]
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        fixture
            .set_statements(json!([
                {"Effect":"Allow","Action":"s3vectors:QueryVectors","Resource":"*"},
                {"Effect":"Deny","Action":"s3:*","Resource":"*"}
            ]))
            .await;
        let first = another_service_page(&fixture, query(public, None)).await;
        assert_eq!(first.vectors.len(), 100);
        let token = first.next_token.unwrap();
        let session_id = ParsedToken::parse(&token).unwrap().session_id().to_owned();
        let live_key = format!(".rustfs-table/{}/query-results/{session_id}.session", identity.table_id().as_str());
        let next = another_service_page(&fixture, query(public, Some(token.clone()))).await;
        assert_eq!(next.vectors[0].key, "row-100");
        fixture
            .set_statements(json!([
                {"Effect":"Deny","Action":"s3vectors:QueryVectors","Resource":"*"}
            ]))
            .await;
        assert_eq!(
            fixture.execute(query(public, Some(token.clone()))).await.unwrap_err().code(),
            ErrorCode::AccessDenied
        );
        fixture
            .set_statements(json!([
                {"Effect":"Allow","Action":"s3vectors:*","Resource":"*"},
                {"Effect":"Deny","Action":"s3:*","Resource":"*"}
            ]))
            .await;

        // Persist an already expired session through the same restricted, audited object I/O.
        let issued_at = OffsetDateTime::now_utc().unix_timestamp() - 7200;
        let expired = PaginationSession::new(SessionState {
            binding: SessionBinding {
                resource: [1; 32],
                principal: [2; 32],
                request: [3; 32],
            },
            snapshot_version: 1,
            snapshot_digest: [4; 32],
            issued_at,
            expires_at: issued_at + 900,
            results: SessionResults::List,
        })
        .unwrap();
        let expired_key = format!(".rustfs-table/{}/query-results/{}.session", identity.table_id().as_str(), expired.id());
        {
            let admitted = fixture.service.admit(fixture.verified(query(public, None))).await.unwrap();
            let (guard, entry) = catalog
                .begin_vector_operation(bucket, initial.head().namespace(), initial.head().name())
                .await
                .unwrap();
            let index = CatalogName::parse("maintenance.index").unwrap();
            let context = IndexRequest {
                owner: &fixture.service,
                authorization: &admitted,
                index: &index,
            };
            let managed = context
                .managed_query_results(Arc::new(guard), entry.definition())
                .await
                .unwrap();
            managed
                .objects
                .create_only(
                    &managed.access,
                    &CatalogObjectKey::try_new(expired_key.clone()).unwrap(),
                    bytes::Bytes::from_owner(expired.encode().unwrap()),
                )
                .await
                .unwrap();
        }
        // The injected age is observable in native metadata and preserves the exact body revision.
        let native = fixture.app.object_store();
        let mut info = native
            .get_object_info(identity.storage_bucket_id(), &expired_key, &StorageObjectOptions::default())
            .await
            .unwrap();
        let body_revision = info.data_dir;
        let old_time = OffsetDateTime::now_utc() - Duration::seconds(7200);
        info.metadata_only = true;
        info.mod_time = Some(old_time);
        let aged = native
            .copy_object(
                identity.storage_bucket_id(),
                &expired_key,
                identity.storage_bucket_id(),
                &expired_key,
                &mut info,
                &StorageObjectOptions::default(),
                &StorageObjectOptions {
                    mod_time: Some(old_time),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(aged.mod_time, Some(old_time));
        assert_eq!(aged.data_dir, body_revision);

        let (guard, current) = catalog
            .begin_vector_operation(bucket, initial.head().namespace(), initial.head().name())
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
        let resource =
            VectorMaintenanceResourceV1::try_new(&identity, initial.head().namespace(), initial.head().name()).unwrap();
        let snapshot = catalog
            .read_vector_maintenance_resource(&identity, initial.head().namespace(), initial.head().name())
            .await
            .unwrap();
        let executor = Arc::new(executor);
        let compaction = VectorMaintenanceSemanticSpec::try_new(
            resource.clone(),
            VectorMaintenanceKind::Compaction,
            VectorMaintenanceOrigin::Periodic,
            VectorMaintenanceInputV1::try_new(snapshot.head().cloned(), None, None).unwrap(),
            executor.source.identity.clone(),
            None,
            executor.source.policy.clone(),
        )
        .unwrap();
        let compaction = catalog
            .create_vector_maintenance_job(VectorMaintenanceJobSpec::from_semantic(compaction).unwrap())
            .await
            .unwrap();
        let outcome = execute_vector_maintenance_job(
            catalog.as_ref().clone(),
            resource.clone(),
            *compaction.job().job_id(),
            VectorMaintenanceWorker::try_new(
                "pagination-compaction".into(),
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
            outcome,
            VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Succeeded)
        ));
        let compacted = catalog
            .read_vector_maintenance_resource(&identity, initial.head().namespace(), initial.head().name())
            .await
            .unwrap();
        assert_ne!(
            compacted.head(),
            snapshot.head(),
            "compaction must publish a different committed manifest"
        );
        let snapshot = compacted;
        executor
            .prepare(
                catalog.clone(),
                VectorMaintenancePreparationAction::PrepareGc {
                    resource: resource.clone(),
                    kind: VectorMaintenanceKind::OrphanGc,
                    expected_head: Box::new(snapshot.head().unwrap().clone()),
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
        let (jobs, continuation) = catalog
            .list_vector_maintenance_jobs(&identity, None, NonZeroU16::new(64).unwrap(), &budget)
            .await
            .unwrap()
            .into_parts();
        assert!(continuation.is_none());
        let jobs: Vec<_> = jobs
            .into_iter()
            .filter(|job| *job.job().state() == VectorMaintenanceJobState::Queued)
            .collect();
        assert_eq!(jobs.len(), 1, "exactly one expired session must produce a retirement job");
        let outcome = execute_vector_maintenance_job(
            catalog.as_ref().clone(),
            resource,
            *jobs[0].job().job_id(),
            VectorMaintenanceWorker::try_new("pagination-gc".into(), uuid::Uuid::new_v4(), executor.source.identity.clone())
                .unwrap(),
            VectorMaintenanceExecutionContext {
                identity: executor.source.identity.clone(),
                source: executor.source.clone(),
                executor,
            },
            fresh_control(),
        )
        .await
        .unwrap();
        assert!(matches!(
            outcome,
            VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Succeeded)
        ));
        assert!(matches!(
            native
                .get_object_info(identity.storage_bucket_id(), &expired_key, &StorageObjectOptions::default())
                .await,
            Err(crate::app::storage_api::vector_usecase::StorageError::ObjectNotFound(_, _))
        ));
        native
            .get_object_info(identity.storage_bucket_id(), &live_key, &StorageObjectOptions::default())
            .await
            .unwrap();
        let next = another_service_page(&fixture, query(public, Some(token))).await;
        assert_eq!(next.vectors[0].key, "row-100");
    });
}

#[test]
#[serial_test::serial]
fn cross_node_pagination_survives_continuous_overwrites_and_deletes_then_reclaims_after_retention() {
    use crate::app::storage_api::test::RUSTFS_META_BUCKET;
    use crate::app::storage_api::test::contract::list::ListOperations as _;
    use tokio::time::{Duration as TokioDuration, Instant, timeout};

    temp_env::with_vars(
        [
            (rustfs_config::ENV_S3VECTORS_ENABLE, Some("true")),
            (ENV_S3VECTORS_MAINTENANCE_ENABLE, Some("off")),
            (ENV_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT, None),
        ],
        || {
            run_large_stack_test("cross-node-pagination-reclaim", || async {
                let (fixture, executor, catalog, initial, control) = fixture().await;
                let identity = initial.head().resource_identity().clone();
                let bucket = identity.vector_bucket().unwrap().clone();
                let public = bucket.public_name().as_str();
                let native = fixture.app.object_store();

                let slot_a = crate::runtime_sources::ServerContextSlot::new();
                assert!(slot_a.install(fixture.app.clone()));
                let slot_b = crate::runtime_sources::ServerContextSlot::new();
                assert!(slot_b.install(fixture.app.clone()));
                let node_a =
                    DefaultVectorUsecase::new(slot_a.clone(), fixture.service.limits, NonZeroUsize::new(2).unwrap()).unwrap();
                let node_b =
                    DefaultVectorUsecase::new(slot_b.clone(), fixture.service.limits, NonZeroUsize::new(2).unwrap()).unwrap();

                let exec_on = async |node: &DefaultVectorUsecase, request: Request| {
                    let authorized = node.admit(fixture.verified(request.clone())).await.unwrap();
                    node.execute_authorized(authorized, request).await
                };

                let initial_vectors = (0..160)
                    .map(|i| {
                        json!({
                            "key": format!("row-{i:03}"),
                            "data": {"float32": [i as f32, 1.0]},
                            "metadata": {"epoch": 0, "slot": i}
                        })
                    })
                    .collect::<Vec<_>>();
                exec_on(
                    &node_a,
                    Request::PutVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": public,
                            "indexName": "maintenance.index",
                            "vectors": initial_vectors
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap();

                let (guard, snap_entry) = catalog
                    .begin_vector_operation(&bucket, initial.head().namespace(), initial.head().name())
                    .await
                    .unwrap();
                let snapshot_manifest = snap_entry.head().metadata().object_key().as_str().to_owned();
                drop(guard);
                let data_prefix = format!("{}data/", identity.dataset_prefix());
                let initial_data_page = native
                    .clone()
                    .list_objects_v2(identity.storage_bucket_id(), &data_prefix, None, None, 32, false, None, false)
                    .await
                    .unwrap();
                assert_eq!(initial_data_page.objects.len(), 1);
                let snapshot_data_file = initial_data_page.objects[0].name.clone();

                let Response::ListVectors(list_page_1) = exec_on(
                    &node_a,
                    Request::ListVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": public,
                            "indexName": "maintenance.index",
                            "maxResults": 60,
                            "returnData": true,
                            "returnMetadata": true
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap() else {
                    panic!("expected ListVectors page 1");
                };
                assert_eq!(list_page_1.vectors.len(), 60);
                let list_token_1 = list_page_1.next_token.clone().expect("list page 1 token");
                let list_session_id = ParsedToken::parse(&list_token_1).unwrap().session_id().to_owned();
                let list_session_key =
                    format!(".rustfs-table/{}/query-results/{list_session_id}.session", identity.table_id().as_str());

                let Response::QueryVectors(query_page_1) = exec_on(
                    &node_a,
                    Request::QueryVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": public,
                            "indexName": "maintenance.index",
                            "topK": 150,
                            "queryVector": {"float32": [0.0, 1.0]},
                            "returnDistance": true,
                            "returnMetadata": true
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap() else {
                    panic!("expected QueryVectors page 1");
                };
                assert_eq!(query_page_1.vectors.len(), 100);
                let query_token_1 = query_page_1.next_token.clone().expect("query page 1 token");
                let query_session_id = ParsedToken::parse(&query_token_1).unwrap().session_id().to_owned();
                let query_session_key =
                    format!(".rustfs-table/{}/query-results/{query_session_id}.session", identity.table_id().as_str());

                let mut collected_list = list_page_1.vectors;
                let mut collected_query = query_page_1.vectors;
                let mut list_token_2 = None;

                // Continuous overwrites and deletes across both nodes while continuing pagination cross-node:
                // - Rounds 0..2 overwrite row-000..row-099 (2 * 50 = 100 rows) and delete row-100..row-159 (2 * 30 = 60 rows),
                //   completely superseding Fragment 0 (snapshot_data_file) in 4 commits.
                // - Rounds 2..19 add 17 more commits (21 post-snapshot commits total) so every manifest referencing
                //   snapshot_data_file or snapshot_manifest moves strictly beyond the 16-manifest sliding retention window.
                for round in 0..19_usize {
                    let writer = if round % 2 == 0 { &node_a } else { &node_b };
                    let overwrites = if round < 2 {
                        let start = round * 50;
                        (start..start + 50)
                            .map(|i| {
                                json!({
                                    "key": format!("row-{i:03}"),
                                    "data": {"float32": [999.0, round as f32]},
                                    "metadata": {"epoch": round + 1, "slot": i}
                                })
                            })
                            .chain(std::iter::once(json!({
                                "key": format!("fresh-{round:02}"),
                                "data": {"float32": [500.0 + round as f32, 2.0]},
                                "metadata": {"epoch": round + 1, "fresh": true}
                            })))
                            .collect::<Vec<_>>()
                    } else {
                        vec![json!({
                            "key": format!("fresh-{round:02}"),
                            "data": {"float32": [500.0 + round as f32, 2.0]},
                            "metadata": {"epoch": round + 1, "fresh": true}
                        })]
                    };
                    exec_on(
                        writer,
                        Request::PutVectors(
                            serde_json::from_value(json!({
                                "vectorBucketName": public,
                                "indexName": "maintenance.index",
                                "vectors": overwrites
                            }))
                            .unwrap(),
                        ),
                    )
                    .await
                    .unwrap();

                    if round < 2 {
                        let del_start = 100 + round * 30;
                        let del_keys = (del_start..del_start + 30).map(|i| format!("row-{i:03}")).collect::<Vec<_>>();
                        exec_on(
                            writer,
                            Request::DeleteVectors(
                                serde_json::from_value(json!({
                                    "vectorBucketName": public,
                                    "indexName": "maintenance.index",
                                    "keys": del_keys
                                }))
                                .unwrap(),
                            ),
                        )
                        .await
                        .unwrap();
                    }

                    if round == 1 {
                        // Cross-node continuation on Node B mid-overwrite/delete stream.
                        let Response::ListVectors(list_page_2) = exec_on(
                            &node_b,
                            Request::ListVectors(
                                serde_json::from_value(json!({
                                    "vectorBucketName": public,
                                    "indexName": "maintenance.index",
                                    "maxResults": 60,
                                    "returnData": true,
                                    "returnMetadata": true,
                                    "nextToken": list_token_1
                                }))
                                .unwrap(),
                            ),
                        )
                        .await
                        .unwrap() else {
                            panic!("expected ListVectors page 2 on node_b");
                        };
                        assert_eq!(list_page_2.vectors.len(), 60);
                        list_token_2 = Some(list_page_2.next_token.expect("list page 2 token"));
                        collected_list.extend(list_page_2.vectors);
                    }

                    if round == 14 {
                        // Cross-node QueryVectors continuation on Node B after Fragment 0 is completely superseded and >16 commits exist.
                        let Response::QueryVectors(query_page_2) = exec_on(
                            &node_b,
                            Request::QueryVectors(
                                serde_json::from_value(json!({
                                    "vectorBucketName": public,
                                    "indexName": "maintenance.index",
                                    "topK": 150,
                                    "queryVector": {"float32": [0.0, 1.0]},
                                    "returnDistance": true,
                                    "returnMetadata": true,
                                    "nextToken": query_token_1
                                }))
                                .unwrap(),
                            ),
                        )
                        .await
                        .unwrap() else {
                            panic!("expected QueryVectors page 2 on node_b");
                        };
                        assert_eq!(query_page_2.vectors.len(), 50);
                        assert!(query_page_2.next_token.is_none());
                        collected_query.extend(query_page_2.vectors);
                    }
                }

                // Start background worker with optimization disabled; active snapshot within retention must stay intact!
                let shutdown = CancellationToken::new();
                let runtime = spawn(slot_b.clone(), None, &shutdown);

                // Final cross-node ListVectors continuation back on Node A after >22 manifest versions exist.
                let Response::ListVectors(list_page_3) = exec_on(
                    &node_a,
                    Request::ListVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": public,
                            "indexName": "maintenance.index",
                            "maxResults": 60,
                            "returnData": true,
                            "returnMetadata": true,
                            "nextToken": list_token_2.expect("list_token_2 set")
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap() else {
                    panic!("expected ListVectors page 3 on node_a");
                };
                assert_eq!(list_page_3.vectors.len(), 40);
                assert!(list_page_3.next_token.is_none());
                collected_list.extend(list_page_3.vectors);

                // Verify the entire paginated ListVectors & QueryVectors results match the exact original epoch=0 snapshot!
                assert_eq!(collected_list.len(), 160);
                collected_list.sort_by(|a, b| a.key.cmp(&b.key));
                for (i, item) in collected_list.iter().enumerate() {
                    assert_eq!(item.key, format!("row-{i:03}"));
                    assert_eq!(item.metadata, Some(json!({"epoch": 0, "slot": i})));
                }
                assert_eq!(collected_query.len(), 150);
                for (i, item) in collected_query.iter().enumerate() {
                    assert_eq!(item.key, format!("row-{i:03}"));
                    assert_eq!(item.metadata, Some(json!({"epoch": 0, "slot": i})));
                }

                // Verify live head on Node B sees the overwrites and deletions.
                let Response::GetVectors(live_sample) = exec_on(
                    &node_b,
                    Request::GetVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": public,
                            "indexName": "maintenance.index",
                            "keys": ["row-000", "row-095", "row-150", "fresh-18"],
                            "returnMetadata": true
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap() else {
                    panic!("expected GetVectors on live head");
                };
                let mut live_keys = live_sample.vectors.iter().map(|v| v.key.as_str()).collect::<Vec<_>>();
                live_keys.sort_unstable();
                assert_eq!(live_keys, ["fresh-18", "row-000", "row-095"]);
                let row0 = live_sample.vectors.iter().find(|v| v.key == "row-000").unwrap();
                assert_eq!(row0.metadata, Some(json!({"epoch": 1, "slot": 0})));

                // Start background worker while all objects are fresh (<15m safety window) and optimization is disabled:
                // retention-protected snapshot manifest, data file, and session objects MUST remain intact.
                tokio::time::sleep(TokioDuration::from_millis(200)).await;
                crate::startup_shutdown::stop_catalog_background_task(Some(runtime))
                    .await
                    .unwrap();

                // Before retention expires, snapshot manifest, data file, and session objects MUST still exist.
                for protected in [&snapshot_manifest, &snapshot_data_file, &list_session_key, &query_session_key] {
                    native
                        .get_object_info(identity.storage_bucket_id(), protected, &StorageObjectOptions::default())
                        .await
                        .expect("retention-protected snapshot and session files must not be reclaimed early");
                }

                // Identify all objects referenced by the current live Catalog head so live manifests and live .lance
                // fragments retain their fresh timestamps during reclamation.
                let (live_guard, live_entry) = catalog
                    .begin_vector_operation(&bucket, initial.head().namespace(), initial.head().name())
                    .await
                    .unwrap();
                let live_commit_suffix = format!("{}.json", live_entry.head().version_token().as_str());
                let (_, adapter) = executor
                    .preparation_adapter(
                        catalog.clone(),
                        Arc::new(live_guard),
                        uuid::Uuid::new_v4(),
                        crate::app::object::ManagedMaintenancePreparationPurpose::GarbageCollectionPlanning,
                        control.clone(),
                    )
                    .await
                    .unwrap();
                let live_refs: std::collections::BTreeSet<String> = adapter
                    .collect_candidate_references(live_entry.head().metadata(), live_entry.head().format_descriptor())
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|reference| reference.object_key().as_str().to_owned())
                    .collect();
                drop(adapter);
                assert!(
                    live_refs.len() >= 19
                        && live_refs.contains(live_entry.head().metadata().object_key().as_str())
                        && !live_refs.contains(&snapshot_manifest)
                        && !live_refs.contains(&snapshot_data_file),
                    "live head must reference current manifest and live fragments while excluding superseded epoch-0 snapshot"
                );

                // Expire retention window ONLY on superseded commit logs, non-live historical/orphan objects, and old session files.
                let expired_time = OffsetDateTime::now_utc() - Duration::hours(2);
                let backdate = async |target_bucket: &str, key: &str| {
                    native
                        .put_object_metadata(
                            target_bucket,
                            key,
                            &StorageObjectOptions {
                                mod_time: Some(expired_time),
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("backdate object metadata preserving body revision");
                };

                let paths = crate::table_catalog::test_support::vector_catalog_paths();
                let commit_prefix = paths.commit_log_entries_prefix(identity.storage_bucket_id(), identity.table_id().as_str());
                let commit_objects = native
                    .clone()
                    .list_objects_v2(RUSTFS_META_BUCKET, &commit_prefix, None, None, 1000, false, None, false)
                    .await
                    .unwrap();
                assert!(!commit_objects.is_truncated);
                assert!(
                    commit_objects.objects.len() > 20,
                    "continuous writes must exceed the 16-manifest retention window"
                );
                for commit_obj in &commit_objects.objects {
                    if !commit_obj.name.ends_with(&live_commit_suffix) {
                        backdate(RUSTFS_META_BUCKET, &commit_obj.name).await;
                    }
                }

                let table_prefix = format!(".rustfs-table/{}/", identity.table_id().as_str());
                let all_objects = native
                    .clone()
                    .list_objects_v2(identity.storage_bucket_id(), &table_prefix, None, None, 1000, false, None, false)
                    .await
                    .unwrap();
                assert!(!all_objects.is_truncated);
                for obj in &all_objects.objects {
                    if !live_refs.contains(&obj.name) {
                        backdate(identity.storage_bucket_id(), &obj.name).await;
                    }
                }

                // Start a fresh active pagination session right before spawning maintenance so fresh and expired .session
                // files coexist in query-results/ alongside fresh live .lance fragments and aged historical/orphan objects.
                let Response::ListVectors(fresh_page_1) = exec_on(
                    &node_a,
                    Request::ListVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": public,
                            "indexName": "maintenance.index",
                            "maxResults": 50,
                            "returnMetadata": true
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap() else {
                    panic!("expected fresh active ListVectors page 1");
                };
                assert_eq!(fresh_page_1.vectors.len(), 50);
                let fresh_list_token = fresh_page_1.next_token.expect("fresh active list page 1 token");
                let fresh_session_id = ParsedToken::parse(&fresh_list_token).unwrap().session_id().to_owned();
                let fresh_session_key =
                    format!(".rustfs-table/{}/query-results/{fresh_session_id}.session", identity.table_id().as_str());

                // Restart background worker (with performance optimization still disabled) so startup sweep reclaims expired history, orphans, and sessions.
                let shutdown = CancellationToken::new();
                let runtime = spawn(slot_b.clone(), None, &shutdown);
                let mut last_unavailable = None;
                let reclaim_wait = timeout(TokioDuration::from_secs(60), async {
                    loop {
                        let mut all_gone = true;
                        for reclaimed in [&snapshot_manifest, &snapshot_data_file, &list_session_key, &query_session_key] {
                            if !matches!(
                                native
                                    .get_object_info(identity.storage_bucket_id(), reclaimed, &StorageObjectOptions::default())
                                    .await,
                                Err(crate::app::storage_api::vector_usecase::StorageError::ObjectNotFound(_, _))
                            ) {
                                all_gone = false;
                                break;
                            }
                        }
                        if all_gone {
                            let poll_budget = VectorMaintenanceDiscoveryBudget::new(
                                CancellationToken::new(),
                                Instant::now() + TokioDuration::from_secs(10),
                                NonZeroUsize::new(128).unwrap(),
                            );
                            match catalog
                                .list_vector_maintenance_jobs(&identity, None, NonZeroU16::new(64).unwrap(), &poll_budget)
                                .await
                            {
                                Ok(page) => {
                                    last_unavailable = None;
                                    let (jobs, next) = page.into_parts();
                                    if next.is_none()
                                        && !jobs.is_empty()
                                        && jobs
                                            .iter()
                                            .all(|job| *job.job().state() == VectorMaintenanceJobState::Succeeded)
                                    {
                                        return Ok(());
                                    }
                                }
                                // The worker can publish job metadata during the authoritative listing.
                                Err(error) if error.is_unavailable() => last_unavailable = Some(error),
                                Err(error) => return Err(error),
                            }
                        }
                        tokio::time::sleep(TokioDuration::from_millis(200)).await;
                    }
                })
                .await;
                crate::startup_shutdown::stop_catalog_background_task(Some(runtime))
                    .await
                    .unwrap();
                reclaim_wait
                    .unwrap_or_else(|_| {
                        panic!("necessary maintenance did not reclaim expired objects and finish its jobs: {last_unavailable:?}")
                    })
                    .expect("read maintenance jobs while awaiting reclamation");

                // Fresh active session and all live referenced objects must remain intact and continue cross-node on Node B.
                native
                    .get_object_info(identity.storage_bucket_id(), &fresh_session_key, &StorageObjectOptions::default())
                    .await
                    .expect("fresh active pagination session must survive reclamation of expired sessions");
                for live_key in &live_refs {
                    native
                        .get_object_info(identity.storage_bucket_id(), live_key, &StorageObjectOptions::default())
                        .await
                        .expect("live referenced manifest and data files with fresh timestamps must remain intact");
                }
                let Response::ListVectors(fresh_page_2) = exec_on(
                    &node_b,
                    Request::ListVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": public,
                            "indexName": "maintenance.index",
                            "maxResults": 100,
                            "returnMetadata": true,
                            "nextToken": fresh_list_token
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap() else {
                    panic!("expected cross-node continuation of fresh active ListVectors session on node_b");
                };
                assert_eq!(fresh_page_2.vectors.len(), 69);
                assert!(fresh_page_2.next_token.is_none());

                // Expired session tokens must now be rejected cleanly.
                assert!(
                    exec_on(
                        &node_b,
                        Request::ListVectors(
                            serde_json::from_value(json!({
                                "vectorBucketName": public,
                                "indexName": "maintenance.index",
                                "maxResults": 60,
                                "nextToken": list_token_1
                            }))
                            .unwrap(),
                        ),
                    )
                    .await
                    .is_err()
                );

                // Zero AnnBuild or Compaction jobs may have been scheduled while optimization is disabled.
                let budget = VectorMaintenanceDiscoveryBudget::new(
                    CancellationToken::new(),
                    Instant::now() + TokioDuration::from_secs(30),
                    NonZeroUsize::new(128).unwrap(),
                );
                let (jobs, next) = catalog
                    .list_vector_maintenance_jobs(&identity, None, NonZeroU16::new(64).unwrap(), &budget)
                    .await
                    .unwrap()
                    .into_parts();
                assert!(next.is_none());
                assert!(!jobs.is_empty());
                for job in jobs {
                    assert!(
                        job.job().kind().is_necessary_maintenance(),
                        "unexpected performance optimization job {:?} when enable=off",
                        job.job().kind()
                    );
                    assert_eq!(*job.job().state(), VectorMaintenanceJobState::Succeeded);
                }

                // Live dataset on both nodes remains completely readable and consistent (160 - 60 deleted + 19 fresh = 119 vectors).
                let Response::ListVectors(live_list) = exec_on(
                    &node_a,
                    Request::ListVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": public,
                            "indexName": "maintenance.index",
                            "maxResults": 500
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap() else {
                    panic!("expected live ListVectors");
                };
                assert_eq!(live_list.vectors.len(), 119);
            })
        },
    );
}
