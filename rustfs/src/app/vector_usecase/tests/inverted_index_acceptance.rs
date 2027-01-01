// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Acceptance tests for inverted index construction, queries, recovery, encryption, quotas,
//! compaction, pagination snapshot protection and GC.

mod queries;

use super::compat_harness::{SdkServer, cleanup_iam, signed_tcp_socket_call};
use super::sdk_acceptance::encryption::EncryptionFixture;
use super::*;
use crate::app::storage_api::object_usecase::StorageObjectOptions;
use crate::app::storage_api::test::{
    RUSTFS_META_BUCKET,
    bucket::quota::{BucketQuota, checker::QuotaChecker},
    contract::{
        list::ListOperations as _,
        object::{ObjectIO as _, ObjectOperations as _},
    },
    data_usage::seed_bucket_usage_memory_for_test,
    set_disk::initialize_quota_ledger_for_test,
};
use crate::app::storage_api::vector_usecase::StorageError;
use crate::table_catalog::{
    CatalogObjectKey, VectorCatalogEntry, VectorCatalogOperationGuard, VectorMaintenanceClaimCondition,
    VectorMaintenanceClaimOutcome, VectorMaintenanceControl, VectorMaintenanceDiscoveryBudget, VectorMaintenanceExecutionContext,
    VectorMaintenanceExecutionIdentityV1, VectorMaintenanceExecutionOutcome, VectorMaintenanceFailureCode,
    VectorMaintenanceHeadV1, VectorMaintenanceInputV1, VectorMaintenanceJobSpec, VectorMaintenanceJobState,
    VectorMaintenanceKind, VectorMaintenanceNotEligible, VectorMaintenanceOrigin, VectorMaintenancePolicyV1,
    VectorMaintenancePreparationAction, VectorMaintenanceResourceV1, VectorMaintenanceRuntimeConfig,
    VectorMaintenanceSemanticSpec, VectorMaintenanceWorker, VectorMaintenanceWorkerResult, execute_vector_maintenance_action,
    execute_vector_maintenance_job, vector_maintenance_enroll_commit_id,
};
use crate::vector::lance::{
    DatasetSnapshot, FieldCorpusBm25Stats, LanceManifestAdapter, LanceOperationContext, SnapshotInvertedIndex, VectorProjection,
};
use crate::vector::service::VectorRequestAccess as _;
use aws_sdk_s3vectors::types::{
    DataType, DistanceMetric, EncryptionConfiguration, MetadataConfiguration, PutInputVector, SseType, TextSearchConfiguration,
    VectorData,
};
use aws_smithy_types::Document;
use futures_util::FutureExt as _;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::{NonZeroU16, NonZeroUsize};
use std::panic::AssertUnwindSafe;
use std::time::Duration;
use tokio::io::AsyncReadExt as _;
use tokio_util::sync::CancellationToken;

fn run_inverted_index_test<F, Fut>(name: &'static str, test: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    temp_env::with_vars(
        [
            (rustfs_config::ENV_S3VECTORS_INVERTED_INDEX_WRITE, Some("true")),
            (rustfs_config::ENV_S3VECTORS_INVERTED_INDEX_FLEET_CONFIRMED, Some("true")),
        ],
        || run_large_stack_test(name, test),
    );
}

type LogicalFieldCorpus = (FieldCorpusBm25Stats, BTreeMap<String, (u32, BTreeMap<String, u32>)>);

async fn call_ok(fixture: &Fixture, operation: &str, body: Value) -> Value {
    let (status, output) = signed_tcp_socket_call(fixture, operation, body).await;
    assert_eq!(status, http::StatusCode::OK, "{operation} failed: {output}");
    output
}

async fn open_committed_lance_snapshot(
    fixture: &Fixture,
    index_arn: &str,
) -> (Arc<VectorCatalogOperationGuard>, VectorCatalogEntry, DatasetSnapshot<Backend>) {
    let request = Request::GetVectors(
        serde_json::from_value(json!({
            "indexArn": index_arn,
            "keys": ["probe"],
            "returnData": false,
            "returnMetadata": false
        }))
        .unwrap(),
    );
    let admitted = fixture.service.admit(fixture.verified(request)).await.unwrap();
    let catalog = admitted.catalog.as_ref().unwrap().clone();
    let RequestTarget::Index { index, .. } = &admitted.target else {
        panic!("expected admitted Index target");
    };
    let index = index.clone();
    let (operation, entry) = catalog
        .begin_vector_operation(admitted.bucket.as_ref().unwrap(), &index_namespace().unwrap(), &index)
        .await
        .unwrap();
    let guard = Arc::new(operation);
    let index_req = dataset::IndexRequest {
        owner: &fixture.service,
        authorization: &admitted,
        index: &index,
    };
    let managed = index_req.managed_dataset(guard.clone(), entry.definition()).await.unwrap();
    let spec = LanceManifestAdapter::<Backend>::index_from_catalog(&entry).unwrap();
    let adapter = LanceManifestAdapter::new_guarded(
        LanceOperationContext {
            catalog,
            objects: managed.objects,
            access: managed.access.clone(),
            guard: guard.clone(),
            definition: entry.definition().clone(),
        },
        index,
        spec,
        fixture.service.limits,
    )
    .unwrap();
    let snapshot = adapter.open_catalog_entry(&managed.access, &entry).await.unwrap();
    (guard, entry, snapshot)
}

async fn logical_corpus_by_field(
    snapshot: &DatasetSnapshot<Backend>,
    inverted: &SnapshotInvertedIndex,
) -> BTreeMap<String, LogicalFieldCorpus> {
    let mut row_ids = BTreeSet::new();
    for (&(_, frag_id), artifact) in &inverted.fragments {
        for entry in &artifact.doc_lengths {
            row_ids.insert((frag_id << 32) | u64::from(entry.row_offset));
        }
    }
    let row_id_vec: Vec<u64> = row_ids.into_iter().collect();
    let hydrated = snapshot
        .take_rows(
            &row_id_vec,
            VectorProjection {
                data: false,
                metadata: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(hydrated.len(), row_id_vec.len());
    let key_by_row_id: BTreeMap<u64, String> = row_id_vec.into_iter().zip(hydrated.into_iter().map(|r| r.key)).collect();

    let mut out = BTreeMap::new();
    for field_name in inverted.manifest.fields.keys() {
        let mut stats = inverted.corpus_bm25_stats(field_name).expect("field corpus stats");
        stats.covered_fragments = 0;
        stats.config_version = 0;
        let mut docs: BTreeMap<String, (u32, BTreeMap<String, u32>)> = BTreeMap::new();
        for (&(ref f, frag_id), artifact) in &inverted.fragments {
            if f != field_name {
                continue;
            }
            let mut tf_by_offset: BTreeMap<u32, BTreeMap<String, u32>> = BTreeMap::new();
            for term_entry in &artifact.terms {
                for posting in &term_entry.postings {
                    assert!(
                        tf_by_offset
                            .entry(posting.row_offset)
                            .or_default()
                            .insert(term_entry.term.clone(), posting.tf)
                            .is_none(),
                        "duplicate posting for term {} at offset {}",
                        term_entry.term,
                        posting.row_offset
                    );
                }
            }
            for len_entry in &artifact.doc_lengths {
                let row_id = (frag_id << 32) | u64::from(len_entry.row_offset);
                let key = key_by_row_id.get(&row_id).expect("live row key").clone();
                let terms = tf_by_offset.remove(&len_entry.row_offset).unwrap_or_default();
                let sum_tf: u32 = terms.values().copied().sum();
                assert_eq!(sum_tf, len_entry.field_len);
                assert!(
                    docs.insert(key.clone(), (len_entry.field_len, terms)).is_none(),
                    "duplicate live key {key} in inverted index for field {field_name}"
                );
            }
            assert!(tf_by_offset.is_empty());
        }
        out.insert(field_name.clone(), (stats, docs));
    }
    out
}

async fn interrupt_text_build_job(fixture: &Fixture, catalog: &Catalog, entry: &VectorCatalogEntry) -> Uuid {
    let head = entry.head();
    let resource = head.resource_identity();
    let observed = catalog
        .read_vector_maintenance_resource(resource, head.namespace(), head.name())
        .await
        .unwrap();
    let (account, _) = maintenance::resolve_identity(&fixture.app, "").await.unwrap();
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
            VectorMaintenanceWorker::try_new("interrupted-pr06-worker".into(), Uuid::new_v4(), identity).unwrap(),
            Uuid::new_v4(),
        )
        .await
        .unwrap();
    let VectorMaintenanceClaimOutcome::Acquired(work) = claim else {
        panic!("expected text build claim");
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
fn pr06_concurrent_mutations_interrupted_restart_and_ground_truth_exact_match() {
    use crate::table_catalog::{ENV_S3VECTORS_MAINTENANCE_ENABLE, ENV_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT};

    temp_env::with_vars(
        [
            (rustfs_config::ENV_S3VECTORS_INVERTED_INDEX_WRITE, Some("true")),
            (rustfs_config::ENV_S3VECTORS_INVERTED_INDEX_FLEET_CONFIRMED, Some("true")),
            (rustfs_config::ENV_S3VECTORS_ENABLE, Some("true")),
            (ENV_S3VECTORS_MAINTENANCE_ENABLE, Some("off")),
            (ENV_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT, None),
        ],
        || {
            run_large_stack_test("pr06-concurrent-crash-restart-ground-truth", || async {
                tokio::time::timeout(Duration::from_secs(120), async {
                    let mut fixture = Fixture::new().await;
                    let bucket = format!("pr06-gt-{}", Uuid::new_v4().simple());
                    call_ok(&fixture, "CreateVectorBucket", json!({"vectorBucketName": bucket})).await;

                    // Create primary index with one already-ACTIVE field (`summary` in `en`) and non-filterable `body`.
                    let created = call_ok(
                        &fixture,
                        "CreateIndex",
                        json!({
                            "vectorBucketName": bucket,
                            "indexName": "corpus.live",
                            "dataType": "float32",
                            "dimension": 2,
                            "distanceMetric": "euclidean",
                            "metadataConfiguration": {
                                "nonFilterableMetadataKeys": ["body"],
                                "textSearchConfigurations": [
                                    {"metadataKey": "summary", "language": "en"}
                                ]
                            }
                        }),
                    )
                    .await;
                    let index_arn = created["indexArn"].as_str().unwrap().to_owned();

                    let pad_payload = "paddingtoken ".repeat(560);
                    let make_vec_json = |id: usize, tag: &str| -> Value {
                        json!({
                            "key": format!("doc-{id:04}"),
                            "data": {"float32": [(id % 50) as f32, (id / 50) as f32]},
                            "metadata": {
                                "summary": format!("running benchmark {tag} group-{}", id % 9),
                                "body": [
                                    format!("distributed inverted index {tag} shard-{}", id % 13),
                                    format!("foxes jumping over fence {}", id % 5),
                                    pad_payload
                                ],
                                "title": format!("中文全文倒排索引构建{}批次{}", id % 11, tag),
                                "group": format!("g-{}", id % 4)
                            }
                        })
                    };

                    // Populate 1,200 vectors across 6 fragments (~8.8 MiB metadata > 8 MiB TextBuild byte batch bound).
                    let mut live_vectors: BTreeMap<String, Value> = BTreeMap::new();
                    for frag in 0..6_usize {
                        let start = frag * 200;
                        let batch: Vec<Value> = (start..start + 200).map(|i| make_vec_json(i, "seed")).collect();
                        for v in &batch {
                            live_vectors.insert(v["key"].as_str().unwrap().to_owned(), v.clone());
                        }
                        call_ok(&fixture, "PutVectors", json!({"indexArn": index_arn, "vectors": batch})).await;
                    }

                    // Add two new full-text fields (`body` in `en`, `title` in `zh`) via UpdateMetadataConfiguration.
                    call_ok(
                        &fixture,
                        "UpdateMetadataConfiguration",
                        json!({
                            "indexArn": index_arn,
                            "add": {
                                "textSearchConfigurations": [
                                    {"metadataKey": "body", "language": "en"},
                                    {"metadataKey": "title", "language": "zh"}
                                ]
                            }
                        }),
                    )
                    .await;

                    let info_building = call_ok(&fixture, "GetIndex", json!({"indexArn": index_arn})).await;
                    assert_eq!(
                        info_building["index"]["metadataConfiguration"]["textSearchConfigurations"],
                        json!([
                            {"metadataKey": "body", "language": "en", "status": "BUILDING"},
                            {"metadataKey": "summary", "language": "en", "status": "ACTIVE"},
                            {"metadataKey": "title", "language": "zh", "status": "BUILDING"}
                        ])
                    );

                    // While `body` and `title` are BUILDING:
                    // 1) Queries touching BUILDING fields fail with ValidationException (400).
                    for building_field in ["body", "title"] {
                        let (st, err) = signed_tcp_socket_call(
                            &fixture,
                            "QueryVectors",
                            json!({
                                "indexArn": index_arn,
                                "topK": 5,
                                "queryTexts": [{"metadataKey": building_field, "text": "distributed"}]
                            }),
                        )
                        .await;
                        assert_eq!(st, http::StatusCode::BAD_REQUEST);
                        assert_eq!(err["__type"], "ValidationException");
                    }
                    // 2) Already-ACTIVE field (`summary`) and pure vector queries continue serving without interruption!
                    let active_res = call_ok(
                        &fixture,
                        "QueryVectors",
                        json!({
                            "indexArn": index_arn,
                            "topK": 5,
                            "queryTexts": [{"metadataKey": "summary", "text": "running benchmark"}]
                        }),
                    )
                    .await;
                    assert_eq!(active_res["vectors"].as_array().unwrap().len(), 5);

                    // Execute batch 1 -> still BUILDING (1,024 of 1,200 source rows processed).
                    fixture.text_build_batch(&index_arn).await;
                    let after_b1 = call_ok(&fixture, "GetIndex", json!({"indexArn": index_arn})).await;
                    assert_eq!(
                        after_b1["index"]["metadataConfiguration"]["textSearchConfigurations"][0]["status"],
                        "BUILDING"
                    );

                    // Simulate worker interruption (`RecoveryRequired`), concurrent inserts, same-key overwrites,
                    // `DeleteVectors`, and two competing duplicate batch workers!
                    let (catalog, mid_entry) = fixture.index_entry(&index_arn).await;
                    let resource_id = mid_entry.head().resource_identity().clone();
                    let interrupted_job_id = interrupt_text_build_job(&fixture, &catalog, &mid_entry).await;

                    let mut concurrent_puts = vec![
                        make_vec_json(5, "overwritten-b1"),
                        make_vec_json(450, "overwritten-b1"),
                        make_vec_json(1150, "overwritten-b2"),
                    ];
                    for added in 1200..1225_usize {
                        concurrent_puts.push(make_vec_json(added, "inserted-live"));
                    }
                    for v in &concurrent_puts {
                        live_vectors.insert(v["key"].as_str().unwrap().to_owned(), v.clone());
                    }
                    call_ok(
                        &fixture,
                        "PutVectors",
                        json!({"indexArn": index_arn, "vectors": concurrent_puts}),
                    )
                    .await;

                    let deleted_keys = ["doc-0015", "doc-0515", "doc-1115"];
                    for k in deleted_keys {
                        live_vectors.remove(k);
                    }
                    call_ok(
                        &fixture,
                        "DeleteVectors",
                        json!({"indexArn": index_arn, "keys": deleted_keys}),
                    )
                    .await;

                    let (_, post_mut_entry) = fixture.index_entry(&index_arn).await;
                    let checkpoint = LanceManifestAdapter::<Backend>::text_build_checkpoint(post_mut_entry.head().format_descriptor())
                        .expect("decode checkpoint")
                        .expect("pending text build after concurrent mutations");
                    let (w1, w2) = tokio::join!(
                        maintenance::run_text_build_batch(fixture.app.clone(), catalog.clone(), &post_mut_entry),
                        maintenance::run_text_build_batch(fixture.app.clone(), catalog.clone(), &post_mut_entry)
                    );
                    let worker_outcomes = [w1, w2];
                    assert_eq!(
                        worker_outcomes
                            .iter()
                            .filter(|r| matches!(
                                r,
                                Ok(VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Succeeded))
                            ))
                            .count(),
                        1,
                        "exactly one competing TextBuild worker must publish the batch: {worker_outcomes:?}"
                    );
                    assert_eq!(
                        worker_outcomes
                            .iter()
                            .filter(|r| match r {
                                Ok(VectorMaintenanceWorkerResult::Skipped(
                                    VectorMaintenanceNotEligible::ResourceChanged
                                )) | Err(crate::table_catalog::VectorMaintenanceExecutionError::Catalog(
                                    crate::table_catalog::TableCatalogStoreError::LockUnavailable { .. }
                                )) => true,
                                Ok(VectorMaintenanceWorkerResult::TextRetry {
                                    resource,
                                    checkpoint: pending,
                                    diagnostic: None,
                                    ..
                                }) => *pending == checkpoint && resource.identity().is_ok_and(|id| id == resource_id),
                                _ => false,
                            })
                            .count(),
                        1,
                        "competing TextBuild worker must skip, lose the lock or defer the same batch: {worker_outcomes:?}"
                    );

                    // Simulate server restart: fresh `ServerContextSlot` with zero in-memory notifications recovers
                    // the interrupted job and drives `TextBuild` to `ACTIVE`.
                    let shutdown = CancellationToken::new();
                    let reopened_slot = ServerContextSlot::new();
                    assert!(reopened_slot.install(fixture.app.clone()));
                    fixture.service.server = reopened_slot.clone();
                    let runtime = maintenance::spawn(reopened_slot, None, &shutdown);

                    tokio::time::timeout(Duration::from_secs(60), async {
                        loop {
                            let info = call_ok(&fixture, "GetIndex", json!({"indexArn": index_arn})).await;
                            let cfgs = info["index"]["metadataConfiguration"]["textSearchConfigurations"]
                                .as_array()
                                .unwrap();
                            let all_active = cfgs.len() == 3 && cfgs.iter().all(|c| c["status"] == "ACTIVE");
                            let recovered = catalog
                                .read_vector_maintenance_job(&resource_id, interrupted_job_id)
                                .await
                                .unwrap()
                                .unwrap();
                            if all_active && *recovered.job().state() == VectorMaintenanceJobState::Succeeded {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(25)).await;
                        }
                    })
                    .await
                    .expect("restarted runtime must recover interrupted job and finish TextBuild");

                    crate::startup_shutdown::stop_catalog_background_task(Some(runtime))
                        .await
                        .unwrap();

                    // 1. Verify persisted inverted index against exact live dataset ground truth.
                    let (live_guard, _, live_snapshot) = open_committed_lance_snapshot(&fixture, &index_arn).await;
                    let gt_report = live_snapshot
                        .verify_inverted_index_against_ground_truth()
                        .await
                        .unwrap();
                    assert_eq!(gt_report.active_fields, vec!["body", "summary", "title"]);
                    assert!(gt_report.building_fields.is_empty());
                    let live_inverted = live_snapshot.read_inverted_index().await.unwrap().unwrap();
                    let live_corpus = logical_corpus_by_field(&live_snapshot, &live_inverted).await;
                    drop(live_snapshot);
                    drop(live_guard);

                    // 2. Build a brand-new reference index FROM SCRATCH over the exact final live dataset
                    // and compare field-by-field for exact equality of term dictionaries, postings, field lengths, and BM25 stats!
                    let scratch = call_ok(
                        &fixture,
                        "CreateIndex",
                        json!({
                            "vectorBucketName": bucket,
                            "indexName": "corpus.scratch",
                            "dataType": "float32",
                            "dimension": 2,
                            "distanceMetric": "euclidean",
                            "metadataConfiguration": {
                                "nonFilterableMetadataKeys": ["body"],
                                "textSearchConfigurations": [
                                    {"metadataKey": "body", "language": "en"},
                                    {"metadataKey": "summary", "language": "en"},
                                    {"metadataKey": "title", "language": "zh"}
                                ]
                            }
                        }),
                    )
                    .await;
                    let scratch_arn = scratch["indexArn"].as_str().unwrap();
                    let final_rows: Vec<Value> = live_vectors.values().cloned().collect();
                    for chunk in final_rows.chunks(200) {
                        call_ok(&fixture, "PutVectors", json!({"indexArn": scratch_arn, "vectors": chunk})).await;
                    }

                    let (scratch_guard, _, scratch_snapshot) = open_committed_lance_snapshot(&fixture, scratch_arn).await;
                    scratch_snapshot
                        .verify_inverted_index_against_ground_truth()
                        .await
                        .unwrap();
                    let scratch_inverted = scratch_snapshot.read_inverted_index().await.unwrap().unwrap();
                    let scratch_corpus = logical_corpus_by_field(&scratch_snapshot, &scratch_inverted).await;
                    drop(scratch_snapshot);
                    drop(scratch_guard);

                    assert_eq!(
                        live_corpus, scratch_corpus,
                        "recovered multi-batch inverted index must match fresh scratch build across all fields, postings, doc lengths, and BM25 stats"
                    );
                })
                .await
                .expect("pr06 concurrent crash/restart test timed out");
            })
        },
    );
}

#[test]
#[serial_test::serial]
fn pr06_field_remove_readd_preserves_raw_metadata_and_same_name_recreate_isolates_incarnations() {
    run_inverted_index_test("pr06-field-remove-readd-and-recreate", || async {
        tokio::time::timeout(Duration::from_secs(90), async {
            let fixture = Fixture::new().await;
            let bucket = format!("pr06-edge-{}", Uuid::new_v4().simple());
            call_ok(&fixture, "CreateVectorBucket", json!({"vectorBucketName": bucket})).await;

            let created = call_ok(
                &fixture,
                "CreateIndex",
                json!({
                    "vectorBucketName": bucket,
                    "indexName": "lifecycle.idx",
                    "dataType": "float32",
                    "dimension": 2,
                    "distanceMetric": "euclidean",
                    "metadataConfiguration": {
                        "nonFilterableMetadataKeys": ["body"],
                        "textSearchConfigurations": [
                            {"metadataKey": "body", "language": "en"},
                            {"metadataKey": "title"}
                        ]
                    }
                }),
            )
            .await;
            let arn = created["indexArn"].as_str().unwrap().to_owned();

            let original_body = json!(["The foxes are running", "bright amber"]);
            call_ok(
                &fixture,
                "PutVectors",
                json!({
                    "indexArn": arn,
                    "vectors": [
                        {
                            "key": "v-1",
                            "data": {"float32": [1.0, 2.0]},
                            "metadata": {"title": "Alpha Note", "body": original_body, "extra": 99}
                        },
                        {
                            "key": "v-2",
                            "data": {"float32": [3.0, 4.0]},
                            "metadata": {"title": "Beta Note", "body": "running cedar", "extra": 100}
                        }
                    ]
                }),
            )
            .await;

            let body_version_v1 = {
                let (_g, _e, snap) = open_committed_lance_snapshot(&fixture, &arn).await;
                snap.verify_inverted_index_against_ground_truth().await.unwrap();
                let inv = snap.inverted_manifest().unwrap().unwrap();
                assert_eq!(inv.artifacts.len(), 2);
                inv.fields["body"].config_version
            };

            // 1. Remove `body` from full-text search -> retires `body` artifacts while preserving raw user metadata!
            call_ok(
                &fixture,
                "UpdateMetadataConfiguration",
                json!({
                    "indexArn": arn,
                    "delete": {"textSearchConfigurations": [{"metadataKey": "body"}]}
                }),
            )
            .await;

            let fetched = call_ok(
                &fixture,
                "GetVectors",
                json!({"indexArn": arn, "keys": ["v-1", "v-2"], "returnMetadata": true}),
            )
            .await;
            let by_key: BTreeMap<&str, &Value> = fetched["vectors"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| (v["key"].as_str().unwrap(), &v["metadata"]))
                .collect();
            assert_eq!(
                by_key["v-1"]["body"], original_body,
                "removing FTS field must preserve raw array metadata"
            );
            assert_eq!(by_key["v-1"]["extra"], 99);
            assert_eq!(by_key["v-2"]["body"], "running cedar");

            {
                let (_g, _e, snap) = open_committed_lance_snapshot(&fixture, &arn).await;
                snap.verify_inverted_index_against_ground_truth().await.unwrap();
                let inv = snap.inverted_manifest().unwrap().unwrap();
                assert!(!inv.fields.contains_key("body"));
                assert!(inv.artifacts.iter().all(|a| a.field_name == "title"));
            }

            // 2. Re-add `body` with raw unicode analyzer (`language: None` instead of `"en"`) -> monotonic config_version!
            call_ok(
                &fixture,
                "UpdateMetadataConfiguration",
                json!({
                    "indexArn": arn,
                    "add": {"textSearchConfigurations": [{"metadataKey": "body"}]}
                }),
            )
            .await;
            fixture.text_build_batch(&arn).await;
            fixture.text_build_batch(&arn).await;

            {
                let (_g, _e, snap) = open_committed_lance_snapshot(&fixture, &arn).await;
                snap.verify_inverted_index_against_ground_truth().await.unwrap();
                let inv = snap.inverted_manifest().unwrap().unwrap();
                let new_ver = inv.fields["body"].config_version;
                assert!(
                    new_ver > body_version_v1,
                    "re-added field config_version ({new_ver}) must strictly exceed prior version ({body_version_v1})"
                );
                let loaded = snap.read_inverted_index().await.unwrap().unwrap();
                // Under raw unicode analyzer (`None`), "running" is indexed unstemmed while stop word "the" is retained.
                let body_stats = loaded.corpus_bm25_stats("body").unwrap();
                assert_eq!(body_stats.doc_frequencies.get("running"), Some(&2));
                assert_eq!(body_stats.doc_frequencies.get("the"), Some(&1));
            }

            // 3. Same-name DeleteIndex + CreateIndex recreate isolation!
            let (old_catalog, old_entry) = fixture.index_entry(&arn).await;
            let old_table_id = old_entry.head().resource_identity().table_id().as_str().to_owned();
            call_ok(&fixture, "DeleteIndex", json!({"indexArn": arn})).await;

            let recreated = call_ok(
                &fixture,
                "CreateIndex",
                json!({
                    "vectorBucketName": bucket,
                    "indexName": "lifecycle.idx",
                    "dataType": "float32",
                    "dimension": 2,
                    "distanceMetric": "euclidean",
                    "metadataConfiguration": {
                        "textSearchConfigurations": [{"metadataKey": "body", "language": "en"}]
                    }
                }),
            )
            .await;
            assert_eq!(recreated["indexArn"].as_str().unwrap(), arn);

            // Stale worker holding old incarnation entry must be cleanly skipped.
            let stale_worker = maintenance::run_text_build_batch(fixture.app.clone(), old_catalog, &old_entry)
                .await
                .unwrap();
            assert!(matches!(
                stale_worker,
                VectorMaintenanceWorkerResult::Skipped(VectorMaintenanceNotEligible::ResourceChanged)
            ));

            call_ok(
                &fixture,
                "PutVectors",
                json!({
                    "indexArn": arn,
                    "vectors": [{"key": "fresh-1", "data": {"float32": [0.0, 1.0]}, "metadata": {"body": "emerald forest"}}]
                }),
            )
            .await;

            let (_g, new_entry, new_snap) = open_committed_lance_snapshot(&fixture, &arn).await;
            assert_ne!(new_entry.head().resource_identity().table_id().as_str(), old_table_id);
            new_snap.verify_inverted_index_against_ground_truth().await.unwrap();
            let new_inv = new_snap.read_inverted_index().await.unwrap().unwrap();
            assert_eq!(new_inv.manifest.table_id, new_entry.head().resource_identity().table_id().as_str());
            assert_eq!(new_inv.manifest.fields["body"].config_version, 1);
            assert!(
                !new_inv
                    .corpus_bm25_stats("body")
                    .unwrap()
                    .doc_frequencies
                    .contains_key("amber")
            );
            assert_eq!(new_inv.corpus_bm25_stats("body").unwrap().doc_frequencies.get("emerald"), Some(&1));
        })
        .await
        .expect("field remove/readd and recreate isolation test timed out");
    });
}

#[test]
#[serial_test::serial]
fn pr06_sse_encrypted_inverted_index_ciphertext_at_rest_and_quota_exhaustion_rejection() {
    run_inverted_index_test("pr06-sse-encryption-and-quota", || async {
        tokio::time::timeout(Duration::from_secs(180), async {
            // ── Part A: SSE-KMS encrypted index verifies `.rfts` files are encrypted on disk & checksum-verified ──
            let enc_fixture = EncryptionFixture::new(false).await;
            let server = SdkServer::new(&enc_fixture.request).await;
            let enc_bucket = format!("pr06-kms-{}", Uuid::new_v4().simple());
            let kms_cfg = EncryptionConfiguration::builder()
                .sse_type(SseType::AwsKms)
                .kms_key_arn(&enc_fixture.key_arn)
                .build();
            let sentinel_term = "topsecretinvertedsentinelomega";

            let kms_result = AssertUnwindSafe(async {
                server
                    .client
                    .create_vector_bucket()
                    .vector_bucket_name(&enc_bucket)
                    .encryption_configuration(kms_cfg.clone())
                    .send()
                    .await
                    .unwrap();
                let created = server
                    .client
                    .create_index()
                    .vector_bucket_name(&enc_bucket)
                    .index_name("kms.fts")
                    .data_type(DataType::Float32)
                    .dimension(2)
                    .distance_metric(DistanceMetric::Euclidean)
                    .metadata_configuration(
                        MetadataConfiguration::builder()
                            .non_filterable_metadata_keys("secret_body")
                            .text_search_configurations(
                                TextSearchConfiguration::builder()
                                    .metadata_key("secret_body")
                                    .build()
                                    .unwrap(),
                            )
                            .build(),
                    )
                    .send()
                    .await
                    .unwrap();
                let kms_arn = created.index_arn().unwrap().to_owned();

                let mut doc_meta = HashMap::new();
                doc_meta.insert("secret_body".to_owned(), Document::String(sentinel_term.to_owned()));
                server
                    .client
                    .put_vectors()
                    .index_arn(&kms_arn)
                    .vectors(
                        PutInputVector::builder()
                            .key("enc-doc-1")
                            .data(VectorData::Float32(vec![1.0, 2.0]))
                            .metadata(Document::Object(doc_meta))
                            .build()
                            .unwrap(),
                    )
                    .send()
                    .await
                    .unwrap();

                // Inspect raw ECStore bytes on disk for every `_indices/<uuid>/inverted.rfts` file!
                let (guard, entry, snap) = open_committed_lance_snapshot(&enc_fixture.request, &kms_arn).await;
                snap.verify_inverted_index_against_ground_truth().await.unwrap();
                let decoded_inv = snap.read_inverted_index().await.unwrap().unwrap();
                assert_eq!(
                    decoded_inv
                        .corpus_bm25_stats("secret_body")
                        .unwrap()
                        .doc_frequencies
                        .get(sentinel_term),
                    Some(&1)
                );

                let resource = entry.head().resource_identity();
                let store = enc_fixture.request.app.object_store();
                let storage_bucket = resource.storage_bucket_id();
                let indices_prefix = format!("{}_indices/", resource.dataset_prefix());
                let listed = store
                    .clone()
                    .list_objects_v2(storage_bucket, &indices_prefix, None, None, 100, false, None, false)
                    .await
                    .unwrap();
                let rfts_objects: Vec<_> = listed
                    .objects
                    .iter()
                    .filter(|o| o.name.ends_with("/inverted.rfts"))
                    .collect();
                assert_eq!(rfts_objects.len(), 1, "one encrypted .rfts artifact must exist on disk");

                for obj in rfts_objects {
                    let raw_opts = StorageObjectOptions {
                        raw_data_movement_read: true,
                        suppress_read_repair: true,
                        expected_bucket_incarnation_id: Some(resource.incarnation()),
                        ..Default::default()
                    };
                    let reader = store
                        .get_object_reader(storage_bucket, &obj.name, None, http::HeaderMap::new(), &raw_opts)
                        .await
                        .unwrap();
                    assert!(
                        reader.object_info.is_encrypted(),
                        "persisted .rfts object must carry SSE encryption metadata"
                    );
                    let mut raw_ciphertext = Vec::new();
                    reader.stream.take(4 * 1024 * 1024).read_to_end(&mut raw_ciphertext).await.unwrap();
                    assert!(
                        !raw_ciphertext.windows(8).any(|w| w == b"RFSVINV1"),
                        "raw on-disk ciphertext must NOT expose RFSVINV1 header magic"
                    );
                    assert!(
                        !raw_ciphertext
                            .windows(sentinel_term.len())
                            .any(|w| w == sentinel_term.as_bytes()),
                        "raw on-disk ciphertext must NOT expose plaintext dictionary terms"
                    );
                }
                drop(snap);
                drop(guard);
            })
            .catch_unwind()
            .await;
            server.finish().await;
            cleanup_iam(&enc_fixture.request).await;
            enc_fixture.manager.stop().await.unwrap();
            drop(enc_fixture);
            if let Err(panic) = kms_result {
                std::panic::resume_unwind(panic);
            }

            // ── Part B: Bucket Storage Quota Exhaustion during PutVectors & TextBuild ──
            let fixture = Fixture::new().await;
            let quota_bucket = format!("pr06-quota-{}", Uuid::new_v4().simple());
            call_ok(&fixture, "CreateVectorBucket", json!({"vectorBucketName": quota_bucket})).await;

            let bucket_req =
                Request::GetVectorBucket(serde_json::from_value(json!({"vectorBucketName": quota_bucket})).unwrap());
            let admitted = fixture.service.admit(fixture.verified(bucket_req)).await.unwrap();
            let bucket_handle = admitted.bucket.as_ref().unwrap().clone();
            drop(admitted);

            let native = fixture.app.object_store();
            let storage_bucket = bucket_handle.storage_bucket_id().as_str().to_owned();
            const BASELINE_USAGE: u64 = 1_000_000;
            seed_bucket_usage_memory_for_test(&storage_bucket, BASELINE_USAGE).await;
            let metadata_sys = crate::app::storage_api::test::get_global_bucket_metadata_sys().unwrap();
            let mut quota_checker = QuotaChecker::new(metadata_sys);
            quota_checker
                .set_quota_config(&storage_bucket, BucketQuota::new(Some(64 * 1024 * 1024)))
                .await
                .unwrap();
            initialize_quota_ledger_for_test(native.clone(), &storage_bucket)
                .await
                .unwrap();

            let created = call_ok(
                &fixture,
                "CreateIndex",
                json!({
                    "vectorBucketName": quota_bucket,
                    "indexName": "quota.fts",
                    "dataType": "float32",
                    "dimension": 2,
                    "distanceMetric": "euclidean",
                    "metadataConfiguration": {
                        "textSearchConfigurations": [{"metadataKey": "title", "language": "en"}]
                    }
                }),
            )
            .await;
            let quota_arn = created["indexArn"].as_str().unwrap().to_owned();

            call_ok(
                &fixture,
                "PutVectors",
                json!({
                    "indexArn": quota_arn,
                    "vectors": [
                        {"key": "q-1", "data": {"float32": [1.0, 0.0]}, "metadata": {"title": "initial vector", "notes": "backfill target"}}
                    ]
                }),
            )
            .await;
            let (_, head_before_exhaustion) = fixture.index_entry(&quota_arn).await;

            // Enable `notes` so a `TextBuild` is pending (`BUILDING`), THEN clamp bucket quota below current usage!
            call_ok(
                &fixture,
                "UpdateMetadataConfiguration",
                json!({
                    "indexArn": quota_arn,
                    "add": {"textSearchConfigurations": [{"metadataKey": "notes", "language": "en"}]}
                }),
            )
            .await;
            let (catalog, building_entry) = fixture.index_entry(&quota_arn).await;
            assert_ne!(
                building_entry.head().version_token(),
                head_before_exhaustion.head().version_token()
            );

            // Exhaust bucket quota (limit = 512 bytes < BASELINE_USAGE) and reconcile ledger revision.
            quota_checker
                .set_quota_config(&storage_bucket, BucketQuota::new(Some(512)))
                .await
                .unwrap();
            initialize_quota_ledger_for_test(native.clone(), &storage_bucket)
                .await
                .unwrap();

            // 1) Foreground PutVectors requiring new data + `.rfts` artifact write must be rejected without advancing head!
            let (put_status, _put_err) = signed_tcp_socket_call(
                &fixture,
                "PutVectors",
                json!({
                    "indexArn": quota_arn,
                    "vectors": [{"key": "q-2", "data": {"float32": [2.0, 0.0]}, "metadata": {"title": "blocked by quota"}}]
                }),
            )
            .await;
            assert_ne!(put_status, http::StatusCode::OK, "PutVectors must fail when bucket quota is exhausted");
            let (_, after_failed_put) = fixture.index_entry(&quota_arn).await;
            assert_eq!(
                after_failed_put.head().version_token(),
                building_entry.head().version_token(),
                "quota-rejected PutVectors must not advance committed Catalog head"
            );

            // 2) Background TextBuild batch under exhausted quota must fail/retry cleanly without activating `notes`!
            let quota_build_res = maintenance::run_text_build_batch(fixture.app.clone(), catalog.clone(), &building_entry).await;
            assert!(
                !matches!(
                    quota_build_res,
                    Ok(VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Succeeded))
                ),
                "TextBuild batch must not succeed while bucket quota is exhausted: {quota_build_res:?}"
            );
            let info_still_building = call_ok(&fixture, "GetIndex", json!({"indexArn": quota_arn})).await;
            let notes_status = info_still_building["index"]["metadataConfiguration"]["textSearchConfigurations"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["metadataKey"] == "notes")
                .unwrap()["status"]
                .as_str()
                .unwrap();
            assert_eq!(notes_status, "BUILDING");

            // 3) Raise bucket quota and reconcile ledger revision -> foreground PutVectors and background TextBuild both recover cleanly to ACTIVE!
            quota_checker
                .set_quota_config(&storage_bucket, BucketQuota::new(Some(64 * 1024 * 1024)))
                .await
                .unwrap();
            initialize_quota_ledger_for_test(native.clone(), &storage_bucket)
                .await
                .unwrap();

            // Foreground PutVectors (`q-2`) now succeeds and also advances head past the failed attempt's retry timer.
            call_ok(
                &fixture,
                "PutVectors",
                json!({
                    "indexArn": quota_arn,
                    "vectors": [{"key": "q-2", "data": {"float32": [2.0, 0.0]}, "metadata": {"title": "unblocked after quota raise", "notes": "quota recovered backfill"}}]
                }),
            )
            .await;

            for _ in 0..4 {
                let info = call_ok(&fixture, "GetIndex", json!({"indexArn": quota_arn})).await;
                let done = info["index"]["metadataConfiguration"]["textSearchConfigurations"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|c| c["status"] == "ACTIVE");
                if done {
                    break;
                }
                let (_, cur_entry) = fixture.index_entry(&quota_arn).await;
                let res = maintenance::run_text_build_batch(fixture.app.clone(), catalog.clone(), &cur_entry).await;
                assert!(
                    matches!(res, Ok(VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Succeeded))),
                    "TextBuild batch after raising bucket quota must succeed: {res:?}"
                );
            }

            let info_recovered = call_ok(&fixture, "GetIndex", json!({"indexArn": quota_arn})).await;
            assert!(
                info_recovered["index"]["metadataConfiguration"]["textSearchConfigurations"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|c| c["status"] == "ACTIVE")
            );
            {
                let (_g, _e, snap) = open_committed_lance_snapshot(&fixture, &quota_arn).await;
                snap.verify_inverted_index_against_ground_truth().await.unwrap();
            }

            quota_checker
                .set_quota_config(&storage_bucket, BucketQuota::new(None))
                .await
                .unwrap();
        })
        .await
        .expect("SSE encryption and quota exhaustion test timed out");
    });
}

fn maintenance_controls(maint_cfg: &VectorMaintenanceRuntimeConfig) -> impl Fn() -> VectorMaintenanceControl {
    let budgets = crate::table_catalog::VectorMaintenanceBudgets::new(maint_cfg, None).unwrap();
    move || {
        VectorMaintenanceControl::new(
            CancellationToken::new(),
            tokio::time::Instant::now() + Duration::from_secs(30),
            budgets.clone(),
        )
    }
}

async fn compact_inverted_index(fixture: &Fixture, arn: &str) {
    let maint_cfg = VectorMaintenanceRuntimeConfig::default();
    let (_backend, exec_ctx) = maintenance::execution_context(fixture.app.clone(), &maint_cfg).await.unwrap();
    let fresh_control = maintenance_controls(&maint_cfg);

    let (catalog, entry_v3) = fixture.index_entry(arn).await;
    let resource_id = entry_v3.head().resource_identity().clone();
    let maint_resource =
        VectorMaintenanceResourceV1::try_new(&resource_id, entry_v3.head().namespace(), entry_v3.head().name()).unwrap();
    let head_v3 = VectorMaintenanceHeadV1::from_entry(&entry_v3).unwrap();
    if *head_v3.entry_version() == 3 {
        let enroll_id = vector_maintenance_enroll_commit_id(&resource_id, &head_v3).unwrap();
        let res = execute_vector_maintenance_action(
            (*catalog).clone(),
            VectorMaintenancePreparationAction::EnrollCurrent {
                expected: Box::new(entry_v3),
                commit_id: enroll_id,
            },
            VectorMaintenanceExecutionContext {
                identity: exec_ctx.identity.clone(),
                source: exec_ctx.source.clone(),
                executor: exec_ctx.executor.clone(),
            },
            fresh_control(),
        )
        .await
        .unwrap();
        assert!(matches!(res, VectorMaintenanceWorkerResult::Prepared));
    }

    let (_, enrolled_entry) = fixture.index_entry(arn).await;
    let compaction_spec = VectorMaintenanceSemanticSpec::try_new(
        maint_resource.clone(),
        VectorMaintenanceKind::Compaction,
        VectorMaintenanceOrigin::Periodic,
        VectorMaintenanceInputV1::try_new(Some(VectorMaintenanceHeadV1::from_entry(&enrolled_entry).unwrap()), None, None)
            .unwrap(),
        exec_ctx.identity.clone(),
        None,
        maint_cfg.job_policy().unwrap(),
    )
    .unwrap();
    let compaction_job = catalog
        .create_vector_maintenance_job(VectorMaintenanceJobSpec::from_semantic(compaction_spec).unwrap())
        .await
        .unwrap();
    let comp_outcome = execute_vector_maintenance_job(
        (*catalog).clone(),
        maint_resource,
        *compaction_job.job().job_id(),
        VectorMaintenanceWorker::try_new("inverted-compactor".into(), Uuid::new_v4(), exec_ctx.identity.clone()).unwrap(),
        exec_ctx,
        fresh_control(),
    )
    .await
    .unwrap();
    assert!(
        matches!(
            comp_outcome,
            VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Succeeded)
        ),
        "{comp_outcome:?}"
    );
}

#[test]
#[serial_test::serial]
fn pr06_compaction_updates_coverage_and_pagination_snapshot_protects_inverted_files_until_gc_reclaims() {
    run_inverted_index_test("pr06-compaction-snapshot-gc", || async {
        tokio::time::timeout(Duration::from_secs(240), async {
            let fixture = Fixture::new().await;
            let bucket = format!("pr06-gc-{}", Uuid::new_v4().simple());
            call_ok(&fixture, "CreateVectorBucket", json!({"vectorBucketName": bucket})).await;

            let created = call_ok(
                &fixture,
                "CreateIndex",
                json!({
                    "vectorBucketName": bucket,
                    "indexName": "gc.fts",
                    "dataType": "float32",
                    "dimension": 2,
                    "distanceMetric": "euclidean",
                    "metadataConfiguration": {
                        "textSearchConfigurations": [
                            {"metadataKey": "title", "language": "en"},
                            {"metadataKey": "tag"}
                        ]
                    }
                }),
            )
            .await;
            let arn = created["indexArn"].as_str().unwrap().to_owned();

            // Write 3 small fragments (2 rows each) so Compaction is eligible and produces a merged fragment.
            for frag in 0..3_usize {
                call_ok(
                    &fixture,
                    "PutVectors",
                    json!({
                        "indexArn": arn,
                        "vectors": [
                            {
                                "key": format!("c-{frag}-a"),
                                "data": {"float32": [frag as f32, 1.0]},
                                "metadata": {"title": format!("running chapter {frag}"), "tag": format!("t{frag}")}
                            },
                            {
                                "key": format!("c-{frag}-b"),
                                "data": {"float32": [frag as f32, 2.0]},
                                "metadata": {"title": format!("bright galaxy {frag}"), "tag": "common"}
                            }
                        ]
                    }),
                )
                .await;
            }

            let pre_compaction_rfts: BTreeSet<String> = {
                let (_g, entry, snap) = open_committed_lance_snapshot(&fixture, &arn).await;
                let report = snap.verify_inverted_index_against_ground_truth().await.unwrap();
                assert_eq!(report.field_stats["title"].covered_fragments, 3);
                assert_eq!(report.verified_artifacts, 6);
                let inv = snap.inverted_manifest().unwrap().unwrap();
                inv.artifacts
                    .iter()
                    .map(|a| a.object_key(entry.head().resource_identity()).unwrap().as_str().to_owned())
                    .collect()
            };
            assert_eq!(pre_compaction_rfts.len(), 6);

            compact_inverted_index(&fixture, &arn).await;
            let maint_cfg = VectorMaintenanceRuntimeConfig::default();
            let (_backend, exec_ctx) = maintenance::execution_context(fixture.app.clone(), &maint_cfg).await.unwrap();
            let fresh_control = maintenance_controls(&maint_cfg);
            let (catalog, enrolled_entry) = fixture.index_entry(&arn).await;
            let resource_id = enrolled_entry.head().resource_identity().clone();
            let storage_bucket = resource_id.storage_bucket_id().to_owned();
            let maint_resource = VectorMaintenanceResourceV1::try_new(
                &resource_id,
                enrolled_entry.head().namespace(),
                enrolled_entry.head().name(),
            )
            .unwrap();

            // Verify compacted dataset has 1 fragment, brand-new `.rfts` coverage, and matches ground truth!
            let (snapshot_pinned_manifest, compacted_title_rfts) = {
                let (_g, compacted_entry, snap) = open_committed_lance_snapshot(&fixture, &arn).await;
                let report = snap.verify_inverted_index_against_ground_truth().await.unwrap();
                assert_eq!(report.field_stats["title"].covered_fragments, 1);
                assert_eq!(report.verified_artifacts, 2);
                let inv = snap.inverted_manifest().unwrap().unwrap();
                let title_key = inv
                    .artifacts
                    .iter()
                    .find(|a| a.field_name == "title")
                    .unwrap()
                    .object_key(&resource_id)
                    .unwrap()
                    .as_str()
                    .to_owned();
                assert!(!pre_compaction_rfts.contains(&title_key));
                (compacted_entry.head().metadata().object_key().clone(), title_key)
            };

            // Backdate all current dataset objects by 2 hours BEFORE opening the pagination session so that ONLY
            // the active pagination `.session` pin protects `compacted_title_rfts` once we remove `title` and push >16 commits!
            let native = fixture.app.object_store();
            let two_hours_ago = time::OffsetDateTime::now_utc() - time::Duration::hours(2);
            let backdate = async |bucket_name: &str, key: &str| {
                native
                    .put_object_metadata(
                        bucket_name,
                        key,
                        &StorageObjectOptions {
                            mod_time: Some(two_hours_ago),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
            };

            let ds_objects = native
                .clone()
                .list_objects_v2(&storage_bucket, &resource_id.dataset_prefix(), None, None, 1000, false, None, false)
                .await
                .unwrap();
            for obj in &ds_objects.objects {
                backdate(&storage_bucket, &obj.name).await;
            }

            // Open a multi-page `ListVectors` session pinning `snapshot_pinned_manifest` (which references `compacted_title_rfts`)!
            let first_page =
                call_ok(&fixture, "ListVectors", json!({"indexArn": arn, "maxResults": 2, "returnMetadata": true})).await;
            let next_token = first_page["nextToken"]
                .as_str()
                .expect("6 rows with maxResults=2 must paginate")
                .to_owned();

            // Remove `title` from full-text search (retiring `compacted_title_rfts` from head!) AND push 18 commits
            // so `snapshot_pinned_manifest` falls past the 16-version active history count window!
            call_ok(
                &fixture,
                "UpdateMetadataConfiguration",
                json!({
                    "indexArn": arn,
                    "delete": {"textSearchConfigurations": [{"metadataKey": "title"}]}
                }),
            )
            .await;
            for step in 0..18_usize {
                call_ok(
                    &fixture,
                    "PutVectors",
                    json!({
                        "indexArn": arn,
                        "vectors": [{
                            "key": format!("extra-{step:02}"),
                            "data": {"float32": [10.0 + step as f32, 0.0]},
                            "metadata": {"tag": "after"}
                        }]
                    }),
                )
                .await;
            }

            // Backdate commit logs >= cursor_position by 2 hours so ONLY the fresh `.session` protects `snapshot_pinned_manifest`!
            let paths = crate::table_catalog::test_support::vector_catalog_paths();
            {
                let observed = catalog
                    .read_vector_maintenance_resource(
                        &resource_id,
                        enrolled_entry.head().namespace(),
                        enrolled_entry.head().name(),
                    )
                    .await
                    .unwrap();
                let guard = catalog.begin_vector_maintenance_resource_operation(&observed).await.unwrap();
                let history = catalog.read_vector_maintenance_history_with_guard(&guard).await.unwrap();
                let cursor_pos = history
                    .iter()
                    .position(|v| v.metadata().object_key() == &snapshot_pinned_manifest)
                    .expect("pinned manifest in history");
                assert!(cursor_pos >= 16);
                for commit in history[cursor_pos..].iter().filter_map(|v| v.commit_id()) {
                    let log_key = paths.commit_log_entry_path(&storage_bucket, resource_id.table_id().as_str(), commit.as_str());
                    backdate(RUSTFS_META_BUCKET, &log_key).await;
                }
            }

            let run_gc_kind = async |kind: VectorMaintenanceKind| {
                let mut idle_passes = 0_usize;
                for _ in 0..24 {
                    let snap = catalog
                        .read_vector_maintenance_resource(
                            &resource_id,
                            enrolled_entry.head().namespace(),
                            enrolled_entry.head().name(),
                        )
                        .await
                        .unwrap();
                    let head = snap.head().unwrap().clone();
                    execute_vector_maintenance_action(
                        (*catalog).clone(),
                        VectorMaintenancePreparationAction::PrepareGc {
                            resource: maint_resource.clone(),
                            kind,
                            expected_head: Box::new(head),
                        },
                        VectorMaintenanceExecutionContext {
                            identity: exec_ctx.identity.clone(),
                            source: exec_ctx.source.clone(),
                            executor: exec_ctx.executor.clone(),
                        },
                        fresh_control(),
                    )
                    .await
                    .unwrap();

                    let disc_budget = VectorMaintenanceDiscoveryBudget::new(
                        CancellationToken::new(),
                        tokio::time::Instant::now() + Duration::from_secs(30),
                        NonZeroUsize::new(64).unwrap(),
                    );
                    let (jobs, _) = catalog
                        .list_vector_maintenance_jobs(&resource_id, None, NonZeroU16::new(64).unwrap(), &disc_budget)
                        .await
                        .unwrap()
                        .into_parts();
                    let queued: Vec<_> = jobs
                        .into_iter()
                        .filter(|j| *j.job().kind() == kind && *j.job().state() == VectorMaintenanceJobState::Queued)
                        .collect();
                    if queued.is_empty() {
                        idle_passes += 1;
                        if idle_passes >= 6 {
                            break;
                        }
                        continue;
                    }
                    idle_passes = 0;
                    for job in queued {
                        let out = execute_vector_maintenance_job(
                            (*catalog).clone(),
                            maint_resource.clone(),
                            *job.job().job_id(),
                            VectorMaintenanceWorker::try_new("pr06-gc".into(), Uuid::new_v4(), exec_ctx.identity.clone())
                                .unwrap(),
                            VectorMaintenanceExecutionContext {
                                identity: exec_ctx.identity.clone(),
                                source: exec_ctx.source.clone(),
                                executor: exec_ctx.executor.clone(),
                            },
                            fresh_control(),
                        )
                        .await
                        .unwrap();
                        assert!(matches!(
                            out,
                            VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Succeeded)
                        ));
                    }
                }
            };

            // Phase 1 GC (while pagination `.session` is active / within retention):
            // - Pre-compaction `.rfts` files (older than pinned snapshot!) MUST be reclaimed!
            // - `compacted_title_rfts` (referenced by active pagination snapshot!) MUST BE PROTECTED!
            run_gc_kind(VectorMaintenanceKind::HistoryGc).await;
            run_gc_kind(VectorMaintenanceKind::OrphanGc).await;

            for retired_pre_comp in &pre_compaction_rfts {
                assert!(
                    matches!(
                        native
                            .get_object_info(&storage_bucket, retired_pre_comp, &StorageObjectOptions::default())
                            .await,
                        Err(StorageError::ObjectNotFound(_, _))
                    ),
                    "unreferenced pre-compaction .rfts {retired_pre_comp} must be reclaimed by HistoryGc + OrphanGc"
                );
            }
            native
                .get_object_info(&storage_bucket, &compacted_title_rfts, &StorageObjectOptions::default())
                .await
                .expect("snapshot-referenced .rfts must NOT be reclaimed while pagination session is within retention");

            // Continuation page on the pinned snapshot succeeds!
            let second_page = call_ok(
                &fixture,
                "ListVectors",
                json!({"indexArn": arn, "maxResults": 10, "returnMetadata": true, "nextToken": next_token}),
            )
            .await;
            assert_eq!(second_page["vectors"].as_array().unwrap().len(), 4);

            // Phase 2 GC (after pagination `.session` and superseding commit retention expire):
            // Backdate all superseded commit logs in `RUSTFS_META_BUCKET` and all objects under `.rustfs-table/<table_id>/`
            // (including `query-results/*.session` AND live `.rfts`) by 2 hours, then run `HistoryGc` + `OrphanGc`:
            // - `compacted_title_rfts` is now unreferenced and MUST be physically reclaimed!
            // - Live head's `tag` `.rfts` artifacts MUST remain untouched despite also being >2 hours old!
            let (_, live_entry_before_phase2) = fixture.index_entry(&arn).await;
            let live_commit_suffix = format!("{}.json", live_entry_before_phase2.head().version_token().as_str());
            let commit_prefix = paths.commit_log_entries_prefix(&storage_bucket, resource_id.table_id().as_str());
            let commit_objs = native
                .clone()
                .list_objects_v2(RUSTFS_META_BUCKET, &commit_prefix, None, None, 1000, false, None, false)
                .await
                .unwrap();
            for commit_obj in &commit_objs.objects {
                if !commit_obj.name.ends_with(&live_commit_suffix) {
                    backdate(RUSTFS_META_BUCKET, &commit_obj.name).await;
                }
            }

            let table_prefix = format!(".rustfs-table/{}/", resource_id.table_id().as_str());
            let all_table_objs = native
                .clone()
                .list_objects_v2(&storage_bucket, &table_prefix, None, None, 1000, false, None, false)
                .await
                .unwrap();
            for obj in &all_table_objs.objects {
                backdate(&storage_bucket, &obj.name).await;
            }

            run_gc_kind(VectorMaintenanceKind::HistoryGc).await;
            run_gc_kind(VectorMaintenanceKind::OrphanGc).await;

            assert!(
                matches!(
                    native
                        .get_object_info(&storage_bucket, &compacted_title_rfts, &StorageObjectOptions::default())
                        .await,
                    Err(StorageError::ObjectNotFound(_, _))
                ),
                "once pagination session retention expires, retired .rfts {compacted_title_rfts} must be reclaimed"
            );

            // Live head's `tag` inverted index artifacts remain intact and checksum-valid!
            let (_g, _e, final_snap) = open_committed_lance_snapshot(&fixture, &arn).await;
            let final_report = final_snap.verify_inverted_index_against_ground_truth().await.unwrap();
            assert_eq!(final_report.active_fields, vec!["tag"]);
            let final_inv = final_snap.inverted_manifest().unwrap().unwrap();
            assert!(!final_inv.artifacts.is_empty());
            for live_art in &final_inv.artifacts {
                let live_key: CatalogObjectKey = live_art.object_key(&resource_id).unwrap();
                native
                    .get_object_info(&storage_bucket, live_key.as_str(), &StorageObjectOptions::default())
                    .await
                    .expect("live head .rfts must survive HistoryGc and OrphanGc");
            }
        })
        .await
        .expect("compaction + pagination snapshot protection + GC test timed out");
    });
}
