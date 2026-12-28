// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::table_catalog::{
    METRIC_VECTOR_INDEX_BUILD_ELIGIBILITY_TOTAL, METRIC_VECTOR_INDEX_BUILDS_COMPLETED_TOTAL,
    METRIC_VECTOR_INDEX_THRESHOLD_REACHED_TOTAL, METRIC_VECTOR_KEY_LOOKUPS_TOTAL,
    METRIC_VECTOR_MAINTENANCE_COMPLETED_BATCHES_TOTAL, METRIC_VECTOR_MAINTENANCE_FAILURES_TOTAL,
    METRIC_VECTOR_MAINTENANCE_IO_BYTES_TOTAL, METRIC_VECTOR_MAINTENANCE_IO_OPERATIONS_TOTAL,
    METRIC_VECTOR_MAINTENANCE_MEMORY_PEAK_BYTES, METRIC_VECTOR_MAINTENANCE_MEMORY_REJECTIONS_TOTAL,
    METRIC_VECTOR_MAINTENANCE_QUEUE_EVENTS_TOTAL, METRIC_VECTOR_MAINTENANCE_RETRIES_TOTAL, METRIC_VECTOR_MAINTENANCE_TASKS_TOTAL,
    METRIC_VECTOR_QUERIES_TOTAL, METRIC_VECTOR_QUERY_BYTES_READ_TOTAL, METRIC_VECTOR_QUERY_FALLBACKS_TOTAL,
    METRIC_VECTOR_QUERY_ROWS_READ_TOTAL, METRIC_VECTOR_QUERY_TEXT_FRAGMENTS_TOTAL, METRIC_VECTOR_QUERY_TEXT_ROWS_SCANNED_TOTAL,
    METRIC_VECTOR_QUERY_TEXT_TOTAL, VectorIndexBuildEligibility, VectorIndexKind, VectorMaintenanceExecutionContext,
    VectorMaintenanceFailureCode, VectorMaintenanceInputV1, VectorMaintenanceJobState, VectorMaintenanceKind,
    VectorMaintenanceOrigin, VectorMaintenancePreparationAction, VectorMaintenanceResourceV1, VectorMaintenanceRuntimeConfig,
    VectorMaintenanceScheduler, VectorMaintenanceSemanticSpec, VectorMaintenanceSourceKind, VectorMaintenanceSourceV1,
    VectorMaintenanceTaskOutcome, VectorMaintenanceTaskType, VectorMaintenanceWorker, VectorMaintenanceWorkerResult,
    VectorQueryFallbackReason, VectorQueryIndexState, VectorQueryMode, VectorQueryOutcome, execute_vector_maintenance_action,
    execute_vector_maintenance_job,
};
use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU32, NonZeroU64};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

type SeriesKey = (String, Vec<(String, String)>);

#[derive(Default)]
struct AccumulatedMetricsState {
    counters: BTreeMap<SeriesKey, u64>,
    gauge_peaks: BTreeMap<SeriesKey, f64>,
    histograms: BTreeMap<SeriesKey, Vec<f64>>,
}

/// `metrics_util::debugging::Snapshotter::snapshot()` atomically swaps every counter/gauge to 0
/// and drains every histogram on each call. `MetricsAccumulator` folds each drained delta into
/// cumulative state so assertions across multi-phase workflows never lose observations.
struct MetricsAccumulator {
    snapshotter: Snapshotter,
    state: Mutex<AccumulatedMetricsState>,
}

impl MetricsAccumulator {
    fn new(snapshotter: Snapshotter) -> Self {
        Self {
            snapshotter,
            state: Mutex::new(AccumulatedMetricsState::default()),
        }
    }

    fn flush(&self) {
        let drained = self.snapshotter.snapshot().into_vec();
        let mut state = self.state.lock();
        for (composite_key, _, _, value) in drained {
            let mut labels: Vec<(String, String)> = composite_key
                .key()
                .labels()
                .map(|l| (l.key().to_owned(), l.value().to_owned()))
                .collect();
            labels.sort_unstable();
            let series = (composite_key.key().name().to_owned(), labels);
            match value {
                DebugValue::Counter(delta) => {
                    let entry = state.counters.entry(series).or_insert(0);
                    *entry = entry.saturating_add(delta);
                }
                DebugValue::Gauge(val) => {
                    let v = val.into_inner();
                    state
                        .gauge_peaks
                        .entry(series)
                        .and_modify(|peak| *peak = peak.max(v))
                        .or_insert(v);
                }
                DebugValue::Histogram(samples) => {
                    state
                        .histograms
                        .entry(series)
                        .or_default()
                        .extend(samples.into_iter().map(|v| v.into_inner()));
                }
            }
        }
    }

    fn key_for(metric_name: &str, expected_labels: &[(&str, &str)]) -> SeriesKey {
        let mut labels: Vec<(String, String)> = expected_labels
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        labels.sort_unstable();
        (metric_name.to_owned(), labels)
    }

    fn counter(&self, metric_name: &str, expected_labels: &[(&str, &str)]) -> u64 {
        self.flush();
        let key = Self::key_for(metric_name, expected_labels);
        self.state.lock().counters.get(&key).copied().unwrap_or(0)
    }

    fn gauge_peak(&self, metric_name: &str, expected_labels: &[(&str, &str)]) -> Option<f64> {
        self.flush();
        let key = Self::key_for(metric_name, expected_labels);
        self.state.lock().gauge_peaks.get(&key).copied()
    }

    fn histogram(&self, metric_name: &str, expected_labels: &[(&str, &str)]) -> Vec<f64> {
        self.flush();
        let key = Self::key_for(metric_name, expected_labels);
        self.state.lock().histograms.get(&key).cloned().unwrap_or_default()
    }
}

fn counter_value(acc: &MetricsAccumulator, metric_name: &str, expected_labels: &[(&str, &str)]) -> u64 {
    acc.counter(metric_name, expected_labels)
}

fn gauge_peak_value(acc: &MetricsAccumulator, metric_name: &str, expected_labels: &[(&str, &str)]) -> Option<f64> {
    acc.gauge_peak(metric_name, expected_labels)
}

fn histogram_samples(acc: &MetricsAccumulator, metric_name: &str, expected_labels: &[(&str, &str)]) -> Vec<f64> {
    acc.histogram(metric_name, expected_labels)
}

fn unit_vector_4d(i: usize) -> [f32; 4] {
    let angle = (i as f32) * 0.017_453_292;
    let secondary = ((i % 17) as f32) * 0.05;
    [angle.cos(), angle.sin(), secondary.cos() * 0.25, secondary.sin() * 0.25]
}

async fn maintenance_execution_env(
    fixture: &Fixture,
    config: &VectorMaintenanceRuntimeConfig,
) -> (
    Backend,
    VectorMaintenanceExecutionContext<Backend>,
    Arc<crate::table_catalog::VectorMaintenanceBudgets>,
) {
    let (backend, context) = maintenance::execution_context(fixture.app.clone(), config)
        .await
        .expect("build maintenance execution context");
    let budgets = crate::table_catalog::VectorMaintenanceBudgets::new(config, None).expect("valid maintenance budgets");
    (backend, context, budgets)
}

#[test]
#[serial_test::serial]
fn vector_query_modes_index_states_and_maintenance_lifecycle_emit_exact_telemetry() {
    let run = || async {
        let recorder = DebuggingRecorder::new();
        let snapshotter = MetricsAccumulator::new(recorder.snapshotter());
        let _guard = metrics::set_default_local_recorder(&recorder);

        let fixture = Fixture::new().await;
        let diagnostics = fixture.service.diagnostics().clone();
        let instance_id = fixture.app.object_store().id;
        assert_eq!(diagnostics.instance_id(), Some(instance_id));

        let bucket = format!("obs-lifecycle-{}", Uuid::new_v4().simple());
        fixture
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": bucket})).unwrap(),
            ))
            .await
            .unwrap();
        let Response::CreateIndex(created) = fixture
            .execute(Request::CreateIndex(
                serde_json::from_value(json!({
                    "vectorBucketName": bucket,
                    "indexName": "semantic.docs",
                    "dataType": "float32",
                    "dimension": 4,
                    "distanceMetric": "cosine",
                    "indexMode": "ENHANCED"
                }))
                .unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected CreateIndexOutput");
        };
        let index_arn = created.index_arn;

        // ── Phase 1: Below threshold (< 1,024 rows) -> ExactScan + NotEligible ──
        let initial_vectors: Vec<Value> = (0..16)
            .map(|i| {
                let v = unit_vector_4d(i);
                json!({
                    "key": format!("doc-{i:04}"),
                    "data": { "float32": v },
                    "metadata": {
                        "title": if i % 2 == 0 { "aurora borealis guide" } else { "glacier expedition notes" },
                        "body": format!("chapter {} polar observation report", i % 5),
                        "category": if i % 3 == 0 { "astro" } else { "geo" }
                    }
                })
            })
            .collect();
        fixture
            .execute(Request::PutVectors(
                serde_json::from_value(json!({ "indexArn": index_arn, "vectors": initial_vectors })).unwrap(),
            ))
            .await
            .unwrap();
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_INDEX_THRESHOLD_REACHED_TOTAL, &[("index_kind", "ivf_flat")],),
            0,
            "16 rows must not trigger the 1,024-row ANN build threshold"
        );

        let exact_resp = fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 4,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] },
                    "returnDistance": true,
                    "returnMetadata": true
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        // Verify AWS S3 Vectors wire response remains 100% unchanged (no extra fields).
        let wire_json: Value = serde_json::from_slice(&exact_resp.body_bytes().unwrap()).unwrap();
        let wire_obj = wire_json.as_object().expect("JSON object response");
        assert!(
            wire_obj
                .keys()
                .all(|k| matches!(k.as_str(), "vectors" | "distanceMetric" | "nextToken")),
            "AWS QueryVectors wire response must not contain custom telemetry keys: {wire_obj:?}"
        );
        for item in wire_json["vectors"].as_array().unwrap() {
            let item_obj = item.as_object().unwrap();
            assert!(
                item_obj
                    .keys()
                    .all(|k| matches!(k.as_str(), "key" | "distance" | "metadata" | "scores")),
                "AWS QueryOutputVector must not contain custom telemetry keys: {item_obj:?}"
            );
        }

        let snap = diagnostics.snapshot();
        let q1 = snap.queries.last().expect("recorded exact scan query diagnostic");
        assert_eq!(q1.resource.instance_id, Some(instance_id));
        assert_eq!(q1.mode, VectorQueryMode::ExactScan);
        assert_eq!(q1.outcome, VectorQueryOutcome::Success);
        assert_eq!(q1.index_state, VectorQueryIndexState::NotEligible);
        assert_eq!(q1.ann_index_kind, None);
        assert!(!q1.index_built);
        assert!(!q1.index_used);
        assert_eq!(q1.fallback_reason, VectorQueryFallbackReason::None);
        assert_eq!(q1.top_k, 4);
        assert_eq!(q1.returned_count, 4);
        assert_eq!(q1.rows_read, 20, "16 scanned rows + 4 hydrated metadata rows");
        assert!(q1.bytes_read > 0);
        assert!(q1.io_read_ops > 0);
        assert!(q1.duration_ns > 0);
        assert!(q1.catalog_generation.is_some());
        assert!(q1.manifest_version.is_some());
        assert!(q1.snapshot_digest_sha256.is_some());

        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_QUERIES_TOTAL,
                &[
                    ("mode", "exact_scan"),
                    ("outcome", "success"),
                    ("index_used", "false"),
                    ("index_state", "not_eligible"),
                    ("fallback_reason", "none"),
                ],
            ),
            1
        );
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_QUERY_ROWS_READ_TOTAL,
                &[("mode", "exact_scan"), ("index_used", "false")],
            ),
            20
        );
        assert!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_QUERY_BYTES_READ_TOTAL,
                &[("mode", "exact_scan"), ("index_used", "false")],
            ) > 0
        );

        // ── Phase 2: State 1 (`达到构建条件` / BuildEligible) before ANN build completes ──
        for batch_start in (16..1040).step_by(256) {
            let batch_end = (batch_start + 256).min(1040);
            let batch: Vec<Value> = (batch_start..batch_end)
                .map(|i| {
                    let v = unit_vector_4d(i);
                    json!({
                        "key": format!("doc-{i:04}"),
                        "data": { "float32": v },
                        "metadata": {
                            "title": if i % 4 == 0 { "aurora borealis guide" } else { "glacier expedition notes" },
                            "body": format!("chapter {} polar observation aurora report", i % 7),
                            "category": if i % 3 == 0 { "astro" } else { "geo" }
                        }
                    })
                })
                .collect();
            fixture
                .execute(Request::PutVectors(
                    serde_json::from_value(json!({ "indexArn": index_arn, "vectors": batch })).unwrap(),
                ))
                .await
                .unwrap();
        }
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_INDEX_THRESHOLD_REACHED_TOTAL, &[("index_kind", "ivf_flat")],),
            1,
            "crossing 1,024 rows must record ANN build threshold reached exactly once"
        );

        fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 5,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] },
                    "returnDistance": true
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        let snap = diagnostics.snapshot();
        let q_eligible = snap.queries.last().unwrap();
        assert_eq!(q_eligible.mode, VectorQueryMode::ExactScan);
        assert_eq!(
            q_eligible.index_state,
            VectorQueryIndexState::BuildEligible,
            "query after threshold reached but before ANN build must report BuildEligible"
        );
        assert_eq!(q_eligible.ann_index_kind, Some(VectorIndexKind::IvfFlat));
        assert!(!q_eligible.index_built);
        assert!(!q_eligible.index_used);
        assert_eq!(q_eligible.rows_read, 1040);
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_QUERIES_TOTAL,
                &[
                    ("mode", "exact_scan"),
                    ("outcome", "success"),
                    ("index_used", "false"),
                    ("index_state", "build_eligible"),
                    ("fallback_reason", "none"),
                ],
            ),
            1
        );

        // ── Phase 3: Build Interruption -> Recovery -> Retry -> Completion (`索引构建完成`) ──
        let maint_config = VectorMaintenanceRuntimeConfig {
            enabled: true,
            execution_account: fixture.credentials.access_key.clone(),
            resources_per_pass: NonZeroUsize::new(64).unwrap(),
            discovery_calls_per_pass: NonZeroUsize::new(512).unwrap(),
            queue_capacity: NonZeroUsize::new(256).unwrap(),
            retry_initial_backoff: Duration::from_secs(1),
            retry_max_backoff: Duration::from_secs(1),
            diagnostics: Some(diagnostics.clone()),
            ..VectorMaintenanceRuntimeConfig::default()
        };
        maint_config.validate().unwrap();
        let (backend, exec_ctx, budgets) = maintenance_execution_env(&fixture, &maint_config).await;

        // Enrol the v3 catalog entry into v4 maintenance tracking via scheduler pass 1 (Preparation),
        // or directly create and run the AnnBuild job so we can deterministically interrupt Attempt 1!
        let (catalog, entry_before_enroll) = fixture.index_entry(&index_arn).await;
        let resource_identity = entry_before_enroll.head().resource_identity().clone();
        let before_enroll_head = crate::table_catalog::VectorMaintenanceHeadV1::from_entry(&entry_before_enroll).unwrap();
        if *before_enroll_head.entry_version() == 3 {
            let enroll_id =
                crate::table_catalog::vector_maintenance_enroll_commit_id(&resource_identity, &before_enroll_head).unwrap();
            let prep_control = crate::table_catalog::VectorMaintenanceControl::new(
                CancellationToken::new(),
                tokio::time::Instant::now() + Duration::from_secs(30),
                budgets.clone(),
            )
            .with_diagnostics(diagnostics.clone());
            let prep_res = execute_vector_maintenance_action(
                (*catalog).clone(),
                VectorMaintenancePreparationAction::EnrollCurrent {
                    expected: Box::new(entry_before_enroll),
                    commit_id: enroll_id,
                },
                VectorMaintenanceExecutionContext {
                    identity: exec_ctx.identity.clone(),
                    source: exec_ctx.source.clone(),
                    executor: exec_ctx.executor.clone(),
                },
                prep_control,
            )
            .await
            .unwrap();
            assert!(matches!(prep_res, VectorMaintenanceWorkerResult::Prepared));
        }

        let (catalog, enrolled_entry) = fixture.index_entry(&index_arn).await;
        let head_v1 = crate::table_catalog::VectorMaintenanceHeadV1::from_entry(&enrolled_entry).unwrap();
        let maint_resource = VectorMaintenanceResourceV1::try_new(
            enrolled_entry.head().resource_identity(),
            enrolled_entry.head().namespace(),
            enrolled_entry.head().name(),
        )
        .unwrap();
        let fast_retry_policy = maint_config.job_policy().unwrap();
        let ann_spec = VectorMaintenanceSemanticSpec::try_new(
            maint_resource.clone(),
            VectorMaintenanceKind::AnnBuild,
            VectorMaintenanceOrigin::Periodic,
            VectorMaintenanceInputV1::try_new(Some(head_v1), None, None).unwrap(),
            exec_ctx.identity.clone(),
            None,
            fast_retry_policy.clone(),
        )
        .unwrap();
        let created_ann_job = catalog
            .create_vector_maintenance_job(crate::table_catalog::VectorMaintenanceJobSpec::from_semantic(ann_spec).unwrap())
            .await
            .expect("create AnnBuild job");
        let ann_job_id = *created_ann_job.job().job_id();

        // Arm AnnInputOpened fault gate to deterministically interrupt Attempt 1 mid-build!
        let fault_gate = crate::vector::fault_test::arm(
            instance_id,
            resource_identity.clone(),
            crate::vector::fault_test::FaultPoint::AnnInputOpened,
            NonZeroU32::MIN,
            Duration::from_secs(30),
        )
        .expect("arm AnnInputOpened gate");
        let stop_attempt_1 = CancellationToken::new();
        let control_attempt_1 = crate::table_catalog::VectorMaintenanceControl::new(
            stop_attempt_1.clone(),
            tokio::time::Instant::now() + Duration::from_secs(30),
            budgets.clone(),
        )
        .with_diagnostics(diagnostics.clone());
        let worker_1 =
            VectorMaintenanceWorker::try_new("obs-worker-1".into(), Uuid::new_v4(), exec_ctx.identity.clone()).unwrap();
        let attempt_1_fut = execute_vector_maintenance_job(
            (*catalog).clone(),
            maint_resource.clone(),
            ann_job_id,
            worker_1,
            VectorMaintenanceExecutionContext {
                identity: exec_ctx.identity.clone(),
                source: exec_ctx.source.clone(),
                executor: exec_ctx.executor.clone(),
            },
            control_attempt_1,
        );
        let interrupter = async {
            while fault_gate.snapshot().arrivals == 0 {
                tokio::task::yield_now().await;
            }
            stop_attempt_1.cancel();
            fault_gate.release();
        };
        let (attempt_1_res, ()) = tokio::join!(attempt_1_fut, interrupter);
        drop(fault_gate);
        let attempt_1_err = attempt_1_res.expect_err("cancelled ANN build attempt 1 must return admission stop error");
        assert_eq!(attempt_1_err.category(), VectorMaintenanceFailureCode::Interrupted, "{attempt_1_err:?}");

        let snap_after_interrupt = diagnostics.snapshot();
        let interrupted_rec = snap_after_interrupt
            .maintenance
            .iter()
            .rev()
            .find(|r| r.job_id == Some(ann_job_id))
            .expect("diagnostic record for interrupted ANN build");
        assert_eq!(interrupted_rec.task_kind, VectorMaintenanceTaskType::AnnBuild);
        assert_eq!(interrupted_rec.outcome, VectorMaintenanceTaskOutcome::Interrupted);
        assert_eq!(interrupted_rec.failure_code, Some(VectorMaintenanceFailureCode::Interrupted));
        assert_eq!(interrupted_rec.attempt, Some(1));
        assert!(!interrupted_rec.is_retry);
        assert_eq!(
            interrupted_rec.index_build_eligibility,
            Some((VectorIndexKind::IvfFlat, VectorIndexBuildEligibility::Eligible))
        );
        assert!(
            interrupted_rec.completed_index_kinds.is_empty(),
            "interrupted build must not mark index build completed"
        );
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_MAINTENANCE_TASKS_TOTAL,
                &[("task_kind", "ann_build"), ("outcome", "interrupted")],
            ),
            1
        );
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_MAINTENANCE_FAILURES_TOTAL,
                &[("task_kind", "ann_build"), ("failure_code", "interrupted")],
            ),
            1
        );
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_INDEX_BUILDS_COMPLETED_TOTAL, &[("index_kind", "ivf_flat")],),
            0
        );

        // Resolve the interrupted RecoveryRequired AnnBuild job into RetryScheduled using verified
        // stage-absence evidence (since interruption fired at AnnInputOpened before stage commit).
        let unresolved_ann = catalog
            .read_vector_maintenance_job(&resource_identity, ann_job_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*unresolved_ann.job().state(), VectorMaintenanceJobState::RecoveryRequired);
        let original_source = catalog
            .copy_vector_maintenance_source(&resource_identity, unresolved_ann.observed_object())
            .await
            .unwrap();
        let recovery_spec = crate::table_catalog::VectorMaintenanceJobSpec::from_semantic(
            VectorMaintenanceSemanticSpec::try_new(
                maint_resource.clone(),
                VectorMaintenanceKind::CommitRecovery,
                VectorMaintenanceOrigin::Recovery,
                VectorMaintenanceInputV1::try_new(
                    None,
                    Some(
                        VectorMaintenanceSourceV1::try_new(
                            VectorMaintenanceSourceKind::MaintenanceJob,
                            (&original_source).into(),
                        )
                        .unwrap(),
                    ),
                    None,
                )
                .unwrap(),
                exec_ctx.identity.clone(),
                None,
                fast_retry_policy.clone(),
            )
            .unwrap(),
        )
        .unwrap();
        let recovery_job_id = recovery_spec.job_id();
        let queued_recovery = catalog.create_vector_maintenance_job(recovery_spec).await.unwrap();
        let observed_resource = catalog
            .read_vector_maintenance_resource(&resource_identity, enrolled_entry.head().namespace(), enrolled_entry.head().name())
            .await
            .unwrap();
        let crate::table_catalog::VectorMaintenanceClaimOutcome::Acquired(recovery_work) = catalog
            .claim_vector_maintenance_job(
                &resource_identity,
                recovery_job_id,
                crate::table_catalog::VectorMaintenanceClaimCondition::from_snapshot(&queued_recovery, observed_resource),
                VectorMaintenanceWorker::try_new("obs-recovery-worker".into(), Uuid::new_v4(), exec_ctx.identity.clone())
                    .unwrap(),
                Uuid::new_v4(),
            )
            .await
            .unwrap()
        else {
            panic!("expected claim on CommitRecovery job");
        };
        let recovery_guard = catalog
            .begin_vector_maintenance_dispatch(recovery_work.lease())
            .await
            .unwrap();
        let ann_lease =
            crate::table_catalog::VectorMaintenanceLeaseToken::from_job_for_test(unresolved_ann.job()).expect("attempt 1 lease");
        let owned_completion = crate::table_catalog::VectorMaintenanceOwnedCompletion::try_from_completed_operations(
            &ann_lease,
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        let ann_stage_id = crate::table_catalog::vector_maintenance_stage_commit_id(ann_job_id, 1, "ann-build").unwrap();
        let not_prepared_stage = crate::table_catalog::VectorMaintenanceStageResultV1::try_new(
            "ann-build".into(),
            ann_stage_id.clone(),
            unresolved_ann.job().input().base_head().clone(),
            None,
            crate::table_catalog::VectorMaintenanceStageOutcome::NotPrepared,
            None,
        )
        .unwrap();
        let recovery_evidence = crate::table_catalog::PreparedVectorMaintenanceRecovery::try_from_verified_parts(
            original_source,
            recovery_work.lease().clone(),
            vec![not_prepared_stage],
            owned_completion,
        )
        .unwrap()
        .with_absent_candidates(vec![
            crate::table_catalog::VectorMaintenanceAbsentStageCandidate::try_new(
                "ann-build".into(),
                crate::table_catalog::CatalogObjectKey::try_new(format!(
                    "{}_versions/{}/999999.manifest",
                    resource_identity.dataset_prefix(),
                    ann_stage_id.as_str()
                ))
                .unwrap(),
            )
            .unwrap(),
        ])
        .unwrap();
        let recovered_ann = catalog
            .recover_vector_maintenance_job(&recovery_guard, &unresolved_ann, recovery_evidence)
            .await
            .unwrap();
        assert_eq!(*recovered_ann.job().state(), VectorMaintenanceJobState::RetryScheduled);
        let completed_original_ref = catalog
            .read_vector_maintenance_completed_original_with_guard(&recovery_guard)
            .await
            .unwrap()
            .expect("completed original replay reference");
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
                        .unwrap(),
                    ),
                },
            )
            .await
            .unwrap();
        drop(recovery_guard);

        let retry_scheduled_ann = catalog
            .read_vector_maintenance_job(&resource_identity, ann_job_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*retry_scheduled_ann.job().state(), VectorMaintenanceJobState::RetryScheduled);

        // Wait 1.15s for retry backoff and enqueue/execute Attempt 2 directly through `scheduler`
        // (isolated from other tests' buckets in `shared_gating_ambient`).
        let mut scheduler = VectorMaintenanceScheduler::new(
            maint_config.clone(),
            backend,
            exec_ctx.source.clone(),
            exec_ctx.executor.clone(),
            exec_ctx.identity.clone(),
            None,
        )
        .unwrap();
        let shutdown = CancellationToken::new();
        tokio::time::sleep(Duration::from_millis(1150)).await;
        let retry_budget = crate::table_catalog::VectorMaintenanceDiscoveryBudget::new(
            shutdown.clone(),
            tokio::time::Instant::now() + Duration::from_secs(30),
            NonZeroUsize::new(64).unwrap(),
        );
        let retry_target = scheduler
            .prepare_target(
                crate::table_catalog::VectorMaintenanceTarget::ExistingJob {
                    resource: maint_resource.clone(),
                    job_id: ann_job_id,
                },
                &retry_budget,
            )
            .await
            .unwrap()
            .expect("retry-scheduled AnnBuild job must prepare for scheduler queue");
        assert!(scheduler.push_test_target(retry_target).unwrap());
        assert_eq!(scheduler.start_ready(&shutdown).await.unwrap(), 1);
        let _ = scheduler.drain().await;
        let finished_ann = catalog
            .read_vector_maintenance_job(&resource_identity, ann_job_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*finished_ann.job().state(), VectorMaintenanceJobState::Succeeded);

        let snap_after_retry = diagnostics.snapshot();
        let completed_ann_rec = snap_after_retry
            .maintenance
            .iter()
            .rev()
            .find(|r| r.job_id == Some(ann_job_id) && r.outcome == VectorMaintenanceTaskOutcome::Completed)
            .expect("diagnostic record for retried & completed ANN build");
        assert_eq!(completed_ann_rec.task_kind, VectorMaintenanceTaskType::AnnBuild);
        assert_eq!(completed_ann_rec.attempt, Some(2));
        assert!(completed_ann_rec.is_retry, "attempt 2 must be recorded as a retry");
        assert_eq!(completed_ann_rec.completed_index_kinds, vec![VectorIndexKind::IvfFlat]);
        assert_eq!(completed_ann_rec.completed_batches, 1);
        assert!(completed_ann_rec.peak_memory_bytes > 0);
        assert!(completed_ann_rec.io_read_ops > 0);
        assert!(completed_ann_rec.io_read_bytes > 0);
        assert!(completed_ann_rec.io_write_ops > 0);
        assert!(completed_ann_rec.io_write_bytes > 0);
        assert!(completed_ann_rec.manifest_version.is_some());
        assert!(completed_ann_rec.published_generation.is_some());

        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_MAINTENANCE_RETRIES_TOTAL, &[("task_kind", "ann_build")],),
            1
        );
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_MAINTENANCE_TASKS_TOTAL,
                &[("task_kind", "ann_build"), ("outcome", "completed")],
            ),
            1
        );
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_MAINTENANCE_COMPLETED_BATCHES_TOTAL,
                &[("task_kind", "ann_build")],
            ),
            1
        );
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_INDEX_BUILDS_COMPLETED_TOTAL, &[("index_kind", "ivf_flat")],),
            1
        );
        assert!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_MAINTENANCE_QUEUE_EVENTS_TOTAL,
                &[("lane", "compute"), ("outcome", "enqueued")]
            ) >= 1
        );
        assert!(counter_value(&snapshotter, METRIC_VECTOR_MAINTENANCE_IO_OPERATIONS_TOTAL, &[("direction", "read")]) > 0);
        assert!(counter_value(&snapshotter, METRIC_VECTOR_MAINTENANCE_IO_BYTES_TOTAL, &[("direction", "write")]) > 0);
        assert!(gauge_peak_value(&snapshotter, METRIC_VECTOR_MAINTENANCE_MEMORY_PEAK_BYTES, &[]).unwrap_or(0.0) > 0.0);

        // Also verify memory rejection metric explicitly on an exhausted budget!
        let tiny_cfg = VectorMaintenanceRuntimeConfig {
            memory_bytes: NonZeroU64::new(64 * 1024 * 1024).unwrap(),
            ..VectorMaintenanceRuntimeConfig::default()
        };
        let tiny_budgets = crate::table_catalog::VectorMaintenanceBudgets::new(&tiny_cfg, None).unwrap();
        assert!(tiny_budgets.try_reserve_memory(128 * 1024 * 1024).is_err());
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_MAINTENANCE_MEMORY_REJECTIONS_TOTAL, &[("reason", "exceeded")]),
            1
        );

        // ── Phase 4: State 3 (`查询实际使用索引` / QueryUsedIndex) vs ANN Fallback (`BuildCompletedUnused`) ──
        fixture
            .execute(Request::GetVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "keys": ["doc-0000"],
                    "returnData": true
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_KEY_LOOKUPS_TOTAL,
                &[("outcome", "success"), ("index_used", "false")],
            ),
            1
        );

        fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 5,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] },
                    "returnDistance": true
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        let snap = diagnostics.snapshot();
        let q_ann_hit = snap.queries.last().unwrap();
        assert_eq!(q_ann_hit.mode, VectorQueryMode::Ann);
        assert_eq!(q_ann_hit.outcome, VectorQueryOutcome::Success);
        assert_eq!(q_ann_hit.index_state, VectorQueryIndexState::QueryUsedIndex);
        assert_eq!(q_ann_hit.ann_index_kind, Some(VectorIndexKind::IvfFlat));
        assert!(q_ann_hit.index_built);
        assert!(q_ann_hit.index_used);
        assert_eq!(q_ann_hit.fallback_reason, VectorQueryFallbackReason::None);
        assert!(
            q_ann_hit.rows_read > 0 && q_ann_hit.rows_read < 1040,
            "ANN IVF hit must prune rows compared to 1,040-row full scan (actual rows_read = {})",
            q_ann_hit.rows_read
        );
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_QUERIES_TOTAL,
                &[
                    ("mode", "ann"),
                    ("outcome", "success"),
                    ("index_used", "true"),
                    ("index_state", "query_used_index"),
                    ("fallback_reason", "none"),
                ],
            ),
            1
        );

        // Trigger QueryNumericIneligible fallback on the built ANN index (subnormal cosine norm^2 < 1e-30).
        fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 5,
                    "queryVector": { "float32": [1e-20, 0.0, 0.0, 0.0] },
                    "returnDistance": true
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        let snap = diagnostics.snapshot();
        let q_ann_fallback = snap.queries.last().unwrap();
        assert_eq!(q_ann_fallback.mode, VectorQueryMode::ExactScan);
        assert_eq!(q_ann_fallback.index_state, VectorQueryIndexState::BuildCompletedUnused);
        assert_eq!(q_ann_fallback.ann_index_kind, Some(VectorIndexKind::IvfFlat));
        assert!(q_ann_fallback.index_built);
        assert!(!q_ann_fallback.index_used);
        assert_eq!(q_ann_fallback.fallback_reason, VectorQueryFallbackReason::QueryNumericIneligible);
        assert_eq!(q_ann_fallback.rows_read, 1040);
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_QUERY_FALLBACKS_TOTAL,
                &[("mode", "exact_scan"), ("fallback_reason", "query_numeric_ineligible")],
            ),
            1
        );

        // ── Phase 5: Full-Text Backfill, Full-Text Query, Pagination, Hybrid (ANN + Fallback), and Dataset Fallback ──
        fixture
            .execute(Request::UpdateMetadataConfiguration(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "add": {
                        "textSearchConfigurations": [
                            { "metadataKey": "title", "language": "en" },
                            { "metadataKey": "body", "language": "en" }
                        ]
                    }
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_INDEX_THRESHOLD_REACHED_TOTAL, &[("index_kind", "full_text")],),
            1
        );

        // Querying full-text while building must record ValidationError + BuildEligible!
        let building_err = fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 5,
                    "queryTexts": [{ "metadataKey": "title", "text": "aurora" }]
                }))
                .unwrap(),
            ))
            .await
            .unwrap_err();
        assert_eq!(building_err.code(), ErrorCode::Validation);
        let q_ft_building = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_ft_building.mode, VectorQueryMode::FullText);
        assert_eq!(q_ft_building.outcome, VectorQueryOutcome::ValidationError);
        assert_eq!(q_ft_building.index_state, VectorQueryIndexState::BuildEligible);
        assert_eq!(q_ft_building.ann_index_kind, Some(VectorIndexKind::FullText));

        // Drive bounded text build batches until active.
        loop {
            let Response::GetIndex(info) = fixture
                .execute(Request::GetIndex(serde_json::from_value(json!({ "indexArn": index_arn })).unwrap()))
                .await
                .unwrap()
            else {
                panic!("expected GetIndexOutput");
            };
            let building = info
                .index
                .metadata_configuration
                .as_ref()
                .unwrap()
                .text_search_configurations
                .iter()
                .any(|c| c.status.as_deref() == Some("BUILDING"));
            if !building {
                break;
            }
            fixture.text_build_batch(&index_arn).await;
        }
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_INDEX_BUILDS_COMPLETED_TOTAL, &[("index_kind", "full_text")],),
            1
        );
        assert!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_INDEX_BUILD_ELIGIBILITY_TOTAL,
                &[("index_kind", "full_text"), ("status", "eligible")],
            ) >= 1
        );

        // Refresh ANN index after text backfill rewrote fragments so Hybrid tests ANN hit cleanly!
        let (_, post_text_entry) = fixture.index_entry(&index_arn).await;
        let post_text_head = crate::table_catalog::VectorMaintenanceHeadV1::from_entry(&post_text_entry).unwrap();
        let refresh_ann_spec = VectorMaintenanceSemanticSpec::try_new(
            maint_resource.clone(),
            VectorMaintenanceKind::AnnBuild,
            VectorMaintenanceOrigin::Periodic,
            VectorMaintenanceInputV1::try_new(Some(post_text_head), None, None).unwrap(),
            exec_ctx.identity.clone(),
            None,
            fast_retry_policy.clone(),
        )
        .unwrap();
        let refresh_budget = crate::table_catalog::VectorMaintenanceDiscoveryBudget::new(
            shutdown.clone(),
            tokio::time::Instant::now() + Duration::from_secs(30),
            NonZeroUsize::new(64).unwrap(),
        );
        let refresh_target = scheduler
            .prepare_target(
                crate::table_catalog::VectorMaintenanceTarget::NewJob(Box::new(refresh_ann_spec)),
                &refresh_budget,
            )
            .await
            .unwrap()
            .expect("refresh AnnBuild target must prepare after text backfill");
        assert!(scheduler.push_test_target(refresh_target).unwrap());
        assert_eq!(scheduler.start_ready(&shutdown).await.unwrap(), 1);
        let _ = scheduler.drain().await;

        // Full-text query with > 100 matches to also exercise Pagination continuation!
        let Response::QueryVectors(ft_page1) = fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 120,
                    "queryTexts": [{ "metadataKey": "title", "text": "aurora" }],
                    "returnScores": true
                }))
                .unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected QueryVectorsOutput");
        };
        assert_eq!(ft_page1.vectors.len(), 100);
        let next_token = ft_page1.next_token.expect("pagination token for 120 > 100 matches");
        let q_ft = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_ft.mode, VectorQueryMode::FullText);
        assert_eq!(q_ft.outcome, VectorQueryOutcome::Success);
        assert_eq!(q_ft.index_state, VectorQueryIndexState::NotEligible);
        assert_eq!(q_ft.ann_index_kind, Some(VectorIndexKind::FullText));
        assert!(!q_ft.index_built && !q_ft.index_used);
        assert_eq!(q_ft.returned_count, 100);
        assert_eq!(q_ft.text.path(), "scan");
        assert_eq!(q_ft.text.text_rows_scanned, 2 * 1040);
        assert_eq!(q_ft.rows_read, q_ft.text.text_rows_scanned);
        let scan_labels = &[("mode", "full_text"), ("text_path", "scan")];
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_QUERY_TEXT_ROWS_SCANNED_TOTAL, scan_labels),
            q_ft.text.text_rows_scanned
        );
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_QUERY_TEXT_FRAGMENTS_TOTAL,
                &[("mode", "full_text"), ("text_path", "scan"), ("source", "scanned")],
            ),
            q_ft.text.scanned_fragments
        );
        assert!(q_ft.bytes_read > 0);

        // Pagination continuation query.
        let Response::QueryVectors(ft_page2) = fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 120,
                    "queryTexts": [{ "metadataKey": "title", "text": "aurora" }],
                    "returnScores": true,
                    "nextToken": next_token
                }))
                .unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected second QueryVectors page");
        };
        assert!(!ft_page2.vectors.is_empty());
        let q_page = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_page.mode, VectorQueryMode::Pagination);
        assert_eq!(q_page.outcome, VectorQueryOutcome::Success);
        assert_eq!(q_page.text, Default::default());
        assert_eq!(counter_value(&snapshotter, METRIC_VECTOR_QUERY_TEXT_TOTAL, scan_labels), 1);
        assert_eq!(
            q_page.rows_read, 0,
            "pagination resume without returnMetadata deserializes .session candidates without reading dataset rows"
        );
        assert!(q_page.bytes_read > 0, "pagination session + snapshot read bytes recorded");
        assert!(q_page.io_read_ops >= 2);

        // Hybrid query hitting ANN + Full-Text!
        fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 10,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] },
                    "queryTexts": [{ "metadataKey": "body", "text": "aurora" }],
                    "returnScores": true,
                    "returnDistance": true
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        let q_hybrid_hit = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_hybrid_hit.mode, VectorQueryMode::Hybrid);
        assert_eq!(q_hybrid_hit.outcome, VectorQueryOutcome::Success);
        assert_eq!(q_hybrid_hit.index_state, VectorQueryIndexState::QueryUsedIndex);
        assert!(q_hybrid_hit.index_built && q_hybrid_hit.index_used);
        assert_eq!(q_hybrid_hit.fallback_reason, VectorQueryFallbackReason::None);
        assert_eq!(q_hybrid_hit.text, q_ft.text);
        assert!(q_hybrid_hit.rows_read > q_hybrid_hit.text.text_rows_scanned);

        // Hybrid query falling back on vector leg (subnormal queryVector)!
        fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 10,
                    "queryVector": { "float32": [1e-20, 0.0, 0.0, 0.0] },
                    "queryTexts": [{ "metadataKey": "body", "text": "aurora" }],
                    "returnScores": true
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        let q_hybrid_fb = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_hybrid_fb.mode, VectorQueryMode::Hybrid);
        assert_eq!(q_hybrid_fb.index_state, VectorQueryIndexState::BuildCompletedUnused);
        assert_eq!(q_hybrid_fb.fallback_reason, VectorQueryFallbackReason::QueryNumericIneligible);
        assert_eq!(q_hybrid_fb.text, q_ft.text);
        assert_eq!(q_hybrid_fb.rows_read, 1040 + q_hybrid_fb.text.text_rows_scanned);
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_QUERY_TEXT_TOTAL, &[("mode", "hybrid"), ("text_path", "scan")]),
            2
        );
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_QUERY_FALLBACKS_TOTAL,
                &[("mode", "hybrid"), ("fallback_reason", "query_numeric_ineligible")],
            ),
            1
        );

        // Append a subnormal vector to trigger DatasetNumericIneligible fallback on normal query!
        fixture
            .execute(Request::PutVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "vectors": [{
                        "key": "doc-subnormal",
                        "data": { "float32": [1e-20, 0.0, 0.0, 0.0] },
                        "metadata": { "title": "subnormal", "body": "edge" }
                    }]
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 5,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] }
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        let q_dataset_fb = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_dataset_fb.mode, VectorQueryMode::ExactScan);
        assert_eq!(q_dataset_fb.index_state, VectorQueryIndexState::BuildCompletedUnused);
        assert_eq!(q_dataset_fb.fallback_reason, VectorQueryFallbackReason::DatasetNumericIneligible);
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_QUERY_FALLBACKS_TOTAL,
                &[("mode", "exact_scan"), ("fallback_reason", "dataset_numeric_ineligible")],
            ),
            1
        );

        assert!(
            !histogram_samples(
                &snapshotter,
                crate::table_catalog::METRIC_VECTOR_QUERY_DURATION_SECONDS,
                &[("mode", "ann"), ("outcome", "success"), ("index_used", "true")],
            )
            .is_empty()
        );
    };
    temp_env::with_var(rustfs_config::ENV_S3VECTORS_INVERTED_INDEX_WRITE, Some("false"), || {
        run_large_stack_test("vector-observability-query-and-maintenance-lifecycle", run)
    });
}

#[test]
#[serial_test::serial]
fn vector_query_rows_read_contract_across_selective_zero_match_ann_fallback_and_pagination_resume() {
    run_large_stack_test("vector-observability-rows-read-contract", || async {
        use crate::table_catalog::{METRIC_VECTOR_QUERY_READ_BYTES, METRIC_VECTOR_QUERY_ROWS};

        let recorder = DebuggingRecorder::new();
        let snapshotter = MetricsAccumulator::new(recorder.snapshotter());
        let _guard = metrics::set_default_local_recorder(&recorder);

        let fixture = Fixture::new().await;
        let diagnostics = fixture.service.diagnostics().clone();

        let bucket = format!("obs-rows-contract-{}", Uuid::new_v4().simple());
        fixture
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({ "vectorBucketName": bucket })).unwrap(),
            ))
            .await
            .unwrap();
        let Response::CreateIndex(created) = fixture
            .execute(Request::CreateIndex(
                serde_json::from_value(json!({
                    "vectorBucketName": bucket,
                    "indexName": "rows.contract",
                    "dataType": "float32",
                    "dimension": 4,
                    "distanceMetric": "cosine",
                    "indexMode": "ENHANCED"
                }))
                .unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected CreateIndexOutput");
        };
        let index_arn = created.index_arn;

        // Seed 16 rows where exactly 3 rows carry `"tier": "gold"` and 13 carry `"tier": "silver"`.
        let initial_vectors: Vec<Value> = (0..16)
            .map(|i| {
                json!({
                    "key": format!("item-{i:04}"),
                    "data": { "float32": unit_vector_4d(i) },
                    "metadata": {
                        "tier": if i < 3 { "gold" } else { "silver" },
                        "shard": i % 4
                    }
                })
            })
            .collect();
        fixture
            .execute(Request::PutVectors(
                serde_json::from_value(json!({ "indexArn": index_arn, "vectors": initial_vectors })).unwrap(),
            ))
            .await
            .unwrap();

        let exact_labels = &[("mode", "exact_scan"), ("index_used", "false")];

        // ── 1a. Selective-filter ExactScan (3 of 16 match, returnMetadata=false) ──
        let rows_before = counter_value(&snapshotter, METRIC_VECTOR_QUERY_ROWS_READ_TOTAL, exact_labels);
        let bytes_before = counter_value(&snapshotter, METRIC_VECTOR_QUERY_BYTES_READ_TOTAL, exact_labels);
        let Response::QueryVectors(sel_out) = fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 5,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] },
                    "filter": { "tier": "gold" },
                    "returnDistance": true
                }))
                .unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected QueryVectorsOutput");
        };
        assert_eq!(sel_out.vectors.len(), 3);
        let q_sel = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_sel.mode, VectorQueryMode::ExactScan);
        assert_eq!(q_sel.returned_count, 3);
        assert_eq!(
            q_sel.rows_read, 16,
            "selective-filter exact scan must report all 16 storage rows examined, not just 3 matching rows"
        );
        assert!(q_sel.bytes_read > 0);
        assert!(q_sel.io_read_ops > 0);
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_QUERY_ROWS_READ_TOTAL, exact_labels) - rows_before,
            16
        );
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_QUERY_BYTES_READ_TOTAL, exact_labels) - bytes_before,
            q_sel.bytes_read
        );

        // ── 1b. Selective-filter ExactScan with returnMetadata=true (16 examined + 3 hydrated = 19) ──
        let rows_before = counter_value(&snapshotter, METRIC_VECTOR_QUERY_ROWS_READ_TOTAL, exact_labels);
        let bytes_before = counter_value(&snapshotter, METRIC_VECTOR_QUERY_BYTES_READ_TOTAL, exact_labels);
        let Response::QueryVectors(sel_meta_out) = fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 5,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] },
                    "filter": { "tier": "gold" },
                    "returnMetadata": true
                }))
                .unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected QueryVectorsOutput");
        };
        assert_eq!(sel_meta_out.vectors.len(), 3);
        let q_sel_meta = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_sel_meta.rows_read, 19, "16 storage rows examined + 3 hydrated metadata rows");
        assert!(q_sel_meta.bytes_read > 0);
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_QUERY_ROWS_READ_TOTAL, exact_labels) - rows_before,
            19
        );
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_QUERY_BYTES_READ_TOTAL, exact_labels) - bytes_before,
            q_sel_meta.bytes_read
        );

        // ── 2. Zero-match filter ExactScan (0 of 16 match, returnMetadata=true) ──
        let rows_before = counter_value(&snapshotter, METRIC_VECTOR_QUERY_ROWS_READ_TOTAL, exact_labels);
        let bytes_before = counter_value(&snapshotter, METRIC_VECTOR_QUERY_BYTES_READ_TOTAL, exact_labels);
        let Response::QueryVectors(zero_out) = fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 5,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] },
                    "filter": { "tier": "nonexistent" },
                    "returnMetadata": true
                }))
                .unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected QueryVectorsOutput");
        };
        assert!(zero_out.vectors.is_empty());
        let q_zero = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_zero.mode, VectorQueryMode::ExactScan);
        assert_eq!(q_zero.returned_count, 0);
        assert_eq!(
            q_zero.rows_read, 16,
            "zero-match exact scan must report all 16 storage rows examined to evaluate the predicate"
        );
        assert!(
            q_zero.bytes_read > 0 && q_zero.io_read_ops > 0,
            "storage I/O metrics must record object reads even when the filter matches 0 rows"
        );
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_QUERY_ROWS_READ_TOTAL, exact_labels) - rows_before,
            16
        );
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_QUERY_BYTES_READ_TOTAL, exact_labels) - bytes_before,
            q_zero.bytes_read
        );
        assert_eq!(
            histogram_samples(&snapshotter, METRIC_VECTOR_QUERY_ROWS, exact_labels),
            vec![16.0, 19.0, 16.0]
        );
        let read_byte_samples = histogram_samples(&snapshotter, METRIC_VECTOR_QUERY_READ_BYTES, exact_labels);
        assert_eq!(read_byte_samples.len(), 3);
        assert!(read_byte_samples.iter().all(|&b| b > 0.0));

        // ── 3. Grow to 1,040 rows, build ANN IVF-Flat index, and pin pre-probe vs mid-probe ANN fallback ──
        for batch_start in (16..1040).step_by(256) {
            let batch_end = (batch_start + 256).min(1040);
            let batch: Vec<Value> = (batch_start..batch_end)
                .map(|i| {
                    json!({
                        "key": format!("item-{i:04}"),
                        "data": { "float32": unit_vector_4d(i) },
                        "metadata": {
                            "tier": "silver",
                            "shard": i % 4
                        }
                    })
                })
                .collect();
            fixture
                .execute(Request::PutVectors(
                    serde_json::from_value(json!({ "indexArn": index_arn, "vectors": batch })).unwrap(),
                ))
                .await
                .unwrap();
        }

        let maint_config = VectorMaintenanceRuntimeConfig {
            enabled: true,
            execution_account: fixture.credentials.access_key.clone(),
            resources_per_pass: NonZeroUsize::new(64).unwrap(),
            discovery_calls_per_pass: NonZeroUsize::new(512).unwrap(),
            queue_capacity: NonZeroUsize::new(256).unwrap(),
            diagnostics: Some(diagnostics.clone()),
            ..VectorMaintenanceRuntimeConfig::default()
        };
        maint_config.validate().unwrap();
        let (backend, exec_ctx, budgets) = maintenance_execution_env(&fixture, &maint_config).await;
        let (catalog, entry_before_enroll) = fixture.index_entry(&index_arn).await;
        let resource_identity = entry_before_enroll.head().resource_identity().clone();
        let before_enroll_head = crate::table_catalog::VectorMaintenanceHeadV1::from_entry(&entry_before_enroll).unwrap();
        if *before_enroll_head.entry_version() == 3 {
            let enroll_id =
                crate::table_catalog::vector_maintenance_enroll_commit_id(&resource_identity, &before_enroll_head).unwrap();
            let prep_control = crate::table_catalog::VectorMaintenanceControl::new(
                CancellationToken::new(),
                tokio::time::Instant::now() + Duration::from_secs(30),
                budgets,
            )
            .with_diagnostics(diagnostics.clone());
            let prep_res = execute_vector_maintenance_action(
                (*catalog).clone(),
                VectorMaintenancePreparationAction::EnrollCurrent {
                    expected: Box::new(entry_before_enroll),
                    commit_id: enroll_id,
                },
                VectorMaintenanceExecutionContext {
                    identity: exec_ctx.identity.clone(),
                    source: exec_ctx.source.clone(),
                    executor: exec_ctx.executor.clone(),
                },
                prep_control,
            )
            .await
            .unwrap();
            assert!(matches!(prep_res, VectorMaintenanceWorkerResult::Prepared));
        }

        let (_, enrolled_entry) = fixture.index_entry(&index_arn).await;
        let head_v1 = crate::table_catalog::VectorMaintenanceHeadV1::from_entry(&enrolled_entry).unwrap();
        let maint_resource = VectorMaintenanceResourceV1::try_new(
            enrolled_entry.head().resource_identity(),
            enrolled_entry.head().namespace(),
            enrolled_entry.head().name(),
        )
        .unwrap();
        let job_policy = maint_config.job_policy().unwrap();
        let ann_spec = VectorMaintenanceSemanticSpec::try_new(
            maint_resource,
            VectorMaintenanceKind::AnnBuild,
            VectorMaintenanceOrigin::Periodic,
            VectorMaintenanceInputV1::try_new(Some(head_v1), None, None).unwrap(),
            exec_ctx.identity.clone(),
            None,
            job_policy,
        )
        .unwrap();
        let mut scheduler =
            VectorMaintenanceScheduler::new(maint_config, backend, exec_ctx.source, exec_ctx.executor, exec_ctx.identity, None)
                .unwrap();
        let shutdown = CancellationToken::new();
        let prep_budget = crate::table_catalog::VectorMaintenanceDiscoveryBudget::new(
            shutdown.clone(),
            tokio::time::Instant::now() + Duration::from_secs(30),
            NonZeroUsize::new(64).unwrap(),
        );
        let ann_target = scheduler
            .prepare_target(crate::table_catalog::VectorMaintenanceTarget::NewJob(Box::new(ann_spec)), &prep_budget)
            .await
            .unwrap()
            .expect("AnnBuild target must prepare");
        assert!(scheduler.push_test_target(ann_target).unwrap());
        assert_eq!(scheduler.start_ready(&shutdown).await.unwrap(), 1);
        let _ = scheduler.drain().await;
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_INDEX_BUILDS_COMPLETED_TOTAL, &[("index_kind", "ivf_flat")]),
            1
        );

        // 3a. Pre-probe ANN fallback (`QueryNumericIneligible`): skips ANN probe (0 probe rows) -> 1,040 exact-scan rows.
        let rows_before = counter_value(&snapshotter, METRIC_VECTOR_QUERY_ROWS_READ_TOTAL, exact_labels);
        let bytes_before = counter_value(&snapshotter, METRIC_VECTOR_QUERY_BYTES_READ_TOTAL, exact_labels);
        fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 5,
                    "queryVector": { "float32": [1e-20, 0.0, 0.0, 0.0] }
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        let q_pre_fb = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_pre_fb.mode, VectorQueryMode::ExactScan);
        assert_eq!(q_pre_fb.fallback_reason, VectorQueryFallbackReason::QueryNumericIneligible);
        assert_eq!(q_pre_fb.rows_read, 1040);
        assert!(q_pre_fb.bytes_read > 0);
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_QUERY_ROWS_READ_TOTAL, exact_labels) - rows_before,
            1040
        );
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_QUERY_BYTES_READ_TOTAL, exact_labels) - bytes_before,
            q_pre_fb.bytes_read
        );

        // 3b. Mid-probe ANN fallback (`InsufficientCandidates` on zero-match filter):
        //     ANN prefilter examines 1,040 rows (0 candidates < topK=5) + fallback exact scan examines 1,040 rows = 2,080!
        let rows_before = counter_value(&snapshotter, METRIC_VECTOR_QUERY_ROWS_READ_TOTAL, exact_labels);
        let bytes_before = counter_value(&snapshotter, METRIC_VECTOR_QUERY_BYTES_READ_TOTAL, exact_labels);
        let Response::QueryVectors(mid_fb_out) = fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 5,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] },
                    "filter": { "tier": "nonexistent" }
                }))
                .unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected QueryVectorsOutput");
        };
        assert!(mid_fb_out.vectors.is_empty());
        let q_mid_fb = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_mid_fb.mode, VectorQueryMode::ExactScan);
        assert_eq!(q_mid_fb.index_state, VectorQueryIndexState::BuildCompletedUnused);
        assert_eq!(q_mid_fb.fallback_reason, VectorQueryFallbackReason::InsufficientCandidates);
        assert_eq!(q_mid_fb.returned_count, 0);
        assert_eq!(
            q_mid_fb.rows_read, 2080,
            "mid-probe ANN fallback sums 1,040 ANN prefilter rows + 1,040 fallback exact-scan rows"
        );
        assert!(q_mid_fb.bytes_read > 0 && q_mid_fb.io_read_ops > 0);
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_QUERY_ROWS_READ_TOTAL, exact_labels) - rows_before,
            2080
        );
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_QUERY_BYTES_READ_TOTAL, exact_labels) - bytes_before,
            q_mid_fb.bytes_read
        );

        // ── 4. Pagination `.session` resume (without vs with returnMetadata) ──
        let page_labels = &[("mode", "pagination"), ("index_used", "false")];

        // 4a. Without returnMetadata: continuation page reads 0 dataset rows while recording .session I/O bytes.
        let Response::QueryVectors(ann_p1) = fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 120,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] },
                    "returnDistance": true
                }))
                .unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected QueryVectorsOutput");
        };
        assert_eq!(ann_p1.vectors.len(), 100);
        let token_no_meta = ann_p1.next_token.expect("nextToken for topK=120");

        let Response::QueryVectors(ann_p2) = fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 120,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] },
                    "returnDistance": true,
                    "nextToken": token_no_meta
                }))
                .unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected second QueryVectors page");
        };
        assert_eq!(ann_p2.vectors.len(), 20);
        let q_resume_no_meta = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_resume_no_meta.mode, VectorQueryMode::Pagination);
        assert_eq!(q_resume_no_meta.returned_count, 20);
        assert_eq!(q_resume_no_meta.rows_read, 0);
        assert!(q_resume_no_meta.bytes_read > 0 && q_resume_no_meta.io_read_ops >= 2);
        assert_eq!(counter_value(&snapshotter, METRIC_VECTOR_QUERY_ROWS_READ_TOTAL, page_labels), 0);
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_QUERY_BYTES_READ_TOTAL, page_labels),
            q_resume_no_meta.bytes_read
        );
        assert_eq!(histogram_samples(&snapshotter, METRIC_VECTOR_QUERY_ROWS, page_labels), vec![0.0]);

        // 4b. With returnMetadata=true: continuation page hydrates 20 metadata rows via take_rows (rows_read = 20).
        let Response::QueryVectors(ann_meta_p1) = fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 120,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] },
                    "returnMetadata": true
                }))
                .unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected QueryVectorsOutput");
        };
        assert_eq!(ann_meta_p1.vectors.len(), 100);
        let token_with_meta = ann_meta_p1.next_token.expect("nextToken for topK=120 with metadata");
        let bytes_before = counter_value(&snapshotter, METRIC_VECTOR_QUERY_BYTES_READ_TOTAL, page_labels);

        let Response::QueryVectors(ann_meta_p2) = fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 120,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] },
                    "returnMetadata": true,
                    "nextToken": token_with_meta
                }))
                .unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected second QueryVectors page with metadata");
        };
        assert_eq!(ann_meta_p2.vectors.len(), 20);
        let q_resume_meta = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_resume_meta.mode, VectorQueryMode::Pagination);
        assert_eq!(q_resume_meta.returned_count, 20);
        assert_eq!(
            q_resume_meta.rows_read, 20,
            "pagination resume with returnMetadata=true counts the 20 hydrated metadata rows"
        );
        assert!(q_resume_meta.bytes_read > 0);
        assert_eq!(counter_value(&snapshotter, METRIC_VECTOR_QUERY_ROWS_READ_TOTAL, page_labels), 20);
        assert_eq!(
            counter_value(&snapshotter, METRIC_VECTOR_QUERY_BYTES_READ_TOTAL, page_labels) - bytes_before,
            q_resume_meta.bytes_read
        );
        assert_eq!(histogram_samples(&snapshotter, METRIC_VECTOR_QUERY_ROWS, page_labels), vec![0.0, 20.0]);
    });
}

#[test]
#[serial_test::serial]
fn vector_metrics_cardinality_stays_constant_and_never_leaks_sensitive_values() {
    run_large_stack_test("vector-observability-cardinality-and-privacy", || async {
        // Test directly against the real `rustfs_obs::Recorder` (OpenTelemetry SdkMeterProvider)
        // to prove production label series count is strictly constant across many buckets & indexes
        // and that zero sensitive values ever appear in metric labels or diagnostic snapshots.
        let meter_provider = opentelemetry_sdk::metrics::SdkMeterProvider::builder().build();
        let meter = opentelemetry::metrics::MeterProvider::meter(&meter_provider, "rustfs-vector-pr04-test");
        let obs_recorder = rustfs_obs::Recorder::with_meter(meter);
        let _guard = metrics::set_default_local_recorder(&obs_recorder);

        let fixture = Fixture::new().await;
        // Create a dedicated user with distinctive sentinel credentials to ensure IAM access_key / secret_key never leak!
        let sentinel_access_key = format!("SENTINELAKIA{}", Uuid::new_v4().simple());
        let sentinel_secret_key = format!("SENTINELSECRET{}", Uuid::new_v4().simple());
        let iam = fixture.app.iam().handle();
        iam.create_user(
            &sentinel_access_key,
            &AddOrUpdateUserReq {
                secret_key: sentinel_secret_key.clone(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .unwrap();
        iam.policy_db_set(&sentinel_access_key, UserType::Reg, false, &fixture.policy)
            .await
            .unwrap();
        let (sentinel_creds, _) = crate::auth::check_key_valid_with_context("", &sentinel_access_key, Some(&fixture.app))
            .await
            .unwrap();
        let authed_fixture = Fixture {
            app: fixture.app.clone(),
            service: fixture.service.clone(),
            credentials: sentinel_creds,
            policy: fixture.policy.clone(),
        };

        let sentinel_query_text = "SENTINEL_CONFIDENTIAL_QUERY_PROMPT_X92";
        let sentinel_meta_value = "SENTINEL_PII_METADATA_PAYLOAD_7741";
        let sentinel_filter_value = "SENTINEL_SECRET_FILTER_TAG_8812";
        let sentinel_vector_key = "SENTINEL_PRIVATE_DOC_KEY_9910";
        let sentinel_float_val: f32 = 0.731_951_24;
        let sentinel_float_str = format!("{sentinel_float_val}");

        let exercise_bucket_and_indexes = |bucket_name: String, index_names: Vec<String>| {
            let authed = &authed_fixture;
            async move {
                authed
                    .execute(Request::CreateVectorBucket(
                        serde_json::from_value(json!({ "vectorBucketName": bucket_name })).unwrap(),
                    ))
                    .await
                    .unwrap();
                for idx_name in &index_names {
                    let Response::CreateIndex(created) = authed
                        .execute(Request::CreateIndex(
                            serde_json::from_value(json!({
                                "vectorBucketName": bucket_name,
                                "indexName": idx_name,
                                "dataType": "float32",
                                "dimension": 3,
                                "distanceMetric": "euclidean",
                                "indexMode": "ENHANCED"
                            }))
                            .unwrap(),
                        ))
                        .await
                        .unwrap()
                    else {
                        panic!("expected CreateIndex");
                    };
                    let arn = created.index_arn;
                    authed
                        .execute(Request::UpdateMetadataConfiguration(
                            serde_json::from_value(json!({
                                "indexArn": arn,
                                "add": {
                                    "textSearchConfigurations": [
                                        { "metadataKey": "notes", "language": "en" }
                                    ]
                                }
                            }))
                            .unwrap(),
                        ))
                        .await
                        .unwrap();
                    authed
                        .execute(Request::PutVectors(
                            serde_json::from_value(json!({
                                "indexArn": arn,
                                "vectors": [
                                    {
                                        "key": sentinel_vector_key,
                                        "data": { "float32": [sentinel_float_val, 0.25, -0.5] },
                                        "metadata": {
                                            "notes": format!("{sentinel_meta_value} {sentinel_query_text}"),
                                            "tag": sentinel_filter_value
                                        }
                                    },
                                    {
                                        "key": format!("{sentinel_vector_key}-2"),
                                        "data": { "float32": [0.1, sentinel_float_val, 0.3] },
                                        "metadata": {
                                            "notes": sentinel_query_text,
                                            "tag": sentinel_filter_value
                                        }
                                    }
                                ]
                            }))
                            .unwrap(),
                        ))
                        .await
                        .unwrap();

                    // Exact scan with filter & metadata projection
                    authed
                        .execute(Request::QueryVectors(
                            serde_json::from_value(json!({
                                "indexArn": arn,
                                "topK": 2,
                                "queryVector": { "float32": [sentinel_float_val, 0.25, -0.5] },
                                "filter": { "tag": sentinel_filter_value },
                                "returnMetadata": true,
                                "returnDistance": true
                            }))
                            .unwrap(),
                        ))
                        .await
                        .unwrap();

                    // Full-text query
                    authed
                        .execute(Request::QueryVectors(
                            serde_json::from_value(json!({
                                "indexArn": arn,
                                "topK": 2,
                                "queryTexts": [{ "metadataKey": "notes", "text": sentinel_query_text }],
                                "filter": { "tag": sentinel_filter_value },
                                "returnScores": true
                            }))
                            .unwrap(),
                        ))
                        .await
                        .unwrap();

                    // Hybrid query
                    authed
                        .execute(Request::QueryVectors(
                            serde_json::from_value(json!({
                                "indexArn": arn,
                                "topK": 2,
                                "queryVector": { "float32": [sentinel_float_val, 0.25, -0.5] },
                                "queryTexts": [{ "metadataKey": "notes", "text": sentinel_query_text }],
                                "returnScores": true
                            }))
                            .unwrap(),
                        ))
                        .await
                        .unwrap();

                    // Validation error query
                    let _ = authed
                        .execute(Request::QueryVectors(
                            serde_json::from_value(json!({
                                "indexArn": arn,
                                "topK": 2,
                                "queryTexts": [{ "metadataKey": "unconfigured_secret_field", "text": sentinel_query_text }]
                            }))
                            .unwrap(),
                        ))
                        .await;
                }
            }
        };

        let run_maintenance_pass = || async {
            let maint_config = VectorMaintenanceRuntimeConfig {
                enabled: true,
                execution_account: sentinel_access_key.clone(),
                resources_per_pass: NonZeroUsize::new(64).unwrap(),
                discovery_calls_per_pass: NonZeroUsize::new(512).unwrap(),
                queue_capacity: NonZeroUsize::new(256).unwrap(),
                diagnostics: Some(authed_fixture.service.diagnostics().clone()),
                ..VectorMaintenanceRuntimeConfig::default()
            };
            let (backend, exec_ctx, _) = maintenance_execution_env(&authed_fixture, &maint_config).await;
            let mut scheduler = VectorMaintenanceScheduler::new(
                maint_config,
                backend,
                exec_ctx.source,
                exec_ctx.executor,
                exec_ctx.identity,
                None,
            )
            .unwrap();
            let shutdown = CancellationToken::new();
            // Run 8 complete discovery + full-queue-drain passes so v3 enrollment (`preparation`),
            // `ann_build`, `compaction`, `history_gc`, and `orphan_gc` execute deterministically
            // across all lanes on every active resource during both warmup and scale-out.
            for _ in 0..8 {
                let _ = scheduler
                    .run_pass(&shutdown, tokio::time::Instant::now() + Duration::from_secs(30))
                    .await
                    .unwrap();
                loop {
                    let _ = scheduler.drain().await;
                    if scheduler.start_ready(&shutdown).await.unwrap() == 0 {
                        break;
                    }
                }
            }
        };

        let mut all_public_names = Vec::new();
        let warmup_bucket = format!("sentinelbkt-warm-{}", Uuid::new_v4().simple());
        let warmup_indexes = vec!["sentinel.idx.warm1".to_owned(), "sentinel.idx.warm2".to_owned()];
        all_public_names.push(warmup_bucket.clone());
        all_public_names.extend(warmup_indexes.clone());

        exercise_bucket_and_indexes(warmup_bucket, warmup_indexes).await;
        run_maintenance_pass().await;

        let vector_series_keys = || -> BTreeSet<(String, BTreeMap<String, String>)> {
            obs_recorder
                .cached_series_keys()
                .into_iter()
                .filter(|(name, _)| name.starts_with("rustfs_vector_"))
                .map(|(name, labels)| (name, labels.into_iter().collect()))
                .collect()
        };

        let baseline_vector_series = vector_series_keys();
        assert!(
            !baseline_vector_series.is_empty(),
            "warmup must populate rustfs_vector_* metric series in rustfs_obs::Recorder"
        );

        // Now scale out by creating 6 MORE buckets x 3 indexes each = 18 additional indexes (20 total)!
        for b in 0..6 {
            let bkt = format!("sentinelbkt-{b:02}-{}", Uuid::new_v4().simple());
            let idxs = (0..3).map(|i| format!("sentinel.idx.b{b}.i{i}")).collect::<Vec<_>>();
            all_public_names.push(bkt.clone());
            all_public_names.extend(idxs.clone());
            exercise_bucket_and_indexes(bkt, idxs).await;
        }
        run_maintenance_pass().await;

        let scaled_vector_series = vector_series_keys();
        assert_eq!(
            scaled_vector_series, baseline_vector_series,
            "rustfs_vector_* metric series count MUST remain strictly constant when scaling from 2 indexes to 20 indexes across 7 buckets!"
        );

        // Verify every label key on every rustfs_vector_* metric belongs strictly to the closed enum schema.
        let allowed_label_keys: BTreeSet<&str> = BTreeSet::from([
            "mode",
            "text_path",
            "source",
            "outcome",
            "index_state",
            "index_used",
            "fallback_reason",
            "reason",
            "index_kind",
            "status",
            "task_kind",
            "lane",
            "failure_code",
            "direction",
        ]);
        for (metric_name, labels) in &scaled_vector_series {
            for key in labels.keys() {
                assert!(
                    allowed_label_keys.contains(key.as_str()),
                    "unexpected label key {key:?} on metric {metric_name}"
                );
            }
        }

        // Verify zero leakage of query texts, vector floats, metadata payloads, filter values,
        // vector keys, public resource names, or IAM credentials in exported metrics OR diagnostics!
        let exported_series_json = serde_json::to_string(&obs_recorder.cached_series_keys()).unwrap();
        let diag_snapshot = authed_fixture.service.diagnostics().snapshot();
        assert!(
            diag_snapshot.queries.len() >= 80,
            "expected queries across all 20 indexes in bounded ring buffer"
        );
        assert!(!diag_snapshot.maintenance.is_empty());
        let diag_json = serde_json::to_string(&diag_snapshot).unwrap();
        let diag_debug = format!("{diag_snapshot:?}");

        let mut forbidden_sentinels = vec![
            sentinel_access_key.as_str(),
            sentinel_secret_key.as_str(),
            sentinel_query_text,
            sentinel_meta_value,
            sentinel_filter_value,
            sentinel_vector_key,
            sentinel_float_str.as_str(),
            "731951",
            "unconfigured_secret_field",
        ];
        for public_name in &all_public_names {
            forbidden_sentinels.push(public_name.as_str());
        }

        for sentinel in forbidden_sentinels {
            assert!(
                !exported_series_json.contains(sentinel),
                "sensitive sentinel {sentinel:?} leaked into exported metric series: {exported_series_json}"
            );
            assert!(
                !diag_json.contains(sentinel),
                "sensitive sentinel {sentinel:?} leaked into serialized diagnostic snapshot: {diag_json}"
            );
            assert!(
                !diag_debug.contains(sentinel),
                "sensitive sentinel {sentinel:?} leaked into Debug diagnostic snapshot"
            );
        }
        meter_provider.shutdown().unwrap();
    });
}

#[test]
#[serial_test::serial]
fn stale_non_covering_and_empty_ann_indexes_never_report_index_used_in_service_metrics() {
    run_large_stack_test("vector-observability-stale-and-empty-index-coverage", || async {
        let recorder = DebuggingRecorder::new();
        let snapshotter = MetricsAccumulator::new(recorder.snapshotter());
        let _guard = metrics::set_default_local_recorder(&recorder);

        let fixture = Fixture::new().await;
        let diagnostics = fixture.service.diagnostics().clone();

        let bucket = format!("obs-stale-idx-{}", Uuid::new_v4().simple());
        fixture
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({ "vectorBucketName": bucket })).unwrap(),
            ))
            .await
            .unwrap();
        let Response::CreateIndex(created) = fixture
            .execute(Request::CreateIndex(
                serde_json::from_value(json!({
                    "vectorBucketName": bucket,
                    "indexName": "stale.coverage",
                    "dataType": "float32",
                    "dimension": 4,
                    "distanceMetric": "cosine",
                    "indexMode": "ENHANCED"
                }))
                .unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected CreateIndexOutput");
        };
        let index_arn = created.index_arn;

        for batch_start in (0..1024).step_by(256) {
            let batch: Vec<Value> = (batch_start..batch_start + 256)
                .map(|i| {
                    let v = unit_vector_4d(i);
                    json!({
                        "key": format!("item-{i:04}"),
                        "data": { "float32": v },
                        "metadata": { "body": format!("backfill doc {i}") }
                    })
                })
                .collect();
            fixture
                .execute(Request::PutVectors(
                    serde_json::from_value(json!({ "indexArn": index_arn, "vectors": batch })).unwrap(),
                ))
                .await
                .unwrap();
        }

        let maint_config = VectorMaintenanceRuntimeConfig {
            enabled: true,
            execution_account: fixture.credentials.access_key.clone(),
            diagnostics: Some(diagnostics.clone()),
            ..VectorMaintenanceRuntimeConfig::default()
        };
        let (backend, exec_ctx, budgets) = maintenance_execution_env(&fixture, &maint_config).await;
        let (catalog, entry_before_enroll) = fixture.index_entry(&index_arn).await;
        let res_id = entry_before_enroll.head().resource_identity().clone();
        let before_enroll_head = crate::table_catalog::VectorMaintenanceHeadV1::from_entry(&entry_before_enroll).unwrap();
        if *before_enroll_head.entry_version() == 3 {
            let enroll_id = crate::table_catalog::vector_maintenance_enroll_commit_id(&res_id, &before_enroll_head).unwrap();
            let prep_ctrl = crate::table_catalog::VectorMaintenanceControl::new(
                CancellationToken::new(),
                tokio::time::Instant::now() + Duration::from_secs(30),
                budgets.clone(),
            )
            .with_diagnostics(diagnostics.clone());
            let _ = execute_vector_maintenance_action(
                (*catalog).clone(),
                VectorMaintenancePreparationAction::EnrollCurrent {
                    expected: Box::new(entry_before_enroll),
                    commit_id: enroll_id,
                },
                VectorMaintenanceExecutionContext {
                    identity: exec_ctx.identity.clone(),
                    source: exec_ctx.source.clone(),
                    executor: exec_ctx.executor.clone(),
                },
                prep_ctrl,
            )
            .await
            .unwrap();
        }
        let (_, enrolled_entry) = fixture.index_entry(&index_arn).await;
        let maint_resource = VectorMaintenanceResourceV1::try_new(
            enrolled_entry.head().resource_identity(),
            enrolled_entry.head().namespace(),
            enrolled_entry.head().name(),
        )
        .unwrap();
        let ann_spec = VectorMaintenanceSemanticSpec::try_new(
            maint_resource,
            VectorMaintenanceKind::AnnBuild,
            VectorMaintenanceOrigin::Periodic,
            VectorMaintenanceInputV1::try_new(
                Some(crate::table_catalog::VectorMaintenanceHeadV1::from_entry(&enrolled_entry).unwrap()),
                None,
                None,
            )
            .unwrap(),
            exec_ctx.identity.clone(),
            None,
            maint_config.job_policy().unwrap(),
        )
        .unwrap();
        let mut scheduler =
            VectorMaintenanceScheduler::new(maint_config, backend, exec_ctx.source, exec_ctx.executor, exec_ctx.identity, None)
                .unwrap();
        let shutdown = CancellationToken::new();
        let prep_budget = crate::table_catalog::VectorMaintenanceDiscoveryBudget::new(
            shutdown.clone(),
            tokio::time::Instant::now() + Duration::from_secs(30),
            NonZeroUsize::new(64).unwrap(),
        );
        let ann_target = scheduler
            .prepare_target(crate::table_catalog::VectorMaintenanceTarget::NewJob(Box::new(ann_spec)), &prep_budget)
            .await
            .unwrap()
            .expect("AnnBuild target");
        assert!(scheduler.push_test_target(ann_target).unwrap());
        assert_eq!(scheduler.start_ready(&shutdown).await.unwrap(), 1);
        let _ = scheduler.drain().await;

        // Baseline: live covered ANN index hits cleanly.
        fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 4,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] }
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        let q_covered = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_covered.mode, VectorQueryMode::Ann);
        assert!(q_covered.index_used);
        assert_eq!(q_covered.index_state, VectorQueryIndexState::QueryUsedIndex);

        // 1. Rewrite all live fragments via TextBuild backfill so ANN fragment_bitmap covers 0 live fragments.
        fixture
            .execute(Request::UpdateMetadataConfiguration(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "add": { "textSearchConfigurations": [{ "metadataKey": "body", "language": "en" }] }
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        loop {
            let Response::GetIndex(info) = fixture
                .execute(Request::GetIndex(serde_json::from_value(json!({ "indexArn": index_arn })).unwrap()))
                .await
                .unwrap()
            else {
                panic!("expected GetIndexOutput");
            };
            let building = info
                .index
                .metadata_configuration
                .as_ref()
                .unwrap()
                .text_search_configurations
                .iter()
                .any(|c| c.status.as_deref() == Some("BUILDING"));
            if !building {
                break;
            }
            fixture.text_build_batch(&index_arn).await;
        }

        let ann_queries_before = counter_value(
            &snapshotter,
            METRIC_VECTOR_QUERIES_TOTAL,
            &[
                ("mode", "ann"),
                ("outcome", "success"),
                ("index_used", "true"),
                ("index_state", "query_used_index"),
                ("fallback_reason", "none"),
            ],
        );
        fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 4,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] }
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        let q_stale = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_stale.mode, VectorQueryMode::ExactScan);
        assert!(!q_stale.index_used);
        assert!(q_stale.index_built);
        assert_eq!(q_stale.index_state, VectorQueryIndexState::BuildCompletedUnused);
        assert_eq!(q_stale.fallback_reason, VectorQueryFallbackReason::IndexUncovered);
        assert_eq!(q_stale.rows_read, 1024);
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_QUERIES_TOTAL,
                &[
                    ("mode", "ann"),
                    ("outcome", "success"),
                    ("index_used", "true"),
                    ("index_state", "query_used_index"),
                    ("fallback_reason", "none"),
                ],
            ),
            ann_queries_before,
            "stale non-covering ANN index must never increment mode=ann / index_used=true"
        );
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_QUERIES_TOTAL,
                &[
                    ("mode", "exact_scan"),
                    ("outcome", "success"),
                    ("index_used", "false"),
                    ("index_state", "build_completed_unused"),
                    ("fallback_reason", "index_uncovered"),
                ],
            ),
            1
        );

        let key_false_before = counter_value(
            &snapshotter,
            METRIC_VECTOR_KEY_LOOKUPS_TOTAL,
            &[("outcome", "success"), ("index_used", "false")],
        );
        fixture
            .execute(Request::GetVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "keys": ["item-0010"],
                    "returnData": true
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_KEY_LOOKUPS_TOTAL,
                &[("outcome", "success"), ("index_used", "false")],
            ),
            key_false_before + 1
        );

        // 2. Delete all rows (`candidate_k == 0` while index metadata remains) -> QueryVectors must report index_used="false".
        for batch_start in (0..1024).step_by(256) {
            let keys: Vec<String> = (batch_start..batch_start + 256).map(|i| format!("item-{i:04}")).collect();
            fixture
                .execute(Request::DeleteVectors(
                    serde_json::from_value(json!({ "indexArn": index_arn, "keys": keys })).unwrap(),
                ))
                .await
                .unwrap();
        }
        let Response::QueryVectors(empty_out) = fixture
            .execute(Request::QueryVectors(
                serde_json::from_value(json!({
                    "indexArn": index_arn,
                    "topK": 4,
                    "queryVector": { "float32": [1.0, 0.0, 0.25, 0.0] }
                }))
                .unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected QueryVectorsOutput");
        };
        assert!(empty_out.vectors.is_empty());
        let q_empty = diagnostics.snapshot().queries.last().cloned().unwrap();
        assert_eq!(q_empty.mode, VectorQueryMode::ExactScan);
        assert!(!q_empty.index_used);
        assert!(q_empty.index_built);
        assert_eq!(q_empty.index_state, VectorQueryIndexState::BuildCompletedUnused);
        assert_eq!(q_empty.fallback_reason, VectorQueryFallbackReason::IndexUncovered);
        assert_eq!(q_empty.rows_read, 0);
        assert_eq!(
            counter_value(
                &snapshotter,
                METRIC_VECTOR_QUERIES_TOTAL,
                &[
                    ("mode", "exact_scan"),
                    ("outcome", "success"),
                    ("index_used", "false"),
                    ("index_state", "build_completed_unused"),
                    ("fallback_reason", "index_uncovered"),
                ],
            ),
            2
        );
    });
}
