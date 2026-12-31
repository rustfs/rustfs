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

use super::super::{DiskOption, DiskStore, Endpoint, new_disk};
use super::*;
use crate::heal::EcstoreError;
use crate::heal::storage::HealStorageObjectResult;
use crate::heal::storage_api::owner::{EcstorePoolMetadataError, EcstorePoolMetadataFailure};

mod absent_verdict;
mod concurrent_delete;
mod deferred_retry;
mod legacy_ambiguity_logging;
mod usage_observation;

mod canonical_outcome {
    use super::*;
    use crate::heal::outcome::{HealExecutionOutcome, HealTraversalCoverage};

    #[tokio::test]
    async fn admin_bucket_discovery_incomplete_cannot_finish_an_empty_cluster() {
        for dry_run in [false, true] {
            let storage = Arc::new(MockStorage {
                listed_buckets: Mutex::new(Some(Vec::new())),
                bucket_discovery_incomplete: true,
                ..Default::default()
            });
            let mut request = HealRequest::new(
                HealType::Cluster,
                HealOptions {
                    dry_run,
                    recursive: true,
                    ..Default::default()
                },
                HealPriority::Normal,
            );
            request.source = HealRequestSource::Admin;
            let task = HealTask::from_request(request, storage.clone());
            assert!(matches!(task.execute().await, Err(Error::BucketDiscoveryIncomplete)));
            let outcome = task.get_outcome().await;
            assert_eq!(outcome.execution, HealExecutionOutcome::Aborted(HealAbortReason::Untraversable));
            assert_eq!(outcome.coverage, HealTraversalCoverage::Partial);
            assert_eq!(outcome.counters.processed, 0);
            assert_eq!(outcome.counters.failed, 0);
            assert!(storage.bucket_heal_calls.lock().expect("bucket calls").is_empty());
            assert!(storage.heal_object_calls.lock().expect("object calls").is_empty());
            let wire = serde_json::to_value(&outcome).expect("outcome serializes");
            assert_eq!(
                crate::heal::outcome::legacy_wire_status("finished", &wire, false)
                    .expect("legacy status")
                    .0,
                "stopped"
            );
        }
    }

    #[tokio::test]
    async fn admin_bucket_discovery_complete_empty_cluster_finishes() {
        let storage = Arc::new(MockStorage {
            listed_buckets: Mutex::new(Some(Vec::new())),
            ..Default::default()
        });
        let mut request = HealRequest::new(HealType::Cluster, HealOptions::default(), HealPriority::Normal);
        request.source = HealRequestSource::Admin;
        let task = HealTask::from_request(request, storage);
        task.execute().await.expect("complete empty namespace is valid");
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.execution, HealExecutionOutcome::Completed);
        assert_eq!(outcome.coverage, HealTraversalCoverage::Complete);
        assert_eq!(outcome.counters.processed, 0);
    }

    fn bucket_task(storage: Arc<MockStorage>) -> HealTask {
        HealTask::from_request(
            HealRequest::new(
                HealType::Bucket {
                    bucket: "bucket-a".to_string(),
                },
                HealOptions {
                    recursive: true,
                    timeout: None,
                    ..Default::default()
                },
                HealPriority::Normal,
            ),
            storage,
        )
    }

    #[tokio::test(start_paused = true)]
    async fn cluster_retries_only_the_failed_listing_page() {
        let storage = Arc::new(MockStorage {
            recoverable_second_page_failures: Mutex::new(Some(1)),
            ..Default::default()
        });
        let task = HealTask::from_request(
            HealRequest::new(
                HealType::Cluster,
                HealOptions {
                    recursive: true,
                    timeout: None,
                    ..Default::default()
                },
                HealPriority::Normal,
            ),
            storage.clone(),
        );
        task.execute().await.expect("second-page retry succeeds");
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.execution, HealExecutionOutcome::Completed);
        assert_eq!(outcome.coverage, HealTraversalCoverage::Complete);
        assert_eq!(outcome.counters.processed, 2);
        assert_eq!(outcome.counters.attempt_failures, 1);
        assert_eq!(task.get_progress().await.objects_scanned, 2);
        assert_eq!(
            storage.heal_object_calls.lock().expect("object calls").as_slice(),
            ["object-a", "object-b", POOL_META_NAME]
        );
        assert_eq!(
            storage.listing_tokens.lock().expect("listing tokens").as_slice(),
            [None, Some("second".to_string()), Some("second".to_string())]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn exhausted_listing_page_cannot_restart_the_bucket() {
        let storage = Arc::new(MockStorage {
            recoverable_second_page_failures: Mutex::new(Some(4)),
            ..Default::default()
        });
        let task = HealTask::from_request(
            HealRequest::new(
                HealType::Cluster,
                HealOptions {
                    recursive: true,
                    timeout: None,
                    ..Default::default()
                },
                HealPriority::Normal,
            ),
            storage.clone(),
        );
        task.execute().await.expect_err("listing page budget exhausted");
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.execution, HealExecutionOutcome::Aborted(HealAbortReason::Untraversable));
        assert_eq!(outcome.coverage, HealTraversalCoverage::Partial);
        assert_eq!(outcome.counters.processed, 1);
        assert_eq!(outcome.counters.attempt_failures, 4);
        assert_eq!(task.get_progress().await.objects_scanned, 1);
        assert_eq!(storage.heal_object_calls.lock().expect("object calls").as_slice(), ["object-a"]);
        assert_eq!(storage.bucket_heal_calls.lock().expect("bucket calls").as_slice(), ["bucket-a"]);
    }

    #[tokio::test]
    async fn listing_failure_preserves_processed_objects_and_partial_coverage() {
        let storage = Arc::new(MockStorage {
            fail_second_listing_page: true,
            ..Default::default()
        });
        let task = bucket_task(storage);
        task.execute().await.expect_err("second page cannot be traversed");
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.execution, HealExecutionOutcome::Aborted(HealAbortReason::Untraversable));
        assert_eq!(outcome.coverage, HealTraversalCoverage::Partial);
        assert_eq!(outcome.counters.processed, 1);
        assert_eq!(outcome.objects[0].identity.object, "object-a");
        assert_eq!(task.get_progress().await.objects_scanned, 1);
    }

    #[tokio::test]
    async fn cluster_preserves_cumulative_progress_across_buckets() {
        let storage = Arc::new(MockStorage {
            list_each_bucket: true,
            listed_buckets: Mutex::new(Some(vec!["bucket-a".to_string(), "bucket-b".to_string()])),
            ..Default::default()
        });
        let task = HealTask::from_request(
            HealRequest::new(
                HealType::Cluster,
                HealOptions {
                    recursive: true,
                    timeout: None,
                    ..Default::default()
                },
                HealPriority::Normal,
            ),
            storage,
        );
        task.execute().await.expect("both buckets complete");
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.counters.processed, 4);
        assert_eq!(outcome.coverage, HealTraversalCoverage::Complete);
        let progress = task.get_progress().await;
        assert_eq!((progress.objects_scanned, progress.objects_healed), (4, 4));
        assert_eq!(
            outcome
                .objects
                .iter()
                .filter(|item| item.identity.bucket == "bucket-b")
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn heal_storage_detail_survives_unverified_object_and_bucket_checks() {
        let detail = rustfs_heal_contracts::heal_channel::LEGACY_OBJECT_IDENTITY_UNVERIFIED_DETAIL;
        for bucket_scope in [false, true] {
            for scan_mode in [HealScanMode::Normal, HealScanMode::Deep] {
                let storage = Arc::new(MockStorage {
                    object_heal_detail: Some(detail.to_owned()),
                    ..Default::default()
                });
                let mut task = if bucket_scope {
                    bucket_task(storage)
                } else {
                    HealTask::from_request(HealRequest::object("bucket-a".to_owned(), "object-a".to_owned(), None), storage)
                };
                task.options.scan_mode = scan_mode;
                task.execute().await.expect("unverified processing completes");
                let outcome = task.get_outcome().await;
                assert!(outcome.counters.unknown > 0);
                assert_eq!(outcome.counters.healed, 0);
                assert!(outcome.objects.iter().all(|item| {
                    item.disposition == HealObjectDisposition::Unknown && item.detail.as_deref() == Some(detail)
                }));
            }
        }
    }

    #[tokio::test]
    async fn bucket_heal_records_matching_positive_storage_receipts() {
        let incarnation = Uuid::new_v4();
        let storage = Arc::new(MockStorage {
            heal_object_receipts: Mutex::new(HashMap::from([
                (
                    "object-a".to_string(),
                    VecDeque::from([object_receipt("object-a", None, HealObjectDisposition::Repaired, incarnation)]),
                ),
                (
                    "object-b".to_string(),
                    VecDeque::from([object_receipt("object-b", None, HealObjectDisposition::Repaired, incarnation)]),
                ),
            ])),
            bucket_incarnation_id: Mutex::new(Some(incarnation)),
            ..Default::default()
        });
        let task = bucket_task(storage);

        task.execute()
            .await
            .expect("bucket heal should record verified object receipts");

        let outcome = task.get_outcome().await;
        assert_eq!(outcome.execution, HealExecutionOutcome::Completed);
        assert_eq!(outcome.counters.healed, 2);
        assert_eq!(outcome.counters.unknown, 0);
        assert_eq!(outcome.objects.len(), 2);
        assert!(outcome.objects.iter().all(|item| {
            item.identity.bucket_incarnation_id == Some(incarnation) && item.disposition == HealObjectDisposition::Repaired
        }));
    }

    #[tokio::test]
    async fn bucket_heal_keeps_repairing_when_bucket_incarnation_is_unavailable() {
        let storage = Arc::new(MockStorage {
            heal_object_receipts: Mutex::new(HashMap::from([(
                "object-a".to_string(),
                VecDeque::from([object_receipt(
                    "object-a",
                    None,
                    HealObjectDisposition::Repaired,
                    Uuid::new_v4(),
                )]),
            )])),
            bucket_incarnation_unavailable: Mutex::new(true),
            ..Default::default()
        });
        let task = bucket_task(storage.clone());

        task.execute()
            .await
            .expect("bucket heal should continue when only proof ownership is unavailable");

        let outcome = task.get_outcome().await;
        assert_eq!(outcome.execution, HealExecutionOutcome::Completed);
        assert_eq!(outcome.counters.healed, 0);
        assert_eq!(outcome.counters.unknown, 2);
        assert!(
            outcome
                .objects
                .iter()
                .all(|item| item.disposition == HealObjectDisposition::Unknown)
        );
        assert_eq!(storage.healed_objects.lock().expect("healed objects").len(), 2);
    }

    #[tokio::test]
    async fn bucket_cancellation_after_storage_success_keeps_typed_cancelled_responsibility() {
        let incarnation = Uuid::new_v4();
        let storage = Arc::new(MockStorage {
            heal_object_receipts: Mutex::new(HashMap::from([(
                "object-a".to_string(),
                VecDeque::from([object_receipt("object-a", None, HealObjectDisposition::Repaired, incarnation)]),
            )])),
            bucket_incarnation_id: Mutex::new(Some(incarnation)),
            ..Default::default()
        });
        let task = Arc::new(bucket_task(storage.clone()));
        let hook = Arc::new(OutcomeFinishTestHook {
            task_id: task.id.clone(),
            reached: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        *STORAGE_RECEIPT_TEST_HOOK.lock().await = Some(hook.clone());
        let runner = {
            let task = task.clone();
            tokio::spawn(async move { task.execute().await })
        };
        tokio::time::timeout(Duration::from_secs(10), hook.reached.notified())
            .await
            .expect("storage success must reach the receipt boundary");
        assert_eq!(storage.healed_objects.lock().expect("storage mutations").as_slice(), ["object-a"]);
        task.cancel().await.expect("cancel before receipt recording");
        hook.release.notify_one();
        let result = tokio::time::timeout(Duration::from_secs(10), runner)
            .await
            .expect("cancelled worker must stop")
            .expect("worker must not panic");
        STORAGE_RECEIPT_TEST_HOOK.lock().await.take();
        assert!(matches!(result, Err(Error::TaskCancelled)));
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.execution, HealExecutionOutcome::Aborted(HealAbortReason::Cancelled));
        assert_eq!(outcome.coverage, HealTraversalCoverage::Partial);
        assert_eq!(outcome.counters.processed, 1);
        assert_eq!(outcome.counters.healed, 0);
        assert_eq!(outcome.counters.unchanged, 0);
        assert_eq!(outcome.counters.unknown, 0);
        assert_eq!(outcome.counters.skipped, 1);
        assert_eq!(outcome.objects.len(), 1);
        assert_eq!(outcome.objects[0].identity.object, "object-a");
        assert_eq!(outcome.objects[0].disposition, HealObjectDisposition::Cancelled);
    }

    #[tokio::test]
    async fn bucket_heal_rejects_stale_receipts_without_double_recording() {
        let expected_incarnation = Uuid::new_v4();
        let storage = Arc::new(MockStorage {
            heal_object_receipts: Mutex::new(HashMap::from([
                (
                    "object-a".to_string(),
                    VecDeque::from([object_receipt(
                        "object-a",
                        None,
                        HealObjectDisposition::Repaired,
                        Uuid::new_v4(),
                    )]),
                ),
                (
                    "object-b".to_string(),
                    VecDeque::from([object_receipt(
                        "object-b",
                        None,
                        HealObjectDisposition::Repaired,
                        expected_incarnation,
                    )]),
                ),
            ])),
            bucket_incarnation_id: Mutex::new(Some(expected_incarnation)),
            ..Default::default()
        });
        let task = bucket_task(storage);

        task.execute()
            .await
            .expect("stale bucket receipt should not fail the legacy heal");

        let outcome = task.get_outcome().await;
        assert_eq!(outcome.execution, HealExecutionOutcome::Completed);
        assert_eq!(outcome.counters.healed, 1);
        assert_eq!(outcome.counters.unknown, 1);
        assert_eq!(outcome.objects.len(), 2);
        let object_a = outcome
            .objects
            .iter()
            .find(|item| item.identity.object == "object-a")
            .expect("stale receipt object outcome");
        assert_eq!(object_a.disposition, HealObjectDisposition::Unknown);
        let object_b = outcome
            .objects
            .iter()
            .find(|item| item.identity.object == "object-b")
            .expect("matching receipt object outcome");
        assert_eq!(object_b.disposition, HealObjectDisposition::Repaired);
        assert_eq!(object_b.identity.bucket_incarnation_id, Some(expected_incarnation));
    }

    #[tokio::test(start_paused = true)]
    async fn exhausted_object_does_not_abort_other_objects_or_erase_counts() {
        let storage = Arc::new(MockStorage::default());
        storage.heal_object_outcomes.lock().expect("outcomes").insert(
            "object-a".to_string(),
            (0..4).map(|_| MockHealObjectOutcome::RetryableReadQuorum).collect(),
        );
        let task = bucket_task(storage.clone());
        task.execute().await.expect_err("legacy adapter retains batch failure");
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.execution, HealExecutionOutcome::CompletedWithErrors);
        assert_eq!(outcome.coverage, HealTraversalCoverage::Complete);
        assert_eq!((outcome.counters.processed, outcome.counters.failed, outcome.counters.unknown), (2, 1, 1));
        assert_eq!(outcome.counters.attempt_failures, 4);
        let failed = outcome
            .objects
            .iter()
            .find(|item| item.identity.object == "object-a")
            .expect("failed object");
        assert_eq!(failed.disposition, HealObjectDisposition::Failed(HealFailureClass::RetryExhausted));
        let object_b_calls = {
            let calls = storage.heal_object_calls.lock().expect("calls");
            calls.iter().filter(|object| object.as_str() == "object-b").count()
        };
        assert_eq!(object_b_calls, 1);
        let progress = task.get_progress().await;
        assert_eq!((progress.objects_scanned, progress.objects_healed, progress.objects_failed), (2, 1, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn admin_cluster_lock_timeout_exhaustion_keeps_progress_and_retry_outcome() {
        let storage = Arc::new(MockStorage {
            bucket_incarnation_id: Mutex::new(Some(Uuid::new_v4())),
            ..Default::default()
        });
        storage.heal_object_outcomes.lock().expect("outcomes").insert(
            "object-a".to_string(),
            (0..4).map(|_| MockHealObjectOutcome::RetryableLockTimeout).collect(),
        );
        let mut request = HealRequest::new(
            HealType::Cluster,
            HealOptions {
                recursive: true,
                timeout: None,
                ..Default::default()
            },
            HealPriority::Normal,
        );
        request.source = HealRequestSource::Admin;
        let task = HealTask::from_request(request, storage.clone());

        let err = task
            .execute()
            .await
            .expect_err("legacy adapter still returns the batch failure detail");
        assert!(
            err.to_string()
                .contains("Lock error: Lock acquisition timeout for resource 'object-a' after 5s"),
            "lock timeout must remain actionable in the retained failure detail: {err}"
        );

        let outcome = task.get_outcome().await;
        assert_eq!(outcome.execution, HealExecutionOutcome::CompletedWithErrors);
        assert_eq!(outcome.coverage, HealTraversalCoverage::Complete);
        assert_eq!(
            (
                outcome.counters.processed,
                outcome.counters.failed,
                outcome.counters.unknown,
                outcome.counters.attempt_failures
            ),
            (2, 1, 1, 4)
        );
        let failed = outcome
            .objects
            .iter()
            .find(|item| item.identity.object == "object-a")
            .expect("lock-contended object outcome");
        assert_eq!(failed.disposition, HealObjectDisposition::Failed(HealFailureClass::RetryExhausted));
        assert!(
            failed
                .detail
                .as_deref()
                .is_some_and(|detail| detail.contains("Lock error: Lock acquisition timeout for resource 'object-a' after 5s")),
            "exhausted lock detail stays observable"
        );

        let progress = task.get_progress().await;
        assert_eq!((progress.objects_scanned, progress.objects_healed, progress.objects_failed), (2, 1, 1));
        let (legacy_summary, legacy_detail) = outcome.legacy_status("finished", None);
        assert_eq!(legacy_summary, "stopped");
        assert_eq!(
            legacy_detail.as_deref(),
            Some(
                "heal traversal completed with errors: 1 failed objects; first failed object bucket-a/object-a (retry_exhausted): Storage error: Lock error: Lock acquisition timeout for resource 'object-a' after 5s"
            )
        );
        assert_eq!(
            storage.heal_object_calls.lock().expect("object calls").as_slice(),
            ["object-a", "object-b", "object-a", "object-a", "object-a"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn retry_success_counts_one_terminal_outcome() {
        let storage = Arc::new(MockStorage::default());
        storage
            .heal_object_outcomes
            .lock()
            .expect("outcomes")
            .insert("object-a".to_string(), VecDeque::from([MockHealObjectOutcome::RetryableReadQuorum]));
        let task = bucket_task(storage);
        task.execute().await.expect("retry should recover");
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.execution, HealExecutionOutcome::Completed);
        assert_eq!(outcome.counters.processed, 2);
        assert_eq!(outcome.counters.failed, 0);
        assert_eq!(outcome.counters.attempt_failures, 1);
        assert_eq!(
            outcome
                .objects
                .iter()
                .filter(|item| item.identity.object == "object-a")
                .count(),
            1
        );
        assert_eq!(
            outcome.counters.processed,
            outcome.counters.healed + outcome.counters.unchanged + outcome.counters.skipped + outcome.counters.failed
        );
    }

    #[tokio::test(start_paused = true)]
    async fn faulty_storage_disks_recover_or_exhaust_without_losing_objects() {
        for remote in [false, true] {
            for failures in [1, 4] {
                let incarnation = Uuid::new_v4();
                let storage = Arc::new(MockStorage {
                    bucket_incarnation_id: Mutex::new(Some(incarnation)),
                    heal_object_receipts: Mutex::new(HashMap::from([
                        (
                            "object-a".to_string(),
                            VecDeque::from([object_receipt("object-a", None, HealObjectDisposition::Repaired, incarnation)]),
                        ),
                        (
                            "object-b".to_string(),
                            VecDeque::from([object_receipt("object-b", None, HealObjectDisposition::Repaired, incarnation)]),
                        ),
                    ])),
                    ..Default::default()
                });
                storage.heal_object_outcomes.lock().expect("outcomes").insert(
                    "object-a".to_string(),
                    (0..failures)
                        .map(|_| MockHealObjectOutcome::FaultyStorageDisk(remote))
                        .collect(),
                );
                let task = bucket_task(storage.clone());
                let result = task.execute().await;
                let outcome = task.get_outcome().await;
                assert_eq!(outcome.coverage, HealTraversalCoverage::Complete);
                assert_eq!(outcome.counters.processed, 2);
                assert_eq!(outcome.counters.attempt_failures, failures);
                assert_eq!(outcome.counters.unknown, 0);
                let object = outcome
                    .objects
                    .iter()
                    .find(|item| item.identity.object == "object-a")
                    .expect("object outcome");
                if failures == 1 {
                    result.expect("faulty disk recovered within retry budget");
                    assert_eq!(outcome.execution, HealExecutionOutcome::Completed);
                    assert_eq!((outcome.counters.healed, outcome.counters.failed), (2, 0));
                    assert_eq!(object.disposition, HealObjectDisposition::Repaired);
                } else {
                    result.expect_err("persistent faulty disk must fail");
                    assert_eq!(outcome.execution, HealExecutionOutcome::CompletedWithErrors);
                    assert_eq!((outcome.counters.healed, outcome.counters.failed), (1, 1));
                    assert_eq!(object.disposition, HealObjectDisposition::Failed(HealFailureClass::RetryExhausted));
                }
                let calls = storage.heal_object_calls.lock().expect("calls");
                assert_eq!(
                    calls.iter().filter(|name| name.as_str() == "object-a").count(),
                    if failures == 1 { 2 } else { 4 }
                );
                assert_eq!(calls.iter().filter(|name| name.as_str() == "object-b").count(), 1);
            }
        }
    }

    #[tokio::test]
    async fn mixed_grace_and_legacy_success_keep_distinct_dispositions() {
        let storage = Arc::new(MockStorage::default());
        storage
            .heal_object_outcomes
            .lock()
            .expect("outcomes")
            .insert("object-a".to_string(), VecDeque::from([MockHealObjectOutcome::DanglingGraceDeferred]));
        let task = bucket_task(storage);
        task.execute().await.expect("grace permits traversal completion");
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.coverage, HealTraversalCoverage::Complete);
        assert_eq!(outcome.counters.processed, 2);
        assert_eq!(outcome.counters.healed, 0, "legacy result is not a repair receipt");
        assert!(matches!(
            outcome.objects[0].disposition,
            HealObjectDisposition::Deferred {
                reason: HealDeferredReason::DanglingDeleteGrace,
                ..
            }
        ));
        assert_eq!(outcome.objects[1].disposition, HealObjectDisposition::Unknown);
        assert!(
            outcome
                .objects
                .iter()
                .all(|item| item.identity.bucket_incarnation_id.is_none())
        );
        assert_eq!(
            task.get_progress().await.objects_healed,
            1,
            "legacy display count remains distinct from proof"
        );
    }

    #[tokio::test]
    async fn mixed_grace_and_repaired_receipt_transfer_only_repaired_responsibility() {
        let incarnation = Uuid::new_v4();
        let storage = Arc::new(MockStorage {
            heal_object_outcomes: Mutex::new(HashMap::from([(
                "object-a".to_string(),
                VecDeque::from([MockHealObjectOutcome::DanglingGraceDeferred]),
            )])),
            heal_object_receipts: Mutex::new(HashMap::from([(
                "object-b".to_string(),
                VecDeque::from([object_receipt("object-b", None, HealObjectDisposition::Repaired, incarnation)]),
            )])),
            bucket_incarnation_id: Mutex::new(Some(incarnation)),
            ..Default::default()
        });
        let task = bucket_task(storage);

        task.execute()
            .await
            .expect("mixed grace and repaired receipt should complete");

        let outcome = task.get_outcome().await;
        assert_eq!(outcome.coverage, HealTraversalCoverage::Complete);
        assert_eq!(outcome.counters.processed, 2);
        assert_eq!(outcome.counters.healed, 1);
        assert_eq!(outcome.counters.skipped, 1);
        let deferred = outcome
            .objects
            .iter()
            .find(|item| item.identity.object == "object-a")
            .expect("grace object should remain recorded");
        assert!(matches!(
            deferred.disposition,
            HealObjectDisposition::Deferred {
                reason: HealDeferredReason::DanglingDeleteGrace,
                ..
            }
        ));
        assert_ne!(deferred.disposition, HealObjectDisposition::Repaired);
        let repaired = outcome
            .objects
            .iter()
            .find(|item| item.identity.object == "object-b")
            .expect("receipt-backed object should be recorded");
        assert_eq!(repaired.identity.bucket_incarnation_id, Some(incarnation));
        assert_eq!(repaired.disposition, HealObjectDisposition::Repaired);
    }

    #[tokio::test]
    async fn bucket_heal_records_matching_positive_storage_receipt() {
        let incarnation = Uuid::new_v4();
        let storage = Arc::new(MockStorage {
            heal_object_receipts: Mutex::new(HashMap::from([(
                "object-a".to_string(),
                VecDeque::from([object_receipt("object-a", None, HealObjectDisposition::Repaired, incarnation)]),
            )])),
            bucket_incarnation_id: Mutex::new(Some(incarnation)),
            ..Default::default()
        });
        let task = bucket_task(storage);

        task.execute().await.expect("bucket heal should complete");

        let outcome = task.get_outcome().await;
        assert_eq!(outcome.counters.processed, 2);
        assert_eq!(outcome.counters.healed, 1);
        assert_eq!(outcome.counters.unknown, 1);
        assert_eq!(
            outcome
                .objects
                .iter()
                .filter(|item| item.identity.object == "object-a")
                .count(),
            1
        );
        let repaired = outcome
            .objects
            .iter()
            .find(|item| item.identity.object == "object-a")
            .expect("receipt-backed bucket object should be recorded");
        assert_eq!(repaired.identity.bucket_incarnation_id, Some(incarnation));
        assert_eq!(repaired.disposition, HealObjectDisposition::Repaired);
        let legacy = outcome
            .objects
            .iter()
            .find(|item| item.identity.object == "object-b")
            .expect("legacy bucket object should still be recorded");
        assert_eq!(legacy.disposition, HealObjectDisposition::Unknown);
    }

    #[tokio::test]
    async fn retired_marker_is_deferred_for_bucket_and_single_object_tasks() {
        let storage = Arc::new(MockStorage::default());
        storage
            .heal_object_outcomes
            .lock()
            .unwrap()
            .insert("object-a".into(), VecDeque::from([MockHealObjectOutcome::RetiredMarkerDeferred]));
        let bucket = bucket_task(storage);
        let object = HealTask::from_request(
            HealRequest::object("bucket-a".into(), "marker.bin".into(), Some(Uuid::new_v4().to_string())),
            Arc::new(MockStorage {
                heal_object_outcome: Mutex::new(Some(MockHealObjectOutcome::RetiredMarkerDeferred)),
                ..Default::default()
            }),
        );
        for task in [&bucket, &object] {
            task.execute().await.expect("unproven marker permits traversal completion");
            let outcome = task.get_outcome().await;
            assert_eq!(outcome.counters.failed, 0);
            assert_eq!(outcome.counters.healed, 0);
            let deferred = outcome
                .objects
                .iter()
                .find(|item| {
                    matches!(
                        item.disposition,
                        HealObjectDisposition::Deferred {
                            reason: HealDeferredReason::RetiredMarkerProof,
                            ..
                        }
                    )
                })
                .expect("typed deferral");
            assert!(
                deferred
                    .detail
                    .as_ref()
                    .is_some_and(|detail| detail.contains("no committed retirement record"))
            );
        }
    }

    #[tokio::test]
    async fn grace_single_object_is_completed_but_deferred() {
        let storage = Arc::new(MockStorage {
            heal_object_outcome: Mutex::new(Some(MockHealObjectOutcome::DanglingGraceDeferred)),
            ..Default::default()
        });
        let task = HealTask::from_request(HealRequest::object("bucket-a".to_string(), "recent.txt".to_string(), None), storage);
        task.execute().await.expect("grace is deferred");
        let outcome = task.get_outcome().await;
        assert_eq!(task.get_status().await, HealTaskStatus::Completed);
        assert_eq!(outcome.counters.processed, 1);
        assert!(matches!(
            outcome.objects[0].disposition,
            HealObjectDisposition::Deferred {
                reason: HealDeferredReason::DanglingDeleteGrace,
                ..
            }
        ));
        assert_eq!(outcome.counters.attempt_failures, 1);
    }

    #[tokio::test]
    async fn dry_run_and_transient_existence_do_not_prove_repair() {
        for transient in [false, true] {
            let storage = Arc::new(MockStorage::default());
            if transient {
                storage
                    .object_exists_by_name
                    .lock()
                    .expect("existence fixture")
                    .insert("object".to_string(), MockObjectExists::TransientSkip("retry later"));
            } else {
                let incarnation = Uuid::new_v4();
                *storage.bucket_incarnation_id.lock().expect("bucket incarnation") = Some(incarnation);
                storage.heal_object_receipts.lock().expect("receipt fixture").insert(
                    "object".to_string(),
                    VecDeque::from([object_receipt(
                        "object",
                        None,
                        HealObjectDisposition::VerifiedHealthy,
                        incarnation,
                    )]),
                );
            }
            let mut request = HealRequest::object("bucket-a".to_string(), "object".to_string(), None);
            request.options.dry_run = !transient;
            let task = HealTask::from_request(request, storage);
            task.execute().await.expect("observation may complete");
            let outcome = task.get_outcome().await;
            assert_eq!(outcome.counters.healed, 0);
            if transient {
                assert!(matches!(
                    outcome.objects[0].disposition,
                    HealObjectDisposition::Deferred {
                        reason: HealDeferredReason::TransientExistenceCheck,
                        ..
                    }
                ));
            } else {
                assert_eq!(outcome.objects[0].disposition, HealObjectDisposition::DryRunObserved);
            }
        }
    }

    #[tokio::test]
    async fn untraversable_bucket_does_not_claim_complete_cluster_coverage() {
        let storage = Arc::new(MockStorage {
            listed_buckets: Mutex::new(Some(vec!["bucket-a".to_string(), "bucket-b".to_string()])),
            bucket_heal_errors: Mutex::new(HashMap::from([(
                "bucket-a".to_string(),
                VecDeque::from([Error::other("metadata unavailable")]),
            )])),
            ..Default::default()
        });
        let task = HealTask::from_request(
            HealRequest::new(
                HealType::Cluster,
                HealOptions {
                    recursive: true,
                    timeout: None,
                    ..Default::default()
                },
                HealPriority::Normal,
            ),
            storage.clone(),
        );
        task.execute().await.expect_err("structural bucket error");
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.execution, HealExecutionOutcome::Aborted(HealAbortReason::Untraversable));
        assert_eq!(outcome.coverage, HealTraversalCoverage::Partial);
        assert_eq!(
            storage.bucket_heal_calls.lock().expect("bucket calls").as_slice(),
            ["bucket-a", "bucket-b"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cluster_bucket_write_quorum_retries_preserve_budget_and_truthful_coverage() {
        for (failures, succeeds) in [(1, true), (4, false)] {
            let storage = Arc::new(MockStorage {
                listed_buckets: Mutex::new(Some(vec!["bucket-a".to_string(), "bucket-b".to_string()])),
                typed_bucket_heal_errors: Mutex::new(HashMap::from([(
                    "bucket-a".to_string(),
                    (0..failures)
                        .map(|_| Error::Storage(EcstoreError::ErasureWriteQuorum))
                        .collect(),
                )])),
                ..Default::default()
            });
            let task = HealTask::from_request(
                HealRequest::new(
                    HealType::Cluster,
                    HealOptions {
                        recursive: true,
                        timeout: None,
                        ..Default::default()
                    },
                    HealPriority::Normal,
                ),
                storage.clone(),
            );
            let result = task.execute().await;
            assert_eq!(
                result.is_ok(),
                succeeds,
                "original cluster task must honor its bounded bucket retry budget"
            );
            let outcome = task.get_outcome().await;
            if succeeds {
                assert_eq!(outcome.execution, HealExecutionOutcome::Completed);
                assert_eq!(outcome.coverage, HealTraversalCoverage::Complete);
            } else {
                assert_eq!(outcome.execution, HealExecutionOutcome::Aborted(HealAbortReason::Untraversable));
                assert_eq!(outcome.coverage, HealTraversalCoverage::Partial);
                let failure = task.take_batch_failure().await.expect("exhausted bucket retains its failure");
                assert_eq!((failure.failed, failure.retryable, failure.permanent), (1, 1, 0));
            }
            let calls = storage.bucket_heal_calls.lock().expect("original bucket calls");
            assert_eq!(
                calls.iter().filter(|bucket| bucket.as_str() == "bucket-a").count(),
                if succeeds { 2 } else { 4 }
            );
            assert_eq!(calls.last().map(String::as_str), Some("bucket-b"), "later buckets must still be visited");
        }
    }

    #[tokio::test]
    async fn bucket_prepass_preserves_typed_quorum_and_terminal_access_denial() {
        for error in [
            Error::Storage(EcstoreError::ErasureWriteQuorum),
            Error::Disk(DiskError::FileAccessDenied),
        ] {
            let retryable = error.is_recoverable_heal();
            let storage = Arc::new(MockStorage {
                typed_bucket_heal_errors: Mutex::new(HashMap::from([("bucket-a".to_string(), VecDeque::from([error]))])),
                ..Default::default()
            });
            let task = bucket_task(storage.clone());
            let observed = task
                .heal_bucket("bucket-a")
                .await
                .expect_err("bucket prepass must retain the storage error");
            assert!(matches!(
                observed,
                Error::Storage(EcstoreError::ErasureWriteQuorum) | Error::Disk(DiskError::FileAccessDenied)
            ));
            assert_eq!(observed.is_recoverable_heal(), retryable);
            assert_eq!(storage.bucket_heal_calls.lock().expect("bucket calls").as_slice(), ["bucket-a"]);
            assert!(
                storage.heal_object_calls.lock().expect("object calls").is_empty(),
                "failed prepass must not heal objects"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_and_deadline_leave_partial_coverage() {
        for cancel in [false, true] {
            let storage = Arc::new(MockStorage {
                block_heal_object: Mutex::new(true),
                ..Default::default()
            });
            let mut request = HealRequest::object("bucket-a".to_string(), "object".to_string(), None);
            request.options.timeout = Some(Duration::from_secs(1));
            let task = HealTask::from_request(request, storage);
            if cancel {
                task.cancel().await.expect("cancel request");
            }
            task.execute().await.expect_err("control interruption");
            let outcome = task.get_outcome().await;
            assert_eq!(outcome.coverage, HealTraversalCoverage::Partial);
            assert_eq!(
                outcome.execution,
                HealExecutionOutcome::Aborted(if cancel {
                    HealAbortReason::Cancelled
                } else {
                    HealAbortReason::Deadline
                })
            );
        }
    }

    #[tokio::test]
    async fn decode_keeps_the_requested_pool_and_set() {
        let storage = Arc::new(MockStorage::default());
        let mut request = HealRequest::ec_decode("bucket-a".to_string(), "object".to_string(), Some("version-a".to_string()));
        request.options.pool_index = Some(2);
        request.options.set_index = Some(3);
        let task = HealTask::from_request(request, storage.clone());
        task.execute().await.expect("decode fixture");
        let pool_and_set = {
            let options = storage.object_heal_opts.lock().expect("storage options");
            (options[0].pool, options[0].set)
        };
        assert_eq!(pool_and_set, (Some(2), Some(3)));
        let outcome = task.get_outcome().await;
        let identity = &outcome.objects[0].identity;
        assert_eq!((identity.pool_index, identity.set_index), (Some(2), Some(3)));
        assert_eq!(identity.version_id.as_deref(), Some("version-a"));
        assert_eq!(outcome.objects[0].disposition, HealObjectDisposition::Unknown);
    }
}
use crate::heal::storage::{HealListItem, HealObjectInfo};
use rustfs_common::trace_bus::{TraceEvent, TraceFunc, TraceKind, TraceSubscription, TraceVal, subscribe_trace_events};
use rustfs_madmin::heal_commands::{HealDriveInfo, HealResultItem, Infos};
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use tempfile::TempDir;

use super::super::storage_api::status::BucketInfo;
use crate::heal::progress::{HealProgressState, aggregate_heal_progress};

#[tokio::test]
async fn retry_request_carries_remaining_timeout_budget() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage::default());
    let mut request = HealRequest::bucket("bucket".to_string());
    request.options.timeout = Some(Duration::from_secs(100));
    let task = HealTask::from_request(request, storage.clone());
    *task.task_start_instant.write().await = Some(task.runtime().now_instant() - Duration::from_secs(40));

    let retry = task
        .retry_request_with_remaining_timeout()
        .await
        .expect("first retry should retain the unused timeout budget");
    let first_remaining = retry.options.timeout.expect("configured timeout should remain present");
    assert!(first_remaining <= Duration::from_secs(60));
    assert!(first_remaining > Duration::from_secs(59));

    let retry_task = HealTask::from_request(retry, storage);
    *retry_task.task_start_instant.write().await = Some(retry_task.runtime().now_instant() - Duration::from_secs(20));
    let second_retry = retry_task
        .retry_request_with_remaining_timeout()
        .await
        .expect("second retry should retain only the unused aggregate budget");
    let second_remaining = second_retry
        .options
        .timeout
        .expect("configured timeout should remain present");
    assert!(second_remaining <= Duration::from_secs(40));
    assert!(second_remaining > Duration::from_secs(39));
}

#[test]
fn format_result_requires_every_requested_target_to_be_ok() {
    let result = HealResultItem {
        after: Infos {
            drives: vec![
                HealDriveInfo {
                    endpoint: "disk-a".to_string(),
                    state: "ok".to_string(),
                    ..Default::default()
                },
                HealDriveInfo {
                    endpoint: "disk-b".to_string(),
                    state: "missing".to_string(),
                    ..Default::default()
                },
            ],
        },
        ..Default::default()
    };

    assert!(target_outcomes_complete(&result, &["disk-a".to_string()]));
    assert!(!target_outcomes_complete(&result, &["disk-a".to_string(), "disk-b".to_string()]));
    assert!(!target_outcomes_complete(&result, &["disk-c".to_string()]));
}

#[tokio::test]
async fn automatic_replacement_uses_target_scoped_format() {
    let temp = TempDir::new().expect("temporary resume disk directory should be created");
    let disk = make_resume_disk(&temp).await;
    let storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(Uuid::from_u128(1))),
        replacement_target_identities_ready: Mutex::new(true),
        resume_disk: Mutex::new(Some(disk.clone())),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: Vec::new(),
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            pool_index: Some(0),
            set_index: Some(0),
            ..Default::default()
        },
        HealPriority::Low,
    );
    request.source = HealRequestSource::AutoHeal;
    request.heal_endpoints = vec!["replacement-a".to_string()];
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect_err("the mock has no local replacement marker target");

    assert_eq!(
        *storage.global_format_calls.lock().unwrap(),
        0,
        "automatic replacement must not call global format"
    );
    assert_eq!(
        storage.replacement_format_calls.lock().unwrap().as_slice(),
        &[(0, 0, vec!["replacement-a".to_string()])],
        "automatic replacement must pass the exact pool, set, and target"
    );
    let state = ResumeManager::load_replacement_intent(disk, &task.id)
        .await
        .expect("failed replacement must retain its durable responsibility")
        .get_state()
        .await;
    assert!(
        state.error_message.as_deref().is_some_and(|error| error.contains("marker")),
        "marker admission failure must persist the error rather than leave a running replacement"
    );
    assert_ne!(state.replacement_phase, crate::heal::resume::ReplacementPhase::Rebuilding);
}

fn directory_backed_replacement_request() -> HealRequest {
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: Vec::new(),
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            pool_index: Some(0),
            set_index: Some(0),
            ..Default::default()
        },
        HealPriority::Low,
    );
    request.source = HealRequestSource::AutoHeal;
    request.heal_endpoints = vec!["/data/disk0".to_string()];
    request
}

#[tokio::test]
async fn directory_backed_replacement_falls_back_to_set_format_when_disk_checks_are_bypassed() {
    temp_env::async_with_vars(
        [
            (rustfs_config::ENV_UNSAFE_BYPASS_DISK_CHECK, Some("true")),
            (rustfs_config::ENV_MINIO_CI, None::<&str>),
        ],
        async {
            let storage = Arc::new(MockStorage {
                replacement_target_identities_ready: Mutex::new(false),
                global_format_ok_endpoints: Mutex::new(vec!["/data/disk0".to_string()]),
                ..Default::default()
            });
            let task = HealTask::from_request(directory_backed_replacement_request(), storage.clone());

            // The mock has no local disk behind "/data/disk0", so the run stops at
            // the healing-marker step that follows the format stage, exactly like
            // `automatic_replacement_uses_target_scoped_format`. The assertions
            // below pin which format path ran before that point.
            let err = task.execute().await.expect_err("the mock has no local healing marker target");
            assert!(
                err.to_string().contains("healing marker target is unavailable"),
                "the fallback must reach the post-format marker step, got: {err}"
            );

            assert_eq!(
                *storage.global_format_calls.lock().unwrap(),
                1,
                "the fallback must run exactly one set-wide format heal"
            );
            assert!(
                storage.replacement_format_calls.lock().unwrap().is_empty(),
                "the fallback must not run the target-scoped replacement format"
            );
        },
    )
    .await;
}

#[tokio::test]
async fn directory_backed_replacement_stays_fail_closed_without_disk_check_bypass() {
    temp_env::async_with_vars(
        [
            (rustfs_config::ENV_UNSAFE_BYPASS_DISK_CHECK, None::<&str>),
            (rustfs_config::ENV_MINIO_CI, None::<&str>),
        ],
        async {
            let storage = Arc::new(MockStorage {
                replacement_target_identities_ready: Mutex::new(false),
                ..Default::default()
            });
            let task = HealTask::from_request(directory_backed_replacement_request(), storage.clone());

            task.execute()
                .await
                .expect_err("an inadmissible replacement target must keep failing closed");

            assert_eq!(
                *storage.global_format_calls.lock().unwrap(),
                0,
                "fail-closed admission must not format the set"
            );
            assert!(
                storage.replacement_format_calls.lock().unwrap().is_empty(),
                "fail-closed admission must not format the target"
            );
        },
    )
    .await;
}

#[tokio::test]
async fn automatic_replacement_persists_intent_before_format() {
    let storage = Arc::new(MockStorage {
        replacement_target_identities_ready: Mutex::new(true),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket-a".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            pool_index: Some(0),
            set_index: Some(0),
            ..HealOptions::default()
        },
        HealPriority::Low,
    );
    request.source = HealRequestSource::AutoHeal;
    request.heal_endpoints = vec!["replacement-a".to_string()];

    HealTask::from_request(request, storage.clone())
        .execute()
        .await
        .expect_err("intent persistence needs a healthy non-target disk");

    assert!(
        storage.replacement_format_calls.lock().unwrap().is_empty(),
        "format must not start before the durable replacement intent exists"
    );
}

#[tokio::test]
async fn recovered_replacement_never_uses_a_fresh_resume_disk() {
    let storage = Arc::new(MockStorage {
        replacement_target_identities_ready: Mutex::new(true),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket-a".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            pool_index: Some(0),
            set_index: Some(0),
            ..HealOptions::default()
        },
        HealPriority::Low,
    );
    request.source = HealRequestSource::AutoHeal;
    request.heal_endpoints = vec!["replacement-a".to_string()];

    let error = HealTask::from_replacement_recovery_request(request, storage.clone(), Some("survivor-a".to_string()))
        .execute()
        .await
        .expect_err("a durable recovery must not fall back to another resume disk");

    assert!(error.to_string().contains("resume anchor is unavailable"));
    assert!(
        storage.replacement_format_calls.lock().unwrap().is_empty(),
        "an unavailable durable anchor must block formatting before any write"
    );
    assert!(!*storage.listed.lock().unwrap(), "an unavailable durable anchor must not list buckets");
}

#[tokio::test]
async fn automatic_replacement_does_not_format_a_mount_outside_its_execution_lease() {
    let temp = TempDir::new().expect("resume disk directory");
    let disk = make_resume_disk(&temp).await;
    let leased = replacement_identity("replacement-a", "device-a", "mount-a");
    let remounted = replacement_identity("replacement-a", "device-a", "mount-b");
    let storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(Uuid::from_u128(1))),
        replacement_target_identities_ready: Mutex::new(true),
        replacement_target_identity_sequences: Mutex::new(VecDeque::from([vec![remounted.clone()], vec![remounted]])),
        replacement_execution_fixture: Mutex::new(Some(crate::heal::storage::ReplacementExecution::for_test(
            Vec::new(),
            vec![leased.clone()],
        ))),
        resume_disk: Mutex::new(Some(disk.clone())),
        ..Default::default()
    });
    let mut request = directory_backed_replacement_request();
    request.heal_endpoints = vec!["replacement-a".to_string()];
    let task = HealTask::from_request(request, storage.clone());

    let error = task.execute().await.expect_err("a remount must be rejected before format");
    assert!(error.to_string().contains("changed during format"), "{error}");
    assert!(storage.replacement_format_calls.lock().unwrap().is_empty());

    let state = ResumeManager::load_replacement_intent(disk, &task.id)
        .await
        .expect("durable intent should identify the leased target")
        .get_state()
        .await;
    assert_eq!(state.replacement_phase, ReplacementPhase::Intent);
    assert_eq!(state.replacement_target_identities, vec![leased]);
}

#[tokio::test]
async fn automatic_replacement_rejects_a_new_identity_after_format() {
    let temp = TempDir::new().expect("temporary resume disk directory should be created");
    let disk = make_resume_disk(&temp).await;
    let first_identity = replacement_identity("replacement-a", "device-a", "filesystem-a");
    let second_identity = replacement_identity("replacement-a", "device-b", "filesystem-b");
    let storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(Uuid::from_u128(1))),
        replacement_target_identities_ready: Mutex::new(true),
        replacement_target_identity_sequences: Mutex::new(VecDeque::from([vec![first_identity.clone()], vec![second_identity]])),
        resume_disk: Mutex::new(Some(disk.clone())),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket-a".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            pool_index: Some(0),
            set_index: Some(0),
            ..HealOptions::default()
        },
        HealPriority::Low,
    );
    request.source = HealRequestSource::AutoHeal;
    request.heal_endpoints = vec!["replacement-a".to_string()];
    let task = HealTask::from_request(request, storage.clone());

    let error = task
        .execute()
        .await
        .expect_err("a remounted target after format must fail closed");

    assert!(error.to_string().contains("changed after format"));
    assert_eq!(storage.replacement_format_calls.lock().unwrap().len(), 1);
    assert!(storage.bucket_heal_calls.lock().unwrap().is_empty());
    assert!(storage.heal_object_calls.lock().unwrap().is_empty());

    let state = ResumeManager::load_replacement_intent(disk, &task.id)
        .await
        .expect("durable replacement intent should remain available")
        .get_state()
        .await;
    assert_eq!(state.replacement_phase, crate::heal::resume::ReplacementPhase::Intent);
    assert_eq!(state.replacement_target_identities, vec![first_identity]);
}

#[tokio::test]
async fn automatic_replacement_reuses_an_existing_non_target_resume_anchor() {
    let temp = TempDir::new().expect("temporary resume disk directory should be created");
    let anchor = make_resume_disk(&temp).await;
    let task_id = crate::heal::resume::ResumeUtils::generate_task_id();
    let identity = ReplacementTargetIdentity {
        endpoint: "replacement-a".to_string(),
        canonical_path: "/replacement/replacement-a".to_string(),
        physical_device_ids: vec!["replacement-a".to_string()],
        filesystem_identity: "identity-replacement-a".to_string(),
    };
    ResumeManager::new_replacement_intent(
        anchor.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket-a".to_string()],
        vec!["replacement-a".to_string()],
        vec![identity],
    )
    .await
    .expect("existing intent should be stored on the non-target anchor");
    let storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(Uuid::from_u128(1))),
        replacement_target_identities_ready: Mutex::new(true),
        replacement_resume_disk: Mutex::new(Some(anchor.clone())),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket-a".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            pool_index: Some(0),
            set_index: Some(0),
            ..HealOptions::default()
        },
        HealPriority::Low,
    );
    request.id = task_id.clone();
    request.source = HealRequestSource::AutoHeal;
    request.heal_endpoints = vec!["replacement-a".to_string()];

    HealTask::from_request(request, storage.clone())
        .execute()
        .await
        .expect_err("the test has no mounted marker target after format");

    assert_eq!(
        storage.replacement_format_calls.lock().unwrap().len(),
        1,
        "an existing non-target anchor must be reused instead of falling back to a fresh anchor"
    );
    assert!(
        storage.resume_disk.lock().unwrap().is_none(),
        "the fresh resume-anchor fallback must remain unused"
    );
    let state = ResumeManager::load_replacement_intent(anchor, &task_id)
        .await
        .expect("the existing non-target anchor should retain the generation")
        .get_state()
        .await;
    assert_eq!(state.replacement_phase, ReplacementPhase::Intent);
    assert!(
        state.error_message.as_deref().is_some_and(|error| error.contains("marker")),
        "a reused anchor must persist marker admission failure before rebuilding starts"
    );
}

#[tokio::test]
async fn automatic_replacement_defers_before_bucket_listing_when_target_is_unready() {
    let storage = Arc::new(MockStorage::default());
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: Vec::new(),
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            pool_index: Some(0),
            set_index: Some(0),
            ..Default::default()
        },
        HealPriority::Low,
    );
    request.source = HealRequestSource::AutoHeal;
    request.heal_endpoints = vec!["replacement-a".to_string()];

    HealTask::from_request(request, storage.clone())
        .execute()
        .await
        .expect_err("an unsafe replacement must defer before any scan work");

    assert!(!*storage.listed.lock().unwrap(), "unsafe targets must not list buckets");
    assert!(
        storage.replacement_format_calls.lock().unwrap().is_empty(),
        "unsafe targets must not format"
    );
}

#[tokio::test]
async fn cleanup_pending_recovery_skips_target_readiness_and_format() {
    let temp = TempDir::new().expect("temporary resume disk directory should be created");
    let anchor = make_resume_disk(&temp).await;
    let task_id = crate::heal::resume::ResumeUtils::generate_task_id();
    let identity = replacement_identity("replacement-a", "device-a", "filesystem-a");
    let resume_manager = ResumeManager::new_replacement_intent(
        anchor.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket-a".to_string()],
        vec!["replacement-a".to_string()],
        vec![identity],
    )
    .await
    .expect("terminal replacement state should persist on the survivor anchor");
    resume_manager
        .mark_replacement_completed_and_verified()
        .await
        .expect("terminal replacement proof should persist before cleanup");
    resume_manager
        .mark_replacement_cleanup_pending()
        .await
        .expect("failed cleanup must retain a cleanup-pending state");

    let storage = Arc::new(MockStorage {
        replacement_resume_disk: Mutex::new(Some(anchor.clone())),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket-a".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            pool_index: Some(0),
            set_index: Some(0),
            ..HealOptions::default()
        },
        HealPriority::Low,
    );
    request.id = task_id.clone();
    request.source = HealRequestSource::AutoHeal;
    request.heal_endpoints = vec!["replacement-a".to_string()];

    HealTask::from_replacement_recovery_request(request, storage.clone(), Some(anchor.endpoint().to_string()))
        .execute()
        .await
        .expect("cleanup-pending recovery must not require a mounted replacement target");

    assert!(
        !ResumeManager::has_resume_state(&anchor, &task_id).await,
        "terminal cleanup must remove the retained resume state"
    );
    assert_eq!(*storage.global_format_calls.lock().unwrap(), 0);
    assert!(
        storage.replacement_format_calls.lock().unwrap().is_empty(),
        "terminal cleanup must not format replacement targets"
    );
    assert!(storage.bucket_heal_calls.lock().unwrap().is_empty());
    assert!(!*storage.listed.lock().unwrap());
}

#[tokio::test]
async fn cleanup_pending_recovery_removes_checkpoint_without_rebuild_work() {
    let temp = TempDir::new().expect("temporary resume disk directory should be created");
    let anchor = make_resume_disk(&temp).await;
    let task_id = crate::heal::resume::ResumeUtils::generate_task_id();
    let identity = replacement_identity("replacement-a", "device-a", "filesystem-a");
    let resume_manager = ResumeManager::new_replacement_intent(
        anchor.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket-a".to_string()],
        vec!["replacement-a".to_string()],
        vec![identity],
    )
    .await
    .expect("terminal replacement state should persist on the survivor anchor");
    resume_manager
        .mark_replacement_completed_and_verified()
        .await
        .expect("terminal replacement proof should persist before cleanup");
    resume_manager
        .mark_replacement_cleanup_pending()
        .await
        .expect("failed cleanup must retain a cleanup-pending state");
    CheckpointManager::new(anchor.clone(), task_id.clone())
        .await
        .expect("checkpoint fixture should persist");
    assert!(
        CheckpointManager::has_checkpoint(&anchor, &task_id).await,
        "checkpoint fixture must exist before restart cleanup"
    );

    let storage = Arc::new(MockStorage {
        replacement_resume_disk: Mutex::new(Some(anchor.clone())),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket-a".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            pool_index: Some(0),
            set_index: Some(0),
            ..HealOptions::default()
        },
        HealPriority::Low,
    );
    request.id = task_id.clone();
    request.source = HealRequestSource::AutoHeal;
    request.heal_endpoints = vec!["replacement-a".to_string()];

    HealTask::from_replacement_recovery_request(request, storage.clone(), Some(anchor.endpoint().to_string()))
        .execute()
        .await
        .expect("cleanup-pending recovery must finish terminal cleanup");

    assert!(
        !CheckpointManager::has_checkpoint(&anchor, &task_id).await,
        "terminal cleanup must remove the retained checkpoint"
    );
    assert!(
        !ResumeManager::has_resume_state(&anchor, &task_id).await,
        "terminal cleanup must remove the retained resume state"
    );
    assert_eq!(*storage.global_format_calls.lock().unwrap(), 0);
    assert!(
        storage.replacement_format_calls.lock().unwrap().is_empty(),
        "terminal checkpoint cleanup must not format replacement targets"
    );
    assert!(storage.bucket_heal_calls.lock().unwrap().is_empty());
    assert!(storage.heal_object_calls.lock().unwrap().is_empty());
    assert!(!*storage.listed.lock().unwrap());
}

#[tokio::test]
async fn replacement_cleanup_reloads_verified_state_from_survivor_anchor() {
    let temp = TempDir::new().expect("temporary resume disk directory should be created");
    let anchor = make_resume_disk(&temp).await;
    let task_id = crate::heal::resume::ResumeUtils::generate_task_id();
    let stale_resume = ResumeManager::new_replacement_intent(
        anchor.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket-a".to_string()],
        vec!["replacement-a".to_string()],
        vec![replacement_identity("replacement-a", "device-a", "filesystem-a")],
    )
    .await
    .expect("replacement intent should persist on the survivor anchor");
    let rebuilding_resume = ResumeManager::load_replacement_intent(anchor.clone(), &task_id)
        .await
        .expect("the inner healer should load the persisted replacement intent");
    rebuilding_resume
        .mark_replacement_completed_and_verified()
        .await
        .expect("the inner healer should persist verified completion");

    assert!(
        stale_resume.mark_replacement_cleanup_pending().await.is_err(),
        "the original in-memory manager must remain stale after another manager persists verification"
    );
    let verified_resume = super::heal_erasure_set::load_verified_replacement_resume(&anchor, &task_id)
        .await
        .expect("cleanup should reload and verify durable replacement completion");
    verified_resume
        .mark_replacement_cleanup_pending()
        .await
        .expect("the freshly loaded verified state should enter cleanup");

    let state = ResumeManager::load_replacement_intent(anchor, &task_id)
        .await
        .expect("cleanup-pending state should remain durable")
        .get_state()
        .await;
    assert!(state.completed);
    assert_eq!(state.replacement_phase, ReplacementPhase::CleanupPending);
}

#[tokio::test]
async fn verified_recovery_keeps_state_when_marker_clear_fails() {
    let temp = TempDir::new().expect("temporary resume disk directory should be created");
    let anchor = make_resume_disk(&temp).await;
    let task_id = crate::heal::resume::ResumeUtils::generate_task_id();
    let target = format!("replacement-marker-missing-{task_id}");
    let identity = replacement_identity(&target, &target, &format!("identity-{target}"));
    let resume_manager = ResumeManager::new_replacement_intent(
        anchor.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket-a".to_string()],
        vec![target.clone()],
        vec![identity],
    )
    .await
    .expect("verified replacement state should persist on the survivor anchor");
    resume_manager
        .mark_replacement_completed_and_verified()
        .await
        .expect("verified state must persist proof before marker cleanup");

    let storage = Arc::new(MockStorage {
        replacement_resume_disk: Mutex::new(Some(anchor.clone())),
        replacement_target_identities_ready: Mutex::new(true),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket-a".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            pool_index: Some(0),
            set_index: Some(0),
            ..HealOptions::default()
        },
        HealPriority::Low,
    );
    request.id = task_id.clone();
    request.source = HealRequestSource::AutoHeal;
    request.heal_endpoints = vec![target];

    let error = HealTask::from_replacement_recovery_request(request, storage.clone(), Some(anchor.endpoint().to_string()))
        .execute()
        .await
        .expect_err("marker clear failure must keep the durable terminal state retryable");

    assert!(error.to_string().contains("healing marker target is unavailable"));
    let state = ResumeManager::load_replacement_intent(anchor.clone(), &task_id)
        .await
        .expect("verified state must remain for retry after marker clear failure")
        .get_state()
        .await;
    assert!(state.completed);
    assert_eq!(state.replacement_phase, ReplacementPhase::Verified);
    assert_eq!(*storage.global_format_calls.lock().unwrap(), 0);
    assert!(
        storage.replacement_format_calls.lock().unwrap().is_empty(),
        "marker cleanup retry must not format replacement targets again"
    );
    assert!(storage.bucket_heal_calls.lock().unwrap().is_empty());
    assert!(storage.heal_object_calls.lock().unwrap().is_empty());
    assert!(!*storage.listed.lock().unwrap());
}

#[derive(Default)]
struct MockStorage {
    retry_test_pages: Option<Vec<Vec<HealListItem>>>,
    retry_test_delays: HashMap<String, Duration>,
    retry_test_success_delays: HashMap<String, Duration>,
    retry_test_listing_delays: Mutex<VecDeque<Duration>>,
    retry_test_events: Mutex<Vec<String>>,
    listed: Mutex<bool>,
    list_each_bucket: bool,
    fail_second_listing_page: bool,
    recoverable_second_page_failures: Mutex<Option<usize>>,
    listing_tokens: Mutex<Vec<Option<String>>>,
    healed_objects: Mutex<Vec<String>>,
    heal_object_calls: Mutex<Vec<String>>,
    heal_object_at_incarnation_calls: Mutex<Vec<(String, Uuid)>>,
    heal_object_version_ids: Mutex<Vec<Option<String>>>,
    bucket_heal_opts: Mutex<Vec<HealOpts>>,
    object_heal_opts: Mutex<Vec<HealOpts>>,
    object_exists: Mutex<Option<bool>>,
    object_exists_by_name: Mutex<HashMap<String, MockObjectExists>>,
    heal_object_outcome: Mutex<Option<MockHealObjectOutcome>>,
    heal_object_outcomes: Mutex<HashMap<String, VecDeque<MockHealObjectOutcome>>>,
    heal_object_receipts: Mutex<HashMap<String, VecDeque<HealObjectReceipt>>>,
    object_heal_detail: Option<String>,
    object_heal_item: Option<HealResultItem>,
    bucket_incarnation_id: Mutex<Option<Uuid>>,
    bucket_incarnation_by_name: Mutex<HashMap<String, Option<Uuid>>>,
    bucket_incarnation_after_object_heal: Mutex<Option<Uuid>>,
    bucket_incarnation_after_listing: Mutex<Option<Uuid>>,
    bucket_incarnation_unavailable: Mutex<bool>,
    format_no_heal_required: Mutex<bool>,
    format_error: Mutex<Option<Error>>,
    global_format_calls: Mutex<u32>,
    /// Endpoints the set-wide format mock reports as freshly formatted (`state == "ok"`).
    global_format_ok_endpoints: Mutex<Vec<String>>,
    replacement_format_calls: Mutex<Vec<(usize, usize, Vec<String>)>>,
    replacement_target_identities_ready: Mutex<bool>,
    replacement_target_identity_sequences: Mutex<VecDeque<Vec<crate::heal::resume::ReplacementTargetIdentity>>>,
    replacement_execution_fixture: Mutex<Option<Arc<crate::heal::storage::ReplacementExecution>>>,
    replacement_format_barrier: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    listed_prefixes: Mutex<Vec<String>>,
    truncate_without_token: Mutex<bool>,
    include_object_dir_candidate: Mutex<bool>,
    listed_buckets: Mutex<Option<Vec<String>>>,
    bucket_discovery_incomplete: bool,
    bucket_heal_errors: Mutex<HashMap<String, VecDeque<Error>>>,
    typed_bucket_heal_errors: Mutex<HashMap<String, VecDeque<Error>>>,
    bucket_heal_calls: Mutex<Vec<String>>,
    delete_recovery_results: Mutex<HashMap<String, Result<Option<HealResultItem>>>>,
    delete_recovery_calls: Mutex<Vec<String>>,
    delete_recovery_incarnations: Mutex<Vec<Option<Uuid>>>,
    block_heal_object: Mutex<bool>,
    resume_disk: Mutex<Option<DiskStore>>,
    replacement_resume_disk: Mutex<Option<DiskStore>>,
    usage_baseline: Mutex<Option<HealBucketUsageBaseline>>,
    usage_baseline_error: Mutex<bool>,
    erasure_set_scopes: Mutex<Vec<(usize, usize)>>,
    disk_walk_calls: Mutex<Vec<String>>,
    disk_walk_items: Mutex<Option<Vec<HealListItem>>>,
}

#[test]
fn per_object_heal_types_are_classified_for_log_demotion() {
    assert!(
        HealType::Object {
            bucket: "b".to_string(),
            object: "o".to_string(),
            version_id: None,
        }
        .is_per_object()
    );
    assert!(
        HealType::Metadata {
            bucket: "b".to_string(),
            object: "o".to_string(),
        }
        .is_per_object()
    );
    assert!(
        HealType::ECDecode {
            bucket: "b".to_string(),
            object: "o".to_string(),
            version_id: None,
        }
        .is_per_object()
    );
    assert!(!HealType::Cluster.is_per_object());
    assert!(!HealType::Bucket { bucket: "b".to_string() }.is_per_object());
    assert!(
        !HealType::Prefix {
            bucket: "b".to_string(),
            prefix: "p".to_string(),
        }
        .is_per_object()
    );
    assert!(
        !HealType::ErasureSet {
            buckets: Vec::new(),
            set_disk_id: "s".to_string(),
        }
        .is_per_object()
    );
}

#[test]
fn failure_log_sampling_caps_at_max_samples() {
    let mut samples_logged = 0_u64;
    for _ in 0..MAX_BUCKET_FAILURE_LOG_SAMPLES {
        assert!(take_failure_log_sample(&mut samples_logged));
    }
    assert!(!take_failure_log_sample(&mut samples_logged));
    assert!(!take_failure_log_sample(&mut samples_logged));
    assert_eq!(samples_logged, MAX_BUCKET_FAILURE_LOG_SAMPLES);
}

#[tokio::test]
async fn execute_emits_heal_trace_task_state() {
    let mut trace = subscribe_trace_events();
    let storage = Arc::new(MockStorage::default());
    let task = HealTask::from_request(
        HealRequest::object("bucket-a".to_string(), "object-a".to_string(), Some("version-a".to_string())),
        storage,
    );

    task.execute().await.expect("mock object heal should complete");

    let started = recv_trace_task_state(&mut trace, &task.id, "started").await;
    assert_eq!(started.kind, TraceKind::Heal);
    assert_eq!(started.func, TraceFunc::HealTask);
    assert_eq!(started.bucket.as_deref(), Some("bucket-a"));
    assert_eq!(started.object.as_deref(), Some("object-a"));
    assert_eq!(trace_attr_string(&started, "heal_type").as_deref(), Some("object"));
    assert_eq!(trace_attr_string(&started, "source").as_deref(), Some("internal"));
    assert_eq!(trace_attr_string(&started, "version_id").as_deref(), Some("version-a"));

    let completed = recv_trace_task_state(&mut trace, &task.id, "completed").await;
    assert_eq!(completed.kind, TraceKind::Heal);
    assert_eq!(completed.func, TraceFunc::HealTask);
    assert_eq!(trace_attr_string(&completed, "state").as_deref(), Some("completed"));
}

fn object_receipt(
    object: &str,
    version_id: Option<&str>,
    disposition: HealObjectDisposition,
    bucket_incarnation_id: Uuid,
) -> HealObjectReceipt {
    HealObjectReceipt {
        deep_check_observed: false,
        quorum_selected_data_dir: None,
        identity: HealObjectIdentity {
            kind: HealObjectKind::Object,
            bucket: "bucket-a".to_string(),
            object: object.to_string(),
            version_id: version_id.map(ToOwned::to_owned),
            bucket_incarnation_id: Some(bucket_incarnation_id),
            pool_index: None,
            set_index: None,
        },
        disposition,
    }
}

#[tokio::test]
async fn object_heal_records_matching_positive_storage_receipt() {
    let incarnation = Uuid::new_v4();
    let generation = Uuid::new_v4();
    let mut receipt = object_receipt("object-a", Some("version-a"), HealObjectDisposition::Repaired, incarnation);
    receipt.quorum_selected_data_dir = Some(generation);
    receipt.deep_check_observed = true;
    let storage = Arc::new(MockStorage {
        heal_object_receipts: Mutex::new(HashMap::from([("object-a".to_string(), VecDeque::from([receipt]))])),
        bucket_incarnation_id: Mutex::new(Some(incarnation)),
        ..Default::default()
    });
    let task = HealTask::from_request(
        HealRequest::object("bucket-a".to_string(), "object-a".to_string(), Some("version-a".to_string())),
        storage,
    );

    task.execute().await.expect("mock object heal should complete");

    let outcome = task.get_outcome().await;
    assert_eq!(outcome.counters.healed, 1);
    assert_eq!(outcome.counters.unknown, 0);
    let object = outcome.objects.front().expect("positive receipt should be recorded");
    assert_eq!(object.identity.object, "object-a");
    assert_eq!(object.identity.version_id.as_deref(), Some("version-a"));
    assert!(object.identity.bucket_incarnation_id.is_some());
    assert_eq!(object.disposition, HealObjectDisposition::Repaired);
    assert_eq!(object.quorum_selected_data_dir, Some(generation));
    assert!(object.deep_check_observed);
}

#[tokio::test]
async fn metadata_or_absence_receipts_do_not_carry_deep_observation() {
    let task = HealTask::from_request(
        HealRequest::object("bucket-a".to_string(), "object-a".to_string(), None),
        Arc::new(MockStorage::default()),
    );
    for disposition in [
        HealObjectDisposition::MetadataHealthy,
        HealObjectDisposition::AuthoritativelyAbsent,
    ] {
        let mut receipt = object_receipt("object-a", None, disposition, Uuid::new_v4());
        receipt.deep_check_observed = true;
        let expected = receipt.identity.clone();
        assert!(task.record_verified_storage_receipt(&expected, Some(receipt)).await);
        let outcome = task.get_outcome().await;
        assert!(
            !outcome
                .objects
                .back()
                .expect("receipt should be recorded")
                .deep_check_observed
        );
    }
}

#[tokio::test]
async fn missing_or_nil_storage_generation_stays_unknown_in_recorded_outcome() {
    let task = HealTask::from_request(
        HealRequest::object("bucket-a".to_string(), "object-a".to_string(), None),
        Arc::new(MockStorage::default()),
    );
    for generation in [None, Some(Uuid::nil())] {
        let mut receipt = object_receipt("object-a", None, HealObjectDisposition::VerifiedHealthy, Uuid::new_v4());
        receipt.quorum_selected_data_dir = generation;
        receipt.deep_check_observed = true;
        let expected = receipt.identity.clone();
        assert!(task.record_verified_storage_receipt(&expected, Some(receipt)).await);
        let outcome = task.get_outcome().await;
        let object = outcome.objects.back().expect("receipt should be recorded");
        assert_eq!(object.quorum_selected_data_dir, None);
        assert!(!object.deep_check_observed);
    }
}

#[tokio::test]
async fn object_heal_binds_omitted_selector_to_storage_resolved_version() {
    let incarnation = Uuid::new_v4();
    let resolved_version = Uuid::new_v4();
    let resolved_version_id = resolved_version.to_string();
    let storage = Arc::new(MockStorage {
        heal_object_receipts: Mutex::new(HashMap::from([(
            "object-a".to_string(),
            VecDeque::from([object_receipt(
                "object-a",
                Some(&resolved_version_id),
                HealObjectDisposition::Repaired,
                incarnation,
            )]),
        )])),
        bucket_incarnation_id: Mutex::new(Some(incarnation)),
        ..Default::default()
    });
    let task = HealTask::from_request(HealRequest::object("bucket-a".to_string(), "object-a".to_string(), None), storage);

    task.execute().await.expect("latest object heal should complete");

    let outcome = task.get_outcome().await;
    assert_eq!(outcome.counters.healed, 1);
    assert_eq!(outcome.counters.unknown, 0);
    let object = outcome.objects.front().expect("resolved latest receipt should be recorded");
    assert_eq!(object.identity.version_id.as_deref(), Some(resolved_version_id.as_str()));
}

#[tokio::test]
async fn cancelled_object_heal_rejects_matching_positive_storage_receipt() {
    let incarnation = Uuid::new_v4();
    let storage = Arc::new(MockStorage::default());
    let task = HealTask::from_request(
        HealRequest::object("bucket-a".to_string(), "object-a".to_string(), Some("version-a".to_string())),
        storage,
    );
    task.cancel().await.expect("task cancellation should succeed");

    let expected = HealObjectIdentity {
        kind: HealObjectKind::Object,
        bucket: "bucket-a".to_string(),
        object: "object-a".to_string(),
        version_id: Some("version-a".to_string()),
        bucket_incarnation_id: Some(incarnation),
        pool_index: None,
        set_index: None,
    };
    let mut receipt = object_receipt("object-a", Some("version-a"), HealObjectDisposition::Repaired, incarnation);
    receipt.deep_check_observed = true;
    let accepted = task.record_verified_storage_receipt(&expected, Some(receipt)).await;

    let outcome = task.get_outcome().await;
    assert!(!accepted);
    assert_eq!(outcome.counters.healed, 0);
    assert!(outcome.objects.is_empty());
}

#[tokio::test]
async fn failed_object_heal_rejects_matching_positive_storage_receipt() {
    let incarnation = Uuid::new_v4();
    let storage = Arc::new(MockStorage {
        heal_object_outcome: Mutex::new(Some(MockHealObjectOutcome::OkWithOtherError("commit failed"))),
        heal_object_receipts: Mutex::new(HashMap::from([(
            "object-a".to_string(),
            VecDeque::from([object_receipt(
                "object-a",
                Some("version-a"),
                HealObjectDisposition::Repaired,
                incarnation,
            )]),
        )])),
        bucket_incarnation_id: Mutex::new(Some(incarnation)),
        ..Default::default()
    });
    let task = HealTask::from_request(
        HealRequest::object("bucket-a".to_string(), "object-a".to_string(), Some("version-a".to_string())),
        storage,
    );

    let result = task.execute().await;

    let outcome = task.get_outcome().await;
    assert!(result.is_err());
    assert_eq!(outcome.counters.healed, 0);
    assert_eq!(outcome.counters.unchanged, 0);
    assert!(outcome.objects.iter().all(|object| {
        !matches!(
            object.disposition,
            HealObjectDisposition::Repaired
                | HealObjectDisposition::VerifiedHealthy
                | HealObjectDisposition::AuthoritativelyAbsent
        )
    }));
    assert_eq!(outcome.objects.len(), 1);
    assert_eq!(outcome.objects[0].identity.bucket_incarnation_id, Some(incarnation));
}

#[tokio::test]
async fn object_failure_retains_incarnation_for_inner_and_outer_storage_errors() {
    for failure in [
        MockHealObjectOutcome::PermissionDenied,
        MockHealObjectOutcome::RetryableReadQuorum,
        MockHealObjectOutcome::RetryableLockTimeout,
        MockHealObjectOutcome::ErrOther("backend failed"),
    ] {
        let incarnation = Uuid::new_v4();
        let storage = Arc::new(MockStorage {
            bucket_incarnation_id: Mutex::new(Some(incarnation)),
            heal_object_outcome: Mutex::new(Some(failure)),
            ..Default::default()
        });
        let mut request = HealRequest::object("bucket-a".to_owned(), "object-a".to_owned(), Some("version-a".to_owned()));
        request.options.pool_index = Some(2);
        request.options.set_index = Some(3);
        let task = HealTask::from_request(request, storage);
        task.execute()
            .await
            .expect_err("the failed storage operation must remain failed");
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.objects.len(), 1);
        assert_eq!(
            (outcome.counters.processed, outcome.counters.failed, outcome.counters.attempt_failures),
            (1, 1, 1)
        );
        assert_eq!((outcome.counters.healed, outcome.counters.unchanged, outcome.counters.unknown), (0, 0, 0));
        let object = &outcome.objects[0];
        assert_eq!(object.identity.bucket_incarnation_id, Some(incarnation));
        assert_eq!(object.identity.bucket, "bucket-a");
        assert_eq!(object.identity.object, "object-a");
        assert_eq!(object.identity.version_id.as_deref(), Some("version-a"));
        assert_eq!((object.identity.pool_index, object.identity.set_index), (Some(2), Some(3)));
        assert!(matches!(object.disposition, HealObjectDisposition::Failed(_)));
    }
}

#[tokio::test(start_paused = true)]
async fn object_abort_keeps_pre_storage_incarnation_after_bucket_recreation() {
    for cancel in [false, true] {
        let original = Uuid::new_v4();
        let storage = Arc::new(MockStorage {
            bucket_incarnation_id: Mutex::new(Some(original)),
            block_heal_object: Mutex::new(true),
            ..Default::default()
        });
        let mut request = HealRequest::object("bucket-a".to_owned(), "object-a".to_owned(), None);
        request.options.timeout = Some(Duration::from_secs(10));
        let task = HealTask::from_request(request, storage.clone());
        let execution = task.execute();
        tokio::pin!(execution);
        assert!(futures::poll!(&mut execution).is_pending());
        assert_eq!(storage.heal_object_calls.lock().expect("storage boundary").as_slice(), ["object-a"]);
        *storage.bucket_incarnation_id.lock().expect("recreated bucket") = Some(Uuid::new_v4());
        if cancel {
            task.cancel().await.expect("cancel blocked storage");
        } else {
            tokio::time::advance(Duration::from_secs(11)).await;
        }
        let result = execution.await;
        assert!(matches!(
            (&result, cancel),
            (Err(Error::TaskCancelled), true) | (Err(Error::TaskTimeout), false)
        ));
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.objects.len(), 1);
        assert_eq!(outcome.objects[0].identity.bucket_incarnation_id, Some(original));
        assert_eq!((outcome.counters.processed, outcome.counters.skipped), (1, 1));
        assert_eq!((outcome.counters.failed, outcome.counters.healed, outcome.counters.unknown), (0, 0, 0));
        assert_eq!(
            outcome.objects[0].disposition,
            if cancel {
                HealObjectDisposition::Cancelled
            } else {
                HealObjectDisposition::Deferred {
                    reason: HealDeferredReason::Deadline,
                    retry_not_before: None,
                }
            }
        );
    }
}

#[tokio::test]
async fn object_unverified_outcome_keeps_original_incarnation_without_claiming_repair() {
    let original = Uuid::new_v4();
    let successor = Uuid::new_v4();
    let storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(original)),
        bucket_incarnation_after_object_heal: Mutex::new(Some(successor)),
        ..Default::default()
    });
    let task = HealTask::from_request(HealRequest::object("bucket-a".to_owned(), "object-a".to_owned(), None), storage.clone());
    task.execute().await.expect("legacy storage keeps its unverified result");
    let outcome = task.get_outcome().await;
    assert_eq!(outcome.objects[0].identity.bucket_incarnation_id, Some(original));
    assert_eq!(outcome.objects[0].disposition, HealObjectDisposition::Unknown);
    assert_eq!((outcome.counters.healed, outcome.counters.unknown), (0, 1));
    assert_eq!(*storage.bucket_incarnation_id.lock().expect("successor"), Some(successor));
}

#[tokio::test]
async fn object_dry_run_does_not_adopt_bucket_incarnation() {
    let storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(Uuid::new_v4())),
        ..Default::default()
    });
    let mut request = HealRequest::object("bucket-a".to_owned(), "object-a".to_owned(), None);
    request.options.dry_run = true;
    let task = HealTask::from_request(request, storage);
    task.execute().await.expect("dry-run observation");
    let outcome = task.get_outcome().await;
    assert_eq!(outcome.objects.len(), 1);
    assert_eq!(outcome.objects[0].identity.bucket_incarnation_id, None);
    assert_eq!(outcome.objects[0].disposition, HealObjectDisposition::DryRunObserved);
    assert_eq!(outcome.counters.healed, 0);
}

#[tokio::test]
async fn non_recursive_object_and_read_repair_heal_uses_bucket_incarnation_scope() {
    let incarnation = Uuid::new_v4();

    // ReadRepair single-object heal must dispatch through heal_object_at_incarnation so
    // BUCKET_HEAL_SCOPE is installed for remote guarded overwrite rollbacks.
    let rr_storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(incarnation)),
        ..Default::default()
    });
    let mut rr_request = HealRequest::object("bucket-a".to_owned(), "rr-obj".to_owned(), None);
    rr_request.source = HealRequestSource::ReadRepair;
    HealTask::from_request(rr_request, rr_storage.clone())
        .execute()
        .await
        .expect("read-repair object heal");
    assert_eq!(
        rr_storage.heal_object_at_incarnation_calls.lock().unwrap().as_slice(),
        [("rr-obj".to_string(), incarnation)]
    );

    // Non-recursive admin/internal single-object heal also dispatches through heal_object_at_incarnation.
    let obj_storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(incarnation)),
        ..Default::default()
    });
    HealTask::from_request(
        HealRequest::object("bucket-a".to_owned(), "single-obj".to_owned(), None),
        obj_storage.clone(),
    )
    .execute()
    .await
    .expect("non-recursive object heal");
    assert_eq!(
        obj_storage.heal_object_at_incarnation_calls.lock().unwrap().as_slice(),
        [("single-obj".to_string(), incarnation)]
    );

    // dry_run and no_lock must not acquire an incarnation-bound scope.
    let dry_storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(incarnation)),
        ..Default::default()
    });
    let mut dry_req = HealRequest::object("bucket-a".to_owned(), "dry-obj".to_owned(), None);
    dry_req.options.dry_run = true;
    HealTask::from_request(dry_req, dry_storage.clone())
        .execute()
        .await
        .expect("dry-run object heal");
    assert!(dry_storage.heal_object_at_incarnation_calls.lock().unwrap().is_empty());

    let nolock_storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(incarnation)),
        ..Default::default()
    });
    let mut nolock_req = HealRequest::object("bucket-a".to_owned(), "nolock-obj".to_owned(), None);
    nolock_req.options.no_lock = true;
    HealTask::from_request(nolock_req, nolock_storage.clone())
        .execute()
        .await
        .expect("no-lock object heal");
    assert!(nolock_storage.heal_object_at_incarnation_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn transient_quorum_object_heal_rejects_matching_positive_storage_receipt() {
    let incarnation = Uuid::new_v4();
    let storage = Arc::new(MockStorage {
        heal_object_outcome: Mutex::new(Some(MockHealObjectOutcome::OkWithReadQuorum)),
        heal_object_receipts: Mutex::new(HashMap::from([(
            "object-a".to_string(),
            VecDeque::from([object_receipt(
                "object-a",
                Some("version-a"),
                HealObjectDisposition::Repaired,
                incarnation,
            )]),
        )])),
        bucket_incarnation_id: Mutex::new(Some(incarnation)),
        ..Default::default()
    });
    let task = HealTask::from_request(
        HealRequest::object("bucket-a".to_string(), "object-a".to_string(), Some("version-a".to_string())),
        storage,
    );

    let result = task.execute().await;

    let outcome = task.get_outcome().await;
    assert!(result.is_err());
    assert_eq!(outcome.counters.healed, 0);
    assert_eq!(outcome.counters.unchanged, 0);
    assert!(outcome.objects.iter().all(|object| {
        !matches!(
            object.disposition,
            HealObjectDisposition::Repaired
                | HealObjectDisposition::VerifiedHealthy
                | HealObjectDisposition::AuthoritativelyAbsent
        )
    }));
}

#[tokio::test]
async fn object_heal_latches_expected_incarnation_before_repair() {
    let original_incarnation = Uuid::new_v4();
    let successor_incarnation = Uuid::new_v4();
    let storage = Arc::new(MockStorage {
        heal_object_receipts: Mutex::new(HashMap::from([(
            "object-a".to_string(),
            VecDeque::from([object_receipt(
                "object-a",
                Some("version-a"),
                HealObjectDisposition::VerifiedHealthy,
                original_incarnation,
            )]),
        )])),
        bucket_incarnation_id: Mutex::new(Some(original_incarnation)),
        bucket_incarnation_after_object_heal: Mutex::new(Some(successor_incarnation)),
        ..Default::default()
    });
    let task = HealTask::from_request(
        HealRequest::object("bucket-a".to_string(), "object-a".to_string(), Some("version-a".to_string())),
        storage,
    );

    task.execute().await.expect("mock object heal should complete");

    let outcome = task.get_outcome().await;
    assert_eq!(outcome.counters.unchanged, 1);
    assert_eq!(outcome.counters.unknown, 0);
    let object = outcome.objects.front().expect("latched receipt should be recorded");
    assert_eq!(object.identity.bucket_incarnation_id, Some(original_incarnation));
    assert_eq!(object.disposition, HealObjectDisposition::VerifiedHealthy);
}

#[tokio::test]
async fn object_heal_rejects_mismatched_or_legacy_storage_receipts() {
    let expected_incarnation = Uuid::new_v4();
    let storage = Arc::new(MockStorage {
        heal_object_receipts: Mutex::new(HashMap::from([(
            "object-a".to_string(),
            VecDeque::from([object_receipt(
                "object-a",
                Some("version-a"),
                HealObjectDisposition::Repaired,
                Uuid::new_v4(),
            )]),
        )])),
        bucket_incarnation_id: Mutex::new(Some(expected_incarnation)),
        ..Default::default()
    });
    let task = HealTask::from_request(
        HealRequest::object("bucket-a".to_string(), "object-a".to_string(), Some("version-a".to_string())),
        storage,
    );

    task.execute()
        .await
        .expect("a mismatched receipt must not fail the legacy heal result");
    let outcome = task.get_outcome().await;
    assert_eq!(outcome.counters.healed, 0);
    assert_eq!(outcome.counters.unknown, 1);
    assert_eq!(
        outcome
            .objects
            .front()
            .expect("legacy fallback should be recorded")
            .disposition,
        HealObjectDisposition::Unknown
    );

    let legacy = HealTask::from_request(
        HealRequest::object("bucket-a".to_string(), "object-b".to_string(), None),
        Arc::new(MockStorage::default()),
    );
    legacy.execute().await.expect("legacy mock object heal should complete");
    let legacy_outcome = legacy.get_outcome().await;
    assert_eq!(legacy_outcome.counters.healed, 0);
    assert_eq!(legacy_outcome.counters.unknown, 1);
}

async fn recv_trace_task_state(trace: &mut TraceSubscription, task_id: &str, state: &str) -> TraceEvent {
    for _ in 0..32 {
        let event = tokio::time::timeout(Duration::from_secs(1), trace.recv())
            .await
            .expect("trace event should arrive")
            .expect("trace bus should stay open");
        if trace_attr_string(&event, "task_id").as_deref() == Some(task_id)
            && trace_attr_string(&event, "state").as_deref() == Some(state)
        {
            return (*event).clone();
        }
    }

    panic!("expected trace state {state} for task {task_id}");
}

fn trace_attr_string(event: &TraceEvent, key: &str) -> Option<String> {
    event.attrs.iter().find_map(|attr| {
        if attr.key != key {
            return None;
        }
        Some(match &attr.value {
            TraceVal::Bool(value) => value.to_string(),
            TraceVal::U64(value) => value.to_string(),
            TraceVal::I64(value) => value.to_string(),
            TraceVal::Str(value) => value.to_string(),
        })
    })
}

/// Build a latest, non-delete-marker heal list item with no version id.
fn heal_item(name: &str) -> HealListItem {
    HealListItem {
        name: name.to_string(),
        version_id: None,
        mod_time_unix_nanos: None,
        lifecycle_object_info: None,
        is_delete_marker: false,
    }
}

fn replacement_identity(
    endpoint: &str,
    physical_device_id: &str,
    filesystem_identity: &str,
) -> crate::heal::resume::ReplacementTargetIdentity {
    crate::heal::resume::ReplacementTargetIdentity {
        endpoint: endpoint.to_string(),
        canonical_path: format!("/replacement/{endpoint}"),
        physical_device_ids: vec![physical_device_id.to_string()],
        filesystem_identity: filesystem_identity.to_string(),
    }
}

#[derive(Clone)]
enum MockHealObjectOutcome {
    PoolMetadata { kind: EcstorePoolMetadataFailure, outer: bool },
    LegacyAmbiguous { outer: bool },
    MissingObject { outer: bool },
    MissingVersion,
    PermissionDenied,
    RetryableLock,
    RetryableLockTimeout,
    OkWithOtherError(&'static str),
    OkWithReadQuorum,
    ErrOther(&'static str),
    DanglingGraceDeferred,
    RetiredMarkerDeferred,
    UnavailableDrive(DriveState),
    RetryableReadQuorum,
    FaultyStorageDisk(bool),
    InternodeHttp(http::StatusCode),
    RetryableSlowDown,
    PermanentOther(&'static str),
}

fn pool_metadata_error(kind: EcstorePoolMetadataFailure) -> Error {
    Error::Storage(EcstoreError::other(EcstorePoolMetadataError {
        kind,
        operation: "bucket heal".to_owned(),
        phase: "native_heal",
        since: std::time::UNIX_EPOCH.into(),
        source: None,
    }))
}

fn unavailable_drive_heal_result(state: DriveState) -> (HealResultItem, Option<Error>) {
    (
        HealResultItem {
            after: Infos {
                drives: vec![HealDriveInfo {
                    endpoint: "remote-target".to_string(),
                    state: state.to_string(),
                    ..Default::default()
                }],
            },
            ..Default::default()
        },
        None,
    )
}

#[derive(Clone, Copy)]
enum MockObjectExists {
    Exists(bool),
    TransientSkip(&'static str),
    OtherError(&'static str),
}

#[test]
fn test_missing_object_dir_heal_result_matches_only_object_level_not_found() {
    assert!(is_missing_object_dir_heal_result("x.rnd/", &Error::Disk(DiskError::FileNotFound)));
    assert!(is_missing_object_dir_heal_result("x.rnd/", &Error::Disk(DiskError::FileVersionNotFound)));
    assert!(is_missing_object_dir_heal_result("x.rnd/", &Error::Storage(EcstoreError::FileNotFound)));
    assert!(is_missing_object_dir_heal_result(
        "x.rnd/",
        &Error::Other("File version not found".to_string())
    ));
    assert!(!is_missing_object_dir_heal_result("x.rnd/", &Error::Other("Disk not found".to_string())));
    assert!(!is_missing_object_dir_heal_result("x.rnd", &Error::Disk(DiskError::FileNotFound)));
}

#[test]
fn missing_object_dir_heal_result_not_found_accepts_typed_object_and_version_absence() {
    assert!(is_missing_object_dir_heal_result(
        "x.rnd/",
        &Error::Storage(EcstoreError::ObjectNotFound("bucket".to_string(), "x.rnd/".to_string()))
    ));
    assert!(is_missing_object_dir_heal_result(
        "x.rnd/",
        &Error::Storage(EcstoreError::VersionNotFound(
            "bucket".to_string(),
            "x.rnd/".to_string(),
            "version".to_string()
        ))
    ));
    assert!(!is_missing_object_dir_heal_result("x.rnd/", &Error::Storage(EcstoreError::DiskNotFound)));
    assert!(!is_missing_object_dir_heal_result(
        "x.rnd/",
        &Error::Storage(EcstoreError::VolumeNotFound)
    ));
}

#[async_trait::async_trait]
impl HealStorageAPI for MockStorage {
    async fn get_object_meta(&self, _bucket: &str, _object: &str) -> Result<Option<HealObjectInfo>> {
        Ok(None)
    }

    async fn ec_decode_rebuild(&self, _bucket: &str, _object: &str) -> Result<Vec<u8>> {
        Ok(Vec::new())
    }

    async fn get_bucket_info(&self, bucket: &str) -> Result<Option<BucketInfo>> {
        Ok(Some(BucketInfo {
            name: bucket.to_string(),
            ..Default::default()
        }))
    }

    async fn erasure_set_usage_baseline(&self, _buckets: &[String]) -> Result<Option<HealBucketUsageBaseline>> {
        if *self.usage_baseline_error.lock().unwrap() {
            return Err(Error::Other("usage baseline unavailable".to_string()));
        }
        Ok(*self.usage_baseline.lock().unwrap())
    }

    async fn list_buckets_for_admin_heal(
        &self,
        _selector: Option<crate::heal::storage_api::storage::DiskSetSelector>,
    ) -> Result<Vec<BucketInfo>> {
        if self.bucket_discovery_incomplete {
            return Err(Error::BucketDiscoveryIncomplete);
        }
        self.list_buckets().await
    }

    async fn list_buckets(&self) -> Result<Vec<BucketInfo>> {
        let buckets = self
            .listed_buckets
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| vec!["bucket-a".to_string()]);
        Ok(buckets
            .into_iter()
            .map(|name| BucketInfo {
                name,
                ..Default::default()
            })
            .collect())
    }

    async fn object_exists(&self, _bucket: &str, object: &str) -> Result<bool> {
        if let Some(result) = self.object_exists_by_name.lock().unwrap().get(object).copied() {
            return match result {
                MockObjectExists::Exists(exists) => Ok(exists),
                MockObjectExists::TransientSkip(message) => Err(Error::transient_skip(message)),
                MockObjectExists::OtherError(message) => Err(Error::other(message)),
            };
        }
        Ok(self.object_exists.lock().unwrap().unwrap_or(true))
    }

    async fn bucket_incarnation_id(&self, bucket: &str) -> Result<Option<Uuid>> {
        if *self.bucket_incarnation_unavailable.lock().unwrap() {
            return Err(Error::Other("bucket incarnation unavailable".to_string()));
        }
        if let Some(incarnation) = self.bucket_incarnation_by_name.lock().unwrap().get(bucket).copied() {
            return Ok(incarnation);
        }
        Ok(*self.bucket_incarnation_id.lock().unwrap())
    }

    async fn heal_bucket_at_incarnation(&self, bucket: &str, expected: Uuid, opts: &HealOpts) -> Result<HealResultItem> {
        self.validate_bucket_incarnation(bucket, Some(expected)).await?;
        self.heal_bucket(bucket, opts).await
    }

    async fn heal_object_at_incarnation(
        &self,
        bucket: &str,
        object: &str,
        version_id: Option<&str>,
        expected: Uuid,
        opts: &HealOpts,
    ) -> Result<HealStorageObjectResult> {
        self.validate_bucket_incarnation(bucket, Some(expected)).await?;
        self.heal_object_at_incarnation_calls
            .lock()
            .unwrap()
            .push((object.to_string(), expected));
        self.heal_object_with_receipt(bucket, object, version_id, opts).await
    }

    async fn heal_object(
        &self,
        bucket: &str,
        object: &str,
        version_id: Option<&str>,
        opts: &HealOpts,
    ) -> Result<(HealResultItem, Option<Error>)> {
        self.heal_object_calls.lock().unwrap().push(object.to_string());
        self.retry_test_events.lock().expect("events").push(format!("heal:{object}"));
        if let Some(delay) = self.retry_test_delays.get(object) {
            tokio::time::sleep(*delay).await;
        }
        self.heal_object_version_ids
            .lock()
            .unwrap()
            .push(version_id.map(ToString::to_string));
        self.object_heal_opts.lock().unwrap().push(*opts);
        let block_heal_object = *self.block_heal_object.lock().unwrap();
        if block_heal_object {
            std::future::pending::<()>().await;
        }
        if let Some(outcome) = self
            .heal_object_outcomes
            .lock()
            .unwrap()
            .get_mut(object)
            .and_then(VecDeque::pop_front)
        {
            return match outcome {
                MockHealObjectOutcome::PoolMetadata { kind, outer } => {
                    let error = pool_metadata_error(kind);
                    if outer {
                        Err(error)
                    } else {
                        Ok((HealResultItem::default(), Some(error)))
                    }
                }
                MockHealObjectOutcome::LegacyAmbiguous { outer } => {
                    let error = Error::Storage(EcstoreError::DeleteRecoveryLegacyAmbiguous);
                    if outer {
                        Err(error)
                    } else {
                        Ok((HealResultItem::default(), Some(error)))
                    }
                }
                MockHealObjectOutcome::MissingObject { outer } => {
                    let error = Error::Storage(EcstoreError::FileNotFound);
                    if outer {
                        Err(error)
                    } else {
                        Ok((HealResultItem::default(), Some(error)))
                    }
                }
                MockHealObjectOutcome::MissingVersion => {
                    Ok((HealResultItem::default(), Some(Error::Storage(EcstoreError::FileVersionNotFound))))
                }
                MockHealObjectOutcome::PermissionDenied => {
                    Ok((HealResultItem::default(), Some(Error::Disk(DiskError::FileAccessDenied))))
                }
                MockHealObjectOutcome::RetiredMarkerDeferred => Ok((
                    HealResultItem::default(),
                    Some(Error::Storage(EcstoreError::retired_marker_deferred("no committed retirement record"))),
                )),
                MockHealObjectOutcome::DanglingGraceDeferred => Ok((
                    HealResultItem::default(),
                    Some(Error::Disk(DiskError::other(
                        "dangling object deletion deferred by heal grace window; retry_after_secs=3599; grace_secs=3600",
                    ))),
                )),
                MockHealObjectOutcome::UnavailableDrive(state) => Ok(unavailable_drive_heal_result(state)),
                MockHealObjectOutcome::FaultyStorageDisk(remote) => Err(Error::Storage(if remote {
                    EcstoreError::FaultyRemoteDisk
                } else {
                    EcstoreError::FaultyDisk
                })),
                MockHealObjectOutcome::InternodeHttp(status) => Err(Error::Storage(EcstoreError::from(DiskError::from(
                    rustfs_rio::new_test_internode_http_io_error(rustfs_rio::InternodeHttpErrorKind::HttpStatus(status)),
                )))),
                MockHealObjectOutcome::RetryableReadQuorum => Err(Error::Storage(EcstoreError::InsufficientReadQuorum(
                    bucket.to_string(),
                    object.to_string(),
                ))),
                MockHealObjectOutcome::RetryableLock => Ok((
                    HealResultItem::default(),
                    Some(Error::Storage(EcstoreError::Lock(rustfs_lock::LockError::AlreadyLocked {
                        resource: object.to_string(),
                        owner: "competing-writer".to_string(),
                    }))),
                )),
                MockHealObjectOutcome::RetryableLockTimeout => Ok((
                    HealResultItem::default(),
                    Some(Error::Storage(EcstoreError::Lock(rustfs_lock::LockError::Timeout {
                        resource: object.to_string(),
                        timeout: Duration::from_secs(5),
                    }))),
                )),
                MockHealObjectOutcome::RetryableSlowDown => {
                    Ok((HealResultItem::default(), Some(Error::Storage(EcstoreError::SlowDown))))
                }
                MockHealObjectOutcome::OkWithReadQuorum => Ok((
                    HealResultItem::default(),
                    Some(Error::Storage(EcstoreError::InsufficientReadQuorum(
                        bucket.to_string(),
                        object.to_string(),
                    ))),
                )),
                MockHealObjectOutcome::PermanentOther(message) => Err(Error::other(message)),
                MockHealObjectOutcome::OkWithOtherError(message) => Ok((HealResultItem::default(), Some(Error::other(message)))),
                MockHealObjectOutcome::ErrOther(message) => Err(Error::other(message)),
            };
        }
        if let Some(outcome) = self.heal_object_outcome.lock().unwrap().take() {
            return match outcome {
                MockHealObjectOutcome::PoolMetadata { kind, outer } => {
                    let error = pool_metadata_error(kind);
                    if outer {
                        Err(error)
                    } else {
                        Ok((HealResultItem::default(), Some(error)))
                    }
                }
                MockHealObjectOutcome::LegacyAmbiguous { outer } => {
                    let error = Error::Storage(EcstoreError::DeleteRecoveryLegacyAmbiguous);
                    if outer {
                        Err(error)
                    } else {
                        Ok((HealResultItem::default(), Some(error)))
                    }
                }
                MockHealObjectOutcome::MissingObject { outer } => {
                    let error = Error::Storage(EcstoreError::FileNotFound);
                    if outer {
                        Err(error)
                    } else {
                        Ok((HealResultItem::default(), Some(error)))
                    }
                }
                MockHealObjectOutcome::MissingVersion => {
                    Ok((HealResultItem::default(), Some(Error::Storage(EcstoreError::FileVersionNotFound))))
                }
                MockHealObjectOutcome::PermissionDenied => {
                    Ok((HealResultItem::default(), Some(Error::Disk(DiskError::FileAccessDenied))))
                }
                MockHealObjectOutcome::RetiredMarkerDeferred => Ok((
                    HealResultItem::default(),
                    Some(Error::Storage(EcstoreError::retired_marker_deferred("no committed retirement record"))),
                )),
                MockHealObjectOutcome::DanglingGraceDeferred => Ok((
                    HealResultItem::default(),
                    Some(Error::Disk(DiskError::other(
                        "dangling object deletion deferred by heal grace window; retry_after_secs=3599; grace_secs=3600",
                    ))),
                )),
                MockHealObjectOutcome::UnavailableDrive(state) => Ok(unavailable_drive_heal_result(state)),
                MockHealObjectOutcome::FaultyStorageDisk(remote) => Err(Error::Storage(if remote {
                    EcstoreError::FaultyRemoteDisk
                } else {
                    EcstoreError::FaultyDisk
                })),
                MockHealObjectOutcome::OkWithOtherError(message) => Ok((HealResultItem::default(), Some(Error::other(message)))),
                MockHealObjectOutcome::ErrOther(message) | MockHealObjectOutcome::PermanentOther(message) => {
                    Err(Error::other(message))
                }
                MockHealObjectOutcome::InternodeHttp(status) => Err(Error::Storage(EcstoreError::from(DiskError::from(
                    rustfs_rio::new_test_internode_http_io_error(rustfs_rio::InternodeHttpErrorKind::HttpStatus(status)),
                )))),
                MockHealObjectOutcome::RetryableReadQuorum => Err(Error::Storage(EcstoreError::InsufficientReadQuorum(
                    bucket.to_string(),
                    object.to_string(),
                ))),
                MockHealObjectOutcome::RetryableLock => Ok((
                    HealResultItem::default(),
                    Some(Error::Storage(EcstoreError::Lock(rustfs_lock::LockError::AlreadyLocked {
                        resource: object.to_string(),
                        owner: "competing-writer".to_string(),
                    }))),
                )),
                MockHealObjectOutcome::RetryableLockTimeout => Ok((
                    HealResultItem::default(),
                    Some(Error::Storage(EcstoreError::Lock(rustfs_lock::LockError::Timeout {
                        resource: object.to_string(),
                        timeout: Duration::from_secs(5),
                    }))),
                )),
                MockHealObjectOutcome::RetryableSlowDown => {
                    Ok((HealResultItem::default(), Some(Error::Storage(EcstoreError::SlowDown))))
                }
                MockHealObjectOutcome::OkWithReadQuorum => Ok((
                    HealResultItem::default(),
                    Some(Error::Storage(EcstoreError::InsufficientReadQuorum(
                        bucket.to_string(),
                        object.to_string(),
                    ))),
                )),
            };
        }
        if bucket == RUSTFS_META_BUCKET && object == format!("{BUCKET_META_PREFIX}/{DATA_USAGE_CACHE_NAME}") {
            return Ok((
                HealResultItem::default(),
                Some(Error::other(
                    "Lock error: Lock acquisition timeout for resource '.rustfs.sys/buckets/.usage-cache.bin@latest' after 5s",
                )),
            ));
        }
        if object == "object-dir/" {
            return Ok((HealResultItem::default(), Some(Error::Disk(DiskError::FileNotFound))));
        }
        if let Some(delay) = self.retry_test_success_delays.get(object) {
            tokio::time::sleep(*delay).await;
        }
        self.healed_objects.lock().unwrap().push(object.to_string());
        if let Some(bucket_incarnation_id) = self.bucket_incarnation_after_object_heal.lock().unwrap().take() {
            *self.bucket_incarnation_id.lock().unwrap() = Some(bucket_incarnation_id);
        }
        Ok((
            HealResultItem {
                object_size: 1,
                ..Default::default()
            },
            None,
        ))
    }

    async fn heal_object_with_receipt(
        &self,
        bucket: &str,
        object: &str,
        version_id: Option<&str>,
        opts: &HealOpts,
    ) -> Result<HealStorageObjectResult> {
        let (mut item, error) = self.heal_object(bucket, object, version_id, opts).await?;
        let receipt = self
            .heal_object_receipts
            .lock()
            .unwrap()
            .get_mut(object)
            .and_then(VecDeque::pop_front);
        if let Some(resolved_version_id) = receipt
            .as_ref()
            .and_then(|receipt| receipt.identity.version_id.as_deref())
            .and_then(|version| Uuid::parse_str(version).ok())
            .map(|version| *version.as_bytes())
        {
            item.resolved_version_id = Some(resolved_version_id);
        }
        item.detail = self.object_heal_detail.clone().unwrap_or_default();
        if let Some(override_item) = &self.object_heal_item {
            item = override_item.clone();
        }
        Ok(HealStorageObjectResult {
            item,
            error,
            receipt,
            corrupt_index_discarded: false,
        })
    }

    async fn heal_bucket(&self, bucket: &str, opts: &HealOpts) -> Result<HealResultItem> {
        self.bucket_heal_calls.lock().unwrap().push(bucket.to_string());
        self.bucket_heal_opts.lock().unwrap().push(*opts);
        if let Some(error) = self
            .typed_bucket_heal_errors
            .lock()
            .unwrap()
            .get_mut(bucket)
            .and_then(VecDeque::pop_front)
        {
            return Err(error);
        }
        if let Some(error) = self
            .bucket_heal_errors
            .lock()
            .unwrap()
            .get_mut(bucket)
            .and_then(VecDeque::pop_front)
        {
            return Err(error);
        }
        Ok(HealResultItem::default())
    }

    async fn recover_delete_transactions(
        &self,
        bucket: &str,
        _object: Option<&str>,
        expected: Option<Uuid>,
        _opts: &HealOpts,
    ) -> Result<Option<HealResultItem>> {
        self.delete_recovery_calls
            .lock()
            .expect("recovery calls")
            .push(bucket.to_owned());
        self.delete_recovery_incarnations
            .lock()
            .expect("recovery incarnations")
            .push(expected);
        self.delete_recovery_results
            .lock()
            .expect("recovery results")
            .remove(bucket)
            .unwrap_or(Ok(None))
    }

    async fn recover_delete_prefix_transactions(
        &self,
        bucket: &str,
        _prefix: &str,
        expected: Option<Uuid>,
        opts: &HealOpts,
    ) -> Result<Option<HealResultItem>> {
        self.recover_delete_transactions(bucket, None, expected, opts).await
    }

    async fn heal_format(&self, _dry_run: bool) -> Result<(HealResultItem, Option<Error>)> {
        *self.global_format_calls.lock().unwrap() += 1;
        if let Some(error) = self.format_error.lock().unwrap().take() {
            return Err(error);
        }
        let no_heal_required = *self.format_no_heal_required.lock().unwrap();
        let result = HealResultItem {
            after: Infos {
                drives: self
                    .global_format_ok_endpoints
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|endpoint| HealDriveInfo {
                        endpoint: endpoint.clone(),
                        state: "ok".to_string(),
                        ..Default::default()
                    })
                    .collect(),
            },
            ..Default::default()
        };
        if no_heal_required {
            Ok((result, Some(Error::Storage(EcstoreError::NoHealRequired))))
        } else {
            Ok((result, None))
        }
    }

    async fn heal_replacement_format(
        &self,
        _dry_run: bool,
        pool_index: usize,
        set_index: usize,
        targets: &[String],
    ) -> Result<(HealResultItem, Option<Error>)> {
        self.replacement_format_calls
            .lock()
            .unwrap()
            .push((pool_index, set_index, targets.to_vec()));
        if let Some((entered, release)) = &self.replacement_format_barrier {
            entered.notify_one();
            release.notified().await;
        }
        if let Some(error) = self.format_error.lock().unwrap().take() {
            return Err(error);
        }
        Ok((
            HealResultItem {
                after: Infos {
                    drives: targets
                        .iter()
                        .map(|endpoint| HealDriveInfo {
                            endpoint: endpoint.clone(),
                            state: "ok".to_string(),
                            ..Default::default()
                        })
                        .collect(),
                },
                ..Default::default()
            },
            None,
        ))
    }

    async fn list_objects_for_heal_page(
        &self,
        bucket: &str,
        prefix: &str,
        continuation_token: Option<&str>,
        _include_lifecycle_object_info: bool,
    ) -> Result<(Vec<HealListItem>, Option<String>, bool)> {
        if let Some(incarnation) = self
            .bucket_incarnation_after_listing
            .lock()
            .expect("listing incarnation")
            .take()
        {
            *self.bucket_incarnation_id.lock().expect("bucket incarnation") = Some(incarnation);
        }
        self.listed_prefixes.lock().unwrap().push(prefix.to_string());
        self.listing_tokens
            .lock()
            .expect("listing tokens")
            .push(continuation_token.map(ToOwned::to_owned));
        self.retry_test_events
            .lock()
            .expect("events")
            .push(format!("list:{}", continuation_token.unwrap_or("first")));
        let delay = self.retry_test_listing_delays.lock().expect("listing delays").pop_front();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        if let Some(pages) = &self.retry_test_pages {
            let page = continuation_token.map_or(0, |token| token.parse::<usize>().expect("test page token"));
            let next = (page + 1 < pages.len()).then(|| (page + 1).to_string());
            return Ok((pages[page].clone(), next.clone(), next.is_some()));
        }
        if let Some(remaining) = self
            .recoverable_second_page_failures
            .lock()
            .expect("listing failures")
            .as_mut()
        {
            if continuation_token.is_none() {
                return Ok((vec![heal_item("object-a")], Some("second".to_string()), true));
            }
            if *remaining > 0 {
                *remaining -= 1;
                return Err(Error::Storage(EcstoreError::InsufficientReadQuorum(
                    bucket.to_string(),
                    "page".to_string(),
                )));
            }
            return Ok((vec![heal_item("object-b")], None, false));
        }
        if self.fail_second_listing_page {
            return if continuation_token.is_none() {
                Ok((vec![heal_item("object-a")], Some("next-page".to_string()), true))
            } else {
                Err(Error::other("listing unavailable"))
            };
        }
        if *self.truncate_without_token.lock().unwrap() {
            return Ok((vec![heal_item("object-a")], None, true));
        }

        let mut listed = self.listed.lock().unwrap();
        if continuation_token.is_none() && (!*listed || self.list_each_bucket) {
            *listed = true;
            let objects = if bucket == RUSTFS_META_BUCKET {
                vec![
                    heal_item(&format!("{BUCKET_META_PREFIX}/{DATA_USAGE_CACHE_NAME}")),
                    heal_item(&format!("{BUCKET_META_PREFIX}/bucket-metadata.bin")),
                ]
            } else if prefix == "logs/" {
                vec![heal_item("logs/object-a"), heal_item("logs/object-b")]
            } else if *self.include_object_dir_candidate.lock().unwrap() {
                vec![heal_item("object-a"), heal_item("object-dir/"), heal_item("object-b")]
            } else {
                vec![heal_item("object-a"), heal_item("object-b")]
            };
            Ok((objects, None, false))
        } else {
            Ok((Vec::new(), None, false))
        }
    }

    async fn heal_erasure_set_scopes(&self, _opts: &HealOpts) -> Result<Option<Vec<(usize, usize)>>> {
        let scopes = self.erasure_set_scopes.lock().unwrap().clone();
        Ok((!scopes.is_empty()).then_some(scopes))
    }

    async fn list_versions_for_heal_page_disk_walk(
        &self,
        set_disk_id: &str,
        _bucket: &str,
        _prefix: &str,
        continuation_token: Option<&str>,
        _include_lifecycle_object_info: bool,
        _emit_corrupt_entries: bool,
    ) -> Result<(Vec<HealListItem>, Option<String>, bool)> {
        self.disk_walk_calls.lock().unwrap().push(set_disk_id.to_string());
        if continuation_token.is_some() {
            return Ok((Vec::new(), None, false));
        }
        Ok((
            self.disk_walk_items
                .lock()
                .expect("disk-walk items")
                .clone()
                .unwrap_or_else(|| vec![heal_item(&format!("{set_disk_id}-object"))]),
            None,
            false,
        ))
    }

    async fn get_disk_for_resume(&self, _set_disk_id: &str) -> Result<DiskStore> {
        self.resume_disk
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| Error::other("not implemented in tests"))
    }

    async fn get_disk_for_resume_excluding(&self, set_disk_id: &str, _excluded_targets: &[String]) -> Result<DiskStore> {
        self.get_disk_for_resume(set_disk_id).await
    }

    async fn get_replacement_resume_disk(
        &self,
        _set_disk_id: &str,
        _task_id: &str,
        _excluded_targets: &[String],
    ) -> Result<crate::heal::storage::ReplacementResumeDisk> {
        if let Some(disk) = self.replacement_resume_disk.lock().unwrap().clone() {
            return Ok(crate::heal::storage::ReplacementResumeDisk::Existing(disk));
        }
        Ok(crate::heal::storage::ReplacementResumeDisk::Fresh)
    }

    async fn replacement_target_identities(
        &self,
        targets: &[String],
    ) -> Result<Vec<crate::heal::resume::ReplacementTargetIdentity>> {
        if !*self.replacement_target_identities_ready.lock().unwrap() {
            return Err(Error::other("replacement target is not ready"));
        }
        if let Some(identities) = self.replacement_target_identity_sequences.lock().unwrap().pop_front() {
            return Ok(identities);
        }
        Ok(targets
            .iter()
            .map(|endpoint| crate::heal::resume::ReplacementTargetIdentity {
                endpoint: endpoint.clone(),
                canonical_path: format!("/replacement/{endpoint}"),
                physical_device_ids: vec![endpoint.clone()],
                filesystem_identity: format!("identity-{endpoint}"),
            })
            .collect())
    }

    async fn replacement_execution(&self, targets: &[String]) -> Result<Arc<crate::heal::storage::ReplacementExecution>> {
        if let Some(execution) = self.replacement_execution_fixture.lock().unwrap().take() {
            return Ok(execution);
        }
        if !*self.replacement_target_identities_ready.lock().unwrap() {
            return Err(Error::other("replacement target is not ready"));
        }
        let identities = self.replacement_target_identity_sequences.lock().unwrap().front().cloned();
        let identities = match identities {
            Some(identities) => identities,
            None => self.replacement_target_identities(targets).await?,
        };
        Ok(crate::heal::storage::ReplacementExecution::for_test(Vec::new(), identities))
    }
}

#[tokio::test]
async fn replacement_dropped_waiter_keeps_executor_until_format_and_failure_persistence_finish() {
    let directory = TempDir::new().expect("survivor root");
    let disk = make_resume_disk(&directory).await;
    let identity = replacement_identity("replacement-a", "device-a", "mount-a");
    let execution = crate::heal::storage::ReplacementExecution::for_test(Vec::new(), vec![identity.clone()]);
    let ownership = Arc::downgrade(&execution);
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(Uuid::from_u128(1))),
        replacement_target_identities_ready: Mutex::new(true),
        replacement_target_identity_sequences: Mutex::new(VecDeque::from([vec![identity.clone()], vec![identity]])),
        replacement_execution_fixture: Mutex::new(Some(execution)),
        replacement_format_barrier: Some((entered.clone(), release.clone())),
        resume_disk: Mutex::new(Some(disk.clone())),
        ..Default::default()
    });
    let mut request = directory_backed_replacement_request();
    request.heal_endpoints = vec!["replacement-a".to_string()];
    let task = Arc::new(HealTask::from_request(request, storage.clone()));
    let waiter = tokio::spawn({
        let task = task.clone();
        async move { task.execute().await }
    });
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("owned format I/O must start");
    waiter.abort();
    assert!(waiter.await.expect_err("waiter aborted").is_cancelled());
    task.cancel_token.cancel();
    assert!(ownership.upgrade().is_some(), "issued format I/O still owns execution");
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        while ownership.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("executor drains after storage completes");
    let state = ResumeManager::load_replacement_intent(disk, &task.id)
        .await
        .expect("failure state")
        .get_state()
        .await;
    assert!(
        state.error_message.as_deref().is_some_and(|error| error.contains("cancel")),
        "{:?}",
        state.error_message
    );
    assert!(!task.replacement_is_running());
    assert!(storage.bucket_heal_calls.lock().unwrap().is_empty());
    assert!(storage.heal_object_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn replacement_startup_and_scanner_decision_reuses_the_same_successor() {
    let anchor_dir = TempDir::new().expect("anchor");
    let anchor = make_resume_disk(&anchor_dir).await;
    let target_dir = TempDir::new().expect("target");
    let target = make_resume_disk(&target_dir).await;
    let id = Uuid::new_v4().to_string();
    let old = replacement_identity("replacement-a", "same-device", "old-mount");
    let current = replacement_identity("replacement-a", "same-device", "new-mount");
    let parent = ResumeManager::new_replacement_intent(
        anchor.clone(),
        id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket-a".to_string()],
        vec!["replacement-a".to_string()],
        vec![old],
    )
    .await
    .expect("pre-reboot generation");
    target
        .write_all(
            crate::heal::RUSTFS_META_BUCKET,
            crate::heal::HEALING_MARKER_PATH,
            format!("pool_0_set_0:{id}").into(),
        )
        .await
        .expect("old marker");
    let make_storage = || MockStorage {
        replacement_target_identities_ready: Mutex::new(true),
        replacement_target_identity_sequences: Mutex::new(VecDeque::from([vec![current.clone()]])),
        replacement_execution_fixture: Mutex::new(Some(crate::heal::storage::ReplacementExecution::for_test(
            vec![target.clone()],
            vec![current.clone()],
        ))),
        ..Default::default()
    };
    let first = parent
        .resolve_replacement_recovery(&make_storage())
        .await
        .expect("startup decision");
    let reloaded = ResumeManager::load_replacement_intent(anchor.clone(), &id)
        .await
        .expect("scanner reads durable authority");
    let second = reloaded
        .resolve_replacement_recovery(&make_storage())
        .await
        .expect("scanner decision");
    assert_eq!(first.task_id, second.task_id);
    assert_ne!(first.task_id, id);
    assert_eq!(first.replacement_phase, ReplacementPhase::OwnershipPending);
    assert!(first.resume_cursor.is_none());
    assert_eq!(first.replacement_target_identities, vec![current]);
}

#[tokio::test]
async fn replacement_failure_persistence_retains_both_errors() {
    let directory = TempDir::new().expect("unavailable intent anchor");
    let disk = make_resume_disk(&directory).await;
    let task = HealTask::from_request(directory_backed_replacement_request(), Arc::new(MockStorage::default()));
    *task.replacement_resume_disk.write().await = Some(disk);
    let error = task
        .persist_replacement_result(Err(Error::other("original marker conflict")))
        .await
        .expect_err("persistence failed");
    let Error::ReplacementFailurePersistence { failure, persistence } = error else {
        panic!("failure persistence must expose both errors");
    };
    assert!(failure.to_string().contains("original marker conflict"));
    assert!(!persistence.to_string().is_empty());
}

#[tokio::test]
async fn replacement_format_failures_keep_the_durable_budget_across_new_executors() {
    // backlog#2902: the rebuild budget counts attempts after the target is
    // formatted. A failed format keeps its durable reason and leaves the
    // budget intact, whether one executor retries or a new one is admitted.
    let directory = TempDir::new().expect("survivor root");
    let disk = make_resume_disk(&directory).await;
    let mut request = directory_backed_replacement_request();
    request.heal_endpoints = vec!["replacement-a".to_string()];
    for _attempt in 1..=3 {
        let storage = Arc::new(MockStorage {
            bucket_incarnation_id: Mutex::new(Some(Uuid::from_u128(1))),
            replacement_target_identities_ready: Mutex::new(true),
            resume_disk: Mutex::new(Some(disk.clone())),
            format_error: Mutex::new(Some(Error::other("injected format failure"))),
            ..Default::default()
        });
        let task = HealTask::from_request(request.clone(), storage.clone());
        assert!(
            task.execute()
                .await
                .expect_err("format fails")
                .to_string()
                .contains("format failure")
        );
        let state = ResumeManager::load_replacement_intent(disk.clone(), &task.id)
            .await
            .expect("durable failure")
            .get_state()
            .await;
        assert_eq!(state.retry_count, 0, "a pre-format failure must not spend a rebuild attempt");
        assert!(state.can_retry());
        assert!(
            state
                .error_message
                .as_deref()
                .is_some_and(|message| message.contains("format failure")),
            "the durable reason is retained for status: {:?}",
            state.error_message
        );
        assert_eq!(state.replacement_phase, ReplacementPhase::Intent);
        assert_eq!(storage.replacement_format_calls.lock().unwrap().len(), 1);
        assert!(storage.bucket_heal_calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn scoped_object_heal_slowdown_is_not_treated_as_deleted() {
    let storage = Arc::new(MockStorage {
        object_exists: Mutex::new(Some(true)),
        heal_object_outcome: Mutex::new(Some(MockHealObjectOutcome::RetryableSlowDown)),
        ..Default::default()
    });
    let task = HealTask::from_request(
        HealRequest::new(
            HealType::Object {
                bucket: "bucket".to_string(),
                object: "object".to_string(),
                version_id: None,
            },
            HealOptions {
                pool_index: Some(0),
                set_index: Some(1),
                ..Default::default()
            },
            HealPriority::Normal,
        ),
        storage.clone(),
    );

    let err = task.execute().await.expect_err("SlowDown must fail the current heal attempt");

    assert!(matches!(err, Error::Storage(EcstoreError::SlowDown)));
    assert!(matches!(task.get_status().await, HealTaskStatus::Failed { .. }));
    let opts = storage
        .object_heal_opts
        .lock()
        .expect("heal options lock should be available");
    assert_eq!(opts[0].pool, Some(0));
    assert_eq!(opts[0].set, Some(1));
    assert!(!opts[0].read_repair);
}

#[tokio::test]
async fn read_repair_object_heal_sets_read_repair_option() {
    let storage = Arc::new(MockStorage::default());
    let mut request = HealRequest::object("bucket".to_string(), "object".to_string(), Some("version-a".to_string()));
    request.source = HealRequestSource::ReadRepair;
    let task = HealTask::from_request(request, storage.clone());

    task.execute().await.expect("read-repair object heal should complete");

    let opts = storage.object_heal_opts.lock().unwrap();
    assert_eq!(opts.len(), 1);
    assert!(opts[0].read_repair);
    assert!(!opts[0].no_lock);
}

fn healthy_legacy_heal_item() -> HealResultItem {
    use rustfs_madmin::heal_commands::{HealDriveInfo, Infos};
    let drives = vec![HealDriveInfo {
        state: "ok".to_owned(),
        ..Default::default()
    }];
    HealResultItem {
        legacy_identity_unverified: true,
        resolved_version_id: Some([0; 16]),
        disk_count: 1,
        detail: rustfs_heal_contracts::heal_channel::LEGACY_OBJECT_IDENTITY_UNVERIFIED_DETAIL.to_owned(),
        before: Infos { drives: drives.clone() },
        after: Infos { drives },
        ..Default::default()
    }
}

#[tokio::test]
async fn mrf_legacy_repair_completes_unverified_without_second_deep() {
    let mut item = healthy_legacy_heal_item();
    item.before.drives[0].state = "missing".to_owned();
    item.object_size = 8192;
    let (task, storage) = mrf_task_for_item("legacy-repaired", item);

    let error = task
        .execute()
        .await
        .expect_err("physical repair cannot certify legacy identity");
    assert!(matches!(error, Error::LegacyMrfUnverified { .. }), "{error:?}");
    assert_eq!(task.get_status().await, HealTaskStatus::Completed);
    let outcome = task.get_outcome().await;
    assert_eq!(outcome.execution, HealExecutionOutcome::Completed);
    assert_eq!(outcome.counters.unknown, 1);
    assert_eq!(outcome.counters.healed, 0);
    assert_eq!(outcome.counters.failed, 0);
    assert!(matches!(outcome.objects[0].disposition, HealObjectDisposition::Unknown));
    let items = task.get_seqed_result_items().await;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].1.drives_healed(), Some(1));
    assert_eq!(items[0].1.object_size, 8192);
    let opts = storage.object_heal_opts.lock().expect("physical repair options");
    assert_eq!(opts.len(), 1, "the first completed repair must supply the terminal classification");
    assert_eq!(opts[0].scan_mode, HealScanMode::Deep);
}

fn mrf_task_for_item(object: &str, item: HealResultItem) -> (HealTask, Arc<MockStorage>) {
    let incarnation = Uuid::new_v4();
    let storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(incarnation)),
        object_heal_item: Some(item),
        ..Default::default()
    });
    let mut request = HealRequest::object("bucket-a".to_owned(), object.to_owned(), None);
    request.source = HealRequestSource::Mrf;
    request.expected_mrf_bucket_incarnation_id = Some(incarnation);
    (HealTask::from_request(request, storage.clone()), storage)
}

#[tokio::test]
async fn durable_mrf_slowdown_remains_retryable_without_a_storage_receipt() {
    let (task, storage) = mrf_task_for_item("object", HealResultItem::default());
    *storage.heal_object_outcome.lock().unwrap() = Some(MockHealObjectOutcome::RetryableSlowDown);

    let error = task
        .execute()
        .await
        .expect_err("a failed repair cannot discharge the responsibility");
    assert!(matches!(error, Error::Storage(EcstoreError::SlowDown)), "{error:?}");
    assert!(error.is_recoverable_heal());
    assert_eq!(task.get_outcome().await.counters.healed, 0);
}

#[tokio::test]
async fn durable_mrf_grace_remains_owned_by_the_responsibility() {
    let (task, storage) = mrf_task_for_item("object", HealResultItem::default());
    *storage.heal_object_outcome.lock().unwrap() = Some(MockHealObjectOutcome::DanglingGraceDeferred);

    let error = task.execute().await.expect_err("grace must retain the responsibility");
    assert!(error.is_dangling_delete_grace());
    assert!(!error.is_recoverable_heal());
    assert_eq!(task.get_outcome().await.counters.healed, 0);
}

#[tokio::test]
async fn durable_mrf_unverified_object_names_cannot_change_retry_classification() {
    for object in ["ordinary", "timed out", "network error", "file not found"] {
        let (task, _) = mrf_task_for_item(object, HealResultItem::default());
        let error = task
            .execute()
            .await
            .expect_err("missing proof must retain the responsibility");
        assert!(
            matches!(crate::error::classify_heal_error(&error), crate::error::HealErrorClass::Permanent),
            "case={object}: {error}"
        );
        assert!(!error.is_recoverable_heal(), "case={object}: {error}");
        assert!(!error.is_object_absent(), "case={object}: {error}");
        assert_eq!(task.get_outcome().await.counters.healed, 0);
    }
}

#[tokio::test]
async fn mrf_legacy_verification_pending_is_a_completed_unverified_attempt() {
    let (task, _) = mrf_task_for_item("legacy-pending", healthy_legacy_heal_item());
    let error = task.execute().await.expect_err("unverified result must retain MRF ownership");
    assert!(matches!(error, Error::LegacyMrfUnverified { .. }));
    assert!(!error.is_recoverable_heal());
    assert_eq!(task.get_status().await, HealTaskStatus::Completed);
    let outcome = task.get_outcome().await;
    assert_eq!(outcome.execution, HealExecutionOutcome::Completed);
    assert_eq!(outcome.counters.unknown, 1);
    assert_eq!(outcome.counters.failed, 0);
    assert_eq!(outcome.counters.healed, 0);
    assert_eq!(outcome.counters.unchanged, 0);
    assert!(matches!(outcome.objects[0].disposition, HealObjectDisposition::Unknown));
    let (status, detail) = outcome.legacy_status("finished", None);
    assert_eq!(status, "finished");
    assert!(
        detail
            .expect("visible unverified result")
            .contains("authoritative storage proof is unavailable")
    );
}

#[tokio::test]
async fn mrf_legacy_object_names_cannot_change_retry_classification() {
    for object in [
        "ordinary",
        "timed out",
        "network error",
        "file not found",
        "lock acquisition timeout",
    ] {
        let (task, _) = mrf_task_for_item(object, healthy_legacy_heal_item());
        let error = task.execute().await.expect_err("proofless legacy check remains unverified");
        assert!(
            !error.is_recoverable_heal(),
            "object name must not schedule a repeated deep check: {object}"
        );
        assert!(!error.is_object_absent());
        assert!(matches!(error, Error::LegacyMrfUnverified { .. }));
        assert_eq!(
            error.to_string(),
            format!(
                "Independent verification unavailable for legacy object bucket-a/{object}; durable MRF responsibility retained"
            )
        );
    }
}

#[tokio::test]
async fn mrf_legacy_pause_requires_storage_owned_healthy_deep_result() {
    for case in [
        "qualified",
        "text_only",
        "repaired",
        "empty",
        "unhealthy",
        "unaligned",
        "wrong_endpoint",
        "wrong_disk_count",
        "wrong_version",
        "unknown_version",
        "versioned",
        "versioned_mismatch",
        "receipt",
        "storage_error",
        "dry_run",
    ] {
        let mut item = healthy_legacy_heal_item();
        let requested_version = Uuid::new_v4();
        match case {
            "qualified" => item.detail = "updated diagnostic wording".to_owned(),
            "text_only" => item.legacy_identity_unverified = false,
            "repaired" => item.before.drives[0].state = "missing".to_owned(),
            "empty" => {
                item.before.drives.clear();
                item.after.drives.clear();
            }
            "unhealthy" => {
                item.before.drives[0].state = "missing".to_owned();
                item.after.drives[0].state = "missing".to_owned();
            }
            "unaligned" => item.before.drives.clear(),
            "wrong_endpoint" => item.before.drives[0].endpoint = "another-disk".to_owned(),
            "wrong_disk_count" => item.disk_count = 4,
            "wrong_version" => item.resolved_version_id = Some(*Uuid::new_v4().as_bytes()),
            "unknown_version" => item.resolved_version_id = None,
            "versioned" => item.resolved_version_id = Some(*requested_version.as_bytes()),
            "versioned_mismatch" => item.resolved_version_id = Some(*Uuid::new_v4().as_bytes()),
            _ => {}
        }
        let (mut task, storage) = mrf_task_for_item("object", item);
        if matches!(case, "versioned" | "versioned_mismatch")
            && let HealType::Object { version_id, .. } = &mut task.heal_type
        {
            *version_id = Some(requested_version.to_string());
        }
        if case == "receipt" {
            storage.heal_object_receipts.lock().expect("receipt fixture").insert(
                "object".to_owned(),
                VecDeque::from([object_receipt(
                    "object",
                    None,
                    HealObjectDisposition::Repaired,
                    Uuid::new_v4(),
                )]),
            );
        }
        if case == "storage_error" {
            *storage.heal_object_outcome.lock().expect("storage error fixture") = Some(MockHealObjectOutcome::OkWithReadQuorum);
        }
        task.options.dry_run = case == "dry_run";
        let error = task
            .execute()
            .await
            .expect_err("legacy result cannot discharge a durable responsibility");
        let qualifies = matches!(case, "qualified" | "repaired" | "versioned");
        assert_eq!(matches!(error, Error::LegacyMrfUnverified { .. }), qualifies, "case={case}");
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.counters.healed, 0);
        if qualifies {
            assert_eq!(task.get_status().await, HealTaskStatus::Completed);
            assert_eq!(outcome.counters.unknown, 1);
            if case == "qualified" {
                assert_eq!(outcome.objects[0].detail.as_deref(), Some("updated diagnostic wording"));
            }
            let opts = storage.object_heal_opts.lock().expect("storage options");
            assert_eq!(opts.len(), 1);
            assert_eq!(opts[0].scan_mode, HealScanMode::Deep);
        } else {
            assert!(matches!(task.get_status().await, HealTaskStatus::Failed { .. }), "case={case}");
            let reason = match case {
                "text_only" => "storage returned no verified receipt or legacy identity observation",
                "empty" | "unaligned" | "wrong_disk_count" => "drive report is incomplete",
                "unhealthy" => "a reported drive is not healthy",
                "wrong_endpoint" => "drive report endpoints changed",
                "wrong_version" | "unknown_version" | "versioned_mismatch" => "selected version does not match",
                "receipt" => "storage receipt did not verify the requested identity and disposition",
                "storage_error" | "dry_run" => continue,
                _ => panic!("unexpected case {case}"),
            };
            assert!(
                matches!(
                    &error,
                    Error::MrfStorageProofUnavailable { target, reason: actual }
                        if target == "bucket-a/object" && *actual == reason
                ),
                "case={case}: {error:?}"
            );
            assert!(error.to_string().ends_with(reason), "case={case}: {error}");
        }
    }
}

#[tokio::test]
async fn durable_mrf_heal_rejects_a_recreated_bucket_before_storage_heal() {
    let original_incarnation = Uuid::new_v4();
    let recreated_incarnation = Uuid::new_v4();
    let storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(recreated_incarnation)),
        ..Default::default()
    });
    let mut request = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    request.source = HealRequestSource::Mrf;
    request.expected_mrf_bucket_incarnation_id = Some(original_incarnation);
    let task = HealTask::from_request(request, storage.clone());

    let result = task.heal_object("bucket", "object", None).await;

    assert!(matches!(
        result,
        Err(Error::StaleBucketIncarnation { expected: Some(id), .. }) if id == original_incarnation
    ));
    assert!(storage.heal_object_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn durable_mrf_stale_incarnation_object_name_cannot_change_retry_classification() {
    for object in ["timed out", "network error", "ordinary"] {
        let original_incarnation = Uuid::new_v4();
        let recreated_incarnation = Uuid::new_v4();
        let storage = Arc::new(MockStorage {
            bucket_incarnation_id: Mutex::new(Some(recreated_incarnation)),
            ..Default::default()
        });
        let mut request = HealRequest::object("bucket".to_owned(), object.to_owned(), None);
        request.source = HealRequestSource::Mrf;
        request.expected_mrf_bucket_incarnation_id = Some(original_incarnation);
        request.options.pool_index = Some(0);
        request.options.set_index = Some(1);
        let task = HealTask::from_request(request, storage.clone());

        let error = task
            .execute()
            .await
            .expect_err("a recreated bucket must reject the old MRF responsibility");
        assert!(
            !error.is_recoverable_heal(),
            "user-controlled object names must not make a stale incarnation retryable: {object}"
        );
        assert!(
            matches!(
                &error,
                Error::StaleBucketIncarnation { bucket, expected }
                    if bucket == "bucket" && *expected == Some(original_incarnation)
            ),
            "the failure must retain the original bucket incarnation: {error:?}"
        );
        assert!(
            matches!(crate::error::classify_heal_error(&error), crate::error::HealErrorClass::Aborted),
            "stale responsibility must be classified independently of the object name"
        );
        assert!(
            storage.heal_object_calls.lock().expect("object heal calls").is_empty(),
            "an old responsibility must not reach storage repair in the recreated bucket"
        );
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.counters.healed, 0, "a stale task cannot claim a repair");
        assert!(
            outcome.objects.iter().all(|item| !matches!(
                &item.disposition,
                HealObjectDisposition::Repaired
                    | HealObjectDisposition::VerifiedHealthy
                    | HealObjectDisposition::AuthoritativelyAbsent
            )),
            "the stale task must not produce a positive repair proof"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn read_repair_object_heal_is_not_failed_by_flat_task_timeout() {
    let storage = Arc::new(MockStorage {
        block_heal_object: Mutex::new(true),
        ..Default::default()
    });
    let mut request = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    request.source = HealRequestSource::ReadRepair;
    request.options.timeout = Some(Duration::from_millis(1));
    let task = HealTask::from_request(request, storage.clone());
    // Isolate the storage boundary from preflight's separately enforced budget.
    let execution = task.heal_object("bucket", "object", None);
    tokio::pin!(execution);
    assert!(futures::poll!(&mut execution).is_pending());
    assert!(storage.object_heal_opts.lock().expect("heal options")[0].read_repair);

    *task.task_start_instant.write().await = Some(task.runtime().now_instant() - Duration::from_millis(2));
    assert!(matches!(task.remaining_timeout().await, Err(Error::TaskTimeout)));
    tokio::time::advance(Duration::from_millis(20)).await;
    assert!(
        futures::poll!(&mut execution).is_pending(),
        "read repair must remain in storage after the flat task budget expires"
    );
}

#[tokio::test(start_paused = true)]
async fn non_read_repair_object_heal_still_uses_flat_timeout() {
    let storage = Arc::new(MockStorage {
        block_heal_object: Mutex::new(true),
        ..Default::default()
    });
    let mut request = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    request.options.timeout = Some(Duration::from_millis(1));
    let task = HealTask::from_request(request, storage.clone());
    let execution = task.heal_object("bucket", "object", None);
    tokio::pin!(execution);
    assert!(futures::poll!(&mut execution).is_pending());
    assert!(!storage.object_heal_opts.lock().expect("heal options")[0].read_repair);
    tokio::time::advance(Duration::from_millis(20)).await;
    assert!(matches!(futures::poll!(&mut execution), std::task::Poll::Ready(Err(Error::TaskTimeout))));
}

#[tokio::test]
async fn read_repair_preflight_still_rejects_an_expired_task_budget() {
    let storage = Arc::new(MockStorage::default());
    let mut request = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    request.source = HealRequestSource::ReadRepair;
    request.options.timeout = Some(Duration::from_millis(1));
    let task = HealTask::from_request(request, storage.clone());
    *task.task_start_instant.write().await = Some(task.runtime().now_instant() - Duration::from_millis(2));

    assert!(matches!(task.heal_object("bucket", "object", None).await, Err(Error::TaskTimeout)));
    assert!(storage.object_heal_opts.lock().expect("heal options").is_empty());
}

async fn make_resume_disk(temp: &TempDir) -> DiskStore {
    let disk_path = temp.path().join("test_disk");
    std::fs::create_dir_all(&disk_path).expect("test disk directory should be created");
    let endpoint = Endpoint::try_from(disk_path.to_string_lossy().as_ref()).expect("test disk endpoint should be valid");
    let disk = new_disk(
        &endpoint,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .expect("test disk should initialize");
    let metadata_volume = disk.make_volume(RUSTFS_META_BUCKET).await;
    assert!(
        matches!(metadata_volume, Ok(()) | Err(DiskError::VolumeExists)),
        "metadata volume should exist: {metadata_volume:?}"
    );
    disk
}

#[tokio::test]
async fn test_recursive_bucket_heal_visits_objects() {
    let storage = Arc::new(MockStorage::default());
    let request = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket-a".to_string(),
        },
        HealOptions {
            recursive: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    task.heal_bucket("bucket-a")
        .await
        .expect("recursive bucket heal should succeed");

    assert_eq!(
        storage.healed_objects.lock().unwrap().as_slice(),
        ["object-a".to_string(), "object-b".to_string()]
    );
    let progress = task.get_progress().await;
    assert_eq!(progress.objects_scanned, 2);
    assert_eq!(progress.objects_healed, 2);
    let result_items = task.get_result_items().await;
    assert_eq!(result_items.len(), 3);
    assert_eq!(result_items.iter().filter(|item| item.object_size == 1).count(), 2);
}

#[tokio::test]
async fn recursive_bucket_heal_uses_each_erasure_set_union_scope() {
    let storage = Arc::new(MockStorage {
        erasure_set_scopes: Mutex::new(vec![(0, 0), (1, 2)]),
        ..Default::default()
    });
    let request = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket-a".to_string(),
        },
        HealOptions {
            recursive: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    task.heal_bucket("bucket-a")
        .await
        .expect("recursive bucket heal should consume every selected set union");

    assert_eq!(
        storage.disk_walk_calls.lock().unwrap().as_slice(),
        ["pool_0_set_0".to_string(), "pool_1_set_2".to_string()]
    );
    assert_eq!(
        storage.healed_objects.lock().unwrap().as_slice(),
        ["pool_0_set_0-object".to_string(), "pool_1_set_2-object".to_string()]
    );
    assert!(
        !*storage.listed.lock().unwrap(),
        "read-quorum listing must not hide returning-disk candidates"
    );
    let object_opts = storage.object_heal_opts.lock().unwrap();
    assert_eq!(object_opts.len(), 2);
    assert_eq!((object_opts[0].pool, object_opts[0].set), (Some(0), Some(0)));
    assert_eq!((object_opts[1].pool, object_opts[1].set), (Some(1), Some(2)));
}

#[tokio::test]
async fn result_items_are_bounded_and_report_truncation() {
    let storage = Arc::new(MockStorage::default());
    let task = HealTask::from_request(HealRequest::bucket("bucket-a".to_string()), storage);

    for _ in 0..=MAX_RETAINED_HEAL_RESULT_ITEMS {
        task.record_result_item(HealResultItem::default()).await;
    }

    assert_eq!(task.get_result_items().await.len(), MAX_RETAINED_HEAL_RESULT_ITEMS);
    assert!(task.result_items_truncated());
}

// HS-06 (backlog#1870): incremental result windows.
#[tokio::test]
async fn result_items_do_not_publish_or_consume_a_sequence_before_append() {
    let task = HealTask::from_request(HealRequest::bucket("bucket-a".to_string()), Arc::new(MockStorage::default()));
    let read = task.result_items.read().await;
    {
        let pending = task.record_result_item(HealResultItem::default());
        tokio::pin!(pending);
        assert!(futures::poll!(&mut pending).is_pending());
        assert_eq!(task.result_seq_cursors(), (1, 1));
    }
    drop(read);
    task.record_result_item(HealResultItem::default()).await;
    let observed = task.get_result_items_since(Some(0)).await;
    assert_eq!((observed.items.len(), observed.next_seq, observed.min_seq), (1, 2, 1));
}

#[tokio::test]
async fn result_items_seq_is_monotonic_and_incremental_slices_work() {
    let storage = Arc::new(MockStorage::default());
    let task = HealTask::from_request(HealRequest::bucket("bucket-a".to_string()), storage);

    for round in 0..5u64 {
        let item = HealResultItem {
            object_size: round as usize,
            ..Default::default()
        };
        task.record_result_item(item).await;
    }

    let full = task.get_result_items_since(None).await;
    assert_eq!(full.items.len(), 5, "None keeps the full-snapshot semantics");
    assert_eq!(full.next_seq, 6, "next_seq is one past the last assigned");
    assert_eq!(full.min_seq, 1, "nothing was evicted yet");
    assert!(!full.lagged);

    // Incremental: only items newer than the cursor.
    let incremental = task.get_result_items_since(Some(3)).await;
    assert_eq!(
        incremental.items.iter().map(|item| item.object_size).collect::<Vec<_>>(),
        vec![3, 4],
        "only sequences greater than the cursor are returned"
    );
    assert_eq!(incremental.next_seq, 6);

    // A cursor at the head is not lagging.
    assert!(!task.get_result_items_since(Some(0)).await.lagged);
}

#[tokio::test]
async fn result_items_window_slide_moves_min_seq_and_flags_lagging_cursors() {
    let storage = Arc::new(MockStorage::default());
    let task = HealTask::from_request(HealRequest::bucket("bucket-a".to_string()), storage);

    // Fill the window completely, then push two more items: seq 1 and 2
    // are evicted by the slide.
    for _ in 0..(MAX_RETAINED_HEAL_RESULT_ITEMS + 2) {
        task.record_result_item(HealResultItem::default()).await;
    }

    let full = task.get_result_items_since(None).await;
    assert_eq!(full.items.len(), MAX_RETAINED_HEAL_RESULT_ITEMS);
    assert_eq!(full.min_seq, 3, "each evicted head item moved the oldest-available cursor");
    assert!(task.result_items_truncated());

    // A client still polling from before the eviction is lagging.
    let lagging = task.get_result_items_since(Some(0)).await;
    assert!(lagging.lagged, "a cursor behind min_seq must be flagged");
    assert_eq!(lagging.min_seq, 3, "the response tells the client where to restart");

    // A cursor inside the window is fine.
    assert!(!task.get_result_items_since(Some(3)).await.lagged);

    // The lagging client restarts from min_seq and gets the full window.
    let catch_up = task.get_result_items_since(Some(3)).await;
    assert_eq!(catch_up.items.len(), MAX_RETAINED_HEAL_RESULT_ITEMS - 1);
    assert!(!catch_up.lagged);
}

#[tokio::test]
async fn test_recursive_bucket_heal_skips_object_dir_candidates() {
    let storage = Arc::new(MockStorage {
        include_object_dir_candidate: Mutex::new(true),
        ..Default::default()
    });
    let request = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket-a".to_string(),
        },
        HealOptions {
            recursive: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    task.heal_bucket("bucket-a")
        .await
        .expect("recursive bucket heal should skip object-dir candidates");

    assert_eq!(
        storage.healed_objects.lock().unwrap().as_slice(),
        ["object-a".to_string(), "object-b".to_string()]
    );
    let progress = task.get_progress().await;
    assert_eq!(progress.objects_scanned, 3);
    assert_eq!(progress.objects_healed, 3);
    assert_eq!(progress.objects_failed, 0);
}

#[tokio::test]
async fn test_recursive_bucket_heal_treats_missing_continuation_token_as_end() {
    use crate::heal::outcome::{HealExecutionOutcome, HealTraversalCoverage};

    // A version listing can report the final page as truncated with no
    // continuation token. That is treated as end-of-listing (not an error),
    // so the returned page is healed and the pass terminates cleanly instead
    // of erroring or looping forever.
    let storage = Arc::new(MockStorage {
        truncate_without_token: Mutex::new(true),
        ..Default::default()
    });
    let request = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket-a".to_string(),
        },
        HealOptions {
            recursive: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("truncated-without-token must terminate cleanly, not loop or error");

    assert_eq!(task.get_status().await, HealTaskStatus::Completed);
    let outcome = task.get_outcome().await;
    assert_eq!(outcome.execution, HealExecutionOutcome::Completed);
    assert_eq!(outcome.coverage, HealTraversalCoverage::Complete);
    assert_eq!(outcome.counters.processed, 1);

    assert_eq!(
        storage.healed_objects.lock().unwrap().as_slice(),
        ["object-a".to_string()],
        "the returned page is healed exactly once and the scan ends"
    );
}

#[tokio::test]
async fn test_cluster_heal_visits_bucket_objects() {
    let storage = Arc::new(MockStorage::default());
    let request = HealRequest::new(
        HealType::Cluster,
        HealOptions {
            recursive: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    task.execute().await.expect("cluster heal should visit bucket objects");

    assert_eq!(
        storage.healed_objects.lock().unwrap().as_slice(),
        ["object-a".to_string(), "object-b".to_string(), POOL_META_NAME.to_string()]
    );
    assert!(matches!(task.get_status().await, HealTaskStatus::Completed));
}

#[tokio::test]
async fn cluster_recreate_heals_pool_metadata_after_user_buckets() {
    let storage = Arc::new(MockStorage::default());
    let request = HealRequest::new(
        HealType::Cluster,
        HealOptions {
            recursive: true,
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("cluster recreate heal should include pool metadata");

    assert_eq!(
        storage.heal_object_calls.lock().expect("object calls").as_slice(),
        ["object-a".to_string(), "object-b".to_string(), POOL_META_NAME.to_string()]
    );
    let opts = storage.object_heal_opts.lock().expect("object opts");
    assert!(opts.last().expect("pool metadata opts").recreate);
}

#[tokio::test]
async fn cluster_recreate_fails_when_pool_metadata_heal_fails() {
    let storage = Arc::new(MockStorage::default());
    storage.heal_object_outcomes.lock().expect("object outcomes").insert(
        POOL_META_NAME.to_string(),
        VecDeque::from([MockHealObjectOutcome::ErrOther("pool metadata missing")]),
    );
    let request = HealRequest::new(
        HealType::Cluster,
        HealOptions {
            recursive: true,
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    let err = task
        .execute()
        .await
        .expect_err("cluster recreate heal must not hide pool metadata failure");

    assert!(matches!(err, Error::Other(ref message) if message == "pool metadata missing"));
    assert_eq!(
        storage.heal_object_calls.lock().expect("object calls").as_slice(),
        ["object-a".to_string(), "object-b".to_string(), POOL_META_NAME.to_string()]
    );
}

#[tokio::test]
async fn cluster_pool_metadata_failures_preserve_recovery_classification_in_both_response_shapes() {
    for outer in [false, true] {
        for (kind, retryable) in [
            (EcstorePoolMetadataFailure::ReadUnavailable, true),
            (EcstorePoolMetadataFailure::TransactionUnknown, true),
            (EcstorePoolMetadataFailure::RecoveryRequired, false),
            (EcstorePoolMetadataFailure::FenceLost, false),
        ] {
            let storage = Arc::new(MockStorage {
                listed_buckets: Mutex::new(Some(Vec::new())),
                ..Default::default()
            });
            storage.heal_object_outcomes.lock().expect("object outcomes").insert(
                POOL_META_NAME.to_string(),
                VecDeque::from([MockHealObjectOutcome::PoolMetadata { kind, outer }]),
            );
            let mut request = HealRequest::new(
                HealType::Cluster,
                HealOptions {
                    recreate_missing: true,
                    timeout: None,
                    ..Default::default()
                },
                HealPriority::Normal,
            );
            request.source = HealRequestSource::Admin;
            let task = HealTask::from_request(request, storage.clone());
            let error = task
                .execute()
                .await
                .expect_err("pool metadata failure must reach the scheduler");
            assert!(
                matches!(&error, Error::Storage(error) if error.pool_metadata_failure().is_some_and(|failure| failure.kind == kind)),
                "the original typed pool metadata state must survive either response shape: {error}"
            );
            assert_eq!(error.is_recoverable_heal(), retryable, "{kind:?}, outer={outer}");
            assert_eq!(storage.heal_object_calls.lock().expect("object calls").as_slice(), [POOL_META_NAME]);
            if retryable {
                let retry = task
                    .retry_request_with_remaining_timeout()
                    .await
                    .expect("existing retry request");
                assert_eq!(retry.id, task.id, "recovery retains the accepted task token");
                HealTask::from_request(retry, storage.clone())
                    .execute()
                    .await
                    .expect("the same task should complete after pool metadata recovery");
                assert_eq!(
                    storage.heal_object_calls.lock().expect("object calls").as_slice(),
                    [POOL_META_NAME, POOL_META_NAME]
                );
            }
        }
    }
}

#[tokio::test]
async fn cluster_dry_run_does_not_heal_pool_metadata() {
    let storage = Arc::new(MockStorage::default());
    let request = HealRequest::new(
        HealType::Cluster,
        HealOptions {
            recursive: true,
            dry_run: true,
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("dry-run cluster heal should preserve existing coverage");

    assert_eq!(
        storage.heal_object_calls.lock().expect("object calls").as_slice(),
        ["object-a".to_string(), "object-b".to_string()]
    );
}

#[tokio::test]
async fn object_heal_skips_dangling_delete_grace_without_failing_task() {
    let storage = Arc::new(MockStorage {
        heal_object_outcome: Mutex::new(Some(MockHealObjectOutcome::DanglingGraceDeferred)),
        ..Default::default()
    });
    let task = HealTask::from_request(
        HealRequest::object("bucket-a".to_string(), "recent.txt".to_string(), None),
        storage.clone(),
    );

    task.execute()
        .await
        .expect("grace-protected dangling cleanup should be reported as a skipped object");

    assert!(matches!(task.get_status().await, HealTaskStatus::Completed));
    assert!(storage.healed_objects.lock().unwrap().is_empty());
    let progress = task.get_progress().await;
    assert_eq!(progress.current_object.as_deref(), Some("skipped: bucket-a/recent.txt"));
    assert_eq!(progress.objects_scanned, 1);
    assert_eq!(progress.objects_healed, 0);
    assert_eq!(progress.objects_failed, 0);
    assert_eq!(progress.skipped_objects, 1);
}

#[tokio::test(start_paused = true)]
async fn test_recursive_bucket_heal_retries_only_retryable_objects() {
    let storage = Arc::new(MockStorage::default());
    storage
        .heal_object_outcomes
        .lock()
        .unwrap()
        .insert("object-a".to_string(), VecDeque::from([MockHealObjectOutcome::RetryableReadQuorum]));
    let request = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket-a".to_string(),
        },
        HealOptions {
            recursive: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    task.heal_bucket("bucket-a")
        .await
        .expect("retryable object failure should be retried within the listing page");

    assert_eq!(
        storage.heal_object_calls.lock().unwrap().as_slice(),
        ["object-a".to_string(), "object-b".to_string(), "object-a".to_string()]
    );
    let progress = task.get_progress().await;
    assert_eq!(progress.objects_scanned, 2);
    assert_eq!(progress.objects_healed, 2);
    assert_eq!(progress.objects_failed, 0);
}

#[tokio::test(start_paused = true)]
async fn recursive_bucket_heal_retries_interrupted_internode_write() {
    let storage = Arc::new(MockStorage::default());
    storage.heal_object_outcomes.lock().unwrap().insert(
        "object-a".to_string(),
        VecDeque::from([MockHealObjectOutcome::InternodeHttp(http::StatusCode::INTERNAL_SERVER_ERROR)]),
    );
    let task = HealTask::from_request(
        HealRequest::new(
            HealType::Bucket {
                bucket: "bucket-a".to_string(),
            },
            HealOptions {
                recursive: true,
                timeout: None,
                ..Default::default()
            },
            HealPriority::Normal,
        ),
        storage.clone(),
    );
    task.heal_bucket("bucket-a").await.expect("interrupted write must recover");
    assert_eq!(storage.heal_object_calls.lock().unwrap().as_slice(), ["object-a", "object-b", "object-a"]);
    let progress = task.get_progress().await;
    assert_eq!((progress.objects_scanned, progress.objects_healed, progress.objects_failed), (2, 2, 0));
}

#[tokio::test(start_paused = true)]
async fn recursive_bucket_heal_bounds_internode_retries_and_keeps_auth_failures_terminal() {
    let storage = Arc::new(MockStorage::default());
    storage.heal_object_outcomes.lock().unwrap().insert(
        "object-a".to_string(),
        (0..4)
            .map(|_| MockHealObjectOutcome::InternodeHttp(http::StatusCode::INTERNAL_SERVER_ERROR))
            .collect(),
    );
    storage.heal_object_outcomes.lock().unwrap().insert(
        "object-b".to_string(),
        VecDeque::from([MockHealObjectOutcome::InternodeHttp(http::StatusCode::FORBIDDEN)]),
    );
    let task = HealTask::from_request(
        HealRequest::new(
            HealType::Bucket {
                bucket: "bucket-a".to_string(),
            },
            HealOptions {
                recursive: true,
                timeout: None,
                ..Default::default()
            },
            HealPriority::Normal,
        ),
        storage.clone(),
    );
    task.heal_bucket("bucket-a")
        .await
        .expect_err("persistent and forbidden writes must fail");
    let failure = task.take_batch_failure().await.expect("retain failure details");
    assert_eq!((failure.failed, failure.retryable, failure.permanent), (2, 1, 1));
    let calls = storage.heal_object_calls.lock().unwrap();
    assert_eq!(calls.iter().filter(|object| object.as_str() == "object-a").count(), 4);
    assert_eq!(calls.iter().filter(|object| object.as_str() == "object-b").count(), 1);
}

#[tokio::test(start_paused = true)]
async fn recursive_bucket_heal_retries_when_recreate_target_is_unavailable() {
    for state in [DriveState::Offline, DriveState::Faulty] {
        let state_name = state.to_string();
        let storage = Arc::new(MockStorage::default());
        storage
            .heal_object_outcomes
            .lock()
            .unwrap()
            .insert("object-a".to_string(), VecDeque::from([MockHealObjectOutcome::UnavailableDrive(state)]));
        let request = HealRequest::new(
            HealType::Bucket {
                bucket: "bucket-a".to_string(),
            },
            HealOptions {
                recursive: true,
                recreate_missing: true,
                timeout: None,
                ..Default::default()
            },
            HealPriority::Normal,
        );
        let task = HealTask::from_request(request, storage.clone());

        task.heal_bucket("bucket-a")
            .await
            .expect("an unavailable recreate target should be retried after it returns");

        assert_eq!(
            storage.heal_object_calls.lock().unwrap().as_slice(),
            ["object-a".to_string(), "object-b".to_string(), "object-a".to_string()],
            "unexpected calls for unavailable state {state_name}"
        );
        let progress = task.get_progress().await;
        assert_eq!(progress.objects_scanned, 2, "unexpected scanned count for state {state_name}");
        assert_eq!(progress.objects_healed, 2, "unexpected healed count for state {state_name}");
        assert_eq!(progress.objects_failed, 0, "unexpected failed count for state {state_name}");
    }
}

#[tokio::test(start_paused = true)]
async fn recursive_bucket_heal_skips_dangling_delete_grace_without_batch_failure() {
    let storage = Arc::new(MockStorage::default());
    storage
        .heal_object_outcomes
        .lock()
        .unwrap()
        .insert("object-a".to_string(), VecDeque::from([MockHealObjectOutcome::DanglingGraceDeferred]));
    let request = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket-a".to_string(),
        },
        HealOptions {
            recursive: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    task.heal_bucket("bucket-a")
        .await
        .expect("grace-protected dangling cleanup should not fail the bucket heal batch");

    assert_eq!(
        storage.heal_object_calls.lock().unwrap().as_slice(),
        ["object-a".to_string(), "object-b".to_string()]
    );
    assert_eq!(storage.healed_objects.lock().unwrap().as_slice(), ["object-b".to_string()]);
    let progress = task.get_progress().await;
    assert_eq!(progress.objects_scanned, 2);
    assert_eq!(progress.objects_healed, 1);
    assert_eq!(progress.objects_failed, 0);
    assert_eq!(progress.skipped_objects, 1);
}

#[tokio::test(start_paused = true)]
async fn recursive_bucket_heal_preserves_non_recreate_and_non_availability_results() {
    for (dry_run, recreate_missing, state) in [
        (true, true, DriveState::Offline),
        (true, true, DriveState::Faulty),
        (false, false, DriveState::Offline),
        (false, false, DriveState::Faulty),
        (false, true, DriveState::Ok),
        (false, true, DriveState::Missing),
        (false, true, DriveState::Corrupt),
        (false, true, DriveState::PermissionDenied),
        (false, true, DriveState::Unknown("other failure".to_string())),
    ] {
        let storage = Arc::new(MockStorage::default());
        storage
            .heal_object_outcomes
            .lock()
            .expect("test outcome lock")
            .insert("object-a".to_string(), VecDeque::from([MockHealObjectOutcome::UnavailableDrive(state)]));
        let task = HealTask::from_request(
            HealRequest::new(
                HealType::Bucket {
                    bucket: "bucket-a".to_string(),
                },
                HealOptions {
                    recursive: true,
                    dry_run,
                    recreate_missing,
                    timeout: None,
                    ..Default::default()
                },
                HealPriority::Normal,
            ),
            storage.clone(),
        );
        task.heal_bucket("bucket-a")
            .await
            .expect("unchanged best-effort result should not schedule an availability retry");
        assert_eq!(
            storage.heal_object_calls.lock().expect("test call lock").as_slice(),
            ["object-a".to_string(), "object-b".to_string()]
        );
    }
}

#[tokio::test(start_paused = true)]
async fn recursive_bucket_heal_exhausts_unavailable_target_without_rescanning_healthy_objects() {
    let storage = Arc::new(MockStorage::default());
    storage.heal_object_outcomes.lock().expect("test outcome lock").insert(
        "object-a".to_string(),
        (0..4)
            .map(|_| MockHealObjectOutcome::UnavailableDrive(DriveState::Faulty))
            .collect(),
    );
    let task = HealTask::from_request(
        HealRequest::new(
            HealType::Bucket {
                bucket: "bucket-a".to_string(),
            },
            HealOptions {
                recursive: true,
                recreate_missing: true,
                timeout: None,
                ..Default::default()
            },
            HealPriority::Normal,
        ),
        storage.clone(),
    );
    let error = task
        .heal_bucket("bucket-a")
        .await
        .expect_err("persistent unavailable target must not report success");
    assert!(matches!(error, Error::TaskExecutionFailed { .. }));
    let failure = task
        .take_batch_failure()
        .await
        .expect("exhausted availability failure should be retained");
    assert_eq!((failure.failed, failure.retryable, failure.permanent), (1, 1, 0));
    let calls = storage.heal_object_calls.lock().expect("test call lock");
    assert_eq!(calls.iter().filter(|object| object.as_str() == "object-a").count(), 4);
    assert_eq!(calls.iter().filter(|object| object.as_str() == "object-b").count(), 1);
}

#[tokio::test(start_paused = true)]
async fn test_recursive_bucket_heal_reports_typed_exhausted_and_permanent_failures() {
    let storage = Arc::new(MockStorage::default());
    storage.heal_object_outcomes.lock().unwrap().insert(
        "object-a".to_string(),
        VecDeque::from([
            MockHealObjectOutcome::RetryableReadQuorum,
            MockHealObjectOutcome::RetryableReadQuorum,
            MockHealObjectOutcome::RetryableReadQuorum,
            MockHealObjectOutcome::RetryableReadQuorum,
        ]),
    );
    storage.heal_object_outcomes.lock().unwrap().insert(
        "object-b".to_string(),
        VecDeque::from([MockHealObjectOutcome::PermanentOther("invalid metadata")]),
    );
    let request = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket-a".to_string(),
        },
        HealOptions {
            recursive: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    let err = task
        .heal_bucket("bucket-a")
        .await
        .expect_err("exhausted retryable and permanent failures must fail the task");

    assert!(matches!(err, Error::TaskExecutionFailed { .. }));
    let failure = task
        .take_batch_failure()
        .await
        .expect("batch failure details should be retained on the task");
    assert_eq!(failure.failed, 2);
    assert_eq!(failure.retryable, 1);
    assert_eq!(failure.permanent, 1);
    assert_eq!(failure.first_object, "object-b");
    let calls = storage.heal_object_calls.lock().unwrap();
    assert_eq!(calls.iter().filter(|object| object.as_str() == "object-a").count(), 4);
    assert_eq!(calls.iter().filter(|object| object.as_str() == "object-b").count(), 1);
}

#[tokio::test]
async fn test_cluster_heal_continues_after_bucket_failure() {
    let storage = Arc::new(MockStorage {
        listed_buckets: Mutex::new(Some(vec!["bucket-a".to_string(), "bucket-b".to_string()])),
        bucket_heal_errors: Mutex::new(HashMap::from([(
            "bucket-a".to_string(),
            VecDeque::from([Error::other("metadata unavailable")]),
        )])),
        ..Default::default()
    });
    let request = HealRequest::new(
        HealType::Cluster,
        HealOptions {
            recursive: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    let err = task.execute().await.expect_err("cluster task must report the failed bucket");

    assert!(matches!(err, Error::TaskExecutionFailed { .. }));
    let failure = task
        .take_batch_failure()
        .await
        .expect("cluster failure details should be retained on the task");
    assert_eq!(failure.failed, 1);
    assert_eq!(
        storage.bucket_heal_calls.lock().unwrap().as_slice(),
        ["bucket-a".to_string(), "bucket-b".to_string()]
    );
}

#[tokio::test(start_paused = true)]
async fn test_cluster_heal_retries_only_recoverable_bucket() {
    let storage = Arc::new(MockStorage {
        listed_buckets: Mutex::new(Some(vec!["bucket-a".to_string(), "bucket-b".to_string()])),
        bucket_heal_errors: Mutex::new(HashMap::from([(
            "bucket-a".to_string(),
            VecDeque::from([Error::other("lock acquisition timeout")]),
        )])),
        ..Default::default()
    });
    let request = HealRequest::new(
        HealType::Cluster,
        HealOptions {
            recursive: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("cluster task should retry a recoverable bucket failure");

    assert_eq!(
        storage.bucket_heal_calls.lock().unwrap().as_slice(),
        ["bucket-a".to_string(), "bucket-a".to_string(), "bucket-b".to_string()]
    );
}

#[tokio::test(start_paused = true)]
async fn cluster_bucket_heal_retries_only_recoverable_pool_metadata_failures() {
    for (kind, retryable) in [
        (EcstorePoolMetadataFailure::ReadUnavailable, true),
        (EcstorePoolMetadataFailure::TransactionUnknown, true),
        (EcstorePoolMetadataFailure::RecoveryRequired, false),
        (EcstorePoolMetadataFailure::FenceLost, false),
    ] {
        let storage = Arc::new(MockStorage {
            bucket_incarnation_id: Mutex::new(Some(Uuid::new_v4())),
            bucket_heal_errors: Mutex::new(HashMap::from([("bucket-a".to_owned(), VecDeque::from([pool_metadata_error(kind)]))])),
            ..Default::default()
        });
        let mut request = HealRequest::new(
            HealType::Cluster,
            HealOptions {
                recursive: true,
                timeout: None,
                ..Default::default()
            },
            HealPriority::Normal,
        );
        request.source = HealRequestSource::Admin;
        let task = HealTask::from_request(request, storage.clone());
        let result = task.execute().await;
        if retryable {
            result.expect("a recoverable pool metadata state must not terminate the root heal");
            assert_eq!(task.get_status().await, HealTaskStatus::Completed);
            assert_eq!(
                storage.bucket_heal_calls.lock().expect("bucket calls").as_slice(),
                ["bucket-a", "bucket-a"]
            );
        } else {
            result.expect_err("operator recovery and lost fences must remain terminal");
            let failure = task.take_batch_failure().await.expect("permanent cluster failure");
            assert_eq!((failure.retryable, failure.permanent), (0, 1));
            assert_eq!(storage.bucket_heal_calls.lock().expect("bucket calls").as_slice(), ["bucket-a"]);
        }
    }
}

#[tokio::test]
async fn test_recursive_bucket_heal_does_not_remove_bucket_metadata() {
    let storage = Arc::new(MockStorage::default());
    let request = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket-a".to_string(),
        },
        HealOptions {
            recursive: true,
            remove_corrupted: true,
            recreate_missing: true,
            scan_mode: HealScanMode::Deep,
            no_lock: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    task.heal_bucket("bucket-a")
        .await
        .expect("recursive bucket heal should succeed");

    let bucket_opts = storage.bucket_heal_opts.lock().unwrap();
    assert_eq!(bucket_opts.len(), 1);
    assert!(!bucket_opts[0].remove);
    assert!(bucket_opts[0].recreate);
    assert_eq!(bucket_opts[0].scan_mode, HealScanMode::Deep);
    assert!(bucket_opts[0].no_lock);

    let object_opts = storage.object_heal_opts.lock().unwrap();
    assert_eq!(object_opts.len(), 2);
    assert!(object_opts.iter().all(|opts| opts.remove));
    assert!(object_opts.iter().all(|opts| opts.recreate));
    assert!(object_opts.iter().all(|opts| opts.scan_mode == HealScanMode::Deep));
    assert!(object_opts.iter().all(|opts| opts.no_lock));
}

#[tokio::test]
async fn test_prefix_heal_lists_and_repairs_objects_under_prefix() {
    let storage = Arc::new(MockStorage::default());
    let request = HealRequest::new(
        HealType::Prefix {
            bucket: "bucket-a".to_string(),
            prefix: "logs/".to_string(),
        },
        HealOptions {
            recursive: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("prefix heal should scan and repair objects under the prefix");

    assert_eq!(storage.listed_prefixes.lock().unwrap().as_slice(), ["logs/".to_string()]);
    assert_eq!(
        storage.healed_objects.lock().unwrap().as_slice(),
        ["logs/object-a".to_string(), "logs/object-b".to_string()]
    );
}

#[tokio::test]
async fn admin_object_and_prefix_heal_pin_identity_before_delete_recovery() {
    for heal_type in [
        HealType::Object {
            bucket: "bucket-a".to_owned(),
            object: "object-a".to_owned(),
            version_id: None,
        },
        HealType::Prefix {
            bucket: "bucket-a".to_owned(),
            prefix: "logs/".to_owned(),
        },
    ] {
        for dry_run in [false, true] {
            let incarnation = Uuid::from_u128(1);
            let storage = Arc::new(MockStorage {
                bucket_incarnation_id: Mutex::new(Some(incarnation)),
                ..Default::default()
            });
            let mut request = HealRequest::new(
                heal_type.clone(),
                HealOptions {
                    dry_run,
                    ..Default::default()
                },
                HealPriority::Normal,
            );
            request.source = HealRequestSource::Admin;
            HealTask::from_request(request, storage.clone())
                .execute()
                .await
                .expect("admin heal should run delete recovery");
            assert_eq!(
                *storage.delete_recovery_incarnations.lock().expect("recovery incarnations"),
                [(!dry_run).then_some(incarnation)]
            );
        }
    }
}

#[tokio::test]
async fn admin_object_heal_fails_when_drive_remains_unhealthy() {
    let storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(Uuid::from_u128(1))),
        ..Default::default()
    });
    storage.heal_object_outcomes.lock().expect("outcomes").insert(
        "object-a".to_string(),
        VecDeque::from([MockHealObjectOutcome::UnavailableDrive(DriveState::Missing)]),
    );
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "object-a".to_string(),
            version_id: None,
        },
        HealOptions {
            recreate_missing: false,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Admin;
    let task = HealTask::from_request(request, storage);

    let error = task
        .execute()
        .await
        .expect_err("admin heal must not finish with an unhealthy drive");
    assert!(error.to_string().contains("left one or more drives unhealthy"));
    let outcome = task.get_outcome().await;
    assert_eq!(outcome.counters.failed, 1);
    assert_eq!(outcome.counters.unknown, 0);
    assert_eq!(outcome.execution, HealExecutionOutcome::CompletedWithErrors);
}

#[tokio::test]
async fn test_data_usage_cache_lock_timeout_does_not_fail_object_heal() {
    let storage = Arc::new(MockStorage::default());
    let request = HealRequest::new(
        HealType::Object {
            bucket: RUSTFS_META_BUCKET.to_string(),
            object: format!("{BUCKET_META_PREFIX}/{DATA_USAGE_CACHE_NAME}"),
            version_id: None,
        },
        HealOptions {
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage);

    task.execute()
        .await
        .expect("data usage cache lock timeout should be skipped during heal");

    assert!(matches!(task.get_status().await, HealTaskStatus::Completed));
}

#[tokio::test]
async fn test_data_usage_cache_lock_timeout_does_not_fail_recursive_bucket_heal() {
    let storage = Arc::new(MockStorage::default());
    let request = HealRequest::new(
        HealType::Bucket {
            bucket: RUSTFS_META_BUCKET.to_string(),
        },
        HealOptions {
            recursive: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage);

    task.execute()
        .await
        .expect("recursive bucket heal should skip transient data usage cache lock timeouts");

    assert!(matches!(task.get_status().await, HealTaskStatus::Completed));
    let progress = task.get_progress().await;
    assert_eq!(progress.objects_scanned, 2);
    assert_eq!(progress.objects_failed, 0);
}

#[tokio::test]
async fn test_heal_recreate_scanner_synthetic_object_dir_skips_ok_not_found_error() {
    let storage = Arc::new(MockStorage {
        object_exists: Mutex::new(Some(false)),
        heal_object_outcome: Mutex::new(Some(MockHealObjectOutcome::OkWithOtherError("File not found"))),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "x.rnd/".to_string(),
            version_id: None,
        },
        HealOptions {
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Scanner;
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("scanner synthetic object-dir missing result should be skipped");

    assert!(matches!(task.get_status().await, HealTaskStatus::Completed));
    assert_eq!(storage.heal_object_calls.lock().unwrap().as_slice(), ["x.rnd/".to_string()]);
}

#[tokio::test]
async fn test_heal_scanner_missing_object_dir_canonicalizes_existing_plain_object() {
    let mut object_exists_by_name = HashMap::new();
    object_exists_by_name.insert("x.rnd/".to_string(), MockObjectExists::Exists(false));
    object_exists_by_name.insert("x.rnd".to_string(), MockObjectExists::Exists(true));
    let storage = Arc::new(MockStorage {
        object_exists_by_name: Mutex::new(object_exists_by_name),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "x.rnd/".to_string(),
            version_id: Some("version-a".to_string()),
        },
        HealOptions {
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Scanner;
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("scanner object-dir candidate should heal the existing plain object");

    assert!(matches!(task.get_status().await, HealTaskStatus::Completed));
    assert_eq!(storage.heal_object_calls.lock().unwrap().as_slice(), ["x.rnd".to_string()]);
    assert_eq!(
        storage.heal_object_version_ids.lock().unwrap().as_slice(),
        [Some("version-a".to_string())]
    );
    assert_eq!(storage.healed_objects.lock().unwrap().as_slice(), ["x.rnd".to_string()]);
}

#[tokio::test]
async fn test_heal_scanner_existing_trailing_slash_object_is_not_canonicalized() {
    let mut object_exists_by_name = HashMap::new();
    object_exists_by_name.insert("x.rnd/".to_string(), MockObjectExists::Exists(true));
    object_exists_by_name.insert("x.rnd".to_string(), MockObjectExists::Exists(true));
    let storage = Arc::new(MockStorage {
        object_exists_by_name: Mutex::new(object_exists_by_name),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "x.rnd/".to_string(),
            version_id: None,
        },
        HealOptions {
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Scanner;
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("existing trailing-slash object should keep its exact key");

    assert!(matches!(task.get_status().await, HealTaskStatus::Completed));
    assert_eq!(storage.heal_object_calls.lock().unwrap().as_slice(), ["x.rnd/".to_string()]);
}

#[tokio::test]
async fn test_heal_admin_missing_object_dir_does_not_canonicalize_plain_object() {
    let mut object_exists_by_name = HashMap::new();
    object_exists_by_name.insert("x.rnd/".to_string(), MockObjectExists::Exists(false));
    object_exists_by_name.insert("x.rnd".to_string(), MockObjectExists::Exists(true));
    let storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(Uuid::from_u128(1))),
        object_exists_by_name: Mutex::new(object_exists_by_name),
        heal_object_outcome: Mutex::new(Some(MockHealObjectOutcome::ErrOther("File not found"))),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "x.rnd/".to_string(),
            version_id: None,
        },
        HealOptions {
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Admin;
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("an absent admin object-dir target completes under the general not-found rule");

    assert!(matches!(task.get_status().await, HealTaskStatus::Completed));
    // The invariant under test: an administrator request names an exact key
    // and is never rewritten to the plain object that happens to exist.
    assert_eq!(storage.heal_object_calls.lock().unwrap().as_slice(), ["x.rnd/".to_string()]);
}

#[tokio::test]
async fn test_heal_scanner_canonicalizes_only_one_trailing_slash() {
    let mut object_exists_by_name = HashMap::new();
    object_exists_by_name.insert("x.rnd//".to_string(), MockObjectExists::Exists(false));
    object_exists_by_name.insert("x.rnd/".to_string(), MockObjectExists::Exists(true));
    object_exists_by_name.insert("x.rnd".to_string(), MockObjectExists::Exists(true));
    let storage = Arc::new(MockStorage {
        object_exists_by_name: Mutex::new(object_exists_by_name),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "x.rnd//".to_string(),
            version_id: None,
        },
        HealOptions {
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Scanner;
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("scanner canonicalization should remove only one trailing slash");

    assert!(matches!(task.get_status().await, HealTaskStatus::Completed));
    assert_eq!(storage.heal_object_calls.lock().unwrap().as_slice(), ["x.rnd/".to_string()]);
}

#[tokio::test]
async fn test_heal_scanner_trimmed_object_exists_error_is_not_recreated() {
    let mut object_exists_by_name = HashMap::new();
    object_exists_by_name.insert("x.rnd/".to_string(), MockObjectExists::Exists(false));
    object_exists_by_name.insert("x.rnd".to_string(), MockObjectExists::OtherError("backend unavailable"));
    let storage = Arc::new(MockStorage {
        object_exists_by_name: Mutex::new(object_exists_by_name),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "x.rnd/".to_string(),
            version_id: None,
        },
        HealOptions {
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Scanner;
    let task = HealTask::from_request(request, storage.clone());

    let err = task
        .execute()
        .await
        .expect_err("trimmed object_exists error must not be treated as missing");

    assert!(matches!(err, Error::Other(_)));
    assert!(storage.heal_object_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn test_heal_scanner_trimmed_object_exists_transient_skip_is_not_recreated() {
    let mut object_exists_by_name = HashMap::new();
    object_exists_by_name.insert("x.rnd/".to_string(), MockObjectExists::Exists(false));
    object_exists_by_name.insert("x.rnd".to_string(), MockObjectExists::TransientSkip("backend busy"));
    let storage = Arc::new(MockStorage {
        object_exists_by_name: Mutex::new(object_exists_by_name),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "x.rnd/".to_string(),
            version_id: None,
        },
        HealOptions {
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Scanner;
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("trimmed object_exists transient skip should complete without recreate");

    assert!(matches!(task.get_status().await, HealTaskStatus::Completed));
    assert!(storage.heal_object_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn test_heal_scanner_empty_trimmed_object_keeps_existing_skip_behavior() {
    let mut object_exists_by_name = HashMap::new();
    object_exists_by_name.insert("/".to_string(), MockObjectExists::Exists(false));
    let storage = Arc::new(MockStorage {
        object_exists_by_name: Mutex::new(object_exists_by_name),
        heal_object_outcome: Mutex::new(Some(MockHealObjectOutcome::OkWithOtherError("File not found"))),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "/".to_string(),
            version_id: None,
        },
        HealOptions {
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Scanner;
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("empty canonical object must keep existing scanner skip behavior");

    assert!(matches!(task.get_status().await, HealTaskStatus::Completed));
    assert_eq!(storage.heal_object_calls.lock().unwrap().as_slice(), ["/".to_string()]);
}

#[tokio::test]
async fn test_heal_recreate_scanner_synthetic_object_dir_skips_err_not_found() {
    let storage = Arc::new(MockStorage {
        object_exists: Mutex::new(Some(false)),
        heal_object_outcome: Mutex::new(Some(MockHealObjectOutcome::ErrOther("File not found"))),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "x.rnd/".to_string(),
            version_id: None,
        },
        HealOptions {
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Scanner;
    let task = HealTask::from_request(request, storage);

    task.execute()
        .await
        .expect("scanner synthetic object-dir missing error should be skipped");

    assert!(matches!(task.get_status().await, HealTaskStatus::Completed));
}

#[tokio::test]
async fn mrf_recreate_missing_object_records_exact_absence_receipt_with_scope() {
    let incarnation = Uuid::new_v4();
    let storage = Arc::new(MockStorage {
        object_exists: Mutex::new(Some(false)),
        bucket_incarnation_id: Mutex::new(Some(incarnation)),
        heal_object_receipts: Mutex::new(HashMap::from([(
            "deleted.bin".to_string(),
            VecDeque::from([HealObjectReceipt {
                deep_check_observed: false,
                quorum_selected_data_dir: None,
                identity: HealObjectIdentity {
                    kind: HealObjectKind::Object,
                    bucket: "bucket-a".to_string(),
                    object: "deleted.bin".to_string(),
                    version_id: None,
                    bucket_incarnation_id: Some(incarnation),
                    pool_index: Some(2),
                    set_index: Some(3),
                },
                disposition: HealObjectDisposition::AuthoritativelyAbsent,
            }]),
        )])),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "deleted.bin".to_string(),
            version_id: None,
        },
        HealOptions {
            recreate_missing: true,
            pool_index: Some(2),
            set_index: Some(3),
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Mrf;
    request.expected_mrf_bucket_incarnation_id = Some(incarnation);
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("a complete MRF absence receipt must complete the task");

    let opts = storage.object_heal_opts.lock().unwrap()[0];
    assert_eq!(opts.pool, Some(2));
    assert_eq!(opts.set, Some(3));
    assert!(opts.recreate);
    assert_eq!(opts.scan_mode, HealScanMode::Deep);
    let outcome = task.get_outcome().await;
    assert_eq!(outcome.counters.unchanged, 1);
    assert_eq!(outcome.counters.unknown, 0);
    assert_eq!(outcome.objects.len(), 1);
    assert_eq!(outcome.objects[0].disposition, HealObjectDisposition::AuthoritativelyAbsent);
    assert_eq!(
        (outcome.objects[0].identity.pool_index, outcome.objects[0].identity.set_index),
        (Some(2), Some(3))
    );
}

#[tokio::test]
async fn test_heal_scanner_missing_object_without_recreate_probes_storage() {
    let storage = Arc::new(MockStorage {
        object_exists: Mutex::new(Some(false)),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "x.rnd".to_string(),
            version_id: None,
        },
        HealOptions {
            recreate_missing: false,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Scanner;
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("scanner missing object should be checked by storage");

    assert!(matches!(task.get_status().await, HealTaskStatus::Completed));
    assert_eq!(storage.heal_object_calls.lock().unwrap().as_slice(), ["x.rnd".to_string()]);
    assert!(!storage.object_heal_opts.lock().unwrap()[0].recreate);
}

#[tokio::test]
async fn test_heal_scanner_missing_object_without_recreate_treats_not_found_as_stale() {
    let storage = Arc::new(MockStorage {
        object_exists: Mutex::new(Some(false)),
        heal_object_outcome: Mutex::new(Some(MockHealObjectOutcome::ErrOther("File not found"))),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "x.rnd".to_string(),
            version_id: None,
        },
        HealOptions {
            recreate_missing: false,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Scanner;
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("scanner confirmed-not-found object should be treated as stale");

    assert!(matches!(task.get_status().await, HealTaskStatus::Completed));
    assert_eq!(storage.heal_object_calls.lock().unwrap().as_slice(), ["x.rnd".to_string()]);
}

#[tokio::test]
async fn test_heal_recreate_scanner_synthetic_object_dir_disk_not_found_fails() {
    let storage = Arc::new(MockStorage {
        object_exists: Mutex::new(Some(false)),
        heal_object_outcome: Mutex::new(Some(MockHealObjectOutcome::ErrOther("Disk not found"))),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "x.rnd/".to_string(),
            version_id: None,
        },
        HealOptions {
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Scanner;
    let task = HealTask::from_request(request, storage);

    let err = task
        .execute()
        .await
        .expect_err("scanner synthetic object-dir disk-not-found should not be skipped");

    assert!(matches!(err, Error::TaskExecutionFailed { .. }));
    assert!(matches!(task.get_status().await, HealTaskStatus::Failed { .. }));
}

#[tokio::test]
async fn test_heal_recreate_existing_trailing_slash_object_records_normal_result() {
    let storage = Arc::new(MockStorage {
        object_exists: Mutex::new(Some(true)),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "x.rnd/".to_string(),
            version_id: None,
        },
        HealOptions {
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Scanner;
    let task = HealTask::from_request(request, storage);

    task.execute()
        .await
        .expect("existing trailing-slash object should follow normal heal path");

    assert!(matches!(task.get_status().await, HealTaskStatus::Completed));
    let result_items = task.get_result_items().await;
    assert_eq!(result_items.len(), 1);
    assert_eq!(result_items[0].object_size, 1);
}

#[tokio::test]
async fn test_heal_failure_with_remove_corrupted_propagates_remove_flag() {
    let storage = Arc::new(MockStorage {
        object_exists: Mutex::new(Some(true)),
        heal_object_outcome: Mutex::new(Some(MockHealObjectOutcome::OkWithOtherError(
            "can not reconstruct data: not enough available shards (need 12, have 11)",
        ))),
        ..Default::default()
    });
    let request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "x.rnd".to_string(),
            version_id: None,
        },
        HealOptions {
            remove_corrupted: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    let err = task.execute().await.expect_err("heal failure should still be reported");

    assert!(matches!(err, Error::TaskExecutionFailed { .. }));
    assert!(storage.object_heal_opts.lock().unwrap()[0].remove);
}

#[tokio::test]
async fn test_erasure_set_heal_continues_after_format_no_heal_required() {
    let storage = Arc::new(MockStorage::default());
    *storage.format_no_heal_required.lock().unwrap() = true;
    let request = HealRequest::new(
        HealType::ErasureSet {
            buckets: Vec::new(),
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage);

    let err = task
        .heal_erasure_set(Vec::new(), "pool_0_set_0".to_string())
        .await
        .expect_err("test mock should fail after format when resolving resume disk");

    assert!(
        err.to_string().contains("not implemented in tests"),
        "erasure-set heal should continue past NoHealRequired format result, got: {err}"
    );
}

#[tokio::test]
async fn erasure_set_format_slowdown_is_propagated() {
    let storage = Arc::new(MockStorage {
        format_error: Mutex::new(Some(Error::Storage(EcstoreError::SlowDown))),
        ..Default::default()
    });
    let request = HealRequest::new(
        HealType::ErasureSet {
            buckets: Vec::new(),
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage);

    let error = task
        .execute()
        .await
        .expect_err("format SlowDown must remain recoverable for the task manager");

    assert!(matches!(error, Error::Storage(EcstoreError::SlowDown)));
}

#[tokio::test]
async fn erasure_set_retry_signal_remains_typed_across_task_boundary() {
    let temp = TempDir::new().expect("temporary directory should be created");
    let disk = make_resume_disk(&temp).await;
    let storage = Arc::new(MockStorage {
        heal_object_outcome: Mutex::new(Some(MockHealObjectOutcome::RetryableSlowDown)),
        resume_disk: Mutex::new(Some(disk)),
        ..Default::default()
    });
    let request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket-a".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage);

    let error = task
        .execute()
        .await
        .expect_err("an incomplete resumable pass must remain retryable");

    assert!(
        matches!(&error, Error::TransientSkip { message } if message.contains("retry scheduled")),
        "the resumable retry signal must keep its typed identity: {error}"
    );
    assert!(error.is_recoverable_heal(), "the scheduler must accept the preserved retry signal");
}

#[tokio::test]
async fn erasure_set_bucket_prepass_failure_stops_before_object_heal() {
    let temp = TempDir::new().expect("temporary directory should be created");
    let disk = make_resume_disk(&temp).await;
    let storage = Arc::new(MockStorage {
        bucket_heal_errors: Mutex::new(HashMap::from([(
            "bucket-a".to_string(),
            VecDeque::from([Error::other("injected bucket prepass failure")]),
        )])),
        resume_disk: Mutex::new(Some(disk)),
        ..Default::default()
    });
    let request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket-a".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage.clone());

    let error = task
        .heal_erasure_set(vec!["bucket-a".to_string()], "pool_0_set_0".to_string())
        .await
        .expect_err("bucket prepass failure must stop the erasure-set heal");

    assert!(error.to_string().contains("injected bucket prepass failure"));
    assert_eq!(storage.bucket_heal_calls.lock().unwrap().as_slice(), ["bucket-a".to_string()]);
    assert!(storage.object_heal_opts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn erasure_set_unresolved_delete_recovery_preserves_other_buckets_and_ordinary_heal() {
    use rustfs_madmin::heal_commands::DeleteRecoveryStatus;

    for status in [
        DeleteRecoveryStatus {
            pending: 1,
            ..Default::default()
        },
        DeleteRecoveryStatus {
            blocked: 1,
            ..Default::default()
        },
        DeleteRecoveryStatus {
            failed: 1,
            ..Default::default()
        },
    ] {
        let temp = TempDir::new().expect("temporary directory should be created");
        let disk = make_resume_disk(&temp).await;
        let storage = Arc::new(MockStorage {
            delete_recovery_results: Mutex::new(HashMap::from([(
                "bucket-a".to_owned(),
                Ok(Some(HealResultItem {
                    bucket: "bucket-a".to_owned(),
                    delete_recovery: Some(status),
                    ..Default::default()
                })),
            )])),
            resume_disk: Mutex::new(Some(disk)),
            list_each_bucket: true,
            ..Default::default()
        });
        let buckets = vec!["bucket-a".to_owned(), "bucket-b".to_owned()];
        let request = HealRequest::new(
            HealType::ErasureSet {
                buckets: buckets.clone(),
                set_disk_id: "pool_0_set_0".to_owned(),
            },
            HealOptions {
                timeout: None,
                ..Default::default()
            },
            HealPriority::Normal,
        );
        let task = HealTask::from_request(request, storage.clone());

        let error = task
            .heal_erasure_set(buckets.clone(), "pool_0_set_0".to_owned())
            .await
            .expect_err("unresolved recovery must not be reported as complete");

        assert!(matches!(error, Error::TransientSkip { .. }), "recovery must remain retryable: {error}");
        assert_eq!(*storage.delete_recovery_calls.lock().expect("recovery calls"), buckets);
        assert_eq!(*storage.bucket_heal_calls.lock().expect("bucket calls"), buckets);
        assert_eq!(
            storage.object_heal_opts.lock().expect("object calls").len(),
            4,
            "ordinary object heal must run for both buckets"
        );
        assert!(
            task.get_result_items()
                .await
                .iter()
                .any(|item| item.bucket == "bucket-a" && item.delete_recovery == Some(status)),
            "the result retains the exact unresolved recovery category"
        );
    }
}

#[tokio::test]
async fn erasure_set_delete_recovery_fatal_errors_stop_before_other_buckets() {
    for error in [
        Error::TaskCancelled,
        Error::TaskTimeout,
        Error::Storage(EcstoreError::PreconditionFailed),
        Error::Storage(EcstoreError::SlowDown),
        Error::Storage(EcstoreError::InvalidPath),
    ] {
        let expected = error.to_string();
        let temp = TempDir::new().expect("temporary directory should be created");
        let disk = make_resume_disk(&temp).await;
        let storage = Arc::new(MockStorage {
            delete_recovery_results: Mutex::new(HashMap::from([("bucket-a".to_owned(), Err(error))])),
            resume_disk: Mutex::new(Some(disk)),
            ..Default::default()
        });
        let buckets = vec!["bucket-a".to_owned(), "bucket-b".to_owned()];
        let request = HealRequest::new(
            HealType::ErasureSet {
                buckets: buckets.clone(),
                set_disk_id: "pool_0_set_0".to_owned(),
            },
            HealOptions {
                timeout: None,
                ..Default::default()
            },
            HealPriority::Normal,
        );
        let task = HealTask::from_request(request, storage.clone());

        let actual = task
            .heal_erasure_set(buckets, "pool_0_set_0".to_owned())
            .await
            .expect_err("fence and control errors must terminate the prepass");

        assert_eq!(actual.to_string(), expected);
        assert_eq!(*storage.delete_recovery_calls.lock().expect("recovery calls"), ["bucket-a"]);
        assert_eq!(*storage.bucket_heal_calls.lock().expect("bucket calls"), ["bucket-a"]);
        assert!(storage.object_heal_opts.lock().expect("object calls").is_empty());
    }
}

#[tokio::test]
async fn bucket_and_prefix_delete_recovery_stays_unresolved_after_ordinary_heal() {
    for prefix in [None, Some("logs/")] {
        let status = rustfs_madmin::heal_commands::DeleteRecoveryStatus {
            pending: 1,
            ..Default::default()
        };
        let storage = Arc::new(MockStorage {
            delete_recovery_results: Mutex::new(HashMap::from([(
                "bucket-a".to_owned(),
                Ok(Some(HealResultItem {
                    bucket: "bucket-a".to_owned(),
                    delete_recovery: Some(status),
                    ..Default::default()
                })),
            )])),
            ..Default::default()
        });
        let heal_type = prefix.map_or_else(
            || HealType::Bucket {
                bucket: "bucket-a".to_owned(),
            },
            |prefix| HealType::Prefix {
                bucket: "bucket-a".to_owned(),
                prefix: prefix.to_owned(),
            },
        );
        let task = HealTask::from_request(
            HealRequest::new(
                heal_type,
                HealOptions {
                    recursive: true,
                    timeout: None,
                    ..Default::default()
                },
                HealPriority::Normal,
            ),
            storage.clone(),
        );

        let result = match prefix {
            Some(prefix) => task.heal_prefix("bucket-a", prefix).await,
            None => task.heal_bucket("bucket-a").await,
        };
        assert!(
            matches!(result, Err(Error::TransientSkip { .. })),
            "unfinished recovery must remain retryable: {result:?}"
        );
        assert_eq!(storage.object_heal_opts.lock().expect("object calls").len(), 2);
        assert!(
            task.get_result_items()
                .await
                .iter()
                .any(|item| item.delete_recovery == Some(status))
        );
    }
}

#[tokio::test]
async fn unresolved_delete_recovery_prevents_bucket_removal() {
    let storage = Arc::new(MockStorage {
        delete_recovery_results: Mutex::new(HashMap::from([(
            "bucket-a".to_owned(),
            Ok(Some(HealResultItem {
                delete_recovery: Some(rustfs_madmin::heal_commands::DeleteRecoveryStatus {
                    failed: 1,
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )])),
        ..Default::default()
    });
    let task = HealTask::from_request(
        HealRequest::new(
            HealType::Bucket {
                bucket: "bucket-a".to_owned(),
            },
            HealOptions {
                remove_corrupted: true,
                timeout: None,
                ..Default::default()
            },
            HealPriority::Normal,
        ),
        storage.clone(),
    );

    assert!(matches!(task.heal_bucket("bucket-a").await, Err(Error::TransientSkip { .. })));
    assert!(
        storage.bucket_heal_calls.lock().expect("bucket calls").is_empty(),
        "publication directories must remain until recovery resolves"
    );
}

#[tokio::test]
async fn admin_erasure_set_delete_recovery_rescans_only_after_settlement() {
    let temp = TempDir::new().expect("temporary directory should be created");
    let disk = make_resume_disk(&temp).await;
    let incarnation = Uuid::new_v4();
    let storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(incarnation)),
        delete_recovery_results: Mutex::new(HashMap::from([(
            "bucket-a".to_owned(),
            Ok(Some(HealResultItem {
                delete_recovery: Some(rustfs_madmin::heal_commands::DeleteRecoveryStatus {
                    blocked: 1,
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )])),
        resume_disk: Mutex::new(Some(disk.clone())),
        disk_walk_items: Mutex::new(Some(vec![heal_item("object-a"), heal_item("object-b")])),
        ..Default::default()
    });
    let buckets = vec!["bucket-a".to_owned(), "bucket-b".to_owned()];
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: buckets.clone(),
            set_disk_id: "pool_0_set_0".to_owned(),
        },
        HealOptions {
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Admin;
    let task = HealTask::from_request(request, storage.clone());

    let error = task
        .heal_erasure_set(buckets.clone(), "pool_0_set_0".to_owned())
        .await
        .expect_err("administrator recovery cannot complete a set with unresolved recovery");
    assert!(matches!(error, Error::TransientSkip { .. }), "typed unresolved recovery: {error}");
    assert_eq!(storage.object_heal_opts.lock().expect("object calls").len(), 4);
    let checkpoint = CheckpointManager::load_from_disk(disk.clone(), &task.id)
        .await
        .expect("retained administrator checkpoint")
        .get_checkpoint()
        .await;
    assert_eq!(
        checkpoint.current_bucket_index, 2,
        "ordinary work advances independently from hidden recovery"
    );
    assert!(!checkpoint.admin.expect("administrator outcome").completed);
    assert_eq!(*storage.delete_recovery_calls.lock().expect("recovery calls"), buckets);
    storage.delete_recovery_results.lock().expect("recovery results").insert(
        "bucket-a".to_owned(),
        Ok(Some(HealResultItem {
            delete_recovery: Some(rustfs_madmin::heal_commands::DeleteRecoveryStatus {
                failed: 1,
                ..Default::default()
            }),
            ..Default::default()
        })),
    );
    let error = task
        .heal_erasure_set(buckets.clone(), "pool_0_set_0".to_owned())
        .await
        .expect_err("completed ordinary buckets must still retry their hidden recovery");
    assert!(matches!(error, Error::TransientSkip { .. }));
    assert_eq!(
        storage.object_heal_opts.lock().expect("object calls").len(),
        4,
        "retry must not replay payload healing"
    );

    *storage.bucket_incarnation_id.lock().expect("bucket identity") = Some(Uuid::new_v4());
    let error = task
        .heal_erasure_set(buckets.clone(), "pool_0_set_0".to_owned())
        .await
        .expect_err("recovery-only retries must retain the admitted bucket generation");
    assert!(matches!(error, Error::StaleBucketIncarnation { .. }));
    *storage.bucket_incarnation_id.lock().expect("bucket identity") = Some(incarnation);

    // A background worker may restore and collect the hidden transaction
    // before this retry, so the recovery result can now be None.
    *storage.disk_walk_items.lock().expect("disk-walk items") =
        Some(vec![heal_item("object-a"), heal_item("object-b"), heal_item("restored")]);
    let error = task
        .heal_erasure_set(buckets.clone(), "pool_0_set_0".to_owned())
        .await
        .expect_err("settlement must invalidate overlapping ordinary coverage");
    assert!(matches!(error, Error::TransientSkip { .. }));
    assert_eq!(storage.object_heal_opts.lock().expect("object calls").len(), 4);
    task.heal_erasure_set(buckets, "pool_0_set_0".to_owned())
        .await
        .expect("a fresh coverage pass can complete");
    assert_eq!(storage.object_heal_opts.lock().expect("object calls").len(), 10);
    assert_eq!(
        storage
            .healed_objects
            .lock()
            .expect("healed objects")
            .iter()
            .filter(|object| object.as_str() == "restored")
            .count(),
        2
    );
    assert_eq!(
        *storage.delete_recovery_calls.lock().expect("recovery calls"),
        [
            "bucket-a", "bucket-b", "bucket-a", "bucket-b", "bucket-a", "bucket-b", "bucket-a", "bucket-b"
        ]
    );
    let checkpoint = CheckpointManager::load_from_disk(disk, &task.id)
        .await
        .expect("completed administrator receipt")
        .get_checkpoint()
        .await;
    let admin = checkpoint.admin.expect("administrator outcome");
    assert!(admin.completed);
    assert_eq!(admin.outcome.counters.processed, 6, "the fresh coverage pass owns its counters");
}

#[tokio::test]
async fn erasure_set_heal_applies_usage_baseline_to_progress() {
    let temp = TempDir::new().expect("temporary directory should be created");
    let disk = make_resume_disk(&temp).await;
    let storage = Arc::new(MockStorage {
        resume_disk: Mutex::new(Some(disk)),
        usage_baseline: Mutex::new(Some(HealBucketUsageBaseline {
            objects_count: 10,
            bytes: 8,
            generation: Some(1),
        })),
        ..Default::default()
    });
    let request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket-a".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage);

    task.heal_erasure_set(vec!["bucket-a".to_string()], "pool_0_set_0".to_string())
        .await
        .expect("erasure set heal should complete");

    let progress = task.get_progress().await;
    assert_eq!(progress.objects_total_count, 10);
    assert_eq!(progress.objects_total_size, 8);
    assert!(progress.baseline_generation.is_some());
    assert!(progress.baseline_known);
    assert_eq!(progress.bytes_processed, 2);
    assert!((progress.progress_percentage - 25.0).abs() < 0.001);
}

#[tokio::test]
async fn erasure_sets_from_one_usage_snapshot_share_baseline_generation() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage {
        usage_baseline: Mutex::new(Some(HealBucketUsageBaseline {
            objects_count: 10,
            bytes: 8,
            generation: Some(7),
        })),
        ..Default::default()
    });
    let buckets = vec!["bucket-a".to_string()];
    let task_for_set = |set_disk_id: &str| {
        HealTask::from_request(
            HealRequest::new(
                HealType::ErasureSet {
                    buckets: buckets.clone(),
                    set_disk_id: set_disk_id.to_string(),
                },
                HealOptions::default(),
                HealPriority::Normal,
            ),
            storage.clone(),
        )
    };
    let first = task_for_set("pool_0_set_0");
    let second = task_for_set("pool_0_set_1");

    first
        .apply_erasure_set_usage_baseline(&buckets)
        .await
        .expect("first baseline");
    second
        .apply_erasure_set_usage_baseline(&buckets)
        .await
        .expect("second baseline");
    first.progress.write().await.update_object_progress(0, 0, 0, 0, 0);
    second.progress.write().await.update_object_progress(0, 0, 0, 0, 0);
    let first = first.get_progress().await;
    let second = second.get_progress().await;

    let expected_generation = first.baseline_generation;
    assert!(expected_generation.is_some());
    assert_eq!(second.baseline_generation, expected_generation);
    let aggregate = aggregate_heal_progress([first, second]).expect("aggregate progress");
    assert!(aggregate.baseline_known);
    assert_eq!(aggregate.baseline_generation, expected_generation);
    assert_eq!(aggregate.progress_state, HealProgressState::Running);
}

#[tokio::test]
async fn erasure_set_disk_walk_keeps_cluster_usage_baseline_indeterminate() {
    for (scan_mode, source) in [
        (HealScanMode::Deep, HealRequestSource::Admin),
        (HealScanMode::Normal, HealRequestSource::AutoHeal),
    ] {
        let temp = TempDir::new().expect("temporary directory should be created");
        let disk = make_resume_disk(&temp).await;
        let storage = Arc::new(MockStorage {
            resume_disk: Mutex::new(Some(disk)),
            bucket_incarnation_id: Mutex::new(Some(Uuid::from_u128(42))),
            usage_baseline: Mutex::new(Some(HealBucketUsageBaseline {
                objects_count: 10,
                bytes: 8,
                generation: Some(1),
            })),
            ..Default::default()
        });
        let mut request = HealRequest::new(
            HealType::ErasureSet {
                buckets: vec!["bucket-a".to_string()],
                set_disk_id: "pool_0_set_0".to_string(),
            },
            HealOptions {
                scan_mode,
                timeout: None,
                ..Default::default()
            },
            HealPriority::Normal,
        );
        request.source = source;
        let task = HealTask::from_request(request, storage);

        task.heal_erasure_set(vec!["bucket-a".to_string()], "pool_0_set_0".to_string())
            .await
            .expect("erasure set heal should complete");

        let progress = task.get_progress().await;
        assert!(!progress.baseline_known);
        assert_eq!(progress.baseline_generation, None);
        assert_eq!(progress.progress_state, HealProgressState::Indeterminate);
    }
}

#[tokio::test]
async fn erasure_set_heal_ignores_usage_baseline_errors() {
    let temp = TempDir::new().expect("temporary directory should be created");
    let disk = make_resume_disk(&temp).await;
    let storage = Arc::new(MockStorage {
        resume_disk: Mutex::new(Some(disk)),
        usage_baseline_error: Mutex::new(true),
        ..Default::default()
    });
    let request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket-a".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = HealTask::from_request(request, storage);

    task.heal_erasure_set(vec!["bucket-a".to_string()], "pool_0_set_0".to_string())
        .await
        .expect("usage baseline failures should not fail erasure set heal");

    let progress = task.get_progress().await;
    assert_eq!(progress.objects_total_count, 0);
    assert_eq!(progress.objects_total_size, 0);
}

#[tokio::test]
async fn resumable_erasure_set_execution_is_cancelled_while_object_heal_is_pending() {
    let temp = TempDir::new().expect("temporary directory should be created");
    let disk = make_resume_disk(&temp).await;
    let storage = Arc::new(MockStorage {
        block_heal_object: Mutex::new(true),
        resume_disk: Mutex::new(Some(disk)),
        ..Default::default()
    });
    let request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket-a".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            no_lock: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    let task = Arc::new(HealTask::from_request(request, storage.clone()));
    let execution = tokio::spawn({
        let task = task.clone();
        async move { task.execute().await }
    });

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if !storage.object_heal_opts.lock().unwrap().is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("resumable object heal should start");
    task.cancel().await.expect("task cancellation should succeed");

    let result = tokio::time::timeout(Duration::from_secs(1), execution)
        .await
        .expect("cancellation should interrupt the pending resumable heal")
        .expect("task execution should join");
    assert!(matches!(result, Err(Error::TaskCancelled)));
    assert!(storage.bucket_heal_opts.lock().unwrap().iter().all(|opts| opts.no_lock));
    assert!(storage.object_heal_opts.lock().unwrap().iter().all(|opts| opts.no_lock));
}

#[tokio::test]
async fn replacement_owned_executor_keeps_manager_drain_pending_through_failure_persistence() {
    let directory = TempDir::new().expect("survivor root");
    let disk = make_resume_disk(&directory).await;
    let identity = replacement_identity("replacement-a", "device-a", "mount-a");
    let execution = crate::heal::storage::ReplacementExecution::for_test(Vec::new(), vec![identity.clone()]);
    let ownership = Arc::downgrade(&execution);
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let storage = Arc::new(MockStorage {
        bucket_incarnation_id: Mutex::new(Some(Uuid::from_u128(1))),
        replacement_target_identities_ready: Mutex::new(true),
        replacement_target_identity_sequences: Mutex::new(VecDeque::from([vec![identity.clone()], vec![identity]])),
        replacement_execution_fixture: Mutex::new(Some(execution)),
        replacement_format_barrier: Some((entered.clone(), release.clone())),
        resume_disk: Mutex::new(Some(disk.clone())),
        ..Default::default()
    });
    let mut request = directory_backed_replacement_request();
    request.heal_endpoints = vec!["replacement-a".to_string()];
    let task = Arc::new(HealTask::from_request(request, storage.clone()));
    let manager = Arc::new(crate::HealManager::new_without_root_recovery_for_test(storage.clone(), None));
    let parent = manager.test_work_parent();
    let waiter = tokio::spawn({
        let task = task.clone();
        async move { task.execute_owned(Some(parent)).await }
    });
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("owned format I/O must start");
    waiter.abort();
    assert!(waiter.await.expect_err("waiter aborted").is_cancelled());
    task.cancel_token.cancel();
    assert!(ownership.upgrade().is_some(), "issued format I/O still owns execution");
    let stopping = manager.clone();
    let mut first_stop = tokio::spawn(async move { stopping.stop().await });
    let first_pending = tokio::time::timeout(Duration::from_millis(30), &mut first_stop)
        .await
        .is_err();
    first_stop.abort();
    let first_cancelled = first_stop.await.is_err_and(|error| error.is_cancelled());
    let stopping = manager.clone();
    let mut retry = tokio::spawn(async move { stopping.stop().await });
    let retry_pending = tokio::time::timeout(Duration::from_millis(30), &mut retry).await.is_err();
    // Release actual owned work before the assertions/temporary disk cleanup.
    release.notify_one();
    let drained = tokio::time::timeout(Duration::from_secs(5), retry).await;
    assert!(first_pending && first_cancelled && retry_pending);
    drained
        .expect("same owned executor drains")
        .expect("stop waiter joins")
        .expect("normal owned completion");
    tokio::time::timeout(Duration::from_secs(5), async {
        while ownership.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("executor drains after storage completes");
    let state = ResumeManager::load_replacement_intent(disk, &task.id)
        .await
        .expect("failure state")
        .get_state()
        .await;
    assert!(
        state.error_message.as_deref().is_some_and(|error| error.contains("cancel")),
        "{:?}",
        state.error_message
    );
    assert!(!task.replacement_is_running());
    assert!(storage.bucket_heal_calls.lock().unwrap().is_empty());
    assert!(storage.heal_object_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn replacement_owned_mutation_registers_after_handoff_and_survives_cancelled_waiters() {
    let manager = Arc::new(crate::HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage::default()),
        None,
    ));
    let parent = manager.test_work_parent();
    let stopping = manager.clone();
    let mut first = tokio::spawn(async move { stopping.stop().await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !manager.stop_handoff_completed() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("manager closed new admission while the accepted parent remains live");
    let execution = crate::heal::storage::ReplacementExecution::for_test(Vec::new(), Vec::new());
    let ownership = Arc::downgrade(&execution);
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
    let waiter = tokio::spawn(async move {
        execution
            .run_owned(&parent, async move {
                let _ = entered_tx.send(());
                let _ = release_rx.await;
                let _ = finished_tx.send(());
            })
            .await
    });
    entered_rx.await.expect("accepted descendant starts after tracker closure");
    waiter.abort();
    let waiter_cancelled = waiter.await.is_err_and(|error| error.is_cancelled());
    let first_pending = tokio::time::timeout(Duration::from_millis(30), &mut first).await.is_err();
    first.abort();
    let first_cancelled = first.await.is_err_and(|error| error.is_cancelled());
    let stopping = manager.clone();
    let mut retry = tokio::spawn(async move { stopping.stop().await });
    let retry_pending = tokio::time::timeout(Duration::from_millis(30), &mut retry).await.is_err();
    let retained = ownership.upgrade().is_some();
    let _ = release_tx.send(());
    let drained = tokio::time::timeout(Duration::from_secs(5), retry).await;
    let finished = finished_rx.await.is_ok();
    assert!(waiter_cancelled && first_pending && first_cancelled && retry_pending && retained && finished);
    drained
        .expect("actual mutation finishes")
        .expect("repeat waiter joins")
        .expect("same manager owner drains");
    assert!(ownership.upgrade().is_none());
    manager.stop().await.expect("repeat successful receipt remains successful");
}

#[tokio::test]
async fn replacement_owned_mutation_panic_keeps_manager_join_failed() {
    let manager = crate::HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage::default()), None);
    let parent = manager.test_work_parent();
    let execution = crate::heal::storage::ReplacementExecution::for_test(Vec::new(), Vec::new());
    let result = execution
        .run_owned::<()>(&parent, async { panic!("owned replacement mutation panic") })
        .await;
    drop(parent);
    assert!(result.is_err());
    assert!(manager.stop().await.is_err(), "actual child panic must fail the manager owner");
    assert!(manager.stop().await.is_err(), "repeat drain cannot erase the child panic");
}

#[tokio::test]
async fn crash_recovery_skips_deleted_bucket_and_fences_live_bucket_without_recreate() {
    let temp = TempDir::new().expect("temporary resume disk directory should be created");
    let disk = make_resume_disk(&temp).await;
    let live_incarnation = Uuid::from_u128(101);
    let storage = Arc::new(MockStorage {
        resume_disk: Mutex::new(Some(disk)),
        bucket_incarnation_by_name: Mutex::new(HashMap::from([
            ("deleted-bucket".to_string(), None),
            ("live-bucket".to_string(), Some(live_incarnation)),
        ])),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["deleted-bucket".to_string(), "live-bucket".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Low,
    );
    request.source = HealRequestSource::AutoHeal;
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("crash-recovery erasure set heal should skip deleted buckets and complete");

    assert_eq!(
        storage.bucket_heal_calls.lock().expect("bucket heal calls").as_slice(),
        &["live-bucket".to_string()],
        "deleted bucket must not invoke bucket-structure heal"
    );
    assert_eq!(
        storage
            .delete_recovery_calls
            .lock()
            .expect("delete recovery calls")
            .as_slice(),
        &["live-bucket".to_string()],
        "deleted bucket must not invoke delete-transaction recovery"
    );
    let opts = storage.bucket_heal_opts.lock().expect("bucket heal opts");
    assert_eq!(opts.len(), 1);
    assert!(
        !opts[0].recreate,
        "crash-recovery bucket prepass must keep recreate=false so only validated partial loss reconstructs"
    );
}

#[tokio::test]
async fn crash_recovery_skips_stale_incarnation_during_bucket_heal_and_delete_recovery() {
    let temp = TempDir::new().expect("temporary resume disk directory should be created");
    let disk = make_resume_disk(&temp).await;
    let stale_prepass = Uuid::from_u128(201);
    let stale_recovery = Uuid::from_u128(202);
    let live = Uuid::from_u128(203);
    let storage = Arc::new(MockStorage {
        resume_disk: Mutex::new(Some(disk)),
        bucket_incarnation_by_name: Mutex::new(HashMap::from([
            ("deleted-during-prepass".to_string(), Some(stale_prepass)),
            ("deleted-during-recovery".to_string(), Some(stale_recovery)),
            ("live-bucket".to_string(), Some(live)),
        ])),
        typed_bucket_heal_errors: Mutex::new(HashMap::from([(
            "deleted-during-prepass".to_string(),
            VecDeque::from([Error::StaleBucketIncarnation {
                bucket: "deleted-during-prepass".to_string(),
                expected: Some(stale_prepass),
            }]),
        )])),
        delete_recovery_results: Mutex::new(HashMap::from([(
            "deleted-during-recovery".to_string(),
            Err(Error::StaleBucketIncarnation {
                bucket: "deleted-during-recovery".to_string(),
                expected: Some(stale_recovery),
            }),
        )])),
        ..Default::default()
    });
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec![
                "deleted-during-prepass".to_string(),
                "deleted-during-recovery".to_string(),
                "live-bucket".to_string(),
            ],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            recreate_missing: true,
            timeout: None,
            ..Default::default()
        },
        HealPriority::Low,
    );
    request.source = HealRequestSource::AutoHeal;
    let task = HealTask::from_request(request, storage.clone());

    task.execute()
        .await
        .expect("concurrent bucket deletion during prepass or delete recovery must not fail crash recovery");

    assert_eq!(
        storage.bucket_heal_calls.lock().expect("bucket heal calls").as_slice(),
        &[
            "deleted-during-prepass".to_string(),
            "deleted-during-recovery".to_string(),
            "live-bucket".to_string(),
        ]
    );
    assert_eq!(
        storage
            .delete_recovery_calls
            .lock()
            .expect("delete recovery calls")
            .as_slice(),
        &["deleted-during-recovery".to_string(), "live-bucket".to_string()],
        "prepass StaleBucketIncarnation must skip delete recovery for that bucket while continuing live buckets"
    );
}

#[test]
fn heal_type_failure_identity_names_per_key_work_and_leaves_aggregate_types_empty() {
    let version = "version-1".to_string();
    for heal_type in [
        HealType::Object {
            bucket: "bucket".to_string(),
            object: "key".to_string(),
            version_id: Some(version.clone()),
        },
        HealType::ECDecode {
            bucket: "bucket".to_string(),
            object: "key".to_string(),
            version_id: Some(version.clone()),
        },
    ] {
        assert_eq!(heal_type.failure_identity(), ("bucket", "key", Some(version.as_str())));
    }
    assert_eq!(
        HealType::Metadata {
            bucket: "bucket".to_string(),
            object: "key".to_string(),
        }
        .failure_identity(),
        ("bucket", "key", None)
    );
    assert_eq!(
        HealType::DeleteMarkerPurge {
            bucket: "bucket".to_string(),
            object: "key".to_string(),
            version_id: version.clone(),
            purge: rustfs_common::mrf_channel::MrfDeleteMarkerPurge::new(
                Uuid::from_u128(1),
                Uuid::from_u128(1),
                [0; 32],
                vec![1],
            )
            .expect("purge identity"),
        }
        .failure_identity(),
        ("bucket", "key", Some(version.as_str()))
    );
    assert_eq!(
        HealType::Bucket {
            bucket: "bucket".to_string(),
        }
        .failure_identity(),
        ("bucket", "", None)
    );
    assert_eq!(
        HealType::Prefix {
            bucket: "bucket".to_string(),
            prefix: "prefix/".to_string(),
        }
        .failure_identity(),
        ("bucket", "", None)
    );
    assert_eq!(HealType::Cluster.failure_identity(), ("", "", None));
}
