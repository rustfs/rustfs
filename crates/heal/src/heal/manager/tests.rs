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

use super::*;
use crate::heal::EcstoreError;
use crate::heal::outcome::{
    HealAbortReason, HealDeferredReason, HealExecutionOutcome, HealObjectDisposition, HealTraversalCoverage,
};
use crate::heal::resume::{CheckpointManager, ReplacementTargetIdentity};
use crate::heal::storage::{HealObjectInfo, HealStorageAPI};
use crate::heal::task::{BatchHealFailure, HealOptions, HealPriority, HealRequest, HealTask, HealType};
use rustfs_concurrency::{WorkloadAdmissionRegistrySnapshot, WorkloadAdmissionSnapshot};
use rustfs_heal_contracts::heal_channel::{HealOpts, HealRequestSource};
use rustfs_madmin::heal_commands::HealResultItem;
use std::sync::Mutex as StdMutex;
use tempfile::TempDir;

pub(super) mod admin_overlap;
mod admission_timing;
mod owned_workers;
mod root_recovery;
use uuid::Uuid;
mod auto_scan;
mod completion;
mod disposition;
mod legacy_ambiguity_logging;
mod running_mainline;

use super::super::{DiskOption, DiskStore, Endpoint, new_disk, storage_api::status::BucketInfo};

#[tokio::test]
async fn auto_replacement_path_requires_a_non_root_mount() {
    let temp = TempDir::new().expect("temporary replacement root should be created");
    let ready = Endpoint::try_from(temp.path().to_string_lossy().as_ref()).expect("replacement endpoint should parse");
    let missing = Endpoint::try_from(temp.path().join("missing").to_string_lossy().as_ref())
        .expect("missing replacement endpoint should parse");

    let ready_disk = new_disk(
        &ready,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .expect("temporary disk should initialize");
    assert!(
        !super::super::replacement_readiness::auto_replacement_target_ready(&ready_disk, std::slice::from_ref(&ready_disk),)
            .await
    );
    assert!(
        matches!(
            new_disk(
                &missing,
                &DiskOption {
                    cleanup: false,
                    health_check: false,
                },
            )
            .await,
            Err(DiskError::VolumeNotFound)
        ),
        "a missing replacement path must be rejected before admission"
    );
}

#[derive(Debug)]
struct FixedWorkloadProvider {
    class: WorkloadClass,
    active: usize,
    limit: usize,
    state: AdmissionState,
}

impl WorkloadAdmissionSnapshotProvider for FixedWorkloadProvider {
    fn workload_admission_snapshot(&self) -> WorkloadAdmissionRegistrySnapshot {
        WorkloadAdmissionRegistrySnapshot::new(vec![WorkloadAdmissionSnapshot::new(self.class, self.state).with_counts(
            Some(self.active),
            None,
            Some(self.limit),
        )])
    }
}

pub(in crate::heal) async fn process_manager_queue_once(manager: &HealManager) {
    manager
        .process_heal_queue(HealQueueContext {
            heal_queue: &manager.heal_queue,
            active_heals: &manager.active_heals,
            completed_heals: &manager.completed_heals,
            displaced_terminals: &manager.displaced_terminals,
            task_aliases: &manager.task_aliases,
            retrying_heals: &manager.retrying_heals,
            queued_pool_metadata: &manager.queued_pool_metadata,
            mrf_repair_notice_targets: &manager.mrf_repair_notice_targets,
            replacement_recovery_anchors: &manager.replacement_recovery_anchors,
            root_recovery: &manager.root_recovery,
            config: &manager.config,
            statistics: &manager.statistics,
            storage: &manager.storage,
            notify: &manager.notify,
            cancel_token: &manager.cancel_token,
            workload_provider: &manager.workload_provider,
            disposition_cache: &manager.disposition_cache,
            runtime: &manager.runtime,
        })
        .await;
}

struct MockStorage;

fn incarnation_bound_mrf_fallback(incarnation: Uuid) -> HealRequest {
    let mut request = HealRequest::object("mrf-recreated-bucket".to_owned(), "object".to_owned(), None);
    request.source = HealRequestSource::Mrf;
    request.expected_mrf_bucket_incarnation_id = Some(incarnation);
    request.options.pool_index = Some(0);
    request.options.set_index = Some(0);
    request
}

async fn assert_recreated_bucket_fallback_has_its_own_owner(existing_state: &str) {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(Arc::clone(&storage), None);
    let old_incarnation = Uuid::new_v4();
    let new_incarnation = Uuid::new_v4();
    let old_request = incarnation_bound_mrf_fallback(old_incarnation);
    let old_id = old_request.id.clone();
    match existing_state {
        "queued" => {
            let receipt = manager
                .submit_heal_request_with_receipt(old_request)
                .await
                .expect("old fallback must be admitted");
            assert_eq!(receipt.result, HealAdmissionResult::Accepted);
        }
        "active" => {
            manager
                .active_heals
                .lock()
                .await
                .insert(old_id.clone(), Arc::new(HealTask::from_request(old_request, Arc::clone(&storage))));
        }
        "retrying" => {
            manager.retrying_heals.lock().await.insert(
                old_id.clone(),
                RetryingHeal {
                    request: old_request,
                    error: "retry pending".to_owned(),
                    cancel_token: CancellationToken::new(),
                },
            );
        }
        other => panic!("unknown fixture state: {other}"),
    }

    let new_request = incarnation_bound_mrf_fallback(new_incarnation);
    let new_id = new_request.id.clone();
    assert_ne!(new_id, old_id, "the fallback must use a new request ID");
    let receipt = manager
        .submit_heal_request_with_receipt(new_request)
        .await
        .expect("new incarnation admission must be decided");
    assert_eq!(
        receipt.result,
        HealAdmissionResult::Accepted,
        "a {existing_state} fallback for an older bucket incarnation cannot own the new repair"
    );
    assert_eq!(receipt.task_id, new_id, "the new incarnation must retain its own task identity");
    let queue = manager.heal_queue.lock().await;
    assert!(
        queue
            .requests()
            .any(|request| { request.id == new_id && request.expected_mrf_bucket_incarnation_id == Some(new_incarnation) })
    );
    if existing_state == "queued" {
        assert!(
            queue
                .requests()
                .any(|request| { request.id == old_id && request.expected_mrf_bucket_incarnation_id == Some(old_incarnation) })
        );
    }
}

#[tokio::test]
async fn mrf_fallback_recreated_bucket_does_not_merge_into_queued_old_incarnation() {
    assert_recreated_bucket_fallback_has_its_own_owner("queued").await;
}

#[tokio::test]
async fn mrf_fallback_recreated_bucket_does_not_merge_into_active_old_incarnation() {
    assert_recreated_bucket_fallback_has_its_own_owner("active").await;
}

#[tokio::test]
async fn mrf_fallback_recreated_bucket_does_not_merge_into_retrying_old_incarnation() {
    assert_recreated_bucket_fallback_has_its_own_owner("retrying").await;
}

fn incarnation_bound_mrf_fallback_for_version(incarnation: Uuid, version_id: Option<&str>) -> HealRequest {
    let mut request = incarnation_bound_mrf_fallback(incarnation);
    if let HealType::Object { version_id: id, .. } = &mut request.heal_type {
        *id = version_id.map(str::to_owned);
    } else {
        unreachable!("fallback fixture must be an object request");
    }
    request
}

#[tokio::test]
async fn versioned_mrf_fallbacks_merge_into_queued_owner() {
    for version in [Uuid::nil(), Uuid::new_v4()] {
        let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
        let incarnation = Uuid::new_v4();
        let version_id = version.to_string();
        let original = incarnation_bound_mrf_fallback_for_version(incarnation, Some(&version_id));
        let original_id = original.id.clone();
        let accepted = manager
            .submit_heal_request_with_receipt(original)
            .await
            .expect("first queued fallback");
        assert_eq!(accepted.result, HealAdmissionResult::Accepted);
        let merged = manager
            .submit_heal_request_with_receipt(incarnation_bound_mrf_fallback_for_version(incarnation, Some(&version_id)))
            .await
            .expect("duplicate queued fallback");
        assert_eq!(merged.result, HealAdmissionResult::Merged);
        assert_eq!(merged.task_id, original_id);
        assert_eq!(manager.heal_queue.lock().await.len(), 1);
    }
}

#[tokio::test]
async fn mrf_fallback_same_incarnation_merges_but_version_and_scope_remain_distinct() {
    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    let incarnation = Uuid::new_v4();
    let original = incarnation_bound_mrf_fallback(incarnation);
    let original_id = original.id.clone();
    assert_eq!(
        manager
            .submit_heal_request_with_receipt(original)
            .await
            .expect("first fallback")
            .result,
        HealAdmissionResult::Accepted
    );
    let same = manager
        .submit_heal_request_with_receipt(incarnation_bound_mrf_fallback(incarnation))
        .await
        .expect("same-incarnation fallback");
    assert_eq!(same.result, HealAdmissionResult::Merged);
    assert_eq!(same.task_id, original_id);

    let mut versioned = incarnation_bound_mrf_fallback(incarnation);
    versioned.heal_type = HealType::Object {
        bucket: "mrf-recreated-bucket".to_owned(),
        object: "object".to_owned(),
        version_id: Some(Uuid::new_v4().to_string()),
    };
    assert_eq!(
        manager
            .submit_heal_request_with_receipt(versioned)
            .await
            .expect("different version")
            .result,
        HealAdmissionResult::Accepted
    );
    let mut other_scope = incarnation_bound_mrf_fallback(incarnation);
    other_scope.options.pool_index = Some(1);
    assert_eq!(
        manager
            .submit_heal_request_with_receipt(other_scope)
            .await
            .expect("different pool")
            .result,
        HealAdmissionResult::Accepted
    );
    let mut same_id_other_incarnation = incarnation_bound_mrf_fallback(Uuid::new_v4());
    same_id_other_incarnation.id = original_id;
    assert_eq!(
        manager
            .submit_heal_request_with_receipt(same_id_other_incarnation)
            .await
            .expect("same-ID conflict must be decided")
            .result,
        HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning)
    );
}

#[test]
fn mrf_bound_dedup_keys_separate_incarnation_source_and_untrusted_components() {
    let incarnation = Uuid::new_v4();
    let bound = incarnation_bound_mrf_fallback(incarnation);
    let mut unbound = bound.clone();
    unbound.expected_mrf_bucket_incarnation_id = None;
    let mut non_mrf = bound.clone();
    non_mrf.source = HealRequestSource::ReadRepair;
    assert_ne!(PriorityHealQueue::make_dedup_key(&bound), PriorityHealQueue::make_dedup_key(&unbound));
    assert_eq!(
        PriorityHealQueue::make_dedup_key(&non_mrf),
        PriorityHealQueue::make_dedup_key_for_scope(&non_mrf.heal_type, &non_mrf.options),
        "an unrelated source retains its previous scope key even if the MRF-only field is set"
    );
    assert_eq!(PriorityHealQueue::make_dedup_key(&non_mrf), PriorityHealQueue::make_dedup_key(&unbound));

    let mut left = bound.clone();
    left.heal_type = HealType::Object {
        bucket: "mrf-recreated-bucket".to_owned(),
        object: "part:a".to_owned(),
        version_id: Some("b".to_owned()),
    };
    let mut right = bound.clone();
    right.heal_type = HealType::Object {
        bucket: "mrf-recreated-bucket".to_owned(),
        object: "part".to_owned(),
        version_id: Some("a:b".to_owned()),
    };
    assert_eq!(
        PriorityHealQueue::make_dedup_key_for_scope(&left.heal_type, &left.options),
        PriorityHealQueue::make_dedup_key_for_scope(&right.heal_type, &right.options),
        "the legacy delimiter-only key demonstrates the collision"
    );
    assert_ne!(
        PriorityHealQueue::make_dedup_key(&left),
        PriorityHealQueue::make_dedup_key(&right),
        "length-prefixed object and version components must not alias"
    );
    let mut forged = unbound;
    forged.heal_type = HealType::Object {
        bucket: "mrf-recreated-bucket".to_owned(),
        object: PriorityHealQueue::make_dedup_key(&bound),
        version_id: None,
    };
    assert_ne!(PriorityHealQueue::make_dedup_key(&bound), PriorityHealQueue::make_dedup_key(&forged));
}

#[test]
fn mrf_bound_optional_versions_do_not_alias_empty_or_forged_components() {
    let incarnation = Uuid::new_v4();
    for decode in [false, true] {
        let make_request = |object: &str, version_id: Option<&str>| {
            let mut request = incarnation_bound_mrf_fallback(incarnation);
            let bucket = "mrf-recreated-bucket".to_owned();
            let object = object.to_owned();
            let version_id = version_id.map(str::to_owned);
            request.heal_type = if decode {
                HealType::ECDecode {
                    bucket,
                    object,
                    version_id,
                }
            } else {
                HealType::Object {
                    bucket,
                    object,
                    version_id,
                }
            };
            request
        };
        let absent = make_request("object", None);
        let empty = make_request("object", Some(""));
        let forged_object = make_request("object4:some0:", None);
        let forged_version = make_request("object", Some("4:none"));
        let keys = [&absent, &empty, &forged_object, &forged_version].map(PriorityHealQueue::make_dedup_key);
        for (index, key) in keys.iter().enumerate() {
            assert!(keys.iter().skip(index + 1).all(|other| key != other));
        }

        let mut queue = PriorityHealQueue::new();
        assert_eq!(queue.push(absent.clone()), QueuePushOutcome::Accepted);
        assert_eq!(queue.push(empty.clone()), QueuePushOutcome::Accepted);
        assert_eq!(queue.push(make_request("object", None)), QueuePushOutcome::Merged);
        assert_eq!(queue.push(make_request("object", Some(""))), QueuePushOutcome::Merged);
        assert_eq!(queue.len(), 2);

        for source in [HealRequestSource::Mrf, HealRequestSource::ReadRepair] {
            let mut legacy_absent = absent.clone();
            let mut legacy_empty = empty.clone();
            legacy_absent.source = source;
            legacy_empty.source = source;
            if source == HealRequestSource::Mrf {
                legacy_absent.expected_mrf_bucket_incarnation_id = None;
                legacy_empty.expected_mrf_bucket_incarnation_id = None;
            }
            assert_eq!(
                PriorityHealQueue::make_dedup_key(&legacy_absent),
                PriorityHealQueue::make_dedup_key(&legacy_empty),
                "unbound and non-MRF work retain the legacy empty-version key"
            );
        }
    }
}

#[test]
fn mrf_bound_queue_releases_each_incarnation_representative_independently() {
    let mut queue = PriorityHealQueue::new();
    let old = incarnation_bound_mrf_fallback(Uuid::new_v4());
    let old_id = old.id.clone();
    let old_key = PriorityHealQueue::make_dedup_key(&old);
    let new = incarnation_bound_mrf_fallback(Uuid::new_v4());
    let new_id = new.id.clone();
    let new_key = PriorityHealQueue::make_dedup_key(&new);
    let mut forced_old = old.clone();
    forced_old.id = Uuid::new_v4().to_string();
    forced_old.force_start = true;
    let forced_id = forced_old.id.clone();

    assert_eq!(queue.push(old), QueuePushOutcome::Accepted);
    assert_eq!(queue.push(new), QueuePushOutcome::Accepted);
    assert_eq!(queue.push(forced_old), QueuePushOutcome::Accepted);
    assert_eq!(queue.queued_request_id_for_dedup_key(&old_key), Some(old_id.as_str()));
    assert_eq!(queue.queued_request_id_for_dedup_key(&new_key), Some(new_id.as_str()));
    queue
        .remove_request_id(&old_id)
        .expect("remove the old incarnation representative");
    assert_eq!(queue.queued_request_id_for_dedup_key(&old_key), Some(forced_id.as_str()));
    assert_eq!(queue.queued_request_id_for_dedup_key(&new_key), Some(new_id.as_str()));
    assert_eq!(queue.pop_next().expect("new incarnation stays queued").id, new_id);
    assert!(queue.queued_request_id_for_dedup_key(&new_key).is_none());
    assert_eq!(queue.pop_next().expect("forced old owner stays queued").id, forced_id);
    assert!(queue.queued_request_id_for_dedup_key(&old_key).is_none());
}

#[tokio::test]
async fn durable_mrf_recreated_bucket_is_not_merged_into_queued_old_fallback() {
    use rustfs_common::mrf_channel::{MrfIngressResult, MrfIntent, MrfKind, MrfScope, try_rearm_mrf_replay_intent};

    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    let old = incarnation_bound_mrf_fallback(Uuid::new_v4());
    assert_eq!(
        manager
            .submit_heal_request_with_receipt(old)
            .await
            .expect("old fallback")
            .result,
        HealAdmissionResult::Accepted
    );
    let incarnation = Uuid::new_v4();
    let request = incarnation_bound_mrf_fallback(incarnation);
    let request_id = request.id.clone();
    let mut intent = MrfIntent {
        bucket: Arc::from("mrf-recreated-bucket"),
        object: Arc::from("object"),
        version_id: None,
        kind: MrfKind::PartialWrite,
        delete_marker_purge: None,
        scope: Some(MrfScope {
            pool_index: 0,
            set_index: 0,
        }),
        lease: None,
        enqueued_at_ms: 1,
        attempts: 0,
    };
    assert_eq!(try_rearm_mrf_replay_intent(&mut intent), MrfIngressResult::Enqueued);
    let anchor = rustfs_common::mrf_channel::MrfDurableRepairAnchor::from_intent(&intent, incarnation).expect("durable identity");
    let target = MrfRepairNoticeTarget {
        bucket: Arc::clone(&intent.bucket),
        object: Arc::clone(&intent.object),
        version_id: intent.version_id,
        kind: intent.kind,
        scope: intent.scope,
        delete_marker_purge: None,
        lease: intent.lease,
        durable_anchor: Some(anchor.clone()),
    };
    let receipt = manager
        .submit_mrf_heal_request_with_receipt_and_identity(request, target)
        .await
        .expect("durable admission must be decided");
    assert_eq!(
        receipt.result,
        HealAdmissionResult::Accepted,
        "a durable new incarnation needs its own owner"
    );
    assert_eq!(receipt.task_id, request_id);
    assert!(
        manager
            .heal_queue
            .lock()
            .await
            .requests()
            .any(|queued| { queued.id == request_id && queued.expected_mrf_bucket_incarnation_id == Some(incarnation) })
    );
    assert!(
        manager
            .try_in_flight_durable_mrf_anchors()
            .expect("stable owner snapshot")
            .contains(&anchor)
    );
}

#[tokio::test]
async fn durable_mrf_same_incarnation_merge_retains_the_durable_anchor() {
    use rustfs_common::mrf_channel::{MrfIngressResult, MrfIntent, MrfKind, MrfScope, try_rearm_mrf_replay_intent};

    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    let incarnation = Uuid::new_v4();
    let object = format!("same-generation-{}", Uuid::new_v4());
    let make_request = || {
        let mut request = incarnation_bound_mrf_fallback(incarnation);
        request.heal_type = HealType::Object {
            bucket: "mrf-recreated-bucket".to_owned(),
            object: object.clone(),
            version_id: None,
        };
        request
    };
    let old = make_request();
    let old_id = old.id.clone();
    assert_eq!(
        manager
            .submit_heal_request_with_receipt(old)
            .await
            .expect("old fallback")
            .result,
        HealAdmissionResult::Accepted
    );
    let mut intent = MrfIntent {
        bucket: Arc::from("mrf-recreated-bucket"),
        object: Arc::from(object.as_str()),
        version_id: None,
        kind: MrfKind::PartialWrite,
        delete_marker_purge: None,
        scope: Some(MrfScope {
            pool_index: 0,
            set_index: 0,
        }),
        lease: None,
        enqueued_at_ms: 1,
        attempts: 0,
    };
    assert_eq!(try_rearm_mrf_replay_intent(&mut intent), MrfIngressResult::Enqueued);
    let anchor = rustfs_common::mrf_channel::MrfDurableRepairAnchor::from_intent(&intent, incarnation).expect("durable identity");
    let target = MrfRepairNoticeTarget {
        bucket: Arc::clone(&intent.bucket),
        object: Arc::clone(&intent.object),
        version_id: intent.version_id,
        kind: intent.kind,
        scope: intent.scope,
        delete_marker_purge: None,
        lease: intent.lease,
        durable_anchor: Some(anchor.clone()),
    };
    let merged = manager
        .submit_mrf_heal_request_with_receipt_and_identity(make_request(), target)
        .await
        .expect("durable same-incarnation admission");
    assert_eq!(merged.result, HealAdmissionResult::Merged);
    assert_eq!(merged.task_id, old_id);
    assert!(
        manager
            .try_in_flight_durable_mrf_anchors()
            .expect("stable owner snapshot")
            .contains(&anchor)
    );
}

fn completed_retention_fixture(completed_at: SystemTime) -> CompletedHealStatus {
    CompletedHealStatus {
        task_id: "fixture-token".to_string(),
        source: HealRequestSource::Internal,
        outcome: None,
        heal_type: HealType::Cluster,
        options: HealOptions::default(),
        status: HealTaskStatus::Completed,
        progress: Some(HealProgress {
            objects_scanned: 9,
            objects_healed: 8,
            objects_failed: 1,
            ..Default::default()
        }),
        retained_bytes: std::sync::OnceLock::new(),
        result_items_truncated: false,
        completed_at,
        seqed_items: vec![(3, HealResultItem::default()), (4, HealResultItem::default())],
        next_seq: 5,
        min_seq: 3,
    }
}

#[test]
fn completed_retention_cursor_boundaries_preserve_progress() {
    let completed = completed_retention_fixture(SystemTime::now());
    for (cursor, count, lagged) in [
        (0, 2, true),
        (1, 2, true),
        (2, 2, false),
        (3, 1, false),
        (4, 0, false),
        (5, 0, false),
        (u64::MAX, 0, false),
    ] {
        let report = completed_task_report(&completed, Some(cursor));
        assert_eq!(report.result_items.len(), count, "cursor={cursor}");
        assert_eq!(report.result_items_truncated, lagged, "cursor={cursor}");
        assert_eq!(report.progress, completed.progress);
        assert_eq!((report.next_seq, report.min_seq), (5, 3));
    }
    assert_eq!(completed_task_report(&completed, None).result_items.len(), 2);
}

#[tokio::test]
async fn completed_retention_displaced_alias_does_not_resurrect_evicted_snapshot() {
    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    let request = HealRequest::bucket("bucket".to_string());
    manager.insert_task_alias("alias", &request.id).await;
    let terminal = record_displaced_terminal(&manager.displaced_terminals, &request);
    lock_displaced_terminals(&manager.displaced_terminals).remove(&request.id);
    remove_displaced_task_aliases(&manager.task_aliases, &manager.displaced_terminals, &request.id, &terminal).await;
    for token in [&request.id, &"alias".to_string()] {
        assert!(matches!(manager.get_task_report(token).await, Err(Error::TaskNotFound { .. })));
    }
    assert!(manager.task_aliases.lock().await.is_empty());
    assert!(lock_displaced_terminals(&manager.displaced_terminals).is_empty());
}

#[test]
fn completed_retention_count_ttl_and_alias_eviction_are_bounded() {
    let now = SystemTime::now();
    let mut entries = HashMap::new();
    let oldest = Arc::new(completed_retention_fixture(now - KEEP_HEAL_TASK_STATUS_DURATION));
    entries.insert("oldest".to_string(), Arc::clone(&oldest));
    entries.insert("oldest-alias".to_string(), Arc::clone(&oldest));
    for index in 2..MAX_COMPLETED_HEAL_TOKENS {
        entries.insert(format!("task-{index}"), Arc::new(completed_retention_fixture(now)));
    }
    prune_completed_heal_statuses_at(&mut entries, now);
    assert_eq!(entries.len(), MAX_COMPLETED_HEAL_TOKENS);
    entries.insert("cap-plus-one".to_string(), Arc::new(completed_retention_fixture(now)));
    prune_completed_heal_statuses_at(&mut entries, now);
    assert_eq!(entries.len(), MAX_COMPLETED_HEAL_TOKENS - 1);
    assert!(!entries.contains_key("oldest"));
    assert!(!entries.contains_key("oldest-alias"));
    entries.clear();
    entries.insert("ttl-boundary".to_string(), oldest);
    entries.insert(
        "expired".to_string(),
        Arc::new(completed_retention_fixture(
            now - KEEP_HEAL_TASK_STATUS_DURATION - Duration::from_nanos(1),
        )),
    );
    entries.insert("future".to_string(), Arc::new(completed_retention_fixture(now + Duration::from_nanos(1))));
    prune_completed_heal_statuses_at(&mut entries, now);
    assert_eq!(entries.len(), 2);
    assert!(entries.contains_key("ttl-boundary"));
    assert!(entries.contains_key("future"), "clock rollback must not expire a new completion");
    prune_completed_heal_statuses_at(&mut entries, now + Duration::from_nanos(1));
    assert_eq!(entries.len(), 1);
    assert!(entries.contains_key("future"));
    prune_completed_heal_statuses_at(&mut entries, now + Duration::from_nanos(1) + KEEP_HEAL_TASK_STATUS_DURATION);
    assert!(entries.contains_key("future"), "the exact TTL boundary remains retained");
    prune_completed_heal_statuses_at(&mut entries, now + Duration::from_nanos(2) + KEEP_HEAL_TASK_STATUS_DURATION);
    assert!(entries.is_empty());
}

#[tokio::test]
async fn completed_retention_clock_rollback_preserves_terminal_alias_queries() {
    let completed_at = SystemTime::now() + Duration::from_secs(3600);
    for status in [
        HealTaskStatus::Completed,
        HealTaskStatus::Failed {
            error: "fixture failure".to_string(),
        },
        HealTaskStatus::Cancelled,
    ] {
        let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
        let mut snapshot = completed_retention_fixture(completed_at);
        snapshot.status = status.clone();
        let expected_progress = snapshot.progress.clone();
        let snapshot = Arc::new(snapshot);
        {
            let mut completed = manager.completed_heals.lock().await;
            completed.insert("canonical".to_string(), Arc::clone(&snapshot));
            completed.insert("alias".to_string(), Arc::clone(&snapshot));
        }
        for token in ["canonical", "alias"] {
            let report = manager
                .get_task_report_since(token, Some(3))
                .await
                .expect("a clock rollback must retain terminal queries");
            assert_eq!(report.status, status);
            assert_eq!(report.progress, expected_progress);
            assert_eq!(report.result_items.len(), 1);
            assert_eq!((report.min_seq, report.next_seq), (3, 5));
            assert!(!report.result_items_truncated);
        }
        let mut completed = manager.completed_heals.lock().await;
        prune_completed_heal_statuses_at(&mut completed, completed_at + KEEP_HEAL_TASK_STATUS_DURATION);
        assert_eq!(completed.len(), 2, "both tokens remain at the exact TTL boundary");
        prune_completed_heal_statuses_at(&mut completed, completed_at + KEEP_HEAL_TASK_STATUS_DURATION + Duration::from_nanos(1));
        assert!(completed.is_empty(), "both tokens expire after the TTL");
    }
}

#[test]
fn completed_retention_clock_rollback_keeps_count_and_alias_eviction_bounded() {
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(3600);
    let oldest = Arc::new(completed_retention_fixture(now + Duration::from_secs(1)));
    let mut entries = HashMap::from([
        ("oldest".to_string(), Arc::clone(&oldest)),
        ("oldest-alias".to_string(), oldest),
    ]);
    for index in 2..=MAX_COMPLETED_HEAL_TOKENS {
        entries.insert(
            format!("task-{index}"),
            Arc::new(completed_retention_fixture(now + Duration::from_secs(2))),
        );
    }
    prune_completed_heal_statuses_at(&mut entries, now);
    assert_eq!(entries.len(), MAX_COMPLETED_HEAL_TOKENS - 1);
    assert!(!entries.contains_key("oldest"));
    assert!(!entries.contains_key("oldest-alias"));
}

#[test]
fn completed_retention_total_byte_cap_and_cap_plus_one() {
    let now = SystemTime::now();
    for completed_at in [now, now + Duration::from_secs(1)] {
        let key = "large".to_string();
        let mut entry = completed_retention_fixture(completed_at);
        let base_bytes = entry.retained_bytes() + key.capacity() + size_of::<(String, Arc<CompletedHealStatus>)>();
        entry.retained_bytes.take();
        entry.status = HealTaskStatus::Failed {
            error: "x".repeat(MAX_COMPLETED_HEAL_BYTES - base_bytes),
        };
        assert_eq!(
            entry.retained_bytes() + key.capacity() + size_of::<(String, Arc<CompletedHealStatus>)>(),
            MAX_COMPLETED_HEAL_BYTES
        );
        let mut entries = HashMap::from([(key, Arc::new(entry))]);
        prune_completed_heal_statuses_at(&mut entries, now);
        assert_eq!(entries.len(), 1, "exact byte cap remains retained");
        let mut over = Arc::try_unwrap(entries.remove("large").expect("entry retained")).expect("entry not shared");
        over.retained_bytes.take();
        if let HealTaskStatus::Failed { error } = &mut over.status {
            *error = "x".repeat(error.len() + 1);
        }
        entries.insert("large".to_string(), Arc::new(over));
        prune_completed_heal_statuses_at(&mut entries, now);
        assert!(entries.is_empty(), "oversized metadata cannot escape total byte bound");
    }
}

#[tokio::test]
async fn completed_retention_large_window_keeps_cursors_and_progress() {
    let task = HealTask::from_request(HealRequest::bucket("bucket".to_string()), Arc::new(MockStorage));
    let mut snapshot = completed_retention_fixture(SystemTime::now());
    snapshot.seqed_items[0].1.detail = "x".repeat(MAX_COMPLETED_HEAL_RESULT_BYTES);
    snapshot.bound_result_window();
    assert_eq!(snapshot.seqed_items.len(), 1);
    assert_eq!((snapshot.min_seq, snapshot.next_seq), (4, 5));
    assert!(snapshot.result_items_truncated);
    assert!(snapshot.retained_bytes() < MAX_COMPLETED_HEAL_RESULT_BYTES);
    let report = completed_task_report(&snapshot, Some(0));
    assert_eq!(report.progress.expect("progress retained").objects_scanned, 9);
    assert!(report.result_items_truncated);
    let active_max = task.get_result_items_since(Some(u64::MAX)).await;
    assert!(active_max.items.is_empty());
    assert!(!active_max.lagged);
}

#[test]
fn completed_retention_result_byte_cap_and_cap_plus_one() {
    for extra in [0, 1] {
        let mut snapshot = completed_retention_fixture(SystemTime::now());
        snapshot.seqed_items = vec![(
            4,
            HealResultItem {
                detail: "x".repeat(MAX_COMPLETED_HEAL_RESULT_BYTES - size_of::<(u64, HealResultItem)>() + extra),
                ..Default::default()
            },
        )];
        snapshot.min_seq = 4;
        snapshot.bound_result_window();
        assert_eq!(snapshot.seqed_items.len(), 1 - extra);
        assert_eq!(snapshot.result_items_truncated, extra == 1);
        assert_eq!(snapshot.min_seq, if extra == 0 { 4 } else { 5 });
        assert_eq!(snapshot.next_seq, 5);
        assert_eq!(snapshot.progress.as_ref().expect("progress retained").objects_scanned, 9);
    }
}

#[derive(Default)]
struct CompletedRetentionHook {
    started: Notify,
    execute: Notify,
    handoff: Notify,
    finish: Notify,
    pause_before_publish: bool,
    before_publish: Notify,
    publish: Notify,
    prepared_status: Mutex<Option<HealTaskStatus>>,
}

static COMPLETED_RETENTION_HOOKS: LazyLock<Mutex<HashMap<String, Arc<CompletedRetentionHook>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub(super) async fn pause_completed_retention_handoff(task_id: &str) {
    let hook = COMPLETED_RETENTION_HOOKS.lock().await.get(task_id).cloned();
    if let Some(hook) = hook {
        hook.handoff.notify_one();
        hook.finish.notified().await;
    }
}

pub(super) async fn pause_completed_retention_before_publish(task_id: &str, status: &HealTaskStatus) {
    let hook = COMPLETED_RETENTION_HOOKS.lock().await.get(task_id).cloned();
    if let Some(hook) = hook.filter(|hook| hook.pause_before_publish) {
        *hook.prepared_status.lock().await = Some(status.clone());
        hook.before_publish.notify_one();
        hook.publish.notified().await;
    }
}

#[tokio::test]
async fn canonical_outcome_cancel_wins_before_worker_finalizes_success() {
    use crate::heal::outcome::{HealAbortReason, HealExecutionOutcome};
    use crate::heal::task::{OUTCOME_FINISH_TEST_HOOK, OutcomeFinishTestHook};
    let bucket = "canonical-outcome-cancel-before-finish";
    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    let request = HealRequest::object(bucket.to_string(), "object".to_string(), None);
    let task_id = request.id.clone();
    let duplicate = HealRequest::object(bucket.to_string(), "object".to_string(), None);
    let alias = duplicate.id.clone();
    let retention_hook = Arc::new(CompletedRetentionHook::default());
    {
        let mut hooks = COMPLETED_RETENTION_HOOKS.lock().await;
        hooks.insert(bucket.to_string(), retention_hook.clone());
        hooks.insert(task_id.clone(), retention_hook.clone());
    }
    let finish_hook = Arc::new(OutcomeFinishTestHook {
        task_id: task_id.clone(),
        reached: Notify::new(),
        release: Notify::new(),
    });
    *OUTCOME_FINISH_TEST_HOOK.lock().await = Some(finish_hook.clone());
    manager.submit_heal_request(request).await.expect("admit original");
    manager.submit_heal_request(duplicate).await.expect("admit alias");
    process_manager_queue_once(&manager).await;
    tokio::time::timeout(Duration::from_secs(5), retention_hook.started.notified())
        .await
        .expect("storage started");
    retention_hook.execute.notify_one();
    tokio::time::timeout(Duration::from_secs(5), finish_hook.reached.notified())
        .await
        .expect("storage returned before outcome finalization");
    manager.cancel_task(&alias).await.expect("cancel wins publication");
    finish_hook.release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), retention_hook.handoff.notified())
        .await
        .expect("scheduler completes cancelled handoff");
    for token in [&task_id, &alias] {
        let report = manager.get_task_report(token).await.expect("cancelled token retained");
        assert_eq!(report.status, HealTaskStatus::Cancelled);
        assert_eq!(
            report.outcome.as_ref().expect("frozen outcome").execution,
            HealExecutionOutcome::Aborted(HealAbortReason::Cancelled)
        );
    }
    retention_hook.finish.notify_one();
    *OUTCOME_FINISH_TEST_HOOK.lock().await = None;
    COMPLETED_RETENTION_HOOKS
        .lock()
        .await
        .retain(|key, _| key != bucket && key != &task_id);
}

#[tokio::test]
async fn completed_retention_cancel_wins_over_a_prepared_retry_snapshot() {
    let bucket = "completed-retention-retry-cancel";
    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    let request = HealRequest::object(bucket.to_string(), "object".to_string(), None);
    let task_id = request.id.clone();
    let duplicate = HealRequest::object(bucket.to_string(), "object".to_string(), None);
    let alias = duplicate.id.clone();
    let hook = Arc::new(CompletedRetentionHook {
        pause_before_publish: true,
        ..Default::default()
    });
    {
        let mut hooks = COMPLETED_RETENTION_HOOKS.lock().await;
        hooks.insert(bucket.to_string(), Arc::clone(&hook));
        hooks.insert(task_id.clone(), Arc::clone(&hook));
    }
    manager.submit_heal_request(request).await.expect("admit original");
    manager.submit_heal_request(duplicate).await.expect("admit alias");
    process_manager_queue_once(&manager).await;
    tokio::time::timeout(Duration::from_secs(5), hook.started.notified())
        .await
        .expect("scheduler starts");
    let task = manager.active_heals.lock().await.get(&task_id).cloned().expect("active task");
    task.progress.write().await.update_object_progress(1, 1, 0, 0, 4096);
    hook.execute.notify_one();
    tokio::time::timeout(Duration::from_secs(5), hook.before_publish.notified())
        .await
        .expect("retry snapshot prepared");
    manager.cancel_task(&alias).await.expect("cancel wins active ownership");
    assert!(matches!(*hook.prepared_status.lock().await, Some(HealTaskStatus::Retrying { .. })));
    hook.publish.notify_one();
    tokio::time::timeout(Duration::from_secs(5), hook.handoff.notified())
        .await
        .expect("scheduler finishes handoff");
    for token in [&task_id, &alias] {
        let report = manager.get_task_report(token).await.expect("cancelled token retained");
        assert_eq!(report.status, HealTaskStatus::Cancelled);
        assert_eq!(
            report.outcome.as_ref().expect("cancelled outcome retained").execution,
            crate::heal::outcome::HealExecutionOutcome::Aborted(crate::heal::outcome::HealAbortReason::Cancelled)
        );
        assert_eq!(report.progress.expect("frozen progress").objects_scanned, 1);
    }
    assert!(!manager.retrying_heals.lock().await.contains_key(&task_id));
    assert!(!manager.heal_queue.lock().await.contains_request_id(&task_id));
    hook.finish.notify_one();
    COMPLETED_RETENTION_HOOKS
        .lock()
        .await
        .retain(|key, _| key != bucket && key != &task_id);
}

#[tokio::test]
async fn completed_retention_scheduler_preserves_progress_aliases_and_atomic_handoff() {
    for outcome in ["success", "failed", "cancelled"] {
        let bucket = format!("completed-retention-{outcome}");
        let hook = Arc::new(CompletedRetentionHook::default());
        let manager = Arc::new(HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None));
        let request = HealRequest::object(bucket.clone(), "object".to_string(), None);
        let task_id = request.id.clone();
        let duplicate = HealRequest::object(bucket.clone(), "object".to_string(), None);
        let alias = duplicate.id.clone();
        {
            let mut hooks = COMPLETED_RETENTION_HOOKS.lock().await;
            hooks.insert(bucket.clone(), Arc::clone(&hook));
            hooks.insert(task_id.clone(), Arc::clone(&hook));
        }
        manager.submit_heal_request(request).await.expect("admit original");
        manager.submit_heal_request(duplicate).await.expect("admit alias");
        process_manager_queue_once(&manager).await;
        tokio::time::timeout(Duration::from_secs(5), hook.started.notified())
            .await
            .expect("scheduler reaches storage");
        let task = manager
            .active_heals
            .lock()
            .await
            .get(&task_id)
            .cloned()
            .expect("task is active");
        task.progress.write().await.update_object_progress(1, 1, 0, 0, 4096);
        let before = manager.get_task_report(&alias).await.expect("alias resolves active progress");
        assert_eq!(before.progress.as_ref().expect("active progress").objects_scanned, 1);
        let poll_manager = Arc::clone(&manager);
        let poll_alias = alias.clone();
        let stop = CancellationToken::new();
        let poll_stop = stop.clone();
        let polling = tokio::spawn(async move {
            while !poll_stop.is_cancelled() {
                let report = poll_manager
                    .get_task_report(&poll_alias)
                    .await
                    .expect("handoff must never return NotFound");
                assert!(report.progress.expect("progress never disappears").objects_scanned >= 1);
                tokio::task::yield_now().await;
            }
        });
        if outcome == "cancelled" {
            manager.cancel_task(&alias).await.expect("cancel active task by alias");
        } else {
            hook.execute.notify_one();
        }
        tokio::time::timeout(Duration::from_secs(5), hook.handoff.notified())
            .await
            .expect("scheduler archives terminal");
        assert!(!manager.active_heals.lock().await.contains_key(&task_id));
        let expected = task.get_progress().await;
        let expected_outcome = task.get_outcome().await;
        for token in [&task_id, &alias] {
            assert_eq!(manager.get_task_progress(token).await.expect("terminal progress query"), expected);
            let report = manager
                .get_task_report_for_path_since(&format!("{bucket}/object"), token, Some(u64::MAX))
                .await
                .expect("terminal token remains queryable at handoff");
            assert_eq!(report.progress.as_ref(), Some(&expected));
            assert_eq!(report.outcome.as_deref(), Some(&expected_outcome));
            assert!(report.result_items.is_empty());
            match outcome {
                "success" => assert_eq!(report.status, HealTaskStatus::Completed),
                "failed" => assert!(matches!(report.status, HealTaskStatus::Failed { .. })),
                _ => assert_eq!(report.status, HealTaskStatus::Cancelled),
            }
        }
        let retained = manager.completed_heals.lock().await;
        assert!(Arc::ptr_eq(&retained[&task_id], &retained[&alias]));
        drop(retained);
        stop.cancel();
        polling.await.expect("concurrent polling succeeds");
        // Archived progress must not alias a mutable live progress object.
        task.progress.write().await.objects_scanned = 999;
        assert_eq!(manager.get_task_report(&alias).await.expect("frozen report").progress, Some(expected));
        hook.finish.notify_one();
        COMPLETED_RETENTION_HOOKS
            .lock()
            .await
            .retain(|key, _| key != &bucket && key != &task_id);
    }
}

#[async_trait::async_trait]
impl HealStorageAPI for MockStorage {
    async fn repair_unclean_pool_metadata(&self, _pool: usize, _set: usize, _disks: Vec<(String, Uuid)>) -> Result<()> {
        Err(Error::Storage(crate::heal::StorageError::SlowDown))
    }

    async fn bucket_incarnation_id(&self, bucket: &str) -> Result<Option<Uuid>> {
        Ok(if bucket.starts_with("legacy-held-") || bucket.starts_with("heal-quorum-cooldown-") {
            root_recovery::test_bucket_incarnation(bucket)
        } else {
            None
        })
    }

    async fn admit_bucket_incarnation(&self, bucket: &str) -> Result<Uuid> {
        if bucket.starts_with("incarnation-metadata-unavailable-") {
            return Err(Error::Storage(EcstoreError::SlowDown));
        }
        root_recovery::test_bucket_incarnation(bucket)
            .filter(|id| !id.is_nil())
            .ok_or_else(|| Error::StaleBucketIncarnation {
                bucket: bucket.to_owned(),
                expected: None,
            })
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
    ) -> Result<crate::heal::storage::HealStorageObjectResult> {
        self.validate_bucket_incarnation(bucket, Some(expected)).await?;
        self.heal_object_with_receipt(bucket, object, version_id, opts).await
    }

    async fn get_object_meta(&self, _bucket: &str, _object: &str) -> Result<Option<HealObjectInfo>> {
        Ok(None)
    }

    async fn ec_decode_rebuild(&self, _bucket: &str, _object: &str) -> Result<Vec<u8>> {
        Ok(Vec::new())
    }

    async fn get_bucket_info(&self, _bucket: &str) -> Result<Option<BucketInfo>> {
        Ok(None)
    }

    async fn list_buckets_for_admin_heal(
        &self,
        _selector: Option<crate::heal::storage_api::storage::DiskSetSelector>,
    ) -> Result<Vec<BucketInfo>> {
        self.list_buckets().await
    }

    async fn list_buckets(&self) -> Result<Vec<BucketInfo>> {
        if let Some(hook) = manager_recovery_test_hook() {
            *hook.listed.lock().expect("manager recovery listed lock should not poison") = true;
        }
        Ok(Vec::new())
    }

    async fn object_exists(&self, bucket: &str, _object: &str) -> Result<bool> {
        let hook = COMPLETED_RETENTION_HOOKS.lock().await.get(bucket).cloned();
        if let Some(hook) = hook {
            hook.started.notify_one();
            hook.execute.notified().await;
            return Ok(true);
        }
        Ok(bucket == "retry-transition"
            || bucket.starts_with("legacy-held-")
            || bucket.starts_with("legacy-ambiguity-scheduler-"))
    }

    async fn heal_object(
        &self,
        bucket: &str,
        object: &str,
        _version_id: Option<&str>,
        _opts: &HealOpts,
    ) -> Result<(HealResultItem, Option<Error>)> {
        if bucket.starts_with("heal-start-retry-deadline-object-") && object == "blocked" {
            let hook = COMPLETED_RETENTION_HOOKS.lock().await[bucket].clone();
            hook.started.notify_one();
            std::future::pending::<()>().await;
        }
        if bucket.starts_with("legacy-ambiguity-scheduler-") {
            return Err(Error::Storage(EcstoreError::DeleteRecoveryLegacyAmbiguous));
        }
        if matches!(
            bucket,
            "legacy-held-pending-scheduler" | "legacy-held-repaired-scheduler" | "legacy-held-repaired-oversized-scheduler"
        ) {
            let drives = vec![rustfs_madmin::heal_commands::HealDriveInfo {
                state: "ok".to_owned(),
                ..Default::default()
            }];
            return Ok((
                HealResultItem {
                    legacy_identity_unverified: true,
                    resolved_version_id: Some([0; 16]),
                    disk_count: 1,
                    object_size: 8192,
                    detail: if bucket == "legacy-held-repaired-oversized-scheduler" {
                        "x".repeat(MAX_COMPLETED_HEAL_RESULT_BYTES)
                    } else {
                        rustfs_heal_contracts::heal_channel::LEGACY_OBJECT_IDENTITY_UNVERIFIED_DETAIL.to_owned()
                    },
                    before: rustfs_madmin::heal_commands::Infos {
                        drives: vec![rustfs_madmin::heal_commands::HealDriveInfo {
                            state: if bucket.starts_with("legacy-held-repaired-") {
                                "missing"
                            } else {
                                "ok"
                            }
                            .to_owned(),
                            ..Default::default()
                        }],
                    },
                    after: rustfs_madmin::heal_commands::Infos { drives },
                    ..Default::default()
                },
                None,
            ));
        }
        if bucket == "completed-retention-failed" {
            return Err(Error::TaskExecutionFailed {
                message: "retention fixture failure".to_string(),
            });
        }
        if let Some(hook) = manager_recovery_test_hook() {
            *hook
                .heal_object_calls
                .lock()
                .expect("manager recovery object call lock should not poison") += 1;
        }
        if bucket == "heal-quorum-cooldown-object" {
            return Ok((
                HealResultItem {
                    read_quorum_failure_scope: rustfs_madmin::heal_commands::ReadQuorumFailureScope::Object,
                    ..Default::default()
                },
                Some(Error::Storage(EcstoreError::ErasureReadQuorum)),
            ));
        }
        if bucket == "heal-quorum-cooldown-regression" {
            return Ok((HealResultItem::default(), Some(Error::Storage(EcstoreError::ErasureReadQuorum))));
        }
        if matches!(
            bucket,
            "retry-transition" | owned_workers::RETRY_BUCKET | "completed-retention-retry-cancel"
        ) {
            return Ok((
                HealResultItem::default(),
                Some(Error::Storage(EcstoreError::InsufficientReadQuorum(
                    bucket.to_string(),
                    "object".to_string(),
                ))),
            ));
        }
        Ok((
            HealResultItem {
                detail: if bucket.starts_with("legacy-held-") {
                    rustfs_heal_contracts::heal_channel::LEGACY_OBJECT_IDENTITY_UNVERIFIED_DETAIL.to_owned()
                } else {
                    String::new()
                },
                ..Default::default()
            },
            None,
        ))
    }

    async fn heal_bucket(&self, _bucket: &str, _opts: &HealOpts) -> Result<HealResultItem> {
        if let Some(hook) = manager_recovery_test_hook() {
            *hook
                .bucket_heal_calls
                .lock()
                .expect("manager recovery bucket call lock should not poison") += 1;
        }
        Ok(HealResultItem::default())
    }

    async fn heal_format(&self, _dry_run: bool) -> Result<(HealResultItem, Option<Error>)> {
        if let Some(hook) = manager_recovery_test_hook() {
            *hook
                .global_format_calls
                .lock()
                .expect("manager recovery global format call lock should not poison") += 1;
        }
        Ok((HealResultItem::default(), None))
    }

    async fn heal_replacement_format(
        &self,
        _dry_run: bool,
        _pool_index: usize,
        _set_index: usize,
        _targets: &[String],
    ) -> Result<(HealResultItem, Option<Error>)> {
        if let Some(hook) = manager_recovery_test_hook() {
            *hook
                .replacement_format_calls
                .lock()
                .expect("manager recovery replacement format call lock should not poison") += 1;
        }
        Ok((HealResultItem::default(), None))
    }

    async fn list_objects_for_heal_page(
        &self,
        bucket: &str,
        _prefix: &str,
        continuation_token: Option<&str>,
        _include_lifecycle_object_info: bool,
    ) -> Result<(Vec<crate::heal::storage::HealListItem>, Option<String>, bool)> {
        if bucket.starts_with("admin-bucket-rescan") {
            if continuation_token.is_some() {
                let hook = COMPLETED_RETENTION_HOOKS.lock().await[bucket].clone();
                hook.started.notify_one();
                hook.execute.notified().await;
                return Ok((Vec::new(), None, false));
            }
            return Ok((
                vec![crate::heal::storage::HealListItem {
                    name: "already-visited".to_string(),
                    version_id: None,
                    mod_time_unix_nanos: None,
                    lifecycle_object_info: None,
                    is_delete_marker: false,
                }],
                Some("next".to_string()),
                true,
            ));
        }
        if bucket.starts_with("heal-start-retry-deadline-") {
            if continuation_token.is_some() {
                let hook = COMPLETED_RETENTION_HOOKS.lock().await[bucket].clone();
                hook.started.notify_one();
                std::future::pending::<()>().await;
            }
            let listing_timeout = bucket.starts_with("heal-start-retry-deadline-listing-");
            let names = if listing_timeout {
                vec!["completed"]
            } else {
                vec!["completed", "blocked"]
            };
            let objects = names
                .into_iter()
                .map(|name| crate::heal::storage::HealListItem {
                    name: name.to_string(),
                    version_id: None,
                    mod_time_unix_nanos: None,
                    lifecycle_object_info: None,
                    is_delete_marker: false,
                })
                .collect();
            return Ok((objects, listing_timeout.then(|| "next".to_string()), listing_timeout));
        }
        Ok((Vec::new(), None, false))
    }

    async fn get_disk_for_resume(&self, _set_disk_id: &str) -> Result<DiskStore> {
        Err(Error::other("not implemented in tests"))
    }

    async fn get_replacement_resume_disk(
        &self,
        _set_disk_id: &str,
        _task_id: &str,
        _excluded_targets: &[String],
    ) -> Result<crate::heal::storage::ReplacementResumeDisk> {
        let Some(hook) = manager_recovery_test_hook() else {
            return Err(Error::other("not implemented in tests"));
        };
        Ok(crate::heal::storage::ReplacementResumeDisk::Existing(
            hook.replacement_resume_disk.clone(),
        ))
    }
}

#[tokio::test]
async fn admin_bucket_heal_admitted_before_scan_reuses_the_first_pass() {
    let bucket = "admin-bucket-rescan-pending";
    let hook = Arc::new(CompletedRetentionHook::default());
    COMPLETED_RETENTION_HOOKS
        .lock()
        .await
        .insert(bucket.to_string(), hook.clone());
    let mut request = HealRequest::bucket(bucket.to_string());
    request.source = HealRequestSource::Admin;
    request.bucket_incarnation_id = root_recovery::test_bucket_incarnation(bucket);
    request.options.recursive = true;
    let task = Arc::new(HealTask::from_request(request, Arc::new(MockStorage)));
    assert!(task.request_bucket_rescan());
    assert!(task.request_bucket_rescan());

    let execute = tokio::spawn({
        let task = task.clone();
        async move { task.execute().await }
    });
    tokio::time::timeout(Duration::from_secs(5), hook.started.notified())
        .await
        .expect("the first pass should reach the second page");
    hook.execute.notify_one();
    tokio::time::timeout(Duration::from_secs(5), execute)
        .await
        .expect("a pre-scan merge should finish with the first pass")
        .expect("executor should not panic")
        .expect("heal should succeed");
    assert_eq!(task.get_progress().await.objects_scanned, 1);
    COMPLETED_RETENTION_HOOKS.lock().await.remove(bucket);
}

#[tokio::test]
async fn overlapping_admin_bucket_heal_rescans_before_finishing() {
    let bucket = "admin-bucket-rescan";
    let manager = manager_with_policy(HealOverlapPolicy::Merge);
    let hook = Arc::new(CompletedRetentionHook {
        pause_before_publish: true,
        ..Default::default()
    });
    let request = || {
        let mut request = HealRequest::bucket(bucket.to_string());
        request.source = HealRequestSource::Admin;
        request.options.recursive = true;
        request.options.scan_mode = rustfs_heal_contracts::heal_channel::HealScanMode::Deep;
        request
    };
    let first_request = request();
    let task_id = first_request.id.clone();
    {
        let mut hooks = COMPLETED_RETENTION_HOOKS.lock().await;
        hooks.insert(bucket.to_string(), hook.clone());
        hooks.insert(task_id.clone(), hook.clone());
    }
    let receipt = manager
        .submit_heal_request_with_receipt(first_request)
        .await
        .expect("admit the original bucket heal");
    assert_eq!(receipt.result, HealAdmissionResult::Accepted);
    process_manager_queue_once(&manager).await;

    let await_last_page = || async {
        tokio::time::timeout(Duration::from_secs(5), hook.started.notified())
            .await
            .expect("bucket scan must reach the second page");
    };
    await_last_page().await;
    let mut recreated_bucket = request();
    recreated_bucket.bucket_incarnation_id = Some(Uuid::new_v4());
    assert_eq!(
        manager
            .submit_heal_request_with_receipt(recreated_bucket)
            .await
            .expect("decide admission for a recreated bucket")
            .result,
        HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning)
    );
    for _ in 0..2 {
        let follow_up = manager
            .submit_heal_request_with_receipt(request())
            .await
            .expect("admit an identical new heal after the object was scanned");
        assert_eq!(follow_up.result, HealAdmissionResult::Merged);
        assert_eq!(follow_up.task_id, task_id);
    }
    hook.execute.notify_one();

    await_last_page().await;
    let report = manager.get_task_report(&task_id).await.expect("active token");
    assert_eq!(report.status, HealTaskStatus::Running);
    let progress = report.progress.expect("progress during the rescan");
    assert_eq!(progress.objects_scanned, 2, "the receipt counts work across both passes");
    assert_eq!(progress.progress_state, crate::heal::progress::HealProgressState::Indeterminate);
    assert!(!progress.ledger_complete, "cumulative counters cannot complete an active rescan");
    hook.execute.notify_one();
    tokio::time::timeout(Duration::from_secs(5), hook.before_publish.notified())
        .await
        .expect("the second scan must finish without scheduling a third pass");
    assert_eq!(
        manager
            .submit_heal_request_with_receipt(request())
            .await
            .expect("decide admission while the original token becomes terminal")
            .result,
        HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning)
    );
    hook.publish.notify_one();
    tokio::time::timeout(Duration::from_secs(5), hook.handoff.notified())
        .await
        .expect("both duplicate requests must coalesce into one additional pass");
    let report = manager.get_task_report(&task_id).await.expect("completed bucket receipt");
    assert_eq!(report.status, HealTaskStatus::Completed);
    assert_eq!(report.progress.expect("bucket progress").objects_scanned, 2);
    hook.finish.notify_one();

    let mut hooks = COMPLETED_RETENTION_HOOKS.lock().await;
    hooks.remove(bucket);
    hooks.remove(&task_id);
}

async fn assert_heal_start_retry_control_preserves_real_executor_progress(cancel: bool) {
    for phase in ["listing", "object"] {
        let bucket = format!("heal-start-retry-deadline-{phase}-{cancel}");
        let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
        let mut request = HealRequest::new(
            HealType::Prefix {
                bucket: bucket.clone(),
                prefix: String::new(),
            },
            HealOptions {
                timeout: Some(if cancel {
                    Duration::from_secs(60)
                } else {
                    Duration::from_millis(200)
                }),
                ..Default::default()
            },
            HealPriority::High,
        );
        request.source = HealRequestSource::Admin;
        let task_id = request.id.clone();
        let hook = Arc::new(CompletedRetentionHook::default());
        {
            let mut hooks = COMPLETED_RETENTION_HOOKS.lock().await;
            hooks.insert(bucket.clone(), Arc::clone(&hook));
            hooks.insert(task_id.clone(), Arc::clone(&hook));
        }
        manager.submit_heal_request(request).await.expect("admit deadline task");
        process_manager_queue_once(&manager).await;
        tokio::time::timeout(Duration::from_secs(5), hook.started.notified())
            .await
            .expect("executor reaches blocked storage");
        let active = manager.get_task_report(&task_id).await.expect("active report");
        assert_eq!(active.progress.expect("real completed object progress").objects_healed, 1);
        if cancel {
            manager.active_heals.lock().await[&task_id].cancel_token.cancel();
        }
        tokio::time::timeout(Duration::from_secs(5), hook.handoff.notified())
            .await
            .expect("deadline archives task");
        let report = manager.get_task_report(&task_id).await.expect("terminal report");
        assert_eq!(
            report.status,
            if cancel {
                HealTaskStatus::Cancelled
            } else {
                HealTaskStatus::Timeout
            },
            "blocked {phase}"
        );
        let progress = report.progress.expect("terminal progress retained");
        assert_eq!(progress.objects_healed, 1);
        assert_eq!(progress.objects_failed, 0, "interrupted object has no terminal storage result");
        assert_eq!(report.result_items.len(), 1, "completed result retained");
        let outcome = report.outcome.expect("canonical terminal outcome retained");
        assert_eq!(
            outcome.execution,
            HealExecutionOutcome::Aborted(if cancel {
                HealAbortReason::Cancelled
            } else {
                HealAbortReason::Deadline
            })
        );
        assert_eq!(outcome.coverage, HealTraversalCoverage::Partial);
        assert_eq!(outcome.counters.healed, 0, "legacy success supplies no authoritative repair proof");
        let completed = outcome
            .objects
            .iter()
            .find(|item| item.identity.object == "completed")
            .expect("completed object diagnostic retained");
        assert_eq!(completed.disposition, HealObjectDisposition::Unknown);
        if phase == "object" {
            let interrupted = outcome
                .objects
                .iter()
                .find(|item| item.identity.object == "blocked")
                .expect("interrupted object diagnostic retained");
            assert_eq!(
                interrupted.disposition,
                if cancel {
                    HealObjectDisposition::Cancelled
                } else {
                    HealObjectDisposition::Deferred {
                        reason: HealDeferredReason::Deadline,
                        retry_not_before: None,
                    }
                }
            );
        } else {
            assert_eq!(outcome.objects.len(), 1, "an unread page cannot supply object identities");
        }
        assert!(!manager.active_heals.lock().await.contains_key(&task_id));
        assert!(!manager.retrying_heals.lock().await.contains_key(&task_id));
        assert!(!manager.heal_queue.lock().await.contains_request_id(&task_id));
        hook.finish.notify_one();
        COMPLETED_RETENTION_HOOKS
            .lock()
            .await
            .retain(|key, _| key != &bucket && key != &task_id);
    }
}

#[tokio::test]
async fn heal_start_retry_deadline_preserves_real_executor_progress() {
    assert_heal_start_retry_control_preserves_real_executor_progress(false).await;
}

#[tokio::test]
async fn heal_start_retry_cancellation_preserves_real_executor_progress() {
    assert_heal_start_retry_control_preserves_real_executor_progress(true).await;
}

#[tokio::test]
async fn heal_start_retry_scheduler_carries_explicit_budget_and_identity() {
    let manager = HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            task_timeout: Duration::ZERO,
            ..Default::default()
        }),
    );
    let mut request = HealRequest::object("retry-transition".to_string(), "object".to_string(), None);
    request.source = HealRequestSource::Admin;
    request.options.timeout = Some(Duration::from_secs(60));
    let task_id = request.id.clone();
    let created_at = request.created_at;
    let hook = Arc::new(CompletedRetentionHook::default());
    COMPLETED_RETENTION_HOOKS
        .lock()
        .await
        .insert(task_id.clone(), Arc::clone(&hook));
    manager
        .submit_heal_request(request)
        .await
        .expect("admit explicit-budget task");
    process_manager_queue_once(&manager).await;
    tokio::time::timeout(Duration::from_secs(5), hook.handoff.notified())
        .await
        .expect("real read-quorum failure prepares retry");
    let retry = manager.retrying_heals.lock().await[&task_id].request.clone();
    assert_eq!(retry.id, task_id);
    assert_eq!(retry.created_at, created_at);
    assert_eq!(retry.source, HealRequestSource::Admin);
    assert_eq!(retry.retry_attempts, 1);
    let remaining = retry.options.timeout.expect("retry retains explicit budget");
    assert!(remaining > Duration::ZERO && remaining < Duration::from_secs(60));
    assert!(matches!(
        manager.get_task_status(&task_id).await.expect("retry remains queryable"),
        HealTaskStatus::Retrying { retry_attempt: 1, .. }
    ));
    manager.cancel_task(&task_id).await.expect("cancel held retry");
    hook.finish.notify_one();
    COMPLETED_RETENTION_HOOKS.lock().await.remove(&task_id);
}

#[tokio::test]
async fn heal_start_retry_scheduler_carries_explicit_budget_across_retries() {
    let manager = HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            task_timeout: Duration::ZERO,
            event_driven_scheduler_enable: false,
            ..Default::default()
        }),
    );
    let mut request = HealRequest::object("retry-transition".to_string(), "object".to_string(), None);
    request.source = HealRequestSource::Admin;
    request.options.timeout = Some(Duration::from_secs(60));
    let task_id = request.id.clone();
    let created_at = request.created_at;
    manager
        .submit_heal_request(request)
        .await
        .expect("admit explicit-budget task");

    let mut previous_remaining = Duration::from_secs(60);
    for expected_attempt in 1..=3 {
        process_manager_queue_once(&manager).await;
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if manager.retrying_heals.lock().await.contains_key(&task_id) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("recoverable executor failure should enter retry backoff");

        let retry = manager.retrying_heals.lock().await[&task_id].request.clone();
        assert_eq!(retry.id, task_id);
        assert_eq!(retry.created_at, created_at);
        assert_eq!(retry.source, HealRequestSource::Admin);
        assert_eq!(retry.retry_attempts, expected_attempt);
        let remaining = retry.options.timeout.expect("retry retains explicit budget");
        assert!(
            remaining > Duration::ZERO && remaining < previous_remaining,
            "retry attempt {expected_attempt} should carry only the unused explicit budget"
        );
        previous_remaining = remaining;
        assert_eq!(manager.operations_snapshot().await.queue_length, 0);
        assert_eq!(manager.operations_snapshot().await.retrying_tasks, 1);

        let retry_delay = recoverable_heal_retry_delay(expected_attempt);
        tokio::time::timeout(retry_delay + Duration::from_secs(1), async {
            loop {
                if !manager.retrying_heals.lock().await.contains_key(&task_id) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("retry backoff should requeue the same task id");
        assert_eq!(manager.operations_snapshot().await.queue_length, 1);
    }

    process_manager_queue_once(&manager).await;
    let final_error = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(HealTaskStatus::Failed { error }) = manager.get_task_status(&task_id).await {
                break error;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("retry limit should finish as a terminal failure");
    let final_error_lower = final_error.to_ascii_lowercase();
    assert!(
        final_error_lower.contains("insufficient") && final_error_lower.contains("read"),
        "terminal failure should retain the recoverable storage error: {final_error}"
    );
    assert_eq!(manager.operations_snapshot().await.queue_length, 0);
    assert_eq!(manager.operations_snapshot().await.retrying_tasks, 0);
}

struct ManagerRecoveryTestHook {
    replacement_resume_disk: DiskStore,
    listed: StdMutex<bool>,
    global_format_calls: StdMutex<u32>,
    replacement_format_calls: StdMutex<u32>,
    bucket_heal_calls: StdMutex<u32>,
    heal_object_calls: StdMutex<u32>,
}

static MANAGER_RECOVERY_TEST_HOOK: LazyLock<StdMutex<Option<Arc<ManagerRecoveryTestHook>>>> =
    LazyLock::new(|| StdMutex::new(None));

struct ManagerRecoveryTestHookGuard;

impl ManagerRecoveryTestHook {
    fn install(replacement_resume_disk: DiskStore) -> (Arc<Self>, ManagerRecoveryTestHookGuard) {
        let hook = Arc::new(Self {
            replacement_resume_disk,
            listed: StdMutex::new(false),
            global_format_calls: StdMutex::new(0),
            replacement_format_calls: StdMutex::new(0),
            bucket_heal_calls: StdMutex::new(0),
            heal_object_calls: StdMutex::new(0),
        });
        let previous = MANAGER_RECOVERY_TEST_HOOK
            .lock()
            .expect("manager recovery hook lock should not poison")
            .replace(hook.clone());
        assert!(previous.is_none(), "manager recovery hook already installed");
        (hook, ManagerRecoveryTestHookGuard)
    }
}

impl Drop for ManagerRecoveryTestHookGuard {
    fn drop(&mut self) {
        *MANAGER_RECOVERY_TEST_HOOK
            .lock()
            .expect("manager recovery hook lock should not poison") = None;
    }
}

fn manager_recovery_test_hook() -> Option<Arc<ManagerRecoveryTestHook>> {
    MANAGER_RECOVERY_TEST_HOOK
        .lock()
        .expect("manager recovery hook lock should not poison")
        .clone()
}

async fn make_manager_resume_disk(temp: &TempDir, name: &str) -> DiskStore {
    let disk_path = temp.path().join(name);
    std::fs::create_dir_all(&disk_path).expect("manager recovery disk directory should be created");
    let endpoint = Endpoint::try_from(disk_path.to_string_lossy().as_ref()).expect("manager recovery endpoint should parse");
    let disk = new_disk(
        &endpoint,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .expect("manager recovery disk should initialize");
    let metadata_volume = disk.make_volume(super::super::RUSTFS_META_BUCKET).await;
    assert!(
        matches!(metadata_volume, Ok(()) | Err(DiskError::VolumeExists)),
        "manager recovery metadata volume should exist: {metadata_volume:?}"
    );
    disk
}

fn bucket_request(bucket: &str, priority: HealPriority, source: HealRequestSource) -> HealRequest {
    let mut request = HealRequest::new(
        HealType::Bucket {
            bucket: bucket.to_string(),
        },
        HealOptions::default(),
        priority,
    );
    request.source = source;
    request
}

fn scoped_object_request(bucket: &str, object: &str, pool_index: usize, set_index: usize) -> HealRequest {
    HealRequest::new(
        HealType::Object {
            bucket: bucket.to_string(),
            object: object.to_string(),
            version_id: None,
        },
        HealOptions {
            pool_index: Some(pool_index),
            set_index: Some(set_index),
            ..Default::default()
        },
        HealPriority::Normal,
    )
}

#[tokio::test]
async fn unclean_pool_metadata_payload_follows_retry_and_queue_cancellation() {
    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    manager.config.write().await.mainline_throttle_enable = false;
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: Vec::new(),
            set_disk_id: "pool_0_set_1".to_string(),
        },
        HealOptions {
            pool_index: Some(0),
            set_index: Some(1),
            ..HealOptions::default()
        },
        HealPriority::Low,
    );
    request.source = HealRequestSource::AutoHeal;
    let task_id = request.id.clone();
    let disks = vec![("http://node-a:9000/disk".to_string(), Uuid::new_v4())];
    manager.queued_pool_metadata.lock().insert(task_id.clone(), disks.clone());
    assert_eq!(manager.heal_queue.lock().await.push(request.clone()), QueuePushOutcome::Accepted);
    assert_eq!(
        manager.submit_heal_request(request.clone()).await.expect("duplicate checked"),
        HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning)
    );

    process_manager_queue_once(&manager).await;
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if manager
                .heal_queue
                .lock()
                .await
                .requests()
                .any(|queued| queued.id == task_id && queued.retry_attempts == 1)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("transient metadata error retained the original task through retry admission");
    assert_eq!(manager.queued_pool_metadata.lock().disks.get(&task_id), Some(&disks));

    manager.config.write().await.queue_size = 1;
    let mut priority = HealRequest::object("priority-bucket".to_string(), "object".to_string(), None);
    priority.source = HealRequestSource::Admin;
    priority.priority = HealPriority::High;
    let priority_id = priority.id.clone();
    assert_eq!(
        manager.submit_heal_request(priority).await.expect("higher priority admitted"),
        HealAdmissionResult::Accepted
    );
    assert!(manager.queued_pool_metadata.lock().deferred.contains(&task_id));
    assert_eq!(
        manager
            .retrying_heals
            .lock()
            .await
            .get(&task_id)
            .expect("displaced metadata owner")
            .request
            .retry_attempts,
        1
    );
    manager.cancel_task(&priority_id).await.expect("release queue capacity");
    {
        let config = manager.config.read().await;
        let active = manager.active_heals.lock().await;
        let mut queue = manager.heal_queue.lock().await;
        let mut retrying = manager.retrying_heals.lock().await;
        restore_displaced_pool_metadata(&config, &active, &mut queue, &mut retrying, &manager.queued_pool_metadata);
        assert!(
            queue
                .requests()
                .any(|request| request.id == task_id && request.retry_attempts == 1)
        );
        assert!(!manager.queued_pool_metadata.lock().deferred.contains(&task_id));
    }

    manager.cancel_task(&task_id).await.expect("cancel the queued retry");
    assert!(!manager.queued_pool_metadata.lock().contains_key(&task_id));
    assert_eq!(
        manager
            .submit_heal_request(request)
            .await
            .expect("ordinary reuse of retired ID"),
        HealAdmissionResult::Accepted
    );
    assert!(!manager.queued_pool_metadata.lock().contains_key(&task_id));
}

#[tokio::test]
async fn scheduler_bulkhead_starts_other_sets_and_retains_same_set_tail() {
    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    {
        let mut config = manager.config.write().await;
        config.max_concurrent_heals = 2;
        config.max_concurrent_per_set = 1;
        config.set_bulkhead_enable = true;
        config.event_driven_scheduler_enable = false;
        config.mainline_throttle_enable = false;
    }

    let first_set = scoped_object_request("scheduler-bulkhead-set-a-first", "object-a", 0, 1);
    let first_set_id = first_set.id.clone();
    let same_set_tail = scoped_object_request("scheduler-bulkhead-set-a-tail", "object-b", 0, 1);
    let same_set_tail_id = same_set_tail.id.clone();
    let other_set = scoped_object_request("scheduler-bulkhead-set-b", "object-c", 0, 2);
    let other_set_id = other_set.id.clone();

    let first_hook = Arc::new(CompletedRetentionHook::default());
    let other_hook = Arc::new(CompletedRetentionHook::default());
    {
        let mut hooks = COMPLETED_RETENTION_HOOKS.lock().await;
        hooks.insert("scheduler-bulkhead-set-a-first".to_string(), first_hook.clone());
        hooks.insert("scheduler-bulkhead-set-b".to_string(), other_hook.clone());
    }
    {
        let mut queue = manager.heal_queue.lock().await;
        assert_eq!(queue.push(first_set), QueuePushOutcome::Accepted);
        assert_eq!(queue.push(same_set_tail), QueuePushOutcome::Accepted);
        assert_eq!(queue.push(other_set), QueuePushOutcome::Accepted);
    }

    process_manager_queue_once(&manager).await;
    tokio::time::timeout(Duration::from_secs(5), first_hook.started.notified())
        .await
        .expect("first set task should start");
    tokio::time::timeout(Duration::from_secs(5), other_hook.started.notified())
        .await
        .expect("other set task should start despite same-set tail");

    assert_eq!(manager.get_active_task_count().await, 2);
    assert_eq!(manager.get_queue_length().await, 1);
    assert!(matches!(manager.get_task_status(&same_set_tail_id).await, Ok(HealTaskStatus::Pending)));
    {
        let active = manager.active_heals.lock().await;
        assert!(active.contains_key(&first_set_id));
        assert!(active.contains_key(&other_set_id));
        assert!(!active.contains_key(&same_set_tail_id));
        let counts = running_heal_set_counts(&active);
        assert_eq!(counts.get("pool_0_set_1"), Some(&1));
        assert_eq!(counts.get("pool_0_set_2"), Some(&1));
    }

    manager.cancel_task(&first_set_id).await.expect("cancel first active task");
    manager.cancel_task(&other_set_id).await.expect("cancel other active task");
    COMPLETED_RETENTION_HOOKS
        .lock()
        .await
        .retain(|bucket, _| !bucket.starts_with("scheduler-bulkhead-"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn heal_quorum_cooldown_excludes_responsive_stale_overwrite_members() {
    assert_overwrite_cooldown(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn heal_quorum_cooldown_preserves_inconclusive_overwrite_evidence() {
    assert_overwrite_cooldown(true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn heal_quorum_cooldown_preserves_probe_timeout_during_part_check() {
    assert_overwrite_cooldown(false, true).await;
    assert_overwrite_cooldown(true, true).await;
}

async fn assert_overwrite_cooldown(timeout: bool, check_parts: bool) {
    use crate::heal::storage::ECStoreHealStorage;
    use crate::heal::storage_api::HEAL_READ_TIMEOUT;
    struct ClearFault;
    impl Drop for ClearFault {
        fn drop(&mut self) {
            *HEAL_READ_TIMEOUT.lock().expect("timeout hook") = None;
        }
    }
    let _clear = ClearFault;
    let root = TempDir::new().expect("isolated set");
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .base_dir(root.path())
        .build()
        .await;
    let bucket = "overwrite-observation";
    env.make_bucket(bucket, false).await;
    let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
    let incarnation = storage
        .mrf_bucket_incarnation_id(bucket)
        .await
        .expect("lookup")
        .expect("live bucket");
    let manager = HealManager::new_without_root_recovery_for_test(
        storage.clone(),
        Some(HealConfig {
            max_concurrent_heals: 2,
            set_bulkhead_enable: false,
            mainline_throttle_enable: false,
            ..Default::default()
        }),
    );
    let mut retained = Vec::new();
    let mut ids = Vec::new();
    for key in ["stale-a", "stale-b"] {
        let mut generations = Vec::new();
        for value in [1, 2, 3] {
            use crate::heal::storage::{HealObjectOptions, HealPutObjReader};
            use crate::heal::storage_api::{WriteCompletion, owner::ObjectIO as _};
            env.ecstore
                .put_object(
                    bucket,
                    key,
                    &mut HealPutObjReader::from_vec(vec![value; if check_parts { 1024 * 1024 } else { 128 }]),
                    &HealObjectOptions {
                        mod_time: Some((SystemTime::UNIX_EPOCH + Duration::from_secs(1700000000 + u64::from(value))).into()),
                        write_completion: WriteCompletion::TailDrained,
                        metadata_cache_safe: false,
                        ..Default::default()
                    },
                )
                .await
                .expect("stage generation");
            let mut files = Vec::new();
            for disk in &env.disk_paths {
                files.push(
                    tokio::fs::read(disk.join(bucket).join(key).join("xl.meta"))
                        .await
                        .expect("committed generation"),
                );
            }
            generations.push(files);
        }
        for (slot, disk) in env.disk_paths.iter().enumerate() {
            let dir = disk.join(bucket).join(key);
            if check_parts && slot == 3 {
                tokio::fs::remove_file(dir.join("xl.meta"))
                    .await
                    .expect("one explicit absence");
                continue;
            }
            let generation = [2, 2, 1, 0][slot];
            let path = dir.join("xl.meta");
            tokio::fs::write(&path, &generations[generation][slot])
                .await
                .expect("install split");
            retained.push((path, generations[generation][slot].clone()));
            if check_parts && slot == 0 {
                let meta = rustfs_filemeta::FileMeta::load(&generations[2][slot]).expect("live file");
                let data = meta
                    .find_unshared_data_dir_for_version(Some(Uuid::nil()))
                    .expect("external data");
                tokio::fs::remove_file(dir.join(data.to_string()).join("part.1"))
                    .await
                    .expect("one current shard missing");
            }
            if slot == 0 && !check_parts {
                let backup = dir.join(Uuid::new_v4().to_string());
                tokio::fs::create_dir(&backup).await.expect("backup dir");
                let proof =
                    crate::heal::storage_api::OverwriteRollbackProof::from_metadata(&generations[2][slot], &generations[1][slot]);
                tokio::fs::write(backup.join("xl.meta.overwrite-aborted"), proof.receipt())
                    .await
                    .expect("receipt");
                retained.push((backup.join("xl.meta.overwrite-aborted"), proof.receipt().to_vec()));
                let path = backup.join("xl.meta.bkp");
                tokio::fs::write(&path, &generations[1][slot])
                    .await
                    .expect("unwitnessed backup");
                retained.push((path, generations[1][slot].clone()));
            }
        }
        *HEAL_READ_TIMEOUT.lock().expect("timeout hook") = timeout.then(|| (bucket.to_owned(), 1));
        let (item, error) = storage
            .heal_object(
                bucket,
                key,
                None,
                &HealOpts {
                    pool: Some(0),
                    set: Some(0),
                    dry_run: !check_parts,
                    remove: false,
                    ..Default::default()
                },
            )
            .await
            .expect("normal scan");
        assert!(matches!(error, Some(Error::Storage(EcstoreError::ErasureReadQuorum))), "{error:?}");
        assert_eq!(
            item.read_quorum_failure_scope,
            if timeout {
                rustfs_madmin::heal_commands::ReadQuorumFailureScope::Unknown
            } else {
                rustfs_madmin::heal_commands::ReadQuorumFailureScope::Object
            }
        );
        // Scanner can defer at its unlocked existence probe. Durable replay
        // always reaches the locked storage operation for this split.
        let mut scan = scoped_object_request(bucket, key, 0, 0);
        scan.source = HealRequestSource::Mrf;
        scan.expected_mrf_bucket_incarnation_id = Some(incarnation);
        scan.options.remove_corrupted = false;
        ids.push(scan.id.clone());
        assert_eq!(manager.heal_queue.lock().await.push(scan), QueuePushOutcome::Accepted);
    }
    process_manager_queue_once(&manager).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while !manager.active_heals.lock().await.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both durable attempts finished");
    for id in ids {
        let status = manager.get_task_status(&id).await.expect("failed scan");
        assert!(
            matches!(&status,HealTaskStatus::Retrying{error,..} if error.contains("erasure read quorum")),
            "{status:?}"
        );
        manager.cancel_task(&id).await.expect("stop retry");
    }
    let cooled = manager.read_quorum_cooling_sets(manager.runtime().now_instant());
    assert_eq!(cooled, if timeout { HashSet::from([(0, 0)]) } else { HashSet::new() });
    for (path, bytes) in retained {
        assert_eq!(tokio::fs::read(path).await.expect("preserved"), bytes);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn heal_quorum_cooldown_excludes_online_subquorum_objects() {
    assert_same_set_mrf_recovery(4, 1, 3).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn heal_quorum_cooldown_recovers_ec_12_4_alongside_four_shard_residue() {
    assert_same_set_mrf_recovery(16, 4, 12).await;
}

async fn assert_same_set_mrf_recovery(width: usize, residue: usize, repairable: usize) {
    use crate::heal::storage::ECStoreHealStorage;

    let dir = TempDir::new().expect("isolated heal disks");
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .base_dir(dir.path())
        .disk_count(width)
        .build()
        .await;
    let data_blocks = width - env.ecstore.pools[0].default_parity_count;
    assert!(residue < data_blocks && data_blocks <= repairable);
    if width == 16 {
        assert_eq!(data_blocks, 12);
    }
    let bucket = "heal-quorum-residue";
    env.make_bucket(bucket, false).await;
    let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
    let incarnation = storage
        .mrf_bucket_incarnation_id(bucket)
        .await
        .expect("bucket lookup")
        .expect("live bucket");
    let manager = HealManager::new_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            max_concurrent_heals: 2,
            set_bulkhead_enable: false,
            mainline_throttle_enable: false,
            ..Default::default()
        }),
    );
    let mut ids = Vec::new();
    for (object, source) in [
        ("first", HealRequestSource::Scanner),
        ("second", HealRequestSource::ReadRepair),
        ("repair", HealRequestSource::Mrf),
    ] {
        env.put_object_bytes(bucket, object, vec![42; 256]).await;
        let metadata = |disk: &std::path::Path| disk.join(bucket).join(object).join("xl.meta");
        tokio::time::timeout(Duration::from_secs(5), async {
            while !env.disk_paths.iter().all(|disk| metadata(disk).exists()) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all inline copies committed");
        let remaining = if source == HealRequestSource::Mrf {
            repairable
        } else {
            residue
        };
        for disk in &env.disk_paths[remaining..] {
            tokio::fs::remove_file(metadata(disk))
                .await
                .expect("remove a committed fixture copy");
        }
        if source == HealRequestSource::Mrf {
            continue;
        }
        let mut request = scoped_object_request(bucket, object, 0, 0);
        request.source = source;
        request.priority = HealPriority::Low;
        request.options.remove_corrupted = false;
        ids.push(request.id.clone());
        assert_eq!(manager.heal_queue.lock().await.push(request), QueuePushOutcome::Accepted);
    }
    process_manager_queue_once(&manager).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while !manager.active_heals.lock().await.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both object failures fit the same quorum window");
    for id in &ids {
        let status = manager.get_task_status(id).await.expect("failed object retained");
        assert!(
            matches!(&status, HealTaskStatus::Retrying { error, .. } if error.contains("erasure read quorum")),
            "{status:?}"
        );
    }
    assert!(
        manager.read_quorum_cooling_sets(manager.runtime().now_instant()).is_empty(),
        "two object-local failures must not block same-set MRF"
    );
    for id in ids {
        manager.cancel_task(&id).await.expect("cancel pending retry");
    }
    let mut repair = scoped_object_request(bucket, "repair", 0, 0);
    repair.source = HealRequestSource::Mrf;
    repair.expected_mrf_bucket_incarnation_id = Some(incarnation);
    assert_eq!(
        manager.submit_heal_request(repair).await.expect("admit repair"),
        HealAdmissionResult::Accepted
    );
    process_manager_queue_once(&manager).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !manager.active_heals.lock().await.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("same-set MRF completes");
    for (index, disk) in env.disk_paths.iter().enumerate() {
        assert!(disk.join(bucket).join("repair/xl.meta").is_file(), "missing repaired shard {index}");
        for object in ["first", "second"] {
            assert_eq!(disk.join(bucket).join(object).join("xl.meta").is_file(), index < residue);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn heal_quorum_cooldown_reserves_last_normal_slot_for_healthy_set() {
    for queue_size in [1, 4] {
        let manager = HealManager::new_without_root_recovery_for_test(
            Arc::new(MockStorage),
            Some(HealConfig {
                queue_size,
                ..Default::default()
            }),
        );
        manager.cool_set_for_test((0, 0));
        for (set, expected) in [(0, HealAdmissionResult::Full), (1, HealAdmissionResult::Accepted)] {
            let mut repair = scoped_object_request("heal-quorum-cooldown-healthy", "repair", 0, set);
            repair.source = HealRequestSource::Mrf;
            repair.expected_mrf_bucket_incarnation_id = Some(Uuid::from_u128(42));
            assert_eq!(manager.submit_heal_request(repair).await.expect("admission"), expected);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn heal_quorum_cooldown_limits_delayed_mrf_retries() {
    let manager = HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            max_concurrent_heals: 2,
            set_bulkhead_enable: false,
            mainline_throttle_enable: false,
            ..Default::default()
        }),
    );
    for key in ["first", "second"] {
        let mut mrf = scoped_object_request("heal-quorum-cooldown-object", key, 0, 0);
        mrf.source = HealRequestSource::Mrf;
        mrf.expected_mrf_bucket_incarnation_id = Some(Uuid::from_u128(42));
        assert_eq!(manager.heal_queue.lock().await.push(mrf), QueuePushOutcome::Accepted);
    }
    process_manager_queue_once(&manager).await;
    tokio::time::timeout(Duration::from_secs(1), async {
        while manager.retrying_heals.lock().await.len() != 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("both attempts scheduled for retry");
    assert!(manager.read_quorum_cooling_sets(manager.runtime().now_instant()).is_empty());
    tokio::time::advance(Duration::from_secs(1)).await;
    manager.cool_set_for_test((0, 0));
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(manager.get_queue_length().await, 1);
    assert_eq!(manager.retrying_heals.lock().await.len(), 1);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(manager.get_queue_length().await, 2, "the deferred retry keeps ownership");
}

#[tokio::test(start_paused = true)]
async fn heal_quorum_cooldown_hands_first_slot_to_waiting_mrf() {
    let manager = HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            max_concurrent_heals: 1,
            mainline_throttle_enable: false,
            ..Default::default()
        }),
    );
    let mut mrf = scoped_object_request("heal-quorum-cooldown-healthy", "repair", 0, 0);
    mrf.source = HealRequestSource::Mrf;
    mrf.expected_mrf_bucket_incarnation_id = Some(Uuid::from_u128(42));
    let mut scan = scoped_object_request("heal-quorum-cooldown-regression", "residue", 0, 0);
    scan.source = HealRequestSource::Scanner;
    scan.priority = HealPriority::Low;
    manager.cool_set_for_test((0, 0));
    {
        let mut queue = manager.heal_queue.lock().await;
        queue.mrf_normal_dispatches_since_best_effort = 4;
        assert_eq!(queue.push(scan.clone()), QueuePushOutcome::Accepted);
        assert_eq!(queue.push(mrf), QueuePushOutcome::Accepted);
    }
    process_manager_queue_once(&manager).await;
    assert_eq!(manager.get_queue_length().await, 2);
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(manager.read_quorum_cooling_sets(manager.runtime().now_instant()).is_empty());
    scheduler::record_read_quorum_failure(&manager.quorum_cooldowns, (0, 0), ("bucket", "late"), manager.runtime().now_instant());
    process_manager_queue_once(&manager).await;
    let queue = manager.heal_queue.lock().await;
    assert_eq!(queue.len(), 1);
    assert!(
        queue.requests().any(|request| request.id == scan.id),
        "a fairness turn cannot re-arm cooldown ahead of durable work"
    );
    scheduler::record_read_quorum_failure(&manager.quorum_cooldowns, (0, 0), ("bucket", "next"), manager.runtime().now_instant());
    assert!(
        manager
            .read_quorum_cooling_sets(manager.runtime().now_instant())
            .contains(&(0, 0)),
        "retain the late failure as the next witness"
    );
}

#[tokio::test(start_paused = true)]
async fn heal_quorum_cooldown_dispatches_healthy_work_and_resumes_failed_set() {
    let manager = HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            max_concurrent_heals: 8,
            set_bulkhead_enable: false,
            mainline_throttle_enable: false,
            ..Default::default()
        }),
    );
    let background_request = |bucket, object, set| {
        let mut request = scoped_object_request(bucket, object, 0, set);
        request.source = HealRequestSource::Mrf;
        request.expected_mrf_bucket_incarnation_id = root_recovery::test_bucket_incarnation(bucket);
        request
    };
    {
        let mut queue = manager.heal_queue.lock().await;
        for object in ["first", "second"] {
            assert_eq!(
                queue.push(background_request("heal-quorum-cooldown-regression", object, 0)),
                QueuePushOutcome::Accepted
            );
        }
    }
    process_manager_queue_once(&manager).await;
    tokio::time::timeout(Duration::from_secs(1), async {
        while !manager
            .read_quorum_cooling_sets(manager.runtime().now_instant())
            .contains(&(0, 0))
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("two failed objects cool their set");

    let cooled = background_request("heal-quorum-cooldown-regression", "third", 0);
    let cooled_id = cooled.id.clone();
    let healthy = background_request("heal-quorum-cooldown-healthy", "other", 1);
    let healthy_id = healthy.id.clone();
    {
        let mut queue = manager.heal_queue.lock().await;
        assert_eq!(queue.push(cooled), QueuePushOutcome::Accepted);
        assert_eq!(queue.push(healthy), QueuePushOutcome::Accepted);
    }
    process_manager_queue_once(&manager).await;
    {
        let queue = manager.heal_queue.lock().await;
        assert!(queue.requests().any(|request| request.id == cooled_id));
        assert!(!queue.requests().any(|request| request.id == healthy_id));
    }
    tokio::time::advance(Duration::from_secs(2)).await;
    process_manager_queue_once(&manager).await;
    assert!(
        !manager
            .heal_queue
            .lock()
            .await
            .requests()
            .any(|request| request.id == cooled_id)
    );
}

#[test]
fn test_push_displacing_lower_priority_actually_enqueues_new_request() {
    // Regression for the release-build defect where the enqueue side effect lived inside
    // `debug_assert_eq!(self.push(request), ...)` and was compiled out under
    // `cargo test --release` (debug_assertions off), silently dropping the displacing
    // high-priority request while still having evicted a queued item.
    //
    // Must run with --release to expose the original bug.
    let mut queue = PriorityHealQueue::new();

    let low = bucket_request("victim-bucket", HealPriority::Low, HealRequestSource::Scanner);
    let low_id = low.id.clone();
    assert_eq!(queue.push(low), QueuePushOutcome::Accepted);
    assert_eq!(queue.task_source(&low_id), Some(HealRequestSource::Scanner));
    assert_eq!(queue.len(), 1);

    let high = bucket_request("admin-bucket", HealPriority::High, HealRequestSource::Admin);
    let high_id = high.id.clone();
    assert!(queue.can_displace_lower_priority(high.priority));

    let displaced = queue
        .push_displacing_lower_priority(high)
        .expect("a lower-priority item should have been displaced");
    assert_eq!(displaced.priority, HealPriority::Low);

    // The displacing high-priority request must actually be enqueued (pre-fix under
    // --release, len() is 0 because self.push(request) was elided with debug_assert_eq!).
    assert_eq!(queue.len(), 1, "displacing request must remain enqueued");
    assert_eq!(queue.task_source(&low_id), None);
    assert_eq!(queue.task_source(&high_id), Some(HealRequestSource::Admin));
    let admitted = queue.pop_next().expect("displacing high-priority request must be enqueued");
    assert_eq!(admitted.priority, HealPriority::High);
    assert_eq!(admitted.id, high_id);
    assert_eq!(queue.task_source(&high_id), None);
    assert_eq!(queue.len(), 0);
}

#[test]
fn queued_request_id_for_dedup_key_tracks_the_representative() {
    let mut queue = PriorityHealQueue::new();

    let first = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    let first_id = first.id.clone();
    let first_key = PriorityHealQueue::make_dedup_key(&first);
    assert_eq!(queue.push(first), QueuePushOutcome::Accepted);

    // A forced duplicate of the same target opens a second entry under
    // the same key; the representative stays the request that opened it.
    let mut second = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    second.force_start = true;
    let second_id = second.id.clone();
    assert_eq!(queue.push(second), QueuePushOutcome::Accepted);

    let representative = queue
        .queued_request_id_for_dedup_key(&first_key)
        .expect("key must be reserved while either request is queued");
    assert_eq!(representative, first_id);

    // A holder leaving WITHOUT becoming active (canceled by id) must
    // re-elect the representative to the surviving queued request, or a
    // later merge receipt would name an id that resolves nowhere. The
    // scheduler pop path needs no re-election: the popped request
    // surfaces in active_heals under the same id and the duplicate
    // pre-check consults active heals before the queue.
    queue.remove_request_id(&first_id);
    assert_eq!(
        queue.queued_request_id_for_dedup_key(&first_key),
        Some(second_id.as_str()),
        "canceling the opener must re-elect the surviving queued holder"
    );

    // Pop the last holder: the key is released entirely.
    let last = queue.pop_next().expect("second request must be queued");
    assert_eq!(last.id, second_id);
    assert!(queue.queued_request_id_for_dedup_key(&first_key).is_none());
}

#[tokio::test]
async fn durable_mrf_anchor_snapshot_follows_live_owners_and_ignores_stale_notices() {
    use rustfs_common::mrf_channel::{MrfIngressResult, MrfIntent, MrfKind, MrfScope, try_rearm_mrf_replay_intent};
    let mut intent = MrfIntent {
        bucket: Arc::from("mrf-notice-snapshot"),
        object: Arc::from("object"),
        version_id: None,
        kind: MrfKind::PartialWrite,
        delete_marker_purge: None,
        scope: Some(MrfScope {
            pool_index: 0,
            set_index: 0,
        }),
        lease: None,
        enqueued_at_ms: 1,
        attempts: 0,
    };
    assert_eq!(try_rearm_mrf_replay_intent(&mut intent), MrfIngressResult::Enqueued);
    let anchor = rustfs_common::mrf_channel::MrfDurableRepairAnchor::from_intent(&intent, Uuid::new_v4())
        .expect("complete durable identity");
    let target = MrfRepairNoticeTarget {
        bucket: intent.bucket.clone(),
        object: intent.object.clone(),
        version_id: intent.version_id,
        kind: intent.kind,
        scope: intent.scope,
        delete_marker_purge: None,
        lease: intent.lease,
        durable_anchor: Some(anchor.clone()),
    };
    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    let mut request = HealRequest::new(
        HealType::Object {
            bucket: intent.bucket.to_string(),
            object: intent.object.to_string(),
            version_id: None,
        },
        HealOptions::default(),
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Mrf;
    request.expected_mrf_bucket_incarnation_id = Some(anchor.bucket_incarnation_id);
    let queued = manager
        .submit_mrf_heal_request_with_receipt_and_identity(request, target)
        .await
        .expect("queued owner");
    assert_eq!(queued.result, HealAdmissionResult::Accepted);
    assert_eq!(
        manager.try_in_flight_durable_mrf_anchors().expect("stable view"),
        HashSet::from([anchor.clone()])
    );
    let mut moved_request = manager
        .heal_queue
        .lock()
        .await
        .remove_request_id(&queued.task_id)
        .expect("queued request");
    moved_request.id = "retry-merged-active".into();
    let retry_request = moved_request.clone();
    manager.active_heals.lock().await.insert(
        moved_request.id.clone(),
        Arc::new(HealTask::from_request(moved_request, Arc::new(MockStorage))),
    );
    {
        let mut registry = lock_mrf_repair_notice_targets(&manager.mrf_repair_notice_targets);
        let notices = registry.remove(&queued.task_id).expect("queued notices");
        registry.insert("retry-merged-active".into(), notices);
    }
    let held = manager.try_in_flight_durable_mrf_anchors().expect("active ownership view");
    assert!(held.contains(&anchor));
    let mut wrong_incarnation = anchor.clone();
    wrong_incarnation.bucket_incarnation_id = Uuid::new_v4();
    assert!(!held.contains(&wrong_incarnation));
    let mut wrong_scope = anchor.clone();
    wrong_scope.scope = Some(MrfScope {
        pool_index: 1,
        set_index: 0,
    });
    assert!(!held.contains(&wrong_scope));
    let mut another = MrfIntent {
        object: Arc::from("other-object"),
        lease: None,
        ..intent.clone()
    };
    assert_eq!(try_rearm_mrf_replay_intent(&mut another), MrfIngressResult::Enqueued);
    let mut wrong_lease = anchor.clone();
    wrong_lease.lease = another.lease.expect("another ingress generation");
    assert!(!held.contains(&wrong_lease));
    let gate = manager.active_heals.lock().await;
    assert!(manager.try_in_flight_durable_mrf_anchors().is_none(), "contention cannot mean completed");
    drop(gate);
    manager.active_heals.lock().await.remove("retry-merged-active");
    manager.retrying_heals.lock().await.insert(
        "retry-merged-active".into(),
        RetryingHeal {
            request: retry_request,
            error: "retry pending".into(),
            cancel_token: CancellationToken::new(),
        },
    );
    assert!(
        manager
            .try_in_flight_durable_mrf_anchors()
            .expect("retrying view")
            .contains(&anchor)
    );
    manager.retrying_heals.lock().await.remove("retry-merged-active");
    assert!(lock_mrf_repair_notice_targets(&manager.mrf_repair_notice_targets).contains_key("retry-merged-active"));
    assert!(
        manager
            .try_in_flight_durable_mrf_anchors()
            .expect("stable ownerless view")
            .is_empty(),
        "a late notice transfer into a finished task must not suppress durable retry"
    );
}

#[test]
fn mrf_verified_repair_event_requires_positive_exact_identity() {
    use crate::heal::outcome::{HealObjectIdentity, HealObjectKind, HealObjectOutcome};
    use rustfs_common::mrf_channel::{MrfKind, MrfScope, MrfVerifiedRepairDisposition};

    let version = uuid::Uuid::new_v4();
    let incarnation = uuid::Uuid::new_v4();
    let target = MrfRepairNoticeTarget {
        bucket: Arc::from("bucket"),
        object: Arc::from("object"),
        version_id: Some(*version.as_bytes()),
        kind: MrfKind::PartialWrite,
        scope: Some(MrfScope {
            pool_index: 1,
            set_index: 2,
        }),
        delete_marker_purge: None,
        lease: None,
        durable_anchor: None,
    };
    let matching = HealObjectOutcome {
        deep_check_observed: false,
        quorum_selected_data_dir: None,
        identity: HealObjectIdentity {
            kind: HealObjectKind::Object,
            bucket: "bucket".to_string(),
            object: "object".to_string(),
            version_id: Some(version.to_string()),
            bucket_incarnation_id: Some(incarnation),
            pool_index: Some(1),
            set_index: Some(2),
        },
        disposition: HealObjectDisposition::Repaired,
        detail: None,
    };

    let event = mrf_verified_repair_event_for_target(&target, &matching).expect("matching positive receipt should publish");
    assert_eq!(event.kind, MrfKind::PartialWrite);
    assert_eq!(event.bucket.as_ref(), "bucket");
    assert_eq!(event.object.as_ref(), "object");
    assert_eq!(event.version_id, Some(*version.as_bytes()));
    assert_eq!(
        event.scope,
        Some(MrfScope {
            pool_index: 1,
            set_index: 2
        })
    );
    assert_eq!(event.lease, None);
    assert_eq!(event.bucket_incarnation_id, incarnation);
    assert_eq!(event.disposition, MrfVerifiedRepairDisposition::Repaired);

    let decode_target = MrfRepairNoticeTarget {
        kind: MrfKind::DecodeFailure,
        ..target.clone()
    };
    let decode_outcome = HealObjectOutcome {
        identity: HealObjectIdentity {
            kind: HealObjectKind::Decode,
            ..matching.identity.clone()
        },
        ..matching.clone()
    };
    let decode_event =
        mrf_verified_repair_event_for_target(&decode_target, &decode_outcome).expect("decode repairs publish exact proofs");
    assert_eq!(decode_event.kind, MrfKind::DecodeFailure);
    assert_eq!(
        decode_event.scope,
        Some(MrfScope {
            pool_index: 1,
            set_index: 2
        })
    );

    let metadata_target = MrfRepairNoticeTarget {
        kind: MrfKind::MetadataCorruption,
        ..target.clone()
    };
    let metadata_outcome = HealObjectOutcome {
        identity: HealObjectIdentity {
            kind: HealObjectKind::Metadata,
            version_id: None,
            pool_index: None,
            set_index: None,
            ..matching.identity.clone()
        },
        ..matching.clone()
    };
    let metadata_event =
        mrf_verified_repair_event_for_target(&metadata_target, &metadata_outcome).expect("metadata repairs publish exact proofs");
    assert_eq!(metadata_event.kind, MrfKind::MetadataCorruption);
    assert_eq!(metadata_event.version_id, None);
    assert_eq!(metadata_event.scope, None);

    for rejected in [
        HealObjectOutcome {
            disposition: HealObjectDisposition::Unknown,
            ..matching.clone()
        },
        HealObjectOutcome {
            identity: HealObjectIdentity {
                bucket_incarnation_id: None,
                ..matching.identity.clone()
            },
            ..matching.clone()
        },
        HealObjectOutcome {
            identity: HealObjectIdentity {
                object: "other".to_string(),
                ..matching.identity.clone()
            },
            ..matching.clone()
        },
        HealObjectOutcome {
            identity: HealObjectIdentity {
                pool_index: Some(3),
                ..matching.identity.clone()
            },
            ..matching
        },
    ] {
        assert!(
            mrf_verified_repair_event_for_target(&target, &rejected).is_none(),
            "legacy, incomplete or mismatched outcomes must not discharge MRF responsibility"
        );
    }
}

fn unverified_legacy_fixture(bucket: &str) -> (MrfRepairNoticeTarget, crate::heal::outcome::HealObjectOutcome) {
    use crate::heal::outcome::{HealObjectIdentity, HealObjectKind, HealObjectOutcome};
    use rustfs_common::mrf_channel::{
        MrfDurableRepairAnchor, MrfIngressResult, MrfIntent, MrfKind, MrfScope, try_rearm_mrf_replay_intent,
    };

    let bucket = Arc::<str>::from(bucket);
    let object = Arc::<str>::from("legacy-held-object");
    let scope = MrfScope {
        pool_index: 1,
        set_index: 2,
    };
    let mut intent = MrfIntent {
        bucket: bucket.clone(),
        object: object.clone(),
        version_id: None,
        kind: MrfKind::PartialWrite,
        delete_marker_purge: None,
        scope: Some(scope),
        lease: None,
        enqueued_at_ms: 1,
        attempts: 0,
    };
    assert_eq!(try_rearm_mrf_replay_intent(&mut intent), MrfIngressResult::Enqueued);
    let lease = intent.lease.expect("replayed intent should own a generation");
    let anchor = MrfDurableRepairAnchor {
        kind: MrfKind::PartialWrite,
        bucket: bucket.clone(),
        object: object.clone(),
        version_id: None,
        scope: Some(scope),
        delete_marker_purge: None,
        lease,
        bucket_incarnation_id: root_recovery::test_bucket_incarnation(&bucket).expect("legacy fixture incarnation"),
    };
    let target = MrfRepairNoticeTarget {
        bucket: bucket.clone(),
        object: object.clone(),
        version_id: None,
        kind: MrfKind::PartialWrite,
        scope: Some(scope),
        delete_marker_purge: None,
        lease: Some(lease),
        durable_anchor: Some(anchor.clone()),
    };
    let outcome = HealObjectOutcome {
        deep_check_observed: false,
        quorum_selected_data_dir: None,
        identity: HealObjectIdentity {
            kind: HealObjectKind::Object,
            bucket: bucket.to_string(),
            object: object.to_string(),
            version_id: None,
            bucket_incarnation_id: Some(anchor.bucket_incarnation_id),
            pool_index: Some(1),
            set_index: Some(2),
        },
        disposition: HealObjectDisposition::Unknown,
        detail: Some(rustfs_heal_contracts::heal_channel::LEGACY_OBJECT_IDENTITY_UNVERIFIED_DETAIL.to_string()),
    };

    (target, outcome)
}

#[test]
fn unverified_legacy_notice_requires_the_exact_partial_write_target() {
    use crate::heal::outcome::{HealObjectIdentity, HealObjectOutcome};
    let (target, outcome) = unverified_legacy_fixture("legacy-held-identity");
    let anchor = target.durable_anchor.as_ref().expect("durable fixture anchor");
    let event = super::scheduler::unverified_legacy_mrf_event_for_target(&target, &outcome)
        .expect("exact legacy partial-write outcome should park only its runtime retry");
    assert_eq!(&event.anchor, anchor);

    let wrong_identity = HealObjectOutcome {
        identity: HealObjectIdentity {
            object: "other-object".to_string(),
            ..outcome.identity.clone()
        },
        ..outcome.clone()
    };
    assert!(super::scheduler::unverified_legacy_mrf_event_for_target(&target, &wrong_identity).is_none());
    let missing_incarnation = HealObjectOutcome {
        identity: HealObjectIdentity {
            bucket_incarnation_id: None,
            ..outcome.identity.clone()
        },
        ..outcome.clone()
    };
    assert!(super::scheduler::unverified_legacy_mrf_event_for_target(&target, &missing_incarnation).is_none());
    let wrong_incarnation = HealObjectOutcome {
        identity: HealObjectIdentity {
            bucket_incarnation_id: Some(uuid::Uuid::new_v4()),
            ..outcome.identity.clone()
        },
        ..outcome.clone()
    };
    assert!(super::scheduler::unverified_legacy_mrf_event_for_target(&target, &wrong_incarnation).is_none());
    let wrong_reason = HealObjectOutcome {
        detail: Some("object was readable".to_string()),
        ..outcome
    };
    assert!(
        super::scheduler::unverified_legacy_mrf_event_for_target(&target, &wrong_reason).is_some(),
        "display wording does not qualify or disqualify an already typed result"
    );
}

#[tokio::test]
async fn queued_non_mrf_diagnostic_cannot_pause_durable_legacy_repair() {
    let (target, outcome) = unverified_legacy_fixture("legacy-held-merged");
    let bucket = target.bucket.clone();
    let object = target.object.clone();
    let incarnation = target
        .durable_anchor
        .as_ref()
        .expect("durable fixture anchor")
        .bucket_incarnation_id;
    for source in [
        HealRequestSource::Admin,
        HealRequestSource::Scanner,
        HealRequestSource::Internal,
        HealRequestSource::ReadRepair,
        HealRequestSource::AutoHeal,
    ] {
        let _ = rustfs_common::mrf_channel::take_mrf_unverified_legacy_events_for(&bucket);
        let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
        let mut owner = HealRequest::object(bucket.to_string(), object.to_string(), None);
        owner.source = source;
        owner.options.pool_index = Some(1);
        owner.options.set_index = Some(2);
        owner.options.scan_mode = rustfs_heal_contracts::heal_channel::HealScanMode::Normal;
        let mut mrf = owner.clone();
        mrf.id = Uuid::new_v4().to_string();
        mrf.source = HealRequestSource::Mrf;
        mrf.bucket_incarnation_id = Some(incarnation);
        let owner_id = owner.id.clone();
        manager.submit_heal_request(owner).await.expect("queue normal owner");
        let receipt = manager
            .submit_mrf_heal_request_with_receipt_and_identity(mrf, target.clone())
            .await
            .expect("admit durable MRF duplicate");
        assert_eq!(receipt.result, HealAdmissionResult::Merged);
        assert_eq!(receipt.task_id, owner_id);
        process_manager_queue_once(&manager).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let stats = manager.get_statistics().await;
                if stats.successful_tasks + stats.failed_tasks > 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("normal owner completes");
        let report = manager.get_task_report(&owner_id).await.expect("completed normal report");
        let completed = report.outcome.expect("canonical diagnostic");
        assert_eq!(completed.counters.unknown, 1);
        assert_eq!(completed.objects[0].detail, outcome.detail);
        assert!(
            super::scheduler::unverified_legacy_mrf_event_for_target(&target, &completed.objects[0]).is_some(),
            "the fixture must match every existing identity and diagnostic condition"
        );
        assert!(
            rustfs_common::mrf_channel::take_mrf_unverified_legacy_events_for(&bucket).is_empty(),
            "{source:?} diagnostics must not pause the merged durable MRF responsibility"
        );
        assert!(rustfs_common::mrf_channel::take_mrf_verified_repair_events_for(&bucket).is_empty());
        assert!(!lock_mrf_repair_notice_targets(&manager.mrf_repair_notice_targets).contains_key(&owner_id));
    }
}

#[test]
fn only_typed_mrf_result_can_pause_unverified_legacy() {
    let (target, outcome) = unverified_legacy_fixture("legacy-held-source");
    let bucket = target.bucket.clone();
    let anchor = target.durable_anchor.as_ref().expect("durable fixture anchor");
    let mut canonical = crate::heal::outcome::HealTaskOutcome::default();
    canonical.record(outcome);
    canonical.finish(None);
    for status in [
        HealTaskStatus::Completed,
        HealTaskStatus::Failed {
            error: "missing exact proof".to_owned(),
        },
    ] {
        let completed = CompletedHealStatus {
            status,
            outcome: Some(Arc::new(canonical.clone())),
            ..completed_retention_fixture(SystemTime::now())
        };
        for result in [
            Ok(()),
            Err(Error::LegacyMrfUnverified {
                target: "display only".to_owned(),
            }),
            Err(Error::TaskExecutionFailed {
                message: "Missing exact storage proof for durable MRF repair display only".to_owned(),
            }),
            Err(Error::MrfStorageProofUnavailable {
                target: "file not found".to_owned(),
                reason: "storage receipt did not verify the requested identity and disposition",
            }),
            Err(Error::TaskCancelled),
            Err(Error::TaskTimeout),
        ] {
            super::scheduler::publish_unverified_legacy_mrf_events(std::slice::from_ref(&target), &completed, &result);
            let events = rustfs_common::mrf_channel::take_mrf_unverified_legacy_events_for(&bucket);
            assert_eq!(events.len(), usize::from(matches!(result, Err(Error::LegacyMrfUnverified { .. }))));
            if let Some(event) = events.first() {
                assert_eq!(&event.anchor, anchor);
            }
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn mrf_legacy_completed_attempt_retains_responsibility_without_failed_statistics() {
    mrf_legacy_completed_attempt_scenario(false, false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn mrf_legacy_repaired_attempt_retains_responsibility_and_physical_statistics() {
    mrf_legacy_completed_attempt_scenario(true, false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn mrf_legacy_repair_statistics_survive_completed_result_truncation() {
    mrf_legacy_completed_attempt_scenario(true, true).await;
}

async fn mrf_legacy_completed_attempt_scenario(repaired: bool, oversized_result: bool) {
    use crate::heal::failure_logging::test_support::FailureLogCapture;

    let capture = FailureLogCapture::default();
    let _subscriber = tracing::subscriber::set_default(capture.clone());
    let bucket = if oversized_result {
        "legacy-held-repaired-oversized-scheduler"
    } else if repaired {
        "legacy-held-repaired-scheduler"
    } else {
        "legacy-held-pending-scheduler"
    };
    let (target, _) = unverified_legacy_fixture(bucket);
    let bucket = target.bucket.clone();
    let anchor = target.durable_anchor.clone().expect("durable MRF anchor");
    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    let mut request = HealRequest::object(bucket.to_string(), target.object.to_string(), None);
    request.source = HealRequestSource::Mrf;
    request.expected_mrf_bucket_incarnation_id = Some(anchor.bucket_incarnation_id);
    request.options.pool_index = Some(1);
    request.options.set_index = Some(2);
    let receipt = manager
        .submit_mrf_heal_request_with_receipt_and_identity(request, target)
        .await
        .expect("admit durable MRF check");
    assert_eq!(receipt.result, HealAdmissionResult::Accepted);
    process_manager_queue_once(&manager).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while manager.get_statistics().await.unverified_tasks == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("publish completed unverified attempt");
    let stats = manager.get_statistics().await;
    assert_eq!(stats.unverified_tasks, 1);
    assert_eq!(stats.failed_tasks, 0);
    assert_eq!(stats.successful_tasks, 0);
    assert_eq!(stats.total_objects_healed, 0);
    assert_eq!(stats.total_bytes_healed, 0);
    assert_eq!(stats.total_unverified_objects_repaired, u64::from(repaired));
    assert_eq!(stats.total_unverified_bytes_repaired, if repaired { 8192 } else { 0 });
    let report = manager.get_task_report(&receipt.task_id).await.expect("retained task report");
    assert_eq!(report.status, HealTaskStatus::Completed);
    if oversized_result {
        assert!(report.result_items_truncated);
        assert!(report.result_items.is_empty());
    }
    let outcome = report.outcome.expect("retained unknown outcome");
    assert_eq!(outcome.counters.unknown, 1);
    assert_eq!(outcome.counters.failed, 0);
    assert!(rustfs_common::mrf_channel::take_mrf_verified_repair_events_for(&bucket).is_empty());
    let held = rustfs_common::mrf_channel::take_mrf_unverified_legacy_events_for(&bucket);
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].anchor, anchor);
    assert!(manager.retrying_heals.lock().await.is_empty());
    assert_eq!(capture.count(tracing::Level::ERROR, Some("rustfs::heal::manager")), 0);
    assert_eq!(capture.count(tracing::Level::WARN, Some("rustfs::heal::manager")), 1);
}

#[test]
fn completed_mrf_notice_publishes_only_verified_positive_events() {
    use crate::heal::outcome::{HealObjectIdentity, HealObjectKind, HealObjectOutcome, HealTaskOutcome};
    use rustfs_common::mrf_channel::{MrfKind, MrfScope, take_mrf_verified_repair_events_for};

    let bucket = Arc::<str>::from("verified-mrf-completed-bucket");
    let _ = take_mrf_verified_repair_events_for(bucket.as_ref());
    let version = uuid::Uuid::new_v4();
    let incarnation = uuid::Uuid::new_v4();
    let matching_target = MrfRepairNoticeTarget {
        bucket: bucket.clone(),
        object: Arc::from("object-a"),
        version_id: Some(*version.as_bytes()),
        kind: MrfKind::PartialWrite,
        scope: Some(MrfScope {
            pool_index: 1,
            set_index: 2,
        }),
        delete_marker_purge: None,
        lease: None,
        durable_anchor: None,
    };
    let mismatch_target = MrfRepairNoticeTarget {
        object: Arc::from("object-b"),
        ..matching_target.clone()
    };
    let mut outcome = HealTaskOutcome::default();
    outcome.execution = HealExecutionOutcome::Completed;
    outcome.coverage = crate::heal::outcome::HealTraversalCoverage::Complete;
    outcome.record(HealObjectOutcome {
        deep_check_observed: false,
        quorum_selected_data_dir: None,
        identity: HealObjectIdentity {
            kind: HealObjectKind::Object,
            bucket: bucket.to_string(),
            object: "object-a".to_string(),
            version_id: Some(version.to_string()),
            bucket_incarnation_id: Some(incarnation),
            pool_index: Some(1),
            set_index: Some(2),
        },
        disposition: HealObjectDisposition::VerifiedHealthy,
        detail: None,
    });
    outcome.record(HealObjectOutcome {
        deep_check_observed: false,
        quorum_selected_data_dir: None,
        identity: HealObjectIdentity {
            kind: HealObjectKind::Object,
            bucket: bucket.to_string(),
            object: "object-b".to_string(),
            version_id: Some(version.to_string()),
            bucket_incarnation_id: None,
            pool_index: Some(1),
            set_index: Some(2),
        },
        disposition: HealObjectDisposition::Repaired,
        detail: None,
    });
    let completed = CompletedHealStatus {
        outcome: Some(Arc::new(outcome)),
        ..completed_retention_fixture(SystemTime::now())
    };

    publish_verified_mrf_repair_events(&[matching_target.clone(), mismatch_target], &completed);

    let events = take_mrf_verified_repair_events_for(bucket.as_ref());
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].object.as_ref(), "object-a");
    assert_eq!(events[0].lease, None);
    assert_eq!(events[0].bucket_incarnation_id, incarnation);

    let failed = CompletedHealStatus {
        status: HealTaskStatus::Failed {
            error: "terminal failure".to_string(),
        },
        ..completed.clone()
    };
    publish_verified_mrf_repair_events(std::slice::from_ref(&matching_target), &failed);
    assert!(
        take_mrf_verified_repair_events_for(bucket.as_ref()).is_empty(),
        "failed terminal tasks must not publish a verified repair event"
    );

    let mut completed_with_errors_outcome = completed.outcome.as_ref().expect("completed outcome").as_ref().clone();
    completed_with_errors_outcome.execution = crate::heal::outcome::HealExecutionOutcome::CompletedWithErrors;
    let completed_with_errors = CompletedHealStatus {
        outcome: Some(Arc::new(completed_with_errors_outcome)),
        ..completed
    };
    publish_verified_mrf_repair_events(std::slice::from_ref(&matching_target), &completed_with_errors);
    assert!(
        take_mrf_verified_repair_events_for(bucket.as_ref()).is_empty(),
        "non-success canonical outcomes must not publish a verified repair event"
    );
}

#[test]
fn test_priority_queue_ordering() {
    let mut queue = PriorityHealQueue::new();

    // Add requests with different priorities
    let low_req = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket1".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );

    let normal_req = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket2".to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );

    let high_req = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket3".to_string(),
        },
        HealOptions::default(),
        HealPriority::High,
    );

    let urgent_req = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket4".to_string(),
        },
        HealOptions::default(),
        HealPriority::Urgent,
    );

    // Add in random order: low, high, normal, urgent
    assert_eq!(queue.push(low_req), QueuePushOutcome::Accepted);
    assert_eq!(queue.push(high_req), QueuePushOutcome::Accepted);
    assert_eq!(queue.push(normal_req), QueuePushOutcome::Accepted);
    assert_eq!(queue.push(urgent_req), QueuePushOutcome::Accepted);

    assert_eq!(queue.len(), 4);

    // Should pop in priority order: urgent, high, normal, low
    let popped1 = queue.pop().unwrap();
    assert_eq!(popped1.priority, HealPriority::Urgent);

    let popped2 = queue.pop().unwrap();
    assert_eq!(popped2.priority, HealPriority::High);

    let popped3 = queue.pop().unwrap();
    assert_eq!(popped3.priority, HealPriority::Normal);

    let popped4 = queue.pop().unwrap();
    assert_eq!(popped4.priority, HealPriority::Low);

    assert_eq!(queue.len(), 0);
}

#[test]
fn test_priority_queue_fairness_gives_best_effort_bounded_service() {
    let mut queue = PriorityHealQueue::new();
    for index in 0..5 {
        assert_eq!(
            queue.push(bucket_request(&format!("mrf-{index}"), HealPriority::Normal, HealRequestSource::Mrf)),
            QueuePushOutcome::Accepted
        );
    }
    assert_eq!(
        queue.push(bucket_request("scanner", HealPriority::Low, HealRequestSource::Scanner)),
        QueuePushOutcome::Accepted
    );

    for _ in 0..4 {
        let (request, skipped) = queue.pop_runnable_with_fairness(|_| true, |_| None);
        assert!(skipped.is_empty());
        assert_eq!(
            request.expect("MRF request should run before the fairness quantum").source,
            HealRequestSource::Mrf
        );
    }

    let (request, skipped) = queue.pop_runnable_with_fairness(|_| true, |_| None);
    assert!(skipped.is_empty());
    assert_eq!(
        request
            .expect("best-effort work must get a bounded service opportunity")
            .source,
        HealRequestSource::Scanner
    );
}

#[test]
fn test_priority_queue_fairness_covers_internal_normal_background_work() {
    let mut queue = PriorityHealQueue::new();
    for index in 0..5 {
        assert_eq!(
            queue.push(bucket_request(
                &format!("internal-{index}"),
                HealPriority::Normal,
                HealRequestSource::Internal
            )),
            QueuePushOutcome::Accepted
        );
    }
    assert_eq!(
        queue.push(bucket_request("scanner", HealPriority::Low, HealRequestSource::Scanner)),
        QueuePushOutcome::Accepted
    );

    for _ in 0..4 {
        let (request, _) = queue.pop_runnable_with_fairness(|_| true, |_| None);
        assert_eq!(request.expect("internal background work should run").source, HealRequestSource::Internal);
    }
    let (request, _) = queue.pop_runnable_with_fairness(|_| true, |_| None);
    assert_eq!(
        request.expect("Scanner should get a service opportunity").source,
        HealRequestSource::Scanner
    );
}

#[test]
fn test_priority_queue_fairness_round_robins_best_effort_sources() {
    let mut queue = PriorityHealQueue::new();
    for index in 0..8 {
        assert_eq!(
            queue.push(bucket_request(&format!("mrf-{index}"), HealPriority::Normal, HealRequestSource::Mrf)),
            QueuePushOutcome::Accepted
        );
    }
    for (bucket, source) in [
        ("scanner", HealRequestSource::Scanner),
        ("read-repair", HealRequestSource::ReadRepair),
        ("auto-heal", HealRequestSource::AutoHeal),
    ] {
        assert_eq!(queue.push(bucket_request(bucket, HealPriority::Low, source)), QueuePushOutcome::Accepted);
    }

    for _ in 0..4 {
        let (request, _) = queue.pop_runnable_with_fairness(|_| true, |_| None);
        assert_eq!(request.expect("first MRF quantum should run").source, HealRequestSource::Mrf);
    }
    let (request, _) = queue.pop_runnable_with_fairness(|_| true, |_| None);
    assert_eq!(
        request.expect("Scanner should get the first best-effort turn").source,
        HealRequestSource::Scanner
    );

    for _ in 0..4 {
        let (request, _) = queue.pop_runnable_with_fairness(|_| true, |_| None);
        assert_eq!(request.expect("second MRF quantum should run").source, HealRequestSource::Mrf);
    }
    let (request, _) = queue.pop_runnable_with_fairness(|_| true, |_| None);
    assert_eq!(
        request.expect("ReadRepair should get the next best-effort turn").source,
        HealRequestSource::ReadRepair
    );
}

#[test]
fn test_priority_queue_fairness_keeps_best_effort_priority_order() {
    let mut queue = PriorityHealQueue::new();
    for index in 0..4 {
        assert_eq!(
            queue.push(bucket_request(&format!("mrf-{index}"), HealPriority::Normal, HealRequestSource::Mrf)),
            QueuePushOutcome::Accepted
        );
    }
    assert_eq!(
        queue.push(bucket_request("scanner", HealPriority::Low, HealRequestSource::Scanner)),
        QueuePushOutcome::Accepted
    );
    assert_eq!(
        queue.push(bucket_request("read-repair", HealPriority::Normal, HealRequestSource::ReadRepair)),
        QueuePushOutcome::Accepted
    );

    for _ in 0..4 {
        let (request, _) = queue.pop_runnable_with_fairness(|_| true, |_| None);
        assert_eq!(request.expect("MRF request should run").source, HealRequestSource::Mrf);
    }
    let (request, _) = queue.pop_runnable_with_fairness(|_| true, |_| None);
    assert_eq!(
        request.expect("higher-priority best-effort work should run first").source,
        HealRequestSource::ReadRepair
    );
}

#[test]
fn test_priority_queue_fairness_skips_blocked_best_effort_source() {
    let mut queue = PriorityHealQueue::new();
    for index in 0..4 {
        assert_eq!(
            queue.push(bucket_request(&format!("mrf-{index}"), HealPriority::Normal, HealRequestSource::Mrf)),
            QueuePushOutcome::Accepted
        );
    }
    assert_eq!(
        queue.push(bucket_request("scanner", HealPriority::Low, HealRequestSource::Scanner)),
        QueuePushOutcome::Accepted
    );
    assert_eq!(
        queue.push(bucket_request("read-repair", HealPriority::Low, HealRequestSource::ReadRepair)),
        QueuePushOutcome::Accepted
    );

    for _ in 0..4 {
        let (request, _) = queue.pop_runnable_with_fairness(|_| true, |_| None);
        assert_eq!(request.expect("MRF request should run").source, HealRequestSource::Mrf);
    }
    let (request, _) = queue.pop_runnable_with_fairness(|request| request.source != HealRequestSource::Scanner, |_| None);
    assert_eq!(
        request.expect("runnable ReadRepair should bypass blocked Scanner").source,
        HealRequestSource::ReadRepair
    );
}

#[test]
fn test_priority_queue_fairness_prevents_high_priority_mrf_from_starving_scanner() {
    let mut queue = PriorityHealQueue::new();
    for index in 0..8 {
        assert_eq!(
            queue.push(bucket_request(&format!("mrf-high-{index}"), HealPriority::High, HealRequestSource::Mrf)),
            QueuePushOutcome::Accepted
        );
    }
    assert_eq!(
        queue.push(bucket_request("scanner", HealPriority::Low, HealRequestSource::Scanner)),
        QueuePushOutcome::Accepted
    );
    assert_eq!(
        queue.push(bucket_request("read-repair", HealPriority::Low, HealRequestSource::ReadRepair)),
        QueuePushOutcome::Accepted
    );

    for _ in 0..4 {
        let (request, _) = queue.pop_runnable_with_fairness(|_| true, |_| None);
        assert_eq!(request.expect("High MRF quantum should run").source, HealRequestSource::Mrf);
    }
    let (request, _) = queue.pop_runnable_with_fairness(|_| true, |_| None);
    assert_eq!(
        request
            .expect("Scanner must not be starved by High-priority MRF burst")
            .source,
        HealRequestSource::Scanner
    );
    for _ in 0..4 {
        let (request, _) = queue.pop_runnable_with_fairness(|_| true, |_| None);
        assert_eq!(request.expect("Next High MRF quantum should run").source, HealRequestSource::Mrf);
    }
    let (request, _) = queue.pop_runnable_with_fairness(|_| true, |_| None);
    assert_eq!(
        request
            .expect("ReadRepair must not be starved by High-priority MRF burst")
            .source,
        HealRequestSource::ReadRepair
    );
}

#[test]
fn test_priority_queue_fifo_same_priority() {
    let mut queue = PriorityHealQueue::new();

    // Add multiple requests with same priority
    let req1 = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket1".to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );

    let req2 = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket2".to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );

    let req3 = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket3".to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );

    let id1 = req1.id.clone();
    let id2 = req2.id.clone();
    let id3 = req3.id.clone();

    assert_eq!(queue.push(req1), QueuePushOutcome::Accepted);
    assert_eq!(queue.push(req2), QueuePushOutcome::Accepted);
    assert_eq!(queue.push(req3), QueuePushOutcome::Accepted);

    // Should maintain FIFO order for same priority
    let popped1 = queue.pop().unwrap();
    assert_eq!(popped1.id, id1);

    let popped2 = queue.pop().unwrap();
    assert_eq!(popped2.id, id2);

    let popped3 = queue.pop().unwrap();
    assert_eq!(popped3.id, id3);
}

#[test]
fn test_priority_queue_deduplication() {
    let mut queue = PriorityHealQueue::new();

    let req1 = HealRequest::new(
        HealType::Object {
            bucket: "bucket1".to_string(),
            object: "object1".to_string(),
            version_id: None,
        },
        HealOptions::default(),
        HealPriority::Normal,
    );

    let req2 = HealRequest::new(
        HealType::Object {
            bucket: "bucket1".to_string(),
            object: "object1".to_string(),
            version_id: None,
        },
        HealOptions::default(),
        HealPriority::High,
    );

    // First request should be added
    assert_eq!(queue.push(req1), QueuePushOutcome::Accepted);
    assert_eq!(queue.len(), 1);

    // Second request with same object should be rejected (duplicate)
    assert_eq!(queue.push(req2), QueuePushOutcome::Merged);
    assert_eq!(queue.len(), 1);
}

#[test]
fn test_priority_queue_contains_erasure_set() {
    let mut queue = PriorityHealQueue::new();

    let req = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket1".to_string()],
            set_disk_id: "pool_0_set_1".to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );

    assert_eq!(queue.push(req), QueuePushOutcome::Accepted);
    assert!(queue.contains_erasure_set("pool_0_set_1"));
    assert!(!queue.contains_erasure_set("pool_0_set_2"));
}

#[test]
fn test_priority_queue_dedup_key_generation() {
    // Test different heal types generate different keys
    let obj_req = HealRequest::new(
        HealType::Object {
            bucket: "bucket1".to_string(),
            object: "object1".to_string(),
            version_id: None,
        },
        HealOptions::default(),
        HealPriority::Normal,
    );

    let bucket_req = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket1".to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );

    let erasure_req = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket1".to_string()],
            set_disk_id: "pool_0_set_1".to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );

    let obj_key = PriorityHealQueue::make_dedup_key(&obj_req);
    let bucket_key = PriorityHealQueue::make_dedup_key(&bucket_req);
    let erasure_key = PriorityHealQueue::make_dedup_key(&erasure_req);

    // All keys should be different
    assert_ne!(obj_key, bucket_key);
    assert_ne!(obj_key, erasure_key);
    assert_ne!(bucket_key, erasure_key);

    assert!(obj_key.starts_with("object:"));
    assert!(bucket_key.starts_with("bucket:"));
    assert!(erasure_key.starts_with("erasure_set:"));
}

#[test]
fn test_priority_queue_mixed_priorities_and_types() {
    let mut queue = PriorityHealQueue::new();

    // Add various requests
    let requests = vec![
        (
            HealType::Object {
                bucket: "b1".to_string(),
                object: "o1".to_string(),
                version_id: None,
            },
            HealPriority::Low,
        ),
        (
            HealType::Bucket {
                bucket: "b2".to_string(),
            },
            HealPriority::Urgent,
        ),
        (
            HealType::ErasureSet {
                buckets: vec!["b3".to_string()],
                set_disk_id: "pool_0_set_1".to_string(),
            },
            HealPriority::Normal,
        ),
        (
            HealType::Object {
                bucket: "b4".to_string(),
                object: "o4".to_string(),
                version_id: None,
            },
            HealPriority::High,
        ),
    ];

    for (heal_type, priority) in requests {
        let req = HealRequest::new(heal_type, HealOptions::default(), priority);
        let outcome = queue.push(req);
        assert_eq!(outcome, QueuePushOutcome::Accepted);
    }

    assert_eq!(queue.len(), 4);

    // Check they come out in priority order
    let priorities: Vec<HealPriority> = (0..4).filter_map(|_| queue.pop().map(|r| r.priority)).collect();

    assert_eq!(
        priorities,
        vec![
            HealPriority::Urgent,
            HealPriority::High,
            HealPriority::Normal,
            HealPriority::Low,
        ]
    );
}

#[test]
fn test_priority_queue_stats() {
    let mut queue = PriorityHealQueue::new();

    // Add requests with different priorities
    for _ in 0..3 {
        assert_eq!(
            queue.push(HealRequest::new(
                HealType::Bucket {
                    bucket: format!("bucket-low-{}", queue.len()),
                },
                HealOptions::default(),
                HealPriority::Low,
            )),
            QueuePushOutcome::Accepted
        );
    }

    for _ in 0..2 {
        assert_eq!(
            queue.push(HealRequest::new(
                HealType::Bucket {
                    bucket: format!("bucket-normal-{}", queue.len()),
                },
                HealOptions::default(),
                HealPriority::Normal,
            )),
            QueuePushOutcome::Accepted
        );
    }

    assert_eq!(
        queue.push(HealRequest::new(
            HealType::Bucket {
                bucket: "bucket-high".to_string(),
            },
            HealOptions::default(),
            HealPriority::High,
        )),
        QueuePushOutcome::Accepted
    );

    let stats = queue.get_priority_stats();

    assert_eq!(*stats.get(&HealPriority::Low).unwrap_or(&0), 3);
    assert_eq!(*stats.get(&HealPriority::Normal).unwrap_or(&0), 2);
    assert_eq!(*stats.get(&HealPriority::High).unwrap_or(&0), 1);
    assert_eq!(*stats.get(&HealPriority::Urgent).unwrap_or(&0), 0);
}

#[test]
fn test_priority_queue_is_empty() {
    let mut queue = PriorityHealQueue::new();

    assert!(queue.is_empty());

    assert_eq!(
        queue.push(HealRequest::new(
            HealType::Bucket {
                bucket: "test".to_string(),
            },
            HealOptions::default(),
            HealPriority::Normal,
        )),
        QueuePushOutcome::Accepted
    );

    assert!(!queue.is_empty());

    queue.pop();

    assert!(queue.is_empty());
}

#[test]
fn test_priority_queue_pop_runnable_skips_blocked_erasure_set() {
    let mut queue = PriorityHealQueue::new();

    let blocked = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket-a".to_string()],
            set_disk_id: "pool_0_set_1".to_string(),
        },
        HealOptions::default(),
        HealPriority::Urgent,
    );
    let runnable = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket-b".to_string()],
            set_disk_id: "pool_0_set_2".to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );

    assert_eq!(queue.push(blocked), QueuePushOutcome::Accepted);
    assert_eq!(queue.push(runnable), QueuePushOutcome::Accepted);
    for bucket in ["tail-a", "tail-b", "tail-c"] {
        assert_eq!(
            queue.push(HealRequest::new(
                HealType::Bucket {
                    bucket: bucket.to_string(),
                },
                HealOptions::default(),
                HealPriority::Low,
            )),
            QueuePushOutcome::Accepted
        );
    }

    let mut running = HashMap::new();
    running.insert("pool_0_set_1".to_string(), 1);

    let (popped, skipped_sets) =
        queue.pop_runnable_with_skips(|request| can_schedule_request(request, &running, 1), heal_request_set_key);
    let popped = popped.expect("should find runnable request");

    assert_eq!(skipped_sets, vec!["pool_0_set_1".to_string()]);
    assert!(matches!(
        popped.heal_type,
        HealType::ErasureSet { ref set_disk_id, .. } if set_disk_id == "pool_0_set_2"
    ));
    assert_eq!(queue.len(), 4);
    let still_blocked = queue.pop_next().expect("blocked request should stay queued");
    assert!(matches!(
        still_blocked.heal_type,
        HealType::ErasureSet { ref set_disk_id, .. } if set_disk_id == "pool_0_set_1"
    ));
}

#[test]
fn test_priority_queue_pop_runnable_restores_all_blocked_items() {
    let mut queue = PriorityHealQueue::new();
    let mut queued_requests = Vec::new();

    for set_disk_id in ["pool_0_set_1", "pool_0_set_2", "pool_0_set_3"] {
        let request = HealRequest::new(
            HealType::ErasureSet {
                buckets: vec!["bucket".to_string()],
                set_disk_id: set_disk_id.to_string(),
            },
            HealOptions::default(),
            HealPriority::Normal,
        );
        let request_id = request.id.clone();
        let dedup_key = PriorityHealQueue::make_dedup_key(&request);
        assert_eq!(queue.push(request), QueuePushOutcome::Accepted);
        queued_requests.push((request_id, dedup_key));
    }

    let mut running = HashMap::new();
    running.insert("pool_0_set_1".to_string(), 1);
    running.insert("pool_0_set_2".to_string(), 1);
    running.insert("pool_0_set_3".to_string(), 1);

    let (popped, skipped_sets) =
        queue.pop_runnable_with_skips(|request| can_schedule_request(request, &running, 1), heal_request_set_key);

    assert!(popped.is_none());
    assert_eq!(
        skipped_sets,
        vec![
            "pool_0_set_1".to_string(),
            "pool_0_set_2".to_string(),
            "pool_0_set_3".to_string(),
        ]
    );
    assert_eq!(queue.len(), 3);
    for (request_id, dedup_key) in &queued_requests {
        assert_eq!(
            queue.queued_request_id_for_dedup_key(dedup_key),
            Some(request_id.as_str()),
            "deferred blocked request must keep its dedup representative"
        );
    }
    for (request_id, _) in queued_requests {
        let request = queue.pop_next().expect("blocked request should remain queued");
        assert_eq!(request.id, request_id, "deferred requests must preserve FIFO order");
    }
}

#[test]
fn test_priority_queue_pop_runnable_restores_deferred_with_tail() {
    let mut queue = PriorityHealQueue::new();

    for (set_disk_id, priority) in [
        ("pool_0_set_1", HealPriority::Urgent),
        ("pool_0_set_2", HealPriority::High),
        ("pool_0_set_3", HealPriority::Normal),
        ("pool_0_set_4", HealPriority::Low),
    ] {
        assert_eq!(
            queue.push(HealRequest::new(
                HealType::ErasureSet {
                    buckets: vec!["bucket".to_string()],
                    set_disk_id: set_disk_id.to_string(),
                },
                HealOptions::default(),
                priority,
            )),
            QueuePushOutcome::Accepted
        );
    }

    let mut running = HashMap::new();
    running.insert("pool_0_set_1".to_string(), 1);
    running.insert("pool_0_set_2".to_string(), 1);

    let (popped, skipped_sets) =
        queue.pop_runnable_with_skips(|request| can_schedule_request(request, &running, 1), heal_request_set_key);

    assert_eq!(skipped_sets, vec!["pool_0_set_1".to_string(), "pool_0_set_2".to_string()]);
    assert!(matches!(
        popped.expect("normal-priority request should be runnable").heal_type,
        HealType::ErasureSet { ref set_disk_id, .. } if set_disk_id == "pool_0_set_3"
    ));
    assert_eq!(queue.len(), 3);
    assert_eq!(
        queue.pop_next().expect("urgent request should remain queued").priority,
        HealPriority::Urgent
    );
    assert_eq!(queue.pop_next().expect("high request should remain queued").priority, HealPriority::High);
    assert_eq!(queue.pop_next().expect("low request should remain queued").priority, HealPriority::Low);
}

#[test]
fn test_can_schedule_request_respects_per_set_limit() {
    let request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket".to_string()],
            set_disk_id: "pool_0_set_1".to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );

    let mut running = HashMap::new();
    running.insert("pool_0_set_1".to_string(), 1);

    assert!(!can_schedule_request(&request, &running, 1));
    assert!(can_schedule_request(&request, &running, 2));
}

#[test]
fn test_can_schedule_scoped_object_request_respects_per_set_limit() {
    let options = HealOptions {
        pool_index: Some(0),
        set_index: Some(1),
        ..Default::default()
    };
    let request = HealRequest::new(
        HealType::Object {
            bucket: "bucket".to_string(),
            object: "object".to_string(),
            version_id: None,
        },
        options,
        HealPriority::Normal,
    );

    let mut running = HashMap::new();
    running.insert("pool_0_set_1".to_string(), 1);

    assert!(!can_schedule_request(&request, &running, 1));
    assert!(can_schedule_request(&request, &running, 2));
}

#[test]
fn test_heal_request_and_task_metric_labels_match() {
    let request = HealRequest::new(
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
    );

    assert_eq!(heal_request_type_label(&request), "object");
    assert_eq!(heal_request_set_key(&request), Some("pool_0_set_1".to_string()));
    assert_eq!(heal_request_set_metric_label(&request), "pool_0_set_1");

    let task = HealTask::from_request(request, Arc::new(MockStorage));
    assert_eq!(task.metric_type_label(), "object");
    assert_eq!(task.metric_set_label(), "pool_0_set_1");
}

#[tokio::test]
async fn automatic_replacement_queued_targets_merge_without_changing_fifo_or_token() {
    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    let owner = automatic_replacement_request(&["replacement-a"]);
    let owner_id = owner.id.clone();
    let created_at = owner.created_at;
    let first = manager
        .submit_heal_request_with_receipt(owner)
        .await
        .expect("queue first target");
    assert_eq!(first.result, HealAdmissionResult::Accepted);

    let other = HealRequest::object("bucket".to_string(), "unrelated".to_string(), None);
    let other_id = other.id.clone();
    manager.submit_heal_request(other).await.expect("queue unrelated work");
    let merged = manager
        .submit_heal_request_with_receipt(automatic_replacement_request(&["replacement-b", "replacement-a"]))
        .await
        .expect("merge all fresh targets");
    assert_eq!(merged.result, HealAdmissionResult::Merged);
    assert_eq!(merged.task_id, owner_id);

    let mut queue = manager.heal_queue.lock().await;
    assert_eq!(queue.len(), 2);
    let owner = queue.pop_next().expect("original task remains first");
    assert_eq!(owner.id, owner_id);
    assert_eq!(owner.created_at, created_at);
    assert_eq!(owner.heal_endpoints, ["replacement-a", "replacement-b"]);
    assert_eq!(queue.pop_next().expect("unrelated task remains queued").id, other_id);
}

fn automatic_replacement_request(targets: &[&str]) -> HealRequest {
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: Vec::new(),
            set_disk_id: "pool_0_set_1".to_string(),
        },
        HealOptions {
            pool_index: Some(0),
            set_index: Some(1),
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::AutoHeal;
    request.heal_endpoints = targets.iter().map(|target| (*target).to_string()).collect();
    request
}

#[tokio::test]
async fn automatic_replacement_frozen_targets_reject_late_disks_but_cover_duplicates() {
    for state in ["active", "retrying", "grace", "recovered", "recovery_anchor"] {
        let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
        let manager = HealManager::new_without_root_recovery_for_test(storage.clone(), None);
        let mut owner = automatic_replacement_request(&["replacement-a"]);
        let owner_id = owner.id.clone();
        if state == "grace" {
            let now = SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("test clock")
                .as_secs();
            let task = HealTask::from_request(owner, storage.clone());
            owner = retry_request_for_result_with_budget(
                &task,
                &Err(Error::DanglingDeleteDeferred {
                    retry_not_before: now + 60,
                }),
            )
            .await
            .expect("grace wait keeps the generation replayable")
            .0;
            assert_eq!(owner.retry_attempts, 0, "grace must not consume a failure retry");
        }
        match state {
            "active" => {
                manager
                    .active_heals
                    .lock()
                    .await
                    .insert(owner_id.clone(), Arc::new(HealTask::from_request(owner, storage.clone())));
            }
            "retrying" => {
                manager.retrying_heals.lock().await.insert(
                    owner_id.clone(),
                    RetryingHeal {
                        request: owner,
                        error: "target unavailable".to_string(),
                        cancel_token: CancellationToken::new(),
                    },
                );
            }
            "grace" | "recovered" => {
                let config = manager.config.read().await.clone();
                let mut queue = manager.heal_queue.lock().await;
                let context = if state == "grace" { "retry" } else { "auto_scan" };
                assert_eq!(
                    HealManager::admit_request_to_queue(&mut queue, owner, &config, context, true).result,
                    HealAdmissionResult::Accepted
                );
                assert!(
                    queue
                        .heap
                        .iter()
                        .any(|item| item.request.id == owner_id && item.replacement_targets_frozen),
                    "zero retries cannot mean the scope is fresh"
                );
            }
            _ => {
                manager.submit_heal_request(owner).await.expect("queue frozen generation");
                if state == "recovery_anchor" {
                    manager
                        .replacement_recovery_anchors
                        .lock()
                        .expect("recovery anchors")
                        .insert(owner_id.clone(), "survivor".to_string());
                }
            }
        }

        let late = manager
            .submit_heal_request(automatic_replacement_request(&["replacement-b"]))
            .await
            .expect("classify late target");
        assert_eq!(late, HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning), "{state}");
        let covered = manager
            .submit_heal_request_with_receipt(automatic_replacement_request(&["replacement-a"]))
            .await
            .expect("covered target remains owned");
        assert_eq!(covered.result, HealAdmissionResult::Merged, "{state}");
        assert_eq!(covered.task_id, owner_id, "{state}");
        let targets = match state {
            "active" => manager.active_heals.lock().await[&owner_id].heal_endpoints.clone(),
            "retrying" => manager.retrying_heals.lock().await[&owner_id].request.heal_endpoints.clone(),
            _ => {
                manager
                    .heal_queue
                    .lock()
                    .await
                    .pop_next()
                    .expect("retained generation")
                    .heal_endpoints
            }
        };
        assert_eq!(targets, ["replacement-a"], "{state}: frozen scope must not grow");
    }
}

#[tokio::test]
async fn automatic_replacement_merge_preserves_options_policy_and_recovery_identity() {
    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    manager
        .submit_heal_request(automatic_replacement_request(&["replacement-a"]))
        .await
        .expect("queue fresh generation");
    for variant in [
        "dry_run",
        "bucket_scope",
        "pool_scope",
        "retried_incoming",
        "recovery_anchor",
        "merge_disabled",
    ] {
        let mut incoming = automatic_replacement_request(&["replacement-b"]);
        match variant {
            "dry_run" => incoming.options.dry_run = true,
            "bucket_scope" => {
                if let HealType::ErasureSet { buckets, .. } = &mut incoming.heal_type {
                    buckets.push("other-bucket".to_string());
                }
            }
            "pool_scope" => incoming.options.pool_index = Some(2),
            "retried_incoming" => {
                incoming.heal_endpoints = vec!["replacement-a".to_string()];
                incoming.retry_attempts = 1;
            }
            "recovery_anchor" => {
                incoming.heal_endpoints = vec!["replacement-a".to_string()];
                manager
                    .replacement_recovery_anchors
                    .lock()
                    .expect("recovery anchors")
                    .insert(incoming.id.clone(), "survivor".to_string());
            }
            "merge_disabled" => {
                manager.config.write().await.low_priority_merge_enable = false;
                incoming.priority = HealPriority::Low;
            }
            _ => unreachable!("test variant"),
        }
        let result = manager
            .submit_heal_request(incoming)
            .await
            .expect("classify incompatible generation");
        let reason = if variant == "merge_disabled" {
            HealAdmissionDropReason::PolicyDropped
        } else {
            HealAdmissionDropReason::AlreadyRunning
        };
        assert_eq!(result, HealAdmissionResult::Dropped(reason), "{variant}");
        let queue = manager.heal_queue.lock().await;
        assert_eq!(queue.len(), 1, "{variant}");
        assert_eq!(
            queue.requests().next().expect("original generation").heal_endpoints,
            ["replacement-a"],
            "{variant}"
        );
    }
}

#[test]
fn automatic_replacement_direct_admission_checks_frozen_targets_before_capacity() {
    let config = HealConfig {
        queue_size: 1,
        ..HealConfig::default()
    };
    let mut queue = PriorityHealQueue::new();
    let owner = automatic_replacement_request(&["replacement-a"]);
    let owner_id = owner.id.clone();
    assert_eq!(queue.push(owner), QueuePushOutcome::Accepted);
    let admit = |queue: &mut PriorityHealQueue, request, frozen| {
        HealManager::admit_request_to_queue(queue, request, &config, "auto_scan", frozen).result
    };
    assert_eq!(
        admit(&mut queue, automatic_replacement_request(&["replacement-b"]), false),
        HealAdmissionResult::Merged
    );
    let mut replay = automatic_replacement_request(&["replacement-a"]);
    replay.id = owner_id.clone();
    assert_eq!(admit(&mut queue, replay, true), HealAdmissionResult::Merged);
    assert!(
        queue
            .heap
            .iter()
            .any(|item| item.request.id == owner_id && item.replacement_targets_frozen)
    );
    assert_eq!(
        admit(&mut queue, automatic_replacement_request(&["replacement-c"]), false),
        HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning)
    );
    assert_eq!(
        admit(&mut queue, automatic_replacement_request(&["replacement-a"]), false),
        HealAdmissionResult::Merged
    );
    assert_eq!(
        admit(&mut queue, automatic_replacement_request(&["replacement-a"]), true),
        HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning)
    );
    assert_eq!(queue.len(), 1);
    let owner = queue.pop_next().expect("frozen owner retained");
    assert_eq!(owner.id, owner_id);
    assert_eq!(owner.heal_endpoints, ["replacement-a", "replacement-b"]);

    let owner = automatic_replacement_request(&["replacement-a"]);
    let owner_id = owner.id.clone();
    assert_eq!(queue.push(owner), QueuePushOutcome::Accepted);
    let mut conflicting_replay = automatic_replacement_request(&["replacement-b"]);
    conflicting_replay.id = owner_id.clone();
    assert_eq!(
        admit(&mut queue, conflicting_replay, true),
        HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning)
    );
    assert!(
        queue
            .heap
            .iter()
            .any(|item| item.request.id == owner_id && item.replacement_targets_frozen)
    );
    assert_eq!(
        admit(&mut queue, automatic_replacement_request(&["replacement-c"]), false),
        HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning)
    );

    let mut queue = PriorityHealQueue::new();
    let owner = automatic_replacement_request(&["replacement-a"]);
    let owner_id = owner.id.clone();
    assert_eq!(queue.push(owner), QueuePushOutcome::Accepted);
    let mut incompatible_replay = automatic_replacement_request(&["replacement-a"]);
    incompatible_replay.id = owner_id.clone();
    incompatible_replay.options.dry_run = true;
    assert_eq!(
        admit(&mut queue, incompatible_replay, true),
        HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning)
    );
    assert!(
        queue
            .heap
            .iter()
            .any(|item| item.request.id == owner_id && item.replacement_targets_frozen)
    );
    assert_eq!(
        admit(&mut queue, automatic_replacement_request(&["replacement-b"]), false),
        HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning)
    );
}

#[tokio::test]
async fn test_submit_heal_request_returns_merged_for_duplicate() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let request = HealRequest::new(
        HealType::Object {
            bucket: "bucket".to_string(),
            object: "object".to_string(),
            version_id: None,
        },
        HealOptions::default(),
        HealPriority::Low,
    );

    assert_eq!(
        manager
            .submit_heal_request(request.clone())
            .await
            .expect("first request should be accepted"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(request)
            .await
            .expect("duplicate request should produce admission result"),
        HealAdmissionResult::Merged
    );
}

#[tokio::test]
async fn test_admin_duplicate_receipt_returns_canonical_task_without_alias() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);
    let mut original = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    original.source = HealRequestSource::Admin;
    let original_id = original.id.clone();
    let mut duplicate = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    duplicate.source = HealRequestSource::Admin;
    let duplicate_id = duplicate.id.clone();

    let accepted = manager
        .submit_heal_request_with_receipt(original)
        .await
        .expect("first request should be accepted");
    let merged = manager
        .submit_heal_request_with_receipt(duplicate)
        .await
        .expect("duplicate request should merge");

    assert_eq!(accepted.result, HealAdmissionResult::Accepted);
    assert_eq!(accepted.task_id, original_id);
    assert_eq!(merged.result, HealAdmissionResult::Merged);
    assert_eq!(merged.task_id, original_id);
    assert_eq!(manager.canonical_task_id(&duplicate_id).await, duplicate_id);
}

#[tokio::test]
async fn test_task_alias_is_removed_after_terminal_completion() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);
    let original = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    let original_id = original.id.clone();
    let duplicate = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    let duplicate_id = duplicate.id.clone();

    assert_eq!(
        manager
            .submit_heal_request(original)
            .await
            .expect("first request should be accepted"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(duplicate)
            .await
            .expect("duplicate request should merge"),
        HealAdmissionResult::Merged
    );
    assert_eq!(manager.canonical_task_id(&duplicate_id).await, original_id);

    process_manager_queue_once(&manager).await;
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if matches!(manager.get_task_status(&original_id).await, Ok(HealTaskStatus::Completed)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("task should complete promptly");

    assert_eq!(manager.canonical_task_id(&duplicate_id).await, duplicate_id);
}

#[tokio::test]
async fn test_duplicate_admission_is_atomic_with_queue_to_active_transition() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = Arc::new(HealManager::new_without_root_recovery_for_test(storage.clone(), None));
    let mut original = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    original.source = HealRequestSource::Admin;
    let original_id = original.id.clone();
    assert_eq!(
        manager
            .submit_heal_request(original)
            .await
            .expect("original request should be accepted"),
        HealAdmissionResult::Accepted
    );

    let mut duplicate = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    duplicate.source = HealRequestSource::Admin;
    let hook = Arc::new(DuplicateAdmissionTestHook {
        request_id: duplicate.id.clone(),
        active_lock_reached: Notify::new(),
        active_lock_release: Notify::new(),
    });
    *DUPLICATE_ADMISSION_TEST_HOOK.lock().await = Some(hook.clone());

    let duplicate_manager = manager.clone();
    let duplicate_task = tokio::spawn(async move { duplicate_manager.submit_heal_request_with_receipt(duplicate).await });
    tokio::time::timeout(Duration::from_secs(1), hook.active_lock_reached.notified())
        .await
        .expect("duplicate admission should reach the active lock hook");

    let transition_manager = manager.clone();
    let transition_storage = storage.clone();
    let (attempting_active_tx, attempting_active_rx) = tokio::sync::oneshot::channel();
    let (active_acquired_tx, mut active_acquired_rx) = tokio::sync::oneshot::channel();
    let transition = tokio::spawn(async move {
        let _ = attempting_active_tx.send(());
        let mut active = transition_manager.active_heals.lock().await;
        let _ = active_acquired_tx.send(());
        let mut queue = transition_manager.heal_queue.lock().await;
        let request = queue.pop_next().expect("original request should remain queued");
        let task = Arc::new(HealTask::from_request(request, transition_storage));
        active.insert(task.id.clone(), task);
    });
    tokio::time::timeout(Duration::from_secs(1), attempting_active_rx)
        .await
        .expect("transition should attempt the active lock")
        .expect("transition attempt signal should be delivered");
    assert!(matches!(
        active_acquired_rx.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));

    hook.active_lock_release.notify_one();
    let receipt = tokio::time::timeout(Duration::from_secs(1), duplicate_task)
        .await
        .expect("duplicate admission should not hang")
        .expect("duplicate task should join")
        .expect("duplicate admission should succeed");
    tokio::time::timeout(Duration::from_secs(1), transition)
        .await
        .expect("queue to active transition should not hang")
        .expect("queue to active transition should join");
    *DUPLICATE_ADMISSION_TEST_HOOK.lock().await = None;

    assert_eq!(receipt.result, HealAdmissionResult::Merged);
    assert_eq!(receipt.task_id, original_id);
    assert_eq!(manager.get_queue_length().await, 0);
    assert_eq!(manager.get_active_task_count().await, 1);
}

#[tokio::test]
async fn test_submit_heal_request_returns_merged_for_active_duplicate() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage.clone(), None);
    let active_request = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    let active_task = Arc::new(HealTask::from_request(active_request, storage));
    manager.active_heals.lock().await.insert(active_task.id.clone(), active_task);

    let duplicate_request = HealRequest::object("bucket".to_string(), "object".to_string(), None);

    assert_eq!(
        manager
            .submit_heal_request(duplicate_request)
            .await
            .expect("active duplicate should produce admission result"),
        HealAdmissionResult::Merged
    );
    assert_eq!(manager.get_queue_length().await, 0);
}

#[tokio::test]
async fn partial_write_mrf_does_not_attach_to_running_snapshot() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage.clone(), None);
    let original = HealRequest::object("partial-bucket".to_owned(), "object".to_owned(), None);
    let task = Arc::new(HealTask::from_request(original, storage));
    manager.active_heals.lock().await.insert(task.id.clone(), task.clone());
    let result = manager
        .submit_mrf_heal_request_with_receipt(
            HealRequest::object("partial-bucket".to_owned(), "object".to_owned(), None),
            Arc::from("partial-bucket"),
            Arc::from("object"),
            None,
        )
        .await
        .expect("partial-write duplicate should return an admission decision");
    assert_eq!(result.result, HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning));
    assert!(
        lock_mrf_repair_notice_targets(&manager.mrf_repair_notice_targets)
            .get(&task.id)
            .is_none(),
        "a repair that already started cannot prove a later write"
    );
    manager.active_heals.lock().await.clear();
    let queued = HealRequest::object("partial-bucket".to_owned(), "object".to_owned(), None);
    let queued_id = queued.id.clone();
    manager.submit_heal_request(queued).await.expect("fresh task should queue");
    let result = manager
        .submit_mrf_heal_request_with_receipt(
            HealRequest::object("partial-bucket".to_owned(), "object".to_owned(), None),
            Arc::from("partial-bucket"),
            Arc::from("object"),
            None,
        )
        .await
        .expect("queued duplicate should return a decision");
    assert_eq!(result.result, HealAdmissionResult::Merged);
    assert_eq!(result.task_id, queued_id);
    assert_eq!(lock_mrf_repair_notice_targets(&manager.mrf_repair_notice_targets)[&queued_id].len(), 1);
}

#[tokio::test]
async fn test_active_duplicate_token_can_query_and_cancel_original_task() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage.clone(), None);
    let active_request = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    let active_task = Arc::new(HealTask::from_request(active_request, storage));
    let active_task_id = active_task.id.clone();
    manager.active_heals.lock().await.insert(active_task_id.clone(), active_task);

    let duplicate_request = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    let duplicate_task_id = duplicate_request.id.clone();

    assert_eq!(
        manager
            .submit_heal_request(duplicate_request)
            .await
            .expect("active duplicate should produce admission result"),
        HealAdmissionResult::Merged
    );
    assert_eq!(
        manager
            .get_task_status_for_path("bucket/object", &duplicate_task_id)
            .await
            .expect("duplicate token should query merged active task"),
        HealTaskStatus::Pending
    );

    manager
        .cancel_task(&duplicate_task_id)
        .await
        .expect("duplicate token should cancel merged active task");

    assert!(manager.active_heals.lock().await.get(&active_task_id).is_none());
    assert_eq!(
        manager
            .get_task_status(&active_task_id)
            .await
            .expect("cancelled task remains queryable"),
        HealTaskStatus::Cancelled
    );
}

#[tokio::test]
async fn local_automatic_query_preserves_source_path_token_and_state() {
    use crate::heal::channel::HealChannelProcessor;
    use crate::heal::outcome::{
        HealExecutionOutcome, HealObjectDisposition, HealObjectIdentity, HealObjectKind, HealObjectOutcome, HealTaskOutcome,
        HealTraversalCoverage,
    };

    for source in [
        HealRequestSource::Scanner,
        HealRequestSource::Mrf,
        HealRequestSource::AutoHeal,
        HealRequestSource::ReadRepair,
        HealRequestSource::Admin,
        HealRequestSource::Internal,
    ] {
        for state in ["queued", "active", "retrying", "completed", "displaced"] {
            let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
            let manager = Arc::new(HealManager::new_without_root_recovery_for_test(storage.clone(), None));
            let mut request = HealRequest::object("bucket".to_string(), "object".to_string(), None);
            request.source = source;
            let token = request.id.clone();
            let task = Arc::new(HealTask::from_request(request.clone(), storage));
            let mut snapshot = CompletedHealStatus::snapshot(&task, HealTaskStatus::Completed).await;
            assert_eq!(snapshot.source, source, "completion must retain actual task source");
            let mut outcome = HealTaskOutcome::default();
            outcome.execution = HealExecutionOutcome::Completed;
            outcome.coverage = HealTraversalCoverage::Complete;
            outcome.record(HealObjectOutcome {
                identity: HealObjectIdentity {
                    kind: HealObjectKind::Object,
                    bucket: "bucket".to_string(),
                    object: "object".to_string(),
                    version_id: None,
                    bucket_incarnation_id: Some(uuid::Uuid::nil()),
                    pool_index: Some(0),
                    set_index: Some(0),
                },
                disposition: HealObjectDisposition::VerifiedHealthy,
                detail: None,
                deep_check_observed: false,
                quorum_selected_data_dir: None,
            });
            snapshot.outcome = Some(Arc::new(outcome));
            snapshot.seqed_items = vec![(
                3,
                HealResultItem {
                    bucket: "bucket".to_string(),
                    object: "object".to_string(),
                    ..Default::default()
                },
            )];
            snapshot.min_seq = 3;
            snapshot.next_seq = 4;
            let expected_status = match state {
                "queued" => {
                    manager.heal_queue.lock().await.push(request.clone());
                    HealTaskStatus::Pending
                }
                "active" => {
                    manager.active_heals.lock().await.insert(token.clone(), task);
                    HealTaskStatus::Pending
                }
                "retrying" => {
                    manager.retrying_heals.lock().await.insert(
                        token.clone(),
                        RetryingHeal {
                            request: request.clone(),
                            error: "transient".to_string(),
                            cancel_token: CancellationToken::new(),
                        },
                    );
                    HealTaskStatus::Retrying {
                        error: "transient".to_string(),
                        retry_attempt: request.retry_attempts,
                    }
                }
                "completed" => {
                    manager.completed_heals.lock().await.insert(token.clone(), Arc::new(snapshot));
                    HealTaskStatus::Completed
                }
                "displaced" => {
                    let terminal = record_displaced_terminal(&manager.displaced_terminals, &request);
                    terminal.status.clone()
                }
                _ => unreachable!("fixed test states"),
            };
            let automatic = !matches!(source, HealRequestSource::Admin | HealRequestSource::Internal);
            let exact = manager
                .local_automatic_object_report(&token, "bucket", "object")
                .await
                .expect("exact target");
            assert_eq!(exact.is_some(), automatic, "{state} {source:?}");
            for (bucket, object) in [
                ("bucket", "/"),
                ("bucket", "object/"),
                ("bucket", "/object"),
                ("other", "object"),
            ] {
                assert!(
                    manager
                        .local_automatic_object_report(&token, bucket, object)
                        .await
                        .expect("mismatch")
                        .is_none(),
                    "{state} {source:?} {bucket}/{object}"
                );
            }
            let report = manager
                .get_local_automatic_task_report("bucket/object", &token, Some(2))
                .await
                .expect("local source lookup");
            assert_eq!(report.is_some(), automatic, "source={source:?} state={state}");
            if let Some(report) = report {
                assert_eq!(report.status, expected_status);
                if state == "completed" {
                    let outcome = report.outcome.as_ref().expect("retained structured outcome");
                    assert_eq!(outcome.objects.len(), 1);
                    assert_eq!(outcome.objects[0].identity.object, "object");
                    assert_eq!(outcome.objects[0].identity.pool_index, Some(0));
                    assert_eq!(outcome.objects[0].identity.set_index, Some(0));
                    assert_eq!(outcome.objects[0].disposition, HealObjectDisposition::VerifiedHealthy);
                    assert_eq!(report.min_seq, 3);
                    assert_eq!(report.next_seq, 4);
                    assert_eq!(report.result_items.len(), 1);
                    assert_eq!(report.result_items[0].object, "object");
                }
                let processor = HealChannelProcessor::new(manager.clone());
                let local = processor
                    .execute_local_automatic_query("bucket/object", &token, Some(2))
                    .await
                    .expect("local response")
                    .expect("automatic task response");
                let direct = processor
                    .execute_query_request_since("bucket/object".to_string(), token.clone(), Some(2))
                    .await
                    .expect("original query response");
                assert!(local.success);
                assert_eq!(local.request_id, direct.request_id);
                assert_eq!(local.data, direct.data, "same report encoding and cursor contract");
                assert_eq!(local.error, direct.error);
                let coordinator = Arc::new(HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None));
                let missing = HealChannelProcessor::new(coordinator)
                    .execute_query_request("bucket/object".to_string(), token.clone())
                    .await
                    .expect("coordinator query");
                let body: serde_json::Value =
                    serde_json::from_slice(missing.data.as_deref().expect("coordinator response")).expect("coordinator JSON");
                assert_eq!(body["summary"], "notFound", "a remote manager does not own the automatic task");
                if state == "completed" {
                    let completed = manager
                        .completed_heals
                        .lock()
                        .await
                        .get(&token)
                        .cloned()
                        .expect("original completion");
                    manager
                        .completed_heals
                        .lock()
                        .await
                        .insert("retired-alias".to_string(), completed);
                    assert!(
                        manager
                            .get_local_automatic_task_report("bucket/object", "retired-alias", None)
                            .await
                            .expect("retired alias lookup")
                            .is_none()
                    );
                }
            }
            assert!(
                manager
                    .get_local_automatic_task_report("bucket/other", &token, None)
                    .await
                    .expect("wrong path lookup")
                    .is_none()
            );
            assert!(
                manager
                    .get_local_automatic_task_report("bucket/object", "unknown", None)
                    .await
                    .expect("unknown token lookup")
                    .is_none()
            );
            manager.insert_task_alias("admin-alias", &token).await;
            assert!(
                manager
                    .get_local_automatic_task_report("bucket/object", "admin-alias", None)
                    .await
                    .expect("alias lookup")
                    .is_none()
            );
        }
    }
}

#[tokio::test]
async fn test_queued_duplicate_token_can_query_and_cancel_original_request() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);
    let original_request = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    let original_task_id = original_request.id.clone();
    let duplicate_request = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    let duplicate_task_id = duplicate_request.id.clone();

    assert_eq!(
        manager
            .submit_heal_request(original_request)
            .await
            .expect("original request should be accepted"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(duplicate_request)
            .await
            .expect("queued duplicate should produce admission result"),
        HealAdmissionResult::Merged
    );
    assert_eq!(
        manager
            .get_task_status_for_path("bucket/object", &duplicate_task_id)
            .await
            .expect("duplicate token should query merged queued task"),
        HealTaskStatus::Pending
    );

    manager
        .cancel_task(&duplicate_task_id)
        .await
        .expect("duplicate token should cancel merged queued request");

    assert!(matches!(
        manager.get_task_status(&original_task_id).await,
        Err(Error::TaskNotFound { .. })
    ));
}

#[test]
fn test_retry_request_for_recoverable_lock_timeout() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let task = HealTask::from_request(HealRequest::object("bucket".to_string(), "object".to_string(), None), storage);
    let result = Err(Error::TaskExecutionFailed {
        message: "Failed to heal object bucket/object: Lock acquisition timeout".to_string(),
    });

    let (retry_request, retry_delay, retry_error) =
        retry_request_for_result(&task, &result).expect("lock timeout should be retryable");

    assert_eq!(retry_request.id, task.id);
    assert_eq!(retry_request.retry_attempts, 1);
    assert_eq!(retry_request.priority, task.priority);
    assert!(retry_delay > Duration::ZERO);
    assert!(retry_error.contains("Lock acquisition timeout"));
}

#[cfg(unix)]
#[tokio::test]
async fn contended_healing_marker_cas_retains_bounded_task_retries() {
    let temp = TempDir::new().expect("marker contention directory");
    let disk = make_manager_resume_disk(&temp, "marker-contention").await;
    let metadata = temp.path().join("marker-contention").join(super::super::RUSTFS_META_BUCKET);
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(metadata.join(".rustfs-cas.lock"))
        .expect("marker CAS lock should open");
    lock.lock().expect("fixture should own the marker CAS lock");
    let result = super::super::apply_healing_markers_to_targets(vec![disk.clone()], Some("owner"), None, false).await;
    assert!(
        matches!(&result, Err(Error::Disk(DiskError::Io(error))) if error.kind() == std::io::ErrorKind::WouldBlock),
        "the real contended marker CAS must return WouldBlock: {result:?}"
    );
    assert!(
        !metadata.join(super::super::HEALING_MARKER_PATH).exists(),
        "lock contention must not publish a healing marker"
    );

    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            timeout: Some(Duration::from_secs(60)),
            ..HealOptions::default()
        },
        HealPriority::Low,
    );
    request.source = HealRequestSource::AutoHeal;
    let original = request.clone();
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    for attempt in 1..=MAX_RECOVERABLE_HEAL_RETRIES {
        let task = HealTask::from_request(request, storage.clone());
        let (retry, delay, _) = retry_request_for_result_with_budget(&task, &result)
            .await
            .expect("marker CAS contention should retain the existing task retry budget");
        assert_eq!(retry.id, original.id);
        assert_eq!(retry.heal_type, original.heal_type);
        assert_eq!(retry.source, original.source);
        assert_eq!(retry.options.timeout, original.options.timeout);
        assert_eq!(retry.retry_attempts, attempt);
        assert!(delay > Duration::ZERO);
        request = retry;
    }
    let exhausted = HealTask::from_request(request, storage);
    assert!(retry_request_for_result_with_budget(&exhausted, &result).await.is_none());

    drop(lock);
    super::super::apply_healing_markers_to_targets(vec![disk], Some("owner"), None, false)
        .await
        .expect("the marker CAS should succeed once contention ends");
    assert_eq!(
        std::fs::read(metadata.join(super::super::HEALING_MARKER_PATH)).expect("published marker should be readable"),
        b"owner"
    );
}

#[tokio::test]
async fn automatic_replacement_grace_waits_preserve_request_retry_budget() {
    let now = SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("test clock should follow the epoch")
        .as_secs();
    let retry_not_before = now + 3600;
    let result = Err(Error::DanglingDeleteDeferred { retry_not_before });
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );
    request.source = HealRequestSource::AutoHeal;
    request.heal_endpoints = vec!["replacement-a".to_string()];
    request.retry_attempts = 1;
    let original = request.clone();
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);

    for _ in 0..MAX_RECOVERABLE_HEAL_RETRIES * 3 {
        let task = HealTask::from_request(request, storage.clone());
        let (retry, delay, _) = retry_request_for_result_with_budget(&task, &result)
            .await
            .expect("legal grace waiting must survive more passes than the failure retry limit");
        assert_eq!(retry.retry_attempts, original.retry_attempts);
        assert_eq!(retry.id, original.id);
        assert_eq!(retry.heal_type, original.heal_type);
        assert_eq!(retry.source, original.source);
        assert_eq!(retry.heal_endpoints, original.heal_endpoints);
        assert!(
            delay > MAX_RECOVERABLE_HEAL_RETRY_DELAY,
            "grace waiting must respect the storage deadline"
        );
        assert!(delay <= Duration::from_secs(3600));
        request = retry;
    }

    let ordinary_failure = Err(Error::transient_skip("replacement quorum is unavailable"));
    for attempt in original.retry_attempts + 1..=MAX_RECOVERABLE_HEAL_RETRIES {
        let task = HealTask::from_request(request, storage.clone());
        let (retry, _, _) = retry_request_for_result_with_budget(&task, &ordinary_failure)
            .await
            .expect("a genuine failure should still consume the remaining retry budget");
        assert_eq!(retry.retry_attempts, attempt);
        request = retry;
    }
    let task = HealTask::from_request(request, storage);
    assert!(retry_request_for_result_with_budget(&task, &ordinary_failure).await.is_none());
}

#[test]
fn automatic_replacement_grace_uses_absolute_deadline_and_keeps_task_scope() {
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );
    request.source = HealRequestSource::AutoHeal;
    request.heal_endpoints = vec!["replacement-a".to_string()];
    request.retry_attempts = MAX_RECOVERABLE_HEAL_RETRIES;
    let expired = Err(Error::DanglingDeleteDeferred { retry_not_before: 1 });
    let task = HealTask::from_request(request.clone(), Arc::new(MockStorage));
    let (retry, delay, _) = retry_request_for_result(&task, &expired)
        .expect("an elapsed storage deadline can requeue the typed in-budget generation immediately");
    assert_eq!(delay, Duration::ZERO);
    assert_eq!(retry.retry_attempts, request.retry_attempts);

    let unrepresentable = Err(Error::DanglingDeleteDeferred {
        retry_not_before: u64::MAX,
    });
    assert!(
        retry_request_for_result(&task, &unrepresentable).is_none(),
        "an unrepresentable persisted deadline must never reach the scheduler timer"
    );

    request.heal_endpoints.clear();
    let task = HealTask::from_request(request.clone(), Arc::new(MockStorage));
    assert!(
        retry_request_for_result(&task, &expired).is_none(),
        "ordinary set healing must retain its retry cap"
    );
    request.heal_endpoints = vec!["replacement-a".to_string()];
    request.source = HealRequestSource::Admin;
    let task = HealTask::from_request(request, Arc::new(MockStorage));
    assert!(
        retry_request_for_result(&task, &expired).is_none(),
        "admin healing must retain its retry cap"
    );
}

#[tokio::test]
async fn automatic_replacement_grace_wait_excludes_execution_timeout_budget() {
    let now = SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("test clock should follow the epoch")
        .as_secs();
    let result = Err(Error::DanglingDeleteDeferred {
        retry_not_before: now + 3600,
    });
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket".to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            timeout: Some(Duration::from_secs(rustfs_config::DEFAULT_HEAL_TASK_TIMEOUT_SECS)),
            ..HealOptions::default()
        },
        HealPriority::Low,
    );
    request.source = HealRequestSource::AutoHeal;
    request.heal_endpoints = vec!["replacement-a".to_string()];
    let task = HealTask::from_request(request, Arc::new(MockStorage));
    task.set_execution_elapsed_for_test(Duration::from_secs(30)).await;

    let (retry, delay, _) = retry_request_for_result_with_budget(&task, &result)
        .await
        .expect("a grace wait longer than the execution timeout must remain schedulable");
    let remaining = retry.options.timeout.expect("execution timeout must remain configured");
    assert!(remaining > Duration::from_secs(269));
    assert!(remaining <= Duration::from_secs(270));
    assert!(delay > remaining, "the storage wait must not be deducted from the execution budget");

    let waiting_task = HealTask::from_request(retry, Arc::new(MockStorage));
    let (next_retry, _, _) = retry_request_for_result_with_budget(&waiting_task, &result)
        .await
        .expect("an unstarted retry must retain its unused execution timeout");
    assert_eq!(next_retry.options.timeout, Some(remaining));
    assert_eq!(next_retry.retry_attempts, 0);
}

#[test]
fn automatic_replacement_grace_admission_rechecks_deadline_after_queue_pressure() {
    let original_grace_delay = Duration::from_secs(3600);
    let queue_backoff = recoverable_heal_retry_delay(0);
    assert_eq!(
        retry_admission_delay(Some(3700), original_grace_delay, Duration::ZERO, 100),
        Some(original_grace_delay),
        "the first admission must wait until the storage deadline"
    );
    assert_eq!(
        retry_admission_delay(Some(3700), original_grace_delay, Duration::ZERO, 3700),
        Some(Duration::ZERO),
        "the first admission may proceed as soon as the deadline expires"
    );
    for now in [3700, 3800, 7200] {
        assert_eq!(
            retry_admission_delay(Some(3700), original_grace_delay, queue_backoff, now),
            Some(queue_backoff),
            "a full or dropped queue admission must not repeat the hour-long grace wait"
        );
    }
    assert_eq!(
        retry_admission_delay(Some(3700), original_grace_delay, queue_backoff, 3690),
        Some(Duration::from_secs(10)),
        "a clock rollback must restore the wait for the absolute storage deadline"
    );
    assert_eq!(
        retry_admission_delay(None, Duration::from_secs(8), queue_backoff, 7200),
        Some(Duration::from_secs(8)),
        "ordinary failure retries must retain their original admission backoff"
    );
    assert!(retry_admission_delay(Some(u64::MAX), original_grace_delay, queue_backoff, 100).is_none());
}

#[tokio::test]
async fn retry_request_for_result_preserves_remaining_timeout_budget() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let mut request = HealRequest::object("retry-transition".to_string(), "object".to_string(), None);
    request.options.timeout = Some(Duration::from_secs(60));
    let task = HealTask::from_request(request, storage);
    let result = task.execute().await;

    let (retry_request, _, _) = retry_request_for_result_with_budget(&task, &result)
        .await
        .expect("read quorum failure should retain the unused timeout budget");
    let remaining = retry_request
        .options
        .timeout
        .expect("configured timeout should remain present");
    assert!(remaining < Duration::from_secs(60));
    assert!(remaining > Duration::from_secs(59));
}

#[test]
fn test_retry_request_for_incomplete_heal_rename() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let task = HealTask::from_request(HealRequest::object("bucket".to_string(), "object".to_string(), None), storage);
    let result = Err(Error::TaskExecutionFailed {
        message: "Failed to heal object bucket/object: heal rename incomplete: 1 of 2 targets committed".to_string(),
    });

    let (retry_request, retry_delay, retry_error) =
        retry_request_for_result(&task, &result).expect("incomplete target rename should be retryable");

    assert_eq!(retry_request.id, task.id);
    assert_eq!(retry_request.retry_attempts, 1);
    assert!(retry_delay > Duration::ZERO);
    assert!(retry_error.contains("heal rename incomplete"));
}

#[test]
fn test_retry_request_for_typed_read_quorum_error() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let task = HealTask::from_request(HealRequest::object("bucket".to_string(), "object".to_string(), None), storage);
    let result = Err(Error::Storage(EcstoreError::InsufficientReadQuorum(
        "bucket".to_string(),
        "object".to_string(),
    )));

    let (retry_request, retry_delay, retry_error) =
        retry_request_for_result(&task, &result).expect("typed read quorum should be retryable");

    assert_eq!(retry_request.id, task.id);
    assert_eq!(retry_request.retry_attempts, 1);
    assert!(retry_delay > Duration::ZERO);
    assert!(retry_error.contains("Storage resources are insufficient"));
}

#[test]
fn test_retry_request_for_durable_replacement_retry_signal() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let task = HealTask::from_request(
        HealRequest::new(
            HealType::ErasureSet {
                buckets: vec!["bucket".to_string()],
                set_disk_id: "pool_0_set_0".to_string(),
            },
            HealOptions::default(),
            HealPriority::Low,
        ),
        storage,
    );
    let result = Err(Error::transient_skip("Replacement erasure set heal incomplete; retry scheduled"));

    let (retry_request, retry_delay, retry_error) =
        retry_request_for_result(&task, &result).expect("typed replacement retry signal must be scheduled");

    assert_eq!(retry_request.id, task.id);
    assert_eq!(retry_request.retry_attempts, 1);
    assert!(retry_delay > Duration::ZERO);
    assert!(retry_error.contains("Replacement erasure set heal incomplete"));
}

#[test]
fn durable_replacement_recovery_re_admits_only_the_matching_generation() {
    let task_id = "replacement-generation";
    let mut state = crate::heal::resume::ResumeState::new(
        task_id.to_string(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
    );
    state.replacement_generation = Some(task_id.to_string());
    state.replacement_phase = ReplacementPhase::Intent;
    state.replacement_targets = vec!["replacement-a".to_string()];
    assert!(durable_replacement_recovery_is_due(&state, task_id));

    for phase in [ReplacementPhase::OwnershipPending, ReplacementPhase::HandoffPending] {
        state.replacement_phase = phase;
        assert!(durable_replacement_recovery_is_due(&state, task_id));
    }
    state.retry_count = state.max_retries;
    assert!(
        durable_replacement_reserves_targets(&state),
        "an exhausted generation must prevent fresh admission"
    );
    assert!(
        !durable_replacement_recovery_is_due(&state, task_id),
        "periodic recovery must preserve the exhausted budget"
    );

    state.completed = true;
    state.retry_count = 0;
    state.replacement_phase = ReplacementPhase::Verified;
    assert!(
        durable_replacement_recovery_is_due(&state, task_id),
        "verified terminal cleanup must be re-admitted without re-running recovery"
    );

    state.replacement_phase = ReplacementPhase::CleanupPending;
    assert!(
        durable_replacement_recovery_is_due(&state, task_id),
        "cleanup-pending terminal cleanup must be periodically re-admitted"
    );

    state.completed = false;
    state.replacement_generation = Some("another-generation".to_string());
    assert!(
        !durable_replacement_recovery_is_due(&state, task_id),
        "a task must not adopt another generation's durable intent"
    );

    state.replacement_generation = Some(task_id.to_string());
    state.replacement_targets.clear();
    assert!(
        !durable_replacement_recovery_is_due(&state, task_id),
        "a durable retry without a target is not safe to re-admit"
    );

    state.replacement_targets = vec!["replacement-a".to_string()];
    state.replacement_phase = ReplacementPhase::Verified;
    assert!(
        !durable_replacement_recovery_is_due(&state, task_id),
        "a task must not adopt another generation's terminal cleanup"
    );
}

#[test]
fn durable_replacement_grace_waiting_preserves_reservation_until_deadline() {
    let task_id = "grace-generation";
    let mut state = ResumeState::new(
        task_id.to_string(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
    );
    state.replacement_generation = Some(task_id.to_string());
    state.replacement_phase = ReplacementPhase::Rebuilding;
    state.replacement_targets = vec!["replacement-a".to_string()];
    state.dangling_delete_retry_not_before = Some(200);

    for now in [100, 150, 199] {
        assert!(
            durable_replacement_recovery_is_waiting_for_grace(&state, task_id, now),
            "scan and startup replay must defer this original generation before the deadline"
        );
        assert!(
            durable_replacement_reserves_targets(&state),
            "waiting must prevent competing replacement admission"
        );
        assert!(
            durable_replacement_recovery_is_due(&state, task_id),
            "legal waiting must remain eligible rather than blocked"
        );
    }
    for now in [200, 201] {
        assert!(!durable_replacement_recovery_is_waiting_for_grace(&state, task_id, now));
        assert!(
            durable_replacement_recovery_is_due(&state, task_id),
            "the same generation must resume when its deadline expires"
        );
    }

    state.retry_count = state.max_retries;
    assert!(durable_replacement_reserves_targets(&state));
    assert!(
        !durable_replacement_recovery_is_waiting_for_grace(&state, task_id, 100),
        "a stale deadline must not hide a genuinely exhausted generation"
    );
    assert!(!durable_replacement_recovery_is_due(&state, task_id));

    state.completed = true;
    state.replacement_phase = ReplacementPhase::CleanupPending;
    assert!(durable_replacement_recovery_is_due(&state, task_id));
    assert!(
        !durable_replacement_recovery_is_waiting_for_grace(&state, task_id, 100),
        "verified marker cleanup must not be postponed by a stale storage deadline"
    );
    assert!(!durable_replacement_recovery_is_waiting_for_grace(&state, "other-generation", 100));
}

#[test]
fn replacement_target_reservation_ends_only_after_an_explicit_transfer() {
    let mut state = ResumeState::new(
        Uuid::new_v4().to_string(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        Vec::new(),
    );
    state.replacement_generation = Some(state.task_id.clone());
    state.replacement_targets = vec!["replacement-a".to_string()];
    state.replacement_phase = ReplacementPhase::Abandoned;
    assert!(
        durable_replacement_reserves_targets(&state),
        "an unlinked orphan still owns a responsibility"
    );
    state.replacement_legacy_successor = Some(Uuid::new_v4().to_string());
    assert!(
        !durable_replacement_reserves_targets(&state),
        "an approved migration has transferred responsibility"
    );
}

#[test]
fn replacement_recovery_blocker_is_generation_scoped() {
    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    let conflicted = Uuid::new_v4().to_string();
    let sibling = Uuid::new_v4().to_string();

    manager.block_replacement_recovery_generation_for_test(&conflicted, "pool_0_set_0", "durable copies diverge", true);

    assert!(manager.replacement_recovery_generation_is_blocked(&conflicted));
    assert!(
        !manager.replacement_recovery_generation_is_blocked(&sibling),
        "a sibling generation of the same set is not blocked"
    );
    assert!(manager.replacement_recovery_set_has_reserving_block("pool_0_set_0"));
    assert!(!manager.replacement_recovery_set_has_reserving_block("pool_0_set_1"));
    let blocks = manager.replacement_recovery_blocks();
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0].task_id, conflicted);
    assert_eq!(blocks[0].set_disk_id, "pool_0_set_0");
    assert_eq!(blocks[0].reason, "durable copies diverge");
    assert!(blocks[0].reserves_targets);
    assert!(blocks[0].blocked_since > 0);
    assert_eq!(blocks[0].blocked_since, blocks[0].last_observed);

    // A refreshed block keeps its first observation and follows the latest reason.
    manager.block_replacement_recovery_generation_for_test(&conflicted, "pool_0_set_0", "retired", false);
    let refreshed = manager.replacement_recovery_blocks();
    assert_eq!(refreshed[0].reason, "retired");
    assert!(!refreshed[0].reserves_targets);
    assert_eq!(refreshed[0].blocked_since, blocks[0].blocked_since);
    assert!(
        !manager.replacement_recovery_set_has_reserving_block("pool_0_set_0"),
        "a released block no longer defers fresh admission for the set"
    );
}

#[test]
fn legacy_ambiguous_delete_residue_is_not_a_retryable_heal_error() {
    // rustfs/rustfs#8608: the residue is deterministic; it must not be retried
    // as request-rate pressure.
    let error = Error::Storage(EcstoreError::DeleteRecoveryLegacyAmbiguous);
    assert!(!error.is_recoverable_heal());
    assert!(Error::Storage(EcstoreError::SlowDown).is_recoverable_heal());
}

#[test]
fn replacement_recovery_blocks_only_confirmed_conflicts() {
    assert!(crate::heal::resume::replacement_recovery_error_requires_block(
        &Error::TaskExecutionFailed {
            message: "replacement recovery conflict: proof mismatch".to_string(),
        }
    ));
    assert!(crate::heal::resume::replacement_recovery_error_requires_block(
        &Error::TaskExecutionFailed {
            message: "replacement recovery corruption: malformed legacy intent".to_string(),
        }
    ));
    assert!(crate::heal::resume::replacement_recovery_error_requires_block(
        &Error::ReplacementGenerationConflict {
            task_id: "generation-a".to_string(),
            reason: "divergent durable copies".to_string(),
        }
    ));
    assert!(!crate::heal::resume::replacement_recovery_error_requires_block(&Error::Disk(
        DiskError::Timeout
    )));
    assert!(!crate::heal::resume::replacement_recovery_error_requires_block(
        &Error::TaskExecutionFailed {
            message: "Failed to list replacement recovery records: temporary I/O error".to_string(),
        }
    ));
}

#[test]
fn replacement_recovery_discovery_unformatted_is_quiet_only_for_deferred_endpoint() {
    let error = Error::Disk(DiskError::UnformattedDisk);
    let deferred = HashSet::from(["endpoint-a".to_string()]);

    assert!(replacement_discovery_error_is_expected_for_deferred_endpoint(
        &error,
        "endpoint-a",
        &deferred
    ));
    assert!(!replacement_discovery_error_is_expected_for_deferred_endpoint(
        &error,
        "endpoint-b",
        &deferred
    ));
    assert!(!replacement_discovery_error_is_expected_for_deferred_endpoint(
        &Error::Disk(DiskError::Timeout),
        "endpoint-a",
        &deferred
    ));
}

#[tokio::test]
async fn scheduler_completes_cleanup_pending_recovery_from_manager_anchor() {
    let temp = TempDir::new().expect("temporary manager recovery directory should be created");
    let anchor = make_manager_resume_disk(&temp, "anchor").await;
    let task_id = ResumeUtils::generate_task_id();
    let target = "replacement-a".to_string();
    let identity = ReplacementTargetIdentity {
        endpoint: target.clone(),
        canonical_path: "/replacement/replacement-a".to_string(),
        physical_device_ids: vec!["replacement-a".to_string()],
        filesystem_identity: "identity-replacement-a".to_string(),
    };
    let resume_manager = ResumeManager::new_replacement_intent(
        anchor.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket-a".to_string()],
        vec![target.clone()],
        vec![identity],
    )
    .await
    .expect("cleanup-pending replacement state should persist on the survivor anchor");
    resume_manager
        .mark_replacement_completed_and_verified()
        .await
        .expect("completion proof should persist before cleanup");
    resume_manager
        .mark_replacement_cleanup_pending()
        .await
        .expect("cleanup-pending state should persist before restart");
    CheckpointManager::new(anchor.clone(), task_id.clone())
        .await
        .expect("checkpoint fixture should persist");

    let (hook, _hook_guard) = ManagerRecoveryTestHook::install(anchor.clone());
    let storage = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage.clone(), None);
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
    assert_eq!(
        manager
            .submit_heal_request(request)
            .await
            .expect("durable recovery request should be admitted"),
        HealAdmissionResult::Accepted
    );
    manager
        .replacement_recovery_anchors
        .lock()
        .expect("replacement recovery anchor lock should not poison")
        .insert(task_id.clone(), anchor.endpoint().to_string());

    process_manager_queue_once(&manager).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let resume_removed = !ResumeManager::has_resume_state(&anchor, &task_id).await;
            let checkpoint_removed = !CheckpointManager::has_checkpoint(&anchor, &task_id).await;
            let anchor_removed = !manager
                .replacement_recovery_anchors
                .lock()
                .expect("replacement recovery anchor lock should not poison")
                .contains_key(&task_id);
            if resume_removed && checkpoint_removed && anchor_removed {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cleanup-pending recovery should finish through the manager scheduler");

    assert!(
        !*hook.listed.lock().expect("manager recovery listed lock should not poison"),
        "cleanup-pending recovery must not list buckets or restart object healing"
    );
    assert_eq!(
        *hook
            .global_format_calls
            .lock()
            .expect("manager recovery global format call lock should not poison"),
        0
    );
    assert_eq!(
        *hook
            .replacement_format_calls
            .lock()
            .expect("manager recovery replacement format call lock should not poison"),
        0,
        "manager-resumed terminal cleanup must not format replacement targets"
    );
    assert_eq!(
        *hook
            .bucket_heal_calls
            .lock()
            .expect("manager recovery bucket call lock should not poison"),
        0
    );
    assert_eq!(
        *hook
            .heal_object_calls
            .lock()
            .expect("manager recovery object call lock should not poison"),
        0
    );
}

#[test]
fn test_retry_request_for_scoped_slowdown_preserves_scope() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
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
        storage,
    );
    let result = Err(Error::Storage(EcstoreError::SlowDown));

    let (retry_request, retry_delay, _) = retry_request_for_result(&task, &result).expect("SlowDown should defer scoped heal");

    assert_eq!(retry_request.options.pool_index, Some(0));
    assert_eq!(retry_request.options.set_index, Some(1));
    assert_eq!(retry_request.retry_attempts, 1);
    assert!(retry_delay > Duration::ZERO);
}

#[test]
fn test_retry_request_for_typed_not_found_error_is_not_retryable() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let task = HealTask::from_request(HealRequest::object("bucket".to_string(), "object".to_string(), None), storage);
    let result = Err(Error::Storage(EcstoreError::ObjectNotFound("bucket".to_string(), "object".to_string())));

    assert!(retry_request_for_result(&task, &result).is_none());
}

#[test]
fn test_retry_request_for_recoverable_error_stops_at_limit() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let mut request = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    request.retry_attempts = MAX_RECOVERABLE_HEAL_RETRIES;
    let task = HealTask::from_request(request, storage);
    let result = Err(Error::TaskExecutionFailed {
        message: "Remote lock RPC timed out".to_string(),
    });

    assert!(retry_request_for_result(&task, &result).is_none());
}

#[tokio::test]
async fn test_retry_request_rescans_batch_when_all_exhausted_objects_are_retryable() {
    for source_error in [
        Error::Disk(DiskError::FaultyDisk),
        Error::Disk(DiskError::FaultyRemoteDisk),
        Error::Storage(EcstoreError::SlowDown),
        Error::TaskExecutionFailed {
            message: "Lock acquisition timeout".to_string(),
        },
    ] {
        assert!(source_error.is_recoverable_heal());
        let first_error = source_error.to_string();
        let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
        let task = HealTask::from_request(HealRequest::bucket("bucket".to_string()), storage);
        let result = Err(task
            .record_batch_failure(BatchHealFailure {
                scope: "bucket:bucket".to_string(),
                failed: 1,
                retryable: 1,
                permanent: 0,
                first_object: "object".to_string(),
                first_error: first_error.clone(),
            })
            .await);

        let (retry_request, retry_delay, error) = retry_request_for_result_with_budget(&task, &result)
            .await
            .expect("all-retryable batch failure should rescan within the manager retry budget");

        assert_eq!(retry_request.id, task.id);
        assert_eq!(retry_request.retry_attempts, 1);
        assert!(retry_delay > Duration::ZERO);
        assert!(error.contains(&first_error));
    }
}

#[tokio::test]
async fn admin_exhausted_batches_do_not_restart_the_traversal() {
    for heal_type in [
        HealType::Bucket {
            bucket: "bucket".to_owned(),
        },
        HealType::Prefix {
            bucket: "bucket".to_owned(),
            prefix: "prefix/".to_owned(),
        },
        HealType::Cluster,
    ] {
        let mut request = HealRequest::new(heal_type, HealOptions::default(), HealPriority::Normal);
        request.source = HealRequestSource::Admin;
        let task = HealTask::from_request(request, Arc::new(MockStorage));
        let result = Err(task
            .record_batch_failure(BatchHealFailure {
                scope: "completed-admin-traversal".to_owned(),
                failed: 1,
                retryable: 1,
                permanent: 0,
                first_object: "exhausted-object".to_owned(),
                first_error: Error::Storage(EcstoreError::SlowDown).to_string(),
            })
            .await);
        assert!(
            retry_request_for_result_with_budget(&task, &result).await.is_none(),
            "the exhausted admin batch must retain its original object receipts"
        );
    }
}

#[tokio::test]
async fn test_retry_request_does_not_rescan_cancelled_or_timed_out_retryable_batch() {
    for terminal_error in [Error::TaskCancelled, Error::TaskTimeout] {
        let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
        let task = HealTask::from_request(HealRequest::bucket("bucket".to_string()), storage);
        let _ = task
            .record_batch_failure(BatchHealFailure {
                scope: "bucket:bucket".to_string(),
                failed: 1,
                retryable: 1,
                permanent: 0,
                first_object: "object".to_string(),
                first_error: Error::Disk(DiskError::FaultyDisk).to_string(),
            })
            .await;

        assert!(
            retry_request_for_result_with_budget(&task, &Err(terminal_error))
                .await
                .is_none()
        );
    }
}

#[tokio::test]
async fn test_retry_request_does_not_rescan_batch_with_permanent_failures() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let task = HealTask::from_request(HealRequest::bucket("bucket".to_string()), storage);
    let result = Err(task
        .record_batch_failure(BatchHealFailure {
            scope: "bucket:bucket".to_string(),
            failed: 2,
            retryable: 1,
            permanent: 1,
            first_object: "object-a".to_string(),
            first_error: "Lock acquisition timeout".to_string(),
        })
        .await);

    assert!(retry_request_for_result_with_budget(&task, &result).await.is_none());
}

#[test]
fn test_heal_type_matches_path_normalizes_prefix_trailing_slash() {
    let heal_type = HealType::Prefix {
        bucket: "bucket".to_string(),
        prefix: "logs/".to_string(),
    };

    assert!(heal_type_matches_path(&heal_type, "bucket"));
    assert!(heal_type_matches_path(&heal_type, "bucket/logs"));
    assert!(heal_type_matches_path(&heal_type, "bucket/logs/"));
}

#[test]
fn test_heal_type_matches_path_normalizes_object_trailing_slash() {
    let heal_type = HealType::Object {
        bucket: "bucket".to_string(),
        object: "object/".to_string(),
        version_id: None,
    };

    assert!(heal_type_matches_path(&heal_type, "bucket/object"));
    assert!(heal_type_matches_path(&heal_type, "bucket/object/"));
}

async fn insert_retrying_request(manager: &HealManager, request: HealRequest) -> CancellationToken {
    let task_id = request.id.clone();
    let cancel_token = CancellationToken::new();
    manager.retrying_heals.lock().await.insert(
        task_id.clone(),
        RetryingHeal {
            request: request.clone(),
            error: "Lock acquisition timeout".to_string(),
            cancel_token: cancel_token.clone(),
        },
    );
    manager.completed_heals.lock().await.insert(
        task_id,
        Arc::new(CompletedHealStatus {
            progress: None,
            outcome: None,
            source: request.source,
            task_id: request.id.clone(),
            retained_bytes: std::sync::OnceLock::new(),
            heal_type: request.heal_type,
            options: request.options.clone(),
            status: HealTaskStatus::Retrying {
                error: "Lock acquisition timeout".to_string(),
                retry_attempt: request.retry_attempts,
            },
            result_items_truncated: false,
            seqed_items: Vec::new(),
            next_seq: 0,
            min_seq: 0,
            completed_at: SystemTime::now(),
        }),
    );
    cancel_token
}

#[tokio::test]
async fn test_cancel_task_cancels_retrying_backoff() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);
    let mut request = HealRequest::bucket("bucket".to_string());
    request.retry_attempts = 1;
    let task_id = request.id.clone();
    let cancel_token = insert_retrying_request(&manager, request).await;

    assert!(matches!(
        manager
            .get_task_status(&task_id)
            .await
            .expect("retrying task should be queryable"),
        HealTaskStatus::Retrying { .. }
    ));

    manager
        .cancel_task(&task_id)
        .await
        .expect("retrying task should be cancellable by token");

    assert!(cancel_token.is_cancelled());
    assert!(manager.retrying_heals.lock().await.get(&task_id).is_none());
    assert!(matches!(manager.get_task_status(&task_id).await, Err(Error::TaskNotFound { .. })));
}

#[tokio::test]
async fn test_cancel_tasks_for_path_cancels_retrying_backoff() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);
    let mut request = HealRequest::bucket("bucket".to_string());
    request.retry_attempts = 1;
    let task_id = request.id.clone();
    let cancel_token = insert_retrying_request(&manager, request).await;

    assert_eq!(
        manager
            .cancel_tasks_for_path("bucket")
            .await
            .expect("retrying task should be cancellable by path"),
        1
    );

    assert!(cancel_token.is_cancelled());
    assert!(manager.retrying_heals.lock().await.get(&task_id).is_none());
    assert!(matches!(manager.get_task_status(&task_id).await, Err(Error::TaskNotFound { .. })));
}

#[tokio::test]
async fn test_cancel_tasks_for_empty_path_cancels_queued_cluster_only() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let cluster_request = HealRequest::new(HealType::Cluster, HealOptions::default(), HealPriority::High);
    let cluster_request_id = cluster_request.id.clone();
    let bucket_request = HealRequest::bucket("bucket".to_string());
    let bucket_request_id = bucket_request.id.clone();

    manager
        .submit_heal_request(cluster_request)
        .await
        .expect("cluster request should be accepted");
    manager
        .submit_heal_request(bucket_request)
        .await
        .expect("bucket request should be accepted");

    assert_eq!(
        manager
            .cancel_tasks_for_path("")
            .await
            .expect("root path should cancel queued cluster task"),
        1
    );
    assert!(matches!(
        manager.get_task_status(&cluster_request_id).await,
        Err(Error::TaskNotFound { .. })
    ));
    assert_eq!(
        manager
            .get_task_status(&bucket_request_id)
            .await
            .expect("bucket request should not match root path"),
        HealTaskStatus::Pending
    );
}

#[tokio::test]
async fn test_cancel_tasks_for_empty_path_cancels_active_cluster_only() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage.clone(), None);

    let cluster_request = HealRequest::new(HealType::Cluster, HealOptions::default(), HealPriority::High);
    let cluster_request_id = cluster_request.id.clone();
    let bucket_request = HealRequest::bucket("bucket".to_string());
    let bucket_request_id = bucket_request.id.clone();

    manager.active_heals.lock().await.insert(
        cluster_request_id.clone(),
        Arc::new(HealTask::from_request(cluster_request, storage.clone())),
    );
    manager
        .active_heals
        .lock()
        .await
        .insert(bucket_request_id.clone(), Arc::new(HealTask::from_request(bucket_request, storage)));

    assert_eq!(
        manager
            .cancel_tasks_for_path("")
            .await
            .expect("root path should cancel active cluster task"),
        1
    );
    assert!(manager.active_heals.lock().await.get(&cluster_request_id).is_none());
    assert!(manager.active_heals.lock().await.get(&bucket_request_id).is_some());
}

#[tokio::test]
async fn test_cancel_tasks_for_empty_path_cancels_retrying_cluster_only() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let mut cluster_request = HealRequest::new(HealType::Cluster, HealOptions::default(), HealPriority::High);
    cluster_request.retry_attempts = 1;
    let cluster_request_id = cluster_request.id.clone();
    let cluster_cancel_token = insert_retrying_request(&manager, cluster_request).await;

    let mut bucket_request = HealRequest::bucket("bucket".to_string());
    bucket_request.retry_attempts = 1;
    let bucket_request_id = bucket_request.id.clone();
    let bucket_cancel_token = insert_retrying_request(&manager, bucket_request).await;

    assert_eq!(
        manager
            .cancel_tasks_for_path("")
            .await
            .expect("root path should cancel retrying cluster task"),
        1
    );
    assert!(cluster_cancel_token.is_cancelled());
    assert!(!bucket_cancel_token.is_cancelled());
    assert!(manager.retrying_heals.lock().await.get(&cluster_request_id).is_none());
    assert!(manager.retrying_heals.lock().await.get(&bucket_request_id).is_some());
}

#[test]
fn test_heal_type_matches_path_accepts_legacy_root() {
    assert!(heal_type_matches_path(&HealType::Cluster, LEGACY_ROOT_HEAL_PATH));
    assert!(!heal_type_matches_path(
        &HealType::Bucket {
            bucket: "bucket".to_string(),
        },
        LEGACY_ROOT_HEAL_PATH,
    ));
}

#[tokio::test]
async fn test_retrying_duplicate_token_can_query_and_cancel_original_retry() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);
    let mut original_request = HealRequest::bucket("bucket".to_string());
    original_request.retry_attempts = 1;
    let original_task_id = original_request.id.clone();
    let cancel_token = insert_retrying_request(&manager, original_request).await;

    let duplicate_request = HealRequest::bucket("bucket".to_string());
    let duplicate_task_id = duplicate_request.id.clone();

    assert_eq!(
        manager
            .submit_heal_request(duplicate_request)
            .await
            .expect("retrying duplicate should produce admission result"),
        HealAdmissionResult::Merged
    );
    assert!(matches!(
        manager
            .get_task_status_for_path("bucket", &duplicate_task_id)
            .await
            .expect("duplicate token should query merged retrying task"),
        HealTaskStatus::Retrying { .. }
    ));

    manager
        .cancel_task(&duplicate_task_id)
        .await
        .expect("duplicate token should cancel merged retrying task");

    assert!(cancel_token.is_cancelled());
    assert!(manager.retrying_heals.lock().await.get(&original_task_id).is_none());
}

#[tokio::test]
async fn test_get_task_status_reports_pending_for_queued_request() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let request = HealRequest::bucket("bucket".to_string());
    let request_id = request.id.clone();

    assert_eq!(
        manager
            .submit_heal_request(request)
            .await
            .expect("request should be accepted"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .get_task_status(&request_id)
            .await
            .expect("queued request should have status"),
        HealTaskStatus::Pending
    );
}

#[tokio::test]
async fn test_operations_snapshot_counts_queue_by_source_and_priority() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let mut scanner_request = HealRequest::new(
        HealType::Object {
            bucket: "bucket-a".to_string(),
            object: "object-a".to_string(),
            version_id: None,
        },
        HealOptions::default(),
        HealPriority::Low,
    );
    scanner_request.source = HealRequestSource::Scanner;

    let mut admin_request = HealRequest::bucket("bucket-b".to_string());
    admin_request.priority = HealPriority::High;
    admin_request.source = HealRequestSource::Admin;

    let mut auto_request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec!["bucket-c".to_string()],
            set_disk_id: "0-0".to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );
    auto_request.source = HealRequestSource::AutoHeal;

    manager
        .submit_heal_request(scanner_request)
        .await
        .expect("scanner request should be accepted");
    manager
        .submit_heal_request(admin_request)
        .await
        .expect("admin request should be accepted");
    manager
        .submit_heal_request(auto_request)
        .await
        .expect("auto request should be accepted");

    let snapshot = manager.operations_snapshot().await;

    assert_eq!(snapshot.queue_length, 3);
    assert_eq!(snapshot.active_tasks, 0);
    assert_eq!(snapshot.queued_by_priority.low, 1);
    assert_eq!(snapshot.queued_by_priority.normal, 1);
    assert_eq!(snapshot.queued_by_priority.high, 1);
    assert_eq!(snapshot.queued_by_priority.urgent, 0);
    assert_eq!(snapshot.queued_by_source.scanner, 1);
    assert_eq!(snapshot.queued_by_source.admin, 1);
    assert_eq!(snapshot.queued_by_source.auto_heal, 1);
    assert_eq!(snapshot.queued_by_source.internal, 0);
}

// HS-06 (backlog#1870): overlap policy + forceStart semantics.
fn manager_with_policy(policy: HealOverlapPolicy) -> HealManager {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    HealManager::new_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            overlap_policy: policy,
            ..Default::default()
        }),
    )
}

fn admin_prefix_request(bucket: &str, prefix: &str) -> HealRequest {
    let mut request = HealRequest::new(
        HealType::Prefix {
            bucket: bucket.to_string(),
            prefix: prefix.to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Admin;
    request
}

fn internal_prefix_request(bucket: &str, prefix: &str) -> HealRequest {
    let mut request = admin_prefix_request(bucket, prefix);
    request.source = HealRequestSource::Internal;
    request
}

async fn insert_active_task(manager: &HealManager, request: HealRequest) -> String {
    let task = Arc::new(HealTask::from_request(request, manager.storage.clone()));
    let task_id = task.id.clone();
    manager.active_heals.lock().await.insert(task_id.clone(), task);
    task_id
}

#[tokio::test]
async fn overlap_policy_minio_error_rejects_same_and_containing_paths() {
    let manager = manager_with_policy(HealOverlapPolicy::MinioError);
    insert_active_task(&manager, admin_prefix_request("bucket-a", "logs/")).await;

    // Same target: typed AlreadyRunning.
    let same = manager
        .submit_heal_request(admin_prefix_request("bucket-a", "logs/"))
        .await
        .expect("admission must decide");
    assert_eq!(
        same,
        HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning),
        "an identical target must reject with already-running"
    );

    // Contained path: typed OverlappingPaths.
    let nested = manager
        .submit_heal_request(admin_prefix_request("bucket-a", "logs/app/"))
        .await
        .expect("admission must decide");
    assert_eq!(
        nested,
        HealAdmissionResult::Dropped(HealAdmissionDropReason::OverlappingPaths),
        "a path inside the active task's path must reject with overlapping-paths"
    );

    // Containing path (bucket-wide vs nested active): also overlapping.
    let wide = manager
        .submit_heal_request(admin_prefix_request("bucket-a", ""))
        .await
        .expect("admission must decide");
    assert_eq!(
        wide,
        HealAdmissionResult::Dropped(HealAdmissionDropReason::OverlappingPaths),
        "a bucket-wide start overlapping a nested active heal must reject"
    );

    // Disjoint bucket: unaffected.
    let disjoint = manager
        .submit_heal_request(admin_prefix_request("bucket-b", "logs/"))
        .await
        .expect("admission must decide");
    assert_eq!(disjoint, HealAdmissionResult::Accepted);
}

#[tokio::test]
async fn overlap_policy_default_merge_rejects_nested_admin_but_preserves_scanner_admission() {
    let manager = manager_with_policy(HealOverlapPolicy::Merge);
    insert_active_task(&manager, admin_prefix_request("bucket-a", "logs/")).await;

    // A different key must not create a second owner of an admin range.
    let nested = manager
        .submit_heal_request(admin_prefix_request("bucket-a", "logs/app/"))
        .await
        .expect("admission must decide");
    assert_eq!(nested, HealAdmissionResult::Dropped(HealAdmissionDropReason::OverlappingPaths));

    // Non-admin sources never get overlap rejections even under minio_error.
    let manager = manager_with_policy(HealOverlapPolicy::MinioError);
    insert_active_task(&manager, admin_prefix_request("bucket-a", "logs/")).await;
    let mut scanner_request = admin_prefix_request("bucket-a", "logs/app/");
    scanner_request.source = HealRequestSource::Scanner;
    let admitted = manager
        .submit_heal_request(scanner_request)
        .await
        .expect("admission must decide");
    assert_eq!(admitted, HealAdmissionResult::Accepted, "scanner sources must never be overlap-rejected");
}

#[tokio::test]
async fn admin_force_start_cancels_overlapping_active_task_first() {
    let manager = manager_with_policy(HealOverlapPolicy::Merge);
    let old_id = insert_active_task(&manager, admin_prefix_request("bucket-a", "logs/")).await;

    let mut replacement = admin_prefix_request("bucket-a", "logs/");
    replacement.force_start = true;
    let receipt = manager
        .submit_heal_request_with_receipt(replacement)
        .await
        .expect("force-start submission must decide");

    assert!(receipt.result.is_admitted(), "the new task must be admitted (Accepted or Merged)");
    let old_task_gone = {
        let active_heals = manager.active_heals.lock().await;
        !active_heals.contains_key(&old_id)
    };
    assert!(
        old_task_gone,
        "the overlapping admin task must be cancelled (removed from the active table) before the new one starts"
    );
    assert!(
        matches!(manager.get_task_status(&old_id).await, Ok(HealTaskStatus::Cancelled)),
        "a cancelled task must no longer resolve as an active heal"
    );
}

#[tokio::test]
async fn admission_snapshot_tracks_start_duplicate_force_start_and_displacement() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = Arc::new(HealManager::new_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            queue_size: 1,
            ..Default::default()
        }),
    ));

    let mut paused = internal_prefix_request("bucket-a", "logs/");
    paused.priority = HealPriority::Low;
    let hook = Arc::new(DuplicateAdmissionTestHook {
        request_id: paused.id.clone(),
        active_lock_reached: Notify::new(),
        active_lock_release: Notify::new(),
    });
    *DUPLICATE_ADMISSION_TEST_HOOK.lock().await = Some(hook.clone());

    let submit_manager = Arc::clone(&manager);
    let mut paused_submission = tokio::spawn(async move { submit_manager.submit_heal_request(paused).await });
    tokio::time::timeout(Duration::from_secs(1), hook.active_lock_reached.notified())
        .await
        .expect("admission should reach the test-only lock phase hook");
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut paused_submission)
            .await
            .is_err(),
        "admission must wait while the lock-phase hook is held"
    );
    hook.active_lock_release.notify_one();
    assert_eq!(
        paused_submission
            .await
            .expect("paused admission task should join")
            .expect("paused admission should succeed"),
        HealAdmissionResult::Accepted
    );
    *DUPLICATE_ADMISSION_TEST_HOOK.lock().await = None;

    let duplicate = internal_prefix_request("bucket-a", "logs/");
    let duplicate_receipt = manager
        .submit_heal_request_with_receipt(duplicate)
        .await
        .expect("duplicate admission should return a canonical receipt");
    assert_eq!(duplicate_receipt.result, HealAdmissionResult::Merged);

    let mut high = admin_prefix_request("bucket-b", "logs/");
    high.priority = HealPriority::High;
    assert_eq!(
        manager
            .submit_heal_request(high)
            .await
            .expect("higher priority admin request should displace queued low-priority work"),
        HealAdmissionResult::Accepted
    );

    let mut forced = admin_prefix_request("bucket-c", "logs/");
    forced.force_start = true;
    assert_eq!(
        manager
            .submit_heal_request(forced)
            .await
            .expect("forceStart should keep explicit admission semantics"),
        HealAdmissionResult::Accepted
    );

    let admission = manager.operations_snapshot().await.admission;
    assert_eq!(admission.accepted, 3);
    assert_eq!(admission.merged, 1);
    assert_eq!(admission.full, 0);
    assert_eq!(admission.dropped, 0);
    assert_eq!(admission.duplicate, 1);
    assert_eq!(admission.displaced, 1);
    assert_eq!(admission.force_start, 1);
    assert!(
        admission.max_lock_phase_micros > 0,
        "snapshot should expose a measurable maximum queue/admission lock phase"
    );
}

#[tokio::test]
async fn test_operations_snapshot_counts_active_by_source_and_priority() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let mut request = HealRequest::bucket("bucket-a".to_string());
    request.priority = HealPriority::High;
    request.source = HealRequestSource::Admin;
    let task = Arc::new(HealTask::from_request(request, manager.storage.clone()));
    let task_id = task.id.clone();

    manager.active_heals.lock().await.insert(task_id, task);

    let snapshot = manager.operations_snapshot().await;

    assert_eq!(snapshot.queue_length, 0);
    assert_eq!(snapshot.active_tasks, 1);
    assert_eq!(snapshot.active_by_priority.high, 1);
    assert_eq!(snapshot.active_by_source.admin, 1);
    assert_eq!(snapshot.active_by_source.scanner, 0);
}

#[tokio::test]
async fn test_operations_snapshot_counts_retry_backoff_as_owned_work() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);
    let mut request = HealRequest::bucket("bucket-retry".to_string());
    request.priority = HealPriority::Urgent;
    request.source = HealRequestSource::Admin;
    let task_id = request.id.clone();
    manager.retrying_heals.lock().await.insert(
        task_id,
        RetryingHeal {
            request,
            error: "transient".to_string(),
            cancel_token: CancellationToken::new(),
        },
    );

    let snapshot = manager.operations_snapshot().await;

    assert_eq!(snapshot.queue_length, 0);
    assert_eq!(snapshot.active_tasks, 0);
    assert_eq!(snapshot.retrying_tasks, 1);
    assert_eq!(snapshot.retrying_by_priority.urgent, 1);
    assert_eq!(snapshot.retrying_by_source.admin, 1);
}

#[tokio::test]
async fn test_scheduler_retry_transitions_keep_continuous_single_ownership() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = Arc::new(HealManager::new_without_root_recovery_for_test(storage, None));
    {
        let mut config = manager.config.write().await;
        config.enable_auto_heal = false;
        config.heal_interval = Duration::from_millis(10);
        config.event_driven_scheduler_enable = true;
    }
    manager.start().await.expect("manager should start");

    let request = HealRequest::object("retry-transition".to_string(), "object".to_string(), None);
    let task_id = request.id.clone();
    let hook = Arc::new(RetryOwnershipTestHook {
        task_id: task_id.clone(),
        active_to_retrying_reached: Notify::new(),
        active_to_retrying_release: Notify::new(),
        retrying_to_queue_reached: Notify::new(),
        retrying_to_queue_release: Notify::new(),
    });
    *RETRY_OWNERSHIP_TEST_HOOK.lock().await = Some(hook.clone());

    manager
        .submit_heal_request(request)
        .await
        .expect("retry test request should be accepted");
    tokio::time::timeout(Duration::from_secs(2), hook.active_to_retrying_reached.notified())
        .await
        .expect("active to retrying transition should be reached");

    let snapshot_manager = manager.clone();
    let mut snapshot = tokio::spawn(async move { snapshot_manager.operations_snapshot().await });
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut snapshot).await.is_err(),
        "snapshot must wait while active and retrying ownership locks are held"
    );
    hook.active_to_retrying_release.notify_one();
    let snapshot = tokio::time::timeout(Duration::from_secs(1), snapshot)
        .await
        .expect("snapshot should resume after active to retrying handoff")
        .expect("snapshot task should complete");
    assert_eq!(snapshot.active_tasks + snapshot.queue_length + snapshot.retrying_tasks, 1);
    assert_eq!(snapshot.retrying_tasks, 1);

    tokio::time::timeout(Duration::from_secs(5), hook.retrying_to_queue_reached.notified())
        .await
        .expect("retrying to queue transition should be reached");
    let snapshot_manager = manager.clone();
    let mut snapshot = tokio::spawn(async move { snapshot_manager.operations_snapshot().await });
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut snapshot).await.is_err(),
        "snapshot must wait while queue ownership is transferred"
    );
    hook.retrying_to_queue_release.notify_one();
    // The scheduler may immediately execute the retried request again;
    // leave a permit so a second test-only active handoff cannot stall it.
    hook.active_to_retrying_release.notify_one();
    let snapshot = tokio::time::timeout(Duration::from_secs(1), snapshot)
        .await
        .expect("snapshot should resume after retrying to queue handoff")
        .expect("snapshot task should complete");
    assert_eq!(snapshot.active_tasks + snapshot.queue_length + snapshot.retrying_tasks, 1);

    *RETRY_OWNERSHIP_TEST_HOOK.lock().await = None;
    hook.active_to_retrying_release.notify_one();
    hook.retrying_to_queue_release.notify_one();
    tokio::time::timeout(Duration::from_secs(1), manager.stop())
        .await
        .expect("manager stop should not stall")
        .expect("manager should stop");
}

#[tokio::test]
async fn test_active_progress_snapshot_sums_active_task_progress() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let first = Arc::new(HealTask::from_request(
        HealRequest::bucket("bucket-a".to_string()),
        manager.storage.clone(),
    ));
    {
        let mut progress = first.progress.write().await;
        progress.start_time = Some(SystemTime::now() - Duration::from_secs(20));
        progress.set_total_baseline(12, 8192);
        progress.update_progress(7, 3, 1, 4096);
    }

    let second = Arc::new(HealTask::from_request(
        HealRequest::bucket("bucket-b".to_string()),
        manager.storage.clone(),
    ));
    {
        let mut progress = second.progress.write().await;
        progress.start_time = Some(SystemTime::now() - Duration::from_secs(10));
        progress.set_total_baseline(8, 4096);
        progress.update_progress(11, 5, 2, 2048);
    }

    manager.active_heals.lock().await.insert(first.id.clone(), first);
    manager.active_heals.lock().await.insert(second.id.clone(), second);

    let progress = manager
        .active_progress_snapshot()
        .await
        .expect("active progress should exist");

    assert_eq!(progress.objects_scanned, 18);
    assert_eq!(progress.objects_healed, 8);
    assert_eq!(progress.objects_failed, 3);
    assert_eq!(progress.objects_total_count, 20);
    assert_eq!(progress.objects_total_size, 12288);
    assert_eq!(progress.bytes_processed, 6144);
    assert!((progress.progress_percentage - 50.0).abs() < 0.001);
    assert!(progress.estimated_completion_time.is_some());
}

#[tokio::test]
async fn test_get_task_status_for_path_rejects_wrong_token_when_path_is_active() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    manager
        .submit_heal_request(HealRequest::bucket("bucket".to_string()))
        .await
        .expect("request should be accepted");

    assert!(matches!(
        manager.get_task_status_for_path("bucket", "wrong-token").await,
        Err(Error::InvalidClientToken)
    ));
}

#[tokio::test]
async fn test_get_task_status_for_path_rejects_token_from_other_active_path() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let bucket_request = HealRequest::bucket("bucket".to_string());
    let other_request = HealRequest::bucket("other".to_string());
    let other_request_id = other_request.id.clone();

    manager
        .submit_heal_request(bucket_request)
        .await
        .expect("bucket request should be accepted");
    manager
        .submit_heal_request(other_request)
        .await
        .expect("other request should be accepted");

    assert!(matches!(
        manager.get_task_status_for_path("bucket", &other_request_id).await,
        Err(Error::InvalidClientToken)
    ));
}

#[tokio::test]
async fn test_get_task_status_for_path_does_not_accept_token_from_inactive_path() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let request = HealRequest::bucket("bucket".to_string());
    let request_id = request.id.clone();

    manager
        .submit_heal_request(request)
        .await
        .expect("request should be accepted");

    assert!(matches!(
        manager.get_task_status_for_path("other", &request_id).await,
        Err(Error::TaskNotFound { .. })
    ));
}

#[tokio::test]
async fn test_get_task_status_for_path_returns_not_found_when_path_is_inactive() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    assert!(matches!(
        manager.get_task_status_for_path("bucket", "old-token").await,
        Err(Error::TaskNotFound { .. })
    ));
}

#[tokio::test]
async fn test_get_task_status_for_empty_path_does_not_match_unrelated_tasks() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let request = HealRequest::bucket("bucket".to_string());
    let request_id = request.id.clone();

    manager
        .submit_heal_request(request)
        .await
        .expect("request should be accepted");

    assert!(matches!(
        manager.get_task_status_for_path("", &request_id).await,
        Err(Error::TaskNotFound { .. })
    ));
    assert!(matches!(
        manager.get_task_status_for_path("", "wrong-token").await,
        Err(Error::TaskNotFound { .. })
    ));
}

#[tokio::test]
async fn test_get_task_report_queries_queued_task_by_token_without_path() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let options = HealOptions {
        scan_mode: rustfs_heal_contracts::heal_channel::HealScanMode::Deep,
        dry_run: true,
        remove_corrupted: true,
        recreate_missing: false,
        ..Default::default()
    };
    let request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec![],
            set_disk_id: "pool_0_set_1".to_string(),
        },
        options.clone(),
        HealPriority::High,
    );
    let request_id = request.id.clone();

    manager
        .submit_heal_request(request)
        .await
        .expect("request should be accepted");

    let report = manager
        .get_task_report(&request_id)
        .await
        .expect("queued task should be queryable by token");

    assert_eq!(report.status, HealTaskStatus::Pending);
    assert_eq!(report.options, Some(options));
    assert!(report.result_items.is_empty());
}

#[tokio::test]
async fn mrf_task_observation_is_indexed_and_does_not_prune_terminals() {
    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    let queued = bucket_request("mrf-observation", HealPriority::High, HealRequestSource::Mrf);
    let task_id = queued.id.clone();
    let mut duplicate = queued.clone();
    duplicate.force_start = true;
    duplicate.source = HealRequestSource::Scanner;
    {
        let mut queue = manager.heal_queue.lock().await;
        for i in 0..4096 {
            let background = bucket_request(&format!("other-{i}"), HealPriority::Low, HealRequestSource::Scanner);
            assert_eq!(queue.push(background), QueuePushOutcome::Accepted);
        }
        assert_eq!(queue.push(queued.clone()), QueuePushOutcome::Accepted);
        assert_eq!(queue.push(duplicate), QueuePushOutcome::Accepted);
    }
    let now = manager.runtime.now_system();
    let past = now - KEEP_HEAL_TASK_STATUS_DURATION - Duration::from_secs(1);
    let expired = bucket_request("expired-observation", HealPriority::Low, HealRequestSource::Mrf);
    let expired_terminal = record_displaced_terminal_at(&manager.displaced_terminals, &expired, past);
    manager
        .completed_heals
        .lock()
        .await
        .insert(expired.id.clone(), expired_terminal);
    assert_eq!(manager.mrf_task_observation(&task_id).await, Some((HealRequestSource::Mrf, "pending")));
    assert_eq!(manager.mrf_task_observation(&expired.id).await, None);
    assert!(manager.completed_heals.lock().await.contains_key(&expired.id));
    assert!(lock_displaced_terminals(&manager.displaced_terminals).contains_key(&expired.id));

    {
        let mut queue = manager.heal_queue.lock().await;
        let removed = queue.remove_matching(|request| request.id == task_id && request.source == HealRequestSource::Mrf);
        assert_eq!(removed.len(), 1);
    }
    assert_eq!(
        manager.mrf_task_observation(&task_id).await,
        Some((HealRequestSource::Scanner, "pending"))
    );
    {
        let mut queue = manager.heal_queue.lock().await;
        assert!(queue.remove_request_id(&task_id).is_some());
    }
    assert_eq!(manager.mrf_task_observation(&task_id).await, None);
    record_displaced_terminal_at(&manager.displaced_terminals, &queued, now);
    assert_eq!(manager.mrf_task_observation(&task_id).await, Some((HealRequestSource::Mrf, "failed")));
}

#[tokio::test]
async fn test_get_task_report_preserves_retrying_options() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);
    let options = HealOptions {
        scan_mode: rustfs_heal_contracts::heal_channel::HealScanMode::Deep,
        dry_run: true,
        recreate_missing: false,
        ..Default::default()
    };
    let mut request = HealRequest::bucket("bucket-retrying-options".to_string());
    request.options = options.clone();
    let task_id = request.id.clone();
    manager.retrying_heals.lock().await.insert(
        task_id.clone(),
        RetryingHeal {
            request,
            error: "transient".to_string(),
            cancel_token: CancellationToken::new(),
        },
    );

    let report = manager.get_task_report(&task_id).await.expect("retrying task report");
    assert!(matches!(report.status, HealTaskStatus::Retrying { .. }));
    assert_eq!(report.options, Some(options));
}

#[tokio::test]
async fn test_retrying_completion_outranks_the_queue_for_the_same_id() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    // A completed entry recorded in a Retrying state for a task whose
    // request is also (still) queued under the same id: the retrying
    // completion must win the lookup, or the task would read back as
    // Pending while it is actually waiting out a retry backoff.
    let request = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    let task_id = request.id.clone();
    manager.completed_heals.lock().await.insert(
        task_id.clone(),
        Arc::new(CompletedHealStatus {
            progress: None,
            outcome: None,
            source: request.source,
            task_id: request.id.clone(),
            retained_bytes: std::sync::OnceLock::new(),
            heal_type: request.heal_type.clone(),
            options: request.options.clone(),
            status: HealTaskStatus::Retrying {
                error: "transient disk failure".to_string(),
                retry_attempt: 1,
            },
            result_items_truncated: false,
            seqed_items: Vec::new(),
            next_seq: 0,
            min_seq: 0,
            completed_at: SystemTime::now(),
        }),
    );
    manager.heal_queue.lock().await.push(HealRequest {
        id: task_id.clone(),
        heal_type: request.heal_type,
        ..request
    });

    assert_eq!(
        manager.get_task_status(&task_id).await.expect("task must resolve"),
        HealTaskStatus::Retrying {
            error: "transient disk failure".to_string(),
            retry_attempt: 1
        }
    );
}

#[tokio::test]
async fn test_get_task_status_reads_recent_completed_status() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    manager.completed_heals.lock().await.insert(
        "completed-token".to_string(),
        Arc::new(CompletedHealStatus {
            progress: None,
            outcome: None,
            source: HealRequestSource::Internal,
            task_id: "completed-token".to_string(),
            retained_bytes: std::sync::OnceLock::new(),
            heal_type: HealType::Bucket {
                bucket: "bucket".to_string(),
            },
            options: HealOptions::default(),
            status: HealTaskStatus::Completed,
            result_items_truncated: false,
            seqed_items: Vec::new(),
            next_seq: 0,
            min_seq: 0,
            completed_at: SystemTime::now(),
        }),
    );

    assert_eq!(
        manager
            .get_task_status_for_path("bucket", "completed-token")
            .await
            .expect("recent completed task should be queryable"),
        HealTaskStatus::Completed
    );
}

#[tokio::test]
async fn test_get_task_report_for_path_reads_completed_items() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    manager.completed_heals.lock().await.insert(
        "completed-token".to_string(),
        Arc::new(CompletedHealStatus {
            progress: None,
            outcome: None,
            source: HealRequestSource::Internal,
            task_id: "completed-token".to_string(),
            retained_bytes: std::sync::OnceLock::new(),
            heal_type: HealType::Object {
                bucket: "bucket".to_string(),
                object: "object".to_string(),
                version_id: None,
            },
            options: HealOptions::default(),
            status: HealTaskStatus::Completed,
            result_items_truncated: true,
            seqed_items: vec![(
                1,
                HealResultItem {
                    bucket: "bucket".to_string(),
                    object: "object".to_string(),
                    object_size: 1024,
                    ..Default::default()
                },
            )],
            next_seq: 2,
            min_seq: 1,
            completed_at: SystemTime::now(),
        }),
    );

    let report = manager
        .get_task_report_for_path("bucket/object", "completed-token")
        .await
        .expect("recent completed task report should be queryable");
    assert!(report.result_items_truncated);

    assert_eq!(report.status, HealTaskStatus::Completed);
    assert_eq!(report.result_items.len(), 1);
    assert_eq!(report.result_items[0].object_size, 1024);
    // The archived cursors pass through to the report so an incremental
    // consumer can resume against the next expected sequence.
    assert_eq!(report.next_seq, 2);
    assert_eq!(report.min_seq, 1);
}

#[tokio::test]
async fn test_get_task_report_for_empty_path_does_not_match_unrelated_tasks() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    manager
        .submit_heal_request(HealRequest::bucket("bucket".to_string()))
        .await
        .expect("request should be accepted");

    assert!(matches!(
        manager.get_task_report_for_path("", "wrong-token").await,
        Err(Error::TaskNotFound { .. })
    ));
}

#[tokio::test]
async fn test_cancel_task_removes_queued_request() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let request = HealRequest::bucket("bucket".to_string());
    let request_id = request.id.clone();

    manager
        .submit_heal_request(request)
        .await
        .expect("request should be accepted");
    manager
        .cancel_task(&request_id)
        .await
        .expect("queued request should be cancelled");

    assert!(matches!(manager.get_task_status(&request_id).await, Err(Error::TaskNotFound { .. })));
}

#[tokio::test]
async fn mrf_ownership_unverified_completion_does_not_emit_repaired() {
    let bucket = "mrf-completion-success";
    let object = "object";
    let version_id = Some([9u8; 16]);
    let _ = rustfs_common::mrf_channel::take_mrf_repaired_events_for(bucket);
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let mut request = HealRequest::object(bucket.to_string(), object.to_string(), None);
    request.source = HealRequestSource::Mrf;
    let receipt = manager
        .submit_mrf_heal_request_with_receipt(request, Arc::from(bucket), Arc::from(object), version_id)
        .await
        .expect("MRF request should be admitted");
    assert_eq!(receipt.result, HealAdmissionResult::Accepted);
    assert!(
        manager
            .mrf_repair_notice_targets
            .lock()
            .expect("mrf repair notice registry poisoned")
            .contains_key(&receipt.task_id),
        "MRF notice ownership must be registered before the scheduler can observe the queued task"
    );

    assert!(
        rustfs_common::mrf_channel::take_mrf_repaired_events_for(bucket).is_empty(),
        "admission alone must not clear the scanner pending-heal ledger"
    );

    process_manager_queue_once(&manager).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let stats = manager.get_statistics().await;
            if stats.successful_tasks + stats.failed_tasks > 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("scheduler completes the task");
    assert!(rustfs_common::mrf_channel::take_mrf_repaired_events_for(bucket).is_empty());
    assert!(!lock_mrf_repair_notice_targets(&manager.mrf_repair_notice_targets).contains_key(&receipt.task_id));
}

#[tokio::test]
async fn mrf_ownership_dry_run_and_empty_window_do_not_emit_repaired() {
    for empty_window in [false, true] {
        let bucket = if empty_window {
            "mrf-empty-outcome"
        } else {
            "mrf-dry-run-outcome"
        };
        let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
        let request = HealRequest::new(
            if empty_window {
                HealType::Cluster
            } else {
                HealType::Object {
                    bucket: bucket.to_string(),
                    object: "object".to_string(),
                    version_id: None,
                }
            },
            HealOptions {
                recursive: true,
                dry_run: !empty_window,
                recreate_missing: true,
                ..Default::default()
            },
            HealPriority::Normal,
        );
        let receipt = manager
            .submit_mrf_heal_request_with_receipt(request, Arc::from(bucket), Arc::from("object"), None)
            .await
            .expect("notice target registered");
        process_manager_queue_once(&manager).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let stats = manager.get_statistics().await;
                if stats.successful_tasks + stats.failed_tasks > 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("scheduler completed");
        let report = manager.get_task_report(&receipt.task_id).await.expect("completed report");
        assert_eq!(report.status, HealTaskStatus::Completed);
        let outcome = report.outcome.expect("canonical outcome");
        if empty_window {
            assert!(outcome.objects.is_empty());
        } else {
            assert_eq!(
                outcome.objects[0].disposition,
                crate::heal::outcome::HealObjectDisposition::DryRunObserved
            );
        }
        assert!(rustfs_common::mrf_channel::take_mrf_repaired_events_for(bucket).is_empty());
    }
}

#[tokio::test]
async fn mrf_ownership_queued_cancel_does_not_emit_repaired() {
    let bucket = "mrf-completion-cancel";
    let object = "object";
    let _ = rustfs_common::mrf_channel::take_mrf_repaired_events_for(bucket);
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let mut request = HealRequest::object(bucket.to_string(), object.to_string(), None);
    request.source = HealRequestSource::Mrf;
    let receipt = manager
        .submit_mrf_heal_request_with_receipt(request, Arc::from(bucket), Arc::from(object), None)
        .await
        .expect("MRF request should be admitted");

    manager
        .cancel_task(&receipt.task_id)
        .await
        .expect("queued MRF request should cancel");

    assert!(
        rustfs_common::mrf_channel::take_mrf_repaired_events_for(bucket).is_empty(),
        "cancelled MRF-owned heal must not emit a repaired event"
    );
    assert!(
        manager
            .mrf_repair_notice_targets
            .lock()
            .expect("mrf repair notice registry poisoned")
            .is_empty(),
        "cancel must discard completion notice ownership"
    );
}

#[tokio::test]
async fn test_cancel_tasks_for_path_removes_matching_queued_requests() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let bucket_request = HealRequest::bucket("bucket".to_string());
    let bucket_request_id = bucket_request.id.clone();
    let other_request = HealRequest::bucket("other".to_string());
    let other_request_id = other_request.id.clone();

    manager
        .submit_heal_request(bucket_request)
        .await
        .expect("bucket request should be accepted");
    manager
        .submit_heal_request(other_request)
        .await
        .expect("other request should be accepted");

    assert_eq!(
        manager
            .cancel_tasks_for_path("bucket")
            .await
            .expect("matching request should be cancelled"),
        1
    );
    assert!(matches!(
        manager.get_task_status(&bucket_request_id).await,
        Err(Error::TaskNotFound { .. })
    ));
    assert_eq!(
        manager
            .get_task_status(&other_request_id)
            .await
            .expect("unmatched request should remain queued"),
        HealTaskStatus::Pending
    );
}

#[tokio::test]
async fn test_submit_heal_request_returns_merged_before_full_for_duplicate() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            queue_size: 1,
            ..HealConfig::default()
        }),
    );

    let request = HealRequest::new(
        HealType::Object {
            bucket: "bucket".to_string(),
            object: "object".to_string(),
            version_id: None,
        },
        HealOptions::default(),
        HealPriority::Low,
    );

    assert_eq!(
        manager
            .submit_heal_request(request.clone())
            .await
            .expect("first request should be accepted"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(request)
            .await
            .expect("duplicate request should merge even when queue is full"),
        HealAdmissionResult::Merged
    );
}

#[tokio::test]
async fn test_submit_heal_request_returns_dropped_for_low_priority_when_full() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            queue_size: 1,
            low_priority_drop_when_full: true,
            ..HealConfig::default()
        }),
    );

    let accepted = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket-a".to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );
    let dropped = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket-b".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );

    assert_eq!(
        manager
            .submit_heal_request(accepted)
            .await
            .expect("first request should be accepted"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(dropped)
            .await
            .expect("low priority request should be dropped with explicit admission result"),
        HealAdmissionResult::Dropped(HealAdmissionDropReason::QueueFull)
    );
}

#[tokio::test]
async fn test_submit_heal_request_returns_full_for_normal_priority_when_full() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            queue_size: 1,
            ..HealConfig::default()
        }),
    );

    let accepted = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket-a".to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );
    let full = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket-b".to_string(),
        },
        HealOptions::default(),
        HealPriority::Normal,
    );

    assert_eq!(
        manager
            .submit_heal_request(accepted)
            .await
            .expect("first request should be accepted"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(full)
            .await
            .expect("normal priority request should surface full admission"),
        HealAdmissionResult::Full
    );
}

#[tokio::test]
async fn test_high_priority_request_displaces_lower_priority_when_queue_full() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            queue_size: 1,
            ..HealConfig::default()
        }),
    );

    let low = HealRequest::new(
        HealType::Bucket {
            bucket: "background-bucket".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );
    let low_id = low.id.clone();
    let high = HealRequest::new(
        HealType::Bucket {
            bucket: "manual-bucket".to_string(),
        },
        HealOptions::default(),
        HealPriority::High,
    );
    let high_id = high.id.clone();

    assert_eq!(
        manager
            .submit_heal_request(low)
            .await
            .expect("low priority request should be accepted first"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(high)
            .await
            .expect("high priority request should be admitted by displacing lower priority work"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(manager.get_queue_length().await, 1);
    assert!(matches!(
        manager.get_task_status(&low_id).await,
        Ok(HealTaskStatus::Failed { error }) if error.contains("reason=displaced")
    ));
    assert_eq!(
        manager
            .get_task_status(&high_id)
            .await
            .expect("high priority request should remain queued"),
        HealTaskStatus::Pending
    );
}

#[tokio::test]
async fn displaced_task_remains_queryable() {
    let manager = HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            queue_size: 1,
            ..HealConfig::default()
        }),
    );
    let mut displaced = HealRequest::new(
        HealType::Bucket {
            bucket: "displaced-bucket".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );
    displaced.id = "displaced-task".to_string();
    let displaced_id = displaced.id.clone();
    manager
        .submit_heal_request(displaced)
        .await
        .expect("displaced request should queue");

    let successor = HealRequest::new(
        HealType::Bucket {
            bucket: "successor-bucket".to_string(),
        },
        HealOptions::default(),
        HealPriority::High,
    );
    manager
        .submit_heal_request(successor)
        .await
        .expect("successor should displace low work");

    let report = manager
        .get_task_report(&displaced_id)
        .await
        .expect("displaced report should remain queryable");
    assert!(matches!(report.status, HealTaskStatus::Failed { ref error } if error.contains("reason=displaced")));
}

#[tokio::test]
async fn displaced_archive_failure_keeps_queryable_terminal() {
    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    let mut request = HealRequest::new(
        HealType::Bucket {
            bucket: "archive-failure".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );
    request.id = "archive-failure-task".to_string();
    let request_id = request.id.clone();
    // The synchronous sidecar is the authoritative fallback when the normal
    // completed-task archive has no entry (the failure window that must not
    // turn an Accepted ID into NotFound).
    record_displaced_terminal(&manager.displaced_terminals, &request);
    assert!(manager.completed_heals.lock().await.is_empty());
    assert!(matches!(
        manager.get_task_status(&request_id).await,
        Ok(HealTaskStatus::Failed { error }) if error.contains("reason=displaced")
    ));
}

#[tokio::test]
async fn scheduler_retry_displacement_keeps_evicted_task_queryable() {
    let manager = Arc::new(HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            queue_size: 1,
            event_driven_scheduler_enable: false,
            ..HealConfig::default()
        }),
    ));
    let mut retry_request = HealRequest::object("retry-transition".to_string(), "object".to_string(), None);
    retry_request.priority = HealPriority::High;
    let retry_id = retry_request.id.clone();
    manager
        .submit_heal_request(retry_request)
        .await
        .expect("retry request should queue");

    // Process exactly one queue cycle so the retry task is spawned without a
    // background scheduler consuming the filler request before the retry wakes.
    process_manager_queue_once(&manager).await;
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if manager.retrying_heals.lock().await.contains_key(&retry_id) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("retry request should enter backoff");

    let filler = HealRequest::new(
        HealType::Bucket {
            bucket: "retry-displaced-filler".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );
    let filler_id = filler.id.clone();
    manager
        .submit_heal_request(filler)
        .await
        .expect("filler request should occupy the queue");

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if matches!(
                manager.get_task_status(&filler_id).await,
                Ok(HealTaskStatus::Failed { ref error }) if error.contains("reason=displaced")
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("retry admission should displace the filler request");
    assert_eq!(manager.get_queue_length().await, 1);
    assert_eq!(
        manager.get_task_status(&retry_id).await.expect("retry should be queued"),
        HealTaskStatus::Pending
    );
}

#[tokio::test]
async fn concurrent_displacers_produce_one_terminal_generation() {
    let manager = Arc::new(HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            queue_size: 1,
            ..HealConfig::default()
        }),
    ));
    let mut displaced = HealRequest::new(
        HealType::Bucket {
            bucket: "concurrent-displaced".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );
    displaced.id = "concurrent-displaced-task".to_string();
    let displaced_id = displaced.id.clone();
    manager
        .submit_heal_request(displaced)
        .await
        .expect("initial request should queue");

    let first = HealRequest::new(
        HealType::Bucket {
            bucket: "concurrent-successor-a".to_string(),
        },
        HealOptions::default(),
        HealPriority::High,
    );
    let second = HealRequest::new(
        HealType::Bucket {
            bucket: "concurrent-successor-b".to_string(),
        },
        HealOptions::default(),
        HealPriority::High,
    );
    let (first_result, second_result) = tokio::join!(manager.submit_heal_request(first), manager.submit_heal_request(second));
    let accepted = [&first_result, &second_result]
        .into_iter()
        .filter(|result| matches!(result, Ok(HealAdmissionResult::Accepted)))
        .count();
    assert_eq!(accepted, 1, "exactly one concurrent displacer should win the full queue");
    assert!(
        first_result.is_ok() && second_result.is_ok(),
        "the losing request should receive a typed Full result"
    );
    let terminals = lock_displaced_terminals(&manager.displaced_terminals);
    assert_eq!(terminals.len(), 1);
    assert!(terminals.contains_key(&displaced_id));
}

#[tokio::test]
async fn successor_chain_is_bounded_and_authorized() {
    let manager = HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            queue_size: 1,
            ..HealConfig::default()
        }),
    );
    let mut original = HealRequest::new(
        HealType::Bucket {
            bucket: "authorized-original".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );
    original.id = "authorized-original-task".to_string();
    let original_id = original.id.clone();
    manager.submit_heal_request(original).await.expect("original should queue");
    let mut duplicate = HealRequest::new(
        HealType::Bucket {
            bucket: "authorized-original".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );
    duplicate.id = "authorized-duplicate-task".to_string();
    let duplicate_id = duplicate.id.clone();
    manager
        .submit_heal_request(duplicate)
        .await
        .expect("same-target duplicate should merge");
    let successor = HealRequest::new(
        HealType::Bucket {
            bucket: "authorized-successor".to_string(),
        },
        HealOptions::default(),
        HealPriority::High,
    );
    let successor_id = successor.id.clone();
    manager.submit_heal_request(successor).await.expect("successor should queue");
    assert!(manager.task_aliases.lock().await.is_empty());
    assert!(matches!(manager.get_task_status(&original_id).await, Ok(HealTaskStatus::Failed { .. })));
    assert!(matches!(manager.get_task_status(&duplicate_id).await, Ok(HealTaskStatus::Failed { .. })));
    assert_eq!(
        manager
            .get_task_status(&successor_id)
            .await
            .expect("successor should remain queued"),
        HealTaskStatus::Pending
    );
}

#[tokio::test]
async fn displaced_terminal_expires_after_bounded_ttl() {
    let manager = HealManager::new_without_root_recovery_for_test(Arc::new(MockStorage), None);
    let mut request = HealRequest::new(
        HealType::Bucket {
            bucket: "expires".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );
    request.id = "expires-task".to_string();
    let request_id = request.id.clone();
    record_displaced_terminal(&manager.displaced_terminals, &request);
    {
        let mut terminals = lock_displaced_terminals(&manager.displaced_terminals);
        let entry =
            Arc::get_mut(terminals.get_mut(&request_id).expect("terminal should be retained")).expect("test owns terminal entry");
        entry.completed_at = SystemTime::now() - KEEP_HEAL_TASK_STATUS_DURATION - Duration::from_secs(1);
    }
    assert!(matches!(manager.get_task_status(&request_id).await, Err(Error::TaskNotFound { .. })));
}

#[tokio::test]
async fn test_displacing_registered_mrf_task_drops_notice_ownership() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            queue_size: 1,
            ..HealConfig::default()
        }),
    );

    let mut low = HealRequest::object("bucket".to_string(), "object".to_string(), None);
    low.source = HealRequestSource::Mrf;
    low.priority = HealPriority::Low;
    let high = HealRequest::new(
        HealType::Bucket {
            bucket: "manual-bucket".to_string(),
        },
        HealOptions::default(),
        HealPriority::High,
    );

    assert_eq!(
        manager
            .submit_mrf_heal_request_with_receipt(low, Arc::from("bucket"), Arc::from("object"), None)
            .await
            .expect("low priority MRF request should be accepted first")
            .result,
        HealAdmissionResult::Accepted
    );

    assert_eq!(
        manager
            .submit_heal_request(high)
            .await
            .expect("high priority request should displace low priority work"),
        HealAdmissionResult::Accepted
    );
    assert!(
        manager
            .mrf_repair_notice_targets
            .lock()
            .expect("mrf repair notice registry poisoned")
            .is_empty(),
        "displaced MRF-owned task cannot reach completion, so its notice ownership must be dropped"
    );
}

#[tokio::test]
async fn test_submit_heal_request_admits_read_repair_under_pressure() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            queue_size: 10,
            ..HealConfig::default()
        }),
    );

    for index in 0..7 {
        assert_eq!(
            manager
                .submit_heal_request(bucket_request(
                    &format!("queued-{index}"),
                    HealPriority::Normal,
                    HealRequestSource::Internal,
                ))
                .await
                .expect("seed request should be accepted"),
            HealAdmissionResult::Accepted
        );
    }

    let admission = manager
        .submit_heal_request(bucket_request("read-repair", HealPriority::Normal, HealRequestSource::ReadRepair))
        .await
        .expect("read repair admission should return a result");

    assert_eq!(admission, HealAdmissionResult::Accepted);
    assert_eq!(manager.get_queue_length().await, 8);
}

#[tokio::test]
async fn test_submit_heal_request_admits_low_scanner_under_pressure() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            queue_size: 10,
            ..HealConfig::default()
        }),
    );

    for index in 0..7 {
        assert_eq!(
            manager
                .submit_heal_request(bucket_request(
                    &format!("queued-{index}"),
                    HealPriority::Normal,
                    HealRequestSource::Internal,
                ))
                .await
                .expect("seed request should be accepted"),
            HealAdmissionResult::Accepted
        );
    }

    let admission = manager
        .submit_heal_request(bucket_request("scanner", HealPriority::Low, HealRequestSource::Scanner))
        .await
        .expect("scanner admission should return a result");

    assert_eq!(admission, HealAdmissionResult::Accepted);
    assert_eq!(manager.get_queue_length().await, 8);
}

#[tokio::test]
async fn test_mrf_admission_preserves_best_effort_queue_reserve() {
    let manager = HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            queue_size: 10,
            ..HealConfig::default()
        }),
    );

    for index in 0..7 {
        assert_eq!(
            manager
                .submit_heal_request(bucket_request(&format!("mrf-{index}"), HealPriority::Normal, HealRequestSource::Mrf,))
                .await
                .expect("MRF request should be admitted before the reserve threshold"),
            HealAdmissionResult::Accepted
        );
    }

    assert_eq!(
        manager
            .submit_heal_request(bucket_request("mrf-deferred", HealPriority::Normal, HealRequestSource::Mrf))
            .await
            .expect("MRF admission should return a typed result"),
        HealAdmissionResult::Full
    );
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("internal-deferred", HealPriority::Normal, HealRequestSource::Internal))
            .await
            .expect("ordinary background admission should return a typed result"),
        HealAdmissionResult::Full
    );
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("scanner-reserved", HealPriority::Low, HealRequestSource::Scanner))
            .await
            .expect("Scanner should consume the reserved slot"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("read-repair-reserved", HealPriority::Low, HealRequestSource::ReadRepair))
            .await
            .expect("ReadRepair should consume its reserved slot"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("auto-heal-reserved", HealPriority::Low, HealRequestSource::AutoHeal))
            .await
            .expect("AutoHeal should consume its reserved slot"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(manager.get_queue_length().await, 10);
}

#[tokio::test]
async fn test_small_queue_keeps_per_source_best_effort_slots() {
    let manager = HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            queue_size: 9,
            ..HealConfig::default()
        }),
    );

    for index in 0..6 {
        assert_eq!(
            manager
                .submit_heal_request(bucket_request(&format!("mrf-{index}"), HealPriority::Normal, HealRequestSource::Mrf))
                .await
                .expect("MRF request should be admitted before the per-source reserve"),
            HealAdmissionResult::Accepted
        );
    }
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("mrf-deferred", HealPriority::Normal, HealRequestSource::Mrf))
            .await
            .expect("MRF admission should return a typed result"),
        HealAdmissionResult::Full
    );
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("scanner-reserved", HealPriority::Low, HealRequestSource::Scanner))
            .await
            .expect("Scanner should consume its reserved slot"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("read-repair-reserved", HealPriority::Low, HealRequestSource::ReadRepair))
            .await
            .expect("ReadRepair should consume its reserved slot"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("auto-heal-reserved", HealPriority::Low, HealRequestSource::AutoHeal))
            .await
            .expect("AutoHeal should consume its reserved slot"),
        HealAdmissionResult::Accepted
    );
}

#[tokio::test]
async fn test_queue_size_four_keeps_mrf_and_each_best_effort_source() {
    let manager = HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            queue_size: 4,
            ..HealConfig::default()
        }),
    );

    assert_eq!(
        manager
            .submit_heal_request(bucket_request("mrf", HealPriority::Normal, HealRequestSource::Mrf))
            .await
            .expect("MRF should retain one queue slot"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("scanner", HealPriority::Low, HealRequestSource::Scanner))
            .await
            .expect("Scanner should use its source slot"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("read-repair", HealPriority::Low, HealRequestSource::ReadRepair))
            .await
            .expect("ReadRepair should use its source slot"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("auto-heal", HealPriority::Low, HealRequestSource::AutoHeal))
            .await
            .expect("AutoHeal should use its source slot"),
        HealAdmissionResult::Accepted
    );
}

#[tokio::test]
async fn test_high_priority_mrf_bypasses_best_effort_reserve() {
    let manager = HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            queue_size: 10,
            ..HealConfig::default()
        }),
    );

    for index in 0..7 {
        assert_eq!(
            manager
                .submit_heal_request(bucket_request(&format!("mrf-{index}"), HealPriority::Normal, HealRequestSource::Mrf))
                .await
                .expect("normal MRF request should be admitted before the reserve"),
            HealAdmissionResult::Accepted
        );
    }
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("urgent-mrf", HealPriority::Urgent, HealRequestSource::Mrf))
            .await
            .expect("urgent MRF admission should return a typed result"),
        HealAdmissionResult::Accepted
    );
}

#[tokio::test]
async fn test_high_priority_best_effort_bypasses_source_quota() {
    let manager = HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            queue_size: 10,
            ..HealConfig::default()
        }),
    );

    for index in 0..7 {
        assert_eq!(
            manager
                .submit_heal_request(bucket_request(&format!("mrf-{index}"), HealPriority::Normal, HealRequestSource::Mrf))
                .await
                .expect("normal MRF request should be admitted before the reserve"),
            HealAdmissionResult::Accepted
        );
    }
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("scanner-low", HealPriority::Low, HealRequestSource::Scanner))
            .await
            .expect("low Scanner request should be admitted into its source slot"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("scanner-high", HealPriority::High, HealRequestSource::Scanner))
            .await
            .expect("high Scanner retry should bypass its low-priority quota"),
        HealAdmissionResult::Accepted
    );
}

#[tokio::test]
async fn test_submit_heal_request_accepts_admin_high_under_pressure() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            queue_size: 10,
            ..HealConfig::default()
        }),
    );

    for index in 0..7 {
        assert_eq!(
            manager
                .submit_heal_request(bucket_request(
                    &format!("queued-{index}"),
                    HealPriority::Normal,
                    HealRequestSource::Internal,
                ))
                .await
                .expect("seed request should be accepted"),
            HealAdmissionResult::Accepted
        );
    }

    let admission = manager
        .submit_heal_request(bucket_request("admin", HealPriority::High, HealRequestSource::Admin))
        .await
        .expect("admin admission should return a result");

    assert_eq!(admission, HealAdmissionResult::Accepted);
    assert_eq!(manager.get_queue_length().await, 8);
}

#[tokio::test]
async fn test_admin_normal_displaces_best_effort_when_queue_is_full() {
    let manager = HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            queue_size: 10,
            ..HealConfig::default()
        }),
    );

    for index in 0..7 {
        assert_eq!(
            manager
                .submit_heal_request(bucket_request(&format!("mrf-{index}"), HealPriority::Normal, HealRequestSource::Mrf))
                .await
                .expect("MRF request should be queued"),
            HealAdmissionResult::Accepted
        );
    }
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("scanner", HealPriority::Low, HealRequestSource::Scanner))
            .await
            .expect("Scanner request should be queued"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("read-repair", HealPriority::Low, HealRequestSource::ReadRepair))
            .await
            .expect("ReadRepair request should be queued"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("auto-heal", HealPriority::Low, HealRequestSource::AutoHeal))
            .await
            .expect("AutoHeal request should be queued"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(bucket_request("admin", HealPriority::Normal, HealRequestSource::Admin))
            .await
            .expect("admin admission should return a typed result"),
        HealAdmissionResult::Accepted
    );
}

#[tokio::test]
async fn test_mainline_throttle_delays_background_heal_start() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let provider: WorkloadSnapshotProviderRef = Arc::new(FixedWorkloadProvider {
        class: WorkloadClass::ForegroundRead,
        active: 8,
        limit: 10,
        state: AdmissionState::Open,
    });
    let manager = HealManager::new_with_workload_provider_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            max_concurrent_heals: 1,
            mainline_throttle_enable: true,
            mainline_read_utilization_high_percent: 80,
            mainline_write_utilization_high_percent: 80,
            mainline_max_sleep: Duration::from_millis(1),
            ..HealConfig::default()
        }),
        Some(provider),
    );

    manager
        .submit_heal_request(bucket_request("read-repair", HealPriority::Normal, HealRequestSource::ReadRepair))
        .await
        .expect("read repair request should be queued");

    process_manager_queue_once(&manager).await;

    assert_eq!(manager.get_queue_length().await, 1);
    assert_eq!(manager.get_active_task_count().await, 0);
}

#[tokio::test]
async fn test_mainline_throttle_delays_background_heal_start_under_write_pressure() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let provider: WorkloadSnapshotProviderRef = Arc::new(FixedWorkloadProvider {
        class: WorkloadClass::ForegroundWrite,
        active: 9,
        limit: 10,
        state: AdmissionState::Open,
    });
    let manager = HealManager::new_with_workload_provider_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            max_concurrent_heals: 1,
            mainline_throttle_enable: true,
            mainline_read_utilization_high_percent: 80,
            mainline_write_utilization_high_percent: 80,
            mainline_max_sleep: Duration::from_millis(1),
            ..HealConfig::default()
        }),
        Some(provider),
    );

    manager
        .submit_heal_request(bucket_request("read-repair", HealPriority::Normal, HealRequestSource::ReadRepair))
        .await
        .expect("read repair request should be queued");

    process_manager_queue_once(&manager).await;

    assert_eq!(manager.get_queue_length().await, 1);
    assert_eq!(manager.get_active_task_count().await, 0);
}

#[tokio::test]
async fn test_mainline_throttle_allows_admin_high_start() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let provider: WorkloadSnapshotProviderRef = Arc::new(FixedWorkloadProvider {
        class: WorkloadClass::ForegroundRead,
        active: 10,
        limit: 10,
        state: AdmissionState::Saturated,
    });
    let manager = HealManager::new_with_workload_provider_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            max_concurrent_heals: 1,
            mainline_throttle_enable: true,
            mainline_read_utilization_high_percent: 80,
            mainline_write_utilization_high_percent: 80,
            mainline_max_sleep: Duration::from_millis(1),
            ..HealConfig::default()
        }),
        Some(provider),
    );

    manager
        .submit_heal_request(bucket_request("admin", HealPriority::High, HealRequestSource::Admin))
        .await
        .expect("admin request should be queued");

    process_manager_queue_once(&manager).await;

    assert_eq!(manager.get_queue_length().await, 0);
}

#[tokio::test]
async fn configured_task_timeout_applies_only_when_request_timeout_is_absent() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            max_concurrent_heals: 1,
            task_timeout: Duration::ZERO,
            ..HealConfig::default()
        }),
    );

    let mut defaulted = bucket_request("defaulted-timeout", HealPriority::Normal, HealRequestSource::Admin);
    defaulted.options.timeout = None;
    let defaulted_id = defaulted.id.clone();
    manager
        .submit_heal_request(defaulted)
        .await
        .expect("request without timeout should be queued");
    process_manager_queue_once(&manager).await;
    let defaulted_status = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if let Ok(status @ HealTaskStatus::Timeout) = manager.get_task_status(&defaulted_id).await {
                break status;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("configured timeout should finish the task");
    assert_eq!(defaulted_status, HealTaskStatus::Timeout);
    assert!(manager.retrying_heals.lock().await.get(&defaulted_id).is_none());

    let mut explicit = bucket_request("explicit-timeout", HealPriority::Normal, HealRequestSource::Admin);
    explicit.options.timeout = Some(Duration::from_secs(60));
    let explicit_id = explicit.id.clone();
    manager
        .submit_heal_request(explicit)
        .await
        .expect("request with explicit timeout should be queued");
    process_manager_queue_once(&manager).await;
    let explicit_status = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if let Ok(status @ HealTaskStatus::Completed) = manager.get_task_status(&explicit_id).await {
                break status;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("explicit timeout request should finish without using the zero default");
    // Generation-bound admin tasks reach the successful mock heal without a namespace preflight.
    assert_eq!(explicit_status, HealTaskStatus::Completed);
}

#[tokio::test]
async fn automatic_erasure_set_heal_keeps_its_own_retry_budget_past_the_task_deadline() {
    let manager = HealManager::new_without_root_recovery_for_test(
        Arc::new(MockStorage),
        Some(HealConfig {
            task_timeout: Duration::ZERO,
            ..Default::default()
        }),
    );
    manager.config.write().await.mainline_throttle_enable = false;
    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: Vec::new(),
            set_disk_id: "pool_0_set_1".to_string(),
        },
        HealOptions {
            pool_index: Some(0),
            set_index: Some(1),
            ..HealOptions::default()
        },
        HealPriority::Low,
    );
    request.source = HealRequestSource::AutoHeal;
    let task_id = request.id.clone();
    manager
        .queued_pool_metadata
        .lock()
        .insert(task_id.clone(), vec![("http://node-a:9000/disk".to_string(), Uuid::new_v4())]);
    manager
        .submit_heal_request(request)
        .await
        .expect("automatic erasure-set heal should be queued");

    process_manager_queue_once(&manager).await;

    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if manager
                .heal_queue
                .lock()
                .await
                .requests()
                .any(|queued| queued.id == task_id && queued.retry_attempts == 1)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("automatic erasure-set heal should reach its own transient retry instead of the generic deadline");
    assert!(
        !matches!(manager.get_task_status(&task_id).await, Ok(HealTaskStatus::Timeout)),
        "the generic task deadline must not abort an automatic erasure-set heal"
    );
    manager.cancel_task(&task_id).await.expect("cancel the queued retry");
}

#[tokio::test]
async fn test_force_start_bypasses_duplicate_and_full_admission() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            queue_size: 1,
            low_priority_drop_when_full: true,
            ..HealConfig::default()
        }),
    );

    let normal = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );
    let mut forced_duplicate = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );
    forced_duplicate.force_start = true;

    let subsequent_duplicate = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );

    assert_eq!(
        manager
            .submit_heal_request(normal)
            .await
            .expect("first request should be accepted"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(forced_duplicate)
            .await
            .expect("force start should bypass duplicate/full policy"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(subsequent_duplicate)
            .await
            .expect("subsequent non-force duplicate should be merged"),
        HealAdmissionResult::Merged
    );
}

#[tokio::test]
async fn test_force_start_marks_dedup_key_for_future_duplicates() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(
        storage,
        Some(HealConfig {
            queue_size: 1,
            ..HealConfig::default()
        }),
    );

    let normal = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );
    let mut forced = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );
    forced.force_start = true;
    let duplicate = HealRequest::new(
        HealType::Bucket {
            bucket: "bucket".to_string(),
        },
        HealOptions::default(),
        HealPriority::Low,
    );

    assert_eq!(
        manager
            .submit_heal_request(normal)
            .await
            .expect("first request should be accepted"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(forced)
            .await
            .expect("forced request should bypass duplicate/full admission"),
        HealAdmissionResult::Accepted
    );
    assert_eq!(
        manager
            .submit_heal_request(duplicate)
            .await
            .expect("non-forced duplicate should merge while forced request is queued"),
        HealAdmissionResult::Merged
    );
}

#[tokio::test]
async fn same_request_id_replay_reuses_existing_task_without_force_start_duplication() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let manager = HealManager::new_without_root_recovery_for_test(storage, None);

    let mut original = admin_prefix_request("bucket", "logs/");
    original.force_start = true;
    let original_id = original.id.clone();
    let accepted = manager
        .submit_heal_request_with_receipt(original.clone())
        .await
        .expect("original forceStart request should queue");
    assert_eq!(accepted.result, HealAdmissionResult::Accepted);
    assert_eq!(accepted.task_id, original_id);

    let replayed = manager
        .submit_heal_request_with_receipt(original.clone())
        .await
        .expect("same request id and payload should reuse the existing task");
    assert_eq!(replayed.result, HealAdmissionResult::Accepted);
    assert_eq!(replayed.task_id, original_id);
    assert_eq!(
        manager.get_queue_length().await,
        1,
        "exact forceStart replay must not create a second queued task"
    );

    let mut changed = original;
    changed.options.remove_corrupted = true;
    let changed = manager
        .submit_heal_request_with_receipt(changed)
        .await
        .expect("same request id with a changed payload should fail closed");
    assert_eq!(changed.result, HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning));
    assert_eq!(changed.task_id, original_id);
    assert_eq!(
        manager.get_queue_length().await,
        1,
        "same-id conflict must not displace or duplicate the original task"
    );
}

#[test]
fn test_running_heal_set_counts_groups_set_scoped_tasks() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let erasure_task = Arc::new(HealTask::from_request(
        HealRequest::new(
            HealType::ErasureSet {
                buckets: vec!["bucket".to_string()],
                set_disk_id: "pool_0_set_1".to_string(),
            },
            HealOptions::default(),
            HealPriority::Normal,
        ),
        storage.clone(),
    ));
    let scoped_options = HealOptions {
        pool_index: Some(0),
        set_index: Some(1),
        ..Default::default()
    };
    let scoped_object_task = Arc::new(HealTask::from_request(
        HealRequest::new(
            HealType::Object {
                bucket: "bucket".to_string(),
                object: "scoped-object".to_string(),
                version_id: None,
            },
            scoped_options,
            HealPriority::Normal,
        ),
        storage.clone(),
    ));
    let object_task = Arc::new(HealTask::from_request(
        HealRequest::new(
            HealType::Object {
                bucket: "bucket".to_string(),
                object: "object".to_string(),
                version_id: None,
            },
            HealOptions::default(),
            HealPriority::Normal,
        ),
        storage,
    ));

    let mut active = HashMap::new();
    active.insert(erasure_task.id.clone(), erasure_task);
    active.insert(scoped_object_task.id.clone(), scoped_object_task);
    active.insert(object_task.id.clone(), object_task);

    let counts = running_heal_set_counts(&active);
    assert_eq!(counts.get("pool_0_set_1"), Some(&2));
    assert_eq!(counts.len(), 1);
}

#[test]
fn test_heal_config_respects_feature_flags() {
    temp_env::with_vars(
        [
            (rustfs_config::ENV_HEAL_EVENT_DRIVEN_SCHEDULER_ENABLE, Some("false")),
            (rustfs_config::ENV_HEAL_SET_BULKHEAD_ENABLE, Some("false")),
            (rustfs_config::ENV_HEAL_PAGE_PARALLEL_ENABLE, Some("false")),
        ],
        || {
            let config = HealConfig::default();
            assert!(!config.event_driven_scheduler_enable);
            assert!(!config.set_bulkhead_enable);
            assert!(!config.page_parallel_enable);
        },
    );
}

#[test]
fn admin_bucket_discovery_retries_keep_the_existing_budget() {
    let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
    let mut request = HealRequest::new(HealType::Cluster, HealOptions::default(), HealPriority::Normal);
    request.source = HealRequestSource::Admin;
    let id = request.id.clone();
    let error = Err(Error::BucketDiscoveryIncomplete);
    for attempt in 1..=MAX_RECOVERABLE_HEAL_RETRIES {
        let task = HealTask::from_request(request, storage.clone());
        let (retry, delay, _) = retry_request_for_result(&task, &error).expect("discovery can recover within budget");
        assert_eq!(retry.id, id);
        assert_eq!(retry.retry_attempts, attempt);
        assert!(delay > Duration::ZERO);
        request = retry;
    }
    let task = HealTask::from_request(request, storage);
    assert!(
        retry_request_for_result(&task, &error).is_none(),
        "persistent incompleteness must terminate"
    );
}

async fn check_node_admission_task_retry(source: HealRequestSource) {
    use crate::heal::outcome::HealFailureClass;
    use crate::heal::storage::ECStoreHealStorage;
    use crate::heal::storage_api::owner::{PhysicalDiskSample, PhysicalDiskSampler};
    use rustfs_concurrency::adaptive::{FeedbackController, FeedbackObservation, NodeAdmission, ResourcePressure};
    use rustfs_heal_contracts::heal_channel::HealScanMode;
    use std::num::NonZeroU16;

    let root = TempDir::new().expect("isolated real storage");
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .base_dir(root.path())
        .build()
        .await;
    env.make_bucket("admission-retry", false).await;
    env.put_object_bytes("admission-retry", "existing", b"repair me".to_vec())
        .await;
    let mut physical = PhysicalDiskSampler::default();
    physical.publish(
        PhysicalDiskSample::collect(&env.ecstore).with_test_single_device(),
        ResourcePressure::Unknown,
    );
    assert!(
        env.ecstore
            .physical_heal_plan("existing", &Default::default())
            .expect("fixture placement")
            .is_some(),
        "physical discovery must be ready before testing node capacity"
    );
    let gate = NodeAdmission::new(NonZeroU16::new(1).expect("one node unit"));
    let storage: Arc<dyn HealStorageAPI> =
        Arc::new(ECStoreHealStorage::new(env.ecstore.clone()).with_admission(Some(gate.clone())));
    let mut request = HealRequest::object("admission-retry".to_string(), "existing".to_string(), None);
    request.source = source;
    request.options.scan_mode = HealScanMode::Deep;
    let task = HealTask::from_request(request, storage.clone());
    let result = task.execute().await;
    let error = result
        .as_ref()
        .expect_err("closed node admission must defer an existing object");
    assert!(
        matches!(error, Error::TransientSkip { .. }),
        "typed resource deferral must survive HealTask: {error:?}"
    );
    assert!(error.is_recoverable_heal());
    let outcome = task.get_outcome().await;
    assert_eq!(outcome.objects.len(), 1);
    assert_eq!(
        outcome.objects[0].disposition,
        HealObjectDisposition::Failed(HealFailureClass::Recoverable)
    );
    assert_eq!(gate.completed(), Some(0));
    let (retry, delay, _) = retry_request_for_result_with_budget(&task, &result)
        .await
        .expect("scheduler must retain retry responsibility");
    assert_eq!(retry.id, task.id);
    assert_eq!(retry.source, source);
    assert_eq!(retry.priority, task.priority);
    assert_eq!(retry.retry_attempts, 1);
    assert!(delay > Duration::ZERO);
    gate.update(
        &mut FeedbackController::new(),
        Some(FeedbackObservation {
            generation: 1,
            max_concurrency: 1,
            pressure: ResourcePressure::Unknown,
            completed_units: None,
        }),
    );
    physical.publish(
        PhysicalDiskSample::collect(&env.ecstore).with_test_single_device(),
        ResourcePressure::Unknown,
    );
    let retried = HealTask::from_request(retry, storage);
    retried
        .execute()
        .await
        .expect("restored node capacity lets the same real repair finish");
    assert_eq!(gate.completed(), Some(1));
    assert_eq!(gate.snapshot().active, 0);
    let outcome = retried.get_outcome().await;
    assert_eq!(outcome.objects.len(), 1);
    // The default fixture writes legacy metadata without an independent
    // integrity identity. Admission recovery must not turn that into proof.
    assert_eq!(outcome.objects[0].disposition, HealObjectDisposition::Unknown);
    assert_eq!(
        outcome.objects[0].detail.as_deref(),
        Some(rustfs_heal_contracts::heal_channel::LEGACY_OBJECT_IDENTITY_UNVERIFIED_DETAIL)
    );
    assert_eq!(outcome.counters.failed, 0);
    assert_eq!(outcome.counters.unknown, 1);
}

fn run_node_admission_task_retry(source: HealRequestSource) {
    // Match the existing real-storage heal fixture's bounded stack budget.
    const STACK_SIZE: usize = 8 * 1024 * 1024;
    std::thread::Builder::new()
        .name("node-admission-real-storage".to_owned())
        .stack_size(STACK_SIZE)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(STACK_SIZE)
                .enable_all()
                .build()
                .expect("node-admission storage runtime");
            runtime.block_on(check_node_admission_task_retry(source));
        })
        .expect("node-admission test thread")
        .join()
        .expect("node-admission test must finish");
}

#[test]
#[serial_test::serial]
fn node_admission_scanner_task_stays_retryable_and_finishes_after_recovery() {
    // The test store replaces the local disk inventory used by the replacement scanner.
    if crate::tests::run_isolated(module_path!(), "node_admission_scanner_task_stays_retryable_and_finishes_after_recovery") {
        return;
    }
    run_node_admission_task_retry(HealRequestSource::Scanner);
}

#[test]
#[serial_test::serial]
fn node_admission_read_repair_task_stays_retryable_and_finishes_after_recovery() {
    // The test store replaces the local disk inventory used by the replacement scanner.
    if crate::tests::run_isolated(
        module_path!(),
        "node_admission_read_repair_task_stays_retryable_and_finishes_after_recovery",
    ) {
        return;
    }
    run_node_admission_task_retry(HealRequestSource::ReadRepair);
}
