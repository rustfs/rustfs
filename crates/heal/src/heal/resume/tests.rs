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

use super::checkpoint::CURRENT_CHECKPOINT_SCHEMA;
use super::replacement::ReplacementCompletionProof;
use super::*;

mod checkpoint_diagnostics;

pub(super) async fn schema_test_disk() -> (tempfile::TempDir, DiskStore) {
    use super::super::{DiskOption, Endpoint, new_disk};

    let temp_dir = tempfile::TempDir::new().expect("create schema test directory");
    let endpoint = Endpoint::try_from(temp_dir.path().to_string_lossy().as_ref()).expect("create schema test disk endpoint");
    let disk = new_disk(
        &endpoint,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .expect("create schema test disk");
    match disk.make_volume(RUSTFS_META_BUCKET).await {
        Ok(()) | Err(DiskError::VolumeExists) => {}
        Err(error) => panic!("create metadata volume: {error}"),
    }
    match disk.make_volume(&format!("{RUSTFS_META_BUCKET}/{BUCKET_META_PREFIX}")).await {
        Ok(()) | Err(DiskError::VolumeExists) => {}
        Err(error) => panic!("create resume metadata volume: {error}"),
    }

    (temp_dir, disk)
}

#[tokio::test]
async fn test_resume_state_creation() {
    let task_id = ResumeUtils::generate_task_id();
    let buckets = vec!["bucket1".to_string(), "bucket2".to_string()];
    let state = ResumeState::new(task_id.clone(), "erasure_set".to_string(), "pool_0_set_0".to_string(), buckets);

    assert_eq!(state.task_id, task_id);
    assert_eq!(state.task_type, "erasure_set");
    assert!(!state.completed);
    assert_eq!(state.processed_objects, 0);
    assert_eq!(state.pending_buckets.len(), 2);
}

#[test]
fn replacement_intent_binds_a_generation_before_format() {
    let state = ResumeState::replacement_intent(
        "generation-a".to_string(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket-a".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    );

    assert_eq!(state.replacement_generation.as_deref(), Some("generation-a"));
    assert_eq!(state.replacement_phase, ReplacementPhase::Intent);
    assert_eq!(state.replacement_targets, ["replacement-a"]);
    assert!(state.resume_cursor.is_none(), "a new replacement must start from the beginning");

    let mut state = state;
    state.complete_bucket("bucket-a");
    assert_eq!(
        state.replacement_buckets,
        ["bucket-a"],
        "recovery must retain the original positional bucket plan"
    );
}

fn replacement_candidate_state(task_id: &str) -> ResumeState {
    ResumeState::replacement_intent(
        task_id.to_string(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket-a".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
}

#[test]
fn replacement_recovery_distinguishes_a_committed_transfer_from_an_exhausted_generation() {
    let successor = Uuid::new_v4().to_string();
    let mut transferred = replacement_candidate_state(&Uuid::new_v4().to_string());
    transferred.replacement_phase = ReplacementPhase::Abandoned;
    transferred.replacement_handoff = Some(ReplacementHandoff {
        phase: ReplacementHandoffPhase::Committed,
        link: ReplacementHandoffLink {
            transaction_id: Uuid::new_v4().to_string(),
            predecessor: transferred.task_id.clone(),
            successor: successor.clone(),
            set_disk_id: transferred.set_disk_id.clone(),
            source_sha256: vec![0; 32],
            targets: transferred.replacement_target_identities.clone(),
            expected_markers: vec![None],
            buckets: transferred.replacement_buckets.clone(),
        },
    });
    let record = ReplacementRecoveryRecord::from_state(transferred).expect("replacement record");
    assert_eq!(record.state, ReplacementRecoveryState::Transferred);
    assert_eq!(record.successor_task_id.as_deref(), Some(successor.as_str()));
    assert!(record.reason.is_some_and(|reason| reason.contains(&successor)));

    let mut legacy = replacement_candidate_state(&Uuid::new_v4().to_string());
    legacy.replacement_phase = ReplacementPhase::Abandoned;
    legacy.replacement_legacy_successor = Some(successor.clone());
    let record = ReplacementRecoveryRecord::from_state(legacy).expect("replacement record");
    assert_eq!(record.state, ReplacementRecoveryState::Transferred);
    assert_eq!(record.successor_task_id, Some(successor));

    let mut abandoned = replacement_candidate_state(&Uuid::new_v4().to_string());
    abandoned.replacement_phase = ReplacementPhase::Abandoned;
    let record = ReplacementRecoveryRecord::from_state(abandoned).expect("replacement record");
    assert_eq!(record.state, ReplacementRecoveryState::Unrecoverable);
    assert_eq!(record.successor_task_id, None);

    let mut exhausted = replacement_candidate_state(&Uuid::new_v4().to_string());
    exhausted.retry_count = exhausted.max_retries;
    let record = ReplacementRecoveryRecord::from_state(exhausted).expect("replacement record");
    assert_eq!(record.state, ReplacementRecoveryState::Unrecoverable);
    assert_eq!(record.successor_task_id, None);
}

#[test]
fn replacement_recovery_merges_same_generation_replicas() {
    let task_id = Uuid::new_v4().to_string();
    let mut stale = replacement_candidate_state(&task_id);
    stale.replacement_revision = 4;
    let mut current = None;
    merge_replacement_recovery_candidate(
        &mut current,
        ReplacementRecoveryCandidate::new(stale, "http://survivor-a/recovery", false).expect("valid candidate"),
    )
    .expect("first candidate should be admitted");

    let mut latest = replacement_candidate_state(&task_id);
    latest.replacement_revision = 5;
    latest.processed_objects = 7;
    latest.dangling_delete_retry_not_before = Some(4_000_000_000);
    merge_replacement_recovery_candidate(
        &mut current,
        ReplacementRecoveryCandidate::new(latest, "http://survivor-b/recovery", true).expect("valid candidate"),
    )
    .expect("same generation replica should be merged");

    let selected = current.expect("a canonical candidate should remain");
    assert_eq!(selected.state.replacement_revision, 5);
    assert_eq!(selected.state.processed_objects, 7);
    assert_eq!(selected.state.dangling_delete_retry_not_before, Some(4_000_000_000));
    assert_eq!(selected.anchor, "http://survivor-b/recovery");
}

#[test]
fn replacement_recovery_rejects_ambiguous_equal_revision_copies() {
    let task_id = Uuid::new_v4().to_string();
    let mut left = replacement_candidate_state(&task_id);
    left.replacement_revision = 2;
    let mut right = left.clone();
    right.processed_objects = 1;
    let mut current = None;
    merge_replacement_recovery_candidate(
        &mut current,
        ReplacementRecoveryCandidate::new(left, "survivor-a", false).expect("valid candidate"),
    )
    .expect("first candidate should be admitted");
    let error = merge_replacement_recovery_candidate(
        &mut current,
        ReplacementRecoveryCandidate::new(right, "survivor-b", false).expect("valid candidate"),
    )
    .expect_err("equal revisions with divergent progress must remain a typed conflict");
    assert!(matches!(error, Error::ReplacementGenerationConflict { .. }));
}

#[test]
fn replacement_recovery_rejects_divergent_grace_deadlines_at_the_same_revision() {
    let task_id = Uuid::new_v4().to_string();
    let left = replacement_candidate_state(&task_id);
    let mut right = left.clone();
    right.dangling_delete_retry_not_before = Some(4_000_000_000);
    let mut current = Some(ReplacementRecoveryCandidate::new(left, "survivor-a", true).expect("valid candidate"));
    let error = merge_replacement_recovery_candidate(
        &mut current,
        ReplacementRecoveryCandidate::new(right, "survivor-b", false).expect("valid deferred candidate"),
    )
    .expect_err("different deadlines at the same revision must remain a conflict");
    assert!(matches!(error, Error::ReplacementGenerationConflict { .. }));
}

#[test]
fn replacement_recovery_rejects_different_generation_binding() {
    let task_id = Uuid::new_v4().to_string();
    let first = replacement_candidate_state(&task_id);
    let mut second = first.clone();
    second.replacement_targets = vec!["replacement-b".to_string()];
    second.replacement_target_identities[0].endpoint = "replacement-b".to_string();
    let mut current = None;
    merge_replacement_recovery_candidate(
        &mut current,
        ReplacementRecoveryCandidate::new(first, "survivor-a", true).expect("valid candidate"),
    )
    .expect("first candidate should be admitted");
    let error = merge_replacement_recovery_candidate(
        &mut current,
        ReplacementRecoveryCandidate::new(second, "survivor-b", true).expect("candidate shape is still valid"),
    )
    .expect_err("different target slots must not be merged");
    assert!(matches!(error, Error::ReplacementGenerationConflict { .. }));
}

#[test]
fn exhausted_replacement_is_probeable_without_losing_failed_progress() {
    let task_id = Uuid::new_v4().to_string();
    let mut state = replacement_candidate_state(&task_id);
    state.replacement_phase = ReplacementPhase::Rebuilding;
    state.retry_count = state.max_retries;
    state.skipped_objects = 24;
    assert!(replacement_retry_is_exhausted_active(&state));

    state.failed_objects = 1;
    assert!(replacement_retry_is_exhausted_active(&state));
}

#[test]
fn exhausted_legacy_transient_skip_is_rearmed_only_once() {
    let task_id = Uuid::new_v4().to_string();
    let mut state = replacement_candidate_state(&task_id);
    state.replacement_phase = ReplacementPhase::Rebuilding;
    state.retry_count = state.max_retries;
    state.error_message = Some(
        "Transient heal skip: Replacement erasure set heal incomplete: 0 bucket(s) failed, 0 object(s) failed, 24 object(s) skipped; retry scheduled"
            .to_string(),
    );
    state.replacement_legacy_retry_compatibility_done = false;
    assert!(replacement_retry_is_legacy_transient_skip(&state));

    state.replacement_legacy_retry_compatibility_done = true;
    assert!(!replacement_retry_is_legacy_transient_skip(&state));
}

#[test]
fn readiness_aware_retry_marker_defaults_old_schema_seven_intents_to_legacy() {
    let task_id = Uuid::new_v4().to_string();
    let current = replacement_candidate_state(&task_id);
    assert!(current.replacement_legacy_retry_compatibility_done);

    let mut encoded = serde_json::to_value(current).expect("serialize current replacement intent");
    encoded
        .as_object_mut()
        .expect("replacement intent is a JSON object")
        .remove("replacement_legacy_retry_compatibility_done");
    let legacy: ResumeState = serde_json::from_value(encoded).expect("deserialize prior schema-seven replacement intent");

    assert!(!legacy.replacement_legacy_retry_compatibility_done);
}

#[tokio::test]
async fn replacement_terminal_phases_are_durable() {
    use super::super::{DiskOption, Endpoint, new_disk};
    use tempfile::TempDir;

    let temp_dir = TempDir::new().expect("create replacement phase test directory");
    let endpoint = Endpoint::try_from(temp_dir.path().to_string_lossy().as_ref()).expect("create test disk endpoint");
    let disk = new_disk(
        &endpoint,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .expect("create test disk");
    match disk.make_volume(RUSTFS_META_BUCKET).await {
        Ok(()) | Err(DiskError::VolumeExists) => {}
        Err(err) => panic!("create metadata volume for replacement phase test: {err}"),
    }

    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("replacement intent should persist");
    manager.state.write().await.dangling_delete_retry_not_before = Some(4_000_000_000);
    manager
        .mark_replacement_completed_and_verified()
        .await
        .expect("completion and verified phase must persist together");

    let verified = ResumeManager::load_replacement_intent(disk.clone(), &task_id)
        .await
        .expect("verified phase must survive a restart")
        .get_state()
        .await;
    assert!(verified.completed);
    assert_eq!(verified.replacement_phase, ReplacementPhase::Verified);
    assert_eq!(verified.dangling_delete_retry_not_before, None);

    let resumed = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["ignored-after-restart".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("verified replacement must be reopenable for terminal cleanup");
    assert_eq!(
        resumed.get_state().await.replacement_buckets,
        ["bucket"],
        "terminal recovery must preserve the original generation bucket plan"
    );

    manager
        .mark_replacement_cleanup_pending()
        .await
        .expect("cleanup-pending phase must persist after marker removal");
    let cleanup_pending = ResumeManager::load_replacement_intent(disk, &task_id)
        .await
        .expect("cleanup-pending phase must survive a restart")
        .get_state()
        .await;
    assert!(cleanup_pending.completed);
    assert_eq!(cleanup_pending.replacement_phase, ReplacementPhase::CleanupPending);
}

#[tokio::test]
async fn replacement_proof_before_verified_state_is_reconciled_after_restart() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("replacement intent should persist");

    let proof = ReplacementCompletionProof::from_state(&manager.get_state().await, 42)
        .expect("active replacement state should build a completion proof");
    let proof_path = replacement_completion_proof_path(&task_id);
    disk.write_all(
        RUSTFS_META_BUCKET,
        proof_path.to_str().expect("completion proof path must be UTF-8"),
        serde_json::to_vec(&proof)
            .expect("completion proof fixture should serialize")
            .into(),
    )
    .await
    .expect("proof-first crash fixture should persist");

    let recovered = ResumeManager::load_replacement_intent(disk.clone(), &task_id)
        .await
        .expect("matching completion proof must prevent another rebuild")
        .get_state()
        .await;
    assert!(recovered.completed);
    assert_eq!(recovered.replacement_phase, ReplacementPhase::Verified);
    assert_eq!(recovered.last_update, proof.verified_at);

    let records = ResumeUtils::get_replacement_recovery_records(&disk)
        .await
        .expect("reconciled replacement state should be observable");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].state, ReplacementRecoveryState::CleanupPending);
}

#[tokio::test]
async fn replacement_proof_conflicting_with_active_state_fails_closed_after_restart() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("replacement intent should persist");

    let mut proof = ReplacementCompletionProof::from_state(&manager.get_state().await, 42)
        .expect("active replacement state should build a completion proof");
    proof.set_disk_id = "pool_0_set_1".to_string();
    let proof_path = replacement_completion_proof_path(&task_id);
    disk.write_all(
        RUSTFS_META_BUCKET,
        proof_path.to_str().expect("completion proof path must be UTF-8"),
        serde_json::to_vec(&proof)
            .expect("completion proof fixture should serialize")
            .into(),
    )
    .await
    .expect("conflicting proof fixture should persist");

    let error = match ResumeManager::load_replacement_intent(disk, &task_id).await {
        Ok(_) => panic!("a mismatched proof must not permit another rebuild"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("does not match active intent"));
}

#[tokio::test]
async fn replacement_intent_is_not_an_ordinary_resumable_task() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("replacement intent should persist in its isolated namespace");

    assert!(
        !ResumeManager::has_resume_state(&disk, &task_id).await,
        "an old ordinary-resume lookup must not discover a replacement intent"
    );
    assert!(ResumeManager::has_replacement_intent(&disk, &task_id).await);
    assert!(
        !ResumeUtils::get_resumable_tasks(&disk)
            .await
            .expect("ordinary resume listing should succeed")
            .contains(&task_id),
        "the old filename enumeration must not return replacement work"
    );
    assert_eq!(
        ResumeUtils::get_replacement_intent_tasks(&disk)
            .await
            .expect("replacement intent listing should succeed"),
        vec![task_id.clone()]
    );
    assert_eq!(
        ResumeManager::load_replacement_intent(disk, &task_id)
            .await
            .expect("new replacement reader should load the isolated state")
            .get_state()
            .await,
        manager.get_state().await
    );
}

#[tokio::test]
async fn replacement_intent_recovers_from_torn_publication_before_formatting() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let intent_path = ResumeStateFile::ReplacementIntent.path(&task_id);
    disk.write_all(
        RUSTFS_META_BUCKET,
        intent_path.to_str().expect("replacement intent path must be UTF-8"),
        b"{torn replacement intent".as_slice().into(),
    )
    .await
    .expect("torn replacement intent fixture should persist");

    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("a retry must atomically replace only a torn pre-format intent");

    let recovered = ResumeManager::load_replacement_intent(disk, &task_id)
        .await
        .expect("recovered intent should be readable after restart")
        .get_state()
        .await;
    assert_eq!(recovered, manager.get_state().await);
    assert_eq!(recovered.replacement_phase, ReplacementPhase::Intent);
}

#[tokio::test]
async fn torn_intent_recovery_cas_preserves_a_concurrent_valid_binding() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let intent_path = ResumeStateFile::ReplacementIntent.path(&task_id);
    let intent_path = intent_path.to_str().expect("replacement intent path must be UTF-8");
    let torn = EcstoreDiskBytes::from_static(b"{torn replacement intent");
    disk.write_all(RUSTFS_META_BUCKET, intent_path, torn)
        .await
        .expect("torn intent fixture should persist");

    let expected = ResumeManager::torn_replacement_intent_bytes(&disk, &task_id)
        .await
        .expect("torn intent should be recoverable before a seal exists")
        .expect("torn intent bytes should be retained as the CAS precondition");
    let winner = ResumeState::replacement_intent(
        task_id.clone(),
        "erasure_set".to_string(),
        "pool_0_set_winner".to_string(),
        vec!["winner-bucket".to_string()],
        vec!["replacement-winner".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-winner".to_string(),
            canonical_path: "/mnt/replacement-winner".to_string(),
            physical_device_ids: vec!["device-winner".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    );
    let winner_bytes = EcstoreDiskBytes::from(serde_json::to_vec(&winner).expect("winner intent should serialize"));
    disk.write_all(RUSTFS_META_BUCKET, intent_path, winner_bytes.clone())
        .await
        .expect("concurrent valid intent fixture should persist");

    let loser = ResumeManager {
        disk: disk.clone(),
        state: Arc::new(RwLock::new(ResumeState::replacement_intent(
            task_id.clone(),
            "erasure_set".to_string(),
            "pool_0_set_loser".to_string(),
            vec!["loser-bucket".to_string()],
            vec!["replacement-loser".to_string()],
            vec![ReplacementTargetIdentity {
                endpoint: "replacement-loser".to_string(),
                canonical_path: "/mnt/replacement-loser".to_string(),
                physical_device_ids: vec!["device-loser".to_string()],
                filesystem_identity: "4:5:6".to_string(),
            }],
        ))),
        throttle: Mutex::new(PersistThrottle::new()),
        persistence_lock: tokio::sync::Mutex::new(()),
        state_file: ResumeStateFile::ReplacementIntent,
        runtime: HealRuntime::prod(),
    };
    let error = match loser.publish_new_replacement_intent(Some(expected)).await {
        Ok(()) => panic!("a stale torn-intent recovery must not overwrite a concurrent valid binding"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("changed before publication"));
    assert_eq!(
        disk.read_all(RUSTFS_META_BUCKET, intent_path)
            .await
            .expect("concurrent valid intent must remain durable"),
        winner_bytes
    );
}

#[tokio::test]
async fn replacement_intent_does_not_recreate_torn_state_after_seal_publication() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let intent_path = ResumeStateFile::ReplacementIntent.path(&task_id);
    let intent_path = intent_path.to_str().expect("replacement intent path must be UTF-8");
    let torn = b"{torn replacement intent";
    disk.write_all(RUSTFS_META_BUCKET, intent_path, torn.as_slice().into())
        .await
        .expect("torn replacement intent fixture should persist");
    let marker_path = replacement_intent_seal_path(&task_id);
    disk.write_all(
        RUSTFS_META_BUCKET,
        marker_path.to_str().expect("replacement seal path must be UTF-8"),
        b"sealed".as_slice().into(),
    )
    .await
    .expect("replacement seal fixture should persist");

    let error = match ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    {
        Ok(_) => panic!("a seal means a torn state may have crossed the format boundary"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("Failed to deserialize resume state"));
    assert_eq!(
        disk.read_all(RUSTFS_META_BUCKET, intent_path)
            .await
            .expect("torn intent must remain for operator recovery"),
        torn.as_slice()
    );
}

#[tokio::test]
async fn replacement_intent_migrates_from_legacy_resume_filename() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let legacy = ResumeState::replacement_intent(
        task_id.clone(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    );
    let legacy_path = ResumeStateFile::Ordinary.path(&task_id);
    disk.write_all(
        RUSTFS_META_BUCKET,
        legacy_path.to_str().expect("legacy resume path must be UTF-8"),
        serde_json::to_vec(&legacy)
            .expect("serialize legacy replacement state")
            .into(),
    )
    .await
    .expect("write legacy replacement state");

    let migrated = ResumeManager::load_replacement_intent(disk.clone(), &task_id)
        .await
        .expect("new binary should migrate a legacy replacement state");
    assert_eq!(migrated.get_state().await, legacy);
    assert!(
        !ResumeManager::has_resume_state(&disk, &task_id).await,
        "migration must remove the old-binary-visible state only after the new state is durable"
    );
    assert!(ResumeManager::has_replacement_intent(&disk, &task_id).await);
}

#[tokio::test]
async fn ordinary_targeted_resume_is_not_migrated_as_a_replacement_intent() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new(
        disk.clone(),
        task_id.clone(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
    )
    .await
    .expect("ordinary targeted resume should persist");
    manager
        .set_replacement_targets(vec!["manual-target".to_string()])
        .await
        .expect("ordinary targeted resume should retain its target filter");

    assert!(!ResumeManager::has_replacement_intent(&disk, &task_id).await);
    assert!(ResumeManager::load_replacement_intent(disk.clone(), &task_id).await.is_err());
    assert!(ResumeManager::has_resume_state(&disk, &task_id).await);
}

#[tokio::test]
async fn malformed_isolated_replacement_intent_is_reported_as_unknown() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let malformed = ResumeState::new(
        task_id.clone(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
    );
    let path = ResumeStateFile::ReplacementIntent.path(&task_id);
    disk.write_all(
        RUSTFS_META_BUCKET,
        path.to_str().expect("isolated replacement path must be UTF-8"),
        serde_json::to_vec(&malformed)
            .expect("malformed replacement fixture should serialize")
            .into(),
    )
    .await
    .expect("malformed isolated replacement state should persist");

    let records = ResumeUtils::get_replacement_recovery_records(&disk)
        .await
        .expect("isolated replacement listing should succeed");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].task_id, task_id);
    assert_eq!(records[0].state, ReplacementRecoveryState::Unknown);
}

#[tokio::test]
async fn startup_migration_moves_flat_replacement_artifacts_to_dedicated_directory() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let mut state = ResumeState::replacement_intent(
        task_id.clone(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    );
    state.mark_completed();
    state.replacement_phase = ReplacementPhase::Verified;
    let legacy_intent = ResumeStateFile::LegacyReplacementIntent.path(&task_id);
    disk.write_all(
        RUSTFS_META_BUCKET,
        legacy_intent.to_str().expect("legacy intent path must be UTF-8"),
        serde_json::to_vec(&state)
            .expect("serialize legacy replacement intent")
            .into(),
    )
    .await
    .expect("write legacy replacement intent");
    let proof = ReplacementCompletionProof::from_state(&state, state.last_update).expect("build legacy completion proof");
    let legacy_proof = legacy_replacement_completion_proof_path(&task_id);
    disk.write_all(
        RUSTFS_META_BUCKET,
        legacy_proof.to_str().expect("legacy proof path must be UTF-8"),
        serde_json::to_vec(&proof).expect("serialize legacy completion proof").into(),
    )
    .await
    .expect("write legacy completion proof");

    ResumeUtils::migrate_legacy_replacement_records(&disk)
        .await
        .expect("startup migration should move flat replacement artifacts");

    assert_eq!(
        ResumeUtils::get_replacement_intent_tasks(&disk)
            .await
            .expect("dedicated intent listing should succeed"),
        vec![task_id.clone()]
    );
    assert_eq!(
        ResumeManager::load_replacement_completion_proof(disk.clone(), &task_id)
            .await
            .expect("dedicated completion proof should be readable"),
        proof
    );
    assert!(matches!(
        disk.read_all(RUSTFS_META_BUCKET, legacy_intent.to_str().expect("legacy intent path must be UTF-8"))
            .await,
        Err(DiskError::FileNotFound)
    ));
    assert!(matches!(
        disk.read_all(RUSTFS_META_BUCKET, legacy_proof.to_str().expect("legacy proof path must be UTF-8"))
            .await,
        Err(DiskError::FileNotFound)
    ));
}

#[tokio::test]
async fn startup_migration_moves_ordinary_replacement_resume_to_dedicated_directory() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let state = ResumeState::replacement_intent(
        task_id.clone(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    );
    let legacy_resume = ResumeStateFile::Ordinary.path(&task_id);
    disk.write_all(
        RUSTFS_META_BUCKET,
        legacy_resume.to_str().expect("legacy resume path must be UTF-8"),
        serde_json::to_vec(&state)
            .expect("serialize legacy ordinary replacement state")
            .into(),
    )
    .await
    .expect("write legacy ordinary replacement state");

    ResumeUtils::migrate_legacy_replacement_records(&disk)
        .await
        .expect("startup migration should move ordinary replacement state");

    assert_eq!(
        ResumeUtils::get_replacement_intent_tasks(&disk)
            .await
            .expect("dedicated replacement listing should succeed"),
        vec![task_id.clone()]
    );
    assert_eq!(
        ResumeManager::load_replacement_intent(disk.clone(), &task_id)
            .await
            .expect("migrated replacement intent should be readable")
            .get_state()
            .await,
        state
    );
    assert!(matches!(
        disk.read_all(RUSTFS_META_BUCKET, legacy_resume.to_str().expect("legacy resume path must be UTF-8"))
            .await,
        Err(DiskError::FileNotFound)
    ));
}

#[tokio::test]
async fn startup_migration_reports_corrupt_ordinary_replacement_candidate() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let legacy_resume = ResumeStateFile::Ordinary.path(&task_id);
    let legacy_resume = legacy_resume.to_str().expect("legacy resume path must be UTF-8");
    disk.write_all(RUSTFS_META_BUCKET, legacy_resume, b"{corrupt replacement resume".as_slice().into())
        .await
        .expect("corrupt legacy replacement candidate should persist");

    let error = ResumeUtils::migrate_legacy_replacement_records(&disk)
        .await
        .expect_err("a corrupt UUID-named legacy candidate must fail closed");

    assert!(replacement_recovery_error_requires_block(&error));
    assert!(error.to_string().contains("replacement recovery corruption"));
    assert_eq!(
        disk.read_all(RUSTFS_META_BUCKET, legacy_resume)
            .await
            .expect("corrupt legacy state must remain for operator recovery"),
        b"{corrupt replacement resume".as_slice()
    );
}

#[tokio::test]
async fn startup_migration_reports_corrupt_flat_replacement_intent() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let legacy_intent = ResumeStateFile::LegacyReplacementIntent.path(&task_id);
    let legacy_intent = legacy_intent.to_str().expect("legacy intent path must be UTF-8");
    disk.write_all(RUSTFS_META_BUCKET, legacy_intent, b"{corrupt replacement intent".as_slice().into())
        .await
        .expect("corrupt legacy replacement intent should persist");

    let error = ResumeUtils::migrate_legacy_replacement_records(&disk)
        .await
        .expect_err("a corrupt flat legacy intent must fail closed");

    assert!(replacement_recovery_error_requires_block(&error));
    assert!(error.to_string().contains("replacement recovery corruption"));
    assert_eq!(
        disk.read_all(RUSTFS_META_BUCKET, legacy_intent)
            .await
            .expect("corrupt legacy intent must remain for operator recovery"),
        b"{corrupt replacement intent".as_slice()
    );
}

#[tokio::test]
async fn startup_migration_preserves_conflicting_dedicated_and_legacy_state() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("dedicated replacement intent should persist");
    let dedicated_path = ResumeStateFile::ReplacementIntent.path(&task_id);
    let dedicated_bytes = disk
        .read_all(RUSTFS_META_BUCKET, dedicated_path.to_str().expect("dedicated intent path must be UTF-8"))
        .await
        .expect("dedicated replacement intent should be readable");

    let legacy_state = ResumeState::replacement_intent(
        task_id.clone(),
        "erasure_set".to_string(),
        "pool_0_set_1".to_string(),
        vec!["other-bucket".to_string()],
        vec!["replacement-b".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-b".to_string(),
            canonical_path: "/mnt/replacement-b".to_string(),
            physical_device_ids: vec!["device-b".to_string()],
            filesystem_identity: "4:5:6".to_string(),
        }],
    );
    let legacy_path = ResumeStateFile::LegacyReplacementIntent.path(&task_id);
    let legacy_bytes = serde_json::to_vec(&legacy_state).expect("serialize conflicting legacy replacement state");
    disk.write_all(
        RUSTFS_META_BUCKET,
        legacy_path.to_str().expect("legacy intent path must be UTF-8"),
        legacy_bytes.clone().into(),
    )
    .await
    .expect("conflicting legacy replacement intent should persist");

    let error = ResumeUtils::migrate_legacy_replacement_records(&disk)
        .await
        .expect_err("conflicting replacement states must fail closed");
    assert!(error.to_string().contains("conflicting legacy state"));
    assert_eq!(
        disk.read_all(RUSTFS_META_BUCKET, dedicated_path.to_str().expect("dedicated intent path must be UTF-8"),)
            .await
            .expect("dedicated state must remain after conflict"),
        dedicated_bytes
    );
    assert_eq!(
        disk.read_all(RUSTFS_META_BUCKET, legacy_path.to_str().expect("legacy intent path must be UTF-8"),)
            .await
            .expect("legacy state must remain after conflict"),
        legacy_bytes
    );
}

#[tokio::test]
async fn startup_migration_preserves_conflicting_dedicated_and_legacy_proof() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("dedicated replacement intent should persist");
    manager
        .mark_replacement_completed_and_verified()
        .await
        .expect("dedicated completion proof should persist");
    let dedicated_path = replacement_completion_proof_path(&task_id);
    let dedicated_bytes = disk
        .read_all(RUSTFS_META_BUCKET, dedicated_path.to_str().expect("dedicated proof path must be UTF-8"))
        .await
        .expect("dedicated completion proof should be readable");

    let mut legacy_proof = ReplacementCompletionProof::from_state(&manager.get_state().await, 42)
        .expect("legacy completion proof fixture should build");
    legacy_proof.set_disk_id = "pool_0_set_1".to_string();
    let legacy_path = legacy_replacement_completion_proof_path(&task_id);
    let legacy_bytes = serde_json::to_vec(&legacy_proof).expect("serialize conflicting legacy completion proof");
    disk.write_all(
        RUSTFS_META_BUCKET,
        legacy_path.to_str().expect("legacy proof path must be UTF-8"),
        legacy_bytes.clone().into(),
    )
    .await
    .expect("conflicting legacy completion proof should persist");

    let error = ResumeUtils::migrate_legacy_replacement_records(&disk)
        .await
        .expect_err("conflicting completion proofs must fail closed");
    assert!(error.to_string().contains("conflicts with legacy proof"));
    assert_eq!(
        disk.read_all(RUSTFS_META_BUCKET, dedicated_path.to_str().expect("dedicated proof path must be UTF-8"),)
            .await
            .expect("dedicated proof must remain after conflict"),
        dedicated_bytes
    );
    assert_eq!(
        disk.read_all(RUSTFS_META_BUCKET, legacy_path.to_str().expect("legacy proof path must be UTF-8"),)
            .await
            .expect("legacy proof must remain after conflict"),
        legacy_bytes
    );
    let error = match ResumeManager::load_replacement_intent(disk.clone(), &task_id).await {
        Ok(_) => panic!("a conflicting legacy proof must not be ignored during recovery"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("conflicts with legacy proof"));
}

#[tokio::test]
async fn replacement_discovery_does_not_read_ordinary_resume_directory() {
    let (_temp_dir, disk) = schema_test_disk().await;
    for _ in 0..3 {
        ResumeManager::new(
            disk.clone(),
            ResumeUtils::generate_task_id(),
            "erasure_set".to_string(),
            "pool_0_set_0".to_string(),
            vec!["bucket".to_string()],
        )
        .await
        .expect("ordinary resume state should persist");
    }
    let corrupt_task_id = ResumeUtils::generate_task_id();
    let corrupt_path = ResumeStateFile::Ordinary.path(&corrupt_task_id);
    disk.write_all(
        RUSTFS_META_BUCKET,
        corrupt_path.to_str().expect("ordinary resume path must be UTF-8"),
        b"not-json".to_vec().into(),
    )
    .await
    .expect("corrupt ordinary resume state should persist");

    let replacement_task_id = ResumeUtils::generate_task_id();
    ResumeManager::new_replacement_intent(
        disk.clone(),
        replacement_task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("replacement intent should persist in the dedicated directory");

    assert_eq!(
        ResumeUtils::get_replacement_intent_tasks(&disk)
            .await
            .expect("dedicated replacement listing should not parse ordinary JSON"),
        vec![replacement_task_id]
    );
}

#[tokio::test]
async fn empty_replacement_recovery_directory_is_not_an_error() {
    let (_temp_dir, disk) = schema_test_disk().await;
    assert!(
        ResumeUtils::get_replacement_intent_tasks(&disk)
            .await
            .expect("missing recovery directory should be empty")
            .is_empty()
    );
    assert!(
        ResumeUtils::get_replacement_recovery_records(&disk)
            .await
            .expect("missing recovery directory should have no records")
            .is_empty()
    );
    ResumeUtils::cleanup_expired_states(&disk, 0)
        .await
        .expect("missing recovery directory should not block expiry cleanup");
}

#[tokio::test]
async fn replacement_completion_proof_survives_resume_cleanup() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let identity = ReplacementTargetIdentity {
        endpoint: "replacement-a".to_string(),
        canonical_path: "/mnt/replacement-a".to_string(),
        physical_device_ids: vec!["device-a".to_string()],
        filesystem_identity: "1:2:3".to_string(),
    };
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![identity.clone()],
    )
    .await
    .expect("replacement intent should persist");
    manager
        .mark_replacement_completed_and_verified()
        .await
        .expect("verified replacement must persist proof before completion");

    let proof = ResumeManager::load_replacement_completion_proof(disk.clone(), &task_id)
        .await
        .expect("completion proof must be readable from the survivor anchor");
    assert_eq!(proof.task_id, task_id);
    assert_eq!(proof.replacement_generation, proof.task_id);
    assert_eq!(proof.set_disk_id, "pool_0_set_0");
    assert_eq!(proof.replacement_targets, ["replacement-a"]);
    assert_eq!(proof.replacement_target_identities, vec![identity]);
    assert!(proof.verified_at > 0);

    manager.cleanup().await.expect("resume cleanup should succeed");
    assert!(
        !ResumeManager::has_replacement_intent(&disk, &proof.task_id).await,
        "completion cleanup must remove the resumable state"
    );
    assert_eq!(
        ResumeManager::load_replacement_completion_proof(disk, &proof.task_id)
            .await
            .expect("survivor proof must outlive resume cleanup"),
        proof
    );
}

#[tokio::test]
async fn replacement_recovery_records_distinguish_active_and_proven_completion() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("replacement intent should persist");

    let active = ResumeUtils::get_replacement_recovery_records(&disk)
        .await
        .expect("active replacement record should be readable");
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].task_id, task_id);
    assert_eq!(active[0].state, ReplacementRecoveryState::WaitingForReplacement);
    assert_eq!(active[0].generation.as_deref(), Some(task_id.as_str()));

    manager
        .mark_replacement_completed_and_verified()
        .await
        .expect("completion proof should persist");

    let cleanup_pending = ResumeUtils::get_replacement_recovery_records(&disk)
        .await
        .expect("cleanup-pending replacement record should be readable");
    assert_eq!(cleanup_pending.len(), 1);
    assert_eq!(cleanup_pending[0].state, ReplacementRecoveryState::CleanupPending);

    manager.cleanup().await.expect("resume state cleanup should succeed");

    let completed = ResumeUtils::get_replacement_recovery_records(&disk)
        .await
        .expect("completion proof should remain readable");
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].state, ReplacementRecoveryState::Completed);
    assert!(completed[0].verified_at.is_some());
}

#[tokio::test]
async fn replacement_completion_write_failure_cannot_mark_completed() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new_replacement_intent(
        disk,
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("replacement intent should persist");
    let proof_path = replacement_completion_proof_path(&task_id)
        .to_str()
        .expect("completion proof path must be UTF-8")
        .to_string();
    let _failure = ReplacementProofWriteFailure::install(proof_path, DiskError::DiskAccessDenied);

    let error = manager
        .mark_replacement_completed_and_verified()
        .await
        .expect_err("completion must fail closed when durable proof cannot be written");
    assert!(error.to_string().contains("Failed to save replacement completion proof"));
    let state = manager.get_state().await;
    assert!(!state.completed, "a failed proof write must not produce a completed state");
    assert_eq!(state.replacement_phase, ReplacementPhase::Intent);
}

#[tokio::test]
async fn replacement_completion_repairs_torn_proof_without_wedging_rebuild() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let identity = ReplacementTargetIdentity {
        endpoint: "replacement-a".to_string(),
        canonical_path: "/mnt/replacement-a".to_string(),
        physical_device_ids: vec!["device-a".to_string()],
        filesystem_identity: "1:2:3".to_string(),
    };
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![identity.clone()],
    )
    .await
    .expect("replacement intent should persist");
    manager
        .mark_replacement_rebuilding(vec![identity])
        .await
        .expect("replacement fixture should enter rebuilding before proof publication");
    let proof_path = replacement_completion_proof_path(&task_id);
    let proof_path = proof_path.to_str().expect("completion proof path must be UTF-8");
    disk.write_all(RUSTFS_META_BUCKET, proof_path, b"{torn completion proof".as_slice().into())
        .await
        .expect("torn proof fixture should persist");

    manager
        .mark_replacement_completed_and_verified()
        .await
        .expect("a rebuilding generation must replace only its torn completion proof");

    let proof = ResumeManager::load_replacement_completion_proof(disk, &task_id)
        .await
        .expect("repaired completion proof should be durable and readable");
    assert_eq!(proof.task_id, task_id);
    assert_eq!(proof.replacement_generation, proof.task_id);
}

#[tokio::test]
async fn replacement_completion_does_not_replace_a_valid_mismatched_proof() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("replacement intent should persist");
    let mut conflicting = ReplacementCompletionProof::from_state(&manager.get_state().await, 1)
        .expect("replacement state should build a proof fixture");
    conflicting.set_disk_id = "pool_0_set_1".to_string();
    let proof_path = replacement_completion_proof_path(&task_id);
    let proof_path = proof_path.to_str().expect("completion proof path must be UTF-8");
    disk.write_all(
        RUSTFS_META_BUCKET,
        proof_path,
        serde_json::to_vec(&conflicting)
            .expect("proof fixture should serialize")
            .into(),
    )
    .await
    .expect("conflicting proof fixture should persist");

    let error = manager
        .mark_replacement_completed_and_verified()
        .await
        .expect_err("a distinct durable generation binding must not be overwritten");
    assert!(error.to_string().contains("does not match task"));
    assert_eq!(
        ResumeManager::load_replacement_completion_proof(disk, &task_id)
            .await
            .expect("valid conflicting proof should remain intact"),
        conflicting
    );
}

#[tokio::test]
async fn cleanup_expired_states_keeps_all_durable_replacement_phases() {
    use super::super::{DiskOption, Endpoint, new_disk};
    use tempfile::TempDir;

    let temp_dir = TempDir::new().expect("create replacement expiry test directory");
    let endpoint = Endpoint::try_from(temp_dir.path().to_string_lossy().as_ref()).expect("create test disk endpoint");
    let disk = new_disk(
        &endpoint,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .expect("create test disk");
    match disk.make_volume(RUSTFS_META_BUCKET).await {
        Ok(()) | Err(DiskError::VolumeExists) => {}
        Err(err) => panic!("create metadata volume for replacement expiry test: {err}"),
    }

    let target = ReplacementTargetIdentity {
        endpoint: "replacement-a".to_string(),
        canonical_path: "/mnt/replacement-a".to_string(),
        physical_device_ids: vec!["device-a".to_string()],
        filesystem_identity: "1:2:3".to_string(),
    };
    let intent_task_id = ResumeUtils::generate_task_id();
    let rebuilding_task_id = ResumeUtils::generate_task_id();
    let verified_task_id = ResumeUtils::generate_task_id();
    let cleanup_pending_task_id = ResumeUtils::generate_task_id();
    let abandoned_task_id = ResumeUtils::generate_task_id();
    let ordinary_task_id = ResumeUtils::generate_task_id();
    let intent = ResumeManager::new_replacement_intent(
        disk.clone(),
        intent_task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![target.clone()],
    )
    .await
    .expect("replacement intent should persist");
    let rebuilding = ResumeManager::new_replacement_intent(
        disk.clone(),
        rebuilding_task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![target.clone()],
    )
    .await
    .expect("replacement rebuilding state should persist");
    rebuilding
        .mark_replacement_rebuilding(vec![target.clone()])
        .await
        .expect("replacement rebuilding phase should persist");
    let verified = ResumeManager::new_replacement_intent(
        disk.clone(),
        verified_task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![target.clone()],
    )
    .await
    .expect("replacement verified state should persist");
    verified
        .mark_replacement_completed_and_verified()
        .await
        .expect("replacement verified phase should persist");
    let cleanup_pending = ResumeManager::new_replacement_intent(
        disk.clone(),
        cleanup_pending_task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![target.clone()],
    )
    .await
    .expect("replacement cleanup-pending state should persist");
    cleanup_pending
        .mark_replacement_completed_and_verified()
        .await
        .expect("replacement completion should persist");
    cleanup_pending
        .mark_replacement_cleanup_pending()
        .await
        .expect("replacement cleanup-pending phase should persist");
    let abandoned = ResumeManager::new_replacement_intent(
        disk.clone(),
        abandoned_task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![target],
    )
    .await
    .expect("replacement abandoned state should persist");
    abandoned
        .abandon_replacement_intent()
        .await
        .expect("replacement abandoned phase should persist");
    let ordinary = ResumeManager::new(
        disk.clone(),
        ordinary_task_id.clone(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
    )
    .await
    .expect("ordinary resume state should persist");

    for manager in [&intent, &rebuilding, &verified, &cleanup_pending, &abandoned, &ordinary] {
        manager.state.write().await.last_update = 0;
        manager.save_state_strict().await.expect("persist expired resume state");
    }

    ResumeUtils::cleanup_expired_states(&disk, 0)
        .await
        .expect("replacement expiry cleanup should complete");

    for (task_id, expected_phase) in [
        (intent_task_id.as_str(), ReplacementPhase::Intent),
        (rebuilding_task_id.as_str(), ReplacementPhase::Rebuilding),
        (verified_task_id.as_str(), ReplacementPhase::Verified),
        (cleanup_pending_task_id.as_str(), ReplacementPhase::CleanupPending),
    ] {
        let state = ResumeManager::load_replacement_intent(disk.clone(), task_id)
            .await
            .expect("durable replacement state must survive expiry cleanup")
            .get_state()
            .await;
        assert_eq!(state.replacement_phase, expected_phase);
    }
    assert!(
        !ResumeManager::has_replacement_intent(&disk, &abandoned_task_id).await,
        "an abandoned replacement must expire"
    );
    assert!(
        !ResumeManager::has_resume_state(&disk, &ordinary_task_id).await,
        "an ordinary expired resume must expire"
    );
}

#[tokio::test]
async fn test_resume_state_progress() {
    let task_id = ResumeUtils::generate_task_id();
    let buckets = vec!["bucket1".to_string()];
    let mut state = ResumeState::new(task_id, "erasure_set".to_string(), "pool_0_set_0".to_string(), buckets);

    state.update_progress(10, 8, 1, 1);
    assert_eq!(state.processed_objects, 10);
    assert_eq!(state.successful_objects, 8);
    assert_eq!(state.failed_objects, 1);
    assert_eq!(state.skipped_objects, 1);

    let progress = state.get_progress_percentage();
    assert_eq!(progress, 0.0); // total_objects is 0

    state.total_objects = 100;
    state.baseline_known = true;
    let progress = state.get_progress_percentage();
    assert_eq!(progress, 10.0);
}

#[tokio::test]
async fn replacement_intent_rejects_a_new_mount_at_the_same_endpoint() {
    use super::super::{DiskOption, Endpoint, new_disk};
    use tempfile::TempDir;

    let temp_dir = TempDir::new().unwrap();
    let disk_path = temp_dir.path().join("resume_disk");
    std::fs::create_dir_all(&disk_path).unwrap();
    let endpoint = Endpoint::try_from(disk_path.to_string_lossy().as_ref()).unwrap();
    let disk = new_disk(
        &endpoint,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .unwrap();
    let _ = disk.make_volume(RUSTFS_META_BUCKET).await;
    let _ = disk.make_volume(&format!("{RUSTFS_META_BUCKET}/{BUCKET_META_PREFIX}")).await;

    let task_id = ResumeUtils::generate_task_id();
    let targets = vec!["replacement-a".to_string()];
    let first = ReplacementTargetIdentity {
        endpoint: "replacement-a".to_string(),
        canonical_path: "/mnt/replacement-a".to_string(),
        physical_device_ids: vec!["device-a".to_string()],
        filesystem_identity: "1:2:3".to_string(),
    };
    ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket-a".to_string()],
        targets.clone(),
        vec![first.clone()],
    )
    .await
    .unwrap();

    let reused = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket-b".to_string()],
        targets.clone(),
        vec![first.clone()],
    )
    .await
    .unwrap();
    assert_eq!(
        reused.get_state().await.replacement_buckets,
        ["bucket-a"],
        "retries must keep the first generation's bucket plan"
    );

    let mut second = ReplacementTargetIdentity {
        endpoint: "replacement-a".to_string(),
        canonical_path: "/mnt/replacement-a".to_string(),
        physical_device_ids: first.physical_device_ids.clone(),
        filesystem_identity: first.filesystem_identity.clone(),
    };
    for changed_identity in [
        {
            second.physical_device_ids = vec!["device-b".to_string()];
            second.clone()
        },
        {
            second.physical_device_ids = first.physical_device_ids.clone();
            second.filesystem_identity = "4:5:6".to_string();
            second.clone()
        },
        {
            second.filesystem_identity = first.filesystem_identity.clone();
            second.canonical_path = "/mnt/replacement-b".to_string();
            second.clone()
        },
    ] {
        let result = ResumeManager::new_replacement_intent(
            disk.clone(),
            task_id.clone(),
            "pool_0_set_0".to_string(),
            vec!["bucket-a".to_string()],
            targets.clone(),
            vec![changed_identity],
        )
        .await;
        assert!(result.is_err(), "a new mounted instance must not reuse the old replacement cursor");
    }
    temp_dir.close().unwrap();
}

#[test]
fn reset_for_retry_clears_progress_but_keeps_retry_budget() {
    // backlog#855 / #799 B6: a retry must re-scan from the start without
    // spending the retry budget's identity.
    let buckets = vec!["bucket1".to_string(), "bucket2".to_string()];
    let mut state = ResumeState::new("t".to_string(), "erasure_set".to_string(), "pool_0_set_0".to_string(), buckets);
    state.update_progress(10, 8, 2, 0);
    state.complete_bucket("bucket1");
    state.increment_retry();
    state.mark_completed();

    state.reset_for_retry();

    assert!(!state.completed, "retry must un-complete the task");
    assert_eq!(state.completed_buckets.len(), 0, "all buckets must be re-scanned");
    assert_eq!(state.processed_objects, 0);
    assert_eq!(state.successful_objects, 0);
    assert_eq!(state.failed_objects, 0);
    assert_eq!(state.skipped_objects, 0);
    assert_eq!(state.retry_count, 1, "retry budget must be preserved");
}

#[tokio::test]
async fn dangling_delete_deferral_survives_restart_without_spending_retry_budget() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new(
        disk.clone(),
        task_id.clone(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
    )
    .await
    .expect("create resume state for dangling-delete deferral");
    {
        let mut state = manager.state.write().await;
        state.processed_objects = 9;
        state.skipped_objects = 4;
        state.retry_count = 2;
        state.resume_cursor = Some("unfinished-page".to_string());
    }
    let deadline = 4_000_000_000;
    manager
        .defer_retry_until_dangling_delete_ready(deadline)
        .await
        .expect("persist dangling-delete deferral");

    let resumed = ResumeManager::load_from_disk(disk, &task_id)
        .await
        .expect("reload dangling-delete deferral after restart");
    let state = resumed.get_state().await;
    assert_eq!(state.retry_count, 2, "grace waits must preserve the failure retry budget");
    assert_eq!(state.dangling_delete_retry_not_before, Some(deadline));
    assert_eq!(state.processed_objects, 0);
    assert_eq!(state.skipped_objects, 0);
    assert!(state.resume_cursor.is_none());
    assert!(!state.completed);

    assert!(resumed.schedule_retry().await.expect("schedule an ordinary failure retry"));
    let state = resumed.get_state().await;
    assert_eq!(state.retry_count, 3);
    assert_eq!(state.dangling_delete_retry_not_before, None);
}

#[tokio::test]
async fn replacement_dangling_delete_failure_preserves_budget_and_does_not_rearm_exhaustion() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let initial = replacement_candidate_state(&task_id);
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        initial.set_disk_id,
        initial.replacement_buckets,
        initial.replacement_targets,
        initial.replacement_target_identities,
    )
    .await
    .expect("persist replacement intent for grace failure");
    {
        let mut state = manager.state.write().await;
        state.replacement_phase = ReplacementPhase::Rebuilding;
        state.retry_count = 1;
    }
    manager.save_state_strict().await.expect("persist initial retry count");
    let deferred = Error::DanglingDeleteDeferred {
        retry_not_before: 4_000_000_000,
    };
    manager
        .record_replacement_failure(&deferred, 99)
        .await
        .expect("persist grace failure without a task-level retry increment");
    let reloaded = ResumeManager::load_replacement_intent(disk.clone(), &task_id)
        .await
        .expect("reload replacement grace failure");
    let state = reloaded.get_state().await;
    assert_eq!(state.retry_count, 1);
    assert_eq!(state.dangling_delete_retry_not_before, Some(4_000_000_000));
    assert_eq!(state.replacement_phase, ReplacementPhase::Rebuilding);
    {
        let mut state = reloaded.state.write().await;
        state.retry_count = state.max_retries;
        state.dangling_delete_retry_not_before = None;
    }
    reloaded.save_state_strict().await.expect("persist exhausted retry budget");
    assert!(matches!(
        reloaded.record_replacement_failure(&deferred, 99).await,
        Err(Error::ReplacementRetryBudgetExhausted)
    ));
    let exhausted = ResumeManager::load_replacement_intent(disk, &task_id)
        .await
        .expect("reload unchanged exhausted intent")
        .get_state()
        .await;
    assert_eq!(exhausted.retry_count, exhausted.max_retries);
    assert_eq!(exhausted.dangling_delete_retry_not_before, None);
    assert!(matches!(
        reloaded.defer_retry_until_dangling_delete_ready(4_000_000_000).await,
        Err(Error::ReplacementRetryBudgetExhausted)
    ));
}

#[tokio::test]
async fn old_signed_checkpoint_accepts_missing_dangling_delete_fields() {
    use sha2::{Digest, Sha256};

    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let mut checkpoint = ResumeCheckpoint::new(task_id.clone());
    checkpoint.current_object_index = 1;
    checkpoint.successful_objects = 1;
    checkpoint.processed_objects.insert("bucket/object:v1".to_string());
    let mut wire = serde_json::to_value(&checkpoint).expect("serialize old checkpoint fixture");
    let fields = wire.as_object_mut().expect("checkpoint should be an object");
    fields.remove("dangling_delete_grace_objects");
    fields.remove("dangling_delete_retry_not_before");
    let unsigned = serde_json::to_vec(&wire).expect("serialize old unsigned checkpoint fixture");
    wire["integrity_digest"] = serde_json::json!(base64_simd::STANDARD.encode_to_string(Sha256::digest(&unsigned)));
    let checkpoint_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
    disk.write_all(
        RUSTFS_META_BUCKET,
        &checkpoint_path,
        serde_json::to_vec(&wire)
            .expect("serialize old signed checkpoint fixture")
            .into(),
    )
    .await
    .expect("persist old signed checkpoint fixture");

    let restored = CheckpointManager::load_from_disk(disk.clone(), &task_id)
        .await
        .expect("old signed checkpoints must preserve their original digest")
        .get_checkpoint()
        .await;
    assert_eq!(restored.current_object_index, 1);
    assert_eq!(restored.successful_objects, 1);
    assert_eq!(restored.dangling_delete_grace_objects, 0);
    assert_eq!(restored.dangling_delete_retry_not_before, None);
    assert!(!CheckpointManager::is_blocked(&disk, &task_id).await);
}

#[tokio::test]
async fn checkpoint_grace_classification_survives_page_commit_and_restart() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let checkpoint = CheckpointManager::new(disk.clone(), task_id.clone())
        .await
        .expect("create checkpoint for grace outcomes");
    for (object, deadline, skipped) in [
        ("bucket/a:v1", 4_000_000_000, 1),
        ("bucket/b:v1", 4_000_000_100, 2),
        ("bucket/b:v1", 4_000_000_200, 2),
    ] {
        checkpoint
            .record_object_outcome(CheckpointObjectOutcomeRecord {
                object: object.to_string(),
                outcome: CheckpointObjectOutcome::DeferredDanglingDelete {
                    retry_not_before: deadline,
                },
                successful: 0,
                failed: 0,
                skipped,
                bytes: 0,
                skipped_new_versions: 0,
                skipped_ilm_expired: 0,
                counter_unknown: false,
            })
            .await
            .expect("record grace outcome atomically with object counters");
    }
    checkpoint
        .advance_page(0, 2)
        .await
        .expect("flush page containing grace outcomes");
    checkpoint
        .prune_completed_page()
        .await
        .expect("prune page identities after cursor commit");

    let restored = CheckpointManager::load_from_disk(disk.clone(), &task_id)
        .await
        .expect("reload grace page after restart");
    let snapshot = restored.get_checkpoint().await;
    assert_eq!(snapshot.skipped_object_count, 2);
    assert_eq!(
        snapshot.dangling_delete_grace_objects, 2,
        "duplicate page outcomes must not increase grace count"
    );
    assert_eq!(snapshot.dangling_delete_retry_not_before, Some(4_000_000_100));
    assert!(snapshot.skipped_objects.is_empty(), "classification must outlive page identity pruning");

    restored.reset_for_retry().await.expect("reset checkpoint for grace recheck");
    let reset = CheckpointManager::load_from_disk(disk, &task_id)
        .await
        .expect("reload checkpoint after reset")
        .get_checkpoint()
        .await;
    assert_eq!(reset.dangling_delete_grace_objects, 0);
    assert_eq!(reset.dangling_delete_retry_not_before, None);
    assert_eq!(reset.skipped_object_count, 0);
    assert_eq!(reset.current_object_index, 0);
}

#[test]
fn old_schema_seven_resume_defaults_dangling_delete_deadline() {
    let task_id = ResumeUtils::generate_task_id();
    let mut wire = serde_json::to_value(replacement_candidate_state(&task_id)).expect("serialize replacement intent");
    wire.as_object_mut()
        .expect("replacement intent should be an object")
        .remove("dangling_delete_retry_not_before");
    let restored: ResumeState = serde_json::from_value(wire).expect("decode old schema-seven intent");
    assert_eq!(restored.schema_version, 7);
    assert_eq!(restored.dangling_delete_retry_not_before, None);
    assert!(restored.replacement_legacy_retry_compatibility_done);
}

#[tokio::test]
async fn persisted_dangling_delete_deadlines_reject_unrepresentable_values() {
    use sha2::{Digest, Sha256};

    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let mut state = ResumeState::new(
        task_id.clone(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
    );
    state.dangling_delete_retry_not_before = Some(u64::MAX);
    let state_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_STATE_FILE}");
    disk.write_all(
        RUSTFS_META_BUCKET,
        &state_path,
        serde_json::to_vec(&state)
            .expect("serialize malformed deadline fixture")
            .into(),
    )
    .await
    .expect("write resume state with an unrepresentable deadline");
    let resume_error = match ResumeManager::load_from_disk(disk.clone(), &task_id).await {
        Ok(_) => panic!("an unrepresentable deadline must not become a durable wait"),
        Err(error) => error,
    };
    assert!(matches!(resume_error, Error::TaskExecutionFailed { message } if message.contains("grace deadline")));

    let mut checkpoint = ResumeCheckpoint::new(task_id.clone());
    checkpoint.dangling_delete_grace_objects = 1;
    checkpoint.skipped_object_count = 1;
    checkpoint.dangling_delete_retry_not_before = Some(u64::MAX);
    let mut wire = serde_json::to_value(checkpoint).expect("serialize malformed checkpoint deadline");
    let unsigned = serde_json::to_vec(&wire).expect("serialize unsigned malformed checkpoint");
    wire["integrity_digest"] = serde_json::json!(base64_simd::STANDARD.encode_to_string(Sha256::digest(&unsigned)));
    let checkpoint_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
    disk.write_all(
        RUSTFS_META_BUCKET,
        &checkpoint_path,
        serde_json::to_vec(&wire)
            .expect("serialize signed malformed checkpoint")
            .into(),
    )
    .await
    .expect("write signed checkpoint with an unrepresentable deadline");
    let checkpoint_error = match CheckpointManager::load_from_disk(disk.clone(), &task_id).await {
        Ok(_) => panic!("an unrepresentable checkpoint deadline must not become a durable wait"),
        Err(error) => error,
    };
    assert!(matches!(checkpoint_error, Error::InvalidCheckpoint(message) if message.contains("grace deadline")));
    assert!(CheckpointManager::is_blocked(&disk, &task_id).await);
}

#[tokio::test]
async fn replacement_readiness_deferral_rewinds_progress_without_spending_budget() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("replacement intent should persist");
    {
        let mut state = manager.state.write().await;
        state.replacement_phase = ReplacementPhase::Rebuilding;
        state.processed_objects = 9;
        state.skipped_objects = 4;
        state.retry_count = 2;
        state.dangling_delete_retry_not_before = Some(4_000_000_000);
    }
    manager
        .save_state_strict()
        .await
        .expect("progress should persist before deferral");

    manager
        .defer_retry_until_target_ready()
        .await
        .expect("readiness deferral should persist without incrementing retry count");
    let state = ResumeManager::load_replacement_intent(disk, &task_id)
        .await
        .expect("deferred intent should remain loadable")
        .get_state()
        .await;
    assert_eq!(state.retry_count, 2, "readiness deferral must not spend the in-budget counter");
    assert_eq!(state.processed_objects, 0);
    assert_eq!(state.skipped_objects, 0);
    assert_eq!(state.replacement_phase, ReplacementPhase::Rebuilding);
    assert!(!state.completed);
    assert!(state.replacement_retry_waiting_for_target);
    assert_eq!(state.dangling_delete_retry_not_before, None);
    assert_eq!(state.error_message.as_deref(), Some(REPLACEMENT_TARGET_READINESS_DEFERRED));
}

#[tokio::test]
async fn exhausted_replacement_deferral_reserves_one_bounded_retry() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("replacement intent should persist");
    {
        let mut state = manager.state.write().await;
        state.replacement_phase = ReplacementPhase::Rebuilding;
        state.retry_count = state.max_retries;
    }
    manager.save_state_strict().await.expect("exhausted state should persist");

    manager
        .defer_retry_until_target_ready()
        .await
        .expect("compatibility deferral should persist");
    manager
        .record_replacement_failure(&Error::ReplacementTargetNotReady("target is restarting".to_string()), 99)
        .await
        .expect("task-level persistence must preserve a readiness deferral");
    let state = ResumeManager::load_replacement_intent(disk, &task_id)
        .await
        .expect("deferred intent should remain loadable")
        .get_state()
        .await;
    assert_eq!(state.retry_count, state.max_retries.saturating_sub(1));
    assert!(state.replacement_legacy_retry_compatibility_done);
    assert!(state.replacement_retry_waiting_for_target);
}

#[tokio::test]
async fn replacement_target_not_ready_failure_does_not_consume_budget() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("replacement intent should persist");
    {
        let mut state = manager.state.write().await;
        state.replacement_phase = ReplacementPhase::Rebuilding;
        state.retry_count = 1;
    }
    manager.save_state_strict().await.expect("active state should persist");

    manager
        .record_replacement_failure(&Error::ReplacementTargetNotReady("target is restarting".to_string()), 99)
        .await
        .expect("target readiness should be persisted as a deferral");
    let state = ResumeManager::load_replacement_intent(disk, &task_id)
        .await
        .expect("deferred intent should remain loadable")
        .get_state()
        .await;
    assert_eq!(state.retry_count, 1);
    assert!(state.replacement_retry_waiting_for_target);
    assert_eq!(state.error_message.as_deref(), Some(REPLACEMENT_TARGET_READINESS_DEFERRED));
}

#[test]
fn can_retry_is_bounded_by_max_retries() {
    let mut state = ResumeState::new("t".to_string(), "erasure_set".to_string(), "pool_0_set_0".to_string(), vec![]);
    assert!(state.can_retry());
    for _ in 0..state.max_retries {
        assert!(state.can_retry());
        state.increment_retry();
    }
    assert!(!state.can_retry(), "retries must stop after max_retries");
}

#[test]
fn checkpoint_reset_for_retry_rewinds_position_and_clears_sets() {
    let mut checkpoint = ResumeCheckpoint::new("task".to_string());
    checkpoint.update_position(3, 42);
    checkpoint.add_processed_object("bucket/a".to_string());
    checkpoint.add_failed_object("bucket/b".to_string());
    checkpoint.add_skipped_object("bucket/c".to_string());

    checkpoint.reset_for_retry();

    assert_eq!(checkpoint.current_bucket_index, 0);
    assert_eq!(checkpoint.current_object_index, 0);
    assert!(checkpoint.processed_objects.is_empty());
    assert!(checkpoint.failed_objects.is_empty());
    assert!(checkpoint.skipped_objects.is_empty());
}

#[tokio::test]
async fn test_resume_state_bucket_completion() {
    let task_id = ResumeUtils::generate_task_id();
    let buckets = vec!["bucket1".to_string(), "bucket2".to_string()];
    let mut state = ResumeState::new(task_id, "erasure_set".to_string(), "pool_0_set_0".to_string(), buckets);

    assert_eq!(state.pending_buckets.len(), 2);
    assert_eq!(state.completed_buckets.len(), 0);

    state.complete_bucket("bucket1");
    assert_eq!(state.pending_buckets.len(), 1);
    assert_eq!(state.completed_buckets.len(), 1);
    assert!(state.completed_buckets.contains(&"bucket1".to_string()));
}

#[test]
fn test_checkpoint_object_sets_dedupe_and_prune() {
    let mut checkpoint = ResumeCheckpoint::new("task".to_string());
    checkpoint.add_processed_object("bucket/a".to_string());
    checkpoint.add_processed_object("bucket/a".to_string());
    checkpoint.add_skipped_object("bucket/b".to_string());
    checkpoint.add_failed_object("bucket/c".to_string());
    assert_eq!(checkpoint.processed_objects.len(), 1);
    assert!(checkpoint.processed_objects.contains("bucket/a"));

    checkpoint.complete_page(2, 2000);
    assert_eq!(checkpoint.current_bucket_index, 2);
    assert_eq!(checkpoint.current_object_index, 2000);
    assert!(checkpoint.processed_objects.is_empty());
    assert!(checkpoint.skipped_objects.is_empty());
    assert!(checkpoint.failed_objects.is_empty());
}

#[tokio::test]
async fn checkpoint_page_commit_keeps_ledger_until_cursor_is_durable() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let checkpoint = CheckpointManager::new(disk.clone(), task_id.clone()).await.unwrap();

    checkpoint
        .record_object_outcome(CheckpointObjectOutcomeRecord {
            object: "bucket/object:v1".to_string(),
            outcome: CheckpointObjectOutcome::Processed,
            successful: 1,
            failed: 0,
            skipped: 0,
            bytes: 128,
            skipped_new_versions: 0,
            skipped_ilm_expired: 0,
            counter_unknown: false,
        })
        .await
        .unwrap();
    checkpoint.advance_page(0, 1).await.unwrap();

    let reloaded = CheckpointManager::load_from_disk(disk.clone(), &task_id).await.unwrap();
    let snapshot = reloaded.get_checkpoint().await;
    assert_eq!(snapshot.current_object_index, 1);
    assert_eq!(snapshot.successful_objects, 1);
    assert_eq!(snapshot.processed_bytes, 128);
    assert!(snapshot.processed_objects.contains("bucket/object:v1"));

    checkpoint.prune_completed_page().await.unwrap();
    let reloaded = CheckpointManager::load_from_disk(disk, &task_id).await.unwrap();
    assert!(reloaded.get_checkpoint().await.processed_objects.is_empty());
}

#[test]
fn test_checkpoint_loads_legacy_vec_format() {
    // Checkpoints written before the HashSet migration stored the object
    // lists as JSON arrays (possibly with duplicates); they must still load.
    let legacy = r#"{
            "task_id": "t1",
            "checkpoint_time": 1700000000,
            "current_bucket_index": 1,
            "current_object_index": 42,
            "processed_objects": ["a", "b", "a"],
            "failed_objects": [],
            "skipped_objects": ["c"]
        }"#;
    let checkpoint: ResumeCheckpoint = serde_json::from_str(legacy).unwrap();
    assert_eq!(checkpoint.current_object_index, 42);
    assert_eq!(checkpoint.processed_objects.len(), 2);
    assert!(checkpoint.processed_objects.contains("a"));
    assert!(checkpoint.skipped_objects.contains("c"));
}

#[test]
fn test_compose_key_injective_with_adversarial_keys() {
    // Length-prefixing must keep the encoding injective even when keys
    // contain the delimiter, embedded nulls, or look like a composed key.
    assert_ne!(compose_key("a\0b", None), compose_key("a", Some("b")));
    assert_ne!(compose_key("3:xy", None), compose_key("x", Some("y")));
    assert_ne!(compose_key("a:b", None), compose_key("a", Some("b")));
    assert_ne!(compose_key("", Some("x")), compose_key("x", None));
    // Identical inputs must produce identical keys (stable identity).
    assert_eq!(compose_key("obj", Some("v1")), compose_key("obj", Some("v1")));
}

#[test]
fn test_composite_key_dedup_distinguishes_versions() {
    // Two versions of the same object must be distinct dedup identities, and
    // the delete-marker/nil (None) version must not collide with a real one.
    let mut checkpoint = ResumeCheckpoint::new("task".to_string());
    checkpoint.add_processed_object(compose_key("obj", Some("v1")));
    checkpoint.add_processed_object(compose_key("obj", Some("v2")));
    checkpoint.add_processed_object(compose_key("obj", None));
    assert_eq!(checkpoint.processed_objects.len(), 3);
    assert!(checkpoint.processed_objects.contains(&compose_key("obj", Some("v1"))));
    assert!(checkpoint.processed_objects.contains(&compose_key("obj", Some("v2"))));
    assert!(checkpoint.processed_objects.contains(&compose_key("obj", None)));
    // A different object with the same version id is still distinct.
    assert!(!checkpoint.processed_objects.contains(&compose_key("other", Some("v1"))));
}

#[tokio::test]
async fn test_resumestate_schema_v0_discarded_on_load() {
    let (temp_dir, disk) = schema_test_disk().await;

    // Legacy snapshot: no schema_version, a stale positional cursor and progress.
    let legacy = r#"{
            "task_id": "old-task",
            "task_type": "erasure_set",
            "set_disk_id": "pool_0_set_0",
            "start_time": 1700000000,
            "last_update": 1700000000,
            "completed": true,
            "total_objects": 100,
            "processed_objects": 50,
            "successful_objects": 40,
            "failed_objects": 10,
            "skipped_objects": 0,
            "current_bucket": null,
            "current_object": null,
            "completed_buckets": ["b1"],
            "pending_buckets": [],
            "error_message": null,
            "retry_count": 1,
            "max_retries": 3,
            "resume_cursor": "v1:stale-token"
        }"#;
    let task_id = "00000000-0000-4000-8000-000000000001";
    let legacy = legacy.replace("old-task", task_id);
    let file_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_STATE_FILE}");
    disk.write_all(RUSTFS_META_BUCKET, &file_path, legacy.as_bytes().to_vec().into())
        .await
        .expect("write legacy resume state");

    let manager = ResumeManager::load_from_disk(disk.clone(), task_id).await.unwrap();
    let state = manager.get_state().await;
    assert_eq!(state.schema_version, CURRENT_RESUME_SCHEMA, "schema must be stamped current");
    assert_eq!(state.resume_cursor, None, "stale cursor must be cleared");
    assert_eq!(state.processed_objects, 0);
    assert_eq!(state.successful_objects, 0);
    assert_eq!(state.failed_objects, 0);
    assert!(!state.completed);
    temp_dir.close().expect("remove schema test directory");
}

#[tokio::test]
async fn historical_null_progress_is_replayed_after_upgrade() {
    use sha2::{Digest, Sha256};
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let mut state = ResumeState::new(
        task_id.clone(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["pending-bucket".to_string()],
    );
    state.schema_version = 5;
    state.resume_cursor = Some("dw1:old-page".to_string());
    state.completed_buckets = vec!["completed-bucket".to_string()];
    state.processed_objects = 5;
    state.successful_objects = 5;
    state.completed = true;
    let state_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_STATE_FILE}");
    disk.write_all(
        RUSTFS_META_BUCKET,
        &state_path,
        serde_json::to_vec(&state).expect("serialize schema 5").into(),
    )
    .await
    .expect("persist old resume state");

    let mut checkpoint = ResumeCheckpoint::new(task_id.clone());
    checkpoint.schema_version = 6;
    checkpoint.current_bucket_index = 1;
    checkpoint.current_object_index = 5;
    checkpoint.processed_objects.insert(compose_key("versions/object.bin", None));
    checkpoint.successful_objects = 5;
    // Schema 6 used a digest over the canonical JSON with a null digest field.
    let mut wire = serde_json::to_value(&checkpoint).expect("serialize schema 6");
    let unsigned = serde_json::to_vec(&wire).expect("serialize unsigned schema 6");
    wire["integrity_digest"] = serde_json::json!(base64_simd::STANDARD.encode_to_string(Sha256::digest(&unsigned)));
    let checkpoint_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
    disk.write_all(
        RUSTFS_META_BUCKET,
        &checkpoint_path,
        serde_json::to_vec(&wire).expect("serialize signed schema 6").into(),
    )
    .await
    .expect("persist old checkpoint");

    let restored = ResumeManager::load_from_disk(disk.clone(), &task_id)
        .await
        .expect("load old resume state")
        .get_state()
        .await;
    assert_eq!(restored.schema_version, CURRENT_RESUME_SCHEMA);
    assert_eq!(restored.resume_cursor, None);
    assert_eq!(restored.processed_objects, 0);
    assert_eq!(restored.successful_objects, 0);
    assert!(!restored.completed);
    assert!(restored.completed_buckets.is_empty());
    assert_eq!(
        restored.pending_buckets,
        ["completed-bucket", "pending-bucket"],
        "formerly completed buckets must be rescanned too"
    );
    let restored = CheckpointManager::load_from_disk(disk, &task_id)
        .await
        .expect("load old signed checkpoint")
        .get_checkpoint()
        .await;
    assert_eq!(restored.schema_version, CURRENT_CHECKPOINT_SCHEMA);
    assert!(
        restored.processed_objects.is_empty(),
        "ambiguous null coverage cannot survive the upgrade"
    );
    assert_eq!(restored.current_bucket_index, 0);
    assert_eq!(restored.current_object_index, 0);
    assert_eq!(restored.successful_objects, 0);
    temp_dir.close().expect("remove upgrade fixture");
}

#[tokio::test]
async fn legacy_replacement_null_coverage_cannot_reuse_a_completion_proof() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("persist replacement intent");
    manager
        .mark_replacement_completed_and_verified()
        .await
        .expect("persist the old completion proof");
    let proof_path = replacement_completion_proof_path(&task_id);
    let proof_path = proof_path.to_str().expect("proof path must be UTF-8");
    let proof_before = disk
        .read_all(RUSTFS_META_BUCKET, proof_path)
        .await
        .expect("read completion proof");
    let intent_path = ResumeStateFile::ReplacementIntent.path(&task_id);
    let intent_path = intent_path.to_str().expect("intent path must be UTF-8");
    for phase in [
        ReplacementPhase::Intent,
        ReplacementPhase::Rebuilding,
        ReplacementPhase::Verified,
        ReplacementPhase::CleanupPending,
    ] {
        let mut legacy = manager.get_state().await;
        legacy.schema_version = 5;
        legacy.replacement_phase = phase;
        legacy.completed = matches!(phase, ReplacementPhase::Verified | ReplacementPhase::CleanupPending);
        let bytes = serde_json::to_vec(&legacy).expect("serialize old replacement state");
        disk.write_all(RUSTFS_META_BUCKET, intent_path, bytes.clone().into())
            .await
            .expect("write old replacement state");
        let error = ResumeManager::load_replacement_intent(disk.clone(), &task_id)
            .await
            .err()
            .expect("legacy replacement coverage must require explicit recovery");
        assert!(
            error.to_string().contains("legacy version coverage"),
            "unexpected recovery error: {error}"
        );
        assert_eq!(
            disk.read_all(RUSTFS_META_BUCKET, intent_path)
                .await
                .expect("retained intent")
                .as_ref(),
            bytes
        );
        assert_eq!(
            disk.read_all(RUSTFS_META_BUCKET, proof_path).await.expect("retained proof"),
            proof_before,
            "an upgrade must not discard the ownership/completion fence"
        );
    }
    temp_dir.close().expect("remove replacement upgrade fixture");
}

#[tokio::test]
async fn test_checkpoint_schema_v5_discarded_on_load() {
    let (temp_dir, disk) = schema_test_disk().await;

    // Schema v5 can persist failed identities without the aggregate counters
    // that make those identities safe to deduplicate after an upgrade.
    let task_id = "00000000-0000-4000-8000-000000000002";
    let legacy = r#"{
            "schema_version": 5,
            "task_id": "00000000-0000-4000-8000-000000000002",
            "checkpoint_time": 1700000000,
            "current_bucket_index": 2,
            "current_object_index": 500,
            "processed_objects": ["a", "b"],
            "failed_objects": ["c"],
            "skipped_objects": ["d"]
        }"#;
    let file_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
    disk.write_all(RUSTFS_META_BUCKET, &file_path, legacy.as_bytes().to_vec().into())
        .await
        .expect("write legacy checkpoint");

    let manager = CheckpointManager::load_from_disk(disk.clone(), task_id).await.unwrap();
    let checkpoint = manager.get_checkpoint().await;
    assert_eq!(checkpoint.schema_version, CURRENT_CHECKPOINT_SCHEMA, "schema must be stamped current");
    assert_eq!(checkpoint.current_bucket_index, 0, "stale bucket position must be reset");
    assert_eq!(checkpoint.current_object_index, 0, "stale position must be reset");
    assert!(checkpoint.processed_objects.is_empty());
    assert!(checkpoint.failed_objects.is_empty());
    assert!(checkpoint.skipped_objects.is_empty());
    temp_dir.close().expect("remove schema test directory");
}

// Keep these signed wire fixtures independent of today's struct and its defaults.
const LEGACY_SIGNED_CHECKPOINTS: [&str; 3] = [
    r#"{"schema_version":5,"task_id":"00000000-0000-4000-8000-000000000002","checkpoint_time":1700000000,"current_bucket_index":2,"current_object_index":500,"processed_objects":["a","b"],"failed_objects":["c"],"skipped_objects":["d"],"integrity_digest":"/AZPOA1TZttBQ0ieKM0QBVMDnr5s2YWZqb+3rmg+vds="}"#,
    r#"{"schema_version":6,"task_id":"00000000-0000-4000-8000-000000000002","checkpoint_time":1700000000,"current_bucket_index":2,"current_object_index":500,"processed_objects":["a","b"],"failed_objects":["c"],"skipped_objects":["d"],"integrity_digest":"4IBOlSw4ln91DXRnVZD0D7qDt+DKSp205Y6eFwNpm80="}"#,
    r#"{"schema_version":6,"task_id":"00000000-0000-4000-8000-000000000002","checkpoint_time":1700000000,"current_bucket_index":2,"current_object_index":500,"processed_objects":["a","b"],"failed_objects":["c"],"skipped_objects":["d"],"integrity_digest":"mkGdi8fQRM6f1yS9NIyf+O8F9FRL4/pBXL79CD/il7k="}"#,
];

#[tokio::test]
async fn signed_legacy_checkpoint_verifies_before_schema_upgrade() {
    for legacy in LEGACY_SIGNED_CHECKPOINTS {
        let (temp_dir, disk) = schema_test_disk().await;
        let task_id = "00000000-0000-4000-8000-000000000002";
        let path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
        disk.write_all(RUSTFS_META_BUCKET, &path, legacy.as_bytes().to_vec().into())
            .await
            .expect("write signed legacy checkpoint");

        assert!(
            CheckpointManager::is_resumable(&disk, task_id)
                .await
                .expect("discovery must accept an intact signed legacy checkpoint")
        );
        let manager = CheckpointManager::load_from_disk(disk.clone(), task_id)
            .await
            .expect("verify the original signed fields before filling defaults");
        let checkpoint = manager.get_checkpoint().await;
        assert_eq!(checkpoint.schema_version, CURRENT_CHECKPOINT_SCHEMA);
        assert_eq!(checkpoint.current_bucket_index, 0);
        assert_eq!(checkpoint.current_object_index, 0);
        assert!(checkpoint.processed_objects.is_empty());
        assert!(checkpoint.failed_objects.is_empty());
        assert!(checkpoint.skipped_objects.is_empty());
        assert_eq!(checkpoint.successful_objects, 0);
        assert_eq!(checkpoint.failed_object_count, 0);
        assert_eq!(checkpoint.skipped_object_count, 0);
        assert!(!checkpoint.baseline_known);
        assert!(!CheckpointManager::is_blocked(&disk, task_id).await);

        manager
            .update_position(1, 3)
            .await
            .expect("save upgraded checkpoint with CAS");
        let restored = CheckpointManager::load_from_disk(disk, task_id)
            .await
            .expect("reload upgraded checkpoint")
            .get_checkpoint()
            .await;
        assert_eq!(restored.current_bucket_index, 1);
        assert_eq!(restored.current_object_index, 3);
        temp_dir.close().expect("remove signed legacy checkpoint fixture");
    }
}

#[tokio::test]
async fn signed_legacy_checkpoint_rejects_tampering() {
    for legacy in LEGACY_SIGNED_CHECKPOINTS {
        let (temp_dir, disk) = schema_test_disk().await;
        let task_id = "00000000-0000-4000-8000-000000000002";
        let path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
        let tampered = legacy.replace("\"current_object_index\":500", "\"current_object_index\":501");
        disk.write_all(RUSTFS_META_BUCKET, &path, tampered.as_bytes().to_vec().into())
            .await
            .expect("write modified signed legacy checkpoint");

        assert!(matches!(
            CheckpointManager::load_from_disk(disk.clone(), task_id).await,
            Err(Error::InvalidCheckpoint(message)) if message.contains("digest does not match")
        ));
        assert!(CheckpointManager::is_blocked(&disk, task_id).await);
        assert_eq!(
            disk.read_all(RUSTFS_META_BUCKET, &path)
                .await
                .expect("invalid snapshot must remain available"),
            tampered.as_bytes()
        );
        temp_dir.close().expect("remove modified legacy checkpoint fixture");
    }
}

#[tokio::test]
async fn signed_checkpoint_rejects_duplicate_fields() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = "00000000-0000-4000-8000-000000000002";
    let path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
    let duplicate = LEGACY_SIGNED_CHECKPOINTS[2].replace(
        "\"current_object_index\":500",
        "\"current_object_index\":501,\"current_object_index\":500",
    );
    disk.write_all(RUSTFS_META_BUCKET, &path, duplicate.as_bytes().to_vec().into())
        .await
        .expect("write checkpoint with conflicting duplicate fields");

    assert!(matches!(
        CheckpointManager::load_from_disk(disk.clone(), task_id).await,
        Err(Error::TaskExecutionFailed { message }) if message.contains("duplicate field")
    ));
    assert!(CheckpointManager::is_blocked(&disk, task_id).await);
    temp_dir.close().expect("remove duplicate field checkpoint fixture");
}

#[tokio::test]
async fn checkpoint_writer_preserves_base_reader_canonicalization() {
    use sha2::{Digest, Sha256};

    for admin in [false, true] {
        let (temp_dir, disk) = schema_test_disk().await;
        let task_id = ResumeUtils::generate_task_id();
        let manager = CheckpointManager::new(disk.clone(), task_id.clone())
            .await
            .expect("create rollback-compatible checkpoint");
        if admin {
            manager
                .set_admin(AdminErasureCheckpoint {
                    set_disk_id: "pool_0_set_0".to_string(),
                    options: Default::default(),
                    buckets: [("bucket".to_string(), Some(uuid::Uuid::new_v4()))].into(),
                    outcome: Default::default(),
                    completed: false,
                })
                .await
                .expect("save nested administrator checkpoint");
        }
        manager.add_processed_object("b".to_string()).await.expect("record object b");
        manager.add_processed_object("a".to_string()).await.expect("record object a");
        manager.update_position(2, 9).await.expect("flush rollback fixture");
        let path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
        let bytes = disk
            .read_all(RUSTFS_META_BUCKET, &path)
            .await
            .expect("read real writer output");
        let mut wire: serde_json::Value = serde_json::from_slice(&bytes).expect("decode writer output");
        wire.sort_all_objects();
        assert_eq!(
            bytes.as_ref(),
            serde_json::to_vec(&wire).expect("encode recursively sorted payload"),
            "persisted keys must have the production base writer's order, including nested admin fields"
        );
        let signature = wire["integrity_digest"].take();
        let unsigned = serde_json::to_vec(&wire).expect("encode base reader signing representation");
        assert_eq!(
            signature,
            base64_simd::STANDARD.encode_to_string(Sha256::digest(&unsigned)),
            "the production base reader must accept this writer's signature"
        );
        let restored = CheckpointManager::load_from_disk(disk, &task_id)
            .await
            .expect("same-version control must also load")
            .get_checkpoint()
            .await;
        assert_eq!(restored.current_bucket_index, 2);
        assert_eq!(restored.current_object_index, 9);
        assert_eq!(restored.admin.is_some(), admin);
        temp_dir.close().expect("remove rollback canonicalization fixture");
    }
}

#[tokio::test]
async fn downgraded_unsigned_checkpoint_resets_untrusted_progress() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = CheckpointManager::new(disk.clone(), task_id.clone()).await.unwrap();
    manager.add_processed_object("victim-a".to_string()).await.unwrap();
    manager.update_position(2, 500).await.unwrap();
    let checkpoint_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
    let bytes = disk.read_all(RUSTFS_META_BUCKET, &checkpoint_path).await.unwrap();
    let mut downgraded: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    downgraded["schema_version"] = serde_json::json!(CURRENT_CHECKPOINT_SCHEMA - 1);
    downgraded.as_object_mut().unwrap().remove("integrity_digest");
    downgraded["processed_objects"] = serde_json::json!(["victim-b"]);
    disk.write_all(RUSTFS_META_BUCKET, &checkpoint_path, serde_json::to_vec(&downgraded).unwrap().into())
        .await
        .expect("write downgraded checkpoint");

    let manager = CheckpointManager::load_from_disk(disk, &task_id).await.unwrap();
    let checkpoint = manager.get_checkpoint().await;
    assert_eq!(checkpoint.schema_version, CURRENT_CHECKPOINT_SCHEMA);
    assert_eq!(checkpoint.current_bucket_index, 0);
    assert_eq!(checkpoint.current_object_index, 0);
    assert!(checkpoint.processed_objects.is_empty());
    temp_dir.close().unwrap();
}

#[tokio::test]
async fn current_normal_resume_schema_preserves_progress() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let mut state = ResumeState::new(
        task_id.clone(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket-b".to_string()],
    );
    state.resume_cursor = Some("opaque-marker".to_string());
    state.processed_objects = 7;
    state.successful_objects = 6;
    state.failed_objects = 1;
    state.completed_buckets = vec!["bucket-a".to_string()];
    let file_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_STATE_FILE}");
    let state_data = serde_json::to_vec(&state).expect("serialize current normal resume state");
    disk.write_all(RUSTFS_META_BUCKET, &file_path, state_data.into())
        .await
        .expect("write current normal resume state");

    let restored = ResumeManager::load_from_disk(disk.clone(), &task_id)
        .await
        .expect("load current normal resume state")
        .get_state()
        .await;

    assert_eq!(restored.schema_version, CURRENT_RESUME_SCHEMA);
    assert_eq!(restored.resume_cursor.as_deref(), Some("opaque-marker"));
    assert_eq!(restored.processed_objects, 7);
    assert_eq!(restored.successful_objects, 6);
    assert_eq!(restored.failed_objects, 1);
    assert_eq!(restored.completed_buckets, ["bucket-a"]);
    assert!(restored.replacement_targets.is_empty());
    assert_eq!(restored.replacement_generation, None);
    assert_eq!(restored.replacement_phase, ReplacementPhase::None);
    temp_dir.close().expect("remove schema test directory");
}

#[test]
fn progress_checkpoint_restores_bytes_and_generation() {
    let mut checkpoint = ResumeCheckpoint::new("progress-checkpoint".to_string());
    checkpoint.set_progress_baseline(9, 4096, Some(77));
    checkpoint.update_progress(4, 1, 2, 2048);
    checkpoint.set_skipped_version_counts(3, 1);
    checkpoint.mark_counter_unknown();

    let restored: ResumeCheckpoint =
        serde_json::from_slice(&serde_json::to_vec(&checkpoint).expect("serialize checkpoint")).expect("deserialize checkpoint");
    assert_eq!(restored.processed_bytes, 2048);
    assert_eq!(restored.total_objects, 9);
    assert_eq!(restored.total_bytes, 4096);
    assert_eq!(restored.baseline_generation, Some(77));
    assert!(restored.baseline_known);
    assert_eq!(restored.skipped_new_versions, 3);
    assert_eq!(restored.skipped_ilm_expired, 1);
    assert!(restored.counter_unknown);
}

#[test]
fn old_progress_schema_migrates_missing_fields_to_unknown() {
    let state = ResumeState::new(
        "legacy-progress".to_string(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        Vec::new(),
    );
    let mut value = serde_json::to_value(state).expect("serialize legacy-compatible state");
    let object = value.as_object_mut().expect("state must be an object");
    for field in [
        "processed_bytes",
        "total_bytes",
        "baseline_generation",
        "baseline_known",
        "skipped_new_versions",
        "skipped_ilm_expired",
    ] {
        object.remove(field);
    }
    object.insert("total_objects".to_string(), serde_json::json!(10));
    object.insert("processed_objects".to_string(), serde_json::json!(5));
    let restored: ResumeState = serde_json::from_value(value).expect("deserialize old progress state");
    assert_eq!(restored.processed_bytes, 0);
    assert_eq!(restored.total_bytes, 0);
    assert_eq!(restored.baseline_generation, None);
    assert!(!restored.baseline_known, "missing baseline must remain unknown");
    assert_eq!(restored.get_progress_percentage(), 0.0);
    assert_eq!(restored.skipped_new_versions, 0);
    assert_eq!(restored.skipped_ilm_expired, 0);
}

#[test]
fn progress_counter_unknown_survives_resume_round_trip() {
    let mut state = ResumeState::new(
        "overflow-progress".to_string(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        Vec::new(),
    );
    state.mark_counter_unknown();

    let restored: ResumeState =
        serde_json::from_slice(&serde_json::to_vec(&state).expect("serialize resume state")).expect("deserialize resume state");
    assert!(restored.counter_unknown);
}

#[tokio::test]
async fn checkpoint_progress_survives_a_torn_resume_summary_write() {
    let (_temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let _resume = ResumeManager::new(
        disk.clone(),
        task_id.clone(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
    )
    .await
    .expect("resume state should persist");
    let checkpoint = CheckpointManager::new(disk.clone(), task_id.clone())
        .await
        .expect("checkpoint should persist");

    // This is the ordering used by the erasure-set loop: the checkpoint is
    // durable before the summary write.  Stop here to model a crash in the
    // inter-store window and verify that the recovery authority retains the
    // telemetry fence and bytes.
    checkpoint
        .update_progress(3, 0, 0, 1024)
        .await
        .expect("checkpoint progress should persist");
    checkpoint.mark_counter_unknown().await.expect("unknown fence should persist");
    checkpoint
        .update_position(0, 3)
        .await
        .expect("checkpoint position should persist");

    let restored_checkpoint = CheckpointManager::load_from_disk(disk.clone(), &task_id)
        .await
        .expect("checkpoint should reload")
        .get_checkpoint()
        .await;
    let restored_resume = ResumeManager::load_from_disk(disk, &task_id)
        .await
        .expect("resume summary should reload")
        .get_state()
        .await;
    assert!(restored_checkpoint.counter_unknown);
    assert_eq!(restored_checkpoint.processed_bytes, 1024);
    assert_eq!(restored_checkpoint.current_object_index, 3);
    assert!(!restored_resume.counter_unknown, "summary is intentionally the torn/older store");
}

#[tokio::test]
async fn future_resume_and_checkpoint_schemas_are_rejected() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let mut state = ResumeState::new(task_id.clone(), "erasure_set".to_string(), "pool_0_set_0".to_string(), Vec::new());
    state.schema_version = CURRENT_RESUME_SCHEMA + 1;
    let state_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_STATE_FILE}");
    let state_data = serde_json::to_vec(&state).expect("serialize future resume state");
    disk.write_all(RUSTFS_META_BUCKET, &state_path, state_data.into())
        .await
        .expect("write future resume state");

    let resume_error = match ResumeManager::load_from_disk(disk.clone(), &task_id).await {
        Ok(_) => panic!("future resume schema must not load"),
        Err(error) => error,
    };
    assert!(matches!(resume_error, Error::TaskExecutionFailed { .. }));
    assert!(resume_error.to_string().contains("newer than supported schema"));

    let mut checkpoint = ResumeCheckpoint::new(task_id.clone());
    checkpoint.schema_version = CURRENT_CHECKPOINT_SCHEMA + 1;
    let checkpoint_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
    let checkpoint_data = serde_json::to_vec(&checkpoint).expect("serialize future checkpoint");
    disk.write_all(RUSTFS_META_BUCKET, &checkpoint_path, checkpoint_data.into())
        .await
        .expect("write future checkpoint");

    let checkpoint_error = match CheckpointManager::load_from_disk(disk.clone(), &task_id).await {
        Ok(_) => panic!("future checkpoint schema must not load"),
        Err(error) => error,
    };
    assert!(matches!(checkpoint_error, Error::TaskExecutionFailed { .. }));
    assert!(checkpoint_error.to_string().contains("newer than supported schema"));
    temp_dir.close().expect("remove schema test directory");
}

#[tokio::test]
async fn checkpoint_save_does_not_replace_a_non_empty_truncated_snapshot() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = CheckpointManager::new(disk.clone(), task_id.clone())
        .await
        .expect("create checkpoint manager");
    let checkpoint_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
    let truncated = b"{\"schema_version\":5,\"task_id\":";
    disk.write_all(RUSTFS_META_BUCKET, &checkpoint_path, truncated.as_slice().into())
        .await
        .expect("write truncated checkpoint fixture");

    let error = manager
        .update_position(2, 7)
        .await
        .expect_err("a truncated checkpoint must fail closed during save");
    assert!(error.to_string().contains("Existing checkpoint is corrupt"));
    assert_eq!(
        disk.read_all(RUSTFS_META_BUCKET, &checkpoint_path)
            .await
            .expect("read truncated checkpoint fixture"),
        truncated.as_slice()
    );
    assert!(CheckpointManager::is_blocked(&disk, &task_id).await);
    temp_dir.close().expect("remove checkpoint save test directory");
}

#[tokio::test]
async fn checkpoint_save_does_not_replace_a_future_schema_snapshot() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = CheckpointManager::new(disk.clone(), task_id.clone())
        .await
        .expect("create checkpoint manager");
    let checkpoint_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
    let mut future = ResumeCheckpoint::new(task_id.clone());
    future.schema_version = CURRENT_CHECKPOINT_SCHEMA + 1;
    let future_bytes = serde_json::to_vec(&future).expect("serialize future checkpoint fixture");
    disk.write_all(RUSTFS_META_BUCKET, &checkpoint_path, future_bytes.clone().into())
        .await
        .expect("write future checkpoint fixture");

    let error = manager
        .update_position(2, 7)
        .await
        .expect_err("a future schema must fail closed during save");
    assert!(error.to_string().contains("Existing checkpoint schema"));
    assert_eq!(
        disk.read_all(RUSTFS_META_BUCKET, &checkpoint_path)
            .await
            .expect("read future checkpoint fixture"),
        future_bytes
    );
    assert!(CheckpointManager::is_blocked(&disk, &task_id).await);
    temp_dir.close().expect("remove future schema test directory");
}

#[tokio::test]
async fn checkpoint_digest_rejects_same_length_progress_tampering() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = CheckpointManager::new(disk.clone(), task_id.clone())
        .await
        .expect("create checkpoint manager");
    manager
        .add_processed_object("victim-a".to_string())
        .await
        .expect("persist checkpoint progress");
    manager.update_position(1, 1).await.expect("flush checkpoint progress");
    let checkpoint_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
    let original = disk
        .read_all(RUSTFS_META_BUCKET, &checkpoint_path)
        .await
        .expect("read checkpoint fixture");
    let tampered = original
        .windows(b"victim-a".len())
        .position(|window| window == b"victim-a")
        .map(|index| {
            let mut bytes = original.to_vec();
            bytes[index..index + b"victim-a".len()].copy_from_slice(b"victim-b");
            bytes
        })
        .expect("checkpoint should contain the processed object");
    disk.write_all(RUSTFS_META_BUCKET, &checkpoint_path, tampered.into())
        .await
        .expect("write tampered checkpoint fixture");

    assert!(CheckpointManager::load_from_disk(disk.clone(), &task_id).await.is_err());
    assert!(CheckpointManager::is_blocked(&disk, &task_id).await);
    temp_dir.close().expect("remove digest test directory");
}

#[tokio::test]
async fn checkpoint_integrity_survives_missing_legacy_sidecar() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = CheckpointManager::new(disk.clone(), task_id.clone()).await.unwrap();
    manager.update_position(2, 9).await.unwrap();

    let digest_path = format!("{BUCKET_META_PREFIX}/{task_id}_ahm_checkpoint.sha256");
    delete_resume_file(&disk, Path::new(&digest_path)).await.unwrap();

    let restored = CheckpointManager::load_from_disk(disk, &task_id).await.unwrap();
    let checkpoint = restored.get_checkpoint().await;
    assert_eq!(checkpoint.current_bucket_index, 2);
    assert_eq!(checkpoint.current_object_index, 9);
    assert!(checkpoint.integrity_digest.is_some());
    temp_dir.close().unwrap();
}

#[tokio::test]
async fn checkpoint_integrity_survives_multi_object_reload() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = CheckpointManager::new(disk.clone(), task_id.clone()).await.unwrap();
    for index in 0..32 {
        manager.add_processed_object(format!("processed-{index}")).await.unwrap();
        manager.add_failed_object(format!("failed-{index}")).await.unwrap();
        manager.add_skipped_object(format!("skipped-{index}")).await.unwrap();
    }
    manager.update_position(2, 9).await.unwrap();

    CheckpointManager::load_from_disk(disk, &task_id)
        .await
        .expect("a healthy multi-object checkpoint must survive reload");
    temp_dir.close().unwrap();
}

#[tokio::test]
async fn checkpoint_integrity_rejects_a_removed_embedded_digest() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = CheckpointManager::new(disk.clone(), task_id.clone()).await.unwrap();
    manager.update_position(2, 9).await.unwrap();

    let checkpoint_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
    let bytes = disk
        .read_all(RUSTFS_META_BUCKET, &checkpoint_path)
        .await
        .expect("read checkpoint fixture");
    let mut value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    value["current_object_index"] = serde_json::json!(10);
    value.as_object_mut().unwrap().remove("integrity_digest");
    disk.write_all(RUSTFS_META_BUCKET, &checkpoint_path, serde_json::to_vec(&value).unwrap().into())
        .await
        .expect("write tampered checkpoint fixture");

    assert!(
        CheckpointManager::load_from_disk(disk.clone(), &task_id).await.is_err(),
        "a current checkpoint without its embedded digest must fail closed"
    );
    assert!(CheckpointManager::is_blocked(&disk, &task_id).await);
    temp_dir.close().unwrap();
}

#[tokio::test]
async fn new_checkpoint_manager_rebuilds_an_empty_snapshot() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let checkpoint_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
    disk.write_all(RUSTFS_META_BUCKET, &checkpoint_path, EcstoreDiskBytes::new())
        .await
        .expect("write empty checkpoint fixture");

    let manager = CheckpointManager::new(disk.clone(), task_id.clone())
        .await
        .expect("a new manager must rebuild an empty checkpoint");
    manager
        .update_position(3, 11)
        .await
        .expect("rebuilt checkpoint must remain writable");
    assert!(CheckpointManager::has_checkpoint(&disk, &task_id).await);
    temp_dir.close().expect("remove empty checkpoint test directory");
}

#[tokio::test]
async fn deleted_checkpoint_is_not_recreated_by_an_old_manager() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = CheckpointManager::new(disk.clone(), task_id.clone())
        .await
        .expect("create checkpoint manager");
    manager.cleanup().await.expect("delete checkpoint fixture");

    let error = manager
        .update_position(1, 2)
        .await
        .expect_err("an old manager must not resurrect a deleted checkpoint");
    assert!(error.to_string().contains("removed after this manager saved it"));
    assert!(!CheckpointManager::has_checkpoint(&disk, &task_id).await);
    temp_dir.close().expect("remove deleted checkpoint test directory");
}

#[cfg(unix)]
#[tokio::test]
async fn checkpoint_cleanup_leaves_no_task_specific_lock_artifact() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = CheckpointManager::new(disk.clone(), task_id.clone())
        .await
        .expect("create checkpoint manager");
    let lock_path = Path::new(BUCKET_META_PREFIX)
        .join(format!("{task_id}_{RESUME_CHECKPOINT_FILE}"))
        .with_extension("rustfs-cas.lock");
    let lock_path = temp_dir.path().join(RUSTFS_META_BUCKET).join(lock_path);

    manager.cleanup().await.expect("delete checkpoint fixture");

    assert!(
        !lock_path.exists(),
        "successful checkpoint cleanup must not leave a task-specific lock artifact"
    );
}

#[tokio::test]
async fn an_empty_blocked_marker_over_a_missing_snapshot_is_cleared_by_revalidation() {
    // A legacy marker is due immediately. With no snapshot left to isolate,
    // a fresh scan is the safe continuation, so the marker is cleared.
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let blocked_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_BLOCKED_FILE}");
    disk.write_all(RUSTFS_META_BUCKET, &blocked_path, EcstoreDiskBytes::new())
        .await
        .expect("write empty blocked marker fixture");

    assert!(!CheckpointManager::is_blocked(&disk, &task_id).await);
    assert!(disk.read_all(RUSTFS_META_BUCKET, &blocked_path).await.is_err());
    assert!(
        CheckpointManager::is_resumable(&disk, &task_id)
            .await
            .expect("no snapshot and no marker")
    );
    temp_dir.close().expect("remove empty blocked marker test directory");
}

#[tokio::test]
async fn resumable_selector_revalidates_legacy_markers_per_task() {
    // One task carries a legacy marker over an intact snapshot: it unblocks.
    // The other carries a legacy marker over a corrupt snapshot: it stays
    // blocked and keeps failing the selector, while its bytes are retained.
    let (temp_dir, disk) = schema_test_disk().await;
    let healthy = ResumeUtils::generate_task_id();
    let corrupt = ResumeUtils::generate_task_id();
    for (task_id, marker) in [
        (&healthy, EcstoreDiskBytes::new()),
        (&corrupt, EcstoreDiskBytes::from_static(b"blocked")),
    ] {
        ResumeManager::new(
            disk.clone(),
            task_id.clone(),
            "erasure_set".to_string(),
            "pool_0_set_0".to_string(),
            vec!["bucket".to_string()],
        )
        .await
        .expect("create resume state");
        CheckpointManager::new(disk.clone(), task_id.clone())
            .await
            .expect("create checkpoint");
        let marker_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_BLOCKED_FILE}");
        disk.write_all(RUSTFS_META_BUCKET, &marker_path, marker)
            .await
            .expect("write legacy blocked marker");
    }
    let corrupt_path = format!("{BUCKET_META_PREFIX}/{corrupt}_{RESUME_CHECKPOINT_FILE}");
    disk.write_all(RUSTFS_META_BUCKET, &corrupt_path, b"{truncated".to_vec().into())
        .await
        .expect("corrupt one snapshot");

    assert!(
        CheckpointManager::is_resumable(&disk, &healthy)
            .await
            .expect("intact snapshot unblocks")
    );
    assert!(!CheckpointManager::is_blocked(&disk, &healthy).await);
    assert!(CheckpointManager::is_resumable(&disk, &corrupt).await.is_err());
    assert!(CheckpointManager::is_blocked(&disk, &corrupt).await);
    assert!(ResumeUtils::get_resumable_tasks(&disk).await.is_err());
    assert_eq!(
        disk.read_all(RUSTFS_META_BUCKET, &corrupt_path)
            .await
            .expect("corrupt snapshot retained"),
        b"{truncated".as_slice()
    );
    temp_dir.close().expect("remove blocked selector test directory");
}

#[tokio::test]
async fn stale_checkpoint_manager_cannot_overwrite_newer_progress() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let first = CheckpointManager::new(disk.clone(), task_id.clone())
        .await
        .expect("create first checkpoint manager");
    let second = CheckpointManager::load_from_disk(disk.clone(), &task_id)
        .await
        .expect("load second checkpoint manager");

    second
        .update_position(4, 20)
        .await
        .expect("persist newer checkpoint progress");
    let error = first
        .update_position(1, 3)
        .await
        .expect_err("stale checkpoint manager must not overwrite newer progress");
    assert!(error.to_string().contains("newer progress"));

    let persisted = CheckpointManager::load_from_disk(disk.clone(), &task_id)
        .await
        .expect("load newer checkpoint progress")
        .get_checkpoint()
        .await;
    assert_eq!(persisted.current_bucket_index, 4);
    assert_eq!(persisted.current_object_index, 20);
    temp_dir.close().expect("remove stale manager test directory");
}

#[tokio::test]
async fn resumable_selector_isolates_future_and_corrupt_checkpoints() {
    let (temp_dir, disk) = schema_test_disk().await;
    let future_task = ResumeUtils::generate_task_id();
    let corrupt_task = ResumeUtils::generate_task_id();
    for task_id in [&future_task, &corrupt_task] {
        ResumeManager::new(
            disk.clone(),
            task_id.to_string(),
            "erasure_set".to_string(),
            "pool_0_set_0".to_string(),
            vec!["bucket".to_string()],
        )
        .await
        .expect("create resumable state fixture");
    }

    let future_path = format!("{BUCKET_META_PREFIX}/{future_task}_{RESUME_CHECKPOINT_FILE}");
    let mut future = ResumeCheckpoint::new(future_task.clone());
    future.schema_version = CURRENT_CHECKPOINT_SCHEMA + 1;
    let future_bytes = serde_json::to_vec(&future).expect("serialize future checkpoint fixture");
    disk.write_all(RUSTFS_META_BUCKET, &future_path, future_bytes.clone().into())
        .await
        .expect("write future checkpoint fixture");
    let corrupt_path = format!("{BUCKET_META_PREFIX}/{corrupt_task}_{RESUME_CHECKPOINT_FILE}");
    let corrupt_bytes = b"{truncated";
    disk.write_all(RUSTFS_META_BUCKET, &corrupt_path, corrupt_bytes.as_slice().into())
        .await
        .expect("write corrupt checkpoint fixture");

    assert!(CheckpointManager::is_resumable(&disk, &future_task).await.is_err());
    assert!(CheckpointManager::is_resumable(&disk, &corrupt_task).await.is_err());
    assert!(ResumeUtils::get_resumable_tasks(&disk).await.is_err());
    for (task_id, path, bytes) in [
        (&future_task, future_path, future_bytes),
        (&corrupt_task, corrupt_path, corrupt_bytes.to_vec()),
    ] {
        assert_eq!(
            disk.read_all(RUSTFS_META_BUCKET, &path)
                .await
                .expect("read isolated checkpoint bytes"),
            bytes
        );
        let blocked_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_BLOCKED_FILE}");
        assert!(
            !disk
                .read_all(RUSTFS_META_BUCKET, &blocked_path)
                .await
                .expect("read checkpoint blocked marker")
                .is_empty()
        );
    }
    temp_dir.close().expect("remove selector isolation test directory");
}

#[test]
fn test_persist_throttle_batches_until_threshold() {
    let mut throttle = PersistThrottle::new();
    for _ in 0..PERSIST_EVERY_MUTATIONS - 1 {
        assert!(!throttle.record(), "must not flush below the mutation threshold");
    }
    assert!(throttle.record(), "must flush at the mutation threshold");
    throttle.mark_saved();
    assert!(!throttle.record(), "counter must reset after a save");
}

#[tokio::test]
async fn completion_persists_immediately_and_cleanup_propagates_delete_errors() {
    use super::super::{DiskOption, Endpoint, new_disk};
    use tempfile::TempDir;

    let temp_dir = TempDir::new().expect("create resume persistence test directory");
    let endpoint = Endpoint::try_from(temp_dir.path().to_string_lossy().as_ref()).expect("create test disk endpoint");
    let disk = new_disk(
        &endpoint,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .expect("create resume persistence test disk");
    match disk.make_volume(RUSTFS_META_BUCKET).await {
        Ok(()) | Err(DiskError::VolumeExists) => {}
        Err(err) => panic!("create metadata volume for resume persistence test: {err}"),
    }

    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new(
        disk.clone(),
        task_id.clone(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
    )
    .await
    .expect("create resume manager");
    manager
        .update_progress(1, 1, 0, 0)
        .await
        .expect("buffer progress below the persistence threshold");
    manager.mark_completed().await.expect("persist completed resume state");

    let persisted = ResumeManager::load_from_disk(disk.clone(), &task_id)
        .await
        .expect("reload completed resume state")
        .get_state()
        .await;
    assert!(persisted.completed, "completion must be persisted without waiting for the throttle");
    assert_eq!(persisted.processed_objects, 1, "the completion write must include buffered progress");

    let state_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_STATE_FILE}");
    let failure = ResumeDeleteFailure::install(state_path, DiskError::DiskAccessDenied);
    let error = manager
        .cleanup()
        .await
        .expect_err("resume cleanup must propagate a real delete failure");
    assert!(matches!(error, Error::Disk(DiskError::DiskAccessDenied)));
    drop(failure);
    manager.cleanup().await.expect("resume cleanup must be retryable");
    manager
        .cleanup()
        .await
        .expect("missing resume files must be idempotent success");

    let checkpoint = CheckpointManager::new(disk.clone(), task_id.clone())
        .await
        .expect("create checkpoint manager");
    let checkpoint_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
    let failure = ResumeDeleteFailure::install(checkpoint_path, DiskError::DiskAccessDenied);
    let error = checkpoint
        .cleanup()
        .await
        .expect_err("checkpoint cleanup must propagate a real delete failure");
    assert!(matches!(error, Error::Disk(DiskError::DiskAccessDenied)));
    drop(failure);
    checkpoint.cleanup().await.expect("checkpoint cleanup must be retryable");
    checkpoint
        .cleanup()
        .await
        .expect("missing checkpoint must be idempotent success");
}

#[tokio::test]
async fn checkpoint_rejects_a_task_id_mismatched_to_its_file_name() {
    use super::super::{DiskOption, Endpoint, new_disk};
    use tempfile::TempDir;

    let temp_dir = TempDir::new().expect("create checkpoint binding test directory");
    let endpoint =
        Endpoint::try_from(temp_dir.path().to_string_lossy().as_ref()).expect("create checkpoint binding test endpoint");
    let disk = new_disk(
        &endpoint,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .expect("create checkpoint binding test disk");
    match disk.make_volume(RUSTFS_META_BUCKET).await {
        Ok(()) | Err(DiskError::VolumeExists) => {}
        Err(err) => panic!("create checkpoint binding metadata volume: {err}"),
    }

    let requested_task_id = ResumeUtils::generate_task_id();
    let checkpoint = ResumeCheckpoint::new(ResumeUtils::generate_task_id());
    let checkpoint_path = format!("{BUCKET_META_PREFIX}/{requested_task_id}_{RESUME_CHECKPOINT_FILE}");
    disk.write_all(
        RUSTFS_META_BUCKET,
        &checkpoint_path,
        serde_json::to_vec(&checkpoint)
            .expect("serialize mismatched checkpoint")
            .into(),
    )
    .await
    .expect("persist mismatched checkpoint");

    let error = match CheckpointManager::load_from_disk(disk, &requested_task_id).await {
        Ok(_) => panic!("checkpoint task id must be bound to its file name"),
        Err(error) => error,
    };

    assert!(error.to_string().contains("does not match"));
    temp_dir.close().expect("remove checkpoint binding test directory");
}

#[tokio::test]
async fn test_resume_utils() {
    let task_id1 = ResumeUtils::generate_task_id();
    let task_id2 = ResumeUtils::generate_task_id();

    assert_ne!(task_id1, task_id2);
    assert_eq!(task_id1.len(), 36); // UUID length
    assert_eq!(task_id2.len(), 36);
    assert!(validate_resume_task_id(&task_id1).is_ok());
    assert!(validate_resume_task_id(&format!("pool_0_set_0_{task_id1}")).is_err());
    assert!(validate_resume_task_id(&task_id1.to_uppercase()).is_err());
}

#[tokio::test]
async fn test_get_resumable_tasks_integration() {
    use super::super::{DiskOption, Endpoint, new_disk};
    use tempfile::TempDir;

    // Create a temporary directory for testing
    let temp_dir = TempDir::new().unwrap();
    let disk_path = temp_dir.path().join("test_disk");
    std::fs::create_dir_all(&disk_path).unwrap();

    // Create a local disk for testing
    let endpoint = Endpoint::try_from(disk_path.to_string_lossy().as_ref()).unwrap();
    let disk_option = DiskOption {
        cleanup: false,
        health_check: false,
    };
    let disk = new_disk(&endpoint, &disk_option).await.unwrap();

    // Create necessary directories first (ignore if already exist)
    let _ = disk.make_volume(RUSTFS_META_BUCKET).await;
    let _ = disk.make_volume(&format!("{RUSTFS_META_BUCKET}/{BUCKET_META_PREFIX}")).await;

    // Create some test resume state files
    let task_ids = vec![
        ResumeUtils::generate_task_id(),
        ResumeUtils::generate_task_id(),
        ResumeUtils::generate_task_id(),
    ];

    // Save resume state files for each task
    for task_id in &task_ids {
        let state = ResumeState::new(
            task_id.clone(),
            "erasure_set".to_string(),
            "pool_0_set_0".to_string(),
            vec!["bucket1".to_string(), "bucket2".to_string()],
        );

        let state_data = serde_json::to_vec(&state).unwrap();
        let file_path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_STATE_FILE}");

        disk.write_all(RUSTFS_META_BUCKET, &file_path, state_data.into())
            .await
            .unwrap();
    }

    // Also create some non-resume state files to test filtering
    let non_resume_files = vec![
        "other_file.txt",
        "task4_ahm_checkpoint.json",
        "task5_ahm_progress.json",
        "_ahm_resume_state.json", // Invalid: empty task ID
        "not-a-uuid_ahm_resume_state.json",
        "00000000-0000-4000-8000-000000000001_extra_ahm_resume_state.json",
    ];

    for file_name in non_resume_files {
        let file_path = format!("{BUCKET_META_PREFIX}/{file_name}");
        disk.write_all(RUSTFS_META_BUCKET, &file_path, b"test data".to_vec().into())
            .await
            .unwrap();
    }

    // Now call get_resumable_tasks to see if it finds the correct files
    let found_task_ids = ResumeUtils::get_resumable_tasks(&disk).await.unwrap();

    // Verify that only the valid resume state files are found
    assert_eq!(found_task_ids.len(), 3);
    for task_id in &task_ids {
        assert!(found_task_ids.contains(task_id), "Task ID {task_id} not found");
    }

    // Verify that invalid files are not included
    assert!(!found_task_ids.contains(&"".to_string()));
    assert!(!found_task_ids.contains(&"task4".to_string()));
    assert!(!found_task_ids.contains(&"task5".to_string()));
    assert!(!found_task_ids.contains(&"not-a-uuid".to_string()));

    let error = match ResumeManager::load_from_disk(disk.clone(), "../not-a-uuid").await {
        Ok(_) => panic!("a traversal-like task id must be rejected before reading metadata"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        Error::TaskExecutionFailed { message } if message == "Invalid resume task id"
    ));

    // Clean up
    temp_dir.close().unwrap();
}

#[tokio::test]
async fn resume_state_rejects_filename_and_json_task_id_mismatch() {
    use super::super::{DiskOption, Endpoint, new_disk};
    use tempfile::TempDir;

    let temp_dir = TempDir::new().expect("create resume mismatch test directory");
    let endpoint = Endpoint::try_from(temp_dir.path().to_string_lossy().as_ref()).expect("create test disk endpoint");
    let disk = new_disk(
        &endpoint,
        &DiskOption {
            cleanup: false,
            health_check: false,
        },
    )
    .await
    .expect("create resume mismatch test disk");
    match disk.make_volume(RUSTFS_META_BUCKET).await {
        Ok(()) | Err(DiskError::VolumeExists) => {}
        Err(error) => panic!("create metadata volume for resume mismatch test: {error}"),
    }

    let filename_task_id = ResumeUtils::generate_task_id();
    let state = ResumeState::new(
        ResumeUtils::generate_task_id(),
        "erasure_set".to_string(),
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
    );
    let path = format!("{BUCKET_META_PREFIX}/{filename_task_id}_{RESUME_STATE_FILE}");
    disk.write_all(
        RUSTFS_META_BUCKET,
        &path,
        serde_json::to_vec(&state).expect("serialize mismatched resume state").into(),
    )
    .await
    .expect("write mismatched resume state");

    let error = match ResumeManager::load_from_disk(disk.clone(), &filename_task_id).await {
        Ok(_) => panic!("resume state task id must match its filename"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        Error::TaskExecutionFailed { message } if message == "Resume state task id does not match filename"
    ));

    let checkpoint_filename_task_id = ResumeUtils::generate_task_id();
    let checkpoint = ResumeCheckpoint::new(ResumeUtils::generate_task_id());
    let checkpoint_path = format!("{BUCKET_META_PREFIX}/{checkpoint_filename_task_id}_{RESUME_CHECKPOINT_FILE}");
    disk.write_all(
        RUSTFS_META_BUCKET,
        &checkpoint_path,
        serde_json::to_vec(&checkpoint)
            .expect("serialize mismatched resume checkpoint")
            .into(),
    )
    .await
    .expect("write mismatched resume checkpoint");

    let error = match CheckpointManager::load_from_disk(disk, &checkpoint_filename_task_id).await {
        Ok(_) => panic!("resume checkpoint task id must match its filename"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        Error::TaskExecutionFailed { message } if message == "Resume checkpoint task id does not match filename"
    ));
}

async fn budget_fixture() -> (tempfile::TempDir, DiskStore, ResumeManager) {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id,
        "pool_0_set_0".to_string(),
        vec!["bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("replacement intent should persist");
    (temp_dir, disk, manager)
}

#[tokio::test]
async fn preformat_failures_do_not_consume_the_rebuild_budget() {
    // rustfs/rustfs#8565: a format fence rejection before `format.json`
    // exists is not a rebuild attempt.
    let (_temp_dir, disk, manager) = budget_fixture().await;
    let task_id = manager.get_state().await.task_id;
    for attempt in 1..=5 {
        manager
            .record_replacement_failure(&Error::Storage(crate::heal::EcstoreError::SlowDown), attempt)
            .await
            .expect("pre-format failure persists");
    }
    let state = ResumeManager::load_replacement_intent(disk.clone(), &task_id)
        .await
        .expect("reload")
        .get_state()
        .await;
    assert_eq!(state.replacement_phase, ReplacementPhase::Intent);
    assert_eq!(state.retry_count, 0, "pre-format failures must not spend the rebuild budget");
    assert!(
        state
            .error_message
            .as_deref()
            .is_some_and(|m| m.contains("reduce your request rate"))
    );
    assert_ne!(
        ReplacementRecoveryRecord::from_state(state.clone()).expect("record").state,
        ReplacementRecoveryState::Unrecoverable
    );

    // Genuine rebuild failures after formatting still exhaust the budget.
    manager
        .mark_replacement_rebuilding(state.replacement_target_identities.clone())
        .await
        .expect("format admitted");
    for attempt in 1..=state.max_retries {
        manager
            .record_replacement_failure(&Error::other("rebuild failed"), attempt)
            .await
            .expect("rebuild failure persists");
    }
    let exhausted = manager.get_state().await;
    assert_eq!(exhausted.retry_count, exhausted.max_retries);
    assert_eq!(
        ReplacementRecoveryRecord::from_state(exhausted).expect("record").state,
        ReplacementRecoveryState::Unrecoverable
    );
}

#[tokio::test]
async fn repeated_target_outages_never_consume_the_rebuild_budget() {
    let (_temp_dir, _disk, manager) = budget_fixture().await;
    let identities = manager.get_state().await.replacement_target_identities;
    manager
        .mark_replacement_rebuilding(identities)
        .await
        .expect("format admitted");
    manager
        .record_replacement_failure(&Error::other("one real failure"), 1)
        .await
        .expect("rebuild failure persists");
    for attempt in 2..=11 {
        manager
            .record_replacement_failure(&Error::ReplacementTargetNotReady("target offline".to_string()), attempt)
            .await
            .expect("outage persists as a deferral");
    }
    let state = manager.get_state().await;
    assert_eq!(state.retry_count, 1, "ten outages must leave the single real failure");
    assert!(state.replacement_retry_waiting_for_target);
    assert!(state.can_retry());
}

#[tokio::test]
async fn replacement_retry_does_not_treat_error_text_as_target_readiness() {
    let (_temp_dir, disk, manager) = budget_fixture().await;
    let identities = manager.get_state().await.replacement_target_identities;
    manager
        .mark_replacement_rebuilding(identities)
        .await
        .expect("format admitted");
    manager
        .defer_retry_until_target_ready()
        .await
        .expect("target readiness deferral persists");
    let failure = Error::transient_skip("object named target readiness deferred retry failed during rebuild");
    manager
        .record_replacement_failure(&failure, 2)
        .await
        .expect("rebuild failure persists");

    let task_id = manager.get_state().await.task_id;
    let state = ResumeManager::load_replacement_intent(disk, &task_id)
        .await
        .expect("failed intent remains loadable")
        .get_state()
        .await;
    assert_eq!(state.retry_count, 2, "error text must not bypass the rebuild retry budget");
    assert_eq!(state.error_message.as_deref(), Some(failure.to_string().as_str()));
}

fn blocked_marker_path(task_id: &str) -> String {
    format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_BLOCKED_FILE}")
}

#[tokio::test]
async fn blocked_checkpoint_is_unblocked_when_the_current_reader_accepts_it() {
    // rustfs/rustfs#8645: an older binary blocked a checkpoint whose digest it
    // could not verify. The compatible reader accepts it, so a revalidation
    // must clear the legacy marker instead of blocking the task forever.
    for legacy in LEGACY_SIGNED_CHECKPOINTS {
        let (temp_dir, disk) = schema_test_disk().await;
        let task_id = "00000000-0000-4000-8000-000000000002";
        let path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
        disk.write_all(RUSTFS_META_BUCKET, &path, legacy.as_bytes().to_vec().into())
            .await
            .expect("write signed legacy checkpoint");
        disk.write_all(
            RUSTFS_META_BUCKET,
            &blocked_marker_path(task_id),
            EcstoreDiskBytes::from_static(b"blocked"),
        )
        .await
        .expect("write legacy blocked marker");

        assert!(
            CheckpointManager::is_resumable(&disk, task_id)
                .await
                .expect("revalidation must accept the intact checkpoint")
        );
        assert!(!CheckpointManager::is_blocked(&disk, task_id).await, "revalidation clears the marker");
        assert!(
            disk.read_all(RUSTFS_META_BUCKET, &blocked_marker_path(task_id))
                .await
                .is_err(),
            "the marker file is removed"
        );
        assert_eq!(
            disk.read_all(RUSTFS_META_BUCKET, &path).await.expect("checkpoint retained"),
            legacy.as_bytes()
        );
        temp_dir.close().expect("remove revalidation fixture");
    }
}

#[tokio::test]
async fn tampered_checkpoint_stays_blocked_after_revalidation() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = "00000000-0000-4000-8000-000000000002";
    let path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
    let tampered = LEGACY_SIGNED_CHECKPOINTS[2].replace("\"current_object_index\":500", "\"current_object_index\":501");
    disk.write_all(RUSTFS_META_BUCKET, &path, tampered.as_bytes().to_vec().into())
        .await
        .expect("write tampered checkpoint");
    disk.write_all(
        RUSTFS_META_BUCKET,
        &blocked_marker_path(task_id),
        EcstoreDiskBytes::from_static(b"blocked"),
    )
    .await
    .expect("write legacy blocked marker");

    assert!(CheckpointManager::is_resumable(&disk, task_id).await.is_err());
    assert!(CheckpointManager::is_blocked(&disk, task_id).await);
    let marker = disk
        .read_all(RUSTFS_META_BUCKET, &blocked_marker_path(task_id))
        .await
        .expect("marker retained");
    let marker: serde_json::Value = serde_json::from_slice(&marker).expect("revalidated marker is structured");
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    let revalidate_after = marker["revalidate_after"].as_u64().expect("next revalidation time");
    assert!(revalidate_after > now + 3000, "revalidation is rescheduled about an hour later");
    assert!(marker["reason"].as_str().is_some_and(|reason| reason.contains("digest")));

    // Not due yet: the second call must not rewrite the marker.
    assert!(CheckpointManager::is_resumable(&disk, task_id).await.is_err());
    let unchanged = disk
        .read_all(RUSTFS_META_BUCKET, &blocked_marker_path(task_id))
        .await
        .expect("marker retained");
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&unchanged).expect("marker JSON"), marker);
    assert_eq!(
        disk.read_all(RUSTFS_META_BUCKET, &path).await.expect("checkpoint retained"),
        tampered.as_bytes()
    );
    temp_dir.close().expect("remove tampered revalidation fixture");
}

#[tokio::test]
async fn blocked_checkpoint_is_not_revalidated_before_its_schedule() {
    let (temp_dir, disk) = schema_test_disk().await;
    let task_id = "00000000-0000-4000-8000-000000000002";
    let path = format!("{BUCKET_META_PREFIX}/{task_id}_{RESUME_CHECKPOINT_FILE}");
    disk.write_all(RUSTFS_META_BUCKET, &path, LEGACY_SIGNED_CHECKPOINTS[2].as_bytes().to_vec().into())
        .await
        .expect("write intact checkpoint");
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    let marker = serde_json::json!({
        "schema": 1,
        "blocked_at": now,
        "revalidate_after": now + 3600,
        "reason": "digest mismatch observed by a previous reader",
    });
    disk.write_all(
        RUSTFS_META_BUCKET,
        &blocked_marker_path(task_id),
        serde_json::to_vec(&marker).expect("marker JSON").into(),
    )
    .await
    .expect("write scheduled marker");

    assert!(CheckpointManager::is_resumable(&disk, task_id).await.is_err());
    assert!(CheckpointManager::is_blocked(&disk, task_id).await);
    let retained = disk
        .read_all(RUSTFS_META_BUCKET, &blocked_marker_path(task_id))
        .await
        .expect("marker retained");
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&retained).expect("marker JSON"), marker);
    temp_dir.close().expect("remove scheduled revalidation fixture");
}

#[test]
fn replacement_candidate_merge_rejects_protocol_downgrade_in_either_read_order() {
    for downgrade in [false, true] {
        for reverse in [false, true] {
            let task_id = ResumeUtils::generate_task_id();
            let mut protocol_one = replacement_candidate_state(&task_id);
            protocol_one.replacement_revision = if downgrade { 11 } else { 9 };
            let mut protocol_two = replacement_candidate_state(&task_id);
            protocol_two.replacement_execution_protocol = 2;
            protocol_two.replacement_bucket_incarnations = Some(Default::default());
            protocol_two.replacement_revision = 10;
            let (first, second) = if reverse {
                (protocol_two, protocol_one)
            } else {
                (protocol_one, protocol_two)
            };
            let mut selected = None;
            merge_replacement_recovery_candidate(
                &mut selected,
                ReplacementRecoveryCandidate::new(first, "anchor-a", false).expect("first durable copy"),
            )
            .expect("initial observation");
            let result = merge_replacement_recovery_candidate(
                &mut selected,
                ReplacementRecoveryCandidate::new(second, "anchor-b", true).expect("second durable copy"),
            );
            if downgrade {
                assert!(
                    matches!(result, Err(Error::ReplacementGenerationConflict { .. })),
                    "protocol 1 at a newer revision must not erase protocol 2, reverse={reverse}"
                );
            } else {
                result.expect("protocol 1 at an older revision may advance to protocol 2");
                let state = selected.expect("selected upgraded generation").state;
                assert_eq!(state.replacement_execution_protocol, 2);
                assert_eq!(state.replacement_revision, 10);
            }
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn replacement_recovery_survives_same_named_bucket_deletion_and_recreation() {
    use crate::heal::storage_api::{
        storage::{BucketOperations as _, DeleteBucketOptions, DiskSetSelector, MakeBucketOptions, StorageAdminApi as _},
        test_support::{init_bucket_metadata_sys, isolated_store_over_temp_disks},
    };

    let (_directories, store) = Box::pin(isolated_store_over_temp_disks()).await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let bucket = "ahm-replacement";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create legal same-name bucket");
    let disk = store
        .disk_set_inventory(DiskSetSelector::new(0, 0))
        .await
        .expect("survivor inventory")
        .into_iter()
        .flatten()
        .next()
        .expect("survivor disk");
    let task_id = ResumeUtils::generate_task_id();
    let manager = ResumeManager::new_replacement_intent(
        disk.clone(),
        task_id.clone(),
        "pool_0_set_0".to_string(),
        vec!["other-bucket".to_string()],
        vec!["replacement-a".to_string()],
        vec![ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "1:2:3".to_string(),
        }],
    )
    .await
    .expect("persist sealed replacement intent");
    let expected = manager.get_state().await;
    store
        .delete_bucket(bucket, &DeleteBucketOptions::default())
        .await
        .expect("delete same-name user bucket");
    let resumed = ResumeManager::load_replacement_intent(disk.clone(), &task_id)
        .await
        .expect("sealed intent remains recoverable");
    assert_eq!(resumed.get_state().await, expected);
    assert_eq!(
        ResumeUtils::get_replacement_intent_tasks(&disk)
            .await
            .expect("scanner recovery enumeration"),
        std::slice::from_ref(&task_id)
    );
    resumed
        .mark_replacement_completed_and_verified()
        .await
        .expect("replacement can finish after deletion");
    resumed
        .ensure_replacement_completion_proof()
        .await
        .expect("persist completion proof");
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("recreate same-name user bucket");
    store
        .delete_bucket(bucket, &DeleteBucketOptions::default())
        .await
        .expect("delete recreated bucket");
    let proof = ResumeManager::load_replacement_completion_proof(disk.clone(), &task_id)
        .await
        .expect("completion proof survives recreation");
    assert_eq!(proof.task_id, task_id);
    assert_eq!(
        ResumeManager::load_replacement_intent(disk, &task_id)
            .await
            .expect("verified intent survives")
            .get_state()
            .await
            .replacement_phase,
        ReplacementPhase::Verified
    );
}
