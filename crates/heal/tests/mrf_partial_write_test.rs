// Copyright 2026 RustFS Team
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

//! Real local EC12+4 members and the production MRF consumer/manager. These
//! tests never start a scanner, auto-heal, or an explicit Admin Heal request.
//! Run with nextest: channel and storage singletons require separate processes.

#![recursion_limit = "256"]

use rustfs_heal::heal::{
    manager::{HealConfig, HealManager},
    mrf_queue::{self, snapshot::inspect_local_committed_snapshot},
    storage::ECStoreHealStorage,
};
use rustfs_test_utils::TestECStoreEnv;
use std::{collections::HashSet, future::Future, path::Path, sync::Arc, time::Duration};
use tokio::io::AsyncReadExt;

mod storage_api;
use storage_api::endpoint_index::local_disk_map_read;
use storage_api::integration::{
    BucketOperations, DeleteBucketOptions, DiskAPI, DiskError, DiskStore, EcstoreStorageError, ObjectIO, ObjectOperations,
    ObjectOptions, PutObjReader, RUSTFS_META_BUCKET, ReadOptions,
};

const SNAPSHOT_LIMIT: usize = 64 * 1024 * 1024;

async fn register_coordinator_journal_disks(env: &TestECStoreEnv) {
    let endpoints = env.endpoint_pools.as_ref()[0].endpoints.as_ref();
    assert_eq!(endpoints.len(), 16, "the fixture retains the complete EC12+4 topology");
    assert!(
        endpoints.iter().all(|endpoint| endpoint.is_local),
        "I/O stand-ins remain genuine local members"
    );
    let coordinator: HashSet<_> = endpoints.iter().take(4).map(ToString::to_string).collect();
    assert_eq!(coordinator.len(), 4);

    // MRF reads this path map; source authority and reconnect slot vectors use
    // the complete topology. Restrict journal visibility without relabeling it.
    let registered = local_disk_map_read().await;
    assert_eq!(registered.values().flatten().count(), 16, "all physical members start registered");
    let map = Arc::clone(tokio::sync::OwnedRwLockReadGuard::rwlock(&registered));
    drop(registered); // Release the read owner before acquiring the same map for write.
    let mut registered = map.write().await;
    registered.retain(|path, _| coordinator.contains(path));
    assert_eq!(registered.len(), 4, "only the coordinator's journal disks are visible to MRF");
    assert!(registered.values().all(Option::is_some), "all four journal members remain initialized");
    drop(registered);

    let set = env.ecstore.pools[0].get_disks(0);
    let disks = set.disks.read().await;
    assert_eq!(disks.len(), 16, "journal scoping must not shrink the data set");
    assert!(
        disks.iter().all(|disk| disk.as_ref().is_some_and(|disk| disk.is_local())),
        "journal scoping must preserve every original local I/O handle"
    );
}

async fn assert_coordinator_journal_disks(env: &TestECStoreEnv) {
    let endpoints = env.endpoint_pools.as_ref()[0].endpoints.as_ref();
    assert_eq!(endpoints.len(), 16, "the native source topology must remain complete");
    assert!(endpoints.iter().all(|endpoint| endpoint.is_local));
    let expected: HashSet<_> = endpoints.iter().take(4).map(ToString::to_string).collect();
    let registered = local_disk_map_read().await;
    let actual: HashSet<_> = registered.keys().cloned().collect();
    // Setup is the only retain. Reconnect can only insert/update afterwards,
    // so an extra journal member cannot disappear before this assertion.
    assert_eq!(actual, expected, "reconnect must not expand coordinator journal visibility");
    assert!(
        registered.values().all(Option::is_some),
        "all four journal members must remain initialized"
    );
    drop(registered);
    let set = env.ecstore.pools[0].get_disks(0);
    let disks = set.disks.read().await;
    assert_eq!(disks.len(), 16, "journal verification must preserve every data slot");
    assert!(disks.iter().all(|disk| disk.as_ref().is_some_and(|disk| disk.is_local())));
}

#[tokio::test]
async fn partial_write_persistence_failure_is_reported_and_retained_for_retry() {
    use rustfs_common::mrf_channel::{MrfDurableAdmissionError, MrfScope, persist_partial_write_intent};
    let root = tempfile::tempdir().expect("failure fixture directory");
    let env = TestECStoreEnv::builder().base_dir(root.path()).build().await;
    env.make_bucket("partial-persistence", false).await;
    let manager = manager(&env);
    mrf_queue::spawn_mrf_consumer(manager.clone());
    let scope = MrfScope {
        pool_index: 0,
        set_index: 0,
    };
    persist_partial_write_intent("partial-persistence", "old.bin", None, scope)
        .await
        .expect("initial responsibility must commit");
    assert!(snapshot_contains("old.bin").await);
    let snapshot = inspect_local_committed_snapshot(SNAPSHOT_LIMIT)
        .await
        .expect("initial committed snapshot should validate")
        .expect("initial responsibility should have a committed snapshot");
    // Block only the successor manifest, preserving the committed anchor.
    // Removing each empty blocker restores writes in one operation, so the
    // consumer cannot recreate a directory between removal and restoration.
    let manifest_path = format!(".heal-mrf-commit.{}.bin", 1 - snapshot.slot());
    let manifest_blockers: Vec<_> = env
        .disk_paths
        .iter()
        .map(|path| path.join(RUSTFS_META_BUCKET).join(&manifest_path))
        .collect();
    for path in &manifest_blockers {
        tokio::fs::create_dir(path)
            .await
            .expect("block successor checkpoint manifest");
    }
    assert_eq!(
        persist_partial_write_intent("partial-persistence", "new.bin", None, scope).await,
        Err(MrfDurableAdmissionError::Persistence),
        "failed checkpoint publication must not be acknowledged as durable success"
    );
    for path in &manifest_blockers {
        tokio::fs::remove_dir(path).await.expect("remove checkpoint manifest blocker");
    }
    for disk in env.ecstore.pools[0].get_disks(0).disks.read().await.iter().flatten() {
        disk.reset_health_for_store_init_retry();
    }
    assert!(
        wait_until(|| async { snapshot_contains("new.bin").await }).await,
        "the failed durable submission must remain resident and retry publication"
    );
    assert!(
        snapshot_contains("old.bin").await,
        "retry must preserve the previously admitted obligation"
    );
}

#[test]
fn legacy_unbound_generation_is_parked_and_requires_explicit_risk_acceptance() {
    const STACK_SIZE: usize = 8 * 1024 * 1024;
    std::thread::Builder::new()
        .name("mrf-unbound-lifecycle".to_owned())
        .stack_size(STACK_SIZE)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .thread_stack_size(STACK_SIZE)
                .enable_all()
                .build()
                .expect("unbound lifecycle runtime should build");
            runtime.block_on(legacy_unbound_generation_is_parked_and_requires_explicit_risk_acceptance_inner());
        })
        .expect("unbound lifecycle test thread should spawn")
        .join()
        .expect("unbound lifecycle test thread should finish");
}

async fn legacy_unbound_generation_is_parked_and_requires_explicit_risk_acceptance_inner() {
    use rustfs_common::mrf_channel::{MrfScope, persist_partial_write_intent};

    temp_env::async_with_vars([("RUSTFS_HEAL_MRF_ENABLE", Some("true"))], async {
        let root = tempfile::tempdir().expect("unbound lifecycle fixture directory");
        let env = TestECStoreEnv::builder().base_dir(root.path()).build().await;
        env.make_bucket("unbound-lifecycle", false).await;
        let manager = manager(&env);
        manager.start().await.expect("manager should start");
        mrf_queue::spawn_mrf_consumer(manager.clone());
        persist_partial_write_intent(
            "unbound-lifecycle",
            "legacy.bin",
            None,
            MrfScope {
                pool_index: 0,
                set_index: 0,
            },
        )
        .await
        .expect("old-format intent should still be durably admitted");
        env.ecstore
            .delete_bucket("unbound-lifecycle", &DeleteBucketOptions::default())
            .await
            .expect("delete the legacy intent's bucket through the supported lifecycle");

        assert!(
            wait_until(|| async {
                mrf_queue::list_legacy_responsibilities(None, 8).await.is_ok_and(|snapshot| {
                    snapshot
                        .responsibilities
                        .iter()
                        .any(|item| item.bucket == "unbound-lifecycle" && item.object == "legacy.bin")
                })
            })
            .await,
            "unbound old journal intent must become visible"
        );
        let snapshot = mrf_queue::list_legacy_responsibilities(None, 8)
            .await
            .expect("listing should be available");
        let entry = snapshot
            .responsibilities
            .iter()
            .find(|item| item.bucket == "unbound-lifecycle" && item.object == "legacy.bin")
            .expect("visible generation-unknown entry");
        assert_eq!(entry.status, "legacy_generation_unobserved");
        assert_eq!(entry.bucket_incarnation_id, None);
        assert_eq!(snapshot.contract_version, 2);
        assert!(entry.source_bucket_incarnation_id.is_none());
        assert!(
            snapshot_contains("legacy.bin").await,
            "generation uncertainty must preserve journal responsibility"
        );
        let operations = manager.operations_snapshot().await;
        assert_eq!(
            operations.queue_length, 0,
            "unbound old intent must not be sent to the current bucket generation"
        );

        assert!(
            matches!(
                mrf_queue::refresh_legacy_responsibility(entry.responsibility_id, None).await,
                Err(rustfs_heal::heal::mrf_queue::MrfLifecycleControlError::BucketIdentityUnresolved)
            ),
            "an absent bucket is not retirement proof"
        );
        assert!(snapshot_contains("legacy.bin").await, "failed observation must retain the durable intent");
        env.make_bucket("unbound-lifecycle", false).await;
        mrf_queue::refresh_legacy_responsibility(entry.responsibility_id, None)
            .await
            .expect("explicit refresh may observe a recreated bucket without binding the old source");
        let refreshed = mrf_queue::list_legacy_responsibilities(None, 8)
            .await
            .expect("read refreshed observation");
        let refreshed = refreshed
            .responsibilities
            .iter()
            .find(|row| row.responsibility_id == entry.responsibility_id)
            .expect("refresh must preserve the responsibility ID");
        assert_eq!(refreshed.status, "legacy_generation_unknown");
        assert_eq!(refreshed.source_bucket_incarnation_id, None);
        let observed = refreshed
            .bucket_incarnation_id
            .expect("refresh records a real current identity");
        assert!(matches!(
            mrf_queue::refresh_legacy_responsibility(entry.responsibility_id, None).await,
            Err(rustfs_heal::heal::mrf_queue::MrfLifecycleControlError::StaleGeneration)
        ));
        assert!(matches!(
            mrf_queue::recheck_legacy_responsibility(entry.responsibility_id, observed).await,
            Err(rustfs_heal::heal::mrf_queue::MrfLifecycleControlError::InvalidAction(_))
        ));
        mrf_queue::accept_unverified_legacy_risk(mrf_queue::MrfLegacyRiskAcceptanceRequest {
            responsibility_id: entry.responsibility_id,
            expected_bucket_incarnation_id: observed,
            acknowledge_unknown_source_incarnation: true,
            acknowledge_incarnation_mismatch: false,
            actor: "integration-test-operator".to_string(),
            reason: "The old journal has no source bucket-generation binding".to_string(),
            reference: "TEST-ISSUE-2682-UNBOUND".to_string(),
            request_id: uuid::Uuid::new_v4(),
        })
        .await
        .expect("unbound risk disposition requires explicit acknowledgment and must be durable");
        assert!(
            snapshot_contains("legacy.bin").await,
            "risk acknowledgment must not delete the intent record"
        );
        let accepted = mrf_queue::list_legacy_responsibilities(None, 8)
            .await
            .expect("accepted status should be readable");
        let accepted = accepted
            .responsibilities
            .iter()
            .find(|item| item.responsibility_id == entry.responsibility_id)
            .expect("accepted unbound generation remains visible");
        assert_eq!(accepted.status, "operator_accepted_unverified");
        assert!(
            accepted
                .accepted
                .as_ref()
                .is_some_and(|audit| audit.acknowledged_unknown_source_incarnation)
        );
        manager.stop().await.expect("manager should stop");
    })
    .await;
}

#[test]
fn unversioned_deleted_partial_write_is_discharged_by_an_absence_proof() {
    const STACK_SIZE: usize = 8 * 1024 * 1024;
    std::thread::Builder::new()
        .name("mrf-partial-write-absence".to_owned())
        .stack_size(STACK_SIZE)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .thread_stack_size(STACK_SIZE)
                .enable_all()
                .build()
                .expect("partial-write absence runtime should build");
            runtime.block_on(unversioned_deleted_partial_write_is_discharged_by_an_absence_proof_inner());
        })
        .expect("partial-write absence test thread should spawn")
        .join()
        .expect("partial-write absence test thread should finish");
}

async fn unversioned_deleted_partial_write_is_discharged_by_an_absence_proof_inner() {
    use rustfs_common::mrf_channel::{MrfScope, persist_partial_write_intent_with_incarnation};

    temp_env::async_with_vars([("RUSTFS_HEAL_MRF_ENABLE", Some("true"))], async {
        let root = tempfile::tempdir().expect("partial-write absence fixture directory");
        let env = TestECStoreEnv::builder().disk_count(16).base_dir(root.path()).build().await;
        env.make_bucket("partial-absence", false).await;
        register_coordinator_journal_disks(&env).await;

        let manager = manager(&env);
        mrf_queue::spawn_mrf_consumer(manager.clone());
        let source_bucket_incarnation_id = env.ecstore.pools[0]
            .get_disks(0)
            .bucket_incarnation_id_from_disk("partial-absence")
            .await
            .expect("fixture bucket source incarnation");
        for (object, version_id) in [
            ("deleted-unversioned.bin", None),
            ("deleted-versioned.bin", Some(uuid::Uuid::new_v4())),
        ] {
            persist_partial_write_intent_with_incarnation(
                "partial-absence",
                object,
                version_id,
                MrfScope {
                    pool_index: 0,
                    set_index: 0,
                },
                Some(source_bucket_incarnation_id),
            )
            .await
            .expect("durable partial-write responsibility must commit before scheduling");
            assert!(snapshot_contains(object).await, "committed responsibility must exist before repair runs");
        }

        manager.start().await.expect("MRF scheduler should start");
        for object in ["deleted-unversioned.bin", "deleted-versioned.bin"] {
            assert!(
                wait_until(|| async { !snapshot_contains(object).await }).await,
                "complete absence proof must discharge the durable responsibility"
            );
        }
        assert!(
            wait_until(|| async {
                let snapshot = manager.operations_snapshot().await;
                snapshot.queue_length == 0 && snapshot.active_tasks == 0
            })
            .await,
            "discharged absence repair must leave no queued work"
        );
        manager.stop().await.expect("absence manager should stop");
        assert_coordinator_journal_disks(&env).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_delete_generation_conflict_parks_partial_write_until_recheck() {
    use rustfs_common::mrf_channel::{MrfScope, persist_partial_write_intent_with_incarnation};
    use storage_api::integration::{DeleteOptions, DeleteRecoveryAction, DeleteRecoveryState, lookup_config_for_pools};

    let bucket = "partial-delete-conflict";
    let object = "slice";
    temp_env::async_with_vars(
        [
            ("RUSTFS_STORAGE_CLASS_STANDARD", Some("EC:3")),
            ("RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE", Some("false")),
        ],
        Box::pin(async {
            let root = tempfile::tempdir().expect("fixture root");
            let stop = tokio_util::sync::CancellationToken::new();
            stop.cancel(); // The test owns recovery of the seeded receipts.
            let env = TestECStoreEnv::builder()
                .disk_count(9)
                .base_dir(root.path())
                .shutdown_token(stop)
                .build()
                .await;
            env.ecstore.set_storage_class(
                lookup_config_for_pools(&Default::default(), &[9]).expect("EC:3 storage class for the nine-drive set"),
            );
            env.make_bucket(bucket, false).await;
            put(&env, bucket, object, &vec![1; 1024 * 1024], false).await;
            put(&env, bucket, "other-generation", &vec![2; 1024 * 1024], false).await;
            let live = env.disk_paths[8].join(bucket).join(object);
            let matching = root.path().join("saved-source");
            let foreign = env.disk_paths[8].join(bucket).join("other-generation");
            std::fs::rename(&live, &matching).expect("save the matching ninth shard");
            std::fs::rename(&foreign, &live).expect("return a drive with a different generation");
            let foreign_meta = std::fs::read(live.join("xl.meta")).expect("live foreign metadata");
            let set = env.ecstore.pools[0].get_disks(0);
            let disks = set
                .disks
                .read()
                .await
                .iter()
                .map(|d| d.clone().expect("online disk"))
                .collect::<Vec<_>>();
            let shard = disks[8]
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("live foreign shard");
            assert_eq!((shard.erasure.data_blocks, shard.erasure.parity_blocks), (6, 3));
            let foreign_payload = live
                .join(shard.data_dir.expect("external shard data directory").to_string())
                .join("part.1");
            let foreign_bytes = std::fs::read(&foreign_payload).expect("original generation B shard");
            let incarnation = set.bucket_incarnation_id_from_disk(bucket).await.expect("bucket incarnation");
            let transaction = uuid::Uuid::new_v4();
            for disk in &disks[..8] {
                disk.delete_version_recoverable(
                    bucket,
                    object,
                    rustfs_filemeta::FileInfo {
                        name: object.to_owned(),
                        ..Default::default()
                    },
                    false,
                    DeleteOptions {
                        old_data_dir: Some(transaction),
                        delete_recovery_bucket_incarnation: Some(incarnation),
                        ..Default::default()
                    },
                )
                .await
                .expect("prepare delete of generation A");
            }
            let mut receipts = Vec::new();
            for disk in &disks[..8] {
                let prepared = disk
                    .inspect_delete_transaction(bucket, object, transaction)
                    .await
                    .expect("prepared delete");
                let committed = disk
                    .settle_delete_transaction(
                        bucket,
                        object,
                        transaction,
                        prepared.fingerprint,
                        DeleteRecoveryAction::PublishCommit,
                    )
                    .await
                    .expect("publish committed receipt");
                assert_eq!(committed.state, DeleteRecoveryState::QuorumCommitted);
                receipts.push(committed);
            }
            let manager = manager(&env);
            mrf_queue::spawn_mrf_consumer(manager.clone());
            persist_partial_write_intent_with_incarnation(
                bucket,
                object,
                None,
                MrfScope {
                    pool_index: 0,
                    set_index: 0,
                },
                Some(incarnation),
            )
            .await
            .expect("persist the original partial-write responsibility");
            manager.start().await.expect("start scheduler");
            assert!(
                wait_until(|| async {
                    mrf_queue::list_legacy_responsibilities(None, 16).await.is_ok_and(|page| {
                        page.responsibilities.iter().any(|row| {
                            row.bucket == bucket
                                && row.object == object
                                && row.status == "blocked_delete_generation_conflict"
                                && row.delete_transaction_id == Some(transaction)
                        })
                    })
                })
                .await,
                "confirmed conflict must park the exact responsibility"
            );
            let held = mrf_queue::list_legacy_responsibilities(None, 16)
                .await
                .expect("parked responsibilities")
                .responsibilities
                .into_iter()
                .find(|row| row.delete_transaction_id == Some(transaction))
                .expect("blocked transaction");
            assert!(snapshot_contains(object).await);
            assert_eq!(std::fs::read(live.join("xl.meta")).expect("preserved live metadata"), foreign_meta);
            assert_eq!(std::fs::read(foreign_payload).expect("preserved live shard"), foreign_bytes);
            for (disk, before) in disks.iter().zip(receipts) {
                assert_eq!(
                    disk.inspect_delete_transaction(bucket, object, transaction)
                        .await
                        .expect("retained receipt"),
                    before
                );
            }
            assert_eq!(
                disks[8]
                    .inspect_delete_transaction(bucket, object, transaction)
                    .await
                    .expect("untouched ninth disk")
                    .state,
                DeleteRecoveryState::Absent
            );

            std::fs::rename(&live, &foreign).expect("retain the conflicting generation separately");
            std::fs::rename(&matching, &live).expect("restore matching evidence");
            mrf_queue::recheck_legacy_responsibility(held.responsibility_id, incarnation)
                .await
                .expect("operator recheck");
            assert!(
                wait_until(|| async { !snapshot_contains(object).await }).await,
                "matching source must let recovery finish"
            );
            assert!(!live.join("xl.meta").exists());
            manager.stop().await.expect("stop scheduler");
        }),
    )
    .await;
}

#[test]
fn issue_9669_finished_delete_and_separate_legacy_backup_parks_mrf_and_emits_keyed_storage_event() {
    const STACK_SIZE: usize = 8 * 1024 * 1024;
    std::thread::Builder::new()
        .name("issue-9669-repro".to_owned())
        .stack_size(STACK_SIZE)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(STACK_SIZE)
                .enable_all()
                .build()
                .expect("issue 9669 test runtime should build");
            runtime.block_on(issue_9669_finished_delete_and_separate_legacy_backup_inner());
        })
        .expect("issue 9669 test thread should spawn")
        .join()
        .expect("issue 9669 test thread should finish");
}

async fn issue_9669_finished_delete_and_separate_legacy_backup_inner() {
    use rustfs_common::mrf_channel::{MrfScope, persist_partial_write_intent_with_incarnation};
    use rustfs_heal::heal::storage::HealStorageAPI;
    use rustfs_heal_contracts::heal_channel::HealOpts;
    use storage_api::integration::{DeleteOptions, DeleteRecoveryAction, DeleteRecoveryState, lookup_config_for_pools};
    use tracing::instrument::WithSubscriber;

    #[derive(Clone, Default)]
    struct CapturedEvent {
        level: Option<tracing::Level>,
        target: String,
        event: Option<String>,
        operation: Option<String>,
        bucket: Option<String>,
        object: Option<String>,
        result: Option<String>,
    }

    impl tracing::field::Visit for CapturedEvent {
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            match field.name() {
                "event" => self.event = Some(value.to_owned()),
                "operation" => self.operation = Some(value.to_owned()),
                "bucket" => self.bucket = Some(value.to_owned()),
                "object" => self.object = Some(value.to_owned()),
                "result" => self.result = Some(value.to_owned()),
                _ => {}
            }
        }

        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            let formatted = format!("{value:?}").trim_matches('"').to_owned();
            self.record_str(field, &formatted);
        }
    }

    #[derive(Clone, Default)]
    struct TargetErrorCapture(Arc<std::sync::Mutex<Vec<CapturedEvent>>>);

    impl TargetErrorCapture {
        fn count(&self, level: tracing::Level, target: &str) -> usize {
            self.0
                .lock()
                .expect("capture")
                .iter()
                .filter(|ev| ev.level == Some(level) && ev.target == target)
                .count()
        }

        fn count_repair_op(&self, level: tracing::Level, operation: &str, bucket: &str, object: &str) -> usize {
            self.0
                .lock()
                .expect("capture")
                .iter()
                .filter(|ev| {
                    ev.level == Some(level)
                        && ev.target == "rustfs::heal::storage"
                        && ev.event.as_deref() == Some("heal_storage_repair_op")
                        && ev.operation.as_deref() == Some(operation)
                        && ev.bucket.as_deref() == Some(bucket)
                        && ev.object.as_deref() == Some(object)
                        && ev.result.as_deref() == Some("failed")
                })
                .count()
        }
    }

    impl tracing::Subscriber for TargetErrorCapture {
        fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut captured = CapturedEvent {
                level: Some(*event.metadata().level()),
                target: event.metadata().target().to_owned(),
                ..Default::default()
            };
            event.record(&mut captured);
            self.0.lock().expect("capture").push(captured);
        }
        fn enter(&self, _span: &tracing::span::Id) {}
        fn exit(&self, _span: &tracing::span::Id) {}
    }

    let bucket = "ambiguous-residue-9669";
    let object = "slice";
    temp_env::async_with_vars(
        [
            ("RUSTFS_STORAGE_CLASS_STANDARD", Some("EC:4")),
            ("RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE", Some("false")),
        ],
        Box::pin(async {
            let root = tempfile::tempdir().expect("fixture root");
            let stop = tokio_util::sync::CancellationToken::new();
            stop.cancel(); // Test owns recovery of the seeded receipts.
            let env = TestECStoreEnv::builder()
                .disk_count(12)
                .base_dir(root.path())
                .shutdown_token(stop)
                .build()
                .await;
            env.ecstore.set_storage_class(
                lookup_config_for_pools(&Default::default(), &[12]).expect("EC:4 storage class for 12-drive set"),
            );
            env.make_bucket(bucket, false).await;

            // Put generation A (older), then wait >1s and put generation B (strictly newer)
            // so Transaction B's standalone xl.meta.bkp is genuinely ambiguous / conflicting_history
            // and MUST NOT be auto-discarded as superseded by Transaction A.
            put(&env, bucket, object, &vec![1u8; 4096], false).await;
            tokio::time::sleep(Duration::from_millis(1100)).await;
            put(&env, bucket, "newer-backup-source", &vec![2u8; 4096], false).await;
            let newer_meta_bytes = std::fs::read(env.disk_paths[0].join(bucket).join("newer-backup-source").join("xl.meta"))
                .expect("newer xl.meta bytes");

            let set = env.ecstore.pools[0].get_disks(0);
            let disks = set
                .disks
                .read()
                .await
                .iter()
                .map(|d| d.clone().expect("online disk"))
                .collect::<Vec<_>>();
            let incarnation = set.bucket_incarnation_id_from_disk(bucket).await.expect("bucket incarnation");

            // Transaction A: finished delete (delete-prepared + delete-quorum-committed + delete-commit-finished) on 12/12 drives.
            let tx_a = uuid::Uuid::new_v4();
            for disk in &disks {
                disk.delete_version_recoverable(
                    bucket,
                    object,
                    rustfs_filemeta::FileInfo {
                        name: object.to_owned(),
                        ..Default::default()
                    },
                    false,
                    DeleteOptions {
                        old_data_dir: Some(tx_a),
                        delete_recovery_bucket_incarnation: Some(incarnation),
                        ..Default::default()
                    },
                )
                .await
                .expect("prepare tx_a delete");
            }
            for disk in &disks {
                let prepared = disk
                    .inspect_delete_transaction(bucket, object, tx_a)
                    .await
                    .expect("prepared tx_a");
                let committed = disk
                    .settle_delete_transaction(bucket, object, tx_a, prepared.fingerprint, DeleteRecoveryAction::PublishCommit)
                    .await
                    .expect("publish tx_a commit");
                assert_eq!(committed.state, DeleteRecoveryState::QuorumCommitted);
                let finished = disk
                    .settle_delete_transaction(bucket, object, tx_a, committed.fingerprint, DeleteRecoveryAction::FinishCommit)
                    .await
                    .expect("finish tx_a commit");
                assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
            }

            // Transaction B: legacy_ambiguous (standalone xl.meta.bkp, no journal) on 1/12 drive; absent on 11/12.
            let tx_b = uuid::Uuid::new_v4();
            let tx_b_dir = env.disk_paths[0].join(bucket).join(object).join(tx_b.to_string());
            std::fs::create_dir_all(&tx_b_dir).expect("create tx_b dir on disk 0");
            let tx_b_backup = tx_b_dir.join("xl.meta.bkp");
            std::fs::write(&tx_b_backup, &newer_meta_bytes).expect("write ambiguous tx_b xl.meta.bkp");

            // Confirm exact #9669 on-disk state: 0/12 xl.meta, 12/12 CommitFinished tx_a, 1/12 LegacyAmbiguous tx_b.
            for (idx, disk) in disks.iter().enumerate() {
                let st_a = disk
                    .inspect_delete_transaction(bucket, object, tx_a)
                    .await
                    .expect("inspect tx_a");
                assert_eq!(st_a.state, DeleteRecoveryState::CommitFinished, "disk {idx} tx_a");
                assert!(st_a.current_digest.is_none(), "disk {idx} must have no live xl.meta");
                let st_b = disk
                    .inspect_delete_transaction(bucket, object, tx_b)
                    .await
                    .expect("inspect tx_b");
                if idx == 0 {
                    assert_eq!(st_b.state, DeleteRecoveryState::LegacyAmbiguous, "disk 0 tx_b");
                    assert!(st_b.journal.is_none(), "disk 0 tx_b has no journal");
                } else {
                    assert_eq!(st_b.state, DeleteRecoveryState::Absent, "disk {idx} tx_b");
                }
            }
            let head_err = env
                .ecstore
                .get_object_info(bucket, object, &ObjectOptions::default())
                .await
                .expect_err("S3 HEAD/get_object_info must return not found (404)");
            assert!(
                matches!(head_err, EcstoreStorageError::ObjectNotFound(_, _)),
                "expected ObjectNotFound, got {head_err:?}"
            );

            // Probe 1: exact-key recover_delete_transactions_at_incarnation must surface DeleteRecoveryLegacyAmbiguous (not SlowDown).
            let exact_err = env
                .ecstore
                .recover_delete_transactions_at_incarnation(
                    bucket,
                    Some(object),
                    Some(incarnation),
                    &HealOpts {
                        pool: Some(0),
                        set: Some(0),
                        ..Default::default()
                    },
                )
                .await
                .expect_err("exact-key delete recovery must report ambiguous legacy residue");
            eprintln!("[REPRO #9669 Probe 1] recover_delete_transactions_at_incarnation => {exact_err:?}");

            // Probe 2: incarnation-fenced storage heal must emit keyed heal_storage_repair_op ERROR on first failure
            // and suppress repeated identical failures within the suppression window.
            let capture = TargetErrorCapture::default();
            let storage = ECStoreHealStorage::new(env.ecstore.clone());
            let storage_opts = HealOpts {
                pool: Some(0),
                set: Some(0),
                ..Default::default()
            };
            for _ in 0..2 {
                let storage_outcome = storage
                    .heal_mrf_object_at_incarnation(bucket, object, None, incarnation, &storage_opts)
                    .with_subscriber(capture.clone())
                    .await;
                let storage_err = match storage_outcome {
                    Err(err) => err,
                    Ok(res) => res
                        .error
                        .expect("MRF storage heal must report DeleteRecoveryLegacyAmbiguous in outer or inner error"),
                };
                assert!(
                    matches!(
                        storage_err,
                        rustfs_heal::Error::Storage(EcstoreStorageError::DeleteRecoveryLegacyAmbiguous)
                    ),
                    "expected DeleteRecoveryLegacyAmbiguous, got {storage_err:?}"
                );
            }
            let storage_error_logs = capture.count(tracing::Level::ERROR, "rustfs::heal::storage");
            eprintln!("[REPRO #9669 Probe 2] heal_mrf_object_at_incarnation => storage_error_logs={storage_error_logs}");

            // Also verify ordinary incarnation-fenced heal_object_at_incarnation emits a keyed storage ERROR
            // for an unscoped request (distinct scope key from pool=0,set=0) and suppresses repeats.
            let ordinary_capture = TargetErrorCapture::default();
            for _ in 0..2 {
                let ordinary_outcome = storage
                    .heal_object_at_incarnation(bucket, object, None, incarnation, &HealOpts::default())
                    .with_subscriber(ordinary_capture.clone())
                    .await;
                let ordinary_err = match ordinary_outcome {
                    Err(err) => err,
                    Ok(res) => res
                        .error
                        .expect("incarnation object heal must report DeleteRecoveryLegacyAmbiguous"),
                };
                assert!(matches!(
                    ordinary_err,
                    rustfs_heal::Error::Storage(EcstoreStorageError::DeleteRecoveryLegacyAmbiguous)
                ));
            }
            assert_eq!(
                ordinary_capture.count_repair_op(tracing::Level::ERROR, "heal_object_at_incarnation", bucket, object),
                1,
                "heal_object_at_incarnation must emit 1 keyed heal_storage_repair_op ERROR and suppress repeats"
            );

            // Also verify ordinary HealType::Object receipt entry (ECStoreHealStorage::heal_object_with_receipt)
            // emits the documented keyed heal_storage_repair_op ERROR once and suppresses repeats.
            let receipt_capture = TargetErrorCapture::default();
            let receipt_opts = HealOpts {
                pool: Some(0),
                set: None,
                ..Default::default()
            };
            for _ in 0..2 {
                let receipt_outcome = storage
                    .heal_object_with_receipt(bucket, object, None, &receipt_opts)
                    .with_subscriber(receipt_capture.clone())
                    .await;
                let receipt_err = match receipt_outcome {
                    Err(err) => err,
                    Ok(res) => res
                        .error
                        .expect("heal_object_with_receipt must report DeleteRecoveryLegacyAmbiguous"),
                };
                assert!(matches!(
                    receipt_err,
                    rustfs_heal::Error::Storage(EcstoreStorageError::DeleteRecoveryLegacyAmbiguous)
                ));
            }
            assert_eq!(
                receipt_capture.count_repair_op(tracing::Level::ERROR, "heal_object_with_receipt", bucket, object),
                1,
                "heal_object_with_receipt must emit 1 keyed heal_storage_repair_op ERROR and suppress repeats"
            );
            assert_eq!(
                receipt_capture.count_repair_op(tracing::Level::DEBUG, "heal_object_with_receipt", bucket, object),
                1,
                "heal_object_with_receipt repeat must demote to DEBUG within suppression window"
            );

            // Probe 3: durable MRF partial-write responsibility must be parked (not loop forever with climbing failed_tasks)
            // and exposed via list_legacy_responsibilities while preserving tx_b/xl.meta.bkp and tx_a receipts.
            let manager = manager(&env);
            mrf_queue::spawn_mrf_consumer(manager.clone());
            persist_partial_write_intent_with_incarnation(
                bucket,
                object,
                None,
                MrfScope {
                    pool_index: 0,
                    set_index: 0,
                },
                Some(incarnation),
            )
            .await
            .expect("persist durable partial-write intent");
            manager.start().await.expect("start heal manager");

            assert!(
                wait_until(|| async {
                    mrf_queue::list_legacy_responsibilities(None, 32).await.is_ok_and(|page| {
                        page.responsibilities.iter().any(|row| {
                            row.bucket == bucket && row.object == object && row.status == "blocked_delete_legacy_ambiguous"
                        })
                    })
                })
                .await,
                "Probe 3 failed: ambiguous-residue MRF responsibility must be parked as blocked_delete_legacy_ambiguous"
            );
            // Cover two MRF admission backoff periods (12s) to prove no repeated re-admission occurs while parked.
            let retry_window = tokio::time::Instant::now() + Duration::from_secs(12);
            while tokio::time::Instant::now() < retry_window {
                let snapshot = manager.operations_snapshot().await;
                assert_eq!(snapshot.queue_length, 0, "parked ambiguous residue must not refill queue");
                assert_eq!(snapshot.active_tasks, 0, "parked ambiguous residue must not stay active");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let stats = manager.get_statistics().await;
            let listed = mrf_queue::list_legacy_responsibilities(None, 32)
                .await
                .expect("list responsibilities");
            let matching: Vec<_> = listed
                .responsibilities
                .iter()
                .filter(|row| row.bucket == bucket && row.object == object)
                .collect();
            eprintln!(
                "[REPRO #9669 Probe 3] failed_tasks={}, matching_listed={:?}",
                stats.failed_tasks, matching
            );

            // Backup & receipts MUST always be preserved!
            assert_eq!(std::fs::read(&tx_b_backup).expect("ambiguous backup must be preserved"), newer_meta_bytes);
            for disk in &disks {
                assert_eq!(
                    disk.inspect_delete_transaction(bucket, object, tx_a)
                        .await
                        .expect("tx_a preserved")
                        .state,
                    DeleteRecoveryState::CommitFinished
                );
            }

            // Expected post-fix invariants (these will FAIL on unmodified main to prove reproduction!):
            assert!(
                matches!(exact_err, EcstoreStorageError::DeleteRecoveryLegacyAmbiguous),
                "Probe 1 failed: expected DeleteRecoveryLegacyAmbiguous, got {exact_err:?}"
            );
            assert_eq!(
                storage_error_logs, 1,
                "Probe 2 failed: heal_mrf_object_at_incarnation must emit 1 keyed heal_storage_repair_op ERROR"
            );
            assert_eq!(
                matching.len(),
                1,
                "Probe 3 failed: blocked ambiguous-residue MRF responsibility must be parked and listed (failed_tasks={})",
                stats.failed_tasks
            );
            assert_eq!(matching[0].status, "blocked_delete_legacy_ambiguous");
            assert_eq!(
                stats.failed_tasks, 1,
                "Probe 3 failed: parked MRF responsibility must not re-admit repeated failing tasks"
            );

            // After operator resolves the ambiguous backup, recheck lets recovery converge cleanly!
            std::fs::remove_dir_all(&tx_b_dir).expect("simulate operator resolving ambiguous backup");
            mrf_queue::recheck_legacy_responsibility(matching[0].responsibility_id, incarnation)
                .await
                .expect("operator recheck");
            assert!(
                wait_until(|| async { !snapshot_contains(object).await }).await,
                "resolved residue must allow MRF responsibility to settle and clear"
            );
            manager.stop().await.expect("stop manager");
        }),
    )
    .await;
}

#[test]
fn committed_delete_adopts_strictly_older_superseded_null_generation_after_partition() {
    // Setup and recovery across nine drives exercise deep futures on the test thread and workers.
    const STACK_SIZE: usize = 8 * 1024 * 1024;
    std::thread::Builder::new()
        .name("mrf-superseded-null".to_owned())
        .stack_size(STACK_SIZE)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(STACK_SIZE)
                .enable_all()
                .build()
                .expect("superseded null generation runtime should build");
            runtime.block_on(committed_delete_adopts_superseded_null_after_partition());
        })
        .expect("superseded null generation test thread should spawn")
        .join()
        .expect("superseded null generation test thread should finish");
}

async fn committed_delete_adopts_superseded_null_after_partition() {
    use rustfs_common::mrf_channel::{MrfScope, persist_partial_write_intent_with_incarnation};
    use storage_api::integration::{DeleteOptions, DeleteRecoveryAction, DeleteRecoveryState, lookup_config_for_pools};

    let bucket = "partial-delete-superseded-null";
    let object = "slice";
    temp_env::async_with_vars(
        [
            ("RUSTFS_STORAGE_CLASS_STANDARD", Some("EC:3")),
            ("RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE", Some("false")),
        ],
        Box::pin(async {
            let root = tempfile::tempdir().expect("fixture root");
            let stop = tokio_util::sync::CancellationToken::new();
            stop.cancel();
            let env = TestECStoreEnv::builder()
                .disk_count(9)
                .base_dir(root.path())
                .shutdown_token(stop)
                .build()
                .await;
            env.ecstore.set_storage_class(
                lookup_config_for_pools(&Default::default(), &[9]).expect("EC:3 storage class for the nine-drive set"),
            );
            env.make_bucket(bucket, false).await;

            // Generation G0 (T1) written across all 9 drives before partition.
            put(&env, bucket, object, &vec![1; 64 * 1024], false).await;
            let live = env.disk_paths[8].join(bucket).join(object);
            let stale_g0 = root.path().join("stale-g0");
            std::fs::rename(&live, &stale_g0).expect("save pre-partition G0 shard from partitioned disk 8");

            // Ensure strictly newer timestamp for overwrite G1 (T2 > T1).
            tokio::time::sleep(Duration::from_millis(20)).await;
            put(&env, bucket, object, &vec![2; 64 * 1024], false).await;

            // Restore stale pre-partition G0 onto disk 8 (simulating disk 8 rejoining after missing G1).
            if live.exists() {
                std::fs::remove_dir_all(&live).expect("clear G1 on simulated partitioned disk 8");
            }
            std::fs::rename(&stale_g0, &live).expect("restore stale pre-overwrite G0 on disk 8");

            let set = env.ecstore.pools[0].get_disks(0);
            let disks = set
                .disks
                .read()
                .await
                .iter()
                .map(|d| d.clone().expect("online disk"))
                .collect::<Vec<_>>();
            let incarnation = set.bucket_incarnation_id_from_disk(bucket).await.expect("bucket incarnation");
            let transaction = uuid::Uuid::new_v4();

            // Quorum disks 0..8 commit delete of G1 while disk 8 still holds stale G0 (T1 < T2).
            for disk in &disks[..8] {
                disk.delete_version_recoverable(
                    bucket,
                    object,
                    rustfs_filemeta::FileInfo {
                        name: object.to_owned(),
                        ..Default::default()
                    },
                    false,
                    DeleteOptions {
                        old_data_dir: Some(transaction),
                        delete_recovery_bucket_incarnation: Some(incarnation),
                        ..Default::default()
                    },
                )
                .await
                .expect("prepare delete of G1");
                let prepared = disk
                    .inspect_delete_transaction(bucket, object, transaction)
                    .await
                    .expect("prepared delete");
                let committed = disk
                    .settle_delete_transaction(
                        bucket,
                        object,
                        transaction,
                        prepared.fingerprint,
                        DeleteRecoveryAction::PublishCommit,
                    )
                    .await
                    .expect("publish committed receipt");
                assert_eq!(committed.state, DeleteRecoveryState::QuorumCommitted);
            }

            let manager = manager(&env);
            mrf_queue::spawn_mrf_consumer(manager.clone());
            persist_partial_write_intent_with_incarnation(
                bucket,
                object,
                None,
                MrfScope {
                    pool_index: 0,
                    set_index: 0,
                },
                Some(incarnation),
            )
            .await
            .expect("persist partial-write intent");
            manager.start().await.expect("start scheduler");

            // Disk 8's strictly older G0 must be adopted and removed cleanly without blocking!
            assert!(
                wait_until(|| async {
                    !live.join("xl.meta").exists()
                        && env
                            .disk_paths
                            .iter()
                            .all(|dp| !dp.join(bucket).join(object).join(transaction.to_string()).exists())
                        && !mrf_queue::list_legacy_responsibilities(None, 16).await.is_ok_and(|p| {
                            p.responsibilities
                                .iter()
                                .any(|r| r.delete_transaction_id == Some(transaction))
                        })
                })
                .await,
                "strictly older superseded null generation on rejoined drive must adopt committed delete and GC cleanly"
            );
            // Bucket deletion must now succeed with zero orphan xl.meta.bkp residue!
            env.ecstore
                .delete_bucket(bucket, &Default::default())
                .await
                .expect("delete_bucket must succeed with zero orphan residue");
            manager.stop().await.expect("stop scheduler");
        }),
    )
    .await;
}

#[tokio::test]
async fn degraded_put_releases_same_key_while_repair_admission_is_stalled() {
    use rustfs_common::mrf_channel::init_durable_mrf_channel;
    use rustfs_heal_contracts::heal_channel::{
        BestEffortHealCommand, HealAdmissionResult, HealRequestSource, init_heal_channels_with_best_effort,
    };
    use storage_api::integration::{NamespaceLocking, WriteCommitGuard, WriteCompletion};
    use tokio::time::timeout;

    temp_env::async_with_vars(
        [
            ("RUSTFS_HEAL_MRF_ENABLE", Some("true")),
            ("RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE", Some("false")),
        ],
        async {
            let env = TestECStoreEnv::builder().disk_count(16).build().await;
            let set = env.ecstore.pools[0].get_disks(0);
            assert_eq!(env.ecstore.pools[0].parity_count, 4, "fixture must be EC12+4");
            let bucket = "degraded-put-admission";
            let object = "same-key";
            env.make_bucket(bucket, false).await;
            let incarnation = env
                .ecstore
                .bucket_incarnation_id_from_disk(bucket)
                .await
                .expect("persisted bucket incarnation");
            for path in &env.disk_paths[12..] {
                tokio::fs::rename(path, path.with_extension("offline"))
                    .await
                    .expect("detach four set members");
                tokio::fs::write(path, b"offline member")
                    .await
                    .expect("prevent reconnect from reopening members");
            }
            set.disks.write().await[12..].fill(None);
            let mut durable = init_durable_mrf_channel().expect("own the durable admission receiver");
            let (_legacy, _canonical, mut heal) = init_heal_channels_with_best_effort().expect("own the fallback admission receiver");
            let env = &env;
            let first = put(env, bucket, object, b"first PUT", false);
            tokio::pin!(first);
            let first_admission = tokio::select! {
                result = &mut first => panic!("first PUT returned before admission: {result:?}"),
                submission = timeout(Duration::from_secs(15), durable.recv()) => {
                    submission.expect("first PUT reaches write quorum").expect("receive first repair intent")
                }
            };
            assert_eq!(first_admission.intent.object.as_ref(), object);
            assert_eq!(first_admission.source_bucket_incarnation_id, Some(incarnation));
            assert!(first_admission.intent.lease.is_some());

            let second = put(env, bucket, object, b"second PUT", false);
            tokio::pin!(second);
            let second_admission = tokio::select! {
                result = &mut first => panic!("first PUT returned before its durable deadline: {result:?}"),
                result = &mut second => panic!("overwrite returned before admission: {result:?}"),
                submission = timeout(Duration::from_secs(5), durable.recv()) => {
                    submission.expect("same-key PUT reaches quorum while the first durable receipt is outstanding")
                        .expect("receive overwrite repair intent")
                }
            };
            assert_eq!(second_admission.intent.object.as_ref(), object);
            assert_eq!(second_admission.source_bucket_incarnation_id, Some(incarnation));
            assert!(second_admission.intent.lease.is_some());
            assert_ne!(first_admission.intent.lease, second_admission.intent.lease);
            second_admission
                .response
                .send(Ok(()))
                .expect("acknowledge overwrite checkpoint");
            timeout(Duration::from_secs(5), &mut second)
                .await
                .expect("overwrite completes");

            // Reaching the validation callback proves both PUTs released their
            // locally acquired transaction guards while the first receipt is pending.
            let bucket_config_probe =
                env.ecstore
                    .update_bucket_metadata_config_validated(bucket, "tagging.xml", Vec::new(), || {
                        Err(EcstoreStorageError::PreconditionFailed)
                    });
            let probe_error = timeout(Duration::from_secs(3), bucket_config_probe)
                .await
                .expect("bucket metadata writer progresses while the receipt is outstanding")
                .expect_err("validation stops the probe before publishing bucket metadata");
            assert!(matches!(probe_error, EcstoreStorageError::PreconditionFailed), "{probe_error:?}");
            assert!(
                !first_admission.response.is_closed(),
                "metadata writer reached its guard before the durable deadline"
            );

            // Keep the first receipt open through its real durable timeout,
            // then keep the fallback receipt open through its own deadline.
            let (request, response_tx) = tokio::select! {
                result = &mut first => panic!("first PUT returned before fallback: {result:?}"),
                command = timeout(Duration::from_secs(15), async {
                    loop {
                        let BestEffortHealCommand { request, response_tx } = heal.recv().await.expect("heal channel remains open");
                        if request.source == HealRequestSource::Mrf {
                            break (request, response_tx.expect("fallback waits for an admission reply"));
                        }
                        assert!(response_tx.is_none(), "old-data cleanup only enqueues");
                    }
                }) => command.expect("durable timeout attempts fallback"),
            };
            assert!(first_admission.response.is_closed(), "durable receipt wait expired");
            assert_eq!(request.object_prefix.as_deref(), Some(object));
            assert_eq!(request.expected_bucket_incarnation_id, Some(incarnation));
            assert_eq!(request.source, HealRequestSource::Mrf);
            timeout(Duration::from_secs(5), first)
                .await
                .expect("fallback cannot hold the PUT indefinitely");
            assert!(
                response_tx.send(Ok(HealAdmissionResult::Accepted)).is_err(),
                "the timed-out caller drops its receipt while leaving the command for the manager"
            );
            assert_payload(env, bucket, object, None, b"second PUT").await;

            let borrowed_key = "cancelled-borrowed-put";
            let writer = Arc::clone(&set);
            let put = tokio::spawn(async move {
                let lock = writer.new_ns_lock(bucket, borrowed_key).await.expect("borrowed write lock");
                let owner = WriteCommitGuard::acquire(&lock, Duration::from_secs(5)).await.expect("acquire the caller's guard");
                let mut opts = ObjectOptions {
                    write_completion: WriteCompletion::TailDrained,
                    expected_bucket_incarnation_id: Some(incarnation),
                    ..Default::default()
                };
                opts.add_write_commit_guard(&owner);
                let mut data = PutObjReader::from_vec(b"borrowed commit".to_vec());
                writer.put_object(bucket, borrowed_key, &mut data, &opts).await
            });
            let submission = timeout(Duration::from_secs(15), durable.recv())
                .await.expect("borrowed PUT reaches quorum").expect("borrowed repair responsibility is queued");
            assert_eq!(submission.intent.object.as_ref(), borrowed_key);
            assert!(!put.is_finished(), "first owner is waiting for the durable receipt");

            // Abort the caller and discard its owned guard. The detached commit
            // must release its retained namespace owner before waiting on the journal.
            put.abort();
            assert!(put.await.expect_err("borrowed PUT caller is cancelled").is_cancelled());
            let next = set.new_ns_lock(bucket, borrowed_key).await.expect("next namespace lock");
            let next_owner = timeout(Duration::from_secs(3), WriteCommitGuard::acquire(&next, Duration::from_secs(5)))
                .await.expect("next writer acquires while the borrowed PUT receipt is held").expect("next writer owns the key");
            assert!(!submission.response.is_closed(), "lock progress occurred before the durable deadline");
            submission.response.send(Ok(())).expect("the detached commit still accepts its durable receipt");
            drop(next_owner);
            assert_payload(env, bucket, borrowed_key, None, b"borrowed commit").await;
        },
    )
    .await;
}

#[test]
fn degraded_deleted_partial_write_is_discharged_by_an_absence_proof() {
    const STACK_SIZE: usize = 8 * 1024 * 1024;
    std::thread::Builder::new()
        .name("mrf-partial-write-absence".to_owned())
        .stack_size(STACK_SIZE)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .thread_stack_size(STACK_SIZE)
                .enable_all()
                .build()
                .expect("partial-write absence runtime should build");
            runtime.block_on(degraded_deleted_partial_write_is_discharged_by_an_absence_proof_inner());
        })
        .expect("partial-write absence test thread should spawn")
        .join()
        .expect("partial-write absence test thread should finish");
}

async fn degraded_deleted_partial_write_is_discharged_by_an_absence_proof_inner() {
    temp_env::async_with_vars(
        [
            ("RUSTFS_HEAL_MRF_ENABLE", Some("true")),
            ("RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE", Some("false")),
            ("RUSTFS_SHARD_INTEGRITY_WRITE", Some("false")),
            ("RUSTFS_SHARD_INTEGRITY_FLEET_CONFIRMED", Some("false")),
        ],
        async {
            let root = tempfile::tempdir().expect("partial-write absence fixture directory");
            let env = TestECStoreEnv::builder().disk_count(16).base_dir(root.path()).build().await;
            let set = env.ecstore.pools[0].get_disks(0);
            assert_eq!(env.ecstore.pools[0].parity_count, 4, "fixture must be EC12+4");
            env.make_bucket("partial-absence", false).await;
            env.make_bucket("partial-absence-versioned", true).await;
            register_coordinator_journal_disks(&env).await;

            let manager = manager(&env);
            mrf_queue::spawn_mrf_consumer(manager.clone());
            let all: Vec<_> = set
                .disks
                .read()
                .await
                .iter()
                .map(|disk| disk.clone().expect("all sixteen members start online"))
                .collect();
            for path in &env.disk_paths[12..] {
                tokio::fs::rename(path, path.with_extension("offline"))
                    .await
                    .expect("detach the unavailable test node");
                tokio::fs::write(path, b"offline member")
                    .await
                    .expect("prevent the endpoint monitor from reopening the node");
            }
            for disk in &mut set.disks.write().await[12..] {
                *disk = None;
            }

            let deleted_object = "flink-key/.incomplete/upload-unversioned/part-1";
            put(&env, "partial-absence", deleted_object, b"object to delete", false).await;
            assert!(
                snapshot_contains(deleted_object).await,
                "a degraded PUT must durably admit its partial-write responsibility"
            );
            let versioned_bucket = "partial-absence-versioned";
            let versioned_object = "flink-key/.incomplete/upload-versioned/part-1";
            let version_id = put(&env, versioned_bucket, versioned_object, b"version to delete", true)
                .await
                .expect("degraded versioned PUT must return a version ID");
            assert!(
                snapshot_contains(versioned_object).await,
                "a degraded versioned PUT must durably admit its partial-write responsibility"
            );
            assert_eq!(replicas(&all, "partial-absence", deleted_object, None, false).await, 12);
            assert_eq!(replicas(&all, versioned_bucket, versioned_object, Some(&version_id), false).await, 12);

            for path in &env.disk_paths[8..12] {
                tokio::fs::rename(path, path.with_extension("offline"))
                    .await
                    .expect("detach a second unavailable test node");
                tokio::fs::write(path, b"offline member")
                    .await
                    .expect("prevent the endpoint monitor from reopening the second node");
            }
            for disk in &mut set.disks.write().await[8..12] {
                *disk = None;
            }
            let failed_object = "flink-key/.incomplete/upload-under-quorum/part-1";
            let mut failed_reader = PutObjReader::from_vec(b"write below quorum".to_vec());
            let failed_put = env
                .ecstore
                .put_object("partial-absence", failed_object, &mut failed_reader, &Default::default())
                .await;
            let failed_put = failed_put.expect_err("two unavailable nodes must reject this write");
            assert!(
                matches!(
                    &failed_put,
                    EcstoreStorageError::ErasureWriteQuorum | EcstoreStorageError::InsufficientWriteQuorum(_, _)
                ),
                "the rejected write must report a write-quorum failure: {failed_put:?}"
            );
            assert!(
                !snapshot_contains(failed_object).await,
                "a subquorum PUT that was never committed must not create MRF responsibility"
            );

            for (path, disk) in env.disk_paths[12..].iter().zip(&all[12..]) {
                tokio::fs::remove_file(path).await.expect("remove offline sentinel");
                tokio::fs::rename(path.with_extension("offline"), path)
                    .await
                    .expect("restore the same member data");
                disk.reset_health_for_store_init_retry();
            }
            for (path, disk) in env.disk_paths[8..12].iter().zip(&all[8..12]) {
                tokio::fs::remove_file(path)
                    .await
                    .expect("remove second-node offline sentinel");
                tokio::fs::rename(path.with_extension("offline"), path)
                    .await
                    .expect("restore the second node's original member data");
                disk.reset_health_for_store_init_retry();
            }
            *set.disks.write().await = all.iter().cloned().map(Some).collect();
            assert_coordinator_journal_disks(&env).await;
            assert!(
                env.ecstore
                    .get_object_info("partial-absence", failed_object, &ObjectOptions::default())
                    .await
                    .is_err(),
                "the rejected subquorum PUT must not become a visible object after rejoin"
            );

            env.ecstore
                .delete_object("partial-absence", deleted_object, ObjectOptions::default())
                .await
                .expect("delete the exact object after its durable heal responsibility commits");
            assert!(
                env.ecstore
                    .get_object_info("partial-absence", deleted_object, &ObjectOptions::default())
                    .await
                    .is_err(),
                "the deleted key must be absent before replay"
            );
            env.ecstore
                .delete_object(
                    versioned_bucket,
                    versioned_object,
                    ObjectOptions {
                        versioned: true,
                        version_id: Some(version_id.clone()),
                        ..Default::default()
                    },
                )
                .await
                .expect("delete the exact version after its durable heal responsibility commits");
            let deleted_version_options = ObjectOptions {
                versioned: true,
                version_id: Some(version_id),
                ..Default::default()
            };
            assert!(
                env.ecstore
                    .get_object_info(versioned_bucket, versioned_object, &deleted_version_options)
                    .await
                    .is_err(),
                "the deleted version must be absent before replay"
            );
            for object in [deleted_object, versioned_object] {
                assert!(
                    snapshot_contains(object).await,
                    "deletion must not release the pending MRF responsibility"
                );
            }

            manager.start().await.expect("MRF scheduler should start");
            for object in [deleted_object, versioned_object] {
                assert!(
                    wait_until(|| async { !snapshot_contains(object).await }).await,
                    "complete absence proof must discharge the durable responsibility"
                );
            }
            assert!(
                env.ecstore
                    .get_object_info("partial-absence", deleted_object, &ObjectOptions::default())
                    .await
                    .is_err(),
                "absence-proof replay must not recreate the deleted object"
            );
            assert!(
                env.ecstore
                    .get_object_info(versioned_bucket, versioned_object, &deleted_version_options)
                    .await
                    .is_err(),
                "absence-proof replay must not recreate the deleted version"
            );
            assert!(
                wait_until(|| async {
                    let snapshot = manager.operations_snapshot().await;
                    snapshot.queue_length == 0 && snapshot.active_tasks == 0
                })
                .await,
                "discharged absence repair must leave no queued work"
            );
            manager.stop().await.expect("absence manager should stop");
            assert_coordinator_journal_disks(&env).await;
        },
    )
    .await;
}

#[test]
fn held_unversioned_partial_write_is_discharged_automatically_after_delete() {
    const STACK_SIZE: usize = 8 * 1024 * 1024;
    std::thread::Builder::new()
        .name("mrf-held-absence".to_owned())
        .stack_size(STACK_SIZE)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(STACK_SIZE)
                .enable_all()
                .build()
                .expect("held absence runtime should build");
            runtime.block_on(held_unversioned_partial_write_is_discharged_automatically_after_delete_inner());
        })
        .expect("spawn held absence test thread")
        .join()
        .expect("held absence test thread should finish");
}

async fn held_unversioned_partial_write_is_discharged_automatically_after_delete_inner() {
    use rustfs_common::mrf_channel::{MrfDurableRepairAnchor, MrfIntent, MrfKind, MrfScope, try_rearm_mrf_replay_intent};
    use storage_api::integration::{DeleteOptions, NamespaceLocking as _, lookup_config_for_pools};

    const BUCKET: &str = "held-absence";
    const OBJECT: &str = "chunks/held-then-deleted";
    temp_env::async_with_vars(
        [
            ("RUSTFS_HEAL_MRF_ENABLE", Some("true")),
            ("RUSTFS_SHARD_INTEGRITY_WRITE", Some("false")),
            ("RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE", Some("false")),
        ],
        async {
            let env = TestECStoreEnv::builder().disk_count(9).build().await;
            env.ecstore
                .set_storage_class(lookup_config_for_pools(&Default::default(), &[9]).expect("EC:3 for nine drives"));
            env.make_bucket(BUCKET, false).await;
            let set = env.ecstore.pools[0].get_disks(0);
            let manager = manager(&env);
            mrf_queue::spawn_mrf_consumer(manager.clone());
            let offline = set.disks.write().await[8].take();
            assert!(offline.is_some(), "the ninth drive must start connected");
            let payload = vec![7; 2 * 1024 * 1024];
            put(&env, BUCKET, OBJECT, &payload, false).await;
            assert!(snapshot_contains(OBJECT).await, "the degraded PUT must commit a durable obligation");
            set.disks.write().await[8] = offline;
            manager.start().await.expect("start the MRF manager");
            assert!(
                wait_until(|| async {
                    mrf_queue::list_legacy_responsibilities(None, 32).await.is_ok_and(|listing| {
                        listing
                            .responsibilities
                            .iter()
                            .any(|row| row.bucket == BUCKET && row.object == OBJECT && row.status == "held_unverified_legacy")
                    })
                })
                .await,
                "legacy repair must park the responsibility before the DELETE"
            );

            let incarnation = env
                .ecstore
                .bucket_incarnation_id_from_disk(BUCKET)
                .await
                .expect("load the bucket incarnation");
            let mut intent = MrfIntent {
                bucket: Arc::from(BUCKET),
                object: Arc::from(OBJECT),
                version_id: None,
                kind: MrfKind::PartialWrite,
                scope: Some(MrfScope {
                    pool_index: 0,
                    set_index: 0,
                }),
                lease: None,
                enqueued_at_ms: 0,
                attempts: 0,
                delete_marker_purge: None,
            };
            assert_eq!(
                try_rearm_mrf_replay_intent(&mut intent),
                rustfs_common::mrf_channel::MrfIngressResult::Enqueued
            );
            let mut anchor = MrfDurableRepairAnchor::from_intent(&intent, incarnation).expect("valid exact test anchor");
            let namespace = set.new_ns_lock(BUCKET, OBJECT).await.expect("object namespace lock");
            let writer = namespace
                .get_write_lock(Duration::from_secs(2))
                .await
                .expect("hold object write lock");
            assert!(
                !tokio::time::timeout(Duration::from_secs(2), env.ecstore.probe_mrf_unversioned_absence(&anchor))
                    .await
                    .expect("a present object must finish the probe while the writer owns its namespace")
                    .expect("check the present object")
            );
            drop(writer);
            assert!(snapshot_contains(OBJECT).await, "a healthy legacy object cannot retire the obligation");

            const PREPARED: &str = "chunks/prepared-delete";
            put(&env, BUCKET, PREPARED, &payload, false).await;
            let transaction = uuid::Uuid::new_v4();
            let disks = set.disks.read().await.clone();
            for disk in disks.iter().flatten() {
                disk.delete_version_recoverable(
                    BUCKET,
                    PREPARED,
                    rustfs_filemeta::FileInfo {
                        name: PREPARED.to_owned(),
                        ..Default::default()
                    },
                    false,
                    DeleteOptions {
                        old_data_dir: Some(transaction),
                        delete_recovery_bucket_incarnation: Some(incarnation),
                        ..Default::default()
                    },
                )
                .await
                .expect("prepare the transaction without publishing its commit");
                assert!(matches!(
                    disk.read_version("", BUCKET, PREPARED, "", &ReadOptions::default()).await,
                    Err(DiskError::FileNotFound | DiskError::FileVersionNotFound)
                ));
            }
            let mut prepared = anchor.clone();
            prepared.object = Arc::from(PREPARED);
            assert!(
                !env.ecstore
                    .probe_mrf_unversioned_absence(&prepared)
                    .await
                    .expect("inspect prepared delete"),
                "recovery evidence must prevent false absence when every live path is missing"
            );

            env.ecstore
                .delete_object(BUCKET, OBJECT, ObjectOptions::default())
                .await
                .expect("delete the parked object");
            let offline = set.disks.write().await[8].take();
            assert!(
                !matches!(env.ecstore.probe_mrf_unversioned_absence(&anchor).await, Ok(true)),
                "one unavailable drive prevents exact absence verification"
            );
            set.disks.write().await[8] = offline;
            anchor.bucket_incarnation_id = uuid::Uuid::new_v4();
            assert!(
                !matches!(env.ecstore.probe_mrf_unversioned_absence(&anchor).await, Ok(true)),
                "another bucket incarnation cannot authorize absence"
            );
            assert!(
                wait_until(|| async { !snapshot_contains(OBJECT).await }).await,
                "a held responsibility with proven absence must clear automatically"
            );
            assert_eq!(
                manager.get_statistics().await.unverified_tasks,
                1,
                "absence probes must not enqueue another Deep heal"
            );
            assert!(
                env.ecstore
                    .get_object_info(BUCKET, OBJECT, &ObjectOptions::default())
                    .await
                    .is_err()
            );
            manager.stop().await.expect("stop the MRF manager");
        },
    )
    .await;
}

async fn wait_until<F: FnMut() -> Fut, Fut: Future<Output = bool>>(mut probe: F) -> bool {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if probe().await {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .is_ok()
}

fn manager(env: &TestECStoreEnv) -> Arc<HealManager> {
    Arc::new(HealManager::new(
        Arc::new(ECStoreHealStorage::new(env.ecstore.clone())),
        Some(HealConfig {
            enable_auto_heal: false,
            heal_interval: Duration::from_millis(50),
            ..Default::default()
        }),
    ))
}

async fn put(env: &TestECStoreEnv, bucket: &str, object: &str, payload: &[u8], versioned: bool) -> Option<String> {
    let mut reader = PutObjReader::from_vec(payload.to_vec());
    env.ecstore
        .put_object(
            bucket,
            object,
            &mut reader,
            &ObjectOptions {
                versioned,
                ..Default::default()
            },
        )
        .await
        .expect("degraded PUT must retain write quorum")
        .version_id
        .map(|version| version.to_string())
}

async fn replicas(disks: &[DiskStore], bucket: &str, object: &str, version: Option<&str>, deleted: bool) -> usize {
    let results = futures::future::join_all(disks.iter().map(|disk| async move {
        disk.read_version("", bucket, object, version.unwrap_or_default(), &ReadOptions::default())
            .await
            .is_ok_and(|fi| fi.deleted == deleted && fi.version_id.map(|id| id.to_string()).as_deref() == version)
    }))
    .await;
    results.into_iter().filter(|present| *present).count()
}

async fn assert_payload(env: &TestECStoreEnv, bucket: &str, object: &str, version: Option<&str>, payload: &[u8]) {
    let mut reader = env
        .ecstore
        .get_object_reader(
            bucket,
            object,
            None,
            Default::default(),
            &ObjectOptions {
                version_id: version.map(str::to_owned),
                ..Default::default()
            },
        )
        .await
        .expect("repaired version should be readable");
    let mut body = Vec::new();
    reader
        .stream
        .read_to_end(&mut body)
        .await
        .expect("entire repaired body must decode");
    assert_eq!(body, payload);
}

async fn snapshot_contains(object: &str) -> bool {
    inspect_local_committed_snapshot(SNAPSHOT_LIMIT)
        .await
        .expect("committed snapshot must validate")
        .is_some_and(|snapshot| {
            snapshot
                .payload()
                .windows(object.len())
                .any(|bytes| bytes == object.as_bytes())
        })
}

#[test]
fn partial_write_ec12_4_ack_rejoin_repairs_versions_and_delete_marker() {
    // Keep the current-thread scheduler while matching the debug server's stack budget for real-storage futures.
    const STACK_SIZE: usize = 8 * 1024 * 1024;
    std::thread::Builder::new()
        .name("mrf-partial-write-ec12-4".to_owned())
        .stack_size(STACK_SIZE)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .thread_stack_size(STACK_SIZE)
                .enable_all()
                .build()
                .expect("partial-write test runtime should build");
            runtime.block_on(partial_write_ec12_4_ack_rejoin_repairs_versions_and_delete_marker_inner());
        })
        .expect("partial-write test thread should spawn")
        .join()
        .expect("partial-write test thread should finish");
}

async fn partial_write_ec12_4_ack_rejoin_repairs_versions_and_delete_marker_inner() {
    temp_env::async_with_vars(
        [
            ("RUSTFS_HEAL_MRF_ENABLE", Some("true")),
            ("RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE", Some("false")),
            ("RUSTFS_SHARD_INTEGRITY_WRITE", Some("false")),
            ("RUSTFS_SHARD_INTEGRITY_FLEET_CONFIRMED", Some("false")),
        ],
        async {
            let root = tempfile::tempdir().expect("test directory should be created");
            let env = TestECStoreEnv::builder().disk_count(16).base_dir(root.path()).build().await;
            let set = env.ecstore.pools[0].get_disks(0);
            assert_eq!(env.ecstore.pools[0].parity_count, 4, "fixture must be EC12+4");
            env.make_bucket("partial-new", false).await;
            env.make_bucket("partial-versions", true).await;
            // The coordinator owns four journal disks; the other twelve
            // members are local I/O stand-ins for the other three nodes.
            register_coordinator_journal_disks(&env).await;
            let manager = manager(&env);
            mrf_queue::spawn_mrf_consumer(manager.clone());
            let payload1 = b"first acknowledged generation".repeat(4096);
            let payload2 = b"second acknowledged generation".repeat(4096);
            let first = put(&env, "partial-versions", "versioned.bin", &payload1, true)
                .await
                .expect("first version ID");
            assert!(
                inspect_local_committed_snapshot(SNAPSHOT_LIMIT)
                    .await
                    .expect("healthy-write snapshot check")
                    .is_none(),
                "complete writes must not create MRF checkpoints"
            );
            let all: Vec<_> = set
                .disks
                .read()
                .await
                .iter()
                .map(|disk| disk.clone().expect("all sixteen members start online"))
                .collect();
            // Make reconnection fail throughout the outage. Clearing inventory
            // alone lets the production endpoint monitor reopen these disks.
            for path in &env.disk_paths[12..] {
                tokio::fs::rename(path, path.with_extension("offline"))
                    .await
                    .expect("detach test member");
                tokio::fs::write(path, b"offline member")
                    .await
                    .expect("block automatic reopen");
            }
            for disk in &mut set.disks.write().await[12..] {
                *disk = None;
            }
            put(&env, "partial-new", "new.bin", &payload1, false).await;
            assert!(snapshot_contains("new.bin").await, "PUT ACK must follow committed MRF admission");
            let second = put(&env, "partial-versions", "versioned.bin", &payload2, true)
                .await
                .expect("second version ID");
            let marker = env
                .ecstore
                .delete_object(
                    "partial-versions",
                    "versioned.bin",
                    ObjectOptions {
                        versioned: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("delete marker must retain write quorum")
                .version_id
                .expect("marker version ID")
                .to_string();
            assert!(
                snapshot_contains("versioned.bin").await,
                "version and marker responsibility must be committed"
            );
            assert_eq!(replicas(&all, "partial-new", "new.bin", None, false).await, 12);
            assert_eq!(replicas(&all, "partial-versions", "versioned.bin", Some(&second), false).await, 12);
            assert_eq!(replicas(&all, "partial-versions", "versioned.bin", Some(&marker), true).await, 12);

            manager.start().await.expect("MRF scheduler should start");
            assert!(
                wait_until(|| async {
                    let snapshot = manager.operations_snapshot().await;
                    snapshot.queue_length == 0 && snapshot.active_tasks == 0
                })
                .await,
                "initial offline-target attempts should finish"
            );
            assert!(
                snapshot_contains("new.bin").await,
                "unsuccessful repair must retain the committed obligation"
            );
            for (path, disk) in env.disk_paths[12..].iter().zip(&all[12..]) {
                tokio::fs::remove_file(path).await.expect("remove offline sentinel");
                tokio::fs::rename(path.with_extension("offline"), path)
                    .await
                    .expect("restore the same member data");
                disk.reset_health_for_store_init_retry();
            }
            *set.disks.write().await = all.iter().cloned().map(Some).collect();
            assert_coordinator_journal_disks(&env).await;
            assert!(
                wait_until(|| async {
                    replicas(&all, "partial-new", "new.bin", None, false).await == 16
                        && replicas(&all, "partial-versions", "versioned.bin", Some(&second), false).await == 16
                        && replicas(&all, "partial-versions", "versioned.bin", Some(&marker), true).await == 16
                })
                .await,
                "MRF alone must restore all sixteen physical members"
            );
            assert_eq!(replicas(&all, "partial-versions", "versioned.bin", Some(&first), false).await, 16);
            assert_payload(&env, "partial-new", "new.bin", None, &payload1).await;
            assert_payload(&env, "partial-versions", "versioned.bin", Some(&first), &payload1).await;
            assert_payload(&env, "partial-versions", "versioned.bin", Some(&second), &payload2).await;
            let latest_options = ObjectOptions {
                versioned: true,
                ..Default::default()
            };
            let latest = env
                .ecstore
                .get_object_info("partial-versions", "versioned.bin", &latest_options)
                .await
                .expect("metadata API should return the latest marker identity");
            assert!(latest.delete_marker, "the latest generation must remain the delete marker");
            assert_eq!(latest.version_id.map(|id| id.to_string()).as_deref(), Some(marker.as_str()));
            assert!(
                env.ecstore
                    .get_object_reader("partial-versions", "versioned.bin", None, Default::default(), &latest_options)
                    .await
                    .is_err(),
                "a latest body read must not expose either data version through the marker"
            );
            assert!(
                wait_until(|| async {
                    let snapshot = manager.operations_snapshot().await;
                    snapshot.queue_length == 0 && snapshot.active_tasks == 0
                })
                .await,
                "legacy repair attempts must finish without inventing verification"
            );
            assert!(snapshot_contains("new.bin").await);
            assert!(snapshot_contains("versioned.bin").await);
            let before_purge = inspect_local_committed_snapshot(SNAPSHOT_LIMIT)
                .await
                .expect("legacy checkpoint must validate")
                .expect("unverified legacy responsibility must remain");
            // Deleting an existing marker by VersionId removes a version; it
            // must persist a purge so the returning members cannot resurrect it.
            for path in &env.disk_paths[12..] {
                tokio::fs::rename(path, path.with_extension("offline"))
                    .await
                    .expect("detach member for marker purge");
                tokio::fs::write(path, b"offline member")
                    .await
                    .expect("keep purge member offline");
            }
            for disk in &mut set.disks.write().await[12..] {
                *disk = None;
            }
            env.ecstore
                .delete_object(
                    "partial-versions",
                    "versioned.bin",
                    ObjectOptions {
                        versioned: true,
                        version_id: Some(marker.clone()),
                        ..Default::default()
                    },
                )
                .await
                .expect("explicit marker purge should retain quorum");
            assert!(
                inspect_local_committed_snapshot(SNAPSHOT_LIMIT)
                    .await
                    .expect("purge checkpoint must validate")
                    .expect("purge responsibility must be committed")
                    .sequence()
                    > before_purge.sequence(),
                "a degraded marker purge must commit a successor checkpoint"
            );
            for (path, disk) in env.disk_paths[12..].iter().zip(&all[12..]) {
                tokio::fs::remove_file(path).await.expect("remove purge outage sentinel");
                tokio::fs::rename(path.with_extension("offline"), path)
                    .await
                    .expect("restore purged member data");
                disk.reset_health_for_store_init_retry();
            }
            *set.disks.write().await = all.iter().cloned().map(Some).collect();
            assert_coordinator_journal_disks(&env).await;
            assert!(
                wait_until(|| async {
                    let results = futures::future::join_all(all.iter().map(|disk| async {
                        disk.read_version("", "partial-versions", "versioned.bin", &marker, &ReadOptions::default())
                            .await
                    }))
                    .await;
                    results
                        .iter()
                        .all(|result| matches!(result, Err(DiskError::FileVersionNotFound)))
                })
                .await,
                "MRF must complete the marker purge on the returning members"
            );
            assert_payload(&env, "partial-versions", "versioned.bin", Some(&first), &payload1).await;
            assert_payload(&env, "partial-versions", "versioned.bin", Some(&second), &payload2).await;
            manager.stop().await.expect("test manager should stop");
            assert_coordinator_journal_disks(&env).await;
        },
    )
    .await;
}

#[test]
fn partial_write_crash_fixture() {
    let Ok(root) = std::env::var("RUSTFS_TEST_PARTIAL_WRITE_CRASH_ROOT") else {
        return;
    };
    let runtime = tokio::runtime::Runtime::new().expect("child runtime should start");
    runtime.block_on(async {
        let env = TestECStoreEnv::builder().base_dir(&root).build().await;
        env.make_bucket("partial-crash", false).await;
        let set = env.ecstore.pools[0].get_disks(0);
        set.disks.write().await[3] = None;
        let manager = manager(&env);
        mrf_queue::spawn_mrf_consumer(manager);
        put(&env, "partial-crash", "crash.bin", b"durable partial write across SIGKILL", false).await;
        assert!(snapshot_contains("crash.bin").await);
        tokio::fs::write(Path::new(&root).join("ack-ready"), b"ready")
            .await
            .expect("signal durable ACK boundary");
        std::future::pending::<()>().await;
    });
}

#[tokio::test]
async fn partial_write_sigkill_replay_rearms_and_repairs() {
    partial_write_sigkill_replay_scenario(true).await;
}

#[tokio::test]
async fn legacy_sigkill_replay_repairs_without_releasing_unverified_responsibility() {
    partial_write_sigkill_replay_scenario(false).await;
}

async fn partial_write_sigkill_replay_scenario(protected: bool) {
    use std::process::{Command, Stdio};
    let root = tempfile::tempdir().expect("crash test directory");
    let log = std::fs::File::create(root.path().join("child.log")).expect("child log");
    let mut child = Command::new(std::env::current_exe().expect("integration test executable"))
        .args(["--exact", "partial_write_crash_fixture", "--nocapture"])
        .env("RUSTFS_TEST_PARTIAL_WRITE_CRASH_ROOT", root.path())
        .env("RUSTFS_HEAL_MRF_ENABLE", "true")
        .env("RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE", "false")
        .env("RUSTFS_SHARD_INTEGRITY_WRITE", protected.to_string())
        .env("RUSTFS_SHARD_INTEGRITY_FLEET_CONFIRMED", protected.to_string())
        .stdout(Stdio::from(log.try_clone().expect("clone child log")))
        .stderr(Stdio::from(log))
        .spawn()
        .expect("crash child should start");
    let ready = wait_until(|| async { root.path().join("ack-ready").exists() }).await;
    child.kill().expect("kill child without runtime shutdown or journal flush");
    child.wait().expect("reap child");
    assert!(
        ready,
        "child must reach the durable ACK boundary: {}",
        std::fs::read_to_string(root.path().join("child.log")).expect("read child evidence")
    );
    let env = TestECStoreEnv::builder().base_dir(root.path()).build().await;
    let set = env.ecstore.pools[0].get_disks(0);
    let all: Vec<_> = set
        .disks
        .read()
        .await
        .iter()
        .map(|disk| disk.clone().expect("reopened disk"))
        .collect();
    assert_eq!(replicas(&all, "partial-crash", "crash.bin", None, false).await, 3);
    set.disks.write().await[3] = None;
    let manager = manager(&env);
    manager.start().await.expect("restarted scheduler should start");
    mrf_queue::spawn_mrf_consumer(manager.clone());
    assert!(snapshot_contains("crash.bin").await, "restart must find durable responsibility");
    let replayed_id = std::cell::Cell::new(None);
    if protected {
        assert!(
            wait_until(|| async {
                let Ok(page) = mrf_queue::management::list_active_responsibilities(None, 16).await else {
                    return false;
                };
                replayed_id.set(
                    page.responsibilities
                        .iter()
                        .find(|row| row.bucket == "partial-crash" && row.object == "crash.bin")
                        .map(|row| row.responsibility_id),
                );
                replayed_id.get().is_some()
            })
            .await,
            "the replayed owner must be active before the missing disk returns"
        );
    }
    *set.disks.write().await = all.iter().cloned().map(Some).collect();
    let healed = wait_until(|| async { replicas(&all, "partial-crash", "crash.bin", None, false).await == 4 }).await;
    assert!(
        healed,
        "replayed responsibility must heal the returning member; manager={:?}; responsibility={:?}",
        manager.operations_snapshot().await,
        mrf_queue::list_legacy_responsibilities(None, 16).await
    );
    assert_payload(&env, "partial-crash", "crash.bin", None, b"durable partial write across SIGKILL").await;
    if protected {
        let id = replayed_id.get().expect("replayed responsibility");
        assert!(
            wait_until(|| async {
                // The empty checkpoint anchors the retained proof until it expires.
                inspect_local_committed_snapshot(SNAPSHOT_LIMIT)
                    .await
                    .expect("valid checkpoint")
                    .is_some_and(|snapshot| snapshot.payload().is_empty())
                    && mrf_queue::management::diagnostics(id)
                        .await
                        .is_ok_and(|report| report.terminal.is_some_and(|proof| proof.state == "repair_evidence"))
                    && mrf_queue::management::responsibility(id)
                        .await
                        .is_ok_and(|row| row.responsibility.is_none())
            })
            .await,
            "replay must discharge the exact owner and retain verified repair evidence"
        );
    } else {
        // A repair can finish before the next legacy check parks its responsibility.
        assert!(
            wait_until(|| async {
                let snapshot = manager.operations_snapshot().await;
                snapshot.queue_length == 0
                    && snapshot.active_tasks == 0
                    && mrf_queue::list_legacy_responsibilities(None, 32).await.is_ok_and(|state| {
                        state.responsibilities.iter().any(|entry| {
                            entry.bucket == "partial-crash"
                                && entry.object == "crash.bin"
                                && entry.status == "held_unverified_legacy"
                        })
                    })
            })
            .await,
            "legacy replay attempts must finish"
        );
        let stats = manager.get_statistics().await;
        assert_eq!(stats.failed_tasks, 0, "the first physical legacy repair must not be a failed attempt");
        assert_eq!(
            stats.unverified_tasks, 1,
            "no second Deep is needed to classify the repaired legacy object"
        );
        assert_eq!(stats.total_unverified_objects_repaired, 1);
        assert_eq!(stats.total_unverified_bytes_repaired, 36);
        assert_eq!(stats.total_objects_healed, 0, "physical repair does not prove legacy identity");
        // Cover two MRF admission backoff periods so a missed hold notice
        // cannot pass merely because its task finished between polls.
        let retry_window = tokio::time::Instant::now() + Duration::from_secs(12);
        while tokio::time::Instant::now() < retry_window {
            let snapshot = manager.operations_snapshot().await;
            assert_eq!(snapshot.queue_length, 0, "an unverified legacy result must not refill the manager queue");
            assert_eq!(
                snapshot.active_tasks,
                0,
                "a held intent must not stay active; lifecycle state: {:?}",
                mrf_queue::list_legacy_responsibilities(None, 32)
                    .await
                    .expect("lifecycle state should be inspectable")
                    .responsibilities
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(snapshot_contains("crash.bin").await, "unverified legacy responsibility must remain");

        let before = mrf_queue::list_legacy_responsibilities(None, 32)
            .await
            .expect("held lifecycle listing should be available");
        let held = before
            .responsibilities
            .iter()
            .find(|entry| entry.bucket == "partial-crash" && entry.object == "crash.bin")
            .expect("legacy durable intent must be visible with its exact identity");
        assert_eq!(held.status, "held_unverified_legacy");
        assert_eq!(
            held.source_bucket_incarnation_id,
            Some(
                env.ecstore.pools[0]
                    .get_disks(0)
                    .bucket_incarnation_id_from_disk("partial-crash")
                    .await
                    .expect("source bucket incarnation should remain stable")
            ),
            "the producer-bound bucket generation must survive journal replay"
        );
        let responsibility_id = held.responsibility_id;
        let bucket_incarnation_id = held
            .bucket_incarnation_id
            .expect("source-bound hold must retain its observed identity");
        let request_id = uuid::Uuid::new_v4();
        mrf_queue::accept_unverified_legacy_risk(mrf_queue::MrfLegacyRiskAcceptanceRequest {
            responsibility_id,
            expected_bucket_incarnation_id: bucket_incarnation_id,
            acknowledge_unknown_source_incarnation: true,
            acknowledge_incarnation_mismatch: false,
            actor: "integration-test-operator".to_string(),
            reason: "The operator has accepted that legacy object identity cannot be proven automatically".to_string(),
            reference: "TEST-ISSUE-2682".to_string(),
            request_id,
        })
        .await
        .expect("explicit risk acceptance must persist before success");
        assert!(snapshot_contains("crash.bin").await, "risk acceptance must retain the MRF responsibility");
        let accepted = mrf_queue::list_legacy_responsibilities(None, 32)
            .await
            .expect("accepted lifecycle state should remain queryable");
        let accepted = accepted
            .responsibilities
            .iter()
            .find(|entry| entry.responsibility_id == responsibility_id)
            .expect("accepted responsibility must remain visible");
        assert_eq!(accepted.status, "operator_accepted_unverified");
        assert_eq!(accepted.accepted.as_ref().map(|audit| audit.request_id), Some(request_id));
        assert_eq!(
            accepted.accepted.as_ref().map(|audit| audit.actor.as_str()),
            Some("integration-test-operator")
        );

        manager
            .stop()
            .await
            .expect("first manager should stop before restart verification");
        let log = std::fs::File::create(root.path().join("lifecycle-restart.log")).expect("restart child log");
        let mut child = Command::new(std::env::current_exe().expect("integration test executable"))
            .args(["--exact", "mrf_legacy_lifecycle_restore_fixture", "--nocapture"])
            .env("RUSTFS_TEST_MRF_LIFECYCLE_ROOT", root.path())
            .env("RUSTFS_TEST_MRF_LIFECYCLE_ID", responsibility_id.to_string())
            .stdout(Stdio::from(log.try_clone().expect("clone child log")))
            .stderr(Stdio::from(log))
            .spawn()
            .expect("lifecycle restart fixture should start");
        let restored = wait_until(|| async { root.path().join("lifecycle-restored").exists() }).await;
        let status = child.wait().expect("lifecycle restart fixture should exit");
        assert!(
            restored && status.success(),
            "operator-accepted state should survive process restart: {}",
            std::fs::read_to_string(root.path().join("lifecycle-restart.log")).expect("read child evidence")
        );
        return;
    }
    manager.stop().await.expect("restarted manager should stop");
}

#[test]
fn mrf_legacy_lifecycle_restore_fixture() {
    const STACK_SIZE: usize = 8 * 1024 * 1024;
    std::thread::Builder::new()
        .name("mrf-lifecycle-restore".to_owned())
        .stack_size(STACK_SIZE)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .thread_stack_size(STACK_SIZE)
                .enable_all()
                .build()
                .expect("lifecycle restore runtime should build");
            runtime.block_on(mrf_legacy_lifecycle_restore_fixture_inner());
        })
        .expect("lifecycle restore thread should spawn")
        .join()
        .expect("lifecycle restore thread should finish");
}

async fn mrf_legacy_lifecycle_restore_fixture_inner() {
    let Ok(root) = std::env::var("RUSTFS_TEST_MRF_LIFECYCLE_ROOT") else {
        return;
    };
    let expected_id = std::env::var("RUSTFS_TEST_MRF_LIFECYCLE_ID")
        .expect("lifecycle child responsibility ID")
        .parse::<uuid::Uuid>()
        .expect("valid lifecycle child responsibility ID");
    let root = std::path::PathBuf::from(root);
    let env = TestECStoreEnv::builder().base_dir(&root).build().await;
    let manager = manager(&env);
    manager.start().await.expect("restarted heal manager should start");
    mrf_queue::spawn_mrf_consumer(manager.clone());
    assert!(
        wait_until(|| async {
            mrf_queue::list_legacy_responsibilities(None, 32).await.is_ok_and(|snapshot| {
                snapshot
                    .responsibilities
                    .iter()
                    .any(|entry| entry.responsibility_id == expected_id)
            })
        })
        .await,
        "durable operator-accepted lifecycle state must replay"
    );
    let restored = mrf_queue::list_legacy_responsibilities(None, 32)
        .await
        .expect("restored lifecycle listing should be available");
    let entry = restored
        .responsibilities
        .iter()
        .find(|entry| entry.responsibility_id == expected_id)
        .expect("restart listing matched the stable generation");
    assert_eq!(entry.status, "operator_accepted_unverified");
    assert_eq!(
        entry.accepted.as_ref().map(|audit| audit.actor.as_str()),
        Some("integration-test-operator")
    );
    assert!(
        snapshot_contains("crash.bin").await,
        "risk-accepted responsibility remains in the durable journal"
    );
    tokio::fs::write(root.join("lifecycle-restored"), b"restored")
        .await
        .expect("signal lifecycle restore");
    manager.stop().await.expect("restarted manager should stop");
}
