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

#![recursion_limit = "256"]

use rustfs_heal::heal::{
    outcome::HealObjectDisposition,
    storage::{ECStoreHealStorage, HealStorageAPI},
};
use rustfs_heal_contracts::heal_channel::{HealOpts, HealScanMode};
use rustfs_test_utils::TestECStoreEnv;
use serial_test::serial;
use std::time::Duration;
use tokio::io::AsyncReadExt as _;

mod storage_api;
use storage_api::integration::{
    DiskAPI, NamespaceLocking as _, ObjectIO, ObjectOptions, PutObjReader, ReadOptions, ShardIntegrityWriteMode,
    WriteCommitGuard, WriteCompletion,
};

async fn complete_fixture_replicas(env: &TestECStoreEnv, bucket: &str, object: &str) {
    // TailDrained completes fan-out, but a successful quorum write may still
    // have minority failures. Fault injection needs a fully repaired baseline.
    let result = ECStoreHealStorage::new(env.ecstore.clone())
        .heal_object_with_receipt(
            bucket,
            object,
            None,
            &HealOpts {
                scan_mode: HealScanMode::Deep,
                ..Default::default()
            },
        )
        .await
        .expect("complete protected fixture replicas before fault injection");
    assert!(result.error.is_none(), "fixture repair failed: {:?}", result.error);
    assert_eq!(result.item.after.drives.len(), env.disk_paths.len());
    assert!(
        result.item.after.drives.iter().all(|drive| drive.state == "ok"),
        "fixture requires every replica, not only read/write quorum: {:?}",
        result.item.after.drives
    );
    assert!(result.item.integrity_verified, "fixture must retain protected payload verification");
}

#[tokio::test]
#[serial]
async fn mixed_batch_fixture_repairs_a_missing_minority_replica() {
    let root = tempfile::tempdir().expect("minority replica fixture");
    let env = TestECStoreEnv::builder().base_dir(root.path()).build().await;
    let bucket = "mixed-fixture-baseline";
    let object = "object";
    env.make_bucket(bucket, false).await;
    let expected = vec![0x5a; 1024 * 1024 + 123];
    env.ecstore
        .put_object(
            bucket,
            object,
            &mut PutObjReader::from_vec(expected.clone()),
            &ObjectOptions {
                shard_integrity_write_mode: Some(ShardIntegrityWriteMode::Protected),
                write_completion: WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("quorum commit fixture");
    // Guarantee a minority failure regardless of whether the original write
    // succeeded on every disk, then repair it before any test fault is applied.
    let replica = env.disk_paths[0].join(bucket).join(object);
    if replica.exists() {
        tokio::fs::remove_dir_all(&replica)
            .await
            .expect("remove one complete replica");
    }
    complete_fixture_replicas(&env, bucket, object).await;
    let disks = env.ecstore.pools[0].get_disks(0);
    for disk in disks.disks.read().await.iter().flatten() {
        disk.read_version("", bucket, object, "", &ReadOptions::default())
            .await
            .expect("every fixture replica has metadata after completion");
    }
    let mut reader = env
        .ecstore
        .get_object_reader(bucket, object, None, Default::default(), &ObjectOptions::default())
        .await
        .expect("read the completed fixture");
    let mut actual = Vec::new();
    reader.stream.read_to_end(&mut actual).await.expect("completed fixture body");
    assert_eq!(actual, expected);
}

#[test]
fn disabled_lock_reports_only_quorum_selection_and_deep_check_observations() {
    const CHILD_ENV: &str = "RUSTFS_TEST_DISABLED_LOCK_HEAL_CHILD";
    if std::env::var_os(CHILD_ENV).is_none() {
        let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .arg("--exact")
            .arg("disabled_lock_reports_only_quorum_selection_and_deep_check_observations")
            .arg("--nocapture")
            .env(CHILD_ENV, "1")
            .env("RUSTFS_LOCK_ENABLED", "false")
            .output()
            .expect("run disabled-lock test in an isolated process");
        assert!(
            output.status.success(),
            "disabled-lock child failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("disabled-lock test runtime")
        .block_on(async {
            let root = tempfile::tempdir().expect("disabled-lock fixture");
            let env = TestECStoreEnv::builder().base_dir(root.path()).build().await;
            let bucket = "disabled-lock-heal";
            let object = "object";
            env.make_bucket(bucket, false).await;
            let lock = env.ecstore.new_ns_lock(bucket, object).await.expect("fixture namespace lock");
            let guard = lock.get_write_lock(Duration::from_secs(30)).await.expect("disabled guard");
            assert!(
                matches!(guard, rustfs_lock::NamespaceLockGuard::Fast(ref guard) if guard.is_disabled()),
                "the fixture must use the real disabled lock manager"
            );
            drop(guard);

            let guard = WriteCommitGuard::acquire(&lock, Duration::from_secs(30))
                .await
                .expect("fixture write owner");
            let mut opts = ObjectOptions {
                shard_integrity_write_mode: Some(ShardIntegrityWriteMode::Protected),
                write_completion: WriteCompletion::TailDrained,
                ..Default::default()
            };
            opts.add_write_commit_guard(&guard);
            let written = env
                .ecstore
                .put_object(bucket, object, &mut PutObjReader::from_vec(vec![0x42; 1024 * 1024 + 123]), &opts)
                .await
                .expect("write protected object");
            drop(opts);
            drop(guard);
            let selected = written.data_dir.expect("fixture data directory");

            let storage = ECStoreHealStorage::new(env.ecstore.clone());
            for no_lock in [false, true] {
                let result = storage
                    .heal_object_with_receipt(
                        bucket,
                        object,
                        None,
                        &HealOpts {
                            no_lock,
                            scan_mode: HealScanMode::Deep,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("Deep scan with disabled locking");
                assert!(result.error.is_none(), "{:?}", result.error);
                assert!(result.item.integrity_verified, "the Deep check path must complete");
                assert_eq!(result.item.quorum_selected_data_dir, Some(*selected.as_bytes()));
                let receipt = result.receipt.expect("Deep scan result receipt");
                assert_eq!(receipt.quorum_selected_data_dir, Some(selected));
                assert!(receipt.deep_check_observed);
            }
        });
}

#[tokio::test]
#[serial]
async fn legacy_repair_reports_execution_without_strong_receipt() {
    let root = tempfile::tempdir().expect("legacy receipt fixture");
    let env = TestECStoreEnv::builder()
        .base_dir(root.path())
        .prefix("legacy_receipt")
        .build()
        .await;
    let bucket = "legacy-receipt";
    let object = "missing-shard";
    env.make_bucket(bucket, false).await;
    let expected = vec![0x5c; 1024 * 1024 + 37];
    env.ecstore
        .put_object(
            bucket,
            object,
            &mut PutObjReader::from_vec(expected.clone()),
            &ObjectOptions {
                shard_integrity_write_mode: Some(ShardIntegrityWriteMode::Legacy),
                // Disk inspection and fault injection require every shard rename to finish.
                write_completion: WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("legacy object");
    let set = env.ecstore.pools[0].get_disks(0);
    let disks = set.disks.read().await.iter().flatten().cloned().collect::<Vec<_>>();
    let meta = disks[0]
        .read_version("", bucket, object, "", &ReadOptions::default())
        .await
        .expect("metadata");
    tokio::fs::remove_file(
        env.disk_paths[0]
            .join(bucket)
            .join(object)
            .join(meta.data_dir.expect("external directory").to_string())
            .join("part.1"),
    )
    .await
    .expect("remove one shard");
    let result = ECStoreHealStorage::new(env.ecstore.clone())
        .heal_object_with_receipt(
            bucket,
            object,
            None,
            &HealOpts {
                scan_mode: HealScanMode::Deep,
                ..Default::default()
            },
        )
        .await
        .expect("legacy repair");
    assert!(result.error.is_none(), "{:?}", result.error);
    assert_eq!(result.item.drives_healed(), Some(1));
    assert!(!result.item.integrity_verified);
    assert!(result.receipt.is_none(), "physical repair does not prove original identity");
    let storage = ECStoreHealStorage::new(env.ecstore.clone());
    let incarnation = storage.admit_bucket_incarnation(bucket).await.expect("bucket admission");
    let scoped = storage
        .heal_object_at_incarnation(
            bucket,
            object,
            None,
            incarnation,
            &HealOpts {
                scan_mode: HealScanMode::Deep,
                ..Default::default()
            },
        )
        .await
        .expect("incarnation-bound legacy scan");
    assert!(scoped.error.is_none(), "{:?}", scoped.error);
    assert!(!scoped.item.integrity_verified);
    assert!(scoped.receipt.is_none(), "bucket admission cannot certify legacy shard integrity");
    let mut reader = env
        .ecstore
        .get_object_reader(bucket, object, None, Default::default(), &ObjectOptions::default())
        .await
        .expect("read repaired object");
    let mut actual = Vec::new();
    reader.stream.read_to_end(&mut actual).await.expect("exact recovered body");
    assert_eq!(actual, expected);
}

#[tokio::test]
#[serial]
async fn receipt_requires_independent_deep_verification() {
    let root = tempfile::tempdir().expect("receipt fixture");
    let env = TestECStoreEnv::builder()
        .base_dir(root.path())
        .prefix("shard_identity_receipt")
        .build()
        .await;
    let bucket = "shard-identity-receipt";
    env.make_bucket(bucket, false).await;
    let set = env.ecstore.pools[0].get_disks(0);
    let disks = set.disks.read().await.iter().flatten().cloned().collect::<Vec<_>>();
    let storage = ECStoreHealStorage::new(env.ecstore.clone());
    for corrupt_count in [1usize, 3] {
        let object = format!("target-{corrupt_count}");
        let donor = format!("donor-{corrupt_count}");
        for (name, byte) in [(&object, 0x3c), (&donor, 0xa9)] {
            let lock = env.ecstore.new_ns_lock(bucket, name).await.expect("fixture namespace lock");
            let guard = WriteCommitGuard::acquire(&lock, Duration::from_secs(30))
                .await
                .expect("fixture write owner");
            let mut opts = ObjectOptions {
                shard_integrity_write_mode: Some(ShardIntegrityWriteMode::Protected),
                write_completion: WriteCompletion::TailDrained,
                ..Default::default()
            };
            opts.add_write_commit_guard(&guard);
            env.ecstore
                .put_object(bucket, name, &mut PutObjReader::from_vec(vec![byte; 1024 * 1024 + 123]), &opts)
                .await
                .expect("commit all fixture shards");
        }
        let mut target_meta = Vec::new();
        let mut donor_meta = Vec::new();
        for disk in &disks {
            target_meta.push(
                disk.read_version("", bucket, &object, "", &ReadOptions::default())
                    .await
                    .expect("target metadata"),
            );
            donor_meta.push(
                disk.read_version("", bucket, &donor, "", &ReadOptions::default())
                    .await
                    .expect("donor metadata"),
            );
        }
        let mut retained = Vec::new();
        for (slot, target) in target_meta.iter().enumerate() {
            let target_path = env.disk_paths[slot]
                .join(bucket)
                .join(&object)
                .join(target.data_dir.expect("target directory").to_string())
                .join("part.1");
            let original = tokio::fs::read(&target_path).await.expect("original shard");
            if target.erasure.index <= corrupt_count {
                let donor_slot = donor_meta
                    .iter()
                    .position(|part| part.erasure.index == target.erasure.index)
                    .expect("same donor coding index");
                let donor_path = env.disk_paths[donor_slot]
                    .join(bucket)
                    .join(&donor)
                    .join(donor_meta[donor_slot].data_dir.expect("donor directory").to_string())
                    .join("part.1");
                let replacement = tokio::fs::read(donor_path).await.expect("complete donor shard");
                assert_eq!(replacement.len(), original.len());
                tokio::fs::write(&target_path, replacement)
                    .await
                    .expect("replace intact shard");
            } else {
                retained.push((target_path, original));
            }
        }
        let normal = storage
            .heal_object_with_receipt(
                bucket,
                &object,
                None,
                &HealOpts {
                    scan_mode: HealScanMode::Normal,
                    ..Default::default()
                },
            )
            .await
            .expect("normal presence scan");
        let normal_receipt = normal.receipt.expect("a normal presence scan should certify metadata health");
        assert_eq!(
            normal_receipt.disposition,
            HealObjectDisposition::MetadataHealthy,
            "a presence scan must not be promoted to payload VerifiedHealthy"
        );
        assert!(
            normal_receipt
                .quorum_selected_data_dir
                .is_some_and(|generation| !generation.is_nil()),
            "the Normal scan must report the quorum-selected data directory"
        );
        assert!(!normal_receipt.deep_check_observed);
        let result = storage
            .heal_object_with_receipt(
                bucket,
                &object,
                None,
                &HealOpts {
                    scan_mode: HealScanMode::Deep,
                    ..Default::default()
                },
            )
            .await;
        if corrupt_count == 1 {
            let result = result.expect("recoverable repair");
            assert!(result.error.is_none());
            let receipt = result.receipt.expect("verified repair receipt");
            assert_eq!(
                receipt.disposition,
                HealObjectDisposition::Repaired,
                "presence alone must not produce VerifiedHealthy"
            );
            assert!(receipt.deep_check_observed, "Deep repair completed the protected-shard check path");
            let selected = receipt.quorum_selected_data_dir.expect("quorum-selected data directory");
            let unowned = storage
                .heal_object_with_receipt(
                    bucket,
                    &object,
                    None,
                    &HealOpts {
                        no_lock: true,
                        scan_mode: HealScanMode::Deep,
                        ..Default::default()
                    },
                )
                .await
                .expect("unowned Deep inspection");
            assert!(unowned.item.integrity_verified, "the storage scan completed its Deep check path");
            assert_eq!(unowned.item.quorum_selected_data_dir, Some(*selected.as_bytes()));
            let unowned_receipt = unowned.receipt.expect("unowned result receipt");
            assert_eq!(unowned_receipt.quorum_selected_data_dir, Some(selected));
            assert!(unowned_receipt.deep_check_observed);
        } else if let Ok(result) = result {
            assert!(result.error.is_some(), "below quorum cannot be a success");
            assert!(result.receipt.is_none(), "no completion receipt without authoritative sources");
        }
        for (path, original) in retained {
            assert_eq!(tokio::fs::read(path).await.expect("retained correct shard"), original);
        }
    }
}

#[test]
#[serial]
fn admin_pool_set_repairs_five_shards_and_retains_exact_terminal_after_restart() {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("heal fixture runtime")
                .block_on(async {
                    use rustfs_heal::heal::{
                        manager::{HealConfig, HealManager},
                        task::{HealOptions, HealPriority, HealRequest, HealTaskStatus, HealType},
                    };
                    use rustfs_heal_contracts::heal_channel::HealRequestSource;
                    use std::sync::Arc;
                    use std::time::Duration;
                    use storage_api::integration::WriteCompletion;

                    let root = tempfile::tempdir().expect("administrator pool/set fixture");
                    let env = TestECStoreEnv::builder()
                        .base_dir(root.path())
                        .prefix("admin_pool_set_receipts")
                        .build()
                        .await;
                    let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
                    let set = env.ecstore.pools[0].get_disks(0);
                    let disks = set.disks.read().await.iter().flatten().cloned().collect::<Vec<_>>();
                    let mut faults = Vec::new();
                    for (bucket, count) in [("admin-first", 2), ("admin-second", 3)] {
                        env.make_bucket(bucket, false).await;
                        for index in 0..count {
                            let object = format!("object-{index}");
                            let body = vec![u8::try_from(index + 1).expect("fixture byte"); 1024 * 1024 + 37];
                            env.ecstore
                                .put_object(
                                    bucket,
                                    &object,
                                    &mut PutObjReader::from_vec(body.clone()),
                                    &ObjectOptions {
                                        write_completion: WriteCompletion::TailDrained,
                                        shard_integrity_write_mode: Some(ShardIntegrityWriteMode::Protected),
                                        ..Default::default()
                                    },
                                )
                                .await
                                .expect("commit every fixture shard before fault injection");
                            let meta = disks[0]
                                .read_version("", bucket, &object, "", &ReadOptions::default())
                                .await
                                .expect("fixture metadata");
                            let path = env.disk_paths[0]
                                .join(bucket)
                                .join(&object)
                                .join(meta.data_dir.expect("external shard").to_string())
                                .join("part.1");
                            let bytes = tokio::fs::read(&path).await.expect("original shard bytes");
                            tokio::fs::remove_file(&path).await.expect("inject missing shard");
                            faults.push((bucket.to_owned(), object, path, bytes, body));
                        }
                    }
                    let config = HealConfig {
                        enable_auto_heal: false,
                        ..Default::default()
                    };
                    let manager = HealManager::new(storage.clone(), Some(config.clone()));
                    manager.start().await.expect("start scoped heal manager");
                    let mut request = HealRequest::new(
                        HealType::ErasureSet {
                            buckets: Vec::new(),
                            set_disk_id: "pool_0_set_0".to_owned(),
                        },
                        HealOptions {
                            recursive: true,
                            scan_mode: HealScanMode::Deep,
                            pool_index: Some(0),
                            set_index: Some(0),
                            timeout: Some(Duration::from_secs(60)),
                            ..Default::default()
                        },
                        HealPriority::High,
                    );
                    request.source = HealRequestSource::Admin;
                    let token = request.id.clone();
                    manager
                        .submit_heal_request(request)
                        .await
                        .expect("durably admit actual all-buckets scope");
                    let terminal = tokio::time::timeout(Duration::from_secs(60), async {
                        loop {
                            let report = manager.get_task_report(&token).await.expect("same-token report");
                            if matches!(
                                report.status,
                                HealTaskStatus::Completed | HealTaskStatus::Failed { .. } | HealTaskStatus::Timeout
                            ) {
                                break report;
                            }
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    })
                    .await
                    .expect("terminal deadline");
                    assert_eq!(terminal.status, HealTaskStatus::Completed);
                    let outcome = terminal.outcome.as_deref().expect("canonical terminal");
                    assert_eq!((outcome.counters.processed, outcome.counters.healed), (5, 5), "{outcome:?}");
                    assert_eq!(outcome.objects.len(), 5);
                    assert!(!outcome.objects_truncated);
                    let progress = terminal.progress.as_ref().expect("terminal progress");
                    assert_eq!((progress.objects_scanned, progress.objects_healed), (5, 5));
                    for (bucket, object, path, original, body) in &faults {
                        assert_eq!(&tokio::fs::read(path).await.expect("rebuilt physical shard"), original);
                        let receipt = outcome
                            .objects
                            .iter()
                            .find(|receipt| receipt.identity.bucket == *bucket && receipt.identity.object == *object)
                            .expect("one receipt per exact fault");
                        assert_eq!(receipt.disposition, HealObjectDisposition::Repaired);
                        assert!(
                            !receipt.deep_check_observed,
                            "erasure-set checkpoint outcomes do not retain the local Deep observation"
                        );
                        assert_eq!((receipt.identity.pool_index, receipt.identity.set_index), (Some(0), Some(0)));
                        assert!(receipt.identity.version_id.is_some());
                        assert_eq!(
                            receipt.identity.bucket_incarnation_id,
                            Some(storage.admit_bucket_incarnation(bucket).await.expect("original bucket"))
                        );
                        let mut reader = env
                            .ecstore
                            .get_object_reader(bucket, object, None, Default::default(), &ObjectOptions::default())
                            .await
                            .expect("repaired S3 contents");
                        let mut actual = Vec::new();
                        reader.stream.read_to_end(&mut actual).await.expect("read repaired object");
                        assert_eq!(&actual, body);
                    }
                    manager.stop().await.expect("stop completed manager");
                    // The server clears crash markers after all workers have stopped.
                    rustfs_heal::heal::clear_unclean_shutdown_markers().await;
                    drop(manager);
                    let restarted = HealManager::new(storage, Some(config));
                    restarted.start().await.expect("recover retained terminal");
                    let restored = restarted.get_task_report(&token).await.expect("same token after restart");
                    assert_eq!(restored.status, terminal.status);
                    assert_eq!(restored.outcome, terminal.outcome);
                    assert_eq!(
                        serde_json::to_value(&restored.progress).expect("restored progress"),
                        serde_json::to_value(&terminal.progress).expect("original progress")
                    );
                    assert_no_replay(&restarted).await;
                    restarted.stop().await.expect("stop restarted manager");
                });
        })
        .expect("heal fixture thread")
        .join()
        .expect("heal fixture result");
}

#[test]
#[serial]
fn admin_normal_protected_repairs_report_repaired_for_data_and_parity() {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("heal fixture runtime")
                .block_on(async {
                    use rustfs_heal::heal::{
                        manager::{HealConfig, HealManager},
                        task::{HealOptions, HealPriority, HealRequest, HealTaskStatus, HealType},
                    };
                    use rustfs_heal_contracts::heal_channel::HealRequestSource;
                    use std::sync::Arc;
                    use std::time::Duration;
                    use storage_api::integration::WriteCompletion;

                    let root = tempfile::tempdir().expect("normal repair fixture");
                    let env = TestECStoreEnv::builder()
                        .base_dir(root.path())
                        .prefix("admin_normal_repair_receipts")
                        .build()
                        .await;
                    let bucket = "admin-normal-repair";
                    env.make_bucket(bucket, false).await;
                    let set = env.ecstore.pools[0].get_disks(0);
                    let disks = set.disks.read().await.iter().flatten().cloned().collect::<Vec<_>>();
                    let mut faults = Vec::new();
                    for (object, want_data, byte) in [("missing-data", true, 0x31_u8), ("missing-parity", false, 0x72_u8)] {
                        let body = vec![byte; 1024 * 1024 + 37];
                        env.ecstore
                            .put_object(
                                bucket,
                                object,
                                &mut PutObjReader::from_vec(body.clone()),
                                &ObjectOptions {
                                    write_completion: WriteCompletion::TailDrained,
                                    shard_integrity_write_mode: Some(ShardIntegrityWriteMode::Protected),
                                    ..Default::default()
                                },
                            )
                            .await
                            .expect("commit protected fixture");
                        let mut metadata = Vec::new();
                        for disk in &disks {
                            metadata.push(
                                disk.read_version("", bucket, object, "", &ReadOptions::default())
                                    .await
                                    .expect("fixture metadata"),
                            );
                        }
                        let target_slot = metadata
                            .iter()
                            .position(|part| (part.erasure.index <= part.erasure.data_blocks) == want_data)
                            .expect("fixture must expose both data and parity shards");
                        let target = &metadata[target_slot];
                        let path = env.disk_paths[target_slot]
                            .join(bucket)
                            .join(object)
                            .join(target.data_dir.expect("external shard").to_string())
                            .join("part.1");
                        let original = tokio::fs::read(&path).await.expect("original shard bytes");
                        tokio::fs::remove_file(&path).await.expect("inject missing shard");
                        faults.push((object.to_owned(), path, original, body));
                    }

                    let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
                    let manager = HealManager::new(
                        storage.clone(),
                        Some(HealConfig {
                            enable_auto_heal: false,
                            ..Default::default()
                        }),
                    );
                    manager.start().await.expect("start heal manager");
                    let mut request = HealRequest::new(
                        HealType::ErasureSet {
                            buckets: Vec::new(),
                            set_disk_id: "pool_0_set_0".to_owned(),
                        },
                        HealOptions {
                            recursive: true,
                            scan_mode: HealScanMode::Normal,
                            pool_index: Some(0),
                            set_index: Some(0),
                            timeout: Some(Duration::from_secs(60)),
                            ..Default::default()
                        },
                        HealPriority::High,
                    );
                    request.source = HealRequestSource::Admin;
                    let token = request.id.clone();
                    manager
                        .submit_heal_request(request)
                        .await
                        .expect("admit normal all-buckets heal");
                    let terminal = tokio::time::timeout(Duration::from_secs(60), async {
                        loop {
                            let report = manager.get_task_report(&token).await.expect("same-token report");
                            if matches!(
                                report.status,
                                HealTaskStatus::Completed | HealTaskStatus::Failed { .. } | HealTaskStatus::Timeout
                            ) {
                                break report;
                            }
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    })
                    .await
                    .expect("terminal deadline");
                    assert_eq!(terminal.status, HealTaskStatus::Completed);
                    let outcome = terminal.outcome.as_deref().expect("canonical terminal");
                    assert_eq!(
                        (
                            outcome.counters.processed,
                            outcome.counters.healed,
                            outcome.counters.unchanged,
                            outcome.counters.skipped,
                            outcome.counters.failed,
                            outcome.counters.unknown,
                        ),
                        (2, 2, 0, 0, 0, 0),
                        "normal protected repairs must be canonical: {outcome:?}"
                    );
                    assert_eq!(outcome.objects.len(), 2);
                    for (object, path, original, body) in &faults {
                        assert_eq!(&tokio::fs::read(path).await.expect("rebuilt physical shard"), original);
                        let receipt = outcome
                            .objects
                            .iter()
                            .find(|receipt| receipt.identity.bucket == bucket && receipt.identity.object == *object)
                            .expect("one receipt per repaired object");
                        assert_eq!(receipt.disposition, HealObjectDisposition::Repaired);
                        assert!(!receipt.deep_check_observed, "Normal repair has no Deep check observation");
                        assert_eq!((receipt.identity.pool_index, receipt.identity.set_index), (Some(0), Some(0)));
                        assert!(receipt.identity.version_id.is_some());
                        assert_eq!(
                            receipt.identity.bucket_incarnation_id,
                            Some(storage.admit_bucket_incarnation(bucket).await.expect("original bucket"))
                        );
                        let mut reader = env
                            .ecstore
                            .get_object_reader(bucket, object, None, Default::default(), &ObjectOptions::default())
                            .await
                            .expect("read repaired object");
                        let mut actual = Vec::new();
                        reader.stream.read_to_end(&mut actual).await.expect("read repaired body");
                        assert_eq!(&actual, body);
                    }
                    manager.stop().await.expect("stop heal manager");
                });
        })
        .expect("heal fixture thread")
        .join()
        .expect("heal fixture result");
}

async fn assert_no_replay(manager: &rustfs_heal::heal::manager::HealManager) {
    let snapshot = manager.operations_snapshot().await;
    assert_eq!(
        (
            snapshot.queue_length,
            snapshot.active_tasks,
            snapshot.retrying_tasks,
            snapshot.admission.accepted
        ),
        (0, 0, 0, 0),
        "terminal batch must not replay: {snapshot:?}"
    );
}

#[test]
#[serial]
fn admin_mixed_batch_retains_repairs_after_object_retry_exhaustion() {
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("mixed batch runtime")
                .block_on(async {
                    use rustfs_heal::heal::{
                        manager::{HealConfig, HealManager},
                        outcome::{HealExecutionOutcome, HealFailureClass, HealTraversalCoverage},
                        task::{HealOptions, HealPriority, HealRequest, HealTaskStatus, HealType},
                    };
                    use rustfs_heal_contracts::heal_channel::HealRequestSource;
                    use std::sync::Arc;

                    let root = tempfile::tempdir().expect("mixed batch fixture");
                    let env = TestECStoreEnv::builder().base_dir(root.path()).build().await;
                    let bucket = "admin-mixed-batch";
                    env.make_bucket(bucket, false).await;
                    let set = env.ecstore.pools[0].get_disks(0);
                    let disks = set.disks.read().await.iter().flatten().cloned().collect::<Vec<_>>();
                    let mut originals = Vec::new();
                    for (object, missing, byte) in [("healthy", 0, 0x11), ("repaired", 1, 0x52), ("failed", 3, 0xa3)] {
                        env.ecstore
                            .put_object(
                                bucket,
                                object,
                                &mut PutObjReader::from_vec(vec![byte; 5 * 1024 * 1024 + 123]),
                                &ObjectOptions {
                                    shard_integrity_write_mode: Some(ShardIntegrityWriteMode::Protected),
                                    write_completion: WriteCompletion::TailDrained,
                                    ..Default::default()
                                },
                            )
                            .await
                            .expect("commit complete fixture");
                        complete_fixture_replicas(&env, bucket, object).await;
                        for (slot, disk) in disks.iter().enumerate() {
                            let meta = disk
                                .read_version("", bucket, object, "", &ReadOptions::default())
                                .await
                                .expect("fixture metadata");
                            assert_eq!(meta.erasure.data_blocks, 2, "failed fixture must retain R-1 shards");
                            let path = env.disk_paths[slot]
                                .join(bucket)
                                .join(object)
                                .join(meta.data_dir.expect("external shard").to_string())
                                .join("part.1");
                            let bytes = tokio::fs::read(&path).await.expect("original part");
                            if slot < missing {
                                tokio::fs::remove_file(&path).await.expect("inject missing part");
                            }
                            originals.push((object, path, bytes, slot < missing));
                        }
                    }
                    let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
                    let manager = HealManager::new(
                        storage.clone(),
                        Some(HealConfig {
                            enable_auto_heal: false,
                            ..Default::default()
                        }),
                    );
                    manager.start().await.expect("start mixed batch manager");
                    let mut request = HealRequest::new(
                        HealType::Bucket {
                            bucket: bucket.to_owned(),
                        },
                        HealOptions {
                            recursive: true,
                            scan_mode: HealScanMode::Deep,
                            pool_index: Some(0),
                            set_index: Some(0),
                            timeout: Some(Duration::from_secs(150)),
                            ..Default::default()
                        },
                        HealPriority::High,
                    );
                    request.source = HealRequestSource::Admin;
                    let token = request.id.clone();
                    manager.submit_heal_request(request).await.expect("admit original mixed task");
                    let report = tokio::time::timeout(Duration::from_secs(150), async {
                        loop {
                            let report = manager.get_task_report(&token).await.expect("same-token report");
                            if matches!(
                                report.status,
                                HealTaskStatus::Completed | HealTaskStatus::Failed { .. } | HealTaskStatus::Timeout
                            ) {
                                break report;
                            }
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    })
                    .await
                    .expect("mixed task terminal deadline");
                    manager.stop().await.expect("stop mixed task manager");
                    rustfs_heal::heal::clear_unclean_shutdown_markers().await;
                    for (object, path, original, missing) in originals {
                        if object == "failed" && missing {
                            assert!(!path.exists(), "below-R failure must not invent a shard");
                        } else {
                            assert_eq!(tokio::fs::read(&path).await.expect("preserved or repaired shard"), original);
                        }
                    }
                    assert!(matches!(report.status, HealTaskStatus::Failed { .. }), "{report:?}");
                    let outcome = report.outcome.as_ref().expect("canonical mixed outcome");
                    assert_eq!(outcome.execution, HealExecutionOutcome::CompletedWithErrors);
                    assert_eq!(outcome.coverage, HealTraversalCoverage::Complete);
                    assert_eq!(
                        (
                            outcome.counters.processed,
                            outcome.counters.healed,
                            outcome.counters.unchanged,
                            outcome.counters.failed,
                            outcome.counters.skipped,
                            outcome.counters.unknown,
                            outcome.counters.attempt_failures
                        ),
                        (3, 1, 1, 1, 0, 0, 4),
                        "{outcome:?}"
                    );
                    for (object, disposition) in [
                        ("healthy", HealObjectDisposition::VerifiedHealthy),
                        ("repaired", HealObjectDisposition::Repaired),
                        ("failed", HealObjectDisposition::Failed(HealFailureClass::RetryExhausted)),
                    ] {
                        let receipt = outcome
                            .objects
                            .iter()
                            .find(|item| item.identity.object == object)
                            .expect("exact object receipt");
                        assert_eq!(receipt.disposition, disposition);
                    }
                    drop(manager);
                    let restarted = HealManager::new(
                        storage,
                        Some(HealConfig {
                            enable_auto_heal: false,
                            ..Default::default()
                        }),
                    );
                    restarted.start().await.expect("restart with retained failed batch");
                    let restored = restarted.get_task_report(&token).await.expect("original token after restart");
                    assert_eq!(restored.status, report.status);
                    // Quorum and Deep observations are local and never persisted.
                    let mut expected_outcome = report.outcome.as_deref().cloned().expect("mixed batch outcome");
                    for object in &mut expected_outcome.objects {
                        object.quorum_selected_data_dir = None;
                        object.deep_check_observed = false;
                    }
                    assert_eq!(restored.outcome.as_deref(), Some(&expected_outcome));
                    assert_no_replay(&restarted).await;
                    restarted.stop().await.expect("stop restarted mixed batch manager");
                });
        })
        .expect("mixed batch thread")
        .join()
        .expect("mixed batch result");
}
