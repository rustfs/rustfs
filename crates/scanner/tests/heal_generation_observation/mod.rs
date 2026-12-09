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

//! One local process exercises the scanner, heal manager, and real ECStore.

use rustfs_heal::{
    HealChannelProcessor,
    heal::{
        manager::{HealConfig, HealManager},
        storage::ECStoreHealStorage,
    },
};
use rustfs_heal_contracts::{
    completion::subscribe_heal_completions,
    heal_channel::{HealScanMode, init_heal_channels},
    outcome::{HealExecutionOutcome, HealObjectDisposition},
};
use rustfs_scanner::{
    ScannerObjectOptions, ScannerPutObjReader, SizeSummary, scanner_folder::ScannerItem, scanner_heal_observation_status,
};
use rustfs_storage_api::ObjectToDelete;
use rustfs_test_utils::TestECStoreEnv;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, atomic::AtomicU64, atomic::Ordering},
    time::Duration,
};
use time::OffsetDateTime;
use tokio::io::AsyncReadExt as _;

use super::storage_api::lifecycle::{
    NamespaceLocking, ObjectIO, ObjectOperations, STORAGE_FORMAT_FILE, ShardIntegrityWriteMode, WriteCommitGuard,
    WriteCompletion, is_err_object_not_found,
};

#[derive(Default)]
struct CounterRecorder(Mutex<HashMap<metrics::Key, Arc<AtomicU64>>>);

impl metrics::Recorder for CounterRecorder {
    fn describe_counter(&self, _: metrics::KeyName, _: Option<metrics::Unit>, _: metrics::SharedString) {}
    fn describe_gauge(&self, _: metrics::KeyName, _: Option<metrics::Unit>, _: metrics::SharedString) {}
    fn describe_histogram(&self, _: metrics::KeyName, _: Option<metrics::Unit>, _: metrics::SharedString) {}
    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        metrics::Counter::from_arc(
            self.0
                .lock()
                .expect("counter recorder")
                .entry(key.clone())
                .or_default()
                .clone(),
        )
    }
    fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        metrics::Gauge::noop()
    }
    fn register_histogram(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

impl CounterRecorder {
    fn total(&self, name: &str) -> u64 {
        self.0
            .lock()
            .expect("counter recorder")
            .iter()
            .filter(|(key, _)| key.name() == name)
            .map(|(_, value)| value.load(Ordering::Relaxed))
            .sum()
    }
}

async fn put_protected(env: &TestECStoreEnv, bucket: &str, object: &str, fill: u8, mod_time: OffsetDateTime) {
    let lock = env.ecstore.new_ns_lock(bucket, object).await.expect("fixture namespace lock");
    let guard = WriteCommitGuard::acquire(&lock, Duration::from_secs(30))
        .await
        .expect("fixture write ownership");
    let mut options = ScannerObjectOptions {
        mod_time: Some(mod_time),
        shard_integrity_write_mode: Some(ShardIntegrityWriteMode::Protected),
        write_completion: WriteCompletion::TailDrained,
        ..Default::default()
    };
    options.add_write_commit_guard(&guard);
    env.ecstore
        .put_object(bucket, object, &mut ScannerPutObjReader::from_vec(vec![fill; 256 * 1024 + 137]), &options)
        .await
        .expect("write protected object to the real erasure set");
}

#[test]
#[serial_test::serial]
fn overwritten_unversioned_generation_is_only_a_data_dir_observation() {
    run_generation_observation_in_child("overwritten_unversioned_generation_is_only_a_data_dir_observation", false);
}

#[cfg(target_os = "linux")]
#[test]
#[serial_test::serial]
fn stale_scan_and_deep_heal_preserve_the_replacement_after_logged_batch_delete() {
    run_generation_observation_in_child("stale_scan_and_deep_heal_preserve_the_replacement_after_logged_batch_delete", true);
}

fn run_generation_observation_in_child(test_name: &str, batch_delete: bool) {
    const CHILD_ENV: &str = "RUSTFS_TEST_SCANNER_HEAL_GENERATION_CHILD";
    const CHILD_STARTED: &str = "scanner-heal-generation-child-started";
    if std::env::var_os(CHILD_ENV).is_none() {
        let mut command = std::process::Command::new(std::env::current_exe().expect("test executable"));
        command
            .arg("--exact")
            .arg(format!("heal_generation_observation::{test_name}"))
            .arg("--nocapture")
            .env(CHILD_ENV, "1");
        if batch_delete {
            command.envs([
                ("RUSTFS_DELETE_LOG_ENABLE", "true"),
                ("RUSTFS_DELETE_LOG_SEGMENT_MIB", "1"),
                ("RUSTFS_DURABILITY_MODE", "strict"),
            ]);
        }
        let output = command.output().expect("run scanner-heal test in an isolated process");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains(CHILD_STARTED),
            "scanner-heal child failed or was not selected:\n{}\n{}",
            stdout,
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    println!("{CHILD_STARTED}");
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("scanner-heal test runtime")
        .block_on(run_unversioned_generation_observation(batch_delete));
}

async fn run_unversioned_generation_observation(batch_delete: bool) {
    let root = tempfile::tempdir().expect("local erasure-set fixture");
    let env = TestECStoreEnv::builder().base_dir(root.path()).build().await;
    let bucket = "scanner-generation";
    let object = "overwritten-object";
    let deleted_object = "deleted-only";
    env.make_bucket(bucket, false).await;

    // The old timestamp exercises the scanner's real Deep selection without
    // altering the ObjectInfo returned by storage.
    let now = OffsetDateTime::now_utc();
    put_protected(&env, bucket, object, 0x41, now - time::Duration::minutes(4)).await;
    let discovered = env
        .ecstore
        .get_object_info(bucket, object, &ScannerObjectOptions::default())
        .await
        .expect("read generation A from storage");
    assert!(discovered.version_id.is_none_or(|id| id.is_nil()), "fixture must be unversioned");
    let generation_a = discovered.data_dir.filter(|id| !id.is_nil()).expect("generation A");

    if batch_delete {
        put_protected(&env, bucket, deleted_object, 0x43, now - time::Duration::minutes(4)).await;
        let targets = [object, deleted_object]
            .into_iter()
            .map(|name| ObjectToDelete {
                object_name: name.to_owned(),
                ..Default::default()
            })
            .collect();
        let (_, errors) = env
            .ecstore
            .delete_objects(bucket, targets, ScannerObjectOptions::default())
            .await;
        assert!(matches!(errors.as_slice(), [None, None]), "both batch targets must commit: {errors:?}");
        #[cfg(target_os = "linux")]
        for disk in &env.disk_paths {
            let committed =
                rustfs_ecstore::api::disk::delete_log_committed_paths_for_test(disk).expect("decode durable delete-log records");
            for name in [object, deleted_object] {
                assert!(
                    committed.contains(&std::path::Path::new(bucket).join(name)),
                    "the eligible batch target {name} must write a COMMIT record on {disk:?}"
                );
            }
        }
        for name in [object, deleted_object] {
            let missing = env
                .ecstore
                .get_object_info(bucket, name, &ScannerObjectOptions::default())
                .await
                .expect_err("the committed batch target must be absent");
            assert!(is_err_object_not_found(&missing), "expected a missing key, got {missing:?}");
        }
    }

    put_protected(&env, bucket, object, 0x42, now - time::Duration::minutes(3)).await;
    let current = env
        .ecstore
        .get_object_info(bucket, object, &ScannerObjectOptions::default())
        .await
        .expect("read generation B from storage");
    assert!(current.version_id.is_none_or(|id| id.is_nil()), "replacement must remain unversioned");
    let generation_b = current.data_dir.filter(|id| !id.is_nil()).expect("generation B");
    assert_ne!(generation_a, generation_b, "the replacement must change data_dir");

    let missing_replica = batch_delete.then(|| env.disk_paths[0].join(bucket).join(object).join(STORAGE_FORMAT_FILE));
    if let Some(path) = &missing_replica {
        tokio::fs::remove_file(path)
            .await
            .expect("remove one replacement metadata replica to require a real repair");
    }

    let manager = Arc::new(HealManager::new(
        Arc::new(ECStoreHealStorage::new(env.ecstore.clone())),
        Some(HealConfig {
            enable_auto_heal: false,
            mainline_throttle_enable: false,
            heal_interval: Duration::from_millis(10),
            ..Default::default()
        }),
    ));
    manager.start().await.expect("start production heal manager");
    let (commands, receipts) = init_heal_channels().expect("initialize process-local heal channels");
    let processor_manager = manager.clone();
    let processor = tokio::spawn(async move {
        HealChannelProcessor::new(processor_manager)
            .start_with_receipts(commands, receipts)
            .await
    });
    let mut completions = subscribe_heal_completions();
    let recorder = CounterRecorder::default();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let mut scanner = ScannerItem {
        path: String::new(),
        bucket: bucket.into(),
        prefix: String::new(),
        object_name: object.into(),
        file_type: std::fs::metadata(root.path()).expect("fixture root metadata").file_type(),
        lifecycle: None,
        hourly_lifecycle: None,
        object_lock: None,
        replication: None,
        heal_enabled: true,
        heal_bitrot: true,
        heal_scope: Some(rustfs_scanner::data_usage_define::DataUsageCacheSource::new(0, 0)),
        debug: false,
        notification_bucket_incarnation: None,
    };
    temp_env::async_with_vars([("RUSTFS_SCANNER_DEEP_VERIFY_COOLDOWN_SECS", Some("0"))], async {
        scanner
            .apply_actions(vec![discovered], None, Default::default(), &[], &mut SizeSummary::default())
            .await;
    })
    .await;

    let terminal = tokio::time::timeout(Duration::from_secs(30), completions.recv())
        .await
        .expect("manager terminal deadline")
        .expect("manager terminal delivered");
    assert_eq!(terminal.execution, Some(HealExecutionOutcome::Completed));
    assert_eq!(terminal.scan_mode, HealScanMode::Deep);
    assert!(!terminal.dry_run);
    let receipt = terminal.object.as_ref().expect("production object receipt");
    assert_eq!((&*receipt.identity.bucket, &*receipt.identity.object), (bucket, object));
    assert_eq!(receipt.quorum_selected_data_dir, Some(generation_b), "storage selected generation B");
    assert!(receipt.deep_check_observed, "the protected Deep check path must be observed");
    if let Some(path) = &missing_replica {
        assert_eq!(receipt.disposition, HealObjectDisposition::Repaired, "Heal must repair generation B");
        assert!(path.is_file(), "the missing generation B replica must be restored");
        let mut reader = env
            .ecstore
            .get_object_reader(bucket, object, None, Default::default(), &ScannerObjectOptions::default())
            .await
            .expect("read the repaired replacement body");
        let mut body = Vec::new();
        reader
            .stream
            .read_to_end(&mut body)
            .await
            .expect("read the replacement bytes");
        assert_eq!(body, vec![0x42; 256 * 1024 + 137], "the repaired replacement must remain intact");
        let missing = env
            .ecstore
            .get_object_info(bucket, deleted_object, &ScannerObjectOptions::default())
            .await
            .expect_err("the other batch target must stay deleted after Heal");
        assert!(is_err_object_not_found(&missing), "expected a missing key, got {missing:?}");
    }

    let status = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let status = scanner_heal_observation_status();
            if status.terminal_task_observations_total == Some(1) {
                break status;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("scanner must observe the production terminal");
    assert_eq!(status.integrity_state, "unknown");
    assert_eq!(status.retained_pending_candidates, Some(0));
    assert_eq!(status.terminal_candidates.len(), 1);
    assert_eq!(status.terminal_candidates[0].scope, "identity_unknown");
    assert_eq!(status.terminal_candidates[0].count, 1);
    assert_eq!(
        recorder.total("rustfs_scanner_heal_candidate_selected_data_dir_mismatch_observations_total"),
        1
    );
    assert_eq!(recorder.total("rustfs_scanner_heal_task_deep_check_observations_total"), 1);

    manager.stop().await.expect("stop production heal manager");
    processor.abort();
    let _ = processor.await;
}
