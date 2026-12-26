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

use super::*;
use crate::heal::DiskStore;
use crate::heal::storage::{HealListItem, HealObjectInfo};
use crate::heal::storage_api::storage::{BucketInfo, DiskSetSelector};
use crate::{Error, Result};
use rustfs_heal_contracts::heal_channel::HealOpts;
use rustfs_madmin::heal_commands::HealResultItem;
use std::sync::atomic::{AtomicUsize, Ordering};

// Counting online drives asks every drive for its info. A peer that stops
// answering holds that count until the remote call times out or, for a peer
// that went away, until its connect attempt fails.
struct StalledDriveCountStorage {
    stall_readiness: bool,
    started: tokio::sync::Notify,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl HealStorageAPI for StalledDriveCountStorage {
    async fn mrf_set_readiness(&self) -> Option<crate::heal::storage::MrfSetReadiness> {
        if !self.stall_readiness {
            return None;
        }
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
        std::future::pending().await
    }

    async fn online_drive_counts_by_set(&self) -> Vec<((u32, u32), usize)> {
        assert!(!self.stall_readiness, "a pending readiness probe must not start a legacy count");
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
        std::future::pending().await
    }
    async fn get_object_meta(&self, _: &str, _: &str) -> Result<Option<HealObjectInfo>> {
        panic!("the drive count probe must not read objects")
    }
    async fn ec_decode_rebuild(&self, _: &str, _: &str) -> Result<Vec<u8>> {
        panic!("the drive count probe must not rebuild objects")
    }
    async fn get_bucket_info(&self, _: &str) -> Result<Option<BucketInfo>> {
        panic!("the drive count probe must not read buckets")
    }
    async fn list_buckets(&self) -> Result<Vec<BucketInfo>> {
        panic!("the drive count probe must not list buckets")
    }
    async fn list_buckets_for_admin_heal(&self, _: Option<DiskSetSelector>) -> Result<Vec<BucketInfo>> {
        panic!("the drive count probe must not start admin healing")
    }
    async fn list_objects_for_heal_page(
        &self,
        _: &str,
        _: &str,
        _: Option<&str>,
        _: bool,
    ) -> Result<(Vec<HealListItem>, Option<String>, bool)> {
        panic!("the drive count probe must not enumerate objects")
    }
    async fn object_exists(&self, _: &str, _: &str) -> Result<bool> {
        panic!("the drive count probe must not probe objects")
    }
    async fn heal_object(&self, _: &str, _: &str, _: Option<&str>, _: &HealOpts) -> Result<(HealResultItem, Option<Error>)> {
        panic!("the drive count probe must not heal objects")
    }
    async fn heal_bucket(&self, _: &str, _: &HealOpts) -> Result<HealResultItem> {
        panic!("the drive count probe must not heal buckets")
    }
    async fn heal_format(&self, _: bool) -> Result<(HealResultItem, Option<Error>)> {
        panic!("the drive count probe must not heal formats")
    }
    async fn get_disk_for_resume(&self, _: &str) -> Result<DiskStore> {
        panic!("the drive count probe must not open resume disks")
    }
}

fn partial_write(object: &str) -> MrfIntent {
    let mut item = intent("mrf-online-drive-probe", object, 0);
    item.kind = MrfKind::PartialWrite;
    item.version_id = None;
    item
}

// rustfs#9329, rustfs#9586: a committed PUT awaits its durable MRF admission.
// While one partial write is pending, every flush tick counts online drives;
// that count must not hold the admission of the next committed write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn stalled_online_drive_count_does_not_delay_durable_admission() {
    assert_durable_admission_during_probe(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn stalled_set_readiness_does_not_delay_durable_admission() {
    assert_durable_admission_during_probe(true).await;
}

async fn assert_durable_admission_during_probe(stall_readiness: bool) {
    let _env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("mrf_online_drive_probe")
        .build()
        .await;
    let storage = StdArc::new(StalledDriveCountStorage {
        stall_readiness,
        started: tokio::sync::Notify::new(),
        calls: AtomicUsize::new(0),
    });
    let manager = StdArc::new(HealManager::new_without_root_recovery_for_test(storage.clone(), None));
    let (_best_effort, hints) = mpsc::channel(1);
    let (durable, submissions) = mpsc::channel(2);
    let (_lifecycle, commands) = mpsc::channel(1);
    let stop = tokio_util::sync::CancellationToken::new();
    let worker = tokio::spawn(run_mrf_consumer_with_stop(manager, hints, submissions, commands, Some(stop.clone())));

    let source = Uuid::new_v4();
    let submit = |object| {
        let (response, receipt) = tokio::sync::oneshot::channel();
        (
            MrfDurableSubmission {
                intent: partial_write(object),
                source_bucket_incarnation_id: Some(source),
                response,
            },
            receipt,
        )
    };

    let (first, first_receipt) = submit("first");
    durable.send(first).await.expect("enqueue the first committed write");
    tokio::time::timeout(StdDuration::from_secs(3), first_receipt)
        .await
        .expect("first durable admission deadline")
        .expect("consumer receipt")
        .expect("first durable admission");
    tokio::time::timeout(StdDuration::from_secs(3), storage.started.notified())
        .await
        .expect("a flush tick must probe drives while a partial write is pending");

    let (second, second_receipt) = submit("second");
    durable
        .send(second)
        .await
        .expect("enqueue another committed write while the count is stalled");
    let second_result = tokio::time::timeout(StdDuration::from_secs(3), second_receipt).await;
    stop.cancel();
    let joined = tokio::time::timeout(StdDuration::from_secs(3), worker).await;
    second_result
        .expect("a stalled drive probe must not hold durable admission")
        .expect("consumer receipt")
        .expect("second durable admission");
    joined
        .expect("shutdown must cancel the stalled probe")
        .expect("consumer joins");
    assert_eq!(storage.calls.load(Ordering::SeqCst), 1, "only one drive probe can be in flight");
}
