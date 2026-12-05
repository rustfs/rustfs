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

use rustfs_ecstore::api::disk::{
    DiskAPI, DiskOption, DiskStore, Endpoint, PoolMetaNativeInspection, PoolMetaNativeObject, PoolMetaNativeRecoveryRequest,
    PoolMetaNativeRecoveryResponse, RUSTFS_META_BUCKET, new_disk,
};
use rustfs_ecstore::api::rebalance::{RebalStatus, RebalanceInfo, RebalanceMeta, RebalanceStats};
use rustfs_ecstore::api::storage::POOL_META_NAME;
use rustfs_filemeta::{FileInfo, FileInfoOpts, get_file_info};
use std::path::{Path, PathBuf};
use tokio::fs;
use uuid::Uuid;

const XL_META_BACKUP: &str = "xl.meta.bkp";
const TARGET: usize = 5;

async fn inspect(disk: &DiskStore) -> PoolMetaNativeInspection {
    match disk
        .pool_meta_native_recovery(PoolMetaNativeRecoveryRequest::Inspect {
            object: PoolMetaNativeObject::PoolBin,
        })
        .await
        .expect("read disk inventory")
    {
        PoolMetaNativeRecoveryResponse::Inspected(snapshot) => snapshot,
        response => panic!("unexpected inspection response: {response:?}"),
    }
}

async fn inspections(disks: &[DiskStore]) -> Vec<PoolMetaNativeInspection> {
    let mut snapshots = Vec::with_capacity(disks.len());
    for disk in disks {
        snapshots.push(inspect(disk).await);
    }
    snapshots
}

fn file_info(raw: &[u8]) -> FileInfo {
    get_file_info(
        raw,
        RUSTFS_META_BUCKET,
        POOL_META_NAME,
        "",
        FileInfoOpts {
            data: true,
            include_free_versions: false,
            include_part_checksums: true,
        },
    )
    .expect("decode native pool metadata")
}

fn head_path(disk: &Path) -> PathBuf {
    disk.join(RUSTFS_META_BUCKET).join(POOL_META_NAME).join("xl.meta")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unclean_rejoin_restores_same_pool_metadata_generation_only_on_the_missing_disk() {
    assert_unclean_pool_metadata_repair(12).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unclean_rejoin_restores_max_parity_pool_metadata_on_an_odd_set() {
    assert_unclean_pool_metadata_repair(11).await;
}

async fn assert_unclean_pool_metadata_repair(disk_count: usize) {
    let temp = tempfile::tempdir().expect("isolated real-disk fixture");
    let environment = rustfs_test_utils::TestECStoreEnv::builder()
        .base_dir(temp.path())
        .disk_count(disk_count)
        .init_bucket_metadata(false)
        .build()
        .await;
    let store = environment.ecstore;
    let mut disks = Vec::with_capacity(disk_count);
    for (slot, path) in environment.disk_paths.iter().enumerate() {
        let mut endpoint = Endpoint::try_from(path.to_str().unwrap()).expect("local endpoint");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(slot);
        disks.push(
            new_disk(&endpoint, &DiskOption::default())
                .await
                .expect("open formatted test disk"),
        );
    }

    let before = inspections(&disks).await;
    let target = &disks[TARGET];
    let target_head = head_path(&environment.disk_paths[TARGET]);
    let target_dir = target_head.parent().unwrap();
    let original = before[TARGET].current.as_ref().expect("target starts with pool metadata");
    let expected = file_info(original);
    assert_eq!(
        (expected.erasure.data_blocks, expected.erasure.parity_blocks),
        (disk_count.div_ceil(2), disk_count / 2)
    );
    let admitted: Vec<_> = disks
        .iter()
        .zip(&before)
        .map(|(disk, snapshot)| (disk.endpoint().to_string(), snapshot.disk_id))
        .collect();

    assert!(!store.unclean_pool_metadata_needs_repair(0, 0, &admitted).await.unwrap());
    fs::remove_dir_all(target_dir)
        .await
        .expect("withhold only one pool metadata directory");
    assert!(store.unclean_pool_metadata_needs_repair(0, 0, &admitted).await.unwrap());
    assert!(inspect(target).await.current.is_none(), "discovery cannot restore the shard");
    let mut stale = admitted.clone();
    stale[TARGET].1 = Uuid::new_v4();
    assert!(store.repair_unclean_pool_metadata(0, 0, stale).await.is_err());
    assert!(store.repair_unclean_pool_metadata(1, 0, admitted.clone()).await.is_err());
    assert!(inspect(target).await.current.is_none());

    let backup_dir = target_dir.join(Uuid::new_v4().to_string());
    fs::create_dir_all(&backup_dir).await.unwrap();
    let backup_path = backup_dir.join(XL_META_BACKUP);
    fs::write(&backup_path, original).await.unwrap();
    assert!(store.repair_unclean_pool_metadata(0, 0, admitted.clone()).await.is_err());
    assert_eq!(fs::read(&backup_path).await.unwrap(), *original);
    assert!(inspect(target).await.current.is_none());
    fs::remove_dir_all(target_dir).await.unwrap();

    // Leave the in-memory movement state untouched. Admission uses the
    // persisted record under the same fence that guards the shard repair.
    let mut rebalance = RebalanceMeta::new();
    rebalance.id = Uuid::new_v4().to_string();
    rebalance.pool_stats.push(RebalanceStats {
        participating: true,
        info: RebalanceInfo {
            status: RebalStatus::Started,
            ..Default::default()
        },
        ..Default::default()
    });
    rebalance
        .save(store.pools[0].clone())
        .await
        .expect("persist in-flight movement");
    assert!(store.repair_unclean_pool_metadata(0, 0, admitted.clone()).await.is_err());
    assert!(inspect(target).await.current.is_none());
    rebalance.pool_stats[0].info.status = RebalStatus::Completed;
    rebalance
        .save(store.pools[0].clone())
        .await
        .expect("persist terminal movement");

    for attempt in 0..2 {
        store
            .repair_unclean_pool_metadata(0, 0, admitted.clone())
            .await
            .expect("repair the original admitted slot");
        let after = inspections(&disks).await;
        let restored = after[TARGET].current.as_ref().expect("target repair must be durable");
        assert_eq!(file_info(restored), expected, "restore the original committed generation and shard");
        assert_eq!(after[TARGET].disk_id, before[TARGET].disk_id);
        assert!(after[TARGET].backups.is_empty());
        for (slot, snapshot) in before.iter().enumerate().filter(|(slot, _)| *slot != TARGET) {
            assert_eq!(&after[slot], snapshot, "healthy disk {slot} inventory changed");
        }
        if attempt == 0 {
            fs::remove_dir_all(target_dir)
                .await
                .expect("lose the same slot again after successful repair");
        }
    }
    let healthy = inspections(&disks).await;
    store
        .repair_unclean_pool_metadata(0, 0, admitted.clone())
        .await
        .expect("verify a healthy set");
    assert_eq!(inspections(&disks).await, healthy, "a healthy set must receive no writes");

    // Two rejoining nodes can each bring back their local slot independently.
    let second = TARGET + 1;
    fs::remove_dir_all(target_dir).await.unwrap();
    fs::remove_dir_all(head_path(&environment.disk_paths[second]).parent().unwrap())
        .await
        .unwrap();
    store
        .repair_unclean_pool_metadata(0, 0, vec![admitted[TARGET].clone()])
        .await
        .expect("the first owner can repair while the second slot is absent");
    let first_repair = inspections(&disks).await;
    assert_eq!(file_info(first_repair[TARGET].current.as_ref().unwrap()), expected);
    assert_eq!(first_repair[TARGET].disk_id, healthy[TARGET].disk_id);
    assert!(first_repair[TARGET].backups.is_empty());
    assert!(first_repair[second].current.is_none());
    for (slot, snapshot) in healthy
        .iter()
        .enumerate()
        .filter(|(slot, _)| *slot != TARGET && *slot != second)
    {
        assert_eq!(&first_repair[slot], snapshot);
    }
    store
        .repair_unclean_pool_metadata(0, 0, vec![admitted[second].clone()])
        .await
        .expect("the second owner can repair its own slot");
    let second_repair = inspections(&disks).await;
    assert_eq!(
        file_info(second_repair[second].current.as_ref().unwrap()),
        file_info(healthy[second].current.as_ref().unwrap())
    );
    assert_eq!(second_repair[second].disk_id, healthy[second].disk_id);
    assert!(second_repair[second].backups.is_empty());
    for (slot, snapshot) in first_repair.iter().enumerate().filter(|(slot, _)| *slot != second) {
        assert_eq!(&second_repair[slot], snapshot);
    }
}
