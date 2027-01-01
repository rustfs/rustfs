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

//! backlog#920: real-disk e2e suite proving the per-erasure-set DISK-WALK UNION
//! heal enumerator surfaces (and heals) sub-quorum versions that the B5
//! read-quorum enumeration (`list_object_versions`) omits, AND that the
//! data-safety guard (decision 1) regenerates a lost xl.meta for a
//! reconstructable version instead of dangling-DELETING it.
//!
//! These drive the REAL `ECStoreHealStorage` + `ECStore` against real disks.
//! Every test is `#[serial]`; under `cargo nextest` each runs in its own process.

#![recursion_limit = "256"]

use http::HeaderMap;
use rustfs_heal::heal::storage::{
    ECStoreHealStorage, HealListItem, HealObjectOptions as ObjectOptions, HealPutObjReader as PutObjReader, HealStorageAPI,
};
use rustfs_heal_contracts::heal_channel::{HealOpts, HealScanMode};
use serial_test::serial;
use std::{
    future::Future,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use walkdir::WalkDir;

mod storage_api;

use storage_api::integration::{BucketOperations, ECStore, MakeBucketOptions, ObjectIO as _, WriteCompletion};

/// 256 KiB + change: large enough to be stored as non-inline erasure shards, so
/// deleting the `xl.meta` file does NOT delete the data (the `part.*` shards live
/// in a sibling data-dir). This is required to exercise the "meta lost, data
/// present" rescue path — an inline object would lose its data with its xl.meta.
const NON_INLINE_TEST_DATA_SIZE: usize = 256 * 1024 + 137;

const SET_DISK_ID: &str = "pool_0_set_0";
const GRACE_ENV: &str = "RUSTFS_HEAL_DANGLING_DELETE_GRACE_SECS";

fn versioned_test_data(seed: u8) -> Vec<u8> {
    (0..NON_INLINE_TEST_DATA_SIZE)
        .map(|idx| ((idx + seed as usize) % 251) as u8)
        .collect()
}

/// Disable the grace window while the destructive heal decision is evaluated.
async fn with_dangling_grace_disabled<T>(future: impl Future<Output = T>) -> T {
    temp_env::async_with_vars([(GRACE_ENV, Some("0"))], future).await
}

/// Build a real N-disk single-set `ECStore` + `ECStoreHealStorage` via the
/// shared rustfs-test-utils environment (backlog#1153 infra-1).
async fn heal_env_n(n_disks: usize) -> (Vec<PathBuf>, Arc<ECStore>, Arc<ECStoreHealStorage>) {
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("rustfs_heal_b920_test")
        .disk_count(n_disks)
        .build()
        .await;
    let heal_storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
    (env.disk_paths, env.ecstore, heal_storage)
}

async fn create_versioned_bucket(ecstore: &Arc<ECStore>, bucket: &str) {
    (**ecstore)
        .make_bucket(
            bucket,
            &MakeBucketOptions {
                versioning_enabled: true,
                ..Default::default()
            },
        )
        .await
        .expect("failed to create versioned bucket");
}

async fn put_versioned(ecstore: &Arc<ECStore>, bucket: &str, object: &str, data: &[u8]) -> String {
    let mut reader = PutObjReader::from_vec(data.to_vec());
    let opts = ObjectOptions {
        versioned: true,
        // These fixtures inspect or mutate physical shards after PUT returns.
        write_completion: WriteCompletion::TailDrained,
        ..Default::default()
    };
    let info = (**ecstore)
        .put_object(bucket, object, &mut reader, &opts)
        .await
        .expect("versioned put_object failed");
    info.version_id
        .map(|u| u.to_string())
        .expect("versioned put must return a version id")
}

fn object_dir(disk: &Path, bucket: &str, object: &str) -> PathBuf {
    disk.join(bucket).join(object)
}

/// Count `part.*` data-shard files two levels below the object dir.
fn count_part_files(obj_dir: &Path) -> usize {
    if !obj_dir.exists() {
        return 0;
    }
    WalkDir::new(obj_dir)
        .min_depth(2)
        .max_depth(2)
        .into_iter()
        .filter_map(Result::ok)
        .filter(|e| e.file_type().is_file() && e.file_name().to_str().map(|n| n.starts_with("part.")).unwrap_or(false))
        .count()
}

fn xl_meta_path(obj_dir: &Path) -> PathBuf {
    obj_dir.join("xl.meta")
}

/// Delete ONLY the `xl.meta` file for an object on one disk, leaving its `part.*`
/// data shards intact (models a lost-metadata-but-present-data disk).
fn remove_xl_meta_only(disk: &Path, bucket: &str, object: &str) {
    let meta = xl_meta_path(&object_dir(disk, bucket, object));
    assert!(meta.exists(), "xl.meta must exist before removal: {meta:?}");
    std::fs::remove_file(&meta).expect("failed to remove xl.meta");
    // Data dir + part files remain.
    assert!(
        count_part_files(&object_dir(disk, bucket, object)) >= 1,
        "data shards must remain after removing only xl.meta"
    );
}

async fn wait_for_object_copies(disks: &[PathBuf], bucket: &str, object: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if disks.iter().all(|disk| {
                let object_dir = object_dir(disk, bucket, object);
                xl_meta_path(&object_dir).exists() && count_part_files(&object_dir) >= 1
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("PUT rename tails must converge before corrupting the disk fixture");
}

fn deep_heal_opts() -> HealOpts {
    HealOpts {
        recreate: true,
        remove: true,
        scan_mode: HealScanMode::Deep,
        ..Default::default()
    }
}

async fn read_version(ecstore: &Arc<ECStore>, bucket: &str, object: &str, version_id: &str) -> Vec<u8> {
    let opts = ObjectOptions {
        version_id: Some(version_id.to_string()),
        ..Default::default()
    };
    let mut reader = ecstore
        .get_object_reader(bucket, object, None, HeaderMap::new(), &opts)
        .await
        .expect("failed to open version reader");
    let mut buf = Vec::new();
    tokio::io::copy(&mut reader, &mut buf)
        .await
        .expect("failed to read version data");
    buf
}

/// Enumerate every version via the B5 read-quorum listing (walks all pages).
async fn enumerate_b5(heal_storage: &Arc<ECStoreHealStorage>, bucket: &str) -> Vec<HealListItem> {
    let mut items = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let (page, next, truncated) = heal_storage
            .list_objects_for_heal_page(bucket, "", token.as_deref(), false)
            .await
            .expect("b5 list page failed");
        items.extend(page);
        if !truncated {
            break;
        }
        token = next;
        if token.is_none() {
            break;
        }
    }
    items
}

/// Enumerate every version via the disk-walk UNION enumerator (walks all pages).
async fn enumerate_disk_walk(heal_storage: &Arc<ECStoreHealStorage>, bucket: &str) -> Vec<HealListItem> {
    let mut items = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let (page, next, truncated) = heal_storage
            .list_versions_for_heal_page_disk_walk(SET_DISK_ID, bucket, "", token.as_deref(), false, false)
            .await
            .expect("disk-walk list page failed");
        items.extend(page);
        if !truncated {
            break;
        }
        token = next;
        if token.is_none() {
            break;
        }
    }
    items
}

mod serial_tests {
    use super::*;

    /// The enumeration gap: a version surviving on only 1/4 disks (below the
    /// read-quorum of 2) is OMITTED by the B5 `list_object_versions` enumeration
    /// but INCLUDED by the disk-walk union enumerator.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn disk_walk_page_enumerates_subquorum_version_omitted_by_list_object_versions() {
        let (disk_paths, ecstore, heal_storage) = heal_env_n(4).await;
        let bucket = "b920-enum-gap";
        let object = "obj.bin";
        create_versioned_bucket(&ecstore, bucket).await;

        let v1 = put_versioned(&ecstore, bucket, object, &versioned_test_data(1)).await;
        wait_for_object_copies(&disk_paths, bucket, object).await;

        // Wipe the object entirely on disks 1..4, leaving it on ONLY disk[0]
        // (1/4 disks < read-quorum 2). effective listing_quorum for 4 drives is
        // drives/2 = 2, so B5 cannot surface a 1-of-4 version.
        for disk in &disk_paths[1..] {
            let dir = object_dir(disk, bucket, object);
            std::fs::remove_dir_all(&dir).expect("wipe object dir");
        }
        assert!(xl_meta_path(&object_dir(&disk_paths[0], bucket, object)).exists());

        let b5 = enumerate_b5(&heal_storage, bucket).await;
        assert!(
            !b5.iter().any(|it| it.version_id.as_deref() == Some(v1.as_str())),
            "B5 read-quorum enumeration MUST omit the 1-of-4 sub-quorum version, got {b5:?}"
        );

        let walk = enumerate_disk_walk(&heal_storage, bucket).await;
        assert!(
            walk.iter()
                .any(|it| it.name == object && it.version_id.as_deref() == Some(v1.as_str())),
            "disk-walk union enumeration MUST include the 1-of-4 sub-quorum version, got {walk:?}"
        );
    }

    /// DECISION 1 PIN (highest risk): xl.meta deleted on > parity disks while the
    /// data shards remain. A Deep heal (grace disabled) must REGENERATE the lost
    /// xl.meta and read back byte-identical — NOT dangling-delete the version.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn union_meta_lost_data_present_is_repaired_not_destroyed() {
        let (disk_paths, ecstore, heal_storage) = heal_env_n(8).await;
        let bucket = "b920-meta-lost";
        let object = "obj.bin";
        create_versioned_bucket(&ecstore, bucket).await;

        let data_v1 = versioned_test_data(7);
        let v1 = put_versioned(&ecstore, bucket, object, &data_v1).await;
        wait_for_object_copies(&disk_paths, bucket, object).await;

        // EC4+4: parity = 4. Delete ONLY xl.meta on 5 disks (> parity), leaving the
        // data shards on all 8. Meta quorum (4) is now unreachable (3 metas), which
        // WITHOUT the guard drives delete_if_dangling -> destruction (grace=0).
        for disk in &disk_paths[0..5] {
            remove_xl_meta_only(disk, bucket, object);
            assert!(!xl_meta_path(&object_dir(disk, bucket, object)).exists());
        }

        // Heal the version through the real heal storage (Deep).
        let (_result, error) =
            with_dangling_grace_disabled(heal_storage.heal_object(bucket, object, Some(&v1), &deep_heal_opts()))
                .await
                .expect("heal_object call must not itself error");
        assert!(
            error.is_none(),
            "recoverable version must heal without error (must NOT be dangling-deleted): {error:?}"
        );

        // xl.meta physically regenerated on the 5 meta-wiped disks.
        for disk in &disk_paths[0..5] {
            assert!(
                xl_meta_path(&object_dir(disk, bucket, object)).exists(),
                "xl.meta must be regenerated on the meta-wiped disk {disk:?}"
            );
        }

        // The version is still present (NOT deleted) and reads back byte-identical.
        assert_eq!(
            read_version(&ecstore, bucket, object, &v1).await,
            data_v1,
            "rescued version must read back byte-identical"
        );
    }

    /// Torn minority: a version whose DATA physically survives on FEWER than
    /// data_blocks disks is genuinely unrecoverable. With grace disabled it must
    /// still be dangling-deleted (the delete path is LIVE and the guard is
    /// discriminating — it does not resurrect torn writes).
    #[serial]
    #[test]
    fn deep_heal_torn_minority_is_dangling_deleted_with_grace_zero() {
        std::thread::Builder::new()
            .name("deep-heal-torn-minority".to_string())
            .stack_size(32 * 1024 * 1024)
            .spawn(|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("deep heal torn-minority test runtime should build");

                runtime.block_on(deep_heal_torn_minority_is_dangling_deleted_with_grace_zero_inner());
            })
            .expect("deep heal torn-minority test thread should spawn")
            .join()
            .expect("deep heal torn-minority test thread should finish");
    }

    async fn deep_heal_torn_minority_is_dangling_deleted_with_grace_zero_inner() {
        let (disk_paths, ecstore, heal_storage) = heal_env_n(4).await;
        let bucket = "b920-torn";
        let object = "obj.bin";
        create_versioned_bucket(&ecstore, bucket).await;

        let v1 = put_versioned(&ecstore, bucket, object, &versioned_test_data(3)).await;
        wait_for_object_copies(&disk_paths, bucket, object).await;

        // EC2+2 (4 drives, parity 2, data_blocks 2). Wipe the object ENTIRELY
        // (meta + data) on 3 of 4 disks, leaving it on only 1 (< data_blocks 2):
        // genuinely unrecoverable => dangling delete after (zero) grace.
        for disk in &disk_paths[1..] {
            std::fs::remove_dir_all(object_dir(disk, bucket, object)).expect("wipe object dir");
        }
        // The surviving minority copy IS present before heal (so the delete below
        // is a real destructive action, not a no-op).
        assert_eq!(count_part_files(&object_dir(&disk_paths[0], bucket, object)), 1);

        let (_result, error) =
            with_dangling_grace_disabled(heal_storage.heal_object(bucket, object, Some(&v1), &deep_heal_opts()))
                .await
                .expect("heal_object call must not itself error");
        // Successful cleanup is a successful heal outcome. The on-disk checks
        // below prove that the torn version was deleted rather than healed.
        assert!(error.is_none(), "successful torn-version cleanup must not report a heal error");
        // Destructive-path PROOF: the stale minority copy on disk0 was purged by
        // the dangling delete (the guard correctly did NOT rescue a torn write).
        assert_eq!(
            count_part_files(&object_dir(&disk_paths[0], bucket, object)),
            0,
            "torn-write dangling delete must purge the surviving minority shard on disk0"
        );
        // And the wiped disks are not resurrected.
        for disk in &disk_paths[1..] {
            assert_eq!(
                count_part_files(&object_dir(disk, bucket, object)),
                0,
                "torn-write heal must not resurrect data on the wiped disk {disk:?}"
            );
        }
    }

    /// A version present on exactly data_blocks=4 disks (< listing_quorum) yet
    /// EC-reconstructable: after Deep heal the part.* + xl.meta are physically
    /// restored on the 4 wiped disks and the data reads back byte-identical. B5
    /// omits it; the disk-walk enumerates it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn deep_heal_restores_subquorum_but_reconstructable_version_wider_set() {
        let (disk_paths, ecstore, heal_storage) = heal_env_n(8).await;
        let bucket = "b920-reconstruct";
        let object = "obj.bin";
        create_versioned_bucket(&ecstore, bucket).await;

        let data_v1 = versioned_test_data(9);
        let v1 = put_versioned(&ecstore, bucket, object, &data_v1).await;
        wait_for_object_copies(&disk_paths, bucket, object).await;

        // EC4+4: wipe the object ENTIRELY on 4 disks, leaving full copies on the
        // other 4 (== data_blocks). Meta quorum (4) still holds, so this heals via
        // the normal reconstruction path once enumerated by the disk walk.
        for disk in &disk_paths[0..4] {
            std::fs::remove_dir_all(object_dir(disk, bucket, object)).expect("wipe object dir");
            assert_eq!(count_part_files(&object_dir(disk, bucket, object)), 0);
        }

        // The disk-walk enumerates it (union view).
        let walk = enumerate_disk_walk(&heal_storage, bucket).await;
        assert!(
            walk.iter().any(|it| it.version_id.as_deref() == Some(v1.as_str())),
            "disk-walk must enumerate the reconstructable sub-quorum version"
        );

        let (_result, error) =
            with_dangling_grace_disabled(heal_storage.heal_object(bucket, object, Some(&v1), &deep_heal_opts()))
                .await
                .expect("heal_object call must not itself error");
        assert!(error.is_none(), "reconstructable version must heal cleanly: {error:?}");

        // part.* + xl.meta physically restored on the 4 wiped disks.
        for disk in &disk_paths[0..4] {
            assert!(
                xl_meta_path(&object_dir(disk, bucket, object)).exists(),
                "xl.meta restored on wiped disk {disk:?}"
            );
            assert_eq!(
                count_part_files(&object_dir(disk, bucket, object)),
                1,
                "data shard restored on wiped disk {disk:?}"
            );
        }
        assert_eq!(
            read_version(&ecstore, bucket, object, &v1).await,
            data_v1,
            "reconstructed version must read back byte-identical"
        );
    }

    /// The bounded disk-walk paginates across a multi-object bucket with
    /// batch_objects=2, healing every version exactly once with a monotonic,
    /// `dw1:`-tagged resume cursor and no anti-loop trip on the de-overlapped tail.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn disk_walk_multipage_resume_heals_each_version_once() {
        let (_disk_paths, ecstore, _heal_storage) = heal_env_n(4).await;
        let bucket = "b920-multipage";
        create_versioned_bucket(&ecstore, bucket).await;

        // 5 objects, 1 version each.
        let mut expected: Vec<(String, String)> = Vec::new();
        for i in 0..5u8 {
            let object = format!("obj-{i}.bin");
            let v = put_versioned(&ecstore, bucket, &object, &versioned_test_data(i + 20)).await;
            expected.push((object, v));
        }

        // Page the raw ecstore disk-walk directly with an explicit small bound so
        // pagination is actually exercised (the storage-API wrapper uses a large
        // batch that would not split this fixture).
        let mut seen: Vec<(String, Option<String>)> = Vec::new();
        let mut forward: Option<String> = None;
        let mut pages = 0usize;
        loop {
            let (versions, next_forward, truncated) = ecstore
                .heal_walk_versions_page(0, 0, bucket, "", forward.as_deref(), 2, 100_000, false, false)
                .await
                .expect("heal_walk_versions_page failed");
            pages += 1;
            for v in &versions {
                seen.push((v.name.clone(), v.version_id.clone()));
            }
            if !truncated {
                break;
            }
            let nf = next_forward.expect("truncated page must carry a next_forward");
            // Cursor must strictly advance (monotonic) to avoid loops.
            if let Some(prev) = &forward {
                assert!(&nf > prev, "resume cursor must advance monotonically: {prev} -> {nf}");
            }
            forward = Some(nf);
            assert!(pages < 20, "pagination must terminate");
        }
        assert!(pages >= 2, "batch_objects=2 over 5 objects must span multiple pages, pages={pages}");

        // Every version enumerated EXACTLY once (no drops, no duplicates from the
        // inclusive-forward de-overlap).
        assert_eq!(seen.len(), expected.len(), "each version must appear exactly once: {seen:?}");
        for (object, v) in &expected {
            let hits = seen
                .iter()
                .filter(|(n, vid)| n == object && vid.as_deref() == Some(v.as_str()))
                .count();
            assert_eq!(hits, 1, "version {object}/{v} must be enumerated exactly once, got {hits}");
        }
    }

    /// A disk that lost this object (its shard is gone) during the walk must not
    /// cause a dangling delete: the union still enumerates the version from the
    /// remaining disks (min_disks=1), and the still-quorum-present object heals
    /// cleanly and reads back byte-identical (grace disabled).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn offline_disk_during_walk_does_not_dangling_delete() {
        let (disk_paths, ecstore, heal_storage) = heal_env_n(4).await;
        let bucket = "b920-offline";
        let object = "obj.bin";
        create_versioned_bucket(&ecstore, bucket).await;

        let data_v1 = versioned_test_data(11);
        let v1 = put_versioned(&ecstore, bucket, object, &data_v1).await;
        wait_for_object_copies(&disk_paths, bucket, object).await;

        // Drop the object entirely on ONE disk (its shard + meta gone), leaving it
        // on 3/4 (>= data_blocks 2). The union must still enumerate it.
        std::fs::remove_dir_all(object_dir(&disk_paths[3], bucket, object)).expect("wipe object on disk3");

        let walk = enumerate_disk_walk(&heal_storage, bucket).await;
        assert!(
            walk.iter().any(|it| it.version_id.as_deref() == Some(v1.as_str())),
            "a disk missing this object must not drop the version from the union, got {walk:?}"
        );

        // Healing must NOT dangling-delete: the object is present on 3/4 (quorum).
        // (Normal scan: the disk-walk enumerator gates on Deep OR AutoHeal, but the
        // per-version repair itself is scan-mode agnostic — this pins that a
        // missing-shard disk is reconstructed, not dangling-deleted.)
        let normal_opts = HealOpts {
            recreate: true,
            remove: false,
            ..Default::default()
        };
        let (_result, error) = with_dangling_grace_disabled(heal_storage.heal_object(bucket, object, Some(&v1), &normal_opts))
            .await
            .expect("heal_object call must not itself error");
        assert!(error.is_none(), "quorum-present object must not be destroyed: {error:?}");
        assert!(
            xl_meta_path(&object_dir(&disk_paths[3], bucket, object)).exists(),
            "the missing shard's xl.meta must be restored on disk3"
        );
        assert_eq!(
            read_version(&ecstore, bucket, object, &v1).await,
            data_v1,
            "version must remain byte-identical after heal"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn deep_heal_keeps_present_ec2_plus_2_shards_healthy() {
        let (disk_paths, ecstore, heal_storage) = heal_env_n(4).await;
        let bucket = "b1044-deep-verify";
        let object = "obj.bin";
        create_versioned_bucket(&ecstore, bucket).await;

        let data_v1 = versioned_test_data(12);
        let v1 = put_versioned(&ecstore, bucket, object, &data_v1).await;
        wait_for_object_copies(&disk_paths, bucket, object).await;

        std::fs::remove_dir_all(object_dir(&disk_paths[3], bucket, object)).expect("wipe object on disk3");
        for disk in &disk_paths[..3] {
            assert_eq!(count_part_files(&object_dir(disk, bucket, object)), 1, "intact shard must remain present");
        }

        let (_result, error) =
            with_dangling_grace_disabled(heal_storage.heal_object(bucket, object, Some(&v1), &deep_heal_opts()))
                .await
                .expect("deep heal_object call must not itself error");
        assert!(error.is_none(), "Deep heal must retain the three intact EC2+2 shards: {error:?}");

        assert!(
            xl_meta_path(&object_dir(&disk_paths[3], bucket, object)).exists(),
            "Deep heal must restore xl.meta on the missing disk"
        );
        assert_eq!(
            count_part_files(&object_dir(&disk_paths[3], bucket, object)),
            1,
            "Deep heal must restore the missing shard"
        );
        assert_eq!(
            read_version(&ecstore, bucket, object, &v1).await,
            data_v1,
            "Deep-healed EC2+2 object must remain byte-identical"
        );
    }
}

mod absence_receipt_regressions {
    use super::*;
    use rustfs_heal::heal::outcome::{HealDeferredReason, HealObjectDisposition};
    use rustfs_heal::heal::{HealOptions, HealPriority, HealRequest, HealTask, HealType};
    use rustfs_heal_contracts::heal_channel::HealRequestSource;
    use storage_api::integration::{DiskAPI as _, DiskSetSelector, ObjectOperations as _, ReadOptions, StorageAdminApi as _};

    const OBJECT: &str = "history.txt";
    const CURRENT: &[u8] = b"retained-current-version";

    async fn stale_history(bucket: &str) -> (Vec<PathBuf>, Arc<ECStore>, Arc<ECStoreHealStorage>, String, String) {
        let (paths, store, storage) = heal_env_n(16).await;
        create_versioned_bucket(&store, bucket).await;
        let old = put_versioned(&store, bucket, OBJECT, b"stale-historical-version").await;
        let current = put_versioned(&store, bucket, OBJECT, CURRENT).await;
        let target = xl_meta_path(&object_dir(&paths[0], bucket, OBJECT));
        let stale = std::fs::read(&target).expect("capture both versions before the historical delete");
        store
            .delete_object(
                bucket,
                OBJECT,
                ObjectOptions {
                    version_id: Some(old.clone()),
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("delete the exact historical version on every disk");
        std::fs::write(&target, stale).expect("rejoin one disk retaining the deleted version");
        let inventory = store
            .disk_set_inventory(DiskSetSelector::new(0, 0))
            .await
            .expect("inspect actual disk inventory");
        for (index, disk) in inventory.iter().enumerate() {
            let old_meta = disk
                .as_ref()
                .expect("fixture disks must be online")
                .read_version("", bucket, OBJECT, &old, &ReadOptions::default())
                .await;
            assert_eq!(old_meta.is_ok(), index == 0, "only the selected stale disk must retain the old version");
        }
        (paths, store, storage, old, current)
    }

    fn request(bucket: &str, old: &str) -> HealRequest {
        HealRequest::new(
            HealType::Object {
                bucket: bucket.to_owned(),
                object: OBJECT.to_owned(),
                version_id: Some(old.to_owned()),
            },
            HealOptions {
                remove_corrupted: true,
                scan_mode: HealScanMode::Deep,
                pool_index: Some(0),
                set_index: Some(0),
                ..Default::default()
            },
            HealPriority::Normal,
        )
    }

    async fn assert_versions(store: &Arc<ECStore>, bucket: &str, old: &str, current: &str) {
        let inventory = store
            .disk_set_inventory(DiskSetSelector::new(0, 0))
            .await
            .expect("inspect post-heal disks");
        for disk in inventory.iter().flatten() {
            assert!(
                disk.read_version("", bucket, OBJECT, old, &ReadOptions::default())
                    .await
                    .is_err_and(|error| matches!(
                        error,
                        storage_api::integration::DiskError::FileNotFound
                            | storage_api::integration::DiskError::FileVersionNotFound
                    )),
                "the exact old version must be absent on each physical disk"
            );
            let retained = disk
                .read_version("", bucket, OBJECT, current, &ReadOptions::default())
                .await
                .expect("cleanup must retain the current version on every physical disk");
            assert_eq!(retained.version_id.map(|id| id.to_string()).as_deref(), Some(current));
            assert_eq!(
                (retained.erasure.data_blocks, retained.erasure.parity_blocks),
                (12, 4),
                "C06 fixture must exercise the production EC12+4 geometry"
            );
        }
        assert_eq!(read_version(store, bucket, OBJECT, current).await, CURRENT);
    }

    #[serial]
    #[test]
    fn historical_absence_receipt_repairs_and_replays() {
        std::thread::Builder::new()
            .name("absence-receipt-replay".to_string())
            .stack_size(32 * 1024 * 1024)
            .spawn(|| {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(4)
                    .thread_stack_size(32 * 1024 * 1024)
                    .enable_all()
                    .build()
                    .expect("absence receipt replay test runtime should build");

                runtime.block_on(historical_absence_receipt_repairs_and_replays_inner());
            })
            .expect("absence receipt replay test thread should spawn")
            .join()
            .expect("absence receipt replay test thread should finish");
    }

    async fn historical_absence_receipt_repairs_and_replays_inner() {
        let bucket = "absence-receipt-replay";
        let (_paths, store, storage, old, current) = stale_history(bucket).await;
        let opts = HealOpts {
            pool: Some(0),
            set: Some(0),
            ..deep_heal_opts()
        };
        let result = with_dangling_grace_disabled(storage.heal_object_with_receipt(bucket, OBJECT, Some(&old), &opts))
            .await
            .expect("historical cleanup should complete");
        assert!(result.error.is_none(), "cleanup failed: {:?}", result.error);
        let receipt = result
            .receipt
            .expect("committed cleanup must produce a receipt without all drives being OK");
        assert_eq!(receipt.disposition, HealObjectDisposition::Repaired);
        assert_eq!(receipt.identity.bucket, bucket);
        assert_eq!(receipt.identity.object, OBJECT);
        assert_eq!(receipt.identity.version_id.as_deref(), Some(old.as_str()));
        assert_eq!((receipt.identity.pool_index, receipt.identity.set_index), (Some(0), Some(0)));
        assert_eq!(
            receipt.identity.bucket_incarnation_id,
            Some(store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity"))
        );
        assert!(result.item.after.drives.iter().all(|drive| drive.state == "missing"));
        assert_versions(&store, bucket, &old, &current).await;

        // Reconstruct the task and storage facade as after a lost response or
        // task restart. The on-disk absence supplies a new exact no-op proof.
        let restarted = Arc::new(ECStoreHealStorage::new(store.clone()));
        let task = HealTask::from_request(request(bucket, &old), restarted);
        task.execute().await.expect("replayed exact-version heal should complete");
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.counters.processed, 1);
        assert_eq!(outcome.counters.unchanged, 1);
        assert_eq!(outcome.counters.healed, 0);
        assert_eq!(outcome.counters.unknown, 0);
        assert_eq!(outcome.counters.failed, 0);
        assert_eq!(outcome.objects.len(), 1);
        assert_eq!(outcome.objects[0].disposition, HealObjectDisposition::AuthoritativelyAbsent);
        assert_versions(&store, bucket, &old, &current).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn unversioned_missing_object_produces_fenced_absence_receipt() {
        let bucket = "absence-receipt-unversioned";
        let object = "deleted.bin";
        let (_paths, store, storage) = heal_env_n(16).await;
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create unversioned bucket");
        let incarnation = storage
            .admit_bucket_incarnation(bucket)
            .await
            .expect("admit bucket incarnation for the durable proof");

        let result = storage
            .heal_mrf_object_at_incarnation(
                bucket,
                object,
                None,
                incarnation,
                &HealOpts {
                    pool: Some(0),
                    set: Some(0),
                    ..deep_heal_opts()
                },
            )
            .await
            .expect("fenced absence probe should return a storage result");
        assert!(
            result.error.is_none(),
            "complete unversioned absence must not remain an error: {:?}",
            result.error
        );
        let receipt = result.receipt.expect("complete unversioned absence needs a receipt");
        assert_eq!(receipt.disposition, HealObjectDisposition::AuthoritativelyAbsent);
        assert_eq!(receipt.identity.bucket, bucket);
        assert_eq!(receipt.identity.object, object);
        assert!(receipt.identity.version_id.is_none());
        assert_eq!((receipt.identity.pool_index, receipt.identity.set_index), (Some(0), Some(0)));
        assert_eq!(receipt.identity.bucket_incarnation_id, Some(incarnation));
    }

    #[test]
    #[serial]
    fn historical_absence_receipt_bucket_outcome_matches_c06() {
        run_historical_absence_receipt_bucket_outcome(HealRequestSource::Internal);
    }

    #[test]
    #[serial]
    fn historical_absence_receipt_bucket_at_incarnation_matches_c06() {
        run_historical_absence_receipt_bucket_outcome(HealRequestSource::Admin);
    }

    fn run_historical_absence_receipt_bucket_outcome(source: HealRequestSource) {
        // The real ECStore initialization and bucket traversal need the debug
        // server's stack budget, which exceeds libtest's default on Linux.
        const STACK_SIZE: usize = 8 * 1024 * 1024;
        std::thread::Builder::new()
            .name("absence-receipt-c06".to_owned())
            .stack_size(STACK_SIZE)
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(4)
                    .thread_stack_size(STACK_SIZE)
                    .enable_all()
                    .build()
                    .expect("C06 test runtime should build");

                runtime.block_on(historical_absence_receipt_bucket_outcome_matches_c06_inner(source));
            })
            .expect("C06 test thread should spawn")
            .join()
            .expect("C06 test thread should finish");
    }

    async fn historical_absence_receipt_bucket_outcome_matches_c06_inner(source: HealRequestSource) {
        let bucket = "absence-receipt-c06";
        let (_paths, store, storage, old, current) = stale_history(bucket).await;
        put_versioned(&store, bucket, "healthy.txt", b"already healthy").await;
        let mut request = HealRequest::new(
            HealType::Bucket {
                bucket: bucket.to_owned(),
            },
            HealOptions {
                recursive: true,
                remove_corrupted: true,
                scan_mode: HealScanMode::Deep,
                ..Default::default()
            },
            HealPriority::Normal,
        );
        request.source = source;
        if source == HealRequestSource::Admin {
            request.bucket_incarnation_id = Some(storage.admit_bucket_incarnation(bucket).await.expect("admin admission"));
        }
        let expected = request.bucket_incarnation_id;
        let task = HealTask::from_request(request, storage.clone());
        with_dangling_grace_disabled(task.execute())
            .await
            .expect("C06 bucket traversal should complete");
        let outcome = task.get_outcome().await;
        assert_eq!(
            outcome.counters.processed, 3,
            "bucket traversal must process each fixture version once: {outcome:?}"
        );
        assert_eq!(outcome.counters.healed, 1, "completed cleanup must be repaired: {outcome:?}");
        // Exact historical absence has its own proof. The two live legacy
        // versions remain readable but carry no independent payload receipt.
        assert_eq!(outcome.counters.unchanged, 0);
        assert_eq!(outcome.counters.unknown, 2);
        assert_eq!(outcome.counters.failed, 0);
        assert_eq!(outcome.counters.skipped, 2);
        assert_versions(&store, bucket, &old, &current).await;

        if let Some(expected) = expected {
            let replay = storage
                .heal_object_at_incarnation(bucket, OBJECT, Some(&old), expected, &deep_heal_opts())
                .await
                .expect("bound replay should retain the exact-version absence proof");
            assert!(replay.error.is_none(), "bound replay failed: {:?}", replay.error);
            let receipt = replay.receipt.expect("already absent history needs a receipt");
            assert_eq!(receipt.disposition, HealObjectDisposition::AuthoritativelyAbsent);
            assert_eq!(receipt.identity.bucket_incarnation_id, Some(expected));
            assert_eq!(receipt.identity.version_id.as_deref(), Some(old.as_str()));
            assert_versions(&store, bucket, &old, &current).await;
        }
    }

    #[test]
    #[serial]
    fn historical_absence_receipt_grace_and_dry_run_preserve_version() {
        // Match the debug server's stack budget for composed real-storage heal futures.
        const STACK_SIZE: usize = 8 * 1024 * 1024;
        std::thread::Builder::new()
            .name("absence-receipt-grace".to_owned())
            .stack_size(STACK_SIZE)
            .spawn(|| {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(4)
                    .thread_stack_size(STACK_SIZE)
                    .enable_all()
                    .build()
                    .expect("grace test runtime should build");
                runtime.block_on(historical_absence_receipt_grace_and_dry_run_preserve_version_inner());
            })
            .expect("grace test thread should spawn")
            .join()
            .expect("grace test thread should finish");
    }

    async fn historical_absence_receipt_grace_and_dry_run_preserve_version_inner() {
        let bucket = "absence-receipt-grace";
        let (paths, _store, storage, old, _current) = stale_history(bucket).await;
        let target = xl_meta_path(&object_dir(&paths[0], bucket, OBJECT));
        let before = std::fs::read(&target).expect("read pre-heal stale metadata");
        let result = with_dangling_grace_disabled(storage.heal_object_with_receipt(
            bucket,
            OBJECT,
            Some(&old),
            &HealOpts {
                dry_run: true,
                ..deep_heal_opts()
            },
        ))
        .await
        .expect("dry run should return a result");
        assert!(result.receipt.is_none(), "dry run cannot issue a cleanup receipt");
        assert_eq!(std::fs::read(&target).expect("read dry-run metadata"), before);

        let task = HealTask::from_request(request(bucket, &old), storage);
        temp_env::async_with_vars([(GRACE_ENV, Some("3600"))], task.execute())
            .await
            .expect("grace should defer without failing execution");
        let outcome = task.get_outcome().await;
        assert_eq!(outcome.counters.processed, 1);
        assert_eq!(outcome.counters.healed, 0);
        assert_eq!(outcome.counters.unknown, 0);
        assert!(
            matches!(outcome.objects[0].disposition, HealObjectDisposition::Deferred {
            reason: HealDeferredReason::DanglingDeleteGrace, retry_not_before: Some(due),
        } if due > std::time::SystemTime::now()),
            "grace must expose its retry deadline: {:?}",
            outcome.objects
        );
        assert_eq!(std::fs::read(&target).expect("read grace-protected metadata"), before);
    }
}
