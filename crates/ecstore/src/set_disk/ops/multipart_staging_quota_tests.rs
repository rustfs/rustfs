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
use crate::bucket::quota::BucketQuota;
use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
use serial_test::serial;

async fn setup_quota_store_and_bucket(limit: Option<u64>) -> (Vec<tempfile::TempDir>, Arc<crate::store::ECStore>, String) {
    let (dirs, store) = crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks().await;
    crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let bucket = format!("mpu-staging-quota-{}", Uuid::new_v4().simple());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket for staging quota test");
    if let Some(limit) = limit {
        let quota = BucketQuota::new(Some(limit));
        let payload = quota.marshal_msg().expect("serialize hard quota");
        store
            .update_bucket_metadata_config(&bucket, rustfs_config::QUOTA_CONFIG_FILE, payload)
            .await
            .expect("persist hard quota config");
        crate::bucket::quota::reservation::initialize_quota_ledger_for_test(store.clone(), &bucket)
            .await
            .expect("initialize durable quota ledger");
    }
    (dirs, store, bucket)
}

#[tokio::test]
#[serial]
async fn hard_quota_bounds_staged_parts_across_uploads_overwrites_abort_complete_and_restart() {
    const QUOTA: u64 = 4096;
    let (_dirs, store, bucket) = setup_quota_store_and_bucket(Some(QUOTA)).await;

    let upload_a = store
        .new_multipart_upload(&bucket, "obj-a", &ObjectOptions::default())
        .await
        .expect("create upload A");
    let upload_b = store
        .new_multipart_upload(&bucket, "obj-b", &ObjectOptions::default())
        .await
        .expect("create upload B");

    // A single part larger than the hard quota must be rejected before staging.
    let mut oversize_reader = PutObjReader::from_vec(vec![0x11; 4097]);
    let oversize_err = store
        .put_object_part(&bucket, "obj-a", &upload_a.upload_id, 1, &mut oversize_reader, &ObjectOptions::default())
        .await
        .expect_err("single part exceeding hard quota must be rejected");
    assert!(
        matches!(oversize_err, StorageError::QuotaExceeded { limit: QUOTA, .. }),
        "{oversize_err:?}"
    );

    // Stage 3072 bytes on upload A and 1024 bytes on upload B (exact quota = 4096).
    let mut reader_a1 = PutObjReader::from_vec(vec![0x22; 3072]);
    let part_a1 = store
        .put_object_part(&bucket, "obj-a", &upload_a.upload_id, 1, &mut reader_a1, &ObjectOptions::default())
        .await
        .expect("3072 bytes should fit within 4096 staging quota");
    let mut reader_b1 = PutObjReader::from_vec(vec![0x33; 1024]);
    let _part_b1 = store
        .put_object_part(&bucket, "obj-b", &upload_b.upload_id, 1, &mut reader_b1, &ObjectOptions::default())
        .await
        .expect("cumulative 4096 bytes across uploads should fit");

    // Any additional byte on either upload must now fail with QuotaExceeded.
    let mut extra_a = PutObjReader::from_vec(vec![0x44; 1]);
    let err_a = store
        .put_object_part(&bucket, "obj-a", &upload_a.upload_id, 2, &mut extra_a, &ObjectOptions::default())
        .await
        .expect_err("second part exceeding cumulative staging quota must fail");
    assert!(matches!(err_a, StorageError::QuotaExceeded { limit: QUOTA, .. }), "{err_a:?}");

    let mut extra_b = PutObjReader::from_vec(vec![0x45; 1]);
    let err_b = store
        .put_object_part(&bucket, "obj-b", &upload_b.upload_id, 2, &mut extra_b, &ObjectOptions::default())
        .await
        .expect_err("second upload sharing bucket must fail when staging quota is exhausted");
    assert!(matches!(err_b, StorageError::QuotaExceeded { limit: QUOTA, .. }), "{err_b:?}");

    // Re-uploading the same part number with the same size must succeed, and shrinking frees space.
    let mut retry_b1 = PutObjReader::from_vec(vec![0x34; 1024]);
    store
        .put_object_part(&bucket, "obj-b", &upload_b.upload_id, 1, &mut retry_b1, &ObjectOptions::default())
        .await
        .expect("same-size part retry must succeed at staging limit");
    let mut grow_b1 = PutObjReader::from_vec(vec![0x35; 1025]);
    let grow_err = store
        .put_object_part(&bucket, "obj-b", &upload_b.upload_id, 1, &mut grow_b1, &ObjectOptions::default())
        .await
        .expect_err("growing a part beyond the staging limit must fail");
    assert!(matches!(grow_err, StorageError::QuotaExceeded { limit: QUOTA, .. }), "{grow_err:?}");

    let mut shrink_b1 = PutObjReader::from_vec(vec![0x36; 512]);
    let part_b1 = store
        .put_object_part(&bucket, "obj-b", &upload_b.upload_id, 1, &mut shrink_b1, &ObjectOptions::default())
        .await
        .expect("shrinking an existing part must succeed");
    let mut part_b2_reader = PutObjReader::from_vec(vec![0x37; 512]);
    let part_b2 = store
        .put_object_part(&bucket, "obj-b", &upload_b.upload_id, 2, &mut part_b2_reader, &ObjectOptions::default())
        .await
        .expect("bytes freed by shrinking part 1 must be reusable");

    // Simulate a node restart by clearing the in-memory budget; disk bootstrap must still enforce quota.
    reset_bucket_staging_budget_for_test(&store.ctx, &bucket);
    let mut post_restart = PutObjReader::from_vec(vec![0x46; 1]);
    let post_restart_err = store
        .put_object_part(&bucket, "obj-a", &upload_a.upload_id, 2, &mut post_restart, &ObjectOptions::default())
        .await
        .expect_err("cold staging budget must reconcile existing staged parts from disk");
    assert!(
        matches!(post_restart_err, StorageError::QuotaExceeded { limit: QUOTA, .. }),
        "{post_restart_err:?}"
    );

    // Aborting upload A releases its 3072 staged bytes immediately.
    store
        .abort_multipart_upload(&bucket, "obj-a", &upload_a.upload_id, &ObjectOptions::default())
        .await
        .expect("abort upload A");
    let mut reader_b3 = PutObjReader::from_vec(vec![0x38; 3072]);
    let part_b3 = store
        .put_object_part(&bucket, "obj-b", &upload_b.upload_id, 3, &mut reader_b3, &ObjectOptions::default())
        .await
        .expect("aborted upload bytes must be released for subsequent uploads");

    // Completing upload B releases its staged bytes so another upload of size QUOTA can be staged.
    // Use a single-part upload for completion below the 5 MiB S3 multi-part minimum.
    store
        .abort_multipart_upload(&bucket, "obj-b", &upload_b.upload_id, &ObjectOptions::default())
        .await
        .expect("abort upload B");
    let _ = (part_a1, part_b1, part_b2, part_b3);

    let upload_c = store
        .new_multipart_upload(&bucket, "obj-c", &ObjectOptions::default())
        .await
        .expect("create upload C");
    let mut reader_c1 = PutObjReader::from_vec(vec![0x55; 2048]);
    let part_c1 = store
        .put_object_part(&bucket, "obj-c", &upload_c.upload_id, 1, &mut reader_c1, &ObjectOptions::default())
        .await
        .expect("stage upload C");
    store
        .clone()
        .complete_multipart_upload(
            &bucket,
            "obj-c",
            &upload_c.upload_id,
            vec![CompletePart {
                part_num: part_c1.part_num,
                etag: part_c1.etag,
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect("complete upload C");

    let upload_d = store
        .new_multipart_upload(&bucket, "obj-d", &ObjectOptions::default())
        .await
        .expect("create upload D");
    let mut reader_d1 = PutObjReader::from_vec(vec![0x66; 4096]);
    store
        .put_object_part(&bucket, "obj-d", &upload_d.upload_id, 1, &mut reader_d1, &ObjectOptions::default())
        .await
        .expect("completed upload must release staged quota cleanly");
}

#[tokio::test]
#[serial]
async fn detached_put_object_part_commit_retains_staging_quota_after_caller_disconnect() {
    const QUOTA: u64 = 4096;
    let (_dirs, store, bucket) = setup_quota_store_and_bucket(Some(QUOTA)).await;
    let object = "disconnect-target";
    let upload = store
        .new_multipart_upload(&bucket, object, &ObjectOptions::default())
        .await
        .expect("create upload");

    // Pause inside put_object_part's detached tokio::spawn(commit) task,
    // drop the caller task to simulate a client HTTP disconnect, then let
    // the detached commit finish and verify the staged bytes stay accounted.
    let barrier = MultipartCommitBarrier::install(&bucket, object, MultipartCommitPause::PutPartBeforeLockLost);
    let caller_store = Arc::clone(&store);
    let caller_bucket = bucket.clone();
    let caller_upload_id = upload.upload_id.clone();
    let caller = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x77; 4096]);
        caller_store
            .put_object_part(&caller_bucket, object, &caller_upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
    });

    barrier.wait_until_paused().await;
    caller.abort();
    let _ = caller.await;
    barrier.release();

    // Wait for the detached commit task to finish rename_part and settle its reservation.
    let upload_path = SetDisks::get_upload_id_dir(&bucket, object, &upload.upload_id);
    let budget = bucket_staging_budget(&store.ctx, &bucket);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        if barrier.commit_observed() {
            let state = budget.lock_state();
            if state.uploads.get(&upload_path).and_then(|parts| parts.get(&1)) == Some(&4096) && state.in_flight == 0 {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        barrier.commit_observed(),
        "detached commit task should finish rename_part after caller disconnect"
    );
    {
        let state = budget.lock_state();
        assert_eq!(
            state.staged_total, 4096,
            "detached commit after caller disconnect must keep staged bytes counted"
        );
        assert_eq!(state.in_flight, 0, "in-flight bytes must settle once detached commit finishes");
    }

    // A subsequent part must be rejected because the disconnected part filled the quota.
    let mut second_reader = PutObjReader::from_vec(vec![0x88; 1]);
    let err = store
        .put_object_part(&bucket, object, &upload.upload_id, 2, &mut second_reader, &ObjectOptions::default())
        .await
        .expect_err("part after disconnected full-quota commit must be rejected");
    assert!(matches!(err, StorageError::QuotaExceeded { limit: QUOTA, .. }), "{err:?}");
}

#[tokio::test]
#[serial]
async fn non_quota_bucket_staging_is_unaffected() {
    let (_dirs, store, bucket) = setup_quota_store_and_bucket(None).await;
    let upload = store
        .new_multipart_upload(&bucket, "unconstrained", &ObjectOptions::default())
        .await
        .expect("create upload in non-quota bucket");
    for part_num in 1..=3 {
        let mut reader = PutObjReader::from_vec(vec![part_num as u8; 8192]);
        store
            .put_object_part(
                &bucket,
                "unconstrained",
                &upload.upload_id,
                part_num,
                &mut reader,
                &ObjectOptions::default(),
            )
            .await
            .expect("non-quota bucket must stage parts without staging quota rejection");
    }
}

#[tokio::test]
async fn staging_budget_replays_concurrent_commit_and_remove_events_idempotently() {
    const LIMIT: u64 = 4096;
    let budget = Arc::new(BucketStagingBudget::default());

    // Seed an in-flight part that commits while the initial disk scan runs,
    // plus an upload that the scan sees on disk before it is aborted concurrently.
    let racing = budget
        .try_admit(None, LIMIT, "upload-new", 1, 2048)
        .expect("admit racing part");
    budget
        .refresh_for(None, LIMIT, "upload-other", 1, 1024, || async {
            // Commit happens concurrently with the scan, and upload-aborted is removed concurrently.
            racing.commit(2048);
            budget.lock_state().remove_upload("upload-aborted");
            // Suppose the disk scan saw BOTH upload-new/part-1 and upload-aborted/part-1.
            Ok((
                HashMap::from([
                    ("upload-new".to_string(), HashMap::from([(1, 2048)])),
                    ("upload-aborted".to_string(), HashMap::from([(1, 3072)])),
                ]),
                false,
            ))
        })
        .await
        .expect("disk refresh succeeds");

    // upload-new must be counted once (2048, not 4096) and upload-aborted must be absent.
    assert_eq!(budget.lock_state().staged_total, 2048);
    assert!(
        budget.try_admit(None, LIMIT, "upload-other", 1, 2049).is_err(),
        "2048 + 2049 must exceed 4096"
    );
    budget
        .try_admit(None, LIMIT, "upload-other", 1, 2048)
        .expect("2048 + 2048 must fit exactly")
        .commit(2048);
    assert_eq!(budget.lock_state().staged_total, 4096);
}

#[tokio::test]
#[serial]
async fn default_staging_quota_policy_preserves_paused_upload_under_pressure() {
    assert_eq!(
        DEFAULT_MULTIPART_STAGING_IDLE_EVICT_SECS, 0,
        "idle multipart staging eviction must be disabled by default"
    );
    const QUOTA: u64 = 4096;
    let (_dirs, store, bucket) = setup_quota_store_and_bucket(Some(QUOTA)).await;

    let upload_a = store
        .new_multipart_upload(&bucket, "paused-obj", &ObjectOptions::default())
        .await
        .expect("create paused upload");
    let mut reader_a = PutObjReader::from_vec(vec![0x11; QUOTA as usize]);
    let part_a = store
        .put_object_part(&bucket, "paused-obj", &upload_a.upload_id, 1, &mut reader_a, &ObjectOptions::default())
        .await
        .expect("stage paused upload filling quota");

    // Age the paused upload's cached activity far beyond any timeout to prove
    // the default policy (0) never evicts paused uploads under quota pressure.
    let upload_a_path = SetDisks::get_upload_id_dir(&bucket, "paused-obj", &upload_a.upload_id);
    {
        let budget = bucket_staging_budget(&store.ctx, &bucket);
        let mut state = budget.lock_state();
        if let Some(old_ts) = Instant::now().checked_sub(Duration::from_secs(3600)) {
            state.upload_activity.insert(upload_a_path.clone(), old_ts);
        }
    }

    let upload_b = store
        .new_multipart_upload(&bucket, "contender-obj", &ObjectOptions::default())
        .await
        .expect("create contending upload");
    let mut reader_b = PutObjReader::from_vec(vec![0x22; 1024]);
    let err = store
        .put_object_part(&bucket, "contender-obj", &upload_b.upload_id, 1, &mut reader_b, &ObjectOptions::default())
        .await
        .expect_err("default policy must return QuotaExceeded without aborting paused upload");
    assert!(matches!(err, StorageError::QuotaExceeded { limit: QUOTA, .. }), "{err:?}");

    let listed = store
        .list_multipart_uploads(&bucket, "", None, None, None, 10)
        .await
        .expect("list uploads");
    assert!(
        listed.uploads.iter().any(|u| u.upload_id == upload_a.upload_id),
        "paused upload must remain listed"
    );

    let completed = store
        .clone()
        .complete_multipart_upload(
            &bucket,
            "paused-obj",
            &upload_a.upload_id,
            vec![CompletePart {
                part_num: part_a.part_num,
                etag: part_a.etag,
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect("paused upload must still complete cleanly");
    assert_eq!(completed.size, QUOTA as i64);
}

#[tokio::test]
#[serial]
async fn explicit_idle_eviction_aborts_when_upload_commits_or_becomes_active_under_lock() {
    const QUOTA: u64 = 4096;
    let (_dirs, store, bucket) = setup_quota_store_and_bucket(Some(QUOTA)).await;
    let set = Arc::clone(&store.pools[0].disk_set[0]);

    let upload_a = store
        .new_multipart_upload(&bucket, "racing-obj", &ObjectOptions::default())
        .await
        .expect("create racing upload");
    let mut reader_a1 = PutObjReader::from_vec(vec![0x31; QUOTA as usize]);
    let part_a1 = store
        .put_object_part(&bucket, "racing-obj", &upload_a.upload_id, 1, &mut reader_a1, &ObjectOptions::default())
        .await
        .expect("stage initial part for upload A");
    let upload_a_path = SetDisks::get_upload_id_dir(&bucket, "racing-obj", &upload_a.upload_id);
    let upload_b = store
        .new_multipart_upload(&bucket, "contender-obj", &ObjectOptions::default())
        .await
        .expect("create contender upload B");
    let upload_b_path = SetDisks::get_upload_id_dir(&bucket, "contender-obj", &upload_b.upload_id);

    // Case 1: Local cached activity looks stale (> 60s), but on-disk part mod_time
    // is fresh (simulating a remote node committing a part). Under-lock authoritative
    // revalidation must abort eviction and preserve upload A.
    let budget = bucket_staging_budget(&store.ctx, &bucket);
    {
        let mut state = budget.lock_state();
        if let Some(old_ts) = Instant::now().checked_sub(Duration::from_secs(120)) {
            state.upload_activity.insert(upload_a_path.clone(), old_ts);
        }
    }
    let err = set
        .admit_bucket_staging_part_with_idle_evict(
            &bucket,
            None,
            &ObjectOptions::default(),
            (&upload_b_path, 1, 1024, QUOTA),
            Duration::from_secs(60),
        )
        .await
        .err()
        .expect("fresh on-disk part mod_time must prevent eviction");
    assert!(matches!(err, StorageError::QuotaExceeded { limit: QUOTA, .. }), "{err:?}");

    // Case 2: Eviction races directly with a fresh part commit holding upload A's
    // commit lock; once the fresh part commits and releases the lock, eviction must
    // revalidate under lock and refuse to evict the newly active upload.
    tokio::time::sleep(Duration::from_millis(60)).await;
    let barrier = MultipartCommitBarrier::install(&bucket, "racing-obj", MultipartCommitPause::PutPartBeforeLockLost);
    let commit_store = Arc::clone(&store);
    let commit_bucket = bucket.clone();
    let commit_upload_id = upload_a.upload_id.clone();
    let commit_task = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x32; QUOTA as usize]);
        commit_store
            .put_object_part(&commit_bucket, "racing-obj", &commit_upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
    });
    barrier.wait_until_paused().await;

    // Simulate stale pre-lock view on the evictor (older cached timestamp and no
    // locally observed in-flight counter) so eviction reaches the upload write lock.
    let saved_in_flight = {
        let mut state = budget.lock_state();
        if let Some(old_ts) = Instant::now().checked_sub(Duration::from_secs(60)) {
            state.upload_activity.insert(upload_a_path.clone(), old_ts);
        }
        state.upload_in_flight.remove(&upload_a_path)
    };
    let evict_set = Arc::clone(&set);
    let evict_bucket = bucket.clone();
    let evict_path = upload_a_path.clone();
    let evict_task = tokio::spawn(async move {
        evict_set
            .try_evict_idle_staged_upload(&evict_bucket, &evict_path, Duration::from_millis(40))
            .await
    });
    tokio::time::sleep(Duration::from_millis(15)).await;
    if let Some(count) = saved_in_flight {
        budget.lock_state().upload_in_flight.insert(upload_a_path.clone(), count);
    }
    barrier.release();

    let refreshed_part = commit_task
        .await
        .expect("commit task joined")
        .expect("racing fresh part commit must succeed");
    let evicted = evict_task.await.expect("evict task joined");
    assert!(!evicted, "eviction racing with a fresh part commit must not evict upload A");

    let _ = part_a1;
    let completed_a = store
        .clone()
        .complete_multipart_upload(
            &bucket,
            "racing-obj",
            &upload_a.upload_id,
            vec![CompletePart {
                part_num: refreshed_part.part_num,
                etag: refreshed_part.etag,
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect("upload A must still complete cleanly after surviving eviction race");
    assert_eq!(completed_a.size, QUOTA as i64);

    // Case 3: When explicitly opted in and an upload is genuinely idle both in
    // cached budget and on disk, eviction succeeds and frees space for contender B.
    let upload_c = store
        .new_multipart_upload(&bucket, "idle-victim", &ObjectOptions::default())
        .await
        .expect("create idle victim upload");
    let mut reader_c = PutObjReader::from_vec(vec![0x44; QUOTA as usize]);
    store
        .put_object_part(&bucket, "idle-victim", &upload_c.upload_id, 1, &mut reader_c, &ObjectOptions::default())
        .await
        .expect("stage idle victim part");
    tokio::time::sleep(Duration::from_millis(80)).await;

    let reservation = set
        .admit_bucket_staging_part_with_idle_evict(
            &bucket,
            None,
            &ObjectOptions::default(),
            (&upload_b_path, 1, 2048, QUOTA),
            Duration::from_millis(30),
        )
        .await
        .expect("explicitly opted-in eviction must reclaim genuinely idle upload");
    drop(reservation);

    let mut after_evict = PutObjReader::from_vec(vec![0x45; 64]);
    let victim_err = store
        .put_object_part(
            &bucket,
            "idle-victim",
            &upload_c.upload_id,
            2,
            &mut after_evict,
            &ObjectOptions::default(),
        )
        .await
        .expect_err("evicted upload must reject subsequent part uploads");
    assert!(matches!(victim_err, StorageError::InvalidUploadID(..)), "{victim_err:?}");
}

#[tokio::test]
#[serial]
async fn multipart_aborted_marker_requires_write_quorum_and_survives_disk_loss_and_recovery() {
    let (_dirs, store, bucket) = setup_quota_store_and_bucket(None).await;
    let set = Arc::clone(&store.pools[0].disk_set[0]);
    assert_eq!(set.default_write_quorum(), 3);
    let all_disks = set.get_disks_internal().await;
    assert_eq!(all_disks.len(), 4);

    // Stage upload 1 on all 4 disks.
    let upload1 = store
        .new_multipart_upload(&bucket, "minority-marker-obj", &ObjectOptions::default())
        .await
        .expect("create upload 1");
    let mut part1_reader = PutObjReader::from_vec(vec![0x51; 1024]);
    let part1 = store
        .put_object_part(
            &bucket,
            "minority-marker-obj",
            &upload1.upload_id,
            1,
            &mut part1_reader,
            &ObjectOptions::default(),
        )
        .await
        .expect("stage part 1");
    let upload1_path = SetDisks::get_upload_id_dir(&bucket, "minority-marker-obj", &upload1.upload_id);
    let record1_path = multipart_aborted_record_path(&upload1_path);
    let xl1_path = format!("{upload1_path}/{STORAGE_FORMAT_FILE}");

    // Below-quorum write_aborted_marker_and_sweep_parts (1/4 and 2/4 disks) must fail
    // with ErasureWriteQuorum, roll back staged markers, and leave xl.meta intact.
    for sub_quorum in [
        vec![all_disks[0].clone(), None, None, None],
        vec![all_disks[0].clone(), all_disks[1].clone(), None, None],
    ] {
        let write_err = SetDisks::write_aborted_marker_and_sweep_parts(&sub_quorum, &upload1_path, 3)
            .await
            .expect_err("below-quorum abort marker write must fail");
        assert!(matches!(write_err, Error::ErasureWriteQuorum), "{write_err:?}");
        for (slot, disk) in all_disks.iter().enumerate() {
            let disk = disk.as_ref().expect("online disk");
            assert!(
                disk.read_all(RUSTFS_META_BUCKET, &record1_path).await.is_err(),
                "below-quorum abort writer must not leave a stray record on disk {slot}"
            );
            assert!(
                disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &xl1_path).await.is_ok(),
                "below-quorum abort writer must preserve xl.meta on disk {slot}"
            );
        }
    }

    // Even if uncommitted Phase-1 staged markers (2 of 4 disks) or a legacy minority
    // b"aborted" marker (1 of 4 disks) survive a crashed writer, lookup, listing,
    // UploadPart, and completion must NOT treat the upload as aborted — and must agree
    // across loss and recovery of those disks.
    let crashed_round = Uuid::new_v4();
    for (slot, disk) in all_disks.iter().enumerate().take(2) {
        disk.as_ref()
            .expect("disk")
            .write_all(
                RUSTFS_META_BUCKET,
                &record1_path,
                encode_staged_aborted_record(crashed_round, 3, slot, &upload1_path),
            )
            .await
            .expect("plant uncommitted Phase-1 staged marker");
    }
    assert!(
        !SetDisks::has_multipart_aborted_marker(&all_disks, &upload1_path, 3).await,
        "uncommitted Phase-1 staged markers on 2/4 disks must not abort upload"
    );
    // Replace disk 0 with a single legacy b"aborted" marker and clear disk 1.
    all_disks[0]
        .as_ref()
        .expect("disk 0")
        .write_all(RUSTFS_META_BUCKET, &record1_path, Bytes::from_static(MULTIPART_ABORTED_LEGACY_PAYLOAD))
        .await
        .expect("plant minority legacy marker on disk 0");
    all_disks[1]
        .as_ref()
        .expect("disk 1")
        .delete(RUSTFS_META_BUCKET, &record1_path, crate::disk::DeleteOptions::default())
        .await
        .expect("clear staged marker on disk 1");
    assert!(
        !SetDisks::has_multipart_aborted_marker(&all_disks, &upload1_path, 3).await,
        "single minority legacy abort marker must not reach write quorum"
    );
    set.check_multipart_upload_path_exists(
        &bucket,
        "minority-marker-obj",
        &upload1.upload_id,
        &upload1_path,
        MultipartMetadataQuorum::Read,
        true,
    )
    .await
    .expect("upload with 1/4 minority abort marker must stay valid on lookup");

    let listed = store
        .list_multipart_uploads(&bucket, "", None, None, None, 10)
        .await
        .expect("list uploads with minority marker");
    assert!(listed.uploads.iter().any(|u| u.upload_id == upload1.upload_id));

    // Take disk 0 offline, check lookup still agrees, then bring disk 0 back online.
    {
        let mut guard = set.disks.write().await;
        guard[0] = None;
    }
    set.check_multipart_upload_path_exists(
        &bucket,
        "minority-marker-obj",
        &upload1.upload_id,
        &upload1_path,
        MultipartMetadataQuorum::Read,
        true,
    )
    .await
    .expect("upload lookup must remain consistent when minority marker disk goes offline");
    {
        let mut guard = set.disks.write().await;
        guard[0] = all_disks[0].clone();
    }
    set.check_multipart_upload_path_exists(
        &bucket,
        "minority-marker-obj",
        &upload1.upload_id,
        &upload1_path,
        MultipartMetadataQuorum::Read,
        true,
    )
    .await
    .expect("upload lookup must remain consistent after minority marker disk recovers");

    let completed1 = store
        .clone()
        .complete_multipart_upload(
            &bucket,
            "minority-marker-obj",
            &upload1.upload_id,
            vec![CompletePart {
                part_num: part1.part_num,
                etag: part1.etag,
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect("upload with below-quorum minority marker must still complete cleanly");
    assert_eq!(completed1.size, 1024);

    // Now stage upload 2 across all 4 disks and commit a 3-of-4 abort (write_quorum = 3)
    // while disk 3 is offline.
    let upload2 = store
        .new_multipart_upload(&bucket, "quorum-aborted-obj", &ObjectOptions::default())
        .await
        .expect("create upload 2");
    let mut part2_reader = PutObjReader::from_vec(vec![0x52; 1024]);
    let part2 = store
        .put_object_part(
            &bucket,
            "quorum-aborted-obj",
            &upload2.upload_id,
            1,
            &mut part2_reader,
            &ObjectOptions::default(),
        )
        .await
        .expect("stage part 2");
    let upload2_path = SetDisks::get_upload_id_dir(&bucket, "quorum-aborted-obj", &upload2.upload_id);
    let record2_path = multipart_aborted_record_path(&upload2_path);
    let xl2_path = format!("{upload2_path}/{STORAGE_FORMAT_FILE}");
    let three_online = vec![all_disks[0].clone(), all_disks[1].clone(), all_disks[2].clone(), None];
    SetDisks::write_aborted_marker_and_sweep_parts(&three_online, &upload2_path, 3)
        .await
        .expect("quorum abort marker write on 3/4 disks must succeed");

    // Verify committed records were written AND xl.meta was retired on disks 0..2,
    // while offline disk 3 still holds its unvisited xl.meta and no abort record.
    for (slot, disk) in all_disks.iter().enumerate().take(3) {
        let disk = disk.as_ref().expect("aborted disk");
        let raw = disk
            .read_all(RUSTFS_META_BUCKET, &record2_path)
            .await
            .expect("aborted disk must hold committed abort record");
        assert_eq!(
            parse_multipart_aborted_record(raw.as_ref(), &upload2_path, 4, 3, &[]),
            AbortedMarkerProbe::Committed
        );
        assert!(
            disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &xl2_path).await.is_err(),
            "aborted disk {slot} must retire xl.meta"
        );
    }
    assert!(
        all_disks[3]
            .as_ref()
            .expect("disk 3")
            .read_all(RUSTFS_META_BUCKET, &record2_path)
            .await
            .is_err(),
        "offline disk 3 has no abort record"
    );
    assert!(
        all_disks[3]
            .as_ref()
            .expect("disk 3")
            .read_all(RUSTFS_META_MULTIPART_BUCKET, &xl2_path)
            .await
            .is_ok(),
        "offline disk 3 retains its stale xl.meta"
    );

    // With all 4 disks online, committed abort evidence invalidates lookup, listing,
    // UploadPart, and CompleteMultipartUpload.
    assert!(SetDisks::has_multipart_aborted_marker(&all_disks, &upload2_path, 3).await);
    let lookup_err = set
        .check_multipart_upload_path_exists(
            &bucket,
            "quorum-aborted-obj",
            &upload2.upload_id,
            &upload2_path,
            MultipartMetadataQuorum::Read,
            true,
        )
        .await
        .expect_err("quorum abort marker must invalidate lookup");
    assert!(matches!(lookup_err, StorageError::InvalidUploadID(..)), "{lookup_err:?}");

    let listed_after = store
        .list_multipart_uploads(&bucket, "", None, None, None, 10)
        .await
        .expect("list uploads after quorum abort");
    assert!(!listed_after.uploads.iter().any(|u| u.upload_id == upload2.upload_id));

    let complete_err = store
        .clone()
        .complete_multipart_upload(
            &bucket,
            "quorum-aborted-obj",
            &upload2.upload_id,
            vec![CompletePart {
                part_num: part2.part_num,
                etag: part2.etag.clone(),
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect_err("quorum abort marker must reject completion");
    assert!(matches!(complete_err, StorageError::InvalidUploadID(..)), "{complete_err:?}");

    // Now lose one marker-bearing disk (disk 0 offline) while disk 3 (which never saw
    // the abort and still has xl.meta) is online: [None, d1, d2, d3].
    // ListMultipartUploads, UploadPart, and CompleteMultipartUpload MUST ALL agree that
    // the aborted upload stays terminal.
    {
        let mut guard = set.disks.write().await;
        guard[0] = None;
        guard[1] = all_disks[1].clone();
        guard[2] = all_disks[2].clone();
        guard[3] = all_disks[3].clone();
    }
    let degraded_one_loss = set.get_disks_internal().await;
    assert!(
        SetDisks::has_multipart_aborted_marker(&degraded_one_loss, &upload2_path, 3).await,
        "committed abort evidence must stay recognizable after losing 1 marker-bearing disk"
    );

    let listed_after_loss = store
        .list_multipart_uploads(&bucket, "", None, None, None, 10)
        .await
        .expect("list uploads after losing 1 marker-bearing disk");
    assert!(
        !listed_after_loss.uploads.iter().any(|u| u.upload_id == upload2.upload_id),
        "ListMultipartUploads must omit aborted upload after marker-bearing disk loss"
    );
    let listed_exact_after_loss = set
        .list_multipart_uploads_for_incarnation(&bucket, "quorum-aborted-obj", None, None, None, 10, None)
        .await
        .expect("exact-key ListMultipartUploads after marker-bearing disk loss");
    assert!(
        !listed_exact_after_loss
            .uploads
            .iter()
            .any(|u| u.upload_id == upload2.upload_id),
        "exact-key ListMultipartUploads must omit aborted upload after marker-bearing disk loss"
    );

    let mut part2_retry = PutObjReader::from_vec(vec![0x53; 1024]);
    let upload_part_err = store
        .put_object_part(
            &bucket,
            "quorum-aborted-obj",
            &upload2.upload_id,
            2,
            &mut part2_retry,
            &ObjectOptions::default(),
        )
        .await
        .expect_err("UploadPart must reject aborted upload after marker-bearing disk loss");
    assert!(matches!(upload_part_err, StorageError::InvalidUploadID(..)), "{upload_part_err:?}");

    let complete_after_loss_err = store
        .clone()
        .complete_multipart_upload(
            &bucket,
            "quorum-aborted-obj",
            &upload2.upload_id,
            vec![CompletePart {
                part_num: part2.part_num,
                etag: part2.etag.clone(),
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect_err("CompleteMultipartUpload must reject aborted upload after marker-bearing disk loss");
    assert!(
        matches!(complete_after_loss_err, StorageError::InvalidUploadID(..)),
        "{complete_after_loss_err:?}"
    );

    // Even under a tolerated 2-drive loss ([None, None, d2, d3] in 2+2), the surviving
    // committed abort record on disk 2 keeps the upload terminal.
    {
        let mut guard = set.disks.write().await;
        guard[1] = None;
    }
    let degraded_two_loss = set.get_disks_internal().await;
    assert!(
        SetDisks::has_multipart_aborted_marker(&degraded_two_loss, &upload2_path, 3).await,
        "committed abort evidence must stay recognizable after losing 2 marker-bearing disks"
    );
    let mut part2_two_loss = PutObjReader::from_vec(vec![0x54; 1024]);
    let upload_part_two_loss_err = store
        .put_object_part(
            &bucket,
            "quorum-aborted-obj",
            &upload2.upload_id,
            2,
            &mut part2_two_loss,
            &ObjectOptions::default(),
        )
        .await
        .expect_err("UploadPart must reject aborted upload after 2-drive loss");
    assert!(
        matches!(upload_part_two_loss_err, StorageError::InvalidUploadID(..)),
        "{upload_part_two_loss_err:?}"
    );
    let complete_two_loss_err = store
        .clone()
        .complete_multipart_upload(
            &bucket,
            "quorum-aborted-obj",
            &upload2.upload_id,
            vec![CompletePart {
                part_num: part2.part_num,
                etag: part2.etag.clone(),
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect_err("CompleteMultipartUpload must reject aborted upload after 2-drive loss");
    assert!(
        matches!(complete_two_loss_err, StorageError::InvalidUploadID(..)),
        "{complete_two_loss_err:?}"
    );

    // The returned disk still has an active upload. Damage to its target
    // metadata must stay retryable even with a committed abort marker.
    let returned_disk = all_disks[3].as_ref().expect("rejoined fourth disk");
    let target_meta = format!("quorum-aborted-obj/{STORAGE_FORMAT_FILE}");
    returned_disk
        .write_all(&bucket, &target_meta, Bytes::from_static(b"corrupt metadata"))
        .await
        .expect("write damaged target metadata to the rejoined disk");
    let damaged = set
        .clone()
        .complete_multipart_upload(
            &bucket,
            "quorum-aborted-obj",
            &upload2.upload_id,
            vec![CompletePart {
                part_num: part2.part_num,
                etag: part2.etag.clone(),
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect_err("an unreadable online target cannot confirm a terminal abort");
    assert!(matches!(damaged, StorageError::ErasureWriteQuorum), "{damaged:?}");
    returned_disk
        .delete(&bucket, &target_meta, Default::default())
        .await
        .expect("remove damaged target before the legacy rollout checks");

    // Mixed-version compatibility check (previous binary during rollout):
    // Simulate a previous binary that does not read `multipart-aborted/` records at all
    // by deleting those records while keeping [None, d1, d2, d3] online. Because Phase 3
    // retired `<upload2_path>` on disks 0..2, only disk 3 holds `xl.meta` (< read_quorum=2),
    // so the previous binary also omits it from ListMultipartUploads (both empty and exact-key
    // prefix) and rejects UploadPart and CompleteMultipartUpload.
    {
        let mut guard = set.disks.write().await;
        guard[0] = None;
        guard[1] = all_disks[1].clone();
        guard[2] = all_disks[2].clone();
        guard[3] = all_disks[3].clone();
    }
    SetDisks::delete_multipart_aborted_record(&all_disks, &upload2_path).await;
    assert!(
        !SetDisks::has_multipart_aborted_marker(&set.get_disks_internal().await, &upload2_path, 3).await,
        "previous-binary simulation must not rely on multipart-aborted/ records"
    );
    let prev_listed = store
        .list_multipart_uploads(&bucket, "", None, None, None, 10)
        .await
        .expect("previous-binary ListMultipartUploads after marker-bearing disk loss");
    assert!(!prev_listed.uploads.iter().any(|u| u.upload_id == upload2.upload_id));
    let prev_listed_exact = set
        .list_multipart_uploads_for_incarnation(&bucket, "quorum-aborted-obj", None, None, None, 10, None)
        .await
        .expect("previous-binary exact-key ListMultipartUploads after marker-bearing disk loss");
    assert!(!prev_listed_exact.uploads.iter().any(|u| u.upload_id == upload2.upload_id));
    let mut prev_part_reader = PutObjReader::from_vec(vec![0x55; 1024]);
    let prev_upload_part_err = store
        .put_object_part(
            &bucket,
            "quorum-aborted-obj",
            &upload2.upload_id,
            2,
            &mut prev_part_reader,
            &ObjectOptions::default(),
        )
        .await
        .expect_err("previous binary must reject UploadPart on 3/4-aborted upload after disk loss");
    assert!(
        matches!(
            prev_upload_part_err,
            StorageError::InvalidUploadID(..) | StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(..)
        ),
        "{prev_upload_part_err:?}"
    );
    let prev_complete_err = store
        .clone()
        .complete_multipart_upload(
            &bucket,
            "quorum-aborted-obj",
            &upload2.upload_id,
            vec![CompletePart {
                part_num: part2.part_num,
                etag: part2.etag,
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect_err("previous binary must reject CompleteMultipartUpload on 3/4-aborted upload after disk loss");
    assert!(
        matches!(
            prev_complete_err,
            StorageError::InvalidUploadID(..) | StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(..)
        ),
        "{prev_complete_err:?}"
    );
}

#[tokio::test]
#[serial]
async fn abort_multipart_upload_three_of_four_stays_terminal_after_aborted_disk_loss_on_new_and_previous_binary() {
    let (_dirs, store, bucket) = setup_quota_store_and_bucket(None).await;
    let set = Arc::clone(&store.pools[0].disk_set[0]);
    assert_eq!(set.default_write_quorum(), 3);
    let all_disks = set.get_disks_internal().await;
    assert_eq!(all_disks.len(), 4);

    for (object, use_quorum_abort_opt) in [("native-3of4-obj", false), ("quorum-opt-3of4-obj", true)] {
        // Ensure all 4 disks are online when creating the upload and staging part 1.
        {
            let mut guard = set.disks.write().await;
            guard.clone_from_slice(&all_disks);
        }
        let upload = store
            .new_multipart_upload(&bucket, object, &ObjectOptions::default())
            .await
            .expect("create upload on 4/4 disks");
        let mut part_reader = PutObjReader::from_vec(vec![0x61; 1024]);
        let part = store
            .put_object_part(&bucket, object, &upload.upload_id, 1, &mut part_reader, &ObjectOptions::default())
            .await
            .expect("stage part 1 on 4/4 disks");
        let upload_path = SetDisks::get_upload_id_dir(&bucket, object, &upload.upload_id);
        let record_path = multipart_aborted_record_path(&upload_path);

        // Take disk 3 offline and run AbortMultipartUpload on 3 of 4 disks.
        {
            let mut guard = set.disks.write().await;
            guard[3] = None;
        }
        let mut abort_opts = ObjectOptions::default();
        if use_quorum_abort_opt {
            abort_opts
                .eval_metadata
                .get_or_insert_default()
                .insert(INTERNAL_ALLOW_QUORUM_ABORT_KEY.to_owned(), "1".to_owned());
        }
        store
            .abort_multipart_upload(&bucket, object, &upload.upload_id, &abort_opts)
            .await
            .expect("3-of-4 AbortMultipartUpload must succeed");

        // Lose one aborted disk (disk 0 offline) while the fourth disk (disk 3) returns:
        // surviving online disks are [None, d1, d2, d3].
        {
            let mut guard = set.disks.write().await;
            guard[0] = None;
            guard[1] = all_disks[1].clone();
            guard[2] = all_disks[2].clone();
            guard[3] = all_disks[3].clone();
        }

        // The returning disk still has the directory. A surviving committed
        // abort proves that this one-copy leftover cannot stall retirement.
        assert!(
            set.first_multipart_upload_path_for_decommission(&bucket)
                .await
                .expect("degraded sweep must consult committed abort evidence")
                .is_none()
        );

        // New binary: ListMultipartUploads, UploadPart, CompleteMultipartUpload, ListParts,
        // GetMultipartInfo, and re-Abort all agree the upload is terminally aborted.
        let listed = store
            .list_multipart_uploads(&bucket, "", None, None, None, 10)
            .await
            .expect("ListMultipartUploads after aborted-disk loss");
        assert!(!listed.uploads.iter().any(|u| u.upload_id == upload.upload_id));
        let listed_exact = set
            .list_multipart_uploads_for_incarnation(&bucket, object, None, None, None, 10, None)
            .await
            .expect("exact-key ListMultipartUploads after aborted-disk loss");
        assert!(!listed_exact.uploads.iter().any(|u| u.upload_id == upload.upload_id));

        let mut part2_reader = PutObjReader::from_vec(vec![0x62; 1024]);
        let put_part_err = store
            .put_object_part(&bucket, object, &upload.upload_id, 2, &mut part2_reader, &ObjectOptions::default())
            .await
            .expect_err("UploadPart must fail with InvalidUploadID after aborted-disk loss");
        assert!(matches!(put_part_err, StorageError::InvalidUploadID(..)), "{put_part_err:?}");

        let complete_err = store
            .clone()
            .complete_multipart_upload(
                &bucket,
                object,
                &upload.upload_id,
                vec![CompletePart {
                    part_num: part.part_num,
                    etag: part.etag.clone(),
                    ..Default::default()
                }],
                &ObjectOptions::default(),
            )
            .await
            .expect_err("CompleteMultipartUpload must fail with InvalidUploadID after aborted-disk loss");
        assert!(matches!(complete_err, StorageError::InvalidUploadID(..)), "{complete_err:?}");

        let list_parts_err = store
            .list_object_parts(&bucket, object, &upload.upload_id, Some(0), 100, &ObjectOptions::default())
            .await
            .expect_err("ListParts must fail with InvalidUploadID after aborted-disk loss");
        assert!(matches!(list_parts_err, StorageError::InvalidUploadID(..)), "{list_parts_err:?}");

        let info_err = store
            .get_multipart_info(&bucket, object, &upload.upload_id, &ObjectOptions::default())
            .await
            .expect_err("GetMultipartInfo must fail with InvalidUploadID after aborted-disk loss");
        assert!(matches!(info_err, StorageError::InvalidUploadID(..)), "{info_err:?}");

        // Previous binary compatibility check: snapshot and remove committed abort records
        // on disks 0..2 to simulate a pre-PR binary reading [None, d1, d2, d3].
        let mut saved_records = Vec::new();
        for (slot, disk) in all_disks.iter().enumerate().take(3) {
            let raw = disk
                .as_ref()
                .expect("disk")
                .read_all(RUSTFS_META_BUCKET, &record_path)
                .await
                .expect("committed abort record must exist on aborted disk");
            saved_records.push((slot, raw));
        }
        SetDisks::delete_multipart_aborted_record(&all_disks, &upload_path).await;

        let prev_listed = store
            .list_multipart_uploads(&bucket, "", None, None, None, 10)
            .await
            .expect("previous-binary ListMultipartUploads");
        assert!(!prev_listed.uploads.iter().any(|u| u.upload_id == upload.upload_id));
        let prev_listed_exact = set
            .list_multipart_uploads_for_incarnation(&bucket, object, None, None, None, 10, None)
            .await
            .expect("previous-binary exact-key ListMultipartUploads");
        assert!(!prev_listed_exact.uploads.iter().any(|u| u.upload_id == upload.upload_id));

        let mut prev_part_reader = PutObjReader::from_vec(vec![0x63; 1024]);
        let prev_part_err = store
            .put_object_part(&bucket, object, &upload.upload_id, 2, &mut prev_part_reader, &ObjectOptions::default())
            .await
            .expect_err("previous binary must reject UploadPart");
        assert!(
            matches!(
                prev_part_err,
                StorageError::InvalidUploadID(..) | StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(..)
            ),
            "{prev_part_err:?}"
        );
        let prev_complete_err = store
            .clone()
            .complete_multipart_upload(
                &bucket,
                object,
                &upload.upload_id,
                vec![CompletePart {
                    part_num: part.part_num,
                    etag: part.etag,
                    ..Default::default()
                }],
                &ObjectOptions::default(),
            )
            .await
            .expect_err("previous binary must reject CompleteMultipartUpload");
        assert!(
            matches!(
                prev_complete_err,
                StorageError::InvalidUploadID(..) | StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(..)
            ),
            "{prev_complete_err:?}"
        );
        let prev_list_parts_err = store
            .list_object_parts(&bucket, object, &upload.upload_id, Some(0), 100, &ObjectOptions::default())
            .await
            .expect_err("previous binary must reject ListParts");
        assert!(
            matches!(prev_list_parts_err, StorageError::InvalidUploadID(..)),
            "{prev_list_parts_err:?}"
        );

        // Restore the committed records and bring disk 0 back online: stale cleanup must
        // still admit the 1-disk straggler on disk 3 and reclaim both the straggler and
        // the committed abort records.
        for (slot, raw) in saved_records {
            all_disks[slot]
                .as_ref()
                .expect("disk")
                .write_all(RUSTFS_META_BUCKET, &record_path, raw)
                .await
                .expect("restore committed abort record");
        }
        {
            let mut guard = set.disks.write().await;
            guard[0] = all_disks[0].clone();
        }
        set.lock_stale_multipart_cleanup(&upload_path)
            .await
            .expect("stale cleanup must admit 1-disk straggler despite committed abort records")
            .delete(&set)
            .await
            .expect("stale cleanup must reclaim straggler and abort tombstones");
        assert!(SetDisks::all_disks_missing_upload_path(&all_disks, &upload_path).await);
        for (slot, disk) in all_disks.iter().enumerate() {
            assert!(
                disk.as_ref()
                    .expect("disk")
                    .read_all(RUSTFS_META_BUCKET, &record_path)
                    .await
                    .is_err(),
                "stale cleanup must remove abort tombstone on disk {slot}"
            );
        }
    }
}

#[tokio::test]
async fn abort_multipart_upload_three_of_four_with_unreachable_remote_disk_persists_acked_slots_and_stays_terminal() {
    use crate::cluster::rpc::internode_data_transport::TcpHttpInternodeDataTransport;
    use crate::cluster::rpc::remote_disk::RemoteDisk;
    use crate::disk::format::FormatV3;
    use crate::disk::multipart_source::{ProofVerificationContext, bind_multipart_proof_snapshot};
    use crate::disk::{Disk, new_disk};
    use crate::set_disk::Endpoint;
    use crate::set_disk::save_format_file;
    use crate::storage_api_contracts::multipart::MultipartOperations as _;
    use rustfs_lock::client::{LockClient, local::LocalClient};

    crate::runtime::sources::ensure_test_rpc_secret();

    async fn unreachable_remote_disk(slot: i32, disk_id: Option<Uuid>) -> DiskStore {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let port = listener.local_addr().expect("ephemeral addr").port();
        drop(listener);
        let endpoint = Endpoint {
            url: url::Url::parse(&format!("http://127.0.0.1:{port}/disk{slot}")).expect("endpoint"),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: slot,
        };
        let remote = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("construct unreachable remote disk");
        remote.set_disk_id(disk_id).await.expect("preserve cohort disk id");
        Arc::new(Disk::Remote(Box::new(remote)))
    }

    // Build a fresh 4-disk erasure set bound to `ProofVerificationContext::RpcOnly`
    // (matching a real multi-node 4x1 cluster whose topology includes remote peers).
    let format = FormatV3::new(1, 4);
    let mut _dirs = Vec::with_capacity(4);
    let mut endpoints = Vec::with_capacity(4);
    let mut all_disks = Vec::with_capacity(4);
    for slot in 0..4usize {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut endpoint = Endpoint::try_from(dir.path().to_str().expect("tempdir utf8")).expect("parse local endpoint");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(slot);
        let disk = new_disk(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("create formatted local disk");
        let mut disk_format = format.clone();
        disk_format.erasure.this = format.erasure.sets[0][slot];
        save_format_file(&Some(disk.clone()), &Some(disk_format))
            .await
            .expect("save disk format");
        _dirs.push(dir);
        endpoints.push(endpoint);
        all_disks.push(Some(disk));
    }
    bind_multipart_proof_snapshot(&all_disks, &ProofVerificationContext::RpcOnly)
        .expect("fresh local disks should bind cleanly to RpcOnly authority");

    let bucket = format!("mpu-remote-abort-{}", Uuid::new_v4().simple());
    for disk in all_disks.iter().flatten() {
        disk.make_volume(&bucket).await.expect("create bucket volume");
    }

    let lockers: Vec<Arc<dyn LockClient>> = vec![Arc::new(LocalClient::with_manager(Arc::new(
        rustfs_lock::GlobalLockManager::new(),
    )))];
    let set = SetDisks::new_with_instance_ctx(
        "remote-3of4-abort-test".to_owned(),
        Arc::new(tokio::sync::RwLock::new(all_disks.clone())),
        4,
        2,
        0,
        0,
        endpoints,
        format,
        lockers,
        Arc::new(crate::runtime::instance::InstanceContext::new()),
    )
    .await;
    set.set_multipart_proof_authority_for_test(ProofVerificationContext::RpcOnly);
    assert_eq!(set.default_write_quorum(), 3);
    let disk0_id = all_disks[0].as_ref().expect("disk 0").get_disk_id().await.expect("disk 0 id");
    let disk3_id = all_disks[3].as_ref().expect("disk 3").get_disk_id().await.expect("disk 3 id");

    for (object, use_quorum_abort_opt) in [("remote-3of4-native", false), ("remote-3of4-quorum-opt", true)] {
        {
            let mut guard = set.disks.write().await;
            guard.clone_from_slice(&all_disks);
        }
        let upload = set
            .new_multipart_upload(&bucket, object, &ObjectOptions::default())
            .await
            .expect("create upload on 4/4 disks");
        let mut part_reader = PutObjReader::from_vec(vec![0x71; 1024]);
        let part = set
            .put_object_part(&bucket, object, &upload.upload_id, 1, &mut part_reader, &ObjectOptions::default())
            .await
            .expect("stage part 1 on 4/4 disks");
        let upload_path = SetDisks::get_upload_id_dir(&bucket, object, &upload.upload_id);
        let record_path = multipart_aborted_record_path(&upload_path);
        let xl_path = format!("{upload_path}/{STORAGE_FORMAT_FILE}");

        // Simulate a stopped remote node: disk 3 stays `Some(Disk::Remote(...))`
        // (NOT `None`!) so `disks.iter().any(Option::is_none)` is false.
        let unreachable_disk3 = unreachable_remote_disk(3, disk3_id).await;
        {
            let mut guard = set.disks.write().await;
            guard[3] = Some(Arc::clone(&unreachable_disk3));
            assert!(
                guard.iter().all(Option::is_some),
                "live stopped-node reproduction must keep Some(Disk::Remote) in slot 3"
            );
        }

        let mut abort_opts = ObjectOptions::default();
        if use_quorum_abort_opt {
            abort_opts
                .eval_metadata
                .get_or_insert_default()
                .insert(INTERNAL_ALLOW_QUORUM_ABORT_KEY.to_owned(), "1".to_owned());
        }
        set.abort_multipart_upload(&bucket, object, &upload.upload_id, &abort_opts)
            .await
            .expect("3-of-4 AbortMultipartUpload with unreachable remote disk 3 must succeed");

        // Disks 0, 1, 2 must carry committed abort records recording ONLY slots 0,1,2
        // (never unacked slot 3), while underlying disk 3 still has its stale xl.meta.
        for (slot, disk) in all_disks.iter().enumerate().take(3) {
            let raw = disk
                .as_ref()
                .expect("aborted disk")
                .read_all(RUSTFS_META_BUCKET, &record_path)
                .await
                .expect("committed abort record must be written to surviving disk");
            assert_eq!(
                parse_multipart_aborted_record(raw.as_ref(), &upload_path, 4, 3, &[]),
                AbortedMarkerProbe::Committed,
                "disk {slot} must hold a valid committed abort record"
            );
            let text = std::str::from_utf8(raw.as_ref()).expect("utf8 abort record");
            assert!(
                text.contains(":slots=0,1,2:"),
                "disk {slot} must record only acked slots [0,1,2], got: {text}"
            );
            assert!(
                !text.contains(":slots=0,1,2,3:"),
                "disk {slot} must not claim unreachable slot 3 acked, got: {text}"
            );
        }
        assert!(
            all_disks[3]
                .as_ref()
                .expect("disk 3")
                .read_all(RUSTFS_META_BUCKET, &record_path)
                .await
                .is_err(),
            "underlying disk 3 was unreachable and must not have an abort record"
        );
        assert!(
            all_disks[3]
                .as_ref()
                .expect("disk 3")
                .read_all(RUSTFS_META_MULTIPART_BUCKET, &xl_path)
                .await
                .is_ok(),
            "underlying disk 3 must still hold its stale xl.meta before rejoin"
        );

        // Now stop node 0 (unreachable Some(Disk::Remote)) and rejoin node 3 with its stale xl.meta.
        let unreachable_disk0 = unreachable_remote_disk(0, disk0_id).await;
        {
            let mut guard = set.disks.write().await;
            guard[0] = Some(unreachable_disk0);
            guard[1] = all_disks[1].clone();
            guard[2] = all_disks[2].clone();
            guard[3] = all_disks[3].clone();
        }

        let listed = set
            .list_multipart_uploads_for_incarnation(&bucket, "", None, None, None, 10, None)
            .await
            .expect("ListMultipartUploads after node 0 stop + node 3 rejoin");
        assert!(
            !listed.uploads.iter().any(|u| u.upload_id == upload.upload_id),
            "ListMultipartUploads must omit the aborted upload"
        );
        let listed_exact = set
            .list_multipart_uploads_for_incarnation(&bucket, object, None, None, None, 10, None)
            .await
            .expect("exact-key ListMultipartUploads after node 0 stop + node 3 rejoin");
        assert!(
            !listed_exact.uploads.iter().any(|u| u.upload_id == upload.upload_id),
            "exact-key ListMultipartUploads must omit the aborted upload"
        );

        let mut part2_reader = PutObjReader::from_vec(vec![0x72; 1024]);
        let put_part_err = set
            .put_object_part(&bucket, object, &upload.upload_id, 2, &mut part2_reader, &ObjectOptions::default())
            .await
            .expect_err("UploadPart must return InvalidUploadID");
        assert!(matches!(put_part_err, StorageError::InvalidUploadID(..)), "{put_part_err:?}");

        let complete_err = set
            .clone()
            .complete_multipart_upload(
                &bucket,
                object,
                &upload.upload_id,
                vec![CompletePart {
                    part_num: part.part_num,
                    etag: part.etag.clone(),
                    ..Default::default()
                }],
                &ObjectOptions::default(),
            )
            .await
            .expect_err("CompleteMultipartUpload must return InvalidUploadID, not ErasureWriteQuorum");
        assert!(
            matches!(complete_err, StorageError::InvalidUploadID(..)),
            "CompleteMultipartUpload must not return 503 ErasureWriteQuorum after 3-of-4 remote abort: {complete_err:?}"
        );

        let list_parts_err = set
            .list_object_parts(&bucket, object, &upload.upload_id, Some(0), 100, &ObjectOptions::default())
            .await
            .expect_err("ListParts must return InvalidUploadID");
        assert!(matches!(list_parts_err, StorageError::InvalidUploadID(..)), "{list_parts_err:?}");

        let info_err = set
            .get_multipart_info(&bucket, object, &upload.upload_id, &ObjectOptions::default())
            .await
            .expect_err("GetMultipartInfo must return InvalidUploadID");
        assert!(matches!(info_err, StorageError::InvalidUploadID(..)), "{info_err:?}");
    }

    // Below-quorum persist_committed_aborted_record (2 unreachable Some(Disk::Remote) disks)
    // must fail closed with ErasureWriteQuorum and roll back newly staged markers.
    let sub_quorum_path = "deadbeef01234567deadbeef01234567deadbeef01234567deadbeef01234567/sub-quorum-upload";
    let sub_quorum_record_path = multipart_aborted_record_path(sub_quorum_path);
    let sub_quorum_disks = vec![
        all_disks[0].clone(),
        all_disks[1].clone(),
        Some(unreachable_remote_disk(2, None).await),
        Some(unreachable_remote_disk(3, None).await),
    ];
    let err = SetDisks::persist_committed_aborted_record(&sub_quorum_disks, sub_quorum_path, 3)
        .await
        .expect_err("below-quorum persist_committed_aborted_record must fail closed");
    assert!(matches!(err, Error::ErasureWriteQuorum), "{err:?}");
    for (slot, disk) in all_disks.iter().enumerate().take(2) {
        assert!(
            disk.as_ref()
                .expect("disk")
                .read_all(RUSTFS_META_BUCKET, &sub_quorum_record_path)
                .await
                .is_err(),
            "failed below-quorum persist must roll back staged record on disk {slot}"
        );
    }
}

#[test]
fn multipart_aborted_record_codec_validates_commit_evidence() {
    let upload_path = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/upload-1:extra";
    let round = Uuid::new_v4();
    let staged = encode_staged_aborted_record(round, 3, 0, upload_path);
    assert_eq!(
        parse_multipart_aborted_record(staged.as_ref(), upload_path, 4, 3, &[]),
        AbortedMarkerProbe::Staged
    );
    assert_eq!(
        parse_multipart_aborted_record(staged.as_ref(), "other/path", 4, 3, &[]),
        AbortedMarkerProbe::Unreadable
    );

    let committed = encode_committed_aborted_record(round, 3, &[0, 1, 2], upload_path);
    assert_eq!(
        parse_multipart_aborted_record(committed.as_ref(), upload_path, 4, 3, &[]),
        AbortedMarkerProbe::Committed
    );
    assert_eq!(
        parse_multipart_aborted_record(committed.as_ref(), upload_path, 4, 3, &[0, 2]),
        AbortedMarkerProbe::Committed
    );
    assert_eq!(
        parse_multipart_aborted_record(committed.as_ref(), upload_path, 4, 3, &[3]),
        AbortedMarkerProbe::Unreadable
    );
    assert_eq!(
        parse_multipart_aborted_record(MULTIPART_ABORTED_LEGACY_PAYLOAD, upload_path, 4, 3, &[0]),
        AbortedMarkerProbe::Unreadable
    );
    // Wrong path, below-quorum slots, duplicate/unsorted slots, nil round, or
    // below-majority quorum claim must never parse as Committed.
    assert_eq!(
        parse_multipart_aborted_record(committed.as_ref(), "other/path", 4, 3, &[]),
        AbortedMarkerProbe::Unreadable
    );
    let below_quorum = encode_committed_aborted_record(round, 3, &[0, 1], upload_path);
    assert_eq!(
        parse_multipart_aborted_record(below_quorum.as_ref(), upload_path, 4, 3, &[]),
        AbortedMarkerProbe::Unreadable
    );
    let forged_quorum = encode_committed_aborted_record(round, 2, &[0, 1], upload_path);
    assert_eq!(
        parse_multipart_aborted_record(forged_quorum.as_ref(), upload_path, 4, 3, &[]),
        AbortedMarkerProbe::Unreadable
    );
    let dup_slots = encode_committed_aborted_record(round, 3, &[0, 1, 1], upload_path);
    assert_eq!(
        parse_multipart_aborted_record(dup_slots.as_ref(), upload_path, 4, 3, &[]),
        AbortedMarkerProbe::Unreadable
    );
    let nil_round = encode_committed_aborted_record(Uuid::nil(), 3, &[0, 1, 2], upload_path);
    assert_eq!(
        parse_multipart_aborted_record(nil_round.as_ref(), upload_path, 4, 3, &[]),
        AbortedMarkerProbe::Unreadable
    );
    assert_eq!(
        parse_multipart_aborted_record(MULTIPART_ABORTED_LEGACY_PAYLOAD, upload_path, 4, 3, &[]),
        AbortedMarkerProbe::Legacy
    );
}

#[tokio::test]
async fn decommission_multipart_quorum_distinguishes_prepared_and_committed_aborts() {
    // A six-disk set can have a default write quorum of five and a four-disk abort.
    // Two clean disks cannot rule out that abort when the remaining evidence is incomplete.
    let prepared = |slot| match slot {
        0 | 1 => AbortedMarkerProbe::Absent,
        _ => AbortedMarkerProbe::Staged,
    };
    let quorum = min_multipart_write_quorum(6);
    let incomplete = probe_multipart_aborted_marker_quorum(6, 5, 5, quorum, |slot| async move { prepared(slot) }).await;
    assert!(matches!(incomplete, Err(Error::ErasureReadQuorum)));
    let complete = probe_multipart_aborted_marker_quorum(6, 6, 5, quorum, |slot| async move { prepared(slot) }).await;
    assert!(matches!(complete, Ok(false)));
    let committed = probe_multipart_aborted_marker_quorum(6, 6, 5, quorum, |slot| async move {
        if slot == 5 {
            tokio::task::yield_now().await;
            AbortedMarkerProbe::Committed
        } else {
            prepared(slot)
        }
    })
    .await;
    assert!(matches!(committed, Ok(true)));
}

#[tokio::test]
async fn multipart_aborted_marker_quorum_probe_returns_early_without_waiting_on_slow_disk() {
    // 4-disk set (write_quorum = 3): healthy upload returns false after 2 fast clean
    // replies even when 1 disk stalls for 60s.
    let started = Instant::now();
    let healthy_4 = tokio::time::timeout(
        Duration::from_millis(500),
        probe_multipart_aborted_marker_quorum(4, 4, 3, 3, |idx| async move {
            if idx == 3 {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            AbortedMarkerProbe::Absent
        }),
    )
    .await
    .expect("healthy 4-disk probe must not wait on stalled disk");
    assert!(matches!(healthy_4, Ok(false)));
    assert!(started.elapsed() < Duration::from_millis(500));

    // 4-disk set with 1 minority legacy marker + 2 fast clean disks + 1 stalled disk:
    // returns false immediately without waiting on the stalled disk.
    let minority_4 = tokio::time::timeout(
        Duration::from_millis(500),
        probe_multipart_aborted_marker_quorum(4, 4, 3, 3, |idx| async move {
            if idx == 3 {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            if idx == 0 {
                AbortedMarkerProbe::Legacy
            } else {
                AbortedMarkerProbe::Absent
            }
        }),
    )
    .await
    .expect("minority-marker 4-disk probe must not wait on stalled disk");
    assert!(matches!(minority_4, Ok(false)));

    // 4-disk set with 1 uncommitted Phase-1 staged marker + 2 fast clean disks + 1 stalled disk:
    // returns false immediately without waiting on the stalled disk.
    let staged_minority_4 = tokio::time::timeout(
        Duration::from_millis(500),
        probe_multipart_aborted_marker_quorum(4, 4, 3, 3, |idx| async move {
            if idx == 3 {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            if idx == 0 {
                AbortedMarkerProbe::Staged
            } else {
                AbortedMarkerProbe::Absent
            }
        }),
    )
    .await
    .expect("minority-staged 4-disk probe must not wait on stalled disk");
    assert!(matches!(staged_minority_4, Ok(false)));

    // 4-disk set with 3 quorum legacy markers + 1 stalled disk: returns true immediately.
    let aborted_legacy_4 = tokio::time::timeout(
        Duration::from_millis(500),
        probe_multipart_aborted_marker_quorum(4, 4, 3, 3, |idx| async move {
            if idx == 3 {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            AbortedMarkerProbe::Legacy
        }),
    )
    .await
    .expect("quorum-aborted legacy 4-disk probe must return early without waiting on stalled disk");
    assert!(matches!(aborted_legacy_4, Ok(true)));

    // 4-disk set after 3-of-4 committed abort + loss of 1 marker-bearing disk (online = 3:
    // 1 fast Absent disk + 1 Committed disk + 1 stalled disk): returns true immediately
    // without falsely early-returning false on the single Absent reply.
    let committed_after_1_loss = tokio::time::timeout(
        Duration::from_millis(500),
        probe_multipart_aborted_marker_quorum(4, 3, 3, 3, |idx| async move {
            match idx {
                0 => AbortedMarkerProbe::Absent,
                1 => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    AbortedMarkerProbe::Committed
                }
                _ => {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    AbortedMarkerProbe::Committed
                }
            }
        }),
    )
    .await
    .expect("committed 3/4 abort with 1 lost disk must return true without waiting on stalled disk");
    assert!(matches!(committed_after_1_loss, Ok(true)));

    // 4-disk set after 3-of-4 committed abort + loss of 2 marker-bearing disks (online = 2:
    // 1 fast Absent disk + 1 slower Committed disk): waits for Committed and returns true.
    let committed_after_2_loss = tokio::time::timeout(
        Duration::from_millis(500),
        probe_multipart_aborted_marker_quorum(4, 2, 3, 3, |idx| async move {
            if idx == 0 {
                AbortedMarkerProbe::Absent
            } else {
                tokio::time::sleep(Duration::from_millis(20)).await;
                AbortedMarkerProbe::Committed
            }
        }),
    )
    .await
    .expect("committed 3/4 abort with 2 lost disks must still detect surviving committed record");
    assert!(matches!(committed_after_2_loss, Ok(true)));

    // Mid-Phase-2 crash (2 Staged + 1 fast Absent + 1 slower Committed): Staged does not
    // increment confirmed_absent, so the probe waits for Committed and returns true.
    let mid_phase2_crash = tokio::time::timeout(
        Duration::from_millis(500),
        probe_multipart_aborted_marker_quorum(4, 4, 3, 3, |idx| async move {
            match idx {
                0 => AbortedMarkerProbe::Absent,
                1 | 2 => AbortedMarkerProbe::Staged,
                _ => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    AbortedMarkerProbe::Committed
                }
            }
        }),
    )
    .await
    .expect("mid-Phase-2 crash must still recognize surviving Committed record");
    assert!(matches!(mid_phase2_crash, Ok(true)));

    // 16-disk EC(12+4) set (write_quorum = 12): healthy upload returns false as soon
    // as 5 fast disks confirm absence, even with an entire 4-drive peer stalled.
    let healthy_16 = tokio::time::timeout(
        Duration::from_millis(500),
        probe_multipart_aborted_marker_quorum(16, 16, 12, 12, |idx| async move {
            if idx >= 12 {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            AbortedMarkerProbe::Absent
        }),
    )
    .await
    .expect("healthy 16-disk probe must not wait on 4 stalled peer drives");
    assert!(matches!(healthy_16, Ok(false)));
}
