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
use crate::storage_api_contracts::namespace::NamespaceLocking;
use crate::storage_api_contracts::object::ObjectIO;
use serial_test::serial;

async fn setup_store() -> (Vec<tempfile::TempDir>, Arc<crate::store::ECStore>) {
    let (dirs, store) = crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks().await;
    crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    (dirs, store)
}

async fn create_test_bucket(store: &Arc<crate::store::ECStore>, quota: Option<u64>) -> String {
    let bucket = format!("same-name-ns-{}", Uuid::new_v4().simple());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    if let Some(limit) = quota {
        let cfg = BucketQuota::new(Some(limit));
        store
            .update_bucket_metadata_config(
                &bucket,
                rustfs_config::QUOTA_CONFIG_FILE,
                cfg.marshal_msg().expect("serialize hard quota"),
            )
            .await
            .expect("persist hard quota");
        crate::bucket::quota::reservation::initialize_quota_ledger_for_test(store.clone(), &bucket)
            .await
            .expect("initialize durable quota ledger");
    }
    bucket
}

async fn verify_same_name_put_copy_and_multipart(store: &Arc<crate::store::ECStore>, bucket: &str, versioned: bool) {
    let budget = crate::set_disk::get_lock_acquire_timeout() / 2;
    let write_opts = ObjectOptions {
        versioned,
        ..Default::default()
    };

    // 1. PutObject to key == bucket must not self-deadlock on new_ns_lock(bucket, bucket).
    let mut reader = PutObjReader::from_vec(b"same-name-put".to_vec());
    tokio::time::timeout(budget, store.put_object(bucket, bucket, &mut reader, &write_opts))
        .await
        .expect("PUT bucket/bucket must complete well before lock timeout")
        .expect("PUT bucket/bucket should succeed");
    store
        .get_object_info(bucket, bucket, &ObjectOptions::default())
        .await
        .expect("stored bucket/bucket object must be readable");

    // 2. CopyObject from another key into key == bucket must not self-deadlock.
    let mut src_reader = PutObjReader::from_vec(b"copy-source-body".to_vec());
    let mut src_info = store
        .put_object(bucket, "source-key", &mut src_reader, &write_opts)
        .await
        .expect("seed copy source object");
    src_info.put_object_reader = Some(PutObjReader::from_vec(b"copy-source-body".to_vec()));
    tokio::time::timeout(
        budget,
        store.copy_object(
            bucket,
            "source-key",
            bucket,
            bucket,
            &mut src_info,
            &ObjectOptions::default(),
            &write_opts,
        ),
    )
    .await
    .expect("CopyObject into bucket/bucket must complete well before lock timeout")
    .expect("CopyObject into bucket/bucket should succeed");

    // 3. CompleteMultipartUpload to key == bucket must not self-deadlock.
    let upload = store
        .new_multipart_upload(bucket, bucket, &write_opts)
        .await
        .expect("create same-name multipart upload");
    let mut part_reader = PutObjReader::from_vec(b"same-name-mpu-part".to_vec());
    let part = store
        .put_object_part(bucket, bucket, &upload.upload_id, 1, &mut part_reader, &ObjectOptions::default())
        .await
        .expect("stage same-name multipart part");
    tokio::time::timeout(
        budget,
        store.clone().complete_multipart_upload(
            bucket,
            bucket,
            &upload.upload_id,
            vec![CompletePart {
                part_num: part.part_num,
                etag: part.etag,
                ..Default::default()
            }],
            &write_opts,
        ),
    )
    .await
    .expect("CompleteMultipartUpload for bucket/bucket must complete well before lock timeout")
    .expect("CompleteMultipartUpload for bucket/bucket should succeed");
    store
        .get_object_info(bucket, bucket, &ObjectOptions::default())
        .await
        .expect("completed bucket/bucket multipart object must be readable");
}

#[tokio::test]
#[serial]
async fn same_name_key_writes_succeed_on_unversioned_versioned_and_hard_quota_buckets() {
    let (_dirs, store) = setup_store().await;
    let unversioned_bucket = create_test_bucket(&store, None).await;
    verify_same_name_put_copy_and_multipart(&store, &unversioned_bucket, false).await;

    let versioned_bucket = create_test_bucket(&store, None).await;
    verify_same_name_put_copy_and_multipart(&store, &versioned_bucket, true).await;

    let quota_bucket = create_test_bucket(&store, Some(64 * 1024)).await;
    verify_same_name_put_copy_and_multipart(&store, &quota_bucket, false).await;
    verify_same_name_put_copy_and_multipart(&store, &quota_bucket, true).await;
}

#[tokio::test]
#[serial]
async fn same_name_object_write_lock_does_not_block_other_keys_on_versioned_bucket() {
    let (_dirs, store) = setup_store().await;
    let bucket = create_test_bucket(&store, Some(64 * 1024)).await;
    let budget = crate::set_disk::get_lock_acquire_timeout() / 2;
    let versioned_opts = ObjectOptions {
        versioned: true,
        ..Default::default()
    };

    // Hold the write lock on (bucket, bucket), simulating an active commit on key == bucket.
    let same_name_lock = store
        .new_ns_lock(&bucket, &bucket)
        .await
        .expect("create same-name namespace lock");
    let _same_name_guard = same_name_lock
        .get_write_lock(crate::set_disk::get_lock_acquire_timeout())
        .await
        .expect("acquire same-name write lock");

    // Concurrent PutObject and CompleteMultipartUpload on OTHER keys must not contend on (bucket, bucket).
    let mut other_reader = PutObjReader::from_vec(b"other-key-put".to_vec());
    tokio::time::timeout(budget, store.put_object(&bucket, "other-key", &mut other_reader, &versioned_opts))
        .await
        .expect("PUT to another key must not wait on (bucket, bucket)")
        .expect("PUT to another key should succeed");

    let upload = store
        .new_multipart_upload(&bucket, "other-mpu", &versioned_opts)
        .await
        .expect("create multipart upload on another key");
    let mut part_reader = PutObjReader::from_vec(b"other-mpu-part".to_vec());
    let part = store
        .put_object_part(&bucket, "other-mpu", &upload.upload_id, 1, &mut part_reader, &ObjectOptions::default())
        .await
        .expect("stage multipart part on another key");
    tokio::time::timeout(
        budget,
        store.clone().complete_multipart_upload(
            &bucket,
            "other-mpu",
            &upload.upload_id,
            vec![CompletePart {
                part_num: part.part_num,
                etag: part.etag,
                ..Default::default()
            }],
            &versioned_opts,
        ),
    )
    .await
    .expect("CompleteMultipartUpload to another key must not wait on (bucket, bucket)")
    .expect("CompleteMultipartUpload to another key should succeed");
}
