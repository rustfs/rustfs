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

#![cfg(feature = "test-util")]

mod storage_api;

use std::sync::Arc;
use std::time::Duration;
use storage_api::contract_compat::ECStore;
use storage_api::metadata_lock::{
    BucketOperations, CompletePart, DeleteBucketOptions, Error, HashReader, MakeBucketOptions, MultipartOperations,
    NamespaceLocking, ObjectIO, ObjectOperations, ObjectOptions, PutObjReader, PutObjectCommitBarrier, PutObjectCommitPause,
    init_bucket_metadata_sys, isolated_store_over_temp_disks, load_bucket_metadata,
};
use tokio::io::AsyncReadExt;
use tokio::time::timeout;
use uuid::Uuid;

struct ObservedPutBody {
    inner: tokio::io::DuplexStream,
    polled: Arc<tokio::sync::Notify>,
}

impl tokio::io::AsyncRead for ObservedPutBody {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        self.polled.notify_one();
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

#[tokio::test]
async fn destructive_put_takes_bucket_locks_only_after_its_body_is_staged() {
    use tokio::io::AsyncWriteExt;
    for (object, version_id) in [("object", None), ("directory/", Some(Uuid::nil().to_string()))] {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        let bucket = "deferred-put-locks";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let encoded_object = if object.ends_with('/') { "directory__XLDIR__" } else { object };
        let barrier = PutObjectCommitBarrier::install(bucket, encoded_object, PutObjectCommitPause::BeforeQuotaRename);
        let (mut sender, inner) = tokio::io::duplex(16);
        let polled = Arc::new(tokio::sync::Notify::new());
        let body = ObservedPutBody {
            inner,
            polled: polled.clone(),
        };
        let put_store = store.clone();
        let put = tokio::spawn(async move {
            let mut reader = PutObjReader::new(HashReader::from_stream(body, 4, 4, None, None, false).expect("body"));
            put_store
                .put_object(
                    bucket,
                    object,
                    &mut reader,
                    &ObjectOptions {
                        version_id,
                        ..Default::default()
                    },
                )
                .await
        });
        timeout(Duration::from_secs(5), polled.notified())
            .await
            .expect("PUT must be waiting for client data");
        let lock = store
            .new_ns_lock(".rustfs.sys", &format!("bucket-targets/{bucket}/transaction.lock"))
            .await
            .expect("metadata lock");
        drop(
            timeout(Duration::from_secs(2), lock.get_write_lock(Duration::from_secs(5)))
                .await
                .expect("body must not block metadata writers")
                .expect("metadata write guard"),
        );
        drop(
            timeout(Duration::from_secs(2), store.lock_bucket_for_recursive_delete(bucket))
                .await
                .expect("body must not retain lifecycle guard")
                .expect("lifecycle writer"),
        );
        sender.write_all(b"body").await.expect("finish body");
        sender.shutdown().await.expect("EOF");
        timeout(Duration::from_secs(5), barrier.wait_until_paused())
            .await
            .expect("staged PUT reaches commit");
        let writer = lock.get_write_lock(Duration::from_secs(5));
        tokio::pin!(writer);
        assert!(futures::poll!(&mut writer).is_pending(), "commit must fence metadata updates");
        let lifecycle = store.lock_bucket_for_recursive_delete(bucket);
        tokio::pin!(lifecycle);
        assert!(futures::poll!(&mut lifecycle).is_pending(), "commit must fence bucket deletion");
        barrier.release();
        let release_metadata = async {
            drop(writer.await.expect("metadata writer"));
        };
        let release_lifecycle = async {
            drop(lifecycle.await.expect("lifecycle writer"));
        };
        timeout(Duration::from_secs(5), async {
            let (put, (), ()) = tokio::join!(put, release_metadata, release_lifecycle);
            put.expect("owner task").expect("commit");
        })
        .await
        .expect("PUT and queued writers finish");
    }
}

#[tokio::test]
async fn staged_put_cannot_publish_into_a_recreated_bucket() {
    use tokio::io::AsyncWriteExt;
    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
    let bucket = "deferred-put-generation";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("bucket");
    let (mut sender, inner) = tokio::io::duplex(16);
    let polled = Arc::new(tokio::sync::Notify::new());
    let body = ObservedPutBody {
        inner,
        polled: polled.clone(),
    };
    let put_store = store.clone();
    let put = tokio::spawn(async move {
        let mut reader = PutObjReader::new(HashReader::from_stream(body, 4, 4, None, None, false).expect("body"));
        put_store
            .put_object(bucket, "object", &mut reader, &ObjectOptions::default())
            .await
    });
    timeout(Duration::from_secs(5), polled.notified()).await.expect("body paused");
    store
        .delete_bucket(
            bucket,
            &DeleteBucketOptions {
                force: true,
                ..Default::default()
            },
        )
        .await
        .expect("remove old bucket while PUT stalls");
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("recreate bucket");
    sender.write_all(b"body").await.expect("finish body");
    sender.shutdown().await.expect("EOF");
    let error = timeout(Duration::from_secs(5), put)
        .await
        .expect("commit gate")
        .expect("owner")
        .expect_err("old request generation must not publish");
    assert!(
        error.to_string().contains("generation") || matches!(error, Error::BucketNotFound(..)),
        "{error:?}"
    );
    assert!(
        store
            .get_object_info(bucket, "object", &ObjectOptions::default())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn staged_put_rechecks_current_object_lock_at_commit() {
    use tokio::io::AsyncWriteExt;
    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
    let bucket = "deferred-put-retention";
    store
        .make_bucket(
            bucket,
            &MakeBucketOptions {
                lock_enabled: true,
                ..Default::default()
            },
        )
        .await
        .expect("locked bucket");
    let mut old = PutObjReader::from_vec(b"old".to_vec());
    store
        .put_object(bucket, "object", &mut old, &ObjectOptions::default())
        .await
        .expect("unlocked predecessor");
    let (mut sender, inner) = tokio::io::duplex(16);
    let polled = Arc::new(tokio::sync::Notify::new());
    let body = ObservedPutBody {
        inner,
        polled: polled.clone(),
    };
    let put_store = store.clone();
    let put = tokio::spawn(async move {
        let mut reader = PutObjReader::new(HashReader::from_stream(body, 4, 4, None, None, false).expect("body"));
        put_store
            .put_object(bucket, "object", &mut reader, &ObjectOptions::default())
            .await
    });
    timeout(Duration::from_secs(5), polled.notified()).await.expect("body paused");
    let mut protected = PutObjReader::from_vec(b"protected".to_vec());
    store
        .put_object(
            bucket,
            "object",
            &mut protected,
            &ObjectOptions {
                user_defined: std::collections::HashMap::from([("x-amz-object-lock-legal-hold".to_string(), "ON".to_string())]),
                ..Default::default()
            },
        )
        .await
        .expect("install a protected predecessor while the client stalls");
    sender.write_all(b"body").await.expect("finish stale body");
    sender.shutdown().await.expect("EOF");
    let error = timeout(Duration::from_secs(5), put)
        .await
        .expect("commit gate")
        .expect("task")
        .expect_err("pre-body state cannot admit an overwrite of the newly protected version");
    assert!(matches!(error, Error::PrefixAccessDenied(..)), "{error:?}");
    let info = store
        .get_object_info(bucket, "object", &ObjectOptions::default())
        .await
        .expect("protected object remains");
    assert_eq!(info.size, 9);
}

#[tokio::test]
async fn replica_put_completes_while_metadata_writer_waits_for_its_snapshot() {
    replica_write_with_waiting_metadata_writer(false).await;
}

#[tokio::test]
async fn replica_multipart_completes_while_metadata_writer_waits_for_its_snapshot() {
    replica_write_with_waiting_metadata_writer(true).await;
}

async fn replica_write_with_waiting_metadata_writer(multipart: bool) {
    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
    let bucket = "replica-metadata-read-reuse";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    store
        .update_bucket_metadata_config(
            bucket,
            "lifecycle.xml",
            br#"<LifecycleConfiguration><Rule><ID>expire-old-versions</ID><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration></Rule></LifecycleConfiguration>"#.to_vec(),
        )
        .await
        .expect("configure post-write lifecycle evaluation");
    let opts = ObjectOptions {
        versioned: true,
        version_id: Some(Uuid::new_v4().to_string()),
        replication_request: true,
        expected_bucket_incarnation_id: Some(store.bucket_incarnation_id(bucket).await.expect("load incarnation")),
        object_lock_config_snapshot: Some(
            store
                .object_lock_config_snapshot(bucket)
                .await
                .expect("capture Object Lock snapshot"),
        ),
        ..Default::default()
    };
    let upload = if multipart {
        let upload = store
            .new_multipart_upload(bucket, "object", &opts)
            .await
            .expect("stage upload");
        let mut data = PutObjReader::from_vec(b"replicated version".to_vec());
        let part = store
            .put_object_part(bucket, "object", &upload.upload_id, 1, &mut data, &opts)
            .await
            .expect("stage part");
        Some((
            upload.upload_id,
            vec![CompletePart {
                part_num: 1,
                etag: part.etag,
                ..Default::default()
            }],
        ))
    } else {
        None
    };
    let lock = store
        .new_ns_lock(".rustfs.sys", &format!("bucket-targets/{bucket}/transaction.lock"))
        .await
        .expect("create metadata writer");
    let writer = lock.get_write_lock(Duration::from_secs(30));
    tokio::pin!(writer);
    // Leave the writer registered while the replica continues. A second read
    // acquisition would queue behind this writer, which needs our first read.
    assert!(futures::poll!(&mut writer).is_pending());
    let commit = async {
        if let Some((upload_id, parts)) = upload {
            store
                .clone()
                .complete_multipart_upload(bucket, "object", &upload_id, parts, &opts)
                .await
        } else {
            let mut data = PutObjReader::from_vec(b"replicated version".to_vec());
            store.put_object(bucket, "object", &mut data, &opts).await
        }
    };
    // The queued writer bounds a recursive read. Disk publication may take longer on a busy filesystem.
    tokio::select! {
        biased;
        _ = &mut writer => panic!("metadata writer finished before the replica committed under its snapshot"),
        result = commit => result.expect("replica PUT should commit"),
    };
    assert!(futures::poll!(&mut writer).is_pending(), "the snapshot must still fence metadata updates");
    let read_opts = ObjectOptions {
        version_id: opts.version_id.clone(),
        ..Default::default()
    };
    drop(opts);
    timeout(Duration::from_secs(2), writer)
        .await
        .expect("metadata writer must proceed after the snapshot drops")
        .expect("acquire metadata writer");
    let mut reader = store
        .get_object_reader(bucket, "object", None, Default::default(), &read_opts)
        .await
        .expect("read committed replica version");
    let mut bytes = Vec::new();
    reader.stream.read_to_end(&mut bytes).await.expect("read replica body");
    assert_eq!(bytes, b"replicated version");
}

#[tokio::test]
async fn reused_metadata_lock_still_enforces_quota() {
    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
    let bucket = "metadata-read-reuse-quota";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    store
        .update_bucket_metadata_config(bucket, "quota.json", br#"{"quota":1}"#.to_vec())
        .await
        .expect("set quota");
    let mut opts = ObjectOptions {
        versioned: true,
        version_id: Some(Uuid::new_v4().to_string()),
        expected_bucket_incarnation_id: Some(store.bucket_incarnation_id(bucket).await.expect("load incarnation")),
        object_lock_config_snapshot: Some(store.object_lock_config_snapshot(bucket).await.expect("capture snapshot")),
        ..Default::default()
    };
    assert!(opts.set_quota_admission(0, 1));
    let lock = store
        .new_ns_lock(".rustfs.sys", &format!("bucket-targets/{bucket}/transaction.lock"))
        .await
        .expect("create writer");
    let writer = lock.get_write_lock(Duration::from_secs(5));
    tokio::pin!(writer);
    assert!(futures::poll!(&mut writer).is_pending());
    let mut data = PutObjReader::from_vec(b"too large".to_vec());
    let error = timeout(Duration::from_secs(2), store.put_object(bucket, "object", &mut data, &opts))
        .await
        .expect("quota admission must not reacquire the lock")
        .expect_err("quota must reject growth");
    assert!(matches!(error, Error::QuotaExceeded { limit: 1, .. }), "{error:?}");
    drop(opts);
    timeout(Duration::from_secs(2), writer)
        .await
        .expect("release metadata reader after denial")
        .expect("acquire writer");
}

#[tokio::test]
async fn authoritative_quota_read_does_not_ignore_later_quota() {
    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
    let bucket = "authoritative-quota-quota-set";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");

    let mut first = PutObjReader::from_vec(b"cache no quota".to_vec());
    store
        .put_object(bucket, "warm", &mut first, &ObjectOptions::default())
        .await
        .expect("warm no-quota metadata cache");
    store
        .update_bucket_metadata_config(bucket, "quota.json", br#"{"quota":1}"#.to_vec())
        .await
        .expect("set quota after no-quota cache was observed");

    let mut opts = quota_snapshot_options(&store, bucket).await;
    assert!(opts.set_quota_admission(0, 1));
    let mut data = PutObjReader::from_vec(b"too large".to_vec());
    let error = store
        .put_object(bucket, "object", &mut data, &opts)
        .await
        .expect_err("quota set after a no-quota cache hit must still reject growth");
    assert!(matches!(error, Error::QuotaExceeded { limit: 1, .. }), "{error:?}");
}

#[tokio::test]
async fn authoritative_quota_read_allows_write_after_quota_is_cleared() {
    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
    let bucket = "authoritative-quota-quota-cleared";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    store
        .update_bucket_metadata_config(bucket, "quota.json", br#"{"quota":1}"#.to_vec())
        .await
        .expect("set quota");
    store
        .update_bucket_metadata_config(bucket, "quota.json", Vec::new())
        .await
        .expect("clear quota");

    let mut data = PutObjReader::from_vec(b"allowed after clear".to_vec());
    store
        .put_object(bucket, "object", &mut data, &ObjectOptions::default())
        .await
        .expect("authoritatively cleared quota should allow writes");

    let mut reader = store
        .get_object_reader(bucket, "object", None, Default::default(), &ObjectOptions::default())
        .await
        .expect("read object written after quota clear");
    let mut bytes = Vec::new();
    reader.stream.read_to_end(&mut bytes).await.expect("read body");
    assert_eq!(bytes, b"allowed after clear");
}

#[tokio::test]
async fn authoritative_quota_read_fails_closed_on_invalid_quota_json() {
    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
    let bucket = "authoritative-quota-invalid-quota";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    let invalid_quota = b"{not-json".to_vec();
    store
        .update_bucket_metadata_config(bucket, "quota.json", invalid_quota.clone())
        .await
        .expect_err("reject invalid quota JSON at the configuration write boundary");
    let mut metadata = load_bucket_metadata(Arc::clone(&store), bucket)
        .await
        .expect("load fixture metadata");
    metadata.quota_config_json = invalid_quota;
    metadata
        .save_with_store(Arc::clone(&store))
        .await
        .expect("persist invalid quota bytes for fail-closed read");

    let mut data = PutObjReader::from_vec(b"must fail".to_vec());
    store
        .put_object(bucket, "object", &mut data, &ObjectOptions::default())
        .await
        .expect_err("invalid quota JSON must not degrade to no-quota");
}

async fn quota_snapshot_options(store: &Arc<ECStore>, bucket: &str) -> ObjectOptions {
    ObjectOptions {
        versioned: true,
        version_id: Some(Uuid::new_v4().to_string()),
        expected_bucket_incarnation_id: Some(store.bucket_incarnation_id(bucket).await.expect("load incarnation")),
        object_lock_config_snapshot: Some(store.object_lock_config_snapshot(bucket).await.expect("capture snapshot")),
        ..Default::default()
    }
}

#[tokio::test]
async fn cancelled_put_releases_shared_metadata_guard() {
    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
    let bucket = "metadata-read-reuse-cancel";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    let opts = ObjectOptions {
        versioned: true,
        version_id: Some(Uuid::new_v4().to_string()),
        object_lock_config_snapshot: Some(store.object_lock_config_snapshot(bucket).await.expect("capture snapshot")),
        ..Default::default()
    };
    let barrier = PutObjectCommitBarrier::install(bucket, "object", PutObjectCommitPause::AfterQuotaReservation);
    let put_store = Arc::clone(&store);
    let put = tokio::spawn(async move {
        let mut data = PutObjReader::from_vec(b"cancel before commit".to_vec());
        put_store.put_object(bucket, "object", &mut data, &opts).await
    });
    barrier.wait_until_paused().await;
    let lock = store
        .new_ns_lock(".rustfs.sys", &format!("bucket-targets/{bucket}/transaction.lock"))
        .await
        .expect("create writer");
    let writer = lock.get_write_lock(Duration::from_secs(5));
    tokio::pin!(writer);
    assert!(futures::poll!(&mut writer).is_pending());
    put.abort();
    assert!(put.await.expect_err("PUT should be cancelled").is_cancelled());
    timeout(Duration::from_secs(2), writer)
        .await
        .expect("all metadata reader owners must drop after cancellation")
        .expect("acquire writer");
}

#[tokio::test]
async fn multipart_rejects_metadata_snapshots_from_another_scope() {
    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
    let (_other_dirs, other_store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(Arc::clone(&other_store), Vec::new()).await;
    let bucket = "metadata-read-reuse-scope";
    for target in [&store, &other_store] {
        target
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
    }
    store
        .make_bucket("other-bucket", &MakeBucketOptions::default())
        .await
        .expect("create other bucket");
    let other_store_incarnation = other_store
        .bucket_incarnation_id(bucket)
        .await
        .expect("load other store incarnation");
    let other_bucket_incarnation = store
        .bucket_incarnation_id("other-bucket")
        .await
        .expect("load other bucket incarnation");
    for (snapshot_store, snapshot_bucket, expected) in [
        (&other_store, bucket, other_store_incarnation),
        (&store, "other-bucket", other_bucket_incarnation),
        (&store, bucket, Uuid::new_v4()),
    ] {
        let opts = ObjectOptions {
            expected_bucket_incarnation_id: Some(expected),
            object_lock_config_snapshot: Some(
                snapshot_store
                    .object_lock_config_snapshot(snapshot_bucket)
                    .await
                    .expect("capture snapshot"),
            ),
            ..Default::default()
        };
        let error = store
            .new_multipart_upload(bucket, "object", &opts)
            .await
            .expect_err("foreign snapshot must be rejected");
        assert!(error.to_string().contains("valid metadata transaction fence"), "{error:?}");
    }
}

#[tokio::test]
async fn delete_prefix_reuses_its_metadata_snapshot_for_generation_validation() {
    let (_dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
    let bucket = "metadata-read-reuse-delete";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    let mut data = PutObjReader::from_vec(b"remove prefix".to_vec());
    store
        .put_object(bucket, "prefix/object", &mut data, &ObjectOptions::default())
        .await
        .expect("seed object");
    store
        .delete_object(
            bucket,
            "prefix/",
            ObjectOptions {
                delete_prefix: true,
                ..Default::default()
            },
        )
        .await
        .expect("delete prefix with an internally captured metadata snapshot");
    let error = store
        .get_object_info(bucket, "prefix/object", &ObjectOptions::default())
        .await
        .expect_err("prefix object must be deleted");
    assert!(matches!(error, Error::ObjectNotFound(..)), "{error:?}");
}
