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
use crate::bucket::metadata_sys;
use crate::storage_api_contracts::bucket::{BucketOperations, DeleteBucketOptions, MakeBucketOptions};
use futures::{FutureExt, poll};
use std::cell::Cell;
use std::future::ready;
use tokio::sync::Notify;

// Poll every caller to its first suspension before releasing the actual lookup.
async fn concurrent_wave(cache: &BucketValidationCache, calls: &Cell<usize>) {
    let release = Notify::new();
    let before = calls.get();
    let mut requests = (0..64)
        .map(|_| {
            Box::pin(cache.validate("hot-bucket", || async {
                calls.set(calls.get() + 1);
                release.notified().await;
                Ok(())
            }))
        })
        .collect::<Vec<_>>();
    for request in &mut requests {
        assert!(poll!(request.as_mut()).is_pending());
    }
    assert_eq!(calls.get() - before, 1);
    tokio::time::advance(VALIDATION_TTL).await;
    release.notify_waiters();
    for request in requests {
        request.now_or_never().expect("all waiters were released").unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn cold_and_expired_bucket_validation_share_one_lookup_per_wave() {
    let cache = BucketValidationCache::default();
    let calls = Cell::new(0);
    concurrent_wave(&cache, &calls).await;
    tokio::time::advance(VALIDATION_TTL - Duration::from_millis(1)).await;
    cache
        .validate("hot-bucket", || async { panic!("positive cache hit must skip storage") })
        .await
        .unwrap();
    tokio::time::advance(Duration::from_millis(1)).await;
    concurrent_wave(&cache, &calls).await;
    assert_eq!(calls.get(), 2);
}

#[tokio::test]
async fn concurrent_bucket_validation_shares_the_typed_failure_only_with_current_waiters() {
    let cache = BucketValidationCache::default();
    let gate = Notify::new();
    for error in [StorageError::VolumeNotFound, StorageError::ErasureReadQuorum] {
        let mut leader = Box::pin(cache.validate("bucket", || async {
            gate.notified().await;
            Err(error.clone())
        }));
        let mut joiner = Box::pin(cache.validate("bucket", || async { panic!("duplicate probe") }));
        assert!(poll!(leader.as_mut()).is_pending());
        assert!(poll!(joiner.as_mut()).is_pending());
        gate.notify_waiters();
        let original = leader.now_or_never().unwrap().unwrap_err();
        let shared = joiner.now_or_never().unwrap().unwrap_err();
        assert!(Arc::ptr_eq(&original, &shared));
        assert_eq!(std::mem::discriminant(&*original), std::mem::discriminant(&error));
    }
    cache.validate("bucket", || ready(Ok(()))).await.unwrap();
}

#[tokio::test]
async fn cancelled_bucket_validation_releases_waiters_and_other_buckets_are_independent() {
    let cache = BucketValidationCache::default();
    let mut leader = Box::pin(cache.validate("a", std::future::pending));
    let mut abandoned = Box::pin(cache.validate("a", std::future::pending));
    let gate = Notify::new();
    let mut waiting = Box::pin(cache.validate("a", || async {
        gate.notified().await;
        Ok(())
    }));
    let mut other = Box::pin(cache.validate("a", || async { panic!("only one successor may probe") }));
    assert!(poll!(leader.as_mut()).is_pending());
    assert!(poll!(abandoned.as_mut()).is_pending());
    drop(abandoned);
    assert!(poll!(waiting.as_mut()).is_pending());
    assert!(poll!(other.as_mut()).is_pending());
    cache.validate("b", || ready(Ok(()))).now_or_never().unwrap().unwrap();
    drop(leader);
    assert!(poll!(waiting.as_mut()).is_pending());
    assert!(poll!(other.as_mut()).is_pending());
    gate.notify_waiters();
    waiting.now_or_never().expect("one caller takes over").unwrap();
    other.now_or_never().expect("other caller joins the successor").unwrap();
}

#[tokio::test]
async fn invalidated_bucket_validation_discards_late_success_and_late_failure() {
    let caches = BucketValidationCaches::default();
    let old = caches.register();
    let new = caches.register();
    for existed_before in [true, false] {
        let calls = Cell::new(0);
        let release = Notify::new();
        let lookup = || async {
            calls.set(calls.get() + 1);
            let exists = if calls.get() == 1 {
                release.notified().await;
                existed_before
            } else {
                !existed_before
            };
            if exists { Ok(()) } else { Err(StorageError::VolumeNotFound) }
        };

        let mut leader = Box::pin(old.validate("same-name", lookup));
        assert!(poll!(leader.as_mut()).is_pending());
        new.validate("same-name", || ready(Ok(()))).now_or_never().unwrap().unwrap();
        caches.invalidate("same-name");
        let mut after_mutation = Box::pin(old.validate("same-name", lookup));
        assert!(poll!(after_mutation.as_mut()).is_pending());
        assert_eq!(calls.get(), 1, "wait for the superseded probe to retire");
        release.notify_waiters();
        assert_eq!(leader.now_or_never().unwrap().is_ok(), !existed_before);
        assert_eq!(after_mutation.now_or_never().unwrap().is_ok(), !existed_before);
        let observed = new.validate("same-name", || ready(Err(StorageError::VolumeNotFound))).await;
        assert!(matches!(*observed.unwrap_err(), StorageError::VolumeNotFound));
        caches.invalidate("same-name");
    }
}

#[tokio::test]
async fn bucket_validation_tracks_namespace_changes_and_isolated_store_instances() {
    let (_disks_a, first) = metadata_sys::test_support::isolated_store_over_temp_disks().await;
    let (_disks_b, second) = metadata_sys::test_support::isolated_store_over_temp_disks().await;
    metadata_sys::init_bucket_metadata_sys(first.clone(), Vec::new()).await;
    metadata_sys::init_bucket_metadata_sys(second.clone(), Vec::new()).await;
    let bucket = "validation-lifecycle";
    first.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
    first.validate_bucket_exists(bucket).await.unwrap();
    let absent = second.validate_bucket_exists(bucket).await.unwrap_err();
    assert!(matches!(*absent, StorageError::VolumeNotFound));
    first.delete_bucket(bucket, &DeleteBucketOptions::default()).await.unwrap();
    let deleted = first.validate_bucket_exists(bucket).await.unwrap_err();
    assert!(matches!(*deleted, StorageError::VolumeNotFound));
    first.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
    first.validate_bucket_exists(bucket).await.unwrap();
}

#[tokio::test]
async fn confirmed_peer_delete_invalidates_bucket_validation_even_without_cached_metadata() {
    let (_disks, store) = metadata_sys::test_support::isolated_store_over_temp_disks().await;
    metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let bucket = "peer-removed-bucket";
    // Model a peer that still has a positive S3 check for a now-absent directory.
    let cache = store
        .bucket_validation
        .get_or_init(|| store.ctx.bucket_validation_caches.register());
    cache.validate(bucket, || ready(Ok(()))).await.unwrap();
    store.validate_bucket_exists(bucket).await.unwrap();

    metadata_sys::remove_bucket_metadata_if_absent(store.clone(), bucket)
        .await
        .unwrap();
    assert!(matches!(
        *store.validate_bucket_exists(bucket).await.unwrap_err(),
        StorageError::VolumeNotFound
    ));
}
