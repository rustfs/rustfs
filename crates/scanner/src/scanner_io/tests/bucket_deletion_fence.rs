// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A bucket cache save must not outlive the bucket whose metadata prefix it
//! writes: deletion removes that prefix once and nothing sweeps it afterwards.

use super::*;
use crate::storage_api::owner::{PutObjectCommitBarrier, PutObjectCommitPause, ecstore_get_lock_acquire_timeout};
use crate::storage_api::scan::BUCKET_LIFECYCLE_LOCK_OBJECT;

const BUCKET: &str = "deletion-fence";

static DELETE_BEFORE_FENCE: StdMutex<Option<(String, Arc<ECStore>)>> = StdMutex::new(None);

/// Delete `bucket` when its next cache save is about to take the bucket fence,
/// which is after the walk that produced the cache has finished.
pub(crate) fn delete_before_fence(store: &Arc<ECStore>, bucket: &str) {
    *DELETE_BEFORE_FENCE.lock().expect("deletion hook") = Some((bucket.to_owned(), store.clone()));
}

pub(crate) async fn before_fence(bucket: &str) {
    let store = {
        let mut hook = DELETE_BEFORE_FENCE.lock().expect("deletion hook");
        hook.take_if(|(target, _)| target == bucket).map(|(_, store)| store)
    };
    if let Some(store) = store {
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("delete the walked bucket before its save");
    }
}

pub(crate) fn deletion_happened() -> bool {
    DELETE_BEFORE_FENCE.lock().expect("deletion hook").is_none()
}

struct Fixture {
    directory: tempfile::TempDir,
    store: Arc<ECStore>,
    set: Arc<SetDisks>,
    epoch: u64,
}

impl Fixture {
    async fn new() -> Self {
        let (directory, store) = setup_local_scanner_store(1, 4).await;
        let set = store.pools[0].disk_set[0].clone();
        let epoch = scanner_publication_epoch(set.clone())
            .await
            .expect("fixture publication epoch");
        let fixture = Self {
            directory,
            store,
            set,
            epoch,
        };
        fixture.create_bucket().await;
        fixture
    }

    async fn create_bucket(&self) {
        self.store
            .make_bucket(BUCKET, &MakeBucketOptions::default())
            .await
            .expect("create fixture bucket");
    }

    async fn delete_bucket(&self) {
        self.store
            .delete_bucket(BUCKET, &DeleteBucketOptions::default())
            .await
            .expect("delete fixture bucket");
    }

    /// The result of a finished bucket walk, together with the revisions it loaded before walking.
    async fn scanned_cache(&self, identified: bool) -> (Arc<DataUsageCache>, DataUsageCacheRevisions) {
        let identity = scanner_bucket_checkpoint_identity(&self.set, BUCKET, self.epoch, 7, HealScanMode::Normal)
            .await
            .expect("bucket identity lookup")
            .expect("bucket identity");
        let mut cache = DataUsageCache::default();
        cache.info.name = BUCKET.to_string();
        cache.info.next_cycle = 1;
        cache.info.snapshot_complete = true;
        cache.info.scan_identity = identified.then_some(identity);
        cache.replace(BUCKET, "", DataUsageEntry::default());
        let revisions = DataUsageCache::read_revisions(self.set.clone(), &cache_name())
            .await
            .expect("revisions observed before the walk");
        (Arc::new(cache), revisions)
    }

    async fn save(
        &self,
        cache: &Arc<DataUsageCache>,
        revisions: &DataUsageCacheRevisions,
    ) -> std::result::Result<(), StorageError> {
        cache
            .save_final_checkpoint_for_epoch(self.set.clone(), &cache_name(), revisions, self.epoch, CancellationToken::new())
            .await
            .map(drop)
    }

    /// Everything left below the bucket's metadata prefix, across all drives.
    fn metadata_residue(&self) -> Vec<String> {
        let mut residue = Vec::new();
        for drive in 0..4 {
            let root = self
                .directory
                .path()
                .join(format!("pool0-disk{drive}"))
                .join(RUSTFS_META_BUCKET)
                .join(BUCKET_META_PREFIX)
                .join(BUCKET);
            if let Ok(entries) = std::fs::read_dir(&root) {
                residue.push(root.display().to_string());
                residue.extend(entries.map(|entry| entry.expect("residue entry").path().display().to_string()));
            }
        }
        residue
    }

    async fn lifecycle_write_lock(&self, timeout: Duration) -> std::result::Result<rustfs_lock::NamespaceLockGuard, LockError> {
        self.store
            .new_ns_lock(BUCKET, BUCKET_LIFECYCLE_LOCK_OBJECT)
            .await
            .expect("bucket lifecycle lock")
            .get_write_lock_quiet(timeout)
            .await
    }
}

fn cache_name() -> String {
    format!("{BUCKET}/{DATA_USAGE_CACHE_NAME}")
}

#[tokio::test]
#[serial]
async fn cache_save_after_bucket_deletion_leaves_no_metadata_behind() {
    for identified in [true, false] {
        let fixture = Fixture::new().await;
        let (cache, revisions) = fixture.scanned_cache(identified).await;
        fixture.delete_bucket().await;
        assert!(fixture.metadata_residue().is_empty(), "deletion must start from a clean prefix");

        let error = fixture
            .save(&cache, &revisions)
            .await
            .expect_err("a deleted bucket has no cache to publish");
        wait_for_namespace_commit_tails(&fixture.store).await;

        assert!(matches!(&error, StorageError::BucketNotFound(bucket) if bucket == BUCKET), "{error:?}");
        assert_eq!(fixture.metadata_residue(), Vec::<String>::new(), "identified={identified}");
    }
}

#[tokio::test]
#[serial]
async fn cache_save_cannot_cross_into_a_recreated_bucket() {
    let fixture = Fixture::new().await;
    let (old_cache, old_revisions) = fixture.scanned_cache(true).await;
    fixture.delete_bucket().await;
    fixture.create_bucket().await;

    let error = fixture
        .save(&old_cache, &old_revisions)
        .await
        .expect_err("the predecessor's cache must not reach its successor");
    assert!(matches!(&error, StorageError::BucketNotFound(bucket) if bucket == BUCKET), "{error:?}");

    let (new_cache, new_revisions) = fixture.scanned_cache(true).await;
    assert_eq!(new_revisions, old_revisions, "the successor still has no cache");
    fixture
        .save(&new_cache, &new_revisions)
        .await
        .expect("the successor publishes its own cache");
}

#[tokio::test]
#[serial]
async fn cancelled_cache_save_holds_off_bucket_deletion_until_its_commit_ends() {
    let fixture = Fixture::new().await;
    let (cache, revisions) = fixture.scanned_cache(true).await;
    let object = format!("{BUCKET_META_PREFIX}/{}", cache_name());
    // The commit owner is already detached here, so dropping the save cannot stop its rename.
    let barrier = PutObjectCommitBarrier::install(RUSTFS_META_BUCKET, &object, PutObjectCommitPause::BeforeQuotaRename);
    {
        let mut save = std::pin::pin!(fixture.save(&cache, &revisions));
        tokio::select! {
            result = &mut save => panic!("the save must stop at the commit barrier: {result:?}"),
            () = barrier.wait_until_paused() => {}
        }
    }

    assert!(
        fixture.lifecycle_write_lock(Duration::ZERO).await.is_err(),
        "deletion must not start while an abandoned cache commit can still rename"
    );
    barrier.release();
    drop(barrier);
    drop(
        fixture
            .lifecycle_write_lock(ecstore_get_lock_acquire_timeout())
            .await
            .expect("the finished commit releases the bucket"),
    );

    fixture.delete_bucket().await;
    wait_for_namespace_commit_tails(&fixture.store).await;
    assert_eq!(fixture.metadata_residue(), Vec::<String>::new());
}
