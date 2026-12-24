// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Reclaims scanner caches that outlived their bucket.
//!
//! Bucket deletion removes the bucket's metadata prefix once. A scanner cache
//! save that was not fenced against the deletion could land afterwards and
//! recreate the prefix, and no later operation names a bucket that is gone.
//! Nodes without that fence keep producing such prefixes during a rolling
//! upgrade, so this runs at every scanner leadership term.

use super::bucket::await_bucket_namespace_operation;
use super::*;
use crate::data_usage::DATA_USAGE_CACHE_NAME;
use crate::disk::error::DiskError;
use crate::disk::{BUCKET_META_PREFIX, HEAL_REPLACEMENT_RECOVERY_DIR, RUSTFS_META_BUCKET};
use crate::storage_api_contracts::bucket::BUCKET_LIFECYCLE_LOCK_OBJECT;
use crate::storage_api_contracts::namespace::NamespaceLocking as _;
use rustfs_data_usage::BUCKET_SCAN_PROGRESS_OBJECT_NAME;
use std::collections::{BTreeSet, HashSet};

/// Whether `entry`, directly below a bucket's metadata prefix, belongs to the
/// scanner alone. Everything it owns there can be rebuilt by another scan.
fn is_scanner_cache_entry(entry: &str) -> bool {
    let Some(entry) = entry.strip_suffix('/') else {
        return false;
    };
    entry == BUCKET_SCAN_PROGRESS_OBJECT_NAME
        || entry.strip_prefix(DATA_USAGE_CACHE_NAME).is_some_and(|suffix| {
            let suffix = suffix.strip_suffix(".pages").unwrap_or(suffix);
            suffix.is_empty() || suffix == ".bkp"
        })
}

impl ECStore {
    /// Remove metadata prefixes that hold nothing but scanner caches of deleted
    /// buckets, and return how many were removed. Cancellation takes effect
    /// between buckets, never inside a removal.
    ///
    /// # Errors
    /// Returns an error when the live buckets or the prefixes cannot be listed.
    /// A single bucket that cannot be proven deleted is left for the next run.
    pub fn reclaim_deleted_bucket_caches<'a>(
        &'a self,
        cancel: &'a CancellationToken,
    ) -> futures::future::BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            if self.ctx.lock_manager().is_disabled() {
                return Ok(0);
            }
            let mut candidates = BTreeSet::new();
            for set in self.all_set_disks() {
                for disk in set.disk_inventory().await.into_iter().flatten() {
                    candidates.extend(list_metadata_dir(&disk, BUCKET_META_PREFIX).await?);
                }
            }
            // Listed after the prefixes, so a bucket created in between is live here.
            let live: HashSet<String> = self
                .list_bucket_for_scanner(&BucketOptions::default())
                .await?
                .buckets
                .into_iter()
                .map(|bucket| bucket.name)
                .collect();

            let mut reclaimed = 0;
            for entry in &candidates {
                if cancel.is_cancelled() {
                    break;
                }
                // Heal keeps plain resume files next to the bucket directories.
                let Some(bucket) = entry.strip_suffix('/') else {
                    continue;
                };
                if live.contains(bucket)
                    || bucket == HEAL_REPLACEMENT_RECOVERY_DIR
                    || utils::is_reserved_or_invalid_bucket(bucket, false)
                {
                    continue;
                }
                match self.reclaim_deleted_bucket_cache(bucket).await {
                    Ok(true) => reclaimed += 1,
                    Ok(false) => {}
                    Err(error) => debug!(bucket, %error, "Deleted bucket cache reclaim deferred"),
                }
            }
            Ok(reclaimed)
        })
    }

    async fn reclaim_deleted_bucket_cache(&self, bucket: &str) -> Result<bool> {
        // The bucket lifecycle write lock excludes creation of the same name and
        // every fenced cache save. A holder is using the name: leave it alone.
        let guard = match self
            .new_ns_lock(bucket, BUCKET_LIFECYCLE_LOCK_OBJECT)
            .await?
            .get_write_lock_quiet(Duration::ZERO)
            .await
        {
            Ok(guard) => guard,
            Err(rustfs_lock::LockError::Timeout { .. } | rustfs_lock::LockError::AlreadyLocked { .. }) => return Ok(false),
            Err(error) => return Err(Error::Lock(error)),
        };
        // Every drive must answer: an unreachable one could still hold the bucket.
        self.ensure_bucket_volume_absent_on_all_sets(bucket).await?;
        let prefix = format!("{BUCKET_META_PREFIX}/{bucket}");
        let mut found = false;
        for set in self.all_set_disks() {
            for disk in set.disk_inventory().await.into_iter().flatten() {
                let entries = list_metadata_dir(&disk, &prefix).await?;
                if !entries.iter().all(|entry| is_scanner_cache_entry(entry)) {
                    return Ok(false);
                }
                found |= !entries.is_empty();
            }
        }
        if !found {
            return Ok(false);
        }
        await_bucket_namespace_operation(
            Some(&guard),
            bucket,
            "deleted bucket cache reclaim",
            self.delete_all(RUSTFS_META_BUCKET, &prefix),
        )
        .await?;
        Ok(true)
    }
}

async fn list_metadata_dir(disk: &crate::disk::DiskStore, path: &str) -> Result<Vec<String>> {
    match disk.list_dir("", RUSTFS_META_BUCKET, path, -1).await {
        Ok(entries) => Ok(entries),
        Err(DiskError::FileNotFound | DiskError::PathNotFound | DiskError::VolumeNotFound) => Ok(Vec::new()),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_scanner_entries_are_reclaimable() {
        for entry in [
            ".usage-cache.bin/",
            ".usage-cache.bin.bkp/",
            ".usage-cache.bin.pages/",
            ".usage-cache.bin.bkp.pages/",
            ".usage-progress.json/",
        ] {
            assert!(is_scanner_cache_entry(entry), "{entry}");
        }
        for entry in [
            ".metadata.bin/",
            ".bucket-incarnation/",
            ".usage-cache.bin",
            ".usage-cache.bin.old/",
            ".usage-cache/",
            ".usage-progress.json.bkp/",
            "policy.json/",
            "",
        ] {
            assert!(!is_scanner_cache_entry(entry), "{entry}");
        }
    }
}
