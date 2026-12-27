// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Reclaims bucket metadata that outlived its bucket.
//!
//! Bucket deletion removes the bucket's metadata prefix once. A scanner cache
//! save or a repair of the bucket's identity that was not fenced against the
//! deletion could land afterwards and recreate the prefix, and no later
//! operation names a bucket that is gone. An identity that is readable again
//! even blocks creating a bucket with the same name. Nodes without those fences
//! keep producing such prefixes during a rolling upgrade, so this runs at every
//! scanner leadership term.

use super::bucket::await_bucket_namespace_operation;
use super::*;
use crate::bucket::metadata::{BUCKET_INCARNATION_FILE, load_bucket_incarnation};
use crate::bucket::{metadata_sys, retirement};
use crate::data_usage::DATA_USAGE_CACHE_NAME;
use crate::disk::error::DiskError;
use crate::disk::{BUCKET_META_PREFIX, HEAL_REPLACEMENT_RECOVERY_DIR, RUSTFS_META_BUCKET};
use crate::storage_api_contracts::bucket::BUCKET_LIFECYCLE_LOCK_OBJECT;
use crate::storage_api_contracts::namespace::NamespaceLocking as _;
use rustfs_data_usage::BUCKET_SCAN_PROGRESS_OBJECT_NAME;
use std::collections::{BTreeSet, HashSet};

/// How long the sweep waits for one name. It must be positive: the distributed
/// lock asks no voter once its deadline has passed.
const RECLAIM_LOCK_TIMEOUT: Duration = Duration::from_secs(1);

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

fn is_bucket_identity_entry(entry: &str) -> bool {
    entry.strip_suffix('/') == Some(BUCKET_INCARNATION_FILE)
}

impl ECStore {
    /// Remove metadata prefixes of deleted buckets that hold nothing but scanner
    /// caches and the identity of a retired generation, and return how many were
    /// removed. Cancellation takes effect between buckets, never inside a removal.
    ///
    /// # Errors
    /// Returns an error when the live buckets or the prefixes cannot be listed.
    /// A single bucket that cannot be proven deleted is left for the next run.
    pub fn reclaim_deleted_bucket_metadata<'a>(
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
                match self.reclaim_deleted_bucket_prefix(bucket).await {
                    Ok(true) => reclaimed += 1,
                    Ok(false) => {}
                    Err(error) => debug!(bucket, %error, "Deleted bucket metadata reclaim deferred"),
                }
            }
            Ok(reclaimed)
        })
    }

    async fn reclaim_deleted_bucket_prefix(&self, bucket: &str) -> Result<bool> {
        // The bucket lifecycle write lock excludes creation of the same name and
        // every fenced cache save and repair. A holder is using the name: leave it alone.
        let guard = match self
            .new_ns_lock(bucket, BUCKET_LIFECYCLE_LOCK_OBJECT)
            .await?
            .get_write_lock_quiet(RECLAIM_LOCK_TIMEOUT)
            .await
        {
            Ok(guard) => guard,
            Err(rustfs_lock::LockError::Timeout { .. } | rustfs_lock::LockError::AlreadyLocked { .. }) => return Ok(false),
            Err(error) => return Err(Error::Lock(error)),
        };
        // Every drive must answer: an unreachable one could still hold the bucket.
        self.ensure_bucket_volume_absent_on_all_sets(bucket).await?;
        let prefix = format!("{BUCKET_META_PREFIX}/{bucket}");
        let mut entries = BTreeSet::new();
        for set in self.all_set_disks() {
            for disk in set.disk_inventory().await.into_iter().flatten() {
                entries.extend(list_metadata_dir(&disk, &prefix).await?);
            }
        }
        if entries.is_empty()
            || !entries
                .iter()
                .all(|entry| is_scanner_cache_entry(entry) || is_bucket_identity_entry(entry))
        {
            return Ok(false);
        }
        if entries.iter().any(|entry| is_bucket_identity_entry(entry)) && !self.is_leftover_identity_retired(bucket).await? {
            return Ok(false);
        }
        await_bucket_namespace_operation(
            Some(&guard),
            bucket,
            "deleted bucket metadata reclaim",
            self.delete_all(RUSTFS_META_BUCKET, &prefix),
        )
        .await?;
        Ok(true)
    }

    /// Whether the identity left below a bucket's metadata prefix has a durable
    /// retirement record. The caller holds the bucket lifecycle write lock and
    /// has proven that no drive has the bucket.
    ///
    /// Without that record the bucket was not deleted through RustFS, and its
    /// identity is what an administrator needs to recover the name.
    async fn is_leftover_identity_retired(&self, bucket: &str) -> Result<bool> {
        let store = metadata_sys::object_store_in(&self.ctx).await?;
        if let Some(identity) = load_bucket_incarnation(Arc::clone(&store), bucket).await? {
            return retirement::is_retired(store, bucket, identity).await;
        }
        // Too few copies are left to read which generation they name. They grant
        // no authority any more; a deletion on record explains where they are from.
        let records = retirement::records_prefix(bucket);
        let mut generations = BTreeSet::new();
        for set in self.all_set_disks() {
            for disk in set.disk_inventory().await.into_iter().flatten() {
                let entries = list_metadata_dir(&disk, &records).await?;
                generations.extend(entries.iter().filter_map(|entry| retirement::record_generation(entry)));
            }
        }
        for generation in generations {
            if retirement::is_retired(Arc::clone(&store), bucket, generation).await? {
                return Ok(true);
            }
        }
        Ok(false)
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
        assert!(is_bucket_identity_entry(".bucket-incarnation/"));
        for entry in [".bucket-incarnation", ".bucket-incarnation.bkp/", ".metadata.bin/", ""] {
            assert!(!is_bucket_identity_entry(entry), "{entry}");
        }
    }
}
