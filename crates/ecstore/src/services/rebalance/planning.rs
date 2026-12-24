use super::{DiskStat, Error, Result};
use crate::bucket::metadata_sys::find_bucket_incarnation_id_in;
use crate::bucket::utils::is_meta_bucketname;
use crate::cache_value::metacache_set::{ListPathRawOptions, list_path_raw};
use crate::core::pools::PoolMeta;
use crate::data_usage::{DATA_USAGE_CACHE_NAME, DATA_USAGE_ROOT, load_data_usage_cache};
use crate::set_disk::SetDisks;
use crate::store::ECStore;
use futures::{StreamExt, TryStreamExt, future::BoxFuture, stream};
use rustfs_filemeta::{MetaCacheEntry, MetadataResolutionParams};
use rustfs_madmin::StorageInfo;
use std::sync::{
    Arc,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
mod tests;
mod usage;

// Each listing already fans out across every readable disk in its set.
const SET_WALK_CONCURRENCY: usize = 4;
const STATUS_SAMPLE_LIMIT: usize = 50_000;

#[derive(Debug)]
pub(super) struct RebalancePlan {
    pub(super) stats: Vec<DiskStat>,
    suspended: Vec<bool>,
}

impl RebalancePlan {
    #[cfg(test)]
    pub(super) fn from_stats(stats: Vec<DiskStat>) -> Self {
        Self {
            suspended: vec![false; stats.len()],
            stats,
        }
    }

    pub(super) fn validate_pools(&self, current: &PoolMeta) -> Result<()> {
        // Eligibility affects both the inventory and the drive median used
        // to normalize root disks. Either transition invalidates this plan.
        if self
            .suspended
            .iter()
            .enumerate()
            .any(|(idx, skipped)| *skipped != current.is_suspended(idx))
        {
            return Err(Error::PreconditionFailed);
        }
        Ok(())
    }
}

impl ECStore {
    // A completed Scanner pass may predate writes or deletions, regardless
    // of its size. Only the status path below may consume that snapshot.
    pub(super) fn prepare_rebalance_plan<'a>(
        &'a self,
        buckets: &'a [String],
        pools: &'a PoolMeta,
        storage: &'a StorageInfo,
    ) -> BoxFuture<'a, Result<RebalancePlan>> {
        Box::pin(async move {
            let mut identities = Vec::with_capacity(buckets.len());
            for bucket in buckets {
                identities.push(find_bucket_incarnation_id_in(&self.ctx, bucket).await?);
            }
            let stats = self.plan_rebalance_disk_stats_for_pools(buckets, storage, pools).await?;

            // The admin inventory can change while walking large sets. Keep
            // these reads outside the activation locks, like the walk itself.
            if self.list_rebalance_buckets(pools).await? != buckets {
                return Err(Error::PreconditionFailed);
            }
            for (bucket, expected) in buckets.iter().zip(identities) {
                if find_bucket_incarnation_id_in(&self.ctx, bucket).await? != expected {
                    return Err(Error::PreconditionFailed);
                }
            }
            Ok(stats)
        })
    }

    #[cfg(test)]
    pub(super) async fn plan_rebalance_disk_stats(&self, buckets: &[String], storage: &StorageInfo) -> Result<RebalancePlan> {
        let pools = self.pool_meta.read().await.clone();
        self.plan_rebalance_disk_stats_for_pools(buckets, storage, &pools).await
    }

    async fn plan_rebalance_disk_stats_for_pools(
        &self,
        buckets: &[String],
        storage: &StorageInfo,
        pools: &PoolMeta,
    ) -> Result<RebalancePlan> {
        let capacities = self.rebalance_pool_capacities(storage, Some(pools));
        let buckets = user_buckets(buckets);
        let suspended = (0..self.pools.len()).map(|idx| pools.is_suspended(idx)).collect::<Vec<_>>();
        let mut totals = vec![0_u64; self.pools.len()];
        let mut jobs = Vec::new();
        for (idx, pool) in self.pools.iter().enumerate() {
            if suspended[idx] {
                continue;
            }
            for set in &pool.disk_set {
                let buckets = &buckets;
                jobs.push(async move {
                    let bytes = usage::measure_set_usage(set, buckets).await?;
                    Ok::<_, Error>((idx, bytes))
                });
            }
        }
        let mut walks = stream::iter(jobs).buffer_unordered(SET_WALK_CONCURRENCY);
        while let Some((idx, bytes)) = walks.try_next().await? {
            totals[idx] = totals[idx].checked_add(bytes).ok_or(Error::FileCorrupt)?;
        }
        let stats = capacities
            .into_iter()
            .zip(totals)
            .map(|(capacity, used)| pool_stat(capacity, used))
            .collect();
        Ok(RebalancePlan { stats, suspended })
    }

    pub(super) async fn sample_rebalance_disk_stats(&self, buckets: &[String], storage: &StorageInfo) -> Vec<DiskStat> {
        let capacities = self.rebalance_pool_capacities(storage, None);
        let buckets = user_buckets(buckets);
        let mut stats = Vec::with_capacity(capacities.len());
        for (pool, capacity) in self.pools.iter().zip(capacities) {
            let mut used = 0_u64;
            if capacity != 0 {
                for set in &pool.disk_set {
                    used = used.saturating_add(sample_set_usage(set, &buckets).await);
                }
            }
            stats.push(pool_stat(capacity, used));
        }
        stats
    }

    fn rebalance_pool_capacities(&self, storage: &StorageInfo, pools: Option<&PoolMeta>) -> Vec<u64> {
        fn median_u64(values: &mut [u64]) -> Option<u64> {
            if values.is_empty() {
                return None;
            }
            values.sort_unstable();
            Some(values[values.len() / 2])
        }

        let mut capacities = vec![0; self.pools.len()];

        let mut disks_by_pool = vec![Vec::new(); self.pools.len()];
        let mut cluster_non_root = Vec::new();
        for disk in &storage.disks {
            let Ok(idx) = usize::try_from(disk.pool_index) else {
                continue;
            };
            let Some(disks) = disks_by_pool.get_mut(idx) else {
                continue;
            };
            if pools.is_some_and(|meta| meta.is_suspended(idx)) {
                continue;
            }
            disks.push(disk);
            if !disk.root_disk && disk.total_space > 0 {
                cluster_non_root.push(disk.total_space);
            }
        }
        let cluster_median = median_u64(&mut cluster_non_root);

        for (pool_idx, (pool, pool_disks)) in self.pools.iter().zip(disks_by_pool).enumerate() {
            // Missing slots can be estimated, but a pool of unknown peer
            // placeholders must not inherit another pool's capacity.
            if !pool_disks.iter().any(|disk| disk.total_space > 0) {
                continue;
            }

            let mut non_root = pool_disks
                .iter()
                .filter(|disk| !disk.root_disk && disk.total_space > 0)
                .map(|disk| disk.total_space)
                .collect::<Vec<_>>();
            let mut all_pos = pool_disks
                .iter()
                .filter(|disk| disk.total_space > 0)
                .map(|disk| disk.total_space)
                .collect::<Vec<_>>();
            let median_drive_total = median_u64(&mut non_root)
                .or(cluster_median)
                .or_else(|| median_u64(&mut all_pos))
                .unwrap_or(0);

            let expected_drives: usize = pool.disk_set.iter().map(|set| set.set_drive_count).sum();
            let mut pool_capacity = 0_u64;
            for disk in &pool_disks {
                let effective_total = if median_drive_total > 0
                    && ((disk.root_disk && cluster_median.is_some())
                        || disk.total_space == 0
                        || disk.total_space > median_drive_total.saturating_mul(2))
                {
                    median_drive_total
                } else {
                    disk.total_space
                };
                pool_capacity = pool_capacity.saturating_add(effective_total);
            }
            if median_drive_total > 0 && pool_disks.len() < expected_drives {
                let missing = u64::try_from(expected_drives - pool_disks.len()).unwrap_or(0);
                pool_capacity = pool_capacity.saturating_add(missing.saturating_mul(median_drive_total));
            }

            capacities[pool_idx] = pool_capacity;
        }
        capacities
    }
}

fn user_buckets(buckets: &[String]) -> Vec<String> {
    buckets.iter().filter(|name| !is_meta_bucketname(name)).cloned().collect()
}

fn pool_stat(total_space: u64, used: u64) -> DiskStat {
    DiskStat {
        total_space,
        available_space: total_space.saturating_sub(used),
    }
}

async fn sample_set_usage(set: &SetDisks, buckets: &[String]) -> u64 {
    if let Ok(cache) = load_data_usage_cache(set, DATA_USAGE_CACHE_NAME).await {
        let info = cache.dui(DATA_USAGE_ROOT, &[]);
        if info.is_complete_bucket_usage_snapshot() {
            let width = u64::try_from(set.set_drive_count.max(1)).unwrap_or(1);
            let parity = u64::try_from(set.default_parity_count).unwrap_or(0);
            return info
                .objects_total_size
                .saturating_mul(width)
                .div_ceil(width.saturating_sub(parity).max(1))
                .saturating_add(info.objects_total_count.saturating_mul(4096));
        }
    }

    let (online, _) = set.get_online_disks_with_healing(false).await;
    let disks: Vec<_> = online.into_iter().map(Some).collect();
    let width = set.set_drive_count;
    let quorum = width.div_ceil(2).max(1);
    let sampled_bytes = Arc::new(AtomicU64::new(0));
    let entries = Arc::new(AtomicUsize::new(0));
    for bucket in buckets {
        if disks.is_empty() || entries.load(Ordering::Relaxed) >= STATUS_SAMPLE_LIMIT {
            break;
        }
        let cancel = CancellationToken::new();
        let resolver = MetadataResolutionParams {
            dir_quorum: quorum,
            obj_quorum: quorum,
            bucket: bucket.clone(),
            ..Default::default()
        };
        let record = {
            let bytes = Arc::clone(&sampled_bytes);
            let count = Arc::clone(&entries);
            let bucket = bucket.clone();
            let cancel = cancel.clone();
            move |entry: MetaCacheEntry| {
                if entry.is_object() {
                    let size = usage::entry_usage_bytes(&entry, &bucket, width).unwrap_or(4096);
                    bytes.fetch_add(size, Ordering::Relaxed);
                    if count.fetch_add(1, Ordering::Relaxed) + 1 >= STATUS_SAMPLE_LIMIT {
                        cancel.cancel();
                    }
                }
            }
        };
        let agreed = record.clone();
        let _ = list_path_raw(
            cancel,
            ListPathRawOptions {
                disks: disks.clone(),
                bucket: bucket.clone(),
                recursive: true,
                min_disks: quorum,
                skip_walkdir_total_timeout: true,
                agreed: Some(Box::new(move |entry| {
                    agreed(entry);
                    Box::pin(async { Ok(()) })
                })),
                partial: Some(Box::new(move |entries, _| {
                    if let Some(entry) = entries.resolve(resolver.clone()) {
                        record(entry);
                    }
                    Box::pin(async {})
                })),
                ..Default::default()
            },
        )
        .await;
    }
    sampled_bytes.load(Ordering::Relaxed)
}
