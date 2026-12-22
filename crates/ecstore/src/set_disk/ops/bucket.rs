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

//! `BucketOperations` for `SetDisks`.
//!
//! P4 of the SetDisks God-Object split (tracking backlog#815, issue #819).
//! Relocated verbatim from `set_disk/mod.rs`; the contract stays implemented
//! `for SetDisks`, so its associated-type bounds are unchanged and runtime
//! behavior is the same.

use super::super::{
    BUCKET_OP_IGNORED_ERRS, BucketInfo, BucketOperations, BucketOptions, DeleteBucketOptions, DiskError, Error, HashMap,
    MakeBucketOptions, Result, SetDisks, is_reserved_or_invalid_bucket, join_all, reduce_read_quorum_errs,
    reduce_write_quorum_errs,
};
use crate::api::bucket::metadata_sys;
use crate::disk::{DiskAPI, DiskStore, VolumeInfo};
use futures::{Stream, StreamExt, stream::FuturesUnordered};
use std::time::Duration;

const MAKE_BUCKET_POST_QUORUM_GRACE: Duration = Duration::from_millis(300);

#[derive(Clone, Copy)]
pub(crate) enum BucketInfoQuorum {
    Read,
    Write,
    HealCandidates,
}

async fn stat_bucket_volume(disk: Option<DiskStore>, bucket: &str) -> crate::disk::error::Result<VolumeInfo> {
    match disk {
        Some(disk) => disk.stat_volume(bucket).await,
        None => Err(DiskError::DiskNotFound),
    }
}

async fn collect_bucket_presence(
    mut probes: impl Stream<Item = crate::disk::error::Result<()>> + Unpin,
    disk_count: usize,
) -> Result<()> {
    let required = disk_count.div_ceil(2).max(1);
    let mut successes = 0;
    let mut errors = Vec::new();
    while let Some(result) = probes.next().await {
        match result {
            Ok(()) => {
                successes += 1;
                // The reducer favors success on ties, so the remaining disks
                // cannot change this decision. Presence doesn't use timestamps.
                if successes == required {
                    return Ok(());
                }
            }
            Err(err) => errors.push(Some(err)),
        }
    }
    errors.resize_with(errors.len() + successes, || None);
    Err(reduce_read_quorum_errs(&errors, BUCKET_OP_IGNORED_ERRS, required)
        .unwrap_or(DiskError::ErasureReadQuorum)
        .into())
}

async fn collect_make_bucket_quorum<F>(
    mut pending: FuturesUnordered<F>,
    disk_count: usize,
    post_quorum_grace: Duration,
) -> Result<()>
where
    F: std::future::Future<Output = crate::disk::error::Result<()>>,
{
    let write_quorum = (disk_count / 2) + 1;
    let mut errs: Vec<Option<DiskError>> = Vec::with_capacity(disk_count);
    let mut successes = 0usize;

    while let Some(result) = pending.next().await {
        match result {
            Ok(()) => {
                successes += 1;
                errs.push(None);
                // Because `write_quorum = (disk_count / 2) + 1` is a strict majority,
                // once `successes >= write_quorum` no remaining disk outcome can overturn
                // `reduce_write_quorum_errs`.
                if successes >= write_quorum {
                    break;
                }
            }
            Err(err) => errs.push(Some(err)),
        }
    }

    if successes >= write_quorum {
        if !pending.is_empty() {
            let grace = tokio::time::sleep(post_quorum_grace);
            tokio::pin!(grace);
            loop {
                tokio::select! {
                    biased;
                    next = pending.next() => {
                        if next.is_none() {
                            break;
                        }
                    }
                    () = &mut grace => {
                        break;
                    }
                }
            }
        }
        // Cancel any remaining straggler `make_volume` futures in-place rather
        // than detaching them: `LocalDisk::make_volume` pairs this drop-cancel
        // with a per-volume native mutation fence (cancel flag + delete epoch
        // checked inside the blocking worker before mkdir) so an already-submitted
        // native worker cannot recreate a volume after a subsequent `delete_bucket`.
        // Normal bucket heal/MRF reconciles missing volume directories on slow
        // drives only while the bucket still exists on quorum.
        drop(pending);
        return Ok(());
    }

    if let Some(err) = reduce_write_quorum_errs(&errs, BUCKET_OP_IGNORED_ERRS, write_quorum) {
        return Err(err.into());
    }

    Ok(())
}

// Keep the make-bucket quorum select loop off SetDisks::make_bucket's polling frame.
#[inline(never)]
fn box_make_bucket_quorum<'a, F>(
    make_future: impl FnOnce() -> F,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = F::Output> + Send + 'a>>
where
    F: std::future::Future + Send + 'a,
{
    Box::pin(make_future())
}

impl SetDisks {
    /// A single uncertain drive can hide a file, even after the namespace
    /// quorum has decided absence. Inspect every present volume physically.
    pub(crate) async fn has_only_empty_subquorum_volumes(&self, bucket: &str) -> Result<bool> {
        let disks = self.disk_inventory().await;
        if disks.is_empty() || disks.len() != self.set_drive_count {
            return Err(Error::ErasureReadQuorum);
        }
        let read_quorum = disks.len().div_ceil(2);
        let volumes = futures::future::try_join_all(disks.into_iter().map(|disk| async move {
            let disk = disk.ok_or(DiskError::DiskNotFound)?;
            match disk.stat_volume(bucket).await {
                Ok(_) => disk.is_bucket_directory_empty(bucket).await.map(Some),
                Err(DiskError::VolumeNotFound) => Ok(None),
                Err(err) => Err(err),
            }
        }))
        .await?;
        Ok(!volumes.contains(&Some(false)) && volumes.iter().flatten().count() < read_quorum)
    }

    pub(crate) async fn ensure_no_bucket_files(&self, bucket: &str) -> Result<()> {
        let disks = self.disk_inventory().await;
        if disks.is_empty() {
            return Err(Error::ErasureReadQuorum);
        }
        futures::future::try_join_all(disks.into_iter().map(|disk| async move {
            let disk = disk.ok_or(DiskError::DiskNotFound)?;
            if !disk.is_bucket_directory_empty(bucket).await? {
                return Err(Error::BucketNotEmpty(bucket.to_owned()));
            }
            Ok(())
        }))
        .await?;
        Ok(())
    }

    /// Require proof from every configured disk before retiring a bucket
    /// generation whose visible volume was removed outside the storage API.
    pub(crate) async fn ensure_bucket_volume_absent_on_every_disk(&self, bucket: &str) -> Result<()> {
        let disks = self.disk_inventory().await;
        if disks.is_empty() {
            return Err(Error::ErasureReadQuorum);
        }

        let futures = disks
            .into_iter()
            .map(|disk| async move { stat_bucket_volume(disk, bucket).await.map(|_| ()) });
        let results = join_all(futures).await;
        let mut volume_present = false;
        let mut first_unknown = None;
        for result in results {
            match result {
                Ok(()) => volume_present = true,
                Err(DiskError::VolumeNotFound) => {}
                Err(error) if first_unknown.is_none() => first_unknown = Some(error),
                Err(_) => {}
            }
        }

        if let Some(error) = first_unknown {
            return Err(error.into());
        }
        if volume_present {
            return Err(Error::BucketExists(bucket.to_owned()));
        }
        Ok(())
    }

    pub(crate) async fn check_bucket_presence_at_read_quorum(&self, bucket: &str) -> Result<()> {
        let disks = self.disk_inventory().await;
        let disk_count = disks.len();
        let probes = disks
            .into_iter()
            .map(|disk| async move { stat_bucket_volume(disk, bucket).await.map(|_| ()) })
            .collect::<FuturesUnordered<_>>();
        collect_bucket_presence(probes, disk_count).await
    }

    pub(crate) async fn stat_bucket_with_quorum(&self, bucket: &str, quorum: BucketInfoQuorum) -> Result<BucketInfo> {
        let disks = self.disk_inventory().await;
        let disk_count = disks.len();
        let required = match quorum {
            // Bucket mutations use a majority regardless of object storage
            // class. A namespace read must intersect that majority; object
            // readers still enforce the persisted layout's data-shard quorum.
            BucketInfoQuorum::Read => disk_count.div_ceil(2).max(1),
            BucketInfoQuorum::Write | BucketInfoQuorum::HealCandidates => disk_count / 2 + 1,
        };
        let strict_majority = disk_count / 2 + 1;
        let mut probes = disks
            .into_iter()
            .map(|disk| stat_bucket_volume(disk, bucket))
            .collect::<FuturesUnordered<_>>();
        let mut first_info = None;
        let mut errs = Vec::with_capacity(disk_count);
        let mut successes = 0usize;
        let mut not_found = 0usize;
        let mut remaining = disk_count;
        while let Some(result) = probes.next().await {
            remaining = remaining.saturating_sub(1);
            match result {
                Ok(info) => {
                    successes += 1;
                    if first_info.is_none() {
                        first_info = Some(info);
                    }
                    errs.push(None);
                    // Once enough disks confirm the bucket exists, remaining hung
                    // peers (e.g. SIGSTOP grey failure) cannot overturn quorum.
                    if successes >= required {
                        return first_info
                            .map(|info| BucketInfo {
                                name: info.name,
                                created: info.created,
                                ..Default::default()
                            })
                            .ok_or(Error::VolumeNotFound);
                    }
                }
                Err(err) => {
                    if matches!(err, DiskError::VolumeNotFound) {
                        not_found += 1;
                    }
                    errs.push(Some(err));
                    // If a strict majority reports VolumeNotFound and remaining
                    // disks can no longer reach success quorum, absence is decisive.
                    if not_found >= strict_majority && successes + remaining < required {
                        return Err(Error::VolumeNotFound);
                    }
                }
            }
        }

        let error = match quorum {
            BucketInfoQuorum::Read => reduce_read_quorum_errs(&errs, BUCKET_OP_IGNORED_ERRS, required),
            BucketInfoQuorum::Write | BucketInfoQuorum::HealCandidates => {
                reduce_write_quorum_errs(&errs, BUCKET_OP_IGNORED_ERRS, required)
            }
        };
        if let Some(err) = error {
            return Err(err.into());
        }

        first_info
            .map(|info| BucketInfo {
                name: info.name,
                created: info.created,
                ..Default::default()
            })
            .ok_or(Error::VolumeNotFound)
    }

    pub(crate) async fn list_bucket_for_scanner(&self, _opts: &BucketOptions) -> Result<SetBucketListing> {
        self.list_bucket_with_quorum(BucketInfoQuorum::Write).await
    }

    pub(crate) async fn bucket_needs_reconstruction(&self, bucket: &str) -> Result<bool> {
        let results = join_all(self.disk_inventory().await.into_iter().map(|disk| async move {
            match disk {
                Some(disk) => disk.stat_volume(bucket).await,
                None => Err(DiskError::DiskNotFound),
            }
        }))
        .await;
        let mut present = false;
        let mut missing = false;
        for result in results {
            match result {
                Ok(_) => present = true,
                Err(DiskError::VolumeNotFound) => missing = true,
                Err(error) => return Err(error.into()),
            }
        }
        if !present {
            return Err(Error::VolumeNotFound);
        }
        Ok(missing)
    }

    pub(crate) async fn list_bucket_with_quorum(&self, quorum: BucketInfoQuorum) -> Result<SetBucketListing> {
        let disks = self.disk_inventory().await;
        let write_quorum = (disks.len() / 2) + 1;
        // Discovery uses the same namespace read boundary as stat_bucket.
        // It grants no authority to mutate buckets or accept object reads.
        let required = match quorum {
            BucketInfoQuorum::Read => disks.len().div_ceil(2).max(1),
            BucketInfoQuorum::Write => write_quorum,
            BucketInfoQuorum::HealCandidates => disks.len().max(1),
        };

        let mut futures = Vec::with_capacity(disks.len());
        for disk in disks {
            futures.push(async move {
                match disk {
                    Some(disk) => disk.list_volumes().await,
                    None => Err(DiskError::DiskNotFound),
                }
            });
        }

        let results = join_all(futures).await;
        let all_disks_responded = results.iter().all(|result| result.is_ok());
        let mut topology_complete = all_disks_responded;
        let mut infos = Vec::with_capacity(results.len());
        let mut errs = Vec::with_capacity(results.len());
        for result in results {
            match result {
                Ok(volumes) => {
                    infos.push(Some(volumes));
                    errs.push(None);
                }
                Err(err) => {
                    infos.push(None);
                    errs.push(Some(err));
                }
            }
        }

        let error = match quorum {
            BucketInfoQuorum::Read => reduce_read_quorum_errs(&errs, BUCKET_OP_IGNORED_ERRS, required),
            BucketInfoQuorum::Write | BucketInfoQuorum::HealCandidates => {
                reduce_write_quorum_errs(&errs, BUCKET_OP_IGNORED_ERRS, required)
            }
        };
        if let Some(err) = error {
            return Err(err.into());
        }

        let mut counts: HashMap<String, (usize, BucketInfo)> = HashMap::new();
        for volumes in infos.into_iter().flatten() {
            for volume in volumes {
                if is_reserved_or_invalid_bucket(&volume.name, false) {
                    continue;
                }

                let entry = counts.entry(volume.name.clone()).or_insert((
                    0,
                    BucketInfo {
                        name: volume.name.clone(),
                        created: volume.created,
                        ..Default::default()
                    },
                ));
                entry.0 += 1;
            }
        }

        let mut divergent_buckets = Vec::new();
        let minimum_presence = if matches!(quorum, BucketInfoQuorum::HealCandidates) {
            // Candidate presence is not mutation authority. Every disk must answer,
            // and the heal owner validates the committed generation before recreation.
            1
        } else {
            for (name, (count, _)) in &counts {
                if *count < write_quorum {
                    topology_complete = false;
                    if all_disks_responded {
                        divergent_buckets.push(name.clone());
                    }
                }
            }
            divergent_buckets.sort();
            required
        };
        let mut buckets = counts
            .into_values()
            .filter_map(|(count, bucket)| (count >= minimum_presence).then_some(bucket))
            .collect::<Vec<_>>();
        buckets.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(SetBucketListing {
            buckets,
            all_disks_responded,
            topology_complete,
            divergent_buckets,
        })
    }
}

pub(crate) struct SetBucketListing {
    pub(crate) buckets: Vec<BucketInfo>,
    pub(crate) all_disks_responded: bool,
    pub(crate) topology_complete: bool,
    pub(crate) divergent_buckets: Vec<String>,
}

#[async_trait::async_trait]
impl BucketOperations for SetDisks {
    type Error = Error;

    #[tracing::instrument(level = "trace", skip(self))]
    async fn make_bucket(&self, bucket: &str, opts: &MakeBucketOptions) -> Result<()> {
        let disks = self.disk_inventory().await;
        let disk_count = disks.len();
        let force_create = opts.force_create;

        let pending = disks
            .into_iter()
            .map(|disk| {
                let bucket = bucket.to_string();
                async move {
                    match disk {
                        Some(disk) => match disk.make_volume(&bucket).await {
                            Ok(()) => Ok(()),
                            Err(err) if force_create && matches!(err, DiskError::VolumeExists) => Ok(()),
                            Err(err) => Err(err),
                        },
                        None => Err(DiskError::DiskNotFound),
                    }
                }
            })
            .collect::<FuturesUnordered<_>>();

        box_make_bucket_quorum(move || collect_make_bucket_quorum(pending, disk_count, MAKE_BUCKET_POST_QUORUM_GRACE)).await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn get_bucket_info(&self, bucket: &str, _opts: &BucketOptions) -> Result<BucketInfo> {
        let mut info = self.stat_bucket_with_quorum(bucket, BucketInfoQuorum::Write).await?;
        if let Ok(sys) = metadata_sys::get(bucket).await {
            info.versioning = sys.versioning();
            info.object_locking = sys.object_locking();
        }
        Ok(info)
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn list_bucket(&self, opts: &BucketOptions) -> Result<Vec<BucketInfo>> {
        Ok(self.list_bucket_for_scanner(opts).await?.buckets)
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn delete_bucket(&self, bucket: &str, opts: &DeleteBucketOptions) -> Result<()> {
        let disks = self.disk_inventory().await;
        let write_quorum = (disks.len() / 2) + 1;

        let mut futures = Vec::with_capacity(disks.len());
        for disk in disks.iter().cloned() {
            let bucket = bucket.to_string();
            let force = opts.force;
            futures.push(async move {
                match disk {
                    // Non-force refuses a non-empty bucket (VolumeNotEmpty); only
                    // an explicit force delete removes recursively (backlog#799 B1).
                    Some(disk) => disk.delete_volume(&bucket, force).await,
                    None => Err(DiskError::DiskNotFound),
                }
            });
        }

        let results = join_all(futures).await;
        let mut errs = Vec::with_capacity(results.len());
        let mut recreate = false;
        for result in results {
            match result {
                Ok(()) => errs.push(None),
                Err(err) => {
                    if matches!(err, DiskError::VolumeNotEmpty) {
                        recreate = true;
                    }
                    errs.push(Some(err));
                }
            }
        }

        if recreate {
            for (index, err) in errs.iter().enumerate() {
                if err.is_none()
                    && let Some(Some(disk)) = disks.get(index)
                {
                    let _ = disk.make_volume(bucket).await;
                }
            }
            return Err(Error::VolumeNotEmpty);
        }

        if let Some(err) = reduce_write_quorum_errs(&errs, BUCKET_OP_IGNORED_ERRS, write_quorum) {
            return Err(err.into());
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{FutureExt, stream};

    #[test]
    fn bucket_presence_returns_with_a_silent_peer() {
        let probes = stream::iter([Err(DiskError::VolumeNotFound), Ok(()), Ok(())]).chain(stream::pending());

        collect_bucket_presence(probes, 4)
            .now_or_never()
            .expect("read quorum must return before the fourth probe replies")
            .expect("two successes win even if both other disks report a missing volume");
    }

    #[tokio::test]
    async fn bucket_presence_preserves_absence_and_read_quorum_errors() {
        let probes = stream::iter([Ok(()), Err(DiskError::VolumeNotFound), Err(DiskError::DiskNotFound)]);
        assert!(
            collect_bucket_presence(probes.chain(stream::pending()), 4)
                .now_or_never()
                .is_none(),
            "the last disk can still prove either presence or absence"
        );

        let missing = stream::iter([
            Ok(()),
            Err(DiskError::VolumeNotFound),
            Err(DiskError::DiskNotFound),
            Err(DiskError::VolumeNotFound),
        ]);
        assert!(matches!(collect_bucket_presence(missing, 4).await, Err(Error::VolumeNotFound)));

        let unavailable = stream::iter([
            Ok(()),
            Err(DiskError::VolumeNotFound),
            Err(DiskError::DiskNotFound),
            Err(DiskError::DiskNotFound),
        ]);
        assert!(matches!(collect_bucket_presence(unavailable, 4).await, Err(Error::ErasureReadQuorum)));
    }

    #[tokio::test(start_paused = true)]
    async fn make_bucket_returns_after_post_quorum_grace_when_straggler_stalls() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };

        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let straggler_finished = Arc::new(AtomicBool::new(false));
        let straggler_flag = Arc::clone(&straggler_finished);

        let tasks: [Option<tokio::sync::oneshot::Receiver<()>>; 4] = [None, None, None, Some(release_rx)];
        let pending = tasks
            .into_iter()
            .map(|gate| {
                let flag = Arc::clone(&straggler_flag);
                async move {
                    if let Some(rx) = gate {
                        let _ = rx.await;
                        flag.store(true, Ordering::SeqCst);
                    }
                    Ok(())
                }
            })
            .collect::<FuturesUnordered<_>>();

        let start = tokio::time::Instant::now();
        collect_make_bucket_quorum(pending, 4, MAKE_BUCKET_POST_QUORUM_GRACE)
            .await
            .expect("quorum of 3/4 drives must succeed after post-quorum grace");
        assert!(
            start.elapsed() >= MAKE_BUCKET_POST_QUORUM_GRACE,
            "healthy stragglers should get the post-quorum grace window"
        );
        assert!(
            !straggler_finished.load(Ordering::SeqCst),
            "make_bucket must return without waiting indefinitely for the stalled fourth drive"
        );
        assert!(
            release_tx.send(()).is_err(),
            "stalled straggler future must be dropped in place rather than detached after grace expiry"
        );
        tokio::task::yield_now().await;
        assert!(!straggler_finished.load(Ordering::SeqCst));

        // A straggler that finishes within the post-quorum grace window still completes.
        let within_grace_finished = Arc::new(AtomicBool::new(false));
        let within_grace_flag = Arc::clone(&within_grace_finished);
        let within_grace_tasks = [false, false, false, true]
            .into_iter()
            .map(|slow| {
                let flag = Arc::clone(&within_grace_flag);
                async move {
                    if slow {
                        tokio::time::sleep(MAKE_BUCKET_POST_QUORUM_GRACE / 2).await;
                        flag.store(true, Ordering::SeqCst);
                    }
                    Ok(())
                }
            })
            .collect::<FuturesUnordered<_>>();
        collect_make_bucket_quorum(within_grace_tasks, 4, MAKE_BUCKET_POST_QUORUM_GRACE)
            .await
            .expect("quorum with slightly slow fourth drive must succeed");
        assert!(
            within_grace_finished.load(Ordering::SeqCst),
            "a straggler completing within grace must be allowed to finish"
        );

        let already_exists = [
            Ok(()),
            Err(DiskError::VolumeExists),
            Err(DiskError::VolumeExists),
            Err(DiskError::VolumeExists),
        ]
        .into_iter()
        .map(|res| async move { res })
        .collect::<FuturesUnordered<_>>();
        assert!(matches!(
            collect_make_bucket_quorum(already_exists, 4, MAKE_BUCKET_POST_QUORUM_GRACE).await,
            Err(Error::VolumeExists)
        ));

        let no_quorum = [Ok(()), Ok(()), Err(DiskError::DiskNotFound), Err(DiskError::DiskNotFound)]
            .into_iter()
            .map(|res| async move { res })
            .collect::<FuturesUnordered<_>>();
        assert!(matches!(
            collect_make_bucket_quorum(no_quorum, 4, MAKE_BUCKET_POST_QUORUM_GRACE).await,
            Err(Error::ErasureWriteQuorum)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn make_bucket_cancelled_straggler_cannot_recreate_bucket_after_delete() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };

        let disk_volumes: Vec<Arc<AtomicBool>> = (0..4).map(|_| Arc::new(AtomicBool::new(false))).collect();
        let (unblock_slow_tx, unblock_slow_rx) = tokio::sync::oneshot::channel::<()>();
        let mut slow_rx = Some(unblock_slow_rx);

        let pending = disk_volumes
            .iter()
            .enumerate()
            .map(|(idx, volume_present)| {
                let volume_present = Arc::clone(volume_present);
                let gate = if idx == 3 { slow_rx.take() } else { None };
                async move {
                    if let Some(rx) = gate {
                        let _ = rx.await;
                    }
                    volume_present.store(true, Ordering::SeqCst);
                    Ok(())
                }
            })
            .collect::<FuturesUnordered<_>>();

        collect_make_bucket_quorum(pending, 4, MAKE_BUCKET_POST_QUORUM_GRACE)
            .await
            .expect("make_bucket succeeds on 3/4 quorum after grace expiry");

        assert!(disk_volumes[..3].iter().all(|v| v.load(Ordering::SeqCst)));
        assert!(!disk_volumes[3].load(Ordering::SeqCst));

        // Subsequent delete_bucket removes the bucket across all disks.
        for volume_present in &disk_volumes {
            volume_present.store(false, Ordering::SeqCst);
        }

        // The stalled fourth disk's make_volume future was cancelled when make_bucket
        // returned, so unblocking or advancing time can never recreate the deleted bucket.
        assert!(
            unblock_slow_tx.send(()).is_err(),
            "timed-out make_volume future must have been cancelled before delete_bucket"
        );
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(
            disk_volumes.iter().all(|v| !v.load(Ordering::SeqCst)),
            "no disk may recreate a deleted bucket after make_bucket returned"
        );
    }

    #[tokio::test]
    async fn make_bucket_fences_paused_native_make_volume_worker_across_concurrent_delete() {
        use crate::disk::endpoint::Endpoint;
        use crate::disk::local::{LocalDisk, make_volume_native_worker_test_hooks};
        use std::sync::{Arc, Mutex, mpsc};

        let bucket = "quorum-native-fence-bucket";
        let mut temp_dirs = Vec::with_capacity(4);
        let mut disks = Vec::with_capacity(4);
        for _ in 0..4 {
            let dir = tempfile::tempdir().expect("temporary disk root should be created");
            let ep = Endpoint::try_from(dir.path().to_string_lossy().as_ref()).expect("endpoint should parse");
            let disk = Arc::new(LocalDisk::new(&ep, false).await.expect("local disk should initialize"));
            temp_dirs.push(dir);
            disks.push(disk);
        }

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let (exited_tx, exited_rx) = tokio::sync::oneshot::channel::<()>();

        let entered_slot = Mutex::new(Some(entered_tx));
        let release_slot = Mutex::new(Some(release_rx));
        let before_hook = make_volume_native_worker_test_hooks::install(
            make_volume_native_worker_test_hooks::Stage::BeforeFence,
            &disks[3].path(),
            bucket,
            move || {
                if let Some(tx) = entered_slot.lock().expect("entered slot").take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = release_slot.lock().expect("release slot").take() {
                    let _ = rx.recv();
                }
            },
        );
        let exited_slot = Mutex::new(Some(exited_tx));
        let after_hook = make_volume_native_worker_test_hooks::install(
            make_volume_native_worker_test_hooks::Stage::AfterUnlock,
            &disks[3].path(),
            bucket,
            move || {
                if let Some(tx) = exited_slot.lock().expect("exited slot").take() {
                    let _ = tx.send(());
                }
            },
        );

        let mut entered_rx_slot = Some(entered_rx);
        let pending = disks
            .iter()
            .enumerate()
            .map(|(idx, disk)| {
                let disk = Arc::clone(disk);
                let gate = if idx == 2 { entered_rx_slot.take() } else { None };
                async move {
                    // Hold the third quorum vote until disk 3 is proven to be paused
                    // inside its real native blocking worker.
                    if let Some(rx) = gate {
                        tokio::time::timeout(Duration::from_secs(5), rx)
                            .await
                            .expect("disk 3 native make_volume worker should enter BeforeFence")
                            .expect("entered channel should succeed");
                    }
                    disk.make_volume(bucket).await
                }
            })
            .collect::<FuturesUnordered<_>>();

        collect_make_bucket_quorum(pending, 4, Duration::from_millis(30))
            .await
            .expect("3/4 quorum should succeed after post-quorum grace while disk 3 worker is paused");

        for (idx, disk) in disks.iter().enumerate() {
            if idx < 3 {
                assert!(disk.stat_volume(bucket).await.is_ok(), "disk {idx} should have created volume");
            } else {
                assert!(
                    matches!(disk.stat_volume(bucket).await, Err(DiskError::VolumeNotFound)),
                    "paused disk 3 must not have created volume yet"
                );
            }
        }

        // Concurrent delete_volume across all 4 disks completes while disk 3's native
        // make_volume worker is still paused (disk 3 observes absence and advances its fence).
        for (idx, disk) in disks.iter().enumerate() {
            disk.delete_volume(bucket, false)
                .await
                .unwrap_or_else(|err| panic!("delete_volume on disk {idx} failed: {err:?}"));
        }
        for (idx, disk) in disks.iter().enumerate() {
            assert!(
                matches!(disk.stat_volume(bucket).await, Err(DiskError::VolumeNotFound)),
                "disk {idx} should have volume absent after delete"
            );
        }

        // Release disk 3's paused native worker and wait for it to exit.
        release_tx.send(()).expect("release paused native worker");
        tokio::time::timeout(Duration::from_secs(5), exited_rx)
            .await
            .expect("disk 3 native worker should finish after release")
            .expect("exited channel should succeed");

        assert!(
            !disks[3].path().join(bucket).exists(),
            "released native make_volume worker must not recreate volume after concurrent delete"
        );
        assert!(matches!(disks[3].stat_volume(bucket).await, Err(DiskError::VolumeNotFound)));

        drop(before_hook);
        drop(after_hook);

        // A later legitimate create on disk 3 still works cleanly.
        disks[3]
            .make_volume(bucket)
            .await
            .expect("subsequent make_volume after fenced delete should succeed");
        assert!(disks[3].stat_volume(bucket).await.is_ok());
        drop(temp_dirs);
    }
}
