// Copyright 2026 RustFS Team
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

//! One locked full-fanout observation can prove both the logical If-Match
//! and all physical parents of a directory checkpoint. A multi-pool write
//! still needs the heads of every other pool and the global winner check.

use super::{Arc, DiskStore, FileInfo, ObjectInfo, ObjectOptions, Result, SetDisks};
use crate::disk::{PoolMetaNativeFileIdentity, local::express_checkpoint};
use crate::object_api::WriteCompletion;
use crate::set_disk::{OwnedGetObjectFileInfoPayload, core::metadata_quorum::metadata_early_stop_candidate_matches};

fn eligible(bucket: &str, object: &str, opts: &ObjectOptions) -> bool {
    express_checkpoint::is_checkpoint(bucket, object)
        && opts.write_completion == WriteCompletion::TailDrained
        && !opts.no_lock
        && !opts.metadata_cache_safe
        && !opts.versioned
        && !opts.version_suspended
        && opts.version_id.is_none()
        && !opts.incl_free_versions
        && !opts.delete_marker
        && !opts.replication_request
        && !opts.data_movement
        && !opts.raw_data_movement_read
        && !opts.restore_copyback
        && !opts.include_part_checksums
        && opts.part_number.is_none()
        && opts.http_preconditions.as_ref().is_some_and(|pre| {
            pre.if_match_value().is_some_and(|etag| !etag.contains([',', '*']))
                && pre.if_none_match.is_none()
                && pre.if_modified_since.is_none()
                && pre.if_unmodified_since.is_none()
        })
}

// Reads are in physical disk order. Writes are in shard order. Only accept
// the canonical rotation and require the same live Arc in each mapped slot:
// a replacement at the same endpoint cannot inherit the old observation.
fn parent_rotation(
    selected: &FileInfo,
    parents: &[FileInfo],
    physical: &[Option<DiskStore>],
    targets: &[Option<DiskStore>],
    writes: &[FileInfo],
) -> Option<usize> {
    let n = targets.len();
    let layout = &selected.erasure.distribution;
    let offset = layout.first()?.checked_sub(1)?;
    // Quorum selection normalizes is_latest. Compare raw heads to one
    // another, and require their CAS identity to equal the selected head.
    let first = parents.first()?;
    if offset >= n
        || layout.len() != n
        || parents.len() != n
        || physical.len() != n
        || writes.len() != n
        || selected.deleted
        || selected.mark_deleted
        || selected.is_remote()
        || selected.version_id.is_some_and(|id| !id.is_nil())
        || first.deleted
        || first.mark_deleted
        || first.version_id != selected.version_id
        || PoolMetaNativeFileIdentity::from_file_info(selected).ok()? != PoolMetaNativeFileIdentity::from_file_info(first).ok()?
    {
        return None;
    }
    for (i, parent) in parents.iter().enumerate() {
        let slot = (i + offset) % n;
        let disk = physical[i].as_ref()?;
        if layout[i] != slot + 1
            || parent.erasure.index != slot + 1
            || writes[slot].erasure.index != slot + 1
            || writes[slot].erasure.distribution != *layout
            || !disk.runtime_state().is_strictly_online()
            || !Arc::ptr_eq(disk, targets[slot].as_ref()?)
            || physical[..i].iter().flatten().any(|other| Arc::ptr_eq(other, disk))
            || !parent.has_valid_erasure_geometry()
            || !metadata_early_stop_candidate_matches(first, parent)
        {
            return None;
        }
    }
    Some(offset)
}

impl SetDisks {
    pub(crate) fn is_directory_checkpoint_match(bucket: &str, object: &str, opts: &ObjectOptions) -> bool {
        eligible(bucket, object, opts)
    }

    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn prepare_directory_checkpoint_put<'a>(
        &'a self,
        store: Option<&'a crate::store::ECStore>,
        multipool_store: Option<&'a crate::store::ECStore>,
        multipool_locks: Option<&'a crate::store::ECStore>,
        has_single_pool_lock: bool,
        has_multipool_locks: bool,
        bucket: &'a str,
        object: &'a str,
        opts: &'a ObjectOptions,
        shuffle_disks: &'a [Option<DiskStore>],
        parts_metadatas: &'a mut [FileInfo],
    ) -> futures::future::BoxFuture<'a, Result<(bool, Option<Box<crate::store::PutPredecessors>>)>> {
        Box::pin(async move {
            let mut checked = false;
            let mut predecessors = None;
            if store.is_some_and(crate::store::ECStore::single_pool)
                && multipool_store.is_none()
                && !self.ctx.lock_manager().is_disabled()
                && has_single_pool_lock
            {
                checked = self
                    .try_bind_checkpoint_match(bucket, object, opts, shuffle_disks, parts_metadatas)
                    .await?;
            } else if let Some(store) = multipool_locks
                && has_multipool_locks
            {
                predecessors = store
                    .try_directory_checkpoint_predecessors(self, bucket, object, opts, shuffle_disks, parts_metadatas)
                    .await?;
            }
            if !checked && predecessors.is_none() {
                // Capture physical parents before the existing logical precondition.
                // A writer delayed after checking an old ETag cannot rebind to new heads.
                let (parents, errors) =
                    Self::read_all_fileinfo(shuffle_disks, bucket, bucket, object, "", false, false, false).await?;
                express_checkpoint::bind(parts_metadatas, &parents, &errors)?;
            }
            Ok((checked, predecessors))
        })
    }

    // Called under the single-pool object commit guard. A miss leaves writes
    // untouched so the original per-member read and logical check both run.
    pub(super) async fn try_bind_checkpoint_match(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        targets: &[Option<DiskStore>],
        writes: &mut [FileInfo],
    ) -> Result<bool> {
        let Some(pre) = opts.http_preconditions.as_ref() else { return Ok(false) };
        if !eligible(bucket, object, opts)
            || self.set_drive_count != targets.len()
            || targets
                .iter()
                .any(|d| d.as_ref().is_none_or(|disk| !disk.runtime_state().is_strictly_online()))
        {
            return Ok(false);
        }

        // Match check_write_precondition's no-lock lookup under the guard.
        // Keep get_object_info's full data read and system-bucket committed
        // generation selection. A metadata-only parent read is insufficient.
        let mut lookup = opts.clone();
        lookup.http_preconditions = None;
        lookup.no_lock = true;
        let Ok(snapshot) = self
            .get_object_fileinfo_for_object_read(bucket, object, &lookup, true, false)
            .await
        else {
            return Ok(false);
        };
        let Some(info) = Self::bind_checkpoint_snapshot(snapshot, bucket, object, targets, writes)? else {
            return Ok(false);
        };
        if let Some(error) = Self::evaluate_write_precondition(Ok(info), pre, bucket, object, opts) {
            return Err(error);
        }
        Ok(true)
    }

    // Only for a locked multi-pool If-Match. The lookup has the same flags
    // as read_current_for_put. Keep failed quorum reads as failures, and
    // return None for incomplete per-disk proof without binding any parent.
    pub(crate) async fn read_and_bind_checkpoint_pool(
        &self,
        bucket: &str,
        object: &str,
        lookup: &ObjectOptions,
        targets: &[Option<DiskStore>],
        writes: &mut [FileInfo],
    ) -> Result<Option<ObjectInfo>> {
        if !express_checkpoint::is_checkpoint(bucket, object)
            || !lookup.no_lock
            || lookup.metadata_cache_safe
            || !lookup.suppress_read_repair
            || self.set_drive_count != targets.len()
            || targets
                .iter()
                .any(|disk| disk.as_ref().is_none_or(|disk| !disk.runtime_state().is_strictly_online()))
        {
            return Ok(None);
        }
        let read = self.get_object_fileinfo_for_object_read(bucket, object, lookup, true, false);
        #[cfg(feature = "diagnostic-read-version-caller")]
        let read = crate::cluster::rpc::runtime_sources::with_read_version_entry(
            rustfs_io_metrics::internode_metrics::ReadVersionEntrySource::ObjectInfoRead,
            async {
                crate::cluster::rpc::runtime_sources::observe_read_version_context_boundary(
                    rustfs_io_metrics::internode_metrics::ReadVersionContextBoundary::ObjectInfoRead,
                );
                read.await
            },
        );
        let snapshot = read.await.map_err(|err| super::to_object_err(err, vec![bucket, object]))?;
        Self::bind_checkpoint_snapshot(snapshot, bucket, object, targets, writes)
    }

    fn bind_checkpoint_snapshot(
        snapshot: crate::set_disk::GetObjectFileInfo,
        bucket: &str,
        object: &str,
        targets: &[Option<DiskStore>],
        writes: &mut [FileInfo],
    ) -> Result<Option<ObjectInfo>> {
        if snapshot.condition_stopped {
            return Ok(None);
        }
        let (
            OwnedGetObjectFileInfoPayload::Direct {
                fi,
                mut parts_metadata,
                online_disks,
            },
            None,
        ) = snapshot.into_payload()
        else {
            return Ok(None);
        };
        let Some(offset) = parent_rotation(&fi, &parts_metadata, &online_disks, targets, writes) else {
            return Ok(None);
        };

        // Bind every exact physical parent before testing the logical head.
        // Do not substitute a quorum winner for missing per-disk evidence.
        parts_metadata.rotate_right(offset);
        express_checkpoint::bind(writes, &parts_metadata, &vec![None; targets.len()])?;
        Ok(Some(ObjectInfo::from_owned_file_info(fi, bucket, object, false)))
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        HTTPPreconditions, ObjectIO, PutObjReader, RUSTFS_META_BUCKET, StorageError, Uuid,
        hermetic_set_disks_support::hermetic_set_disks_isolated,
    };
    use super::*;

    const KEY: &str = "s3express/state.json";

    fn conditional(etag: &str) -> ObjectOptions {
        ObjectOptions {
            write_completion: WriteCompletion::TailDrained,
            http_preconditions: Some(HTTPPreconditions {
                if_match: Some(etag.into()),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn write_slots(base: &FileInfo) -> Vec<FileInfo> {
        (1..=4)
            .map(|index| {
                let mut write = base.clone();
                write.erasure.index = index;
                write
            })
            .collect()
    }

    #[test]
    fn only_checkpoint_replacement_accepts_the_optimized_condition() {
        let opts = conditional("parent");
        assert!(eligible(RUSTFS_META_BUCKET, KEY, &opts));
        assert!(!eligible("ordinary", KEY, &opts));
        assert!(!eligible(RUSTFS_META_BUCKET, "s3express/state.json.old", &opts));
        assert!(!eligible(RUSTFS_META_BUCKET, KEY, &conditional("*")));
        assert!(!eligible(RUSTFS_META_BUCKET, KEY, &conditional("a,b")));
        let mut bootstrap = opts.clone();
        bootstrap.http_preconditions = Some(HTTPPreconditions {
            if_none_match: Some("*".into()),
            ..Default::default()
        });
        assert!(!eligible(RUSTFS_META_BUCKET, KEY, &bootstrap));
        assert!(!eligible(
            RUSTFS_META_BUCKET,
            KEY,
            &ObjectOptions {
                no_lock: true,
                ..opts.clone()
            }
        ));
        assert!(!eligible(
            RUSTFS_META_BUCKET,
            KEY,
            &ObjectOptions {
                versioned: true,
                ..opts.clone()
            }
        ));
        assert!(!eligible(
            RUSTFS_META_BUCKET,
            KEY,
            &ObjectOptions {
                write_completion: WriteCompletion::Quorum,
                ..opts
            }
        ));
    }

    #[tokio::test]
    async fn checkpoint_parent_order_rejects_lagging_missing_replaced_and_misplaced_members() {
        let (_dirs, disks, _set) = hermetic_set_disks_isolated(4).await;
        let physical: Vec<_> = disks.into_iter().map(Some).collect();
        let mut selected = FileInfo::new_for_object(RUSTFS_META_BUCKET, KEY, 2, 2);
        selected.volume = RUSTFS_META_BUCKET.into();
        selected.name = KEY.into();
        selected.mod_time = Some(time::OffsetDateTime::UNIX_EPOCH);
        selected.data_dir = Some(Uuid::new_v4());
        selected.metadata.insert("etag".into(), "generation".into());
        selected.erasure.distribution = vec![3, 4, 1, 2];
        selected.erasure.index = 3;
        let writes = write_slots(&selected);
        let mut heads = writes.clone();
        heads.rotate_left(2);
        let targets = SetDisks::shuffle_disks_owned(physical.clone(), &selected.erasure.distribution);
        let check = |heads: &[FileInfo], disks: &[Option<DiskStore>]| parent_rotation(&selected, heads, disks, &targets, &writes);
        assert_eq!(check(&heads, &physical), Some(2));
        assert_eq!(check(&heads, &targets), None);
        assert_eq!(check(&heads[..3], &physical), None);
        let mut missing = physical.clone();
        missing[1] = None;
        assert_eq!(check(&heads, &missing), None);
        let (_replacement_dirs, replacement, _replacement_set) = hermetic_set_disks_isolated(4).await;
        missing[1] = Some(replacement[1].clone());
        assert_eq!(check(&heads, &missing), None);
        let mut bad = heads.clone();
        bad[2].erasure.index = 2;
        assert_eq!(check(&bad, &physical), None);
        let mut bad = heads.clone();
        bad[3].data_dir = Some(Uuid::new_v4());
        assert_eq!(check(&bad, &physical), None);
        let mut bad = heads.clone();
        bad[1].metadata.insert("etag".into(), "lagging".into());
        assert_eq!(check(&bad, &physical), None);
    }

    #[tokio::test]
    async fn checkpoint_match_reuses_the_full_read_and_keeps_identical_disk_conditions() {
        let (_dirs, disks, set) = hermetic_set_disks_isolated(4).await;
        let initial = ObjectOptions {
            write_completion: WriteCompletion::TailDrained,
            ..Default::default()
        };
        let mut body = PutObjReader::from_vec(vec![0x43; 48 * 1024]);
        let info = set
            .put_object(RUSTFS_META_BUCKET, KEY, &mut body, &initial)
            .await
            .expect("bootstrap");
        let opts = conditional(info.etag.as_deref().expect("published ETag"));
        let next = FileInfo::new_for_object(RUSTFS_META_BUCKET, KEY, 2, 2);
        let targets = SetDisks::shuffle_disks_owned(disks.into_iter().map(Some).collect(), &next.erasure.distribution);
        let _guard = set
            .acquire_write_lock_diag("put_object_commit", RUSTFS_META_BUCKET, KEY)
            .await
            .expect("commit guard");
        let mut expected = write_slots(&next);
        let (heads, errors) =
            SetDisks::read_all_fileinfo(&targets, RUSTFS_META_BUCKET, RUSTFS_META_BUCKET, KEY, "", false, false, false)
                .await
                .expect("baseline parents");
        express_checkpoint::bind(&mut expected, &heads, &errors).expect("baseline CAS");
        assert!(set.check_write_precondition(RUSTFS_META_BUCKET, KEY, &opts).await.is_none());
        let mut actual = write_slots(&next);
        assert!(
            set.try_bind_checkpoint_match(RUSTFS_META_BUCKET, KEY, &opts, &targets, &mut actual)
                .await
                .expect("matching generation")
        );
        for (write, old) in actual.iter().zip(&expected) {
            assert_eq!(write.metadata, old.metadata);
        }
        let stale = conditional("stale");
        assert!(matches!(
            set.check_write_precondition(RUSTFS_META_BUCKET, KEY, &stale).await,
            Some(StorageError::PreconditionFailed)
        ));
        assert!(matches!(
            set.try_bind_checkpoint_match(RUSTFS_META_BUCKET, KEY, &stale, &targets, &mut write_slots(&next))
                .await,
            Err(StorageError::PreconditionFailed)
        ));
        let mut swapped = targets;
        swapped.swap(0, 1);
        let mut unchanged = write_slots(&next);
        assert!(
            !set.try_bind_checkpoint_match(RUSTFS_META_BUCKET, KEY, &opts, &swapped, &mut unchanged)
                .await
                .expect("fallback")
        );
        assert!(unchanged.iter().all(|write| write.metadata.is_empty()));
    }
}
