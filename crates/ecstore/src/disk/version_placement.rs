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

//! Bind a caller-selected version to a physical erasure set before dispatching
//! writes. A decision is never moved or released, even on cancellation. A
//! failed attempt may have sent a rename whose reply will never arrive.

use super::{ConditionalFileUpdate, DiskAPI, DiskStore, RUSTFS_META_BUCKET, ReadOptions, error::DiskError, local::LocalDisk};
use crate::bucket::utils::is_meta_bucketname;
use crate::error::{Result, StorageError};
use crate::set_disk::SetDisks;
use crate::store::ECStore;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use rustfs_filemeta::FileInfo;
use rustfs_utils::http::metadata_compat::{
    RESTORE_COPYBACK_PROTOCOL_V1, SUFFIX_RESTORE_COPYBACK, get_consistent_str, insert_str, remove_str, try_get_consistent_str,
};
use std::sync::Arc;
use uuid::Uuid;

pub(crate) const PREFIX: &str = "version-placement/v1/";
pub(crate) const CLAIM: &str = "version-placement-set";
const MAX_IN_FLIGHT: usize = 16;

pub(super) fn claim_path(bucket: &str, object: &str, version: Uuid) -> String {
    // Bucket names cannot contain a slash. The terminal UUID is fixed width.
    let name = format!("{bucket}/{object}/{version}");
    rustfs_utils::crypto::hex_sha256(name.as_bytes(), |key| format!("{PREFIX}{}/{key}", &key[..2]))
}

fn record(owner: Uuid, member: Uuid) -> [u8; 32] {
    let mut value = [0; 32];
    value[..16].copy_from_slice(owner.as_bytes());
    value[16..].copy_from_slice(member.as_bytes());
    value
}

struct Voter {
    disk: DiskStore,
    id: Uuid,
    target: bool,
}

impl Voter {
    // A negative quorum read cannot exclude a hidden or partially published
    // version. Check the physical file even on sets outside today's hash route.
    async fn inspect(&self, bucket: &str, object: &str, version: &str) -> Result<()> {
        if !self.disk.is_online().await || self.disk.get_disk_id().await? != Some(self.id) {
            return Err(StorageError::ErasureWriteQuorum);
        }
        if !self.target {
            // Query just this slot on each physical disk. Fetching every version
            // here would turn a fresh multipart append into a full history read.
            let opts = ReadOptions {
                incl_free_versions: true,
                ..Default::default()
            };
            match self.disk.read_version(bucket, bucket, object, version, &opts).await {
                Ok(_) => return Err(StorageError::PreconditionFailed),
                Err(DiskError::FileNotFound | DiskError::FileVersionNotFound) => {}
                Err(err) => return Err(err.into()),
            }
        }
        Ok(())
    }

    async fn reserve(&self, path: &str, owner: Uuid) -> Result<()> {
        // A witness outside the chosen set can prevent a second placement,
        // but cannot authorize a rename on its own disk.
        let marker = record(owner, if self.target { self.id } else { Uuid::nil() });
        let bytes = Bytes::copy_from_slice(&marker);
        let mut result = self
            .disk
            .compare_and_update_file(RUSTFS_META_BUCKET, path, None, Some(bytes.clone()))
            .await?;
        if result == ConditionalFileUpdate::Mismatch {
            // A previous attempt may have stopped between rename and fsync.
            // Reconfirm exactly these bytes through the durable CAS operation.
            result = self
                .disk
                .compare_and_update_file(RUSTFS_META_BUCKET, path, Some(bytes.clone()), Some(bytes))
                .await?;
        }
        match result {
            ConditionalFileUpdate::Updated => Ok(()),
            ConditionalFileUpdate::Mismatch => Err(StorageError::PreconditionFailed),
            ConditionalFileUpdate::Missing => Err(StorageError::ErasureWriteQuorum),
        }
    }
}

async fn inventory(store: &ECStore, target: &SetDisks) -> Result<Vec<Voter>> {
    let target_ids = target.cohort_disk_ids()?;
    let mut voters = Vec::new();
    for pool in &store.pools {
        if pool.set_count != pool.disk_set.len() || pool.disk_set.is_empty() || pool.format.erasure.sets.len() != pool.set_count {
            return Err(StorageError::CorruptedBackend);
        }
        for set in &pool.disk_set {
            let ids = set.cohort_disk_ids()?;
            let disks = set.disk_inventory().await;
            if ids.is_empty() || ids.len() != disks.len() || ids.len() != set.set_drive_count {
                return Err(StorageError::ErasureWriteQuorum);
            }
            for (disk, &id) in disks.into_iter().zip(ids) {
                voters.push(Voter {
                    disk: disk.ok_or(StorageError::ErasureWriteQuorum)?,
                    id,
                    target: ids == target_ids,
                });
            }
        }
    }
    voters.sort_unstable_by_key(|v| v.id);
    if voters.iter().any(|v| v.id.is_nil())
        || voters.windows(2).any(|pair| pair[0].id == pair[1].id)
        || voters.iter().filter(|v| v.target).count() != target_ids.len()
    {
        return Err(StorageError::CorruptedBackend);
    }
    Ok(voters)
}

async fn verify_inventory(voters: &[Voter], bucket: &str, object: &str, version: Uuid) -> Result<()> {
    let version = version.to_string();
    futures::stream::iter(0..voters.len())
        .map(|idx| voters[idx].inspect(bucket, object, &version))
        .buffer_unordered(MAX_IN_FLIGHT)
        .try_collect::<()>()
        .await?;
    Ok(())
}

pub(crate) async fn reserve(
    store: &ECStore,
    target: &SetDisks,
    bucket: &str,
    object: &str,
    version: Uuid,
    metadata: &mut [FileInfo],
) -> Result<()> {
    if store.single_pool() || version.is_nil() || is_meta_bucketname(bucket) {
        return Ok(());
    }
    let owner = target
        .cohort_disk_ids()?
        .first()
        .copied()
        .filter(|id| !id.is_nil())
        .ok_or(StorageError::CorruptedBackend)?;
    let voters = inventory(store, target).await?;
    let fleet = if voters.iter().any(|voter| !voter.disk.is_local()) {
        Some(crate::services::notification_sys::version_placement_fleet().await?)
    } else {
        None
    };
    verify_inventory(&voters, bucket, object, version).await?;
    let path = claim_path(bucket, object, version);
    // All contenders first ask the same physical disk. A loser must not
    // scatter conflicting partial claims before the first decision is known.
    let (first, rest) = voters.split_first().ok_or(StorageError::ErasureWriteQuorum)?;
    first.reserve(&path, owner).await?;
    futures::stream::iter(0..rest.len())
        .map(|idx| rest[idx].reserve(&path, owner))
        .buffer_unordered(MAX_IN_FLIGHT)
        .try_collect::<()>()
        .await?;
    verify_inventory(&voters, bucket, object, version).await?;
    if let Some(before) = fleet
        && before != crate::services::notification_sys::version_placement_fleet().await?
    {
        return Err(StorageError::ErasureWriteQuorum);
    }
    for fi in metadata.iter_mut().filter(|fi| fi.has_valid_erasure_geometry()) {
        if fi.version_id != Some(version) {
            return Err(StorageError::CorruptedBackend);
        }
        insert_str(&mut fi.metadata, CLAIM, owner.to_string());
    }
    Ok(())
}

// Consume the transient request value before xl.meta encoding. An immutable
// owner record is checked under the same namespace lease as publication.
pub(super) fn take_owner(fi: &mut FileInfo) -> super::error::Result<Option<Uuid>> {
    let Some(raw) = try_get_consistent_str(&fi.metadata, CLAIM).map_err(|_| DiskError::FileCorrupt)? else {
        return Ok(None);
    };
    let owner = Uuid::parse_str(raw)
        .ok()
        .filter(|id| !id.is_nil())
        .ok_or(DiskError::FileCorrupt)?;
    remove_str(&mut fi.metadata, CLAIM);
    Ok(Some(owner))
}

// Lock order on publication is object metadata, placement record, disk
// identity, then object namespace. CAS also takes the placement lock before
// pinning the format. The caller holds the result across blocking publication.
pub(super) async fn publication_guard(
    disk: &LocalDisk,
    bucket: &str,
    object: &str,
    fi: &FileInfo,
    owner: Option<Uuid>,
) -> super::error::Result<Option<Arc<dyn Send + Sync>>> {
    let Some(version) = fi.version_id.filter(|id| !id.is_nil() && !is_meta_bucketname(bucket)) else {
        return if owner.is_none() {
            Ok(None)
        } else {
            Err(DiskError::FileCorrupt)
        };
    };
    let path = claim_path(bucket, object, version);
    let gate = super::os::acquire_metadata_observation_lease(&disk.get_object_path(RUSTFS_META_BUCKET, &path)?).await;
    let bytes = match disk.read_all(RUSTFS_META_BUCKET, &path).await {
        Ok(bytes) => bytes,
        // A legacy write can still be pending when the first claim arrives.
        // Keep its gate until the write drains so the post-CAS inventory sees it.
        Err(DiskError::FileNotFound) if owner.is_none() => return Ok(Some(gate)),
        Err(err) => return Err(err),
    };
    let recorded_owner = bytes
        .get(..16)
        .and_then(|raw| Uuid::from_slice(raw).ok())
        .filter(|id| !id.is_nil());
    let member = bytes
        .get(16..)
        .and_then(|raw| Uuid::from_slice(raw).ok())
        .filter(|id| !id.is_nil())
        .ok_or(DiskError::FileCorrupt)?;
    // Repair and an in-progress restore copy back to their original version.
    // Both still require a non-witness record and the original disk identity.
    let restore = get_consistent_str(&fi.metadata, SUFFIX_RESTORE_COPYBACK) == Some(RESTORE_COPYBACK_PROTOCOL_V1)
        && fi
            .metadata
            .get(rustfs_filemeta::metadata_keys::RESTORE)
            .and_then(|status| rustfs_filemeta::parse_restore_obj_status(status).ok())
            .is_some_and(|status| status.is_restore_in_progress == Some(true));
    let in_place = owner.is_none() && (fi.is_healing() || restore);
    if recorded_owner.is_none() || (owner != recorded_owner && !in_place) {
        return Err(DiskError::FileCorrupt);
    }
    let identity = disk
        .pool_meta_repair_format_fence(member)
        .await?
        .ok_or(DiskError::InconsistentDisk)?;
    Ok(Some(Arc::new((gate, identity))))
}
