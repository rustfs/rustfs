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

//! Per-attempt deletion, separate from versioned user-object deletion.
use super::SetDisks;
use crate::disk::{DeleteOptions, DiskAPI, DiskStore, RUSTFS_META_BUCKET, error::DiskError, local::express};
use crate::error::{Error, Result};
use futures::future::join_all;
use rustfs_lock::NamespaceLockGuard;
use std::sync::Arc;
use uuid::Uuid;

type RepairAuthority =
    for<'a> fn(&'a Arc<crate::store::ECStore>, &'a str) -> futures::future::BoxFuture<'a, Option<(usize, usize)>>;
static REPAIR_AUTHORITY: std::sync::OnceLock<RepairAuthority> = std::sync::OnceLock::new();

impl express::permit::DirectoryPublication {
    /// Install the application checkpoint reader. No instance is captured.
    pub fn install_repair_authority(check: RepairAuthority) {
        let _ = REPAIR_AUTHORITY.set(check);
    }

    /// Register before observing the durable owner, even on a peer that
    /// receives a delayed rename after the coordinator lost its lease.
    ///
    /// # Errors
    /// Fails closed when no current reference exists or disposal raced the read.
    pub async fn authorize_repair(store: &Arc<crate::store::ECStore>, key: &str) -> crate::disk::error::Result<Self> {
        let mut permit = Self::register(key)?;
        let check = REPAIR_AUTHORITY.get().ok_or(DiskError::DiskOngoingReq)?;
        let slot = check(store, key).await.ok_or(DiskError::DiskOngoingReq)?;
        permit.confirm_repair(slot)?;
        Ok(permit)
    }
}

fn check_guards(guards: &[&NamespaceLockGuard]) -> Result<()> {
    if guards.iter().any(|guard| guard.is_released() || guard.is_lock_lost()) {
        return Err(Error::other("Directory delete lock lost"));
    }
    Ok(())
}

fn validate_cohort(ids: &[Uuid], width: usize, slots: usize) -> Result<()> {
    if width == 0
        || ids.len() != width
        || slots != width
        || ids
            .iter()
            .enumerate()
            .any(|(slot, id)| id.is_nil() || *id == Uuid::max() || ids[..slot].contains(id))
    {
        return Err(Error::CorruptedBackend);
    }
    Ok(())
}

async fn exact_member(disk: &Option<DiskStore>, expected: Uuid) -> Result<&DiskStore> {
    let Some(disk) = disk else {
        return Err(Error::other("Missing directory segment member"));
    };
    if !disk.is_online().await || disk.get_disk_id().await? != Some(expected) {
        return Err(Error::other("Directory segment membership changed"));
    }
    Ok(disk)
}

async fn remove(disk: &DiskStore, id: Uuid, key: &str) -> Result<()> {
    // This is an addressed mutation, never an object-prefix delete. The local
    // handler verifies the actual format UUID and synchronizes the parent.
    let opts = DeleteOptions {
        immediate: true,
        ..Default::default()
    };
    disk.delete(RUSTFS_META_BUCKET, &express::request_path(id, key), opts).await?;
    // Require absence of the physical directory on this disk. An empty
    // directory, a missing volume, or a missing xl.meta is insufficient.
    match disk.list_dir("", RUSTFS_META_BUCKET, key, 1).await {
        Err(DiskError::FileNotFound) => Ok(()),
        Err(error) => Err(error.into()),
        Ok(_) => Err(Error::other("Directory segment still present")),
    }
}

impl SetDisks {
    pub(crate) async fn delete_directory_segment(
        &self,
        key: &str,
        operation: &NamespaceLockGuard,
        exclusive: &NamespaceLockGuard,
    ) -> Result<()> {
        // The operation and reader fences and pool movement gate are held
        // before the physical object lock. Never hold the disk-list lock
        // across any disk I/O.
        check_guards(&[operation, exclusive])?;
        let physical = self
            .acquire_write_lock_diag("delete_directory_segment", RUSTFS_META_BUCKET, key)
            .await?;
        let guards = [operation, exclusive, &physical.guard];
        let ids = self.cohort_disk_ids()?;
        let before = self.disk_inventory().await;
        validate_cohort(ids, self.set_drive_count, before.len())?;
        let members = join_all(before.iter().zip(ids).map(|(disk, id)| exact_member(disk, *id)))
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()?;
        self.invalidate_get_object_metadata_cache(RUSTFS_META_BUCKET, key).await;
        check_guards(&guards)?;
        // Do not short-circuit a failure while other disks are still deleting.
        let results = join_all(members.iter().zip(ids).map(|(disk, id)| remove(disk, *id, key))).await;
        self.record_capacity_scope_if_needed(None, &before);
        self.invalidate_get_object_metadata_cache(RUSTFS_META_BUCKET, key).await;
        for result in results {
            result?;
        }
        let after = self.disk_inventory().await;
        validate_cohort(ids, self.set_drive_count, after.len())?;
        for (prior, current) in members.iter().zip(&after) {
            if !current.as_ref().is_some_and(|disk| Arc::ptr_eq(prior, disk)) {
                return Err(Error::other("Directory segment disk replaced"));
            }
        }
        check_guards(&guards)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directory_segment_deletion_requires_a_complete_distinct_cohort() {
        let ids = [Uuid::from_u128(1), Uuid::from_u128(2)];
        validate_cohort(&ids, 2, 2).expect("complete, unique disk inventory");
        assert!(validate_cohort(&ids, 2, 1).is_err());
        assert!(validate_cohort(&ids, 1, 2).is_err());
        assert!(validate_cohort(&[ids[0], ids[0]], 2, 2).is_err());
        assert!(validate_cohort(&[ids[0], Uuid::nil()], 2, 2).is_err());
        assert!(validate_cohort(&[ids[0], Uuid::max()], 2, 2).is_err());
        assert!(validate_cohort(&[], 0, 0).is_err());
    }

    #[tokio::test]
    async fn directory_segment_deletion_rejects_offline_slot() {
        assert!(exact_member(&None, Uuid::from_u128(1)).await.is_err());
    }
}
