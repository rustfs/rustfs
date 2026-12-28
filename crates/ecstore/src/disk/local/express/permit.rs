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

//! Publication is tied to a single immutable attempt. Register before
//! consulting durable authority. Removal invalidates outstanding registrations
//! under the same destination metadata lease as the final disk rename.
use super::{DiskError, Result, valid_key};
use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};

#[derive(Default)]
struct Entry {
    generation: Arc<()>,
    registrations: usize,
    confirmed: usize,
    destination: Option<(usize, usize)>,
    // Repairs need a live destination, never a Prepared write permit.
    repairs: BTreeMap<(usize, usize), usize>,
}

static ACTIVE: LazyLock<parking_lot::Mutex<BTreeMap<String, Entry>>> = LazyLock::new(Default::default);

/// A provisional permit cannot publish. Keep it through disk completion.
pub struct DirectoryPublication {
    key: String,
    generation: Arc<()>,
    confirmed: bool,
    repair_slot: Option<(usize, usize)>,
}

impl DirectoryPublication {
    /// Register before reserving locally or reading the remote decision.
    ///
    /// # Errors
    /// Invalid internal address or exhausted admission budget.
    pub fn register(key: &str) -> Result<Self> {
        if !valid_key(key) {
            return Err(DiskError::InvalidPath);
        }
        Self::register_local(key)
    }

    // The lower-level ECStore API also supports legacy opaque component
    // names. Only local writes with a live reservation may use this entry.
    // The remote protocol and the destructive path require canonical UUIDs.
    pub(crate) fn register_local(key: &str) -> Result<Self> {
        let Some(suffix) = key.strip_prefix("__rustfs_dir_internal__/") else {
            return Err(DiskError::InvalidPath);
        };
        if suffix.starts_with("delete-v8/")
            || suffix.contains(['\\', '\0'])
            || suffix.split('/').any(|item| matches!(item, "" | "." | ".."))
        {
            return Err(DiskError::InvalidPath);
        }
        let mut active = ACTIVE.lock();
        if active.len() >= 8192 && !active.contains_key(key) {
            return Err(DiskError::other("Directory publication limit"));
        }
        let entry = active.entry(key.to_owned()).or_default();
        entry.registrations += 1;
        Ok(Self {
            key: key.to_owned(),
            generation: entry.generation.clone(),
            confirmed: false,
            repair_slot: None,
        })
    }

    pub(crate) fn check(&self, key: &str, slot: (usize, usize)) -> Result<()> {
        if self.confirmed
            && self.repair_slot.is_none()
            && self.key == key
            && ACTIVE
                .lock()
                .get(key)
                .is_some_and(|e| e.destination == Some(slot) && Arc::ptr_eq(&e.generation, &self.generation))
        {
            return Ok(());
        }
        Err(DiskError::other("Directory permit no longer owns the destination"))
    }

    pub(crate) fn confirm_repair(&mut self, slot: (usize, usize)) -> Result<()> {
        if self.confirmed {
            return Err(DiskError::DiskOngoingReq);
        }
        let mut active = ACTIVE.lock();
        let entry = active
            .get_mut(&self.key)
            .filter(|entry| Arc::ptr_eq(&self.generation, &entry.generation))
            .ok_or(DiskError::DiskOngoingReq)?;
        *entry.repairs.entry(slot).or_default() += 1;
        self.repair_slot = Some(slot);
        self.confirmed = true;
        Ok(())
    }

    /// Confirm after matching the exact durable Prepared address and
    /// its live pool and set. All registrations of the same immutable
    /// attempt must agree, including a coordinator serving local disks.
    ///
    /// # Errors
    /// An intervening removal revoked the registration.
    pub fn confirm(&mut self, slot: (usize, usize)) -> Result<()> {
        let mut active = ACTIVE.lock();
        let entry = active
            .get_mut(&self.key)
            .filter(|entry| Arc::ptr_eq(&self.generation, &entry.generation))
            .ok_or_else(|| DiskError::other("Directory publication revoked"))?;
        if self.repair_slot.is_some() || entry.destination.is_some_and(|other| other != slot) {
            return Err(DiskError::InconsistentDisk);
        }
        entry.destination = Some(slot);
        if !self.confirmed {
            entry.confirmed += 1;
            self.confirmed = true;
        }
        Ok(())
    }
}

impl Drop for DirectoryPublication {
    fn drop(&mut self) {
        let mut active = ACTIVE.lock();
        if let Some(entry) = active.get_mut(&self.key)
            && Arc::ptr_eq(&self.generation, &entry.generation)
        {
            if let Some(slot) = self.repair_slot {
                if let Some(count) = entry.repairs.get_mut(&slot) {
                    *count -= 1;
                    if *count == 0 {
                        entry.repairs.remove(&slot);
                    }
                }
            } else if self.confirmed {
                entry.confirmed -= 1;
            }
            entry.registrations -= 1;
            if entry.registrations == 0 {
                active.remove(&self.key);
            }
        }
    }
}

pub(in crate::disk::local) fn require(key: &str, slot: (usize, usize)) -> Result<()> {
    if ACTIVE
        .lock()
        .get(key)
        .is_some_and(|entry| entry.confirmed != 0 && entry.destination == Some(slot))
    {
        return Ok(());
    }
    Err(DiskError::other("Unconfirmed directory publication"))
}

pub(in crate::disk::local) fn require_repair(key: &str, slot: (usize, usize)) -> Result<()> {
    if ACTIVE.lock().get(key).is_some_and(|entry| entry.repairs.contains_key(&slot)) {
        return Ok(());
    }
    Err(DiskError::DiskOngoingReq)
}

pub(super) fn revoke(key: &str) {
    ACTIVE.lock().remove(key);
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn key() -> String {
        format!(
            "__rustfs_dir_internal__/{}/{}/seg-00001/{}",
            Uuid::new_v4(),
            Uuid::new_v4(),
            Uuid::new_v4()
        )
    }

    #[test]
    fn directory_segment_permit_cannot_be_used_in_another_pool_or_set() {
        let key = key();
        let mut first = DirectoryPublication::register(&key).expect("owner");
        let mut peer = DirectoryPublication::register(&key).expect("peer");
        first.confirm((2, 3)).expect("prepared");
        for other in [(2, 4), (1, 3)] {
            assert!(first.check(&key, other).is_err());
            assert!(require(&key, other).is_err());
            assert!(first.confirm(other).is_err());
            assert!(peer.confirm(other).is_err());
        }
        peer.confirm((2, 3)).expect("same destination");
        drop(first);
        require(&key, (2, 3)).expect("peer still owns publication");
        drop(peer);
        assert!(require(&key, (2, 3)).is_err());
    }

    #[test]
    fn directory_segment_revoke_precedes_delayed_disk_publication() {
        let key = key();
        let mut pending = DirectoryPublication::register(&key).expect("receiving RPC");
        assert!(require(&key, (0, 0)).is_err());
        let mut ready = DirectoryPublication::register(&key).expect("coordinator");
        ready.confirm((0, 0)).expect("prepared");
        require(&key, (0, 0)).expect("exact address");
        ready.check(&key, (0, 0)).expect("same key");
        assert!(ready.check("another", (0, 0)).is_err());
        revoke(&key);
        let fresh = DirectoryPublication::register(&key).expect("late delivery");
        assert!(ready.check(&key, (0, 0)).is_err());
        assert!(pending.confirm((0, 0)).is_err());
        assert!(ready.confirm((0, 0)).is_err());
        assert!(require(&key, (0, 0)).is_err());
        drop((pending, ready, fresh));
        assert!(!ACTIVE.lock().contains_key(&key));
    }

    #[test]
    fn directory_segment_permits_require_a_live_owner_for_each_address() {
        let first = key();
        let mut local = DirectoryPublication::register(&first).expect("local");
        let pending = DirectoryPublication::register(&first).expect("rpc");
        local.confirm((0, 0)).expect("authorized");
        assert!(require(&key(), (0, 0)).is_err());
        assert!(DirectoryPublication::register("ordinary/key").is_err());
        drop(local);
        assert!(require(&first, (0, 0)).is_err());
        drop(pending);
        assert!(!ACTIVE.lock().contains_key(&first));
    }
}

#[cfg(all(test, unix))]
mod repair_tests {
    use super::*;
    use crate::disk::{
        DiskAPI, FORMAT_CONFIG_FILE, RUSTFS_META_BUCKET, RUSTFS_META_TMP_BUCKET, STORAGE_FORMAT_FILE,
        endpoint::Endpoint,
        format::FormatV3,
        local::{LocalDisk, test::test_file_info},
    };
    use bytes::Bytes;
    use tokio::fs;
    use uuid::Uuid;

    #[tokio::test]
    async fn directory_segment_heal_cannot_resurrect_a_released_attempt() {
        let temp = tempfile::tempdir().expect("disk");
        let mut ep = Endpoint::try_from(temp.path().to_str().expect("UTF-8")).expect("endpoint");
        ep.set_pool_index(0);
        ep.set_set_index(0);
        ep.set_disk_index(0);
        let volume = temp.path().join(RUSTFS_META_BUCKET);
        let stage = temp.path().join(RUSTFS_META_TMP_BUCKET);
        fs::create_dir_all(stage.join("repair")).await.expect("staging");
        let mut format = FormatV3::new(1, 1);
        format.erasure.this = format.erasure.sets[0][0];
        fs::write(volume.join(FORMAT_CONFIG_FILE), format.to_json().expect("encode"))
            .await
            .expect("format");
        let disk = LocalDisk::new(&ep, false).await.expect("formatted disk");
        let key = format!(
            "__rustfs_dir_internal__/{}/{}/seg-00001/{}",
            Uuid::new_v4(),
            Uuid::new_v4(),
            Uuid::new_v4()
        );
        let mut info = test_file_info(&key, Uuid::nil(), Some(Uuid::new_v4()), Some(Bytes::from_static(b"healed")));
        info.set_inline_data();
        info.set_healing();
        let slot = (0, 0);
        let mut write = DirectoryPublication::register(&key).expect("prepared");
        write.confirm((0, 0)).expect("writer");
        assert!(require_repair(&key, slot).is_err());
        drop(write);
        let mut heal = DirectoryPublication::register(&key).expect("current heal");
        heal.confirm_repair(slot).expect("committed reference");
        assert!(require(&key, (0, 0)).is_err());
        assert!(require_repair(&key, (1, 0)).is_err());
        assert!(require_repair(&key, (0, 1)).is_err());
        disk.rename_data(RUSTFS_META_TMP_BUCKET, "repair", info.clone(), RUSTFS_META_BUCKET, &key)
            .await
            .expect("repair missing shard");
        assert!(volume.join(&key).join(STORAGE_FORMAT_FILE).exists());
        let mut reading = DirectoryPublication::register(&key).expect("checkpoint read in progress");
        disk.delete_express_attempt(format.erasure.this, &key, None)
            .await
            .expect("physical release");
        assert!(reading.confirm_repair(slot).is_err());
        assert!(require_repair(&key, slot).is_err());
        fs::create_dir_all(stage.join("late")).await.expect("late staging");
        let err = disk
            .rename_data(RUSTFS_META_TMP_BUCKET, "late", info, RUSTFS_META_BUCKET, &key)
            .await
            .expect_err("late repair");
        assert!(matches!(err, DiskError::DiskOngoingReq));
        assert!(!volume.join(&key).exists());
    }
}
