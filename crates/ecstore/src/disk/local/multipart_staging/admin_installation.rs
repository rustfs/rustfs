// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A single immutable initial descriptor per allocation. Each physical disk
//! consumes its own admission at most once under the upload's SourceRW lease.

use super::LocalDisk;
use crate::disk::{
    ConditionalFileUpdate, DiskAPI, RUSTFS_META_BUCKET, RUSTFS_META_MULTIPART_BUCKET,
    error::{DiskError, Result},
};
use bytes::Bytes;
use rustfs_filemeta::FileInfo;
use rustfs_utils::http::{get_consistent_str, remove_str};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;
use uuid::Uuid;

pub(crate) const LAYOUT: &str = "admin-multipart-layout";
pub(crate) const EPOCH: &str = "admin-multipart-installation-epoch";
pub(crate) const MAX_RECORD: usize = 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Layout {
    pub allocation: Uuid,
    pub deployment: Uuid,
    pub pool: usize,
    pub set: usize,
    pub disks: Vec<Uuid>,
    pub eligible: Vec<bool>,
}

impl Layout {
    pub fn from_info(info: &FileInfo) -> Result<Self> {
        let raw = get_consistent_str(&info.metadata, LAYOUT)
            .filter(|v| v.len() <= 16 * 1024)
            .ok_or(DiskError::FileCorrupt)?;
        serde_json::from_str(raw).map_err(|_| DiskError::FileCorrupt)
    }
}

#[derive(Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) enum Phase {
    Prepared,
    Issued(Uuid),
    Consumed,
    Closed(bool),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Descriptor {
    pub phase: Phase,
    pub path: String,
    // Preserve the original bytes, including the sealed native encryption
    // metadata. Never reconstruct keys or a generated version on recovery.
    pub initial: String,
    // A retry must name the exact validated plaintext digest and length.
    pub claimed_parts: std::collections::BTreeMap<usize, String>,
}

#[derive(Debug)]
pub(crate) enum PartClaimError {
    InvalidState,
    IdentityConflict,
    CasConflict,
    LockBusy,
    Io,
}

pub(crate) fn location(id: Uuid) -> String {
    let shard = format!("{:02x}", id.as_bytes()[0]);
    format!("{}{shard}/v1-{id}", crate::disk::local::admin_publication::INSTALLATIONS_PREFIX)
}

impl Descriptor {
    pub async fn claim_part(
        &self,
        disk: &impl DiskAPI,
        id: Uuid,
        part: usize,
        identity: &str,
    ) -> std::result::Result<(), PartClaimError> {
        if self.phase != Phase::Closed(true) || !(1..=10_000).contains(&part) {
            return Err(PartClaimError::InvalidState);
        }
        if let Some(old) = self.claimed_parts.get(&part) {
            return if old == identity {
                Ok(())
            } else {
                Err(PartClaimError::IdentityConflict)
            };
        }
        let mut updated = self.clone();
        updated.claimed_parts.insert(part, identity.to_owned());
        let expected = self.encode().map_err(|_| PartClaimError::Io)?;
        let replacement = updated.encode().map_err(|_| PartClaimError::Io)?;
        match disk
            .compare_and_update_file(RUSTFS_META_BUCKET, &location(id), Some(expected), Some(replacement))
            .await
        {
            Ok(ConditionalFileUpdate::Updated) => Ok(()),
            Ok(ConditionalFileUpdate::Mismatch) => Err(PartClaimError::CasConflict),
            Ok(ConditionalFileUpdate::Missing) => Err(PartClaimError::InvalidState),
            Err(err) if crate::disk::local::admin_publication::is_cas_lock_busy(&err) => Err(PartClaimError::LockBusy),
            Err(_) => Err(PartClaimError::Io),
        }
    }

    pub fn info(&self) -> Result<FileInfo> {
        serde_json::from_str(&self.initial).map_err(|_| DiskError::FileCorrupt)
    }

    fn encode(&self) -> Result<Bytes> {
        let data = serde_json::to_vec(self).map_err(|_| DiskError::FileCorrupt)?;
        if data.len() > MAX_RECORD {
            return Err(DiskError::FileCorrupt);
        }
        Ok(data.into())
    }

    pub async fn read(disk: &impl DiskAPI, id: Uuid) -> Result<Self> {
        let file = disk.read_file(RUSTFS_META_BUCKET, &location(id)).await?;
        let mut data = Vec::new();
        file.take(MAX_RECORD as u64 + 1).read_to_end(&mut data).await?;
        if data.len() > MAX_RECORD {
            return Err(DiskError::FileCorrupt);
        }
        serde_json::from_slice(&data).map_err(|_| DiskError::FileCorrupt)
    }

    pub async fn save(&self, disk: &impl DiskAPI, id: Uuid, previous: Option<&Self>) -> Result<()> {
        let expected = previous.map(Self::encode).transpose()?;
        let result = disk
            .compare_and_update_file(RUSTFS_META_BUCKET, &location(id), expected, Some(self.encode()?))
            .await?;
        if result != ConditionalFileUpdate::Updated {
            return Err(DiskError::ConditionalDeleteConflict);
        }
        Ok(())
    }

    pub async fn transition(&self, disk: &impl DiskAPI, id: Uuid, phase: Phase) -> Result<()> {
        Self { phase, ..self.clone() }.save(disk, id, Some(self)).await
    }
}

impl LocalDisk {
    /// Already inside the exclusive SourceRW and metadata leases. The CAS is
    /// irrevocable, even on timeout. An unknown slot can never be initialized
    /// merely because a later probe did not find an xl.meta.
    pub(in crate::disk::local) async fn consume_admin_installation(&self, path: &str, fi: &mut FileInfo) -> Result<()> {
        let layout = Layout::from_info(fi)?;
        let epoch = get_consistent_str(&fi.metadata, EPOCH)
            .and_then(|s| Uuid::parse_str(s).ok())
            .filter(|v| !v.is_nil())
            .ok_or(DiskError::ConditionalDeleteConflict)?;
        remove_str(&mut fi.metadata, EPOCH);
        let id = self
            .get_disk_id()
            .await?
            .filter(|id| !id.is_nil())
            .ok_or(DiskError::InconsistentDisk)?;
        let slot = layout
            .disks
            .iter()
            .position(|expected| *expected == id)
            .ok_or(DiskError::InconsistentDisk)?;
        if layout.allocation.is_nil()
            || layout.eligible.get(slot) != Some(&true)
            || fi.erasure.distribution.get(slot) != Some(&fi.erasure.index)
        {
            return Err(DiskError::InconsistentDisk);
        }
        let record = Descriptor::read(self, layout.allocation).await?;
        if record.phase != Phase::Issued(epoch) || record.path != path {
            return Err(DiskError::ConditionalDeleteConflict);
        }
        let mut expected = record.info()?;
        expected.erasure.index = fi.erasure.index;
        if expected != *fi {
            return Err(DiskError::ConditionalDeleteConflict);
        }
        match self.list_dir("", RUSTFS_META_MULTIPART_BUCKET, path, 1).await {
            Err(DiskError::FileNotFound | DiskError::PathNotFound | DiskError::VolumeNotFound) => {}
            _ => return Err(DiskError::ConditionalDeleteConflict),
        }
        record.transition(self, layout.allocation, Phase::Consumed).await
    }
}
