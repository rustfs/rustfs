// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Compact evidence for a server-admitted object publication. The namespace
//! commit owner records it only after storage confirmed the write quorum,
//! before releasing the object or discarding the multipart staging area.
//! Receipt I/O takes no namespace lock and never re-enters the object writer.

use crate::disk::local::admin_installation::{Descriptor as AdminInstallDescriptor, MAX_RECORD as MAX_INSTALL_RECORD};
use crate::disk::local::admin_publication::{
    BODY, INSTALLATIONS_PREFIX, LOCK_TIMESTAMPS, PROTECTION, RECORDS_PREFIX, RELEASE_GC_HORIZON_PATH, RELEASES_PREFIX,
    encode_release_gc_horizon, encode_release_token, is_cas_lock_busy, marker_timestamp_unix_secs, parse_release_gc_horizon,
    parse_release_token, release_path,
};
use crate::disk::{
    ConditionalFileUpdate, DiskAPI, DiskStore, RUSTFS_META_BUCKET, RUSTFS_META_MULTIPART_BUCKET, error::DiskError,
};
use crate::error::{Result, StorageError};
use crate::object_api::ObjectInfo;
use crate::set_disk::core::multipart_source::confirm_target;
use crate::set_disk::{EVENT_SET_DISK_WRITE, LOG_COMPONENT_ECSTORE, LOG_SUBSYSTEM_SET_DISK, SetDisks};
use crate::store::ECStore;
use bytes::Bytes;
use futures::future::join_all;
use rustfs_filemeta::{FileInfo, FileMeta};
use rustfs_utils::http::{insert_str, try_get_consistent_str};
use rustfs_utils::path::encode_dir_object;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::io::AsyncReadExt;
use uuid::Uuid;

const MAX_BYTES: u64 = 4096;
/// Retention window for settled admin publication, release, and multipart
/// installation witnesses. Strictly exceeds the 30-day admin receipt retention
/// plus the 24-hour upload lifetime and a clock-skew margin.
pub const ADMIN_WITNESS_RETENTION: Duration = Duration::days(35);
const RELEASE_HORIZON_SKEW_MARGIN: Duration = Duration::hours(1);
const WITNESS_GC_SCAN_BUDGET: usize = 512;
const WITNESS_GC_DELETE_BUDGET: usize = 64;

// Deliberately omit user metadata, tags, keys, retention and credential
// material. A receipt is useful only for the attempt that named this scope.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Publication {
    scope: [u8; 32],
    attempt: Uuid,
    protection: bool,
    // Only section write times, never the legal hold or retain-until values.
    lock_updates: [Option<String>; 2],
    quorum: usize,
    version: Option<Uuid>,
    body: Uuid,
    modified: OffsetDateTime,
    size: i64,
    etag: Option<String>,
}

fn scope(deployment: Uuid, bucket: &str, key: &str, incarnation: Uuid, attempt: Uuid, ids: &[Uuid]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rustfs-admin-publication-v1\0");
    hash.update(deployment.as_bytes());
    hash.update(incarnation.as_bytes());
    hash.update(attempt.as_bytes());
    hash.update(bucket);
    hash.update([0]);
    hash.update(key);
    hash.update([0]);
    for id in ids {
        hash.update(id.as_bytes());
    }
    hash.finalize().into()
}

fn path(scope: &[u8; 32]) -> String {
    let hex = faster_hex::hex_string(scope);
    format!("{RECORDS_PREFIX}{}/v1-{hex}", &hex[..2])
}

fn valid_set(ids: &[Uuid], width: usize) -> bool {
    !ids.is_empty() && ids.len() == width && !ids.iter().any(Uuid::is_nil) && ids.iter().collect::<HashSet<_>>().len() == width
}

impl Publication {
    fn capture(scope: [u8; 32], attempt: Uuid, quorum: usize, info: &ObjectInfo) -> Option<Self> {
        let id = attempt.to_string();
        let protection = try_get_consistent_str(&info.user_defined, PROTECTION).ok()? == Some(id.as_str());
        if info.delete_marker
            || attempt.is_nil()
            || (!protection && try_get_consistent_str(&info.user_defined, BODY).ok()? != Some(id.as_str()))
        {
            return None;
        }
        // A native digest or a multipart digest is already the client-visible
        // ETag. A sealed legacy digest cannot be projected without its keys.
        let etag = info
            .etag
            .as_deref()
            .map(|value| value.trim_matches('"'))
            .filter(|value| {
                let (digest, parts) = value
                    .split_once('-')
                    .map_or((*value, None), |(digest, parts)| (digest, Some(parts)));
                digest.len() == 32
                    && digest.bytes().all(|c| c.is_ascii_hexdigit())
                    && parts.is_none_or(|part| part.parse::<u32>().is_ok_and(|n| (1..=10_000).contains(&n)))
            })
            .map(str::to_owned);
        let mut lock_updates = [None, None];
        if protection {
            for (update, suffix) in lock_updates.iter_mut().zip(LOCK_TIMESTAMPS) {
                *update = try_get_consistent_str(&info.user_defined, suffix).ok()?.map(str::to_owned);
            }
        }
        Some(Self {
            scope,
            attempt,
            protection,
            lock_updates,
            quorum,
            version: info.version_id,
            body: info.logical_body_revision().or(info.version_id.filter(|id| !id.is_nil()))?,
            modified: info.mod_time?,
            size: info.get_actual_size().ok().filter(|size| *size >= 0)?,
            etag,
        })
    }

    fn info(self, bucket: &str, object: &str) -> ObjectInfo {
        let mut info = ObjectInfo {
            bucket: bucket.to_owned(),
            name: object.to_owned(),
            size: self.size,
            actual_size: self.size,
            version_id: self.version,
            data_dir: Some(self.body),
            mod_time: Some(self.modified),
            etag: self.etag,
            ..Default::default()
        };
        for (suffix, timestamp) in LOCK_TIMESTAMPS.into_iter().zip(self.lock_updates) {
            if let Some(timestamp) = timestamp {
                insert_str(Arc::make_mut(&mut info.user_defined), suffix, timestamp);
            }
        }
        insert_str(
            Arc::make_mut(&mut info.user_defined),
            if self.protection { PROTECTION } else { BODY },
            self.attempt.to_string(),
        );
        info
    }

    fn release_timestamp(&self) -> Option<i64> {
        let mut ts = self.modified.unix_timestamp();
        if self.protection {
            for raw in self.lock_updates.iter().flatten() {
                let parsed = OffsetDateTime::parse(raw, &Rfc3339).ok()?.unix_timestamp();
                ts = ts.max(parsed);
            }
        }
        Some(ts)
    }
}

// Count independent physical members of just one original set. A 2/4
// candidate is not a completed publication, even if normal reads succeed.
fn confirmed(
    rows: impl IntoIterator<Item = Publication>,
    scope: [u8; 32],
    attempt: Uuid,
    width: usize,
) -> Result<Option<Publication>> {
    let mut answer = None;
    let mut votes = 0;
    for row in rows {
        if row.scope != scope
            || row.attempt != attempt
            || row.body.is_nil()
            || row.size < 0
            || row.quorum <= width / 2
            || row.quorum > width
            || answer.as_ref().is_some_and(|old| old != &row)
        {
            return Err(StorageError::CorruptedBackend);
        }
        answer = Some(row);
        votes += 1;
    }
    Ok(answer.filter(|row| votes >= row.quorum))
}

async fn read_control_limited(disk: &DiskStore, path: &str, max_bytes: u64) -> Option<Vec<u8>> {
    let file = disk.read_file(RUSTFS_META_BUCKET, path).await.ok()?;
    let mut bytes = Vec::new();
    file.take(max_bytes + 1).read_to_end(&mut bytes).await.ok()?;
    (bytes.len() as u64 <= max_bytes).then_some(bytes)
}

async fn read_control(disk: &DiskStore, path: &str) -> Option<Vec<u8>> {
    read_control_limited(disk, path, MAX_BYTES).await
}

async fn compare_and_update_with_lock_retry(
    disk: &DiskStore,
    path: &str,
    expected: Option<Bytes>,
    replacement: Option<Bytes>,
) -> crate::disk::error::Result<ConditionalFileUpdate> {
    let mut result = disk
        .compare_and_update_file(RUSTFS_META_BUCKET, path, expected.clone(), replacement.clone())
        .await;
    for attempt in 0..16u64 {
        if !result.as_ref().is_err_and(is_cas_lock_busy) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(((attempt + 1) * 2).min(15))).await;
        result = disk
            .compare_and_update_file(RUSTFS_META_BUCKET, path, expected.clone(), replacement.clone())
            .await;
    }
    result
}

async fn read_disk_release_gc_horizon(disk: &DiskStore) -> Option<i64> {
    let raw = read_control_limited(disk, RELEASE_GC_HORIZON_PATH, 16).await?;
    parse_release_gc_horizon(&raw)
}

async fn advance_disk_release_gc_horizon(disk: &DiskStore, target: i64) -> bool {
    for _ in 0..16 {
        let current_raw = read_control_limited(disk, RELEASE_GC_HORIZON_PATH, 16).await;
        let current = current_raw.as_deref().and_then(parse_release_gc_horizon);
        if current.is_some_and(|existing| existing >= target) {
            return true;
        }
        let expected = match (&current_raw, current) {
            (Some(raw), Some(_)) => Some(Bytes::copy_from_slice(raw)),
            (None, None) => None,
            (Some(_), None) => return false,
            (None, Some(_)) => unreachable!(),
        };
        let replacement = Bytes::copy_from_slice(&encode_release_gc_horizon(target));
        match compare_and_update_with_lock_retry(disk, RELEASE_GC_HORIZON_PATH, expected, Some(replacement)).await {
            Ok(ConditionalFileUpdate::Updated) => {
                return read_disk_release_gc_horizon(disk)
                    .await
                    .is_some_and(|stored| stored >= target);
            }
            Ok(ConditionalFileUpdate::Mismatch | ConditionalFileUpdate::Missing) => continue,
            Err(_) => return false,
        }
    }
    read_disk_release_gc_horizon(disk)
        .await
        .is_some_and(|stored| stored >= target)
}

async fn max_cohort_release_gc_horizon(disks: &[Option<DiskStore>], ids: &[Uuid]) -> Option<i64> {
    let horizons = join_all(disks.iter().zip(ids).map(|(disk, id)| async move {
        let disk = disk.as_ref()?;
        if disk.get_disk_id().await.ok().flatten() != Some(*id) {
            return None;
        }
        read_disk_release_gc_horizon(disk).await
    }))
    .await;
    horizons.into_iter().flatten().max()
}

// The durable quorum is a precondition for releasing any of the original
// witnesses, not a best-effort second write after publication. A conflicting
// CAS can count only when an exact readback proves an identical earlier vote.
async fn install_verified(disks: &[Option<DiskStore>], ids: &[Uuid], path: &str, value: Bytes, required: usize) -> Result<()> {
    if !valid_set(ids, disks.len()) || required <= ids.len() / 2 || required > ids.len() || value.len() as u64 > MAX_BYTES {
        return Err(StorageError::CorruptedBackend);
    }
    let votes = join_all(disks.iter().zip(ids).map(|(disk, id)| {
        let value = value.clone();
        async move {
            let Some(disk) = disk else { return false };
            if disk.get_disk_id().await.ok().flatten() != Some(*id) {
                return false;
            }
            let write = compare_and_update_with_lock_retry(disk, path, None, Some(value.clone())).await;
            matches!(write, Ok(ConditionalFileUpdate::Updated | ConditionalFileUpdate::Mismatch))
                && read_control(disk, path).await.as_deref() == Some(value.as_ref())
        }
    }))
    .await;
    if votes.into_iter().filter(|vote| *vote).count() < required {
        return Err(StorageError::ErasureWriteQuorum);
    }
    Ok(())
}

async fn inspect_release_votes(disks: &[Option<DiskStore>], ids: &[Uuid], attempt: Uuid) -> (usize, Option<Bytes>) {
    let path = release_path(attempt);
    let votes = join_all(disks.iter().zip(ids).map(|(disk, id)| {
        let path = &path;
        async move {
            let disk = disk.as_ref()?;
            if disk.get_disk_id().await.ok().flatten() != Some(*id) {
                return None;
            }
            let bytes = read_control(disk, path).await?;
            parse_release_token(&bytes, attempt).map(|_| Bytes::from(bytes))
        }
    }))
    .await;
    let mut count = 0usize;
    let mut sample = None;
    for token in votes.into_iter().flatten() {
        count += 1;
        if sample.is_none() || (sample.as_ref().is_some_and(|s: &Bytes| s.len() < token.len())) {
            sample = Some(token);
        }
    }
    (count, sample)
}

async fn release_votes(disks: &[Option<DiskStore>], ids: &[Uuid], attempt: Uuid) -> usize {
    inspect_release_votes(disks, ids, attempt).await.0
}

impl Publication {
    async fn persist_and_release(&self, disks: &[Option<DiskStore>], ids: &[Uuid]) -> Result<()> {
        let bytes = Bytes::from(serde_json::to_vec(self).map_err(|_| StorageError::CorruptedBackend)?);
        install_verified(disks, ids, &path(&self.scope), bytes, self.quorum).await?;
        let path = release_path(self.attempt);
        let value = match self.release_timestamp() {
            Some(ts) => Bytes::copy_from_slice(&encode_release_token(self.attempt, ts)),
            None => Bytes::copy_from_slice(self.attempt.as_bytes()),
        };
        install_verified(disks, ids, &path, value, self.quorum).await
    }
}

impl SetDisks {
    /// Repair cannot turn a partial rename or metadata update into evidence
    /// of a successful publication. A release token is issued only after a
    /// write quorum archived the publication, so any surviving cohort release
    /// token (or a cohort release-GC horizon covering an expired marker)
    /// authorizes re-seeding replacement slots (including after P drives
    /// are replaced in an EC D+P set), while zero tokens remain blocked.
    pub(super) async fn prepare_admin_repair(&self, fi: &FileInfo) -> crate::disk::error::Result<()> {
        for suffix in [BODY, PROTECTION] {
            let Some(marker) = try_get_consistent_str(&fi.metadata, suffix).map_err(|_| DiskError::FileCorrupt)? else {
                continue;
            };
            let attempt = Uuid::parse_str(marker).map_err(|_| DiskError::FileCorrupt)?;
            let ids = self.cohort_disk_ids().map_err(|_| DiskError::DiskOngoingReq)?;
            let disks = self.disk_inventory().await;
            if attempt.is_nil() || !valid_set(ids, disks.len()) {
                return Err(DiskError::FileCorrupt);
            }
            let required = fi.write_quorum(self.default_write_quorum());
            if required <= ids.len() / 2 {
                return Err(DiskError::DiskOngoingReq);
            }
            let (votes, sample_token) = inspect_release_votes(&disks, ids, attempt).await;
            if votes == 0 {
                let marker_ts = marker_timestamp_unix_secs(fi.mod_time, &fi.metadata, suffix);
                let horizon = max_cohort_release_gc_horizon(&disks, ids).await;
                if let (Some(ts), Some(horizon)) = (marker_ts, horizon)
                    && ts <= horizon
                {
                    let synced = join_all(disks.iter().zip(ids).map(|(disk, id)| async move {
                        let Some(disk) = disk else { return false };
                        disk.get_disk_id().await.ok().flatten() == Some(*id)
                            && advance_disk_release_gc_horizon(disk, horizon).await
                    }))
                    .await
                    .into_iter()
                    .filter(|ok| *ok)
                    .count();
                    if synced < required {
                        return Err(DiskError::DiskOngoingReq);
                    }
                    continue;
                }
                return Err(DiskError::DiskOngoingReq);
            }
            if votes < ids.len() {
                let path = release_path(attempt);
                let token = sample_token.unwrap_or_else(|| Bytes::copy_from_slice(attempt.as_bytes()));
                install_verified(&disks, ids, &path, token, required)
                    .await
                    .map_err(|_| DiskError::DiskOngoingReq)?;
            }
        }
        Ok(())
    }

    pub(super) async fn record_admin_publication(
        &self,
        bucket: &str,
        key: &str,
        fi: &FileInfo,
        versioned: bool,
        attempt: Uuid,
        incarnation: Uuid,
    ) {
        // Native commit cannot be undone for a receipt failure. The disk
        // retire guard keeps the evidence available to the next lookup.
        if self
            .archive_publication(bucket, key, fi, versioned, attempt, incarnation)
            .await
            .is_err()
        {
            tracing::warn!(
                event = EVENT_SET_DISK_WRITE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_SET_DISK,
                state = "publication_pending",
                "Admin publication evidence pending"
            );
        }
    }

    async fn archive_publication(
        &self,
        bucket: &str,
        key: &str,
        fi: &FileInfo,
        versioned: bool,
        attempt: Uuid,
        incarnation: Uuid,
    ) -> Result<Publication> {
        let ids = self.cohort_disk_ids()?;
        if !valid_set(ids, self.set_drive_count) || incarnation.is_nil() || self.format.id.is_nil() {
            return Err(StorageError::CorruptedBackend);
        }
        let scope = scope(self.format.id, bucket, key, incarnation, attempt, ids);
        let info = ObjectInfo::from_file_info(fi, bucket, key, versioned);
        let row = Publication::capture(scope, attempt, fi.write_quorum(self.default_write_quorum()), &info)
            .ok_or(StorageError::CorruptedBackend)?;
        let disks = self.disk_inventory().await;
        row.persist_and_release(&disks, ids).await?;
        Ok(row)
    }

    /// A process may have stopped after physical publication but before
    /// archiving the result. Reuse the native completion grouping rules on
    /// this exact key, never a cached HEAD or a union of separate fanouts.
    async fn recover_admin_publication(
        &self,
        bucket: &str,
        key: &str,
        incarnation: Uuid,
        attempt: Uuid,
    ) -> Result<Option<Publication>> {
        let ids = self.cohort_disk_ids()?;
        if !valid_set(ids, self.set_drive_count) {
            return Err(StorageError::CorruptedBackend);
        }
        // Lock order is bucket lifecycle (caller), then one exact key.
        let guard = self.acquire_read_lock_diag("admin_publication", bucket, key).await?;
        let disks = self.disk_inventory().await;
        let physical = join_all(disks.iter().zip(ids).map(|(disk, id)| async move {
            match disk {
                Some(disk) if disk.get_disk_id().await.ok().flatten() == Some(*id) => Some(disk.clone()),
                _ => None,
            }
        }))
        .await;
        let (raw, errors) = Self::read_all_raw_file_info(&physical, bucket, key, false).await;
        let marker = attempt.to_string();
        let candidates = raw
            .into_iter()
            .zip(errors)
            .map(|(raw, error)| {
                if error.is_some() {
                    return None;
                }
                let raw = raw?;
                let (metadata, _) = FileMeta::load_with_borrowed_inline_data(&raw.buf).ok()?;
                let mut candidate = None;
                // Check the head and then its history in the same snapshot.
                // Avoid decoding every unrelated version or cloning inline data.
                for version in metadata.versions {
                    if memchr::memmem::find(&version.meta, marker.as_bytes()).is_none() {
                        continue;
                    }
                    let fi = version.into_fileinfo(bucket, key, true).ok()?;
                    if !fi.deleted
                        && !fi.tier_free_version()
                        && [BODY, PROTECTION]
                            .into_iter()
                            .any(|suffix| try_get_consistent_str(&fi.metadata, suffix).ok().flatten() == Some(marker.as_str()))
                    {
                        if candidate.is_some() {
                            return None;
                        }
                        candidate = Some(fi);
                    }
                }
                candidate
            })
            .collect();
        for (fi, votes) in Self::admin_publication_physical_groups(candidates, &marker) {
            let required = fi.write_quorum(self.default_write_quorum());
            if votes < required || required <= ids.len() / 2 {
                continue;
            }
            if try_get_consistent_str(&fi.metadata, BODY).map_err(|_| StorageError::CorruptedBackend)? == Some(marker.as_str())
                && let Some(upload) = try_get_consistent_str(&fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID)
                    .map_err(|_| StorageError::CorruptedBackend)?
                && let Some(publication) = Self::validate_completed_multipart_publication(bucket, key, upload, &fi)?
            {
                confirm_target(&physical, &publication, &self.multipart_proof_verification_context()).await?;
            }
            if guard.is_lock_lost() {
                return Err(StorageError::PreconditionFailed);
            }
            let row = self
                .archive_publication(bucket, key, &fi, fi.version_id.is_some(), attempt, incarnation)
                .await?;
            return Ok(Some(row));
        }
        Ok(None)
    }

    fn admin_publication_physical_groups(candidates: Vec<Option<FileInfo>>, marker: &str) -> Vec<(FileInfo, usize)> {
        let disk_count = candidates.len();
        let mut groups: HashMap<[u8; 32], (FileInfo, usize)> = HashMap::new();
        for (physical_index, candidate) in candidates.into_iter().enumerate() {
            let Some(fi) = candidate else { continue };
            let valid_data_dir = fi.data_dir.is_some_and(|directory| !directory.is_nil())
                || (fi.data_dir.is_none()
                    && (fi.version_id.is_some_and(|version| !version.is_nil())
                        || try_get_consistent_str(&fi.metadata, crate::object_api::LOGICAL_BODY_REVISION_SUFFIX)
                            .ok()
                            .flatten()
                            .and_then(|v| Uuid::parse_str(v.trim()).ok())
                            .is_some_and(|id| !id.is_nil()))
                    && try_get_consistent_str(&fi.metadata, PROTECTION).ok().flatten() == Some(marker));
            if !crate::set_disk::file_info_is_valid_for_metadata(&fi)
                || fi.deleted
                || fi.tier_free_version()
                || !valid_data_dir
                || !fi.has_valid_erasure_geometry()
                || fi.erasure.distribution.len() != disk_count
                || fi.erasure.distribution.get(physical_index) != Some(&fi.erasure.index)
            {
                continue;
            }
            let hash = Self::file_info_quorum_hash(&fi);
            let group = groups.entry(hash).or_insert((fi, 0));
            group.1 += 1;
        }
        groups.into_values().collect()
    }

    async fn admin_publication(&self, bucket: &str, key: &str, incarnation: Uuid, attempt: Uuid) -> Result<Option<Publication>> {
        let ids = self.cohort_disk_ids()?;
        if !valid_set(ids, self.set_drive_count) {
            return Err(StorageError::CorruptedBackend);
        }
        let scope = scope(self.format.id, bucket, key, incarnation, attempt, ids);
        let path = path(&scope);
        let disks = self.disk_inventory().await;
        let rows = join_all(disks.iter().zip(ids).map(|(disk, id)| {
            let path = &path;
            async move {
                let disk = disk.as_ref()?;
                if disk.get_disk_id().await.ok().flatten() != Some(*id) {
                    return None;
                }
                serde_json::from_slice::<Publication>(&read_control(disk, path).await?).ok()
            }
        }))
        .await;
        let result = confirmed(rows.into_iter().flatten(), scope, attempt, ids.len())?;
        if let Some(row) = &result
            && release_votes(&disks, ids, attempt).await < row.quorum
        {
            // A concurrent CAS may have renamed its vote but not yet synced
            // the parent. Re-enter the disk CAS before issuing any release.
            row.persist_and_release(&disks, ids).await?;
        }
        Ok(result)
    }
}

impl ECStore {
    /// Return minimal publication facts only for a previously admitted
    /// attempt. Absence never establishes that a write can be repeated.
    pub async fn read_admin_publication(
        &self,
        bucket: &str,
        object: &str,
        incarnation: Uuid,
        attempt: Uuid,
    ) -> Result<Option<ObjectInfo>> {
        if attempt.is_nil() || incarnation.is_nil() || self.id.is_nil() {
            return Err(StorageError::PreconditionFailed);
        }
        let lifecycle = self.acquire_bucket_incarnation_fence(bucket, incarnation).await?;
        let key = encode_dir_object(object);
        let mut result = None;
        for pool in &self.pools {
            let set = pool.get_disks_by_key(&key);
            if set.format.id != self.id {
                return Err(StorageError::CorruptedBackend);
            }
            if let Some(row) = set.admin_publication(bucket, &key, incarnation, attempt).await? {
                if result.is_some() {
                    return Err(StorageError::CorruptedBackend);
                }
                result = Some(row.info(bucket, object));
            }
        }
        if result.is_none() {
            for pool in &self.pools {
                let set = pool.get_disks_by_key(&key);
                if let Some(row) = set.recover_admin_publication(bucket, &key, incarnation, attempt).await? {
                    if result.is_some() {
                        return Err(StorageError::CorruptedBackend);
                    }
                    result = Some(row.info(bucket, object));
                }
            }
        }
        if lifecycle.is_lock_lost() {
            return Err(StorageError::PreconditionFailed);
        }
        Ok(result)
    }

    /// Bounded post-settlement TTL garbage collection for sharded admin
    /// publication records, release tokens, and multipart installation
    /// descriptors under `.rustfs.sys/admin-publication/`.
    ///
    /// Release tokens are deleted only after advancing a durable per-disk
    /// `release-gc-horizon-v1` marker past the object timestamp, so aged
    /// objects on disk never fail future overwrites, deletes, or heals.
    pub async fn gc_admin_publication_witnesses_once(
        &self,
        cursor: Option<String>,
        now: OffsetDateTime,
    ) -> Result<Option<String>> {
        const CATEGORIES: [&str; 3] = [RECORDS_PREFIX, RELEASES_PREFIX, INSTALLATIONS_PREFIX];

        let start = cursor
            .as_deref()
            .and_then(parse_witness_gc_cursor)
            .unwrap_or(WitnessGcCursor {
                pool_idx: 0,
                set_idx: 0,
                cat_idx: 0,
                shard: 0,
                disk_idx: 0,
                after_entry: None,
            });
        let retention_cutoff = (now - ADMIN_WITNESS_RETENTION).unix_timestamp();
        let release_delete_cutoff = (now - ADMIN_WITNESS_RETENTION - RELEASE_HORIZON_SKEW_MARGIN).unix_timestamp();

        let mut scanned = 0usize;
        let mut deleted = 0usize;

        for (pool_idx, pool) in self.pools.iter().enumerate() {
            if pool_idx < start.pool_idx {
                continue;
            }
            for (set_idx, set) in pool.disk_set.iter().enumerate() {
                if pool_idx == start.pool_idx && set_idx < start.set_idx {
                    continue;
                }
                let disks = set.disk_inventory().await;
                if disks.iter().all(Option::is_none) {
                    continue;
                }
                for (cat_idx, prefix) in CATEGORIES.iter().enumerate() {
                    if pool_idx == start.pool_idx && set_idx == start.set_idx && cat_idx < start.cat_idx {
                        continue;
                    }
                    let at_start_cat = pool_idx == start.pool_idx && set_idx == start.set_idx && cat_idx == start.cat_idx;
                    let min_shard = if at_start_cat { start.shard } else { 0 };
                    let mut shards = BTreeSet::new();
                    let dir = prefix.trim_end_matches('/');
                    for disk in disks.iter().flatten() {
                        let Ok(entries) = disk.list_dir("", RUSTFS_META_BUCKET, dir, -1).await else {
                            continue;
                        };
                        for entry in entries {
                            if let Some(shard) = parse_shard_dir(&entry)
                                && shard >= min_shard
                            {
                                shards.insert(shard);
                            }
                        }
                    }
                    for shard in shards {
                        if scanned >= WITNESS_GC_SCAN_BUDGET || deleted >= WITNESS_GC_DELETE_BUDGET {
                            return Ok(Some(format_witness_gc_cursor(&WitnessGcCursor {
                                pool_idx,
                                set_idx,
                                cat_idx,
                                shard,
                                disk_idx: 0,
                                after_entry: None,
                            })));
                        }
                        let at_start_shard = at_start_cat && shard == start.shard;
                        let min_disk = if at_start_shard { start.disk_idx } else { 0 };
                        let shard_dir = format!("{prefix}{shard:02x}");
                        for (disk_idx, disk) in disks.iter().enumerate() {
                            if disk_idx < min_disk {
                                continue;
                            }
                            let Some(disk) = disk else {
                                continue;
                            };
                            if scanned >= WITNESS_GC_SCAN_BUDGET || deleted >= WITNESS_GC_DELETE_BUDGET {
                                return Ok(Some(format_witness_gc_cursor(&WitnessGcCursor {
                                    pool_idx,
                                    set_idx,
                                    cat_idx,
                                    shard,
                                    disk_idx,
                                    after_entry: None,
                                })));
                            }
                            let Ok(mut entries) = disk.list_dir("", RUSTFS_META_BUCKET, &shard_dir, -1).await else {
                                continue;
                            };
                            entries.sort_unstable();
                            let after_entry = if at_start_shard && disk_idx == start.disk_idx {
                                start.after_entry.as_deref()
                            } else {
                                None
                            };
                            let mut horizon_cache: Option<Option<i64>> = None;
                            let mut horizon_advanced = false;
                            let mut last_processed: Option<String> = None;
                            for entry in entries {
                                if let Some(after) = after_entry
                                    && entry.as_str() <= after
                                {
                                    continue;
                                }
                                let attempt = match cat_idx {
                                    0 => {
                                        if !is_valid_record_entry(&entry, shard) {
                                            continue;
                                        }
                                        None
                                    }
                                    1 | 2 => {
                                        let Some(attempt) = parse_uuid_witness_entry(&entry, shard) else {
                                            continue;
                                        };
                                        Some(attempt)
                                    }
                                    _ => break,
                                };
                                if scanned >= WITNESS_GC_SCAN_BUDGET || deleted >= WITNESS_GC_DELETE_BUDGET {
                                    return Ok(Some(format_witness_gc_cursor(&WitnessGcCursor {
                                        pool_idx,
                                        set_idx,
                                        cat_idx,
                                        shard,
                                        disk_idx,
                                        after_entry: last_processed.or_else(|| after_entry.map(str::to_owned)),
                                    })));
                                }
                                let rel_path = format!("{shard_dir}/{entry}");
                                last_processed = Some(entry);
                                match cat_idx {
                                    0 => {
                                        scanned += 1;
                                        let Some(raw) = read_control_limited(disk, &rel_path, MAX_BYTES).await else {
                                            continue;
                                        };
                                        let Ok(row) = serde_json::from_slice::<Publication>(&raw) else {
                                            continue;
                                        };
                                        let Some(ts) = row.release_timestamp() else {
                                            continue;
                                        };
                                        if ts > retention_cutoff {
                                            continue;
                                        }
                                        let has_release = read_control_limited(disk, &release_path(row.attempt), 24)
                                            .await
                                            .is_some_and(|b| parse_release_token(&b, row.attempt).is_some());
                                        let settled = if has_release {
                                            true
                                        } else {
                                            let h = match horizon_cache {
                                                Some(cached) => cached,
                                                None => {
                                                    let fetched = read_disk_release_gc_horizon(disk).await;
                                                    horizon_cache = Some(fetched);
                                                    fetched
                                                }
                                            };
                                            h.is_some_and(|retired| ts <= retired)
                                        };
                                        if !settled {
                                            continue;
                                        }
                                        if matches!(
                                            compare_and_update_with_lock_retry(disk, &rel_path, Some(Bytes::from(raw)), None)
                                                .await,
                                            Ok(ConditionalFileUpdate::Updated)
                                        ) {
                                            deleted += 1;
                                        }
                                    }
                                    1 => {
                                        let Some(attempt) = attempt else {
                                            continue;
                                        };
                                        scanned += 1;
                                        let Some(raw) = read_control_limited(disk, &rel_path, 24).await else {
                                            continue;
                                        };
                                        let Some(Some(anchor_ts)) = parse_release_token(&raw, attempt) else {
                                            continue;
                                        };
                                        if anchor_ts > release_delete_cutoff {
                                            continue;
                                        }
                                        if !horizon_advanced {
                                            if !advance_disk_release_gc_horizon(disk, retention_cutoff).await {
                                                break;
                                            }
                                            horizon_advanced = true;
                                        }
                                        if matches!(
                                            compare_and_update_with_lock_retry(disk, &rel_path, Some(Bytes::from(raw)), None)
                                                .await,
                                            Ok(ConditionalFileUpdate::Updated)
                                        ) {
                                            deleted += 1;
                                        }
                                    }
                                    2 => {
                                        scanned += 1;
                                        let Some(raw) = read_control_limited(disk, &rel_path, MAX_INSTALL_RECORD as u64).await
                                        else {
                                            continue;
                                        };
                                        let Ok(descriptor) = serde_json::from_slice::<AdminInstallDescriptor>(&raw) else {
                                            continue;
                                        };
                                        let Ok(info) = descriptor.info() else {
                                            continue;
                                        };
                                        let Some(created) = info.mod_time else {
                                            continue;
                                        };
                                        if created.unix_timestamp() > retention_cutoff {
                                            continue;
                                        }
                                        let upload_absent = matches!(
                                            disk.list_dir("", RUSTFS_META_MULTIPART_BUCKET, &descriptor.path, 1).await,
                                            Err(DiskError::FileNotFound | DiskError::PathNotFound | DiskError::VolumeNotFound)
                                        );
                                        if !upload_absent {
                                            continue;
                                        }
                                        if matches!(
                                            compare_and_update_with_lock_retry(disk, &rel_path, Some(Bytes::from(raw)), None)
                                                .await,
                                            Ok(ConditionalFileUpdate::Updated)
                                        ) {
                                            deleted += 1;
                                        }
                                    }
                                    _ => break,
                                }
                            }
                        }
                        if scanned >= WITNESS_GC_SCAN_BUDGET || deleted >= WITNESS_GC_DELETE_BUDGET {
                            return Ok(next_witness_gc_cursor(
                                self.pools.len(),
                                pool.disk_set.len(),
                                pool_idx,
                                set_idx,
                                cat_idx,
                                shard,
                            ));
                        }
                    }
                }
            }
        }
        Ok(None)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WitnessGcCursor {
    pool_idx: usize,
    set_idx: usize,
    cat_idx: usize,
    shard: u8,
    disk_idx: usize,
    after_entry: Option<String>,
}

fn format_witness_gc_cursor(cursor: &WitnessGcCursor) -> String {
    match &cursor.after_entry {
        Some(entry) => format!(
            "{}:{}:{}:{:02x}:{}:{entry}",
            cursor.pool_idx, cursor.set_idx, cursor.cat_idx, cursor.shard, cursor.disk_idx
        ),
        None if cursor.disk_idx > 0 => format!(
            "{}:{}:{}:{:02x}:{}",
            cursor.pool_idx, cursor.set_idx, cursor.cat_idx, cursor.shard, cursor.disk_idx
        ),
        None => format!("{}:{}:{}:{:02x}", cursor.pool_idx, cursor.set_idx, cursor.cat_idx, cursor.shard),
    }
}

fn parse_witness_gc_cursor(raw: &str) -> Option<WitnessGcCursor> {
    let mut parts = raw.split(':');
    let pool_idx = parts.next()?.parse::<usize>().ok()?;
    let set_idx = parts.next()?.parse::<usize>().ok()?;
    let cat_idx = parts.next()?.parse::<usize>().ok()?;
    let shard_str = parts.next()?;
    if cat_idx >= 3 || shard_str.len() != 2 {
        return None;
    }
    let shard = u8::from_str_radix(shard_str, 16).ok()?;
    let disk_idx = match parts.next() {
        None => 0,
        Some(raw_disk) => raw_disk.parse::<usize>().ok()?,
    };
    let after_entry = match parts.next() {
        None => None,
        Some(entry) if !entry.is_empty() && parts.next().is_none() => Some(entry.to_owned()),
        Some(_) => return None,
    };
    Some(WitnessGcCursor {
        pool_idx,
        set_idx,
        cat_idx,
        shard,
        disk_idx,
        after_entry,
    })
}

fn next_witness_gc_cursor(
    pool_count: usize,
    set_count: usize,
    pool_idx: usize,
    set_idx: usize,
    cat_idx: usize,
    shard: u8,
) -> Option<String> {
    let at = |pool_idx, set_idx, cat_idx, shard| {
        format_witness_gc_cursor(&WitnessGcCursor {
            pool_idx,
            set_idx,
            cat_idx,
            shard,
            disk_idx: 0,
            after_entry: None,
        })
    };
    if let Some(next_shard) = shard.checked_add(1) {
        return Some(at(pool_idx, set_idx, cat_idx, next_shard));
    }
    if cat_idx + 1 < 3 {
        return Some(at(pool_idx, set_idx, cat_idx + 1, 0));
    }
    if set_idx + 1 < set_count {
        return Some(at(pool_idx, set_idx + 1, 0, 0));
    }
    if pool_idx + 1 < pool_count {
        return Some(at(pool_idx + 1, 0, 0, 0));
    }
    None
}

fn parse_shard_dir(entry: &str) -> Option<u8> {
    let trimmed = entry.trim_end_matches('/');
    if trimmed.len() != 2 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let shard = u8::from_str_radix(trimmed, 16).ok()?;
    (format!("{shard:02x}") == trimmed).then_some(shard)
}

fn is_valid_record_entry(entry: &str, shard: u8) -> bool {
    let Some(hex) = entry.strip_prefix("v1-") else {
        return false;
    };
    hex.len() == 64 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) && hex.starts_with(&format!("{shard:02x}"))
}

fn parse_uuid_witness_entry(entry: &str, shard: u8) -> Option<Uuid> {
    let raw = entry.strip_prefix("v1-")?;
    let id = Uuid::try_parse(raw).ok()?;
    (!id.is_nil() && id.to_string() == raw && id.as_bytes()[0] == shard).then_some(id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
    use crate::object_api::{ObjectOptions, PutObjReader};
    use crate::storage_api_contracts::{
        bucket::{BucketOperations as _, MakeBucketOptions},
        object::{ObjectIO as _, ObjectOperations as _},
    };

    #[test]
    fn admin_publication_requires_a_consistent_original_write_quorum() {
        let attempt = Uuid::new_v4();
        let members = (0..4).map(|_| Uuid::new_v4()).collect::<Vec<_>>();
        assert!(valid_set(&members, 4));
        assert!(!valid_set(&[members[0], members[0]], 2));
        let deployment = Uuid::new_v4();
        let incarnation = Uuid::new_v4();
        let expected = scope(deployment, "photos", "a", incarnation, attempt, &members);
        assert_ne!(expected, scope(deployment, "photos", "a/", incarnation, attempt, &members));
        let mut info = ObjectInfo {
            data_dir: Some(Uuid::new_v4()),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            size: 11,
            ..Default::default()
        };
        assert!(Publication::capture(expected, attempt, 3, &info).is_none());
        insert_str(Arc::make_mut(&mut info.user_defined), BODY, attempt.to_string());
        let row = Publication::capture(expected, attempt, 3, &info).expect("bound object");
        assert!(
            confirmed(vec![row.clone(); 2], expected, attempt, 4)
                .expect("two disks")
                .is_none()
        );
        assert!(
            confirmed(vec![row.clone(); 3], expected, attempt, 4)
                .expect("three disks")
                .is_some()
        );
        assert!(confirmed(vec![row.clone(); 4], expected, Uuid::new_v4(), 4).is_err());
        let mut conflicting = row.clone();
        conflicting.version = Some(Uuid::new_v4());
        assert!(confirmed([row.clone(), row.clone(), row.clone(), conflicting], expected, attempt, 4).is_err());
        let mut weak = row;
        weak.quorum = 2;
        assert!(confirmed(vec![weak; 4], expected, attempt, 4).is_err());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn admin_publication_blocks_retirement_when_only_a_read_quorum_was_archived() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "pending-publication";
        let key = "object";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let incarnation = store.bucket_incarnation_id(bucket).await.expect("incarnation");
        let set = store.pools[0].get_disks_by_key(key);
        let ids = set.cohort_disk_ids().expect("original membership");
        assert_eq!(ids.len(), 4);
        let attempt = Uuid::new_v4();
        let file = path(&scope(store.id, bucket, key, incarnation, attempt, ids));
        // Two unavailable conditional writes at the post-rename boundary.
        // A mismatch alone must not count as an identical prior vote.
        for dir in &dirs[..2] {
            let target = dir.path().join(RUSTFS_META_BUCKET).join(&file);
            std::fs::create_dir_all(target.parent().expect("shard parent")).expect("create shard dir");
            std::fs::write(target, b"other").expect("block vote");
        }
        let mut opts = ObjectOptions {
            expected_bucket_incarnation_id: Some(incarnation),
            admin_publication_id: Some(attempt),
            ..Default::default()
        };
        insert_str(&mut opts.user_defined, BODY, attempt.to_string());
        let mut reader = PutObjReader::from_vec(vec![7; 1024]);
        let published = store
            .put_object(bucket, key, &mut reader, &opts)
            .await
            .expect("native commit");
        assert!(store.read_admin_publication(bucket, key, incarnation, attempt).await.is_err());
        for dir in &dirs {
            assert!(!dir.path().join(RUSTFS_META_BUCKET).join(release_path(attempt)).exists());
        }
        let disks = set.disk_inventory().await;
        let (raw, _) = SetDisks::read_all_raw_file_info(&disks, bucket, key, false).await;
        let metadata = FileMeta::load(&raw[0].as_ref().expect("native metadata").buf).expect("decode native metadata");
        let candidate = metadata.versions[0]
            .into_fileinfo(bucket, key, true)
            .expect("native candidate");
        assert!(matches!(set.prepare_admin_repair(&candidate).await, Err(DiskError::DiskOngoingReq)));
        let mut replacement = PutObjReader::from_vec(vec![7; 1024]);
        assert!(
            store
                .put_object(bucket, key, &mut replacement, &ObjectOptions::default())
                .await
                .is_err()
        );
        assert!(store.delete_object(bucket, key, ObjectOptions::default()).await.is_err());
        for dir in &dirs[..2] {
            std::fs::remove_file(dir.path().join(RUSTFS_META_BUCKET).join(&file)).expect("restore vote");
        }
        let archived = store
            .read_admin_publication(bucket, key, incarnation, attempt)
            .await
            .expect("recover original quorum")
            .expect("evidence");
        assert_eq!(archived.logical_body_revision(), published.logical_body_revision());
        let missing_release = dirs[0].path().join(RUSTFS_META_BUCKET).join(release_path(attempt));
        std::fs::remove_file(&missing_release).expect("simulate lagging repair slot");
        set.prepare_admin_repair(&candidate)
            .await
            .expect("repair confirmed publication");
        assert!(parse_release_token(&std::fs::read(&missing_release).expect("restored release"), attempt).is_some());
        store
            .delete_object(bucket, key, ObjectOptions::default())
            .await
            .expect("delete after release");
        let recovered = store
            .read_admin_publication(bucket, key, incarnation, attempt)
            .await
            .expect("read after deletion")
            .expect("retired evidence");
        assert_eq!(recovered.logical_body_revision(), published.logical_body_revision());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn admin_publication_persists_before_overwrite_and_survives_physical_deletion() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "publication-evidence";
        let key = "private/key";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let incarnation = store.bucket_incarnation_id(bucket).await.expect("incarnation");
        let attempt = Uuid::new_v4();
        let mut opts = ObjectOptions {
            expected_bucket_incarnation_id: Some(incarnation),
            admin_publication_id: Some(attempt),
            ..Default::default()
        };
        insert_str(&mut opts.user_defined, BODY, attempt.to_string());
        opts.user_defined
            .insert("x-amz-meta-private".into(), "never store user metadata".into());
        let mut reader = PutObjReader::from_vec(vec![3; 1024]);
        let committed = store
            .put_object(bucket, key, &mut reader, &opts)
            .await
            .expect("trusted write");
        let mut replacement = PutObjReader::from_vec(vec![3; 1024]);
        let replaced = store
            .put_object(bucket, key, &mut replacement, &ObjectOptions::default())
            .await
            .expect("same content rewrite");
        assert_ne!(committed.logical_body_revision(), replaced.logical_body_revision());
        store
            .delete_object(bucket, key, ObjectOptions::default())
            .await
            .expect("delete replacement");
        let proof = store
            .read_admin_publication(bucket, key, incarnation, attempt)
            .await
            .expect("read receipt")
            .expect("confirmed publication");
        assert_eq!(proof.logical_body_revision(), committed.logical_body_revision());
        assert_eq!(proof.mod_time, committed.mod_time);
        assert_eq!(proof.get_actual_size().expect("size"), 1024);
        assert!(!proof.user_defined.contains_key("x-amz-meta-private"));
        assert!(
            store
                .read_admin_publication(bucket, key, incarnation, Uuid::new_v4())
                .await
                .expect("different attempt")
                .is_none()
        );
        assert!(
            store
                .read_admin_publication(bucket, key, Uuid::new_v4(), attempt)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn copied_admin_object_strips_markers_while_admin_restore_retains_body() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "copy-admin-markers";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let incarnation = store.bucket_incarnation_id(bucket).await.expect("incarnation");
        let src_attempt = Uuid::new_v4();
        let src_protection = Uuid::new_v4();
        let mut src_opts = ObjectOptions {
            expected_bucket_incarnation_id: Some(incarnation),
            admin_publication_id: Some(src_attempt),
            ..Default::default()
        };
        insert_str(&mut src_opts.user_defined, BODY, src_attempt.to_string());
        insert_str(&mut src_opts.user_defined, PROTECTION, src_protection.to_string());
        let mut reader = PutObjReader::from_vec(b"payload-body".to_vec());
        let mut src_info = store
            .put_object(bucket, "src", &mut reader, &src_opts)
            .await
            .expect("put admin source");

        // Ordinary copy (admin_publication_id: None) must strip both BODY and PROTECTION
        // so the copied object can be overwritten and deleted without WouldBlock.
        src_info.put_object_reader = Some(PutObjReader::from_vec(b"payload-body".to_vec()));
        let copied = store
            .copy_object(
                bucket,
                "src",
                bucket,
                "copied",
                &mut src_info,
                &ObjectOptions::default(),
                &ObjectOptions::default(),
            )
            .await
            .expect("ordinary copy");
        assert!(!rustfs_utils::http::contains_key_str(&copied.user_defined, BODY));
        assert!(!rustfs_utils::http::contains_key_str(&copied.user_defined, PROTECTION));
        let mut overwrite = PutObjReader::from_vec(b"overwritten".to_vec());
        store
            .put_object(bucket, "copied", &mut overwrite, &ObjectOptions::default())
            .await
            .expect("overwrite copied object without WouldBlock");
        store
            .delete_object(bucket, "copied", ObjectOptions::default())
            .await
            .expect("delete copied object without WouldBlock");

        // Admin restore copy (admin_publication_id: Some(restore_attempt)) must retain BODY = restore_attempt
        // while stripping stale PROTECTION.
        let restore_attempt = Uuid::new_v4();
        src_info.put_object_reader = Some(PutObjReader::from_vec(b"payload-body".to_vec()));
        let restored = store
            .copy_object(
                bucket,
                "src",
                bucket,
                "restored",
                &mut src_info,
                &ObjectOptions::default(),
                &ObjectOptions {
                    expected_bucket_incarnation_id: Some(incarnation),
                    admin_publication_id: Some(restore_attempt),
                    ..Default::default()
                },
            )
            .await
            .expect("admin restore copy");
        assert_eq!(
            try_get_consistent_str(&restored.user_defined, BODY).expect("consistent body"),
            Some(restore_attempt.to_string().as_str())
        );
        assert!(!rustfs_utils::http::contains_key_str(&restored.user_defined, PROTECTION));
        let proof = store
            .read_admin_publication(bucket, "restored", incarnation, restore_attempt)
            .await
            .expect("read restore publication")
            .expect("confirmed restore");
        assert_eq!(proof.logical_body_revision(), restored.logical_body_revision());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn prepare_admin_repair_and_heal_succeed_after_ec_2_plus_2_parity_replacement() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "repair-ec-2-2";
        let key = "healed-key";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let incarnation = store.bucket_incarnation_id(bucket).await.expect("incarnation");
        let attempt = Uuid::new_v4();
        let mut opts = ObjectOptions {
            expected_bucket_incarnation_id: Some(incarnation),
            admin_publication_id: Some(attempt),
            ..Default::default()
        };
        insert_str(&mut opts.user_defined, BODY, attempt.to_string());
        let mut reader = PutObjReader::from_vec(vec![0x5a; 4096]);
        store
            .put_object(bucket, key, &mut reader, &opts)
            .await
            .expect("publish admin object");

        // Verify control files are sharded out of .rustfs.sys/ root.
        for dir in &dirs {
            let root_entries = std::fs::read_dir(dir.path().join(RUSTFS_META_BUCKET))
                .expect("read meta root")
                .map(|entry| entry.expect("entry").file_name().to_string_lossy().into_owned())
                .collect::<Vec<_>>();
            assert!(
                !root_entries.iter().any(|name| name.starts_with("admin-publication-")),
                "flat admin control files must not live in .rustfs.sys root: {root_entries:?}"
            );
            assert!(dir.path().join(RUSTFS_META_BUCKET).join(release_path(attempt)).is_file());
        }

        let set = store.pools[0].get_disks_by_key(key);
        let disks = set.disk_inventory().await;
        let (raw, _) = SetDisks::read_all_raw_file_info(&disks, bucket, key, false).await;
        let metadata = FileMeta::load(&raw[0].as_ref().expect("metadata").buf).expect("decode");
        let candidate = metadata.versions[0].into_fileinfo(bucket, key, true).expect("candidate");

        // Simulate replacing P = 2 drives in EC 2+2 (leaving 2 surviving release tokens < write_quorum = 3).
        for dir in &dirs[..2] {
            std::fs::remove_file(dir.path().join(RUSTFS_META_BUCKET).join(release_path(attempt))).expect("drop release");
            let obj_dir = dir.path().join(bucket).join(key);
            if obj_dir.exists() {
                std::fs::remove_dir_all(&obj_dir).expect("drop shards");
            }
        }
        set.prepare_admin_repair(&candidate)
            .await
            .expect("2 surviving release tokens must allow EC 2+2 repair");
        for dir in &dirs {
            assert!(
                parse_release_token(
                    &std::fs::read(dir.path().join(RUSTFS_META_BUCKET).join(release_path(attempt))).expect("reseeded release"),
                    attempt
                )
                .is_some()
            );
        }

        // Remove the release tokens & shards on the 2 replacement drives again and exercise full heal_object.
        for dir in &dirs[..2] {
            std::fs::remove_file(dir.path().join(RUSTFS_META_BUCKET).join(release_path(attempt))).expect("drop release");
            let obj_dir = dir.path().join(bucket).join(key);
            if obj_dir.exists() {
                std::fs::remove_dir_all(&obj_dir).expect("drop shards");
            }
        }
        let (heal, heal_err) = set
            .heal_object(bucket, key, "", &crate::set_disk::HealOpts::default())
            .await
            .expect("heal object on EC 2+2 after P drive replacement");
        assert!(heal_err.is_none(), "unexpected heal error: {heal_err:?}");
        assert!(heal.after.drives.iter().all(|drive| drive.state == "ok"));
        for dir in &dirs {
            assert!(dir.path().join(RUSTFS_META_BUCKET).join(release_path(attempt)).is_file());
        }
        store
            .delete_object(bucket, key, ObjectOptions::default())
            .await
            .expect("delete healed object without WouldBlock");

        // Zero release tokens must still fail with DiskOngoingReq.
        for dir in &dirs {
            let release = dir.path().join(RUSTFS_META_BUCKET).join(release_path(attempt));
            if release.exists() {
                std::fs::remove_file(release).expect("clear release");
            }
        }
        assert!(matches!(set.prepare_admin_repair(&candidate).await, Err(DiskError::DiskOngoingReq)));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn recover_admin_publication_handles_tiered_versioned_and_migrated_multipart_protection_edits() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "recover-protection";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let incarnation = store.bucket_incarnation_id(bucket).await.expect("incarnation");

        // Case 1: Remote-tiered versioned object (data_dir = None, version_id = Some(non-nil)) with PROTECTION edit.
        let tiered_key = "tiered-versioned";
        let version_id = Uuid::new_v4();
        let protection_attempt = Uuid::new_v4();
        let mut reader = PutObjReader::from_vec(b"tiered-bytes".to_vec());
        store
            .put_object(
                bucket,
                tiered_key,
                &mut reader,
                &ObjectOptions {
                    versioned: true,
                    version_id: Some(version_id.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("put versioned object");
        let set = store.pools[0].get_disks_by_key(tiered_key);
        let disks = set.disk_inventory().await;
        let (raw, _) = SetDisks::read_all_raw_file_info(&disks, bucket, tiered_key, false).await;
        for (slot, disk) in disks.iter().enumerate() {
            let disk = disk.as_ref().expect("disk");
            let metadata = FileMeta::load(&raw[slot].as_ref().expect("raw").buf).expect("decode");
            let mut fi = metadata.versions[0]
                .into_fileinfo(bucket, tiered_key, true)
                .expect("fileinfo");
            fi.data_dir = None;
            fi.data = None;
            fi.transition_status = rustfs_filemeta::TRANSITION_COMPLETE.to_string();
            insert_str(
                &mut fi.metadata,
                rustfs_utils::http::SUFFIX_TRANSITION_STATUS,
                rustfs_filemeta::TRANSITION_COMPLETE.to_string(),
            );
            insert_str(&mut fi.metadata, PROTECTION, protection_attempt.to_string());
            disk.write_metadata("", bucket, tiered_key, fi)
                .await
                .expect("write tiered protection meta");
        }
        let recovered = store
            .read_admin_publication(bucket, tiered_key, incarnation, protection_attempt)
            .await
            .expect("recover tiered versioned protection")
            .expect("tiered protection evidence");
        assert_eq!(recovered.version_id, Some(version_id));
        assert_eq!(
            try_get_consistent_str(&recovered.user_defined, PROTECTION).expect("protection marker"),
            Some(protection_attempt.to_string().as_str())
        );

        // A BODY marker with data_dir = None must still not be recovered.
        let body_attempt = Uuid::new_v4();
        let (raw, _) = SetDisks::read_all_raw_file_info(&disks, bucket, tiered_key, false).await;
        for (slot, disk) in disks.iter().enumerate() {
            let disk = disk.as_ref().expect("disk");
            let metadata = FileMeta::load(&raw[slot].as_ref().expect("raw").buf).expect("decode");
            let mut fi = metadata.versions[0]
                .into_fileinfo(bucket, tiered_key, true)
                .expect("fileinfo");
            insert_str(&mut fi.metadata, BODY, body_attempt.to_string());
            disk.write_metadata("", bucket, tiered_key, fi)
                .await
                .expect("write tiered body meta");
        }
        assert!(
            store
                .read_admin_publication(bucket, tiered_key, incarnation, body_attempt)
                .await
                .expect("no error")
                .is_none()
        );

        // Case 2: Migrated/copied multipart object with stale multipart upload ID + mismatched publication identity
        // and a PROTECTION-only edit must recover without failing validate_completed_multipart_publication.
        let migrated_key = "migrated-mpu";
        let migrated_protection = Uuid::new_v4();
        let mut reader = PutObjReader::from_vec(b"migrated-multipart-bytes".to_vec());
        store
            .put_object(bucket, migrated_key, &mut reader, &ObjectOptions::default())
            .await
            .expect("put migrated object");
        let migrated_set = store.pools[0].get_disks_by_key(migrated_key);
        let migrated_disks = migrated_set.disk_inventory().await;
        let (raw, _) = SetDisks::read_all_raw_file_info(&migrated_disks, bucket, migrated_key, false).await;
        let stale_upload_id = Uuid::new_v4().to_string();
        for (slot, disk) in migrated_disks.iter().enumerate() {
            let disk = disk.as_ref().expect("disk");
            let metadata = FileMeta::load(&raw[slot].as_ref().expect("raw").buf).expect("decode");
            let mut fi = metadata.versions[0]
                .into_fileinfo(bucket, migrated_key, true)
                .expect("fileinfo");
            insert_str(&mut fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID, stale_upload_id.clone());
            // Corrupt/mismatched multipart publication metadata would fail validate_completed_multipart_publication
            // if evaluated for a PROTECTION-only recovery.
            insert_str(&mut fi.metadata, "multipart-publication-v1", "not-valid-json".to_string());
            insert_str(&mut fi.metadata, PROTECTION, migrated_protection.to_string());
            disk.write_metadata("", bucket, migrated_key, fi)
                .await
                .expect("write migrated protection meta");
        }
        let recovered_mpu = store
            .read_admin_publication(bucket, migrated_key, incarnation, migrated_protection)
            .await
            .expect("recover migrated multipart protection")
            .expect("migrated protection evidence");
        assert_eq!(
            try_get_consistent_str(&recovered_mpu.user_defined, PROTECTION).expect("protection marker"),
            Some(migrated_protection.to_string().as_str())
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn migrated_copied_and_restored_admin_objects_can_overwrite_delete_and_heal() {
        let (_src_dirs, src_store) = isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(src_store.clone(), Vec::new()).await;
        let bucket = "p0-unbricked";
        src_store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create src bucket");
        let incarnation = src_store.bucket_incarnation_id(bucket).await.expect("src incarnation");
        let attempt = Uuid::new_v4();
        let protection = Uuid::new_v4();
        let mut src_opts = ObjectOptions {
            expected_bucket_incarnation_id: Some(incarnation),
            admin_publication_id: Some(attempt),
            ..Default::default()
        };
        insert_str(&mut src_opts.user_defined, BODY, attempt.to_string());
        insert_str(&mut src_opts.user_defined, PROTECTION, protection.to_string());
        let mut reader = PutObjReader::from_vec(vec![0x3c; 2048]);
        let src_info = src_store
            .put_object(bucket, "origin", &mut reader, &src_opts)
            .await
            .expect("put admin origin");

        // Destination store simulates a separate pool / target cluster with zero original release tokens.
        let (dst_dirs, dst_store) = isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(dst_store.clone(), Vec::new()).await;
        dst_store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create dst bucket");

        // 1. Migrated via data_movement_user_defined (pool rebalance / decommission).
        let migrated_opts = ObjectOptions {
            user_defined: crate::data_movement::data_movement_user_defined(&src_info),
            ..Default::default()
        };
        let mut migrated_reader = PutObjReader::from_vec(vec![0x3c; 2048]);
        let migrated = dst_store
            .put_object(bucket, "migrated", &mut migrated_reader, &migrated_opts)
            .await
            .expect("put migrated object");
        assert!(!rustfs_utils::http::contains_key_str(&migrated.user_defined, BODY));
        assert!(!rustfs_utils::http::contains_key_str(&migrated.user_defined, PROTECTION));

        // 2. Materialized copy_object with admin_publication_id = None.
        let mut copy_src = src_info.clone();
        copy_src.put_object_reader = Some(PutObjReader::from_vec(vec![0x3c; 2048]));
        let copied = dst_store
            .copy_object(
                bucket,
                "origin",
                bucket,
                "copied",
                &mut copy_src,
                &ObjectOptions::default(),
                &ObjectOptions::default(),
            )
            .await
            .expect("put copied object");
        assert!(!rustfs_utils::http::contains_key_str(&copied.user_defined, BODY));
        assert!(!rustfs_utils::http::contains_key_str(&copied.user_defined, PROTECTION));

        // 3. ILM restore copy-back via put_restore_opts.
        let restore_opts = crate::bucket::lifecycle::bucket_lifecycle_ops::put_restore_opts(
            bucket,
            "restored",
            &rustfs_lifecycle::RestoreRequest::default(),
            &src_info,
        )
        .await
        .expect("put_restore_opts");
        let mut restored_reader = PutObjReader::from_vec(vec![0x3c; 2048]);
        let restored = dst_store
            .put_object(bucket, "restored", &mut restored_reader, &restore_opts)
            .await
            .expect("put restored object");
        assert!(!rustfs_utils::http::contains_key_str(&restored.user_defined, BODY));
        assert!(!rustfs_utils::http::contains_key_str(&restored.user_defined, PROTECTION));

        // Every migrated, copied, and restored object must heal, overwrite, and delete without WouldBlock / DiskOngoingReq.
        for key in ["migrated", "copied", "restored"] {
            for dir in &dst_dirs[..2] {
                let obj_dir = dir.path().join(bucket).join(key);
                if obj_dir.exists() {
                    std::fs::remove_dir_all(&obj_dir).expect("drop shards before heal");
                }
            }
            let set = dst_store.pools[0].get_disks_by_key(key);
            let (heal, heal_err) = set
                .heal_object(bucket, key, "", &crate::set_disk::HealOpts::default())
                .await
                .unwrap_or_else(|err| panic!("heal {key} failed: {err:?}"));
            assert!(heal_err.is_none(), "heal {key} err: {heal_err:?}");
            assert!(heal.after.drives.iter().all(|drive| drive.state == "ok"));

            let mut overwrite = PutObjReader::from_vec(b"overwritten-bytes".to_vec());
            dst_store
                .put_object(bucket, key, &mut overwrite, &ObjectOptions::default())
                .await
                .unwrap_or_else(|err| panic!("overwrite {key} failed: {err:?}"));

            dst_store
                .delete_object(bucket, key, ObjectOptions::default())
                .await
                .unwrap_or_else(|err| panic!("delete {key} failed: {err:?}"));
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn gc_admin_publication_witnesses_reaps_settled_expired_witnesses_without_bricking_old_objects() {
        use crate::storage_api_contracts::multipart::MultipartOperations as _;

        let (dirs, store) = isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "witness-gc";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let incarnation = store.bucket_incarnation_id(bucket).await.expect("incarnation");
        let base_now = OffsetDateTime::now_utc();

        // 1. Settled admin publication (records/ + releases/).
        let settled_key = "aged-settled";
        let settled_attempt = Uuid::new_v4();
        let mut settled_opts = ObjectOptions {
            expected_bucket_incarnation_id: Some(incarnation),
            admin_publication_id: Some(settled_attempt),
            mod_time: Some(base_now),
            ..Default::default()
        };
        insert_str(&mut settled_opts.user_defined, BODY, settled_attempt.to_string());
        let mut reader = PutObjReader::from_vec(vec![0x11; 2048]);
        store
            .put_object(bucket, settled_key, &mut reader, &settled_opts)
            .await
            .expect("put settled object");
        let set = store.pools[0].get_disks_by_key(settled_key);
        let ids = set.cohort_disk_ids().expect("ids");
        let settled_record = path(&scope(store.id, bucket, settled_key, incarnation, settled_attempt, ids));
        let settled_release = release_path(settled_attempt);

        // 2. Two admin multipart installations: one aborted (multipart dir gone) and one active (multipart dir present).
        let retired_alloc = Uuid::new_v4();
        let active_alloc = Uuid::new_v4();
        let mp_opts = |alloc: Uuid| ObjectOptions {
            expected_bucket_incarnation_id: Some(incarnation),
            admin_multipart_allocation: Some(alloc),
            mod_time: Some(base_now),
            versioned: true,
            ..Default::default()
        };
        let retired_up = store
            .new_multipart_upload(bucket, "mp-retired", &mp_opts(retired_alloc))
            .await
            .expect("create retired mp");
        store
            .confirm_admin_multipart_installation(bucket, "mp-retired", incarnation, retired_alloc, base_now, None)
            .await
            .expect("confirm retired mp");
        store
            .abort_multipart_upload(bucket, "mp-retired", &retired_up.upload_id, &ObjectOptions::default())
            .await
            .expect("abort retired mp");

        let _active_up = store
            .new_multipart_upload(bucket, "mp-active", &mp_opts(active_alloc))
            .await
            .expect("create active mp");
        store
            .confirm_admin_multipart_installation(bucket, "mp-active", incarnation, active_alloc, base_now, None)
            .await
            .expect("confirm active mp");

        let retired_inst_path = crate::disk::local::admin_installation::location(retired_alloc);
        let active_inst_path = crate::disk::local::admin_installation::location(active_alloc);

        // Before 35-day retention: GC must preserve all witnesses and not create release-gc-horizon-v1.
        let mut cursor = None;
        loop {
            cursor = store
                .gc_admin_publication_witnesses_once(cursor, base_now + Duration::days(10))
                .await
                .expect("early gc");
            if cursor.is_none() {
                break;
            }
        }
        for dir in &dirs {
            let meta = dir.path().join(RUSTFS_META_BUCKET);
            assert!(meta.join(&settled_record).is_file());
            assert!(meta.join(&settled_release).is_file());
            assert!(meta.join(&retired_inst_path).is_file());
            assert!(meta.join(&active_inst_path).is_file());
            assert!(!meta.join(RELEASE_GC_HORIZON_PATH).exists());
        }

        // Past 35 days + 1h skew margin: GC reaps settled record, release (after advancing horizon), and retired installation,
        // while preserving active installation whose multipart directory still exists.
        let future_now = base_now + ADMIN_WITNESS_RETENTION + Duration::days(1);
        let mut cursor = None;
        loop {
            cursor = store
                .gc_admin_publication_witnesses_once(cursor, future_now)
                .await
                .expect("expired gc");
            if cursor.is_none() {
                break;
            }
        }
        for dir in &dirs {
            let meta = dir.path().join(RUSTFS_META_BUCKET);
            assert!(!meta.join(&settled_record).exists(), "expired record must be GCd");
            assert!(!meta.join(&settled_release).exists(), "expired release must be GCd");
            assert!(!meta.join(&retired_inst_path).exists(), "retired installation must be GCd");
            assert!(meta.join(&active_inst_path).is_file(), "active installation must stay");
            assert!(meta.join(RELEASE_GC_HORIZON_PATH).is_file(), "release GC horizon must be durable");
        }

        // The aged object whose release token was GC'd must still heal on EC 2+2 after replacing 2 drives,
        // overwrite, and delete without WouldBlock / DiskOngoingReq.
        for dir in &dirs[..2] {
            let horizon = dir.path().join(RUSTFS_META_BUCKET).join(RELEASE_GC_HORIZON_PATH);
            if horizon.exists() {
                std::fs::remove_file(horizon).expect("simulate blank replacement drive");
            }
            let obj_dir = dir.path().join(bucket).join(settled_key);
            if obj_dir.exists() {
                std::fs::remove_dir_all(&obj_dir).expect("drop shards");
            }
        }
        let (heal, heal_err) = set
            .heal_object(bucket, settled_key, "", &crate::set_disk::HealOpts::default())
            .await
            .expect("heal aged object after release GC");
        assert!(heal_err.is_none(), "unexpected heal err: {heal_err:?}");
        assert!(heal.after.drives.iter().all(|drive| drive.state == "ok"));
        for dir in &dirs {
            assert!(
                dir.path().join(RUSTFS_META_BUCKET).join(RELEASE_GC_HORIZON_PATH).is_file(),
                "replacement drive must receive propagated GC horizon"
            );
        }

        // A post-horizon unsettled PROTECTION edit on the aged object must STILL block deletion (WouldBlock),
        // proving new protection edits on old objects are never bypassed by an older GC horizon.
        let post_horizon_protection = Uuid::new_v4();
        let disks = set.disk_inventory().await;
        let (raw, _) = SetDisks::read_all_raw_file_info(&disks, bucket, settled_key, false).await;
        for (slot, disk) in disks.iter().enumerate() {
            let disk = disk.as_ref().expect("disk");
            let metadata = FileMeta::load(&raw[slot].as_ref().expect("raw").buf).expect("decode");
            let mut fi = metadata.versions[0]
                .into_fileinfo(bucket, settled_key, true)
                .expect("fileinfo");
            insert_str(&mut fi.metadata, PROTECTION, post_horizon_protection.to_string());
            insert_str(
                &mut fi.metadata,
                rustfs_utils::http::SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP,
                future_now.format(&Rfc3339).expect("rfc3339"),
            );
            disk.write_metadata("", bucket, settled_key, fi)
                .await
                .expect("write unsettled post-horizon protection");
        }
        assert!(
            store
                .delete_object(bucket, settled_key, ObjectOptions::default())
                .await
                .is_err(),
            "post-horizon unsettled PROTECTION must still block deletion"
        );
        // Recovering the protection edit releases it, allowing overwrite and delete to succeed.
        store
            .read_admin_publication(bucket, settled_key, incarnation, post_horizon_protection)
            .await
            .expect("recover protection")
            .expect("protection proof");
        let mut overwrite = PutObjReader::from_vec(b"post-gc-overwrite".to_vec());
        store
            .put_object(bucket, settled_key, &mut overwrite, &ObjectOptions::default())
            .await
            .expect("overwrite aged object after release GC");
        store
            .delete_object(bucket, settled_key, ObjectOptions::default())
            .await
            .expect("delete aged object after release GC");

        // A newly written unsettled object after the horizon (without release token) must still fail repair & delete.
        let fresh_key = "fresh-unsettled";
        let fresh_attempt = Uuid::new_v4();
        let fresh_record = path(&scope(store.id, bucket, fresh_key, incarnation, fresh_attempt, ids));
        for dir in &dirs[..2] {
            let target = dir.path().join(RUSTFS_META_BUCKET).join(&fresh_record);
            std::fs::create_dir_all(target.parent().expect("shard parent")).expect("mkdir");
            std::fs::write(target, b"block-archive").expect("block archive");
        }
        let mut fresh_opts = ObjectOptions {
            expected_bucket_incarnation_id: Some(incarnation),
            admin_publication_id: Some(fresh_attempt),
            mod_time: Some(future_now),
            ..Default::default()
        };
        insert_str(&mut fresh_opts.user_defined, BODY, fresh_attempt.to_string());
        let mut fresh_reader = PutObjReader::from_vec(b"fresh-bytes".to_vec());
        store
            .put_object(bucket, fresh_key, &mut fresh_reader, &fresh_opts)
            .await
            .expect("put fresh unsettled object");
        assert!(
            store
                .delete_object(bucket, fresh_key, ObjectOptions::default())
                .await
                .is_err(),
            "post-horizon unsettled object must still block deletion"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn malformed_protection_lock_timestamp_writes_unreapable_16b_release_token() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "malformed-lock-ts";
        let key = "locked";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let incarnation = store.bucket_incarnation_id(bucket).await.expect("incarnation");
        let set = store.pools[0].get_disks_by_key(key);
        let ids = set.cohort_disk_ids().expect("ids");
        let disks = set.disk_inventory().await;
        let base_now = OffsetDateTime::now_utc();
        let attempt = Uuid::new_v4();

        let mut info = ObjectInfo {
            bucket: bucket.to_owned(),
            name: key.to_owned(),
            size: 16,
            actual_size: 16,
            data_dir: Some(Uuid::new_v4()),
            mod_time: Some(base_now),
            ..Default::default()
        };
        insert_str(Arc::make_mut(&mut info.user_defined), PROTECTION, attempt.to_string());
        insert_str(
            Arc::make_mut(&mut info.user_defined),
            rustfs_utils::http::SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP,
            "not-a-valid-rfc3339-timestamp".to_owned(),
        );
        let rec_scope = scope(store.id, bucket, key, incarnation, attempt, ids);
        let row = Publication::capture(rec_scope, attempt, 3, &info).expect("capture protection");
        assert!(row.release_timestamp().is_none(), "malformed lock timestamp must fail closed");
        row.persist_and_release(&disks, ids).await.expect("persist and release");

        let rec_path = path(&rec_scope);
        let rel_path = release_path(attempt);
        for dir in &dirs {
            let rel_bytes = std::fs::read(dir.path().join(RUSTFS_META_BUCKET).join(&rel_path)).expect("release bytes");
            assert_eq!(rel_bytes.len(), 16, "fail-closed release must be 16-byte unreapable token");
            assert_eq!(rel_bytes.as_slice(), attempt.as_bytes());
        }

        // GC far past retention must preserve both the 16-byte release token and record.
        let future_now = base_now + ADMIN_WITNESS_RETENTION + Duration::days(10);
        let mut cursor = None;
        loop {
            cursor = store
                .gc_admin_publication_witnesses_once(cursor, future_now)
                .await
                .expect("gc pass");
            if cursor.is_none() {
                break;
            }
        }
        for dir in &dirs {
            let meta = dir.path().join(RUSTFS_META_BUCKET);
            assert!(meta.join(&rel_path).is_file(), "16-byte fail-closed release must not be GCd");
            assert!(meta.join(&rec_path).is_file(), "record with malformed lock timestamp must not be GCd");
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn sets_copy_object_strips_admin_markers_and_lww_lock_update_strips_stale_protection() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "sets-copy-and-lww";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let incarnation = store.bucket_incarnation_id(bucket).await.expect("incarnation");
        let src_attempt = Uuid::new_v4();
        let src_protection = Uuid::new_v4();
        let mut src_opts = ObjectOptions {
            expected_bucket_incarnation_id: Some(incarnation),
            admin_publication_id: Some(src_attempt),
            ..Default::default()
        };
        insert_str(&mut src_opts.user_defined, BODY, src_attempt.to_string());
        insert_str(&mut src_opts.user_defined, PROTECTION, src_protection.to_string());
        let mut reader = PutObjReader::from_vec(b"sets-copy-payload".to_vec());
        let mut src_info = store
            .put_object(bucket, "src", &mut reader, &src_opts)
            .await
            .expect("put src");

        // 1. Direct Sets::copy_object with admin_publication_id: None must strip BODY and PROTECTION.
        src_info.put_object_reader = Some(PutObjReader::from_vec(b"sets-copy-payload".to_vec()));
        let copied = store.pools[0]
            .copy_object(
                bucket,
                "src",
                bucket,
                "sets-copied",
                &mut src_info,
                &ObjectOptions::default(),
                &ObjectOptions::default(),
            )
            .await
            .expect("Sets::copy_object ordinary");
        assert!(!rustfs_utils::http::contains_key_str(&copied.user_defined, BODY));
        assert!(!rustfs_utils::http::contains_key_str(&copied.user_defined, PROTECTION));

        // Direct Sets::copy_object with explicit admin_publication_id + incarnation archives publication.
        let restore_attempt = Uuid::new_v4();
        src_info.put_object_reader = Some(PutObjReader::from_vec(b"sets-copy-payload".to_vec()));
        let restored = store.pools[0]
            .copy_object(
                bucket,
                "src",
                bucket,
                "sets-restored",
                &mut src_info,
                &ObjectOptions::default(),
                &ObjectOptions {
                    expected_bucket_incarnation_id: Some(incarnation),
                    admin_publication_id: Some(restore_attempt),
                    ..Default::default()
                },
            )
            .await
            .expect("Sets::copy_object admin restore");
        assert_eq!(
            try_get_consistent_str(&restored.user_defined, BODY).expect("body"),
            Some(restore_attempt.to_string().as_str())
        );
        assert!(!rustfs_utils::http::contains_key_str(&restored.user_defined, PROTECTION));
        assert!(
            store
                .read_admin_publication(bucket, "sets-restored", incarnation, restore_attempt)
                .await
                .expect("read sets restore proof")
                .is_some()
        );

        // 2. apply_replication_lww_categories_to_locked_metadata strips stale PROTECTION when lock metadata/timestamps change,
        //    but preserves PROTECTION when only tags change.
        let t_old = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("t_old");
        let t_new = OffsetDateTime::from_unix_timestamp(1_710_000_000).expect("t_new");
        let mut target_tag_only = HashMap::new();
        insert_str(&mut target_tag_only, PROTECTION, src_protection.to_string());
        insert_str(
            &mut target_tag_only,
            rustfs_utils::http::SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP,
            t_old.format(&Rfc3339).expect("rfc3339"),
        );
        let inbound_tag_only = HashMap::from([(rustfs_utils::http::headers::AMZ_OBJECT_TAGGING.to_owned(), "k=v".to_owned())]);
        let tag_opts = ObjectOptions {
            replication_request: true,
            replication_tagging_timestamp: Some(t_new),
            ..Default::default()
        };
        assert!(crate::set_disk::ops::object::apply_replication_lww_categories_to_locked_metadata(
            &mut target_tag_only,
            &inbound_tag_only,
            &tag_opts,
        ));
        assert!(
            rustfs_utils::http::contains_key_str(&target_tag_only, PROTECTION),
            "tag-only LWW update must keep PROTECTION"
        );

        let mut target_lock_change = target_tag_only.clone();
        let inbound_lock = HashMap::from([(rustfs_filemeta::metadata_keys::OBJECT_LOCK_LEGAL_HOLD.to_owned(), "ON".to_owned())]);
        let lock_opts = ObjectOptions {
            replication_request: true,
            replication_legalhold_timestamp: Some(t_new),
            ..Default::default()
        };
        assert!(crate::set_disk::ops::object::apply_replication_lww_categories_to_locked_metadata(
            &mut target_lock_change,
            &inbound_lock,
            &lock_opts,
        ));
        assert!(
            !rustfs_utils::http::contains_key_str(&target_lock_change, PROTECTION),
            "replicated LWW lock update must strip stale PROTECTION"
        );
    }

    #[test]
    fn witness_gc_cursor_roundtrips_and_rejects_malformed_inputs() {
        let shard_cursor = WitnessGcCursor {
            pool_idx: 1,
            set_idx: 2,
            cat_idx: 1,
            shard: 0x0a,
            disk_idx: 0,
            after_entry: None,
        };
        let encoded_shard = format_witness_gc_cursor(&shard_cursor);
        assert_eq!(encoded_shard, "1:2:1:0a");
        assert_eq!(parse_witness_gc_cursor(&encoded_shard), Some(shard_cursor));

        let disk_cursor = WitnessGcCursor {
            pool_idx: 0,
            set_idx: 1,
            cat_idx: 2,
            shard: 0xff,
            disk_idx: 3,
            after_entry: None,
        };
        let encoded_disk = format_witness_gc_cursor(&disk_cursor);
        assert_eq!(encoded_disk, "0:1:2:ff:3");
        assert_eq!(parse_witness_gc_cursor(&encoded_disk), Some(disk_cursor));

        let entry_cursor = WitnessGcCursor {
            pool_idx: 0,
            set_idx: 0,
            cat_idx: 1,
            shard: 0x00,
            disk_idx: 2,
            after_entry: Some("v1-00000000-0000-0000-0000-000000000001".to_owned()),
        };
        let encoded_entry = format_witness_gc_cursor(&entry_cursor);
        assert_eq!(encoded_entry, "0:0:1:00:2:v1-00000000-0000-0000-0000-000000000001");
        assert_eq!(parse_witness_gc_cursor(&encoded_entry), Some(entry_cursor));

        for malformed in [
            "",
            "0:0:3:00",
            "0:0:1:0",
            "0:0:1:zz",
            "0:0:1:00:notanumber",
            "0:0:1:00:1:",
            "0:0:1:00:1:v1-a:extra",
        ] {
            assert_eq!(parse_witness_gc_cursor(malformed), None, "{malformed}");
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn witness_gc_resumes_mid_shard_across_drives_when_scan_budget_exhausted() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        assert_eq!(dirs.len(), 4);
        let base_now = OffsetDateTime::now_utc();
        let future_now = base_now + ADMIN_WITNESS_RETENTION + Duration::days(1);

        let shard_uuid = |group: u8, seq: u32| -> Uuid {
            let mut bytes = [0u8; 16];
            bytes[0] = 0x00;
            bytes[1] = group;
            bytes[12..16].copy_from_slice(&seq.to_be_bytes());
            Uuid::from_bytes(bytes)
        };

        // 180 unexpired release tokens in shard 00 on drives 0..3 (540 > WITNESS_GC_SCAN_BUDGET=512).
        let mut unexpired_paths = Vec::new();
        for (drive_idx, dir) in dirs[..3].iter().enumerate() {
            for seq in 1..=180u32 {
                let attempt = shard_uuid((drive_idx + 1) as u8, seq);
                let rel = release_path(attempt);
                let full = dir.path().join(RUSTFS_META_BUCKET).join(&rel);
                std::fs::create_dir_all(full.parent().expect("shard dir")).expect("mkdir");
                std::fs::write(&full, encode_release_token(attempt, future_now.unix_timestamp())).expect("write unexpired");
                unexpired_paths.push((drive_idx, rel));
            }
        }

        // 1 expired release token in shard 00 on drive 3.
        let expired_attempt = shard_uuid(0xfe, 1);
        let expired_rel = release_path(expired_attempt);
        let expired_full = dirs[3].path().join(RUSTFS_META_BUCKET).join(&expired_rel);
        std::fs::create_dir_all(expired_full.parent().expect("shard dir")).expect("mkdir");
        std::fs::write(&expired_full, encode_release_token(expired_attempt, base_now.unix_timestamp())).expect("write expired");

        let mut cursor = None;
        let mut cursors_seen = Vec::new();
        for _ in 0..8 {
            cursor = store
                .gc_admin_publication_witnesses_once(cursor, future_now)
                .await
                .expect("gc pass");
            if let Some(next) = &cursor {
                cursors_seen.push(next.clone());
            } else {
                break;
            }
        }
        assert!(cursor.is_none(), "GC must terminate cleanly; last cursor: {cursor:?}");
        assert!(!cursors_seen.is_empty(), "first pass must pause mid-shard when scan budget is reached");
        let first_parsed = parse_witness_gc_cursor(&cursors_seen[0]).expect("parse mid-shard cursor");
        assert_eq!(first_parsed.cat_idx, 1);
        assert_eq!(first_parsed.shard, 0x00);
        assert_eq!(first_parsed.disk_idx, 2);
        assert!(first_parsed.after_entry.is_some());

        assert!(
            !expired_full.exists(),
            "expired release token on drive 3 must be deleted after resuming mid-shard"
        );
        assert!(
            dirs[3]
                .path()
                .join(RUSTFS_META_BUCKET)
                .join(RELEASE_GC_HORIZON_PATH)
                .is_file(),
            "drive 3 must persist release GC horizon before deleting expired release token"
        );
        for (drive_idx, rel) in unexpired_paths {
            assert!(
                dirs[drive_idx].path().join(RUSTFS_META_BUCKET).join(&rel).is_file(),
                "unexpired token on drive {drive_idx} ({rel}) must remain intact"
            );
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn witness_gc_resumes_mid_drive_past_scan_and_delete_budgets() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        let base_now = OffsetDateTime::now_utc();
        let future_now = base_now + ADMIN_WITNESS_RETENTION + Duration::days(1);

        let shard_uuid = |group: u8, seq: u32| -> Uuid {
            let mut bytes = [0u8; 16];
            bytes[0] = 0x00;
            bytes[1] = group;
            bytes[12..16].copy_from_slice(&seq.to_be_bytes());
            Uuid::from_bytes(bytes)
        };

        let meta_root = dirs[0].path().join(RUSTFS_META_BUCKET);
        // 1100 unexpired entries (> WITNESS_GC_SCAN_BUDGET=512 and > 1024) sorting ahead of trailing expired entries.
        let mut unexpired_paths = Vec::with_capacity(1100);
        for seq in 1..=1100u32 {
            let attempt = shard_uuid(0x01, seq);
            let rel = release_path(attempt);
            let full = meta_root.join(&rel);
            std::fs::create_dir_all(full.parent().expect("shard dir")).expect("mkdir");
            std::fs::write(&full, encode_release_token(attempt, future_now.unix_timestamp())).expect("write unexpired");
            unexpired_paths.push(rel);
        }

        // 70 expired trailing entries (> WITNESS_GC_DELETE_BUDGET=64) sorting after all unexpired entries.
        let mut expired_paths = Vec::with_capacity(70);
        for seq in 1..=70u32 {
            let attempt = shard_uuid(0xff, seq);
            let rel = release_path(attempt);
            let full = meta_root.join(&rel);
            std::fs::create_dir_all(full.parent().expect("shard dir")).expect("mkdir");
            std::fs::write(&full, encode_release_token(attempt, base_now.unix_timestamp())).expect("write expired");
            expired_paths.push(rel);
        }

        let mut cursor = None;
        let mut passes = 0usize;
        for _ in 0..20 {
            passes += 1;
            cursor = store
                .gc_admin_publication_witnesses_once(cursor, future_now)
                .await
                .expect("gc pass");
            if cursor.is_none() {
                break;
            }
        }
        assert!(cursor.is_none(), "GC must terminate cleanly; last cursor: {cursor:?}");
        assert!(passes >= 4, "expected multiple bounded passes across scan + delete budgets, got {passes}");
        for rel in expired_paths {
            assert!(!meta_root.join(&rel).exists(), "trailing expired entry {rel} must be deleted");
        }
        for rel in unexpired_paths {
            assert!(meta_root.join(&rel).is_file(), "unexpired entry {rel} must stay intact");
        }
    }
}
