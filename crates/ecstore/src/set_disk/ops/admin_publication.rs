// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Compact evidence for a server-admitted object publication. The namespace
//! commit owner records it only after storage confirmed the write quorum,
//! before releasing the object or discarding the multipart staging area.
//! Receipt I/O takes no namespace lock and never re-enters the object writer.

use crate::disk::local::admin_publication::{BODY, PROTECTION, release_path};
use crate::disk::{ConditionalFileUpdate, DiskAPI, DiskStore, RUSTFS_META_BUCKET, error::DiskError};
use crate::error::{Result, StorageError};
use crate::object_api::{ObjectInfo, ObjectOptions};
use crate::set_disk::core::multipart_source::confirm_target;
use crate::set_disk::{EVENT_SET_DISK_WRITE, LOG_COMPONENT_ECSTORE, LOG_SUBSYSTEM_SET_DISK, SetDisks};
use crate::store::ECStore;
use bytes::Bytes;
use futures::future::join_all;
use rustfs_filemeta::{FileInfo, FileMeta};
use rustfs_utils::http::{
    SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, insert_str, try_get_consistent_str,
};
use rustfs_utils::path::encode_dir_object;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::sync::Arc;
use time::OffsetDateTime;
use tokio::io::AsyncReadExt;
use uuid::Uuid;

const MAX_BYTES: u64 = 4096;
const LOCK_TIMESTAMPS: [&str; 2] = [SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP];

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
    // The raw disk CAS requires an already durable parent directory.
    format!("admin-publication-v1-{}", faster_hex::hex_string(scope))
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

async fn read_control(disk: &DiskStore, path: &str) -> Option<Vec<u8>> {
    let file = disk.read_file(RUSTFS_META_BUCKET, path).await.ok()?;
    let mut bytes = Vec::new();
    file.take(MAX_BYTES + 1).read_to_end(&mut bytes).await.ok()?;
    (bytes.len() as u64 <= MAX_BYTES).then_some(bytes)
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
            let write = disk
                .compare_and_update_file(RUSTFS_META_BUCKET, path, None, Some(value.clone()))
                .await;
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

async fn release_votes(disks: &[Option<DiskStore>], ids: &[Uuid], attempt: Uuid) -> usize {
    let path = release_path(attempt);
    let votes = join_all(disks.iter().zip(ids).map(|(disk, id)| {
        let path = &path;
        async move {
            let Some(disk) = disk else { return false };
            disk.get_disk_id().await.ok().flatten() == Some(*id)
                && read_control(disk, path).await.as_deref() == Some(attempt.as_bytes().as_slice())
        }
    }))
    .await;
    votes.into_iter().filter(|vote| *vote).count()
}

impl Publication {
    async fn persist_and_release(&self, disks: &[Option<DiskStore>], ids: &[Uuid]) -> Result<()> {
        let bytes = Bytes::from(serde_json::to_vec(self).map_err(|_| StorageError::CorruptedBackend)?);
        install_verified(disks, ids, &path(&self.scope), bytes, self.quorum).await?;
        let path = release_path(self.attempt);
        let value = Bytes::copy_from_slice(self.attempt.as_bytes());
        install_verified(disks, ids, &path, value, self.quorum).await
    }
}

impl SetDisks {
    /// Repair cannot turn a partial rename or metadata update into evidence
    /// of a successful publication. Re-seed replacement slots only after a
    /// quorum of this physical set already observed the archive release.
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
            let votes = release_votes(&disks, ids, attempt).await;
            if required <= ids.len() / 2 || votes < required {
                return Err(DiskError::DiskOngoingReq);
            }
            if votes < ids.len() {
                let path = release_path(attempt);
                install_verified(&disks, ids, &path, Bytes::copy_from_slice(attempt.as_bytes()), required)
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
        for (fi, votes) in self.completed_multipart_physical_groups(candidates, None, &ObjectOptions::default()) {
            let required = fi.write_quorum(self.default_write_quorum());
            if votes < required || required <= ids.len() / 2 {
                continue;
            }
            if let Some(upload) = try_get_consistent_str(&fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID)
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
    use crate::object_api::PutObjReader;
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
            std::fs::write(dir.path().join(RUSTFS_META_BUCKET).join(&file), b"other").expect("block vote");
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
        assert_eq!(std::fs::read(&missing_release).expect("restored release"), attempt.as_bytes());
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
}
