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

//! Immutable per-disk version placement claims.

use super::{Bytes, ConditionalFileUpdate, DiskError, LocalDisk, RUSTFS_META_BUCKET, Result, Uuid};
use crate::disk::version_placement::PREFIX;
#[cfg(unix)]
use {
    super::{os, to_file_error},
    rustfs_utils::path::unix_split_parent_and_file_name,
    rustix::fs::{AtFlags, Mode, OFlags, linkat, openat, unlinkat},
    std::{
        ffi::OsStr,
        fs::File,
        io::{self, Read, Write},
        os::fd::OwnedFd,
    },
};

pub(super) const DIRECTORY: &str = "version-placement";

fn validate_path(volume: &str, path: &str) -> Result<()> {
    let Some((shard, name)) = path.strip_prefix(PREFIX).and_then(|suffix| suffix.split_once('/')) else {
        return Err(DiskError::InvalidPath);
    };
    if volume != RUSTFS_META_BUCKET
        || shard.len() != 2
        || name.len() != 64
        || !name.starts_with(shard)
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(DiskError::InvalidPath);
    }
    Ok(())
}

fn record_disk(record: &[u8]) -> Result<Uuid> {
    if record.len() != 32 || record[..16] == [0; 16] {
        return Err(DiskError::FileCorrupt);
    }
    Uuid::from_slice(&record[16..]).map_err(|_| DiskError::FileCorrupt)
}

#[cfg(unix)]
fn load(directory: &OwnedFd, name: &OsStr) -> io::Result<(File, Bytes)> {
    let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
    let mut file = File::from(openat(directory, name, flags, Mode::empty())?);
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() != 32 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut bytes = [0u8; 32];
    file.read_exact(&mut bytes)?;
    record_disk(&bytes)?;
    Ok((file, Bytes::copy_from_slice(&bytes)))
}

pub(super) async fn read(disk: &LocalDisk, volume: &str, path: &str) -> Result<Bytes> {
    validate_path(volume, path)?;
    #[cfg(not(unix))]
    {
        let file = disk.io_get_object_open_path(volume, path)?;
        match tokio::fs::symlink_metadata(file).await {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Err(DiskError::FileNotFound),
            _ => Err(DiskError::MethodNotAllowed),
        }
    }
    #[cfg(unix)]
    {
        let file = disk.io_get_object_open_path(volume, path)?;
        let base = disk.io_root().to_path_buf();
        let root = disk.publication_root.clone();
        disk.blocking_queue
            .run_metadata_read_cancellable(move |_| {
                let (parent, name) = unix_split_parent_and_file_name(&file).ok_or(io::ErrorKind::InvalidInput)?;
                let dirs = os::pin_multipart_source_directory(parent, &base, &root)?;
                let directory = dirs.last().ok_or(io::ErrorKind::InvalidData)?;
                load(directory, name).map(|(_, bytes)| bytes)
            })
            .await
            .map_err(to_file_error)
            .map_err(DiskError::from)
    }
}

#[cfg(unix)]
fn create(directory: &OwnedFd, name: &OsStr, value: &[u8], cancelled: &dyn Fn() -> bool) -> io::Result<ConditionalFileUpdate> {
    let temporary = format!(".{}.tmp", Uuid::new_v4());
    let flags = OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::WRONLY;
    let mut file = File::from(openat(directory, temporary.as_str(), flags, Mode::RUSR | Mode::WUSR)?);
    let result = (|| {
        file.write_all(value)?;
        file.sync_all()?;
        if cancelled() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        // A competing claim cannot be replaced, even by another process.
        match linkat(directory, temporary.as_str(), directory, name, AtFlags::empty()) {
            Ok(()) => Ok(ConditionalFileUpdate::Updated),
            Err(rustix::io::Errno::EXIST) => Ok(ConditionalFileUpdate::Mismatch),
            Err(err) => Err(err.into()),
        }
    })();
    unlinkat(directory, temporary.as_str(), AtFlags::empty())?;
    result
}

pub(super) async fn update(
    disk: &LocalDisk,
    volume: &str,
    path: &str,
    expected: Option<Bytes>,
    replacement: Option<Bytes>,
) -> Result<ConditionalFileUpdate> {
    validate_path(volume, path)?;
    let value = replacement.ok_or(DiskError::ConditionalDeleteConflict)?;
    if expected.as_ref().is_some_and(|previous| previous != &value) {
        return Err(DiskError::ConditionalDeleteConflict);
    }
    let id = record_disk(&value)?;
    #[cfg(not(unix))]
    {
        let _ = (disk, id);
        Err(DiskError::MethodNotAllowed)
    }
    #[cfg(unix)]
    {
        let file = disk.io_get_object_open_path(volume, path)?;
        let base = disk.io_root().to_path_buf();
        let root = disk.publication_root.clone();
        // Same lock order as the final object publication. Keep both guards
        // with the worker when a timed-out caller drops the future.
        let gate = os::acquire_metadata_observation_lease(&disk.get_object_path(volume, path)?).await;
        // Hold the target's format identity until the native worker has finished.
        let identity = if id.is_nil() {
            None
        } else {
            Some(
                disk.pool_meta_repair_format_fence(id)
                    .await?
                    .ok_or(DiskError::InconsistentDisk)?,
            )
        };
        disk.blocking_queue
            .run_fsync_cancellable(move |cancelled| {
                let _owners = (gate, identity);
                let (parent, name) = unix_split_parent_and_file_name(&file).ok_or(io::ErrorKind::InvalidInput)?;
                let dirs = os::mkdir_all_below_existing_base_std(parent, &base, &root)?;
                let directory = dirs.last().ok_or(io::ErrorKind::InvalidData)?;
                if expected.is_some() {
                    let (existing, bytes) = match load(directory, name) {
                        Ok(found) => found,
                        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(ConditionalFileUpdate::Missing),
                        Err(err) => return Err(err),
                    };
                    if bytes != value {
                        return Ok(ConditionalFileUpdate::Mismatch);
                    }
                    existing.sync_all()?;
                } else {
                    let outcome = create(directory, name, &value, cancelled)?;
                    if outcome != ConditionalFileUpdate::Updated {
                        return Ok(outcome);
                    }
                }
                // A prior attempt may have linked the record and failed a parent barrier.
                // Repair all barriers on equal retries, regardless of data durability mode.
                os::fsync_directory_guard_std(&dirs, parent, &base)?;
                Ok(ConditionalFileUpdate::Updated)
            })
            .await
            .map_err(to_file_error)
            .map_err(DiskError::from)
    }
}

#[cfg(all(test, not(unix)))]
#[tokio::test]
async fn unsupported_placement_does_not_acknowledge_a_claim() {
    use crate::disk::{DiskAPI, endpoint::Endpoint};
    let dir = tempfile::tempdir().expect("drive");
    let endpoint = Endpoint::try_from(dir.path().to_str().expect("root")).expect("endpoint");
    let disk = LocalDisk::new(&endpoint, false).await.expect("drive");
    let path = format!("{PREFIX}ab/{}", "ab".repeat(32));
    let bytes = Bytes::from(vec![1; 32]);
    assert!(matches!(
        disk.compare_and_update_file(RUSTFS_META_BUCKET, &path, None, Some(bytes))
            .await,
        Err(DiskError::MethodNotAllowed)
    ));
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::disk::{DeleteOptions, DiskAPI, FORMAT_CONFIG_FILE, endpoint::Endpoint, format::FormatV3};
    use std::fs;

    fn path() -> String {
        format!("{PREFIX}ab/{}", "ab".repeat(32))
    }

    fn claim(member: Uuid) -> Bytes {
        let mut record = [0u8; 32];
        record[..16].copy_from_slice(Uuid::new_v4().as_bytes());
        record[16..].copy_from_slice(member.as_bytes());
        Bytes::copy_from_slice(&record)
    }

    async fn fixture() -> (tempfile::TempDir, LocalDisk, Uuid) {
        let dir = tempfile::tempdir().expect("temporary drive");
        let mut endpoint = Endpoint::try_from(dir.path().to_str().expect("drive path")).expect("drive endpoint");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);
        let base = dir.path().join(RUSTFS_META_BUCKET);
        fs::create_dir_all(&base).expect("metadata directory");
        let mut format = FormatV3::new(1, 1);
        format.erasure.this = format.erasure.sets[0][0];
        fs::write(base.join(FORMAT_CONFIG_FILE), format.to_json().expect("encode format")).expect("format drive");
        let disk = LocalDisk::new(&endpoint, false).await.expect("open formatted drive");
        (dir, disk, format.erasure.this)
    }

    #[tokio::test]
    async fn ghsa_3qr4_delayed_unmarked_rename_cannot_replace_an_owned_version() {
        use crate::disk::{RUSTFS_META_TMP_BUCKET, version_placement};
        let (dir, disk, member) = fixture().await;
        let bucket = "published";
        let object = "object";
        let version = Uuid::new_v4();
        let path = version_placement::claim_path(bucket, object, version);
        fs::create_dir_all(dir.path().join(bucket)).expect("bucket");
        fs::create_dir_all(dir.path().join(RUSTFS_META_TMP_BUCKET)).expect("staging");
        let mut initial = super::super::test::test_file_info(object, version, None, Some(Bytes::from_static(b"original")));
        initial.volume = bucket.to_string();
        initial.versioned = true;
        let mut late = initial.clone();
        late.data = Some(Bytes::from_static(b"too late"));
        let value = claim(member);
        let owner = Uuid::from_slice(&value[..16]).expect("owner set");
        assert_eq!(
            disk.compare_and_update_file(RUSTFS_META_BUCKET, &path, None, Some(value))
                .await
                .expect("claim"),
            ConditionalFileUpdate::Updated
        );
        rustfs_utils::http::insert_str(&mut initial.metadata, version_placement::CLAIM, owner.to_string());
        disk.rename_data(RUSTFS_META_TMP_BUCKET, &Uuid::new_v4().to_string(), initial, bucket, object)
            .await
            .expect("assigned disk can publish");
        let original = disk.read_xl(bucket, object, true).await.expect("original bytes").buf;
        let result = disk
            .rename_data(RUSTFS_META_TMP_BUCKET, &Uuid::new_v4().to_string(), late, bucket, object)
            .await;
        assert!(matches!(result, Err(DiskError::FileCorrupt)), "a late rename must fail before mutation");
        assert_eq!(disk.read_xl(bucket, object, true).await.expect("still readable").buf, original);
    }

    #[tokio::test]
    async fn ghsa_3qr4_restore_keeps_the_original_member_and_rejects_a_witness() {
        use crate::disk::version_placement;
        use rustfs_utils::http::metadata_compat::{RESTORE_COPYBACK_PROTOCOL_V1, SUFFIX_RESTORE_COPYBACK, insert_str};
        let (_dir, disk, member) = fixture().await;
        let mut fi = super::super::test::test_file_info("key", Uuid::new_v4(), None, Some(Bytes::from_static(b"restore")));
        insert_str(&mut fi.metadata, SUFFIX_RESTORE_COPYBACK, RESTORE_COPYBACK_PROTOCOL_V1.to_owned());
        fi.metadata.insert(
            rustfs_filemeta::metadata_keys::RESTORE.to_string(),
            r#"ongoing-request="true""#.to_string(),
        );
        for (key, id) in [("owner", member), ("witness", Uuid::nil())] {
            let path = version_placement::claim_path("bucket", key, fi.version_id.expect("named version"));
            assert_eq!(
                disk.compare_and_update_file(RUSTFS_META_BUCKET, &path, None, Some(claim(id)))
                    .await
                    .expect("reserve"),
                ConditionalFileUpdate::Updated
            );
            let allowed = version_placement::publication_guard(&disk, "bucket", key, &fi, None).await;
            assert_eq!(matches!(allowed, Ok(Some(_))), id == member);
        }
    }

    proptest::proptest! {
        #[test]
        fn placement_claim_checks_path_and_record_bounds(
            length in 0usize..=72,
            last in proptest::prelude::any::<char>(),
            record in proptest::collection::vec(proptest::num::u8::ANY, 0..=64),
        ) {
            let name = format!("{PREFIX}aa/{}", "a".repeat(length));
            proptest::prop_assert_eq!(validate_path(RUSTFS_META_BUCKET, &name).is_ok(), length == 64);
            let name = format!("{PREFIX}aa/{}{last}", "a".repeat(63));
            proptest::prop_assert_eq!(validate_path(RUSTFS_META_BUCKET, &name).is_ok(), last.is_ascii_hexdigit() && !last.is_ascii_uppercase());
            let valid = record.len() == 32 && record[..16] != [0; 16];
            proptest::prop_assert_eq!(record_disk(&record).is_ok(), valid);
        }
    }

    #[tokio::test]
    async fn placement_claim_is_create_only_and_confirms_the_exact_winner() {
        let (_dir, disk, _) = fixture().await;
        let path = path();
        let first = claim(Uuid::nil());
        let second = claim(Uuid::nil());
        let cas = |expected, replacement| disk.compare_and_update_file(RUSTFS_META_BUCKET, &path, expected, replacement);
        let (a, b) = tokio::join!(cas(None, Some(first.clone())), cas(None, Some(second.clone())));
        let (winner, loser) = match (a.expect("first claim"), b.expect("second claim")) {
            (ConditionalFileUpdate::Updated, ConditionalFileUpdate::Mismatch) => (first, second),
            (ConditionalFileUpdate::Mismatch, ConditionalFileUpdate::Updated) => (second, first),
            other => panic!("expected a unique owner: {other:?}"),
        };
        assert_eq!(
            cas(Some(loser.clone()), Some(loser.clone())).await.expect("check loser"),
            ConditionalFileUpdate::Mismatch
        );
        assert!(cas(Some(winner.clone()), Some(loser)).await.is_err());
        assert!(cas(Some(winner.clone()), None).await.is_err());
        assert_eq!(
            cas(Some(winner.clone()), Some(winner.clone())).await.expect("confirm owner"),
            ConditionalFileUpdate::Updated
        );
        assert_eq!(disk.read_all(RUSTFS_META_BUCKET, &path).await.expect("read owner"), winner);
    }

    #[tokio::test]
    async fn placement_claim_protects_only_the_internal_namespace() {
        let (dir, disk, _) = fixture().await;
        let path = path();
        let record = claim(Uuid::nil());
        assert_eq!(
            disk.compare_and_update_file(RUSTFS_META_BUCKET, &path, None, Some(record.clone()))
                .await
                .expect("reserve"),
            ConditionalFileUpdate::Updated
        );
        let other = Bytes::from_static(b"ordinary data");
        for alias in [path.clone(), format!("./{path}"), path.to_uppercase()] {
            assert!(matches!(
                disk.write_all(RUSTFS_META_BUCKET, &alias, other.clone()).await,
                Err(DiskError::ConditionalDeleteConflict)
            ));
            assert!(matches!(
                disk.delete(RUSTFS_META_BUCKET, &alias, DeleteOptions::default()).await,
                Err(DiskError::ConditionalDeleteConflict)
            ));
        }
        let recursive = DeleteOptions {
            recursive: true,
            ..Default::default()
        };
        assert!(matches!(
            disk.delete(RUSTFS_META_BUCKET, DIRECTORY, recursive).await,
            Err(DiskError::ConditionalDeleteConflict)
        ));
        assert_eq!(disk.read_all(RUSTFS_META_BUCKET, &path).await.expect("intact claim"), record);

        let volume = "ordinary-bucket";
        fs::create_dir_all(dir.path().join(volume).join(&path).parent().expect("user directory")).expect("create user directory");
        disk.write_all(volume, &path, other.clone()).await.expect("write user object");
        assert_eq!(disk.read_all(volume, &path).await.expect("read user object"), other);
        assert_eq!(
            disk.compare_and_update_file(volume, &path, Some(other), Some(record.clone()))
                .await
                .expect("ordinary CAS"),
            ConditionalFileUpdate::Updated
        );
        assert_eq!(disk.read_all(volume, &path).await.expect("updated user object"), record);
    }

    #[tokio::test]
    async fn placement_claim_rechecks_every_durability_barrier_after_an_uncertain_publication() {
        let (_dir, disk, member) = fixture().await;
        let path = path();
        let record = claim(member);
        let cas = |expected| disk.compare_and_update_file(RUSTFS_META_BUCKET, &path, expected, Some(record.clone()));
        assert_eq!(cas(Some(record.clone())).await.expect("no prior claim"), ConditionalFileUpdate::Missing);
        let file = disk.get_object_path_for_io(RUSTFS_META_BUCKET, &path).expect("claim path");
        let parent = file.parent().expect("record shard");
        os::fsync_dir_recorder::set_failure(parent, io::ErrorKind::Other);
        assert!(cas(None).await.is_err());
        assert_eq!(fs::read(&file).expect("published record"), record.as_ref());
        for ancestor in parent.ancestors().take(5) {
            os::fsync_dir_recorder::set_failure(ancestor, io::ErrorKind::Other);
            assert!(cas(Some(record.clone())).await.is_err(), "unconfirmed parent {ancestor:?}");
            assert!(os::fsync_dir_recorder::take_failure(ancestor).is_none());
        }
        assert_eq!(cas(Some(record.clone())).await.expect("durable retry"), ConditionalFileUpdate::Updated);
    }

    #[tokio::test]
    async fn placement_claim_rejects_foreign_ids_invalid_paths_and_symlinks() {
        let (dir, disk, _) = fixture().await;
        let path = path();
        let record = claim(Uuid::nil());
        for invalid in [
            path.to_uppercase(),
            path.replace("/ab/", "/00/"),
            format!("./{path}"),
            format!("{path}/"),
        ] {
            assert!(
                disk.compare_and_update_file(RUSTFS_META_BUCKET, &invalid, None, Some(record.clone()))
                    .await
                    .is_err()
            );
        }
        for invalid in [
            claim(Uuid::new_v4()),
            Bytes::from_static(&[0; 32]),
            Bytes::from_static(&[1; 31]),
        ] {
            assert!(
                disk.compare_and_update_file(RUSTFS_META_BUCKET, &path, None, Some(invalid))
                    .await
                    .is_err()
            );
        }
        let file = dir.path().join(RUSTFS_META_BUCKET).join(&path);
        fs::create_dir_all(file.parent().expect("shard")).expect("shard directory");
        let other = dir.path().join("other");
        fs::write(&other, &record).expect("unrelated file");
        std::os::unix::fs::symlink(&other, &file).expect("linked claim");
        assert!(disk.read_all(RUSTFS_META_BUCKET, &path).await.is_err());
        assert!(
            disk.compare_and_update_file(RUSTFS_META_BUCKET, &path, Some(record.clone()), Some(record.clone()))
                .await
                .is_err()
        );
        assert_eq!(fs::read(other).expect("preserved target"), record.as_ref());
    }
}
