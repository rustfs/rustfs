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

//! Private physical deletion for an exclusively owned, immutable Express attempt.
//! Nothing in this path moves data into the ordinary trash directory.
use super::{DeleteOptions, DiskError, LocalDisk, RUSTFS_META_BUCKET, Result};
use std::sync::Arc;
use uuid::Uuid;

const REQUEST: &str = "__rustfs_dir_internal__/delete-v8/";
pub(crate) mod permit;

const NAMESPACE: &str = "__rustfs_dir_internal__";

fn canonical_id(value: &str) -> Option<Uuid> {
    let id = Uuid::parse_str(value).ok()?;
    (!id.is_nil() && id.hyphenated().encode_lower(&mut Uuid::encode_buffer()) == value).then_some(id)
}

/// Old descriptor pages and immutable data segments use the same address format.
pub(crate) fn valid_key(key: &str) -> bool {
    let mut parts = key.split('/');
    parts.next() == Some(NAMESPACE)
        && parts.next().and_then(canonical_id).is_some()
        && parts.next().and_then(canonical_id).is_some()
        && parts
            .next()
            .and_then(|s| s.strip_prefix("seg-"))
            .is_some_and(|s| s.len() == 5 && s.bytes().all(|byte| byte.is_ascii_digit()) && s <= "10000")
        && parts.next().and_then(canonical_id).is_some()
        && parts.next().is_none()
}

/// Use a disjoint control address in the signed Delete RPC. A plain Delete
/// against a real object, even an internal one, never selects this operation.
/// The coordinator must first enforce the v8 fleet capability.
pub(crate) fn request_path(disk: Uuid, key: &str) -> String {
    format!("{REQUEST}{disk}/{key}")
}

pub(super) fn decode<'a>(volume: &str, path: &'a str, opts: &DeleteOptions) -> Result<Option<(Uuid, &'a str)>> {
    if volume != RUSTFS_META_BUCKET {
        return Ok(None);
    }
    let Some(suffix) = path.strip_prefix(REQUEST) else {
        return Ok(None);
    };
    if !opts.immediate
        || opts.recursive
        || opts.undo_write
        || opts.undo_delete
        || opts.old_data_dir.is_some()
        || opts.expected_delete_marker.is_some()
        || opts.delete_recovery_bucket_incarnation.is_some()
        || opts.recoverable_delete
        || opts.requires_bounded_delete_recovery
        || opts.orphan_data_dir
        || opts.original_overwrite.is_some()
        || opts.expected_overwrite.is_some()
    {
        return Err(DiskError::InvalidPath);
    }
    let (id, key) = suffix.split_once('/').ok_or(DiskError::InvalidPath)?;
    let disk = canonical_id(id).ok_or(DiskError::InvalidPath)?;
    if !valid_key(key) {
        return Err(DiskError::InvalidPath);
    }
    Ok(Some((disk, key)))
}

impl LocalDisk {
    #[cfg(unix)]
    pub(super) async fn delete_express_attempt(
        &self,
        disk_id: Uuid,
        key: &str,
        owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        use super::{dir_listing_cache, os, read_format_control_record};
        // Match normal publication's metadata -> namespace order. The blocking
        // job retains both leases if its caller is cancelled.
        let logical = self.get_object_path(RUSTFS_META_BUCKET, key)?;
        let owner = os::acquire_metadata_mutation_lease(&logical, owner).await?;
        let (volume, path) = self.io_get_bucket_and_object_path(RUSTFS_META_BUCKET, key)?;
        let lease = os::acquire_namespace_mutation_lease_with_owner(&path, Some(owner)).await;
        let root = self.publication_root.clone();
        let base = self.io_root().to_owned();
        let slot = (
            usize::try_from(self.endpoint.set_idx).map_err(|_| DiskError::InconsistentDisk)?,
            usize::try_from(self.endpoint.disk_idx).map_err(|_| DiskError::InconsistentDisk)?,
        );
        let key = key.to_owned();
        os::run_blocking_namespace_operation_with_sync(lease, true, move || {
            let pinned = os::pin_multipart_source_directory(&volume, &base, &root)?;
            // A remote handle caches its ID. Verify the actual target on the
            // pinned volume, including on a retry when the leaf is absent.
            let format = read_format_control_record(&volume, crate::disk::FORMAT_CONFIG_FILE, &base, &root, &pinned)?
                .ok_or(DiskError::UnformattedDisk)?;
            if format.erasure.this != disk_id || format.find_disk_index_by_disk_id(disk_id).ok() != Some(slot) {
                return Err(DiskError::InconsistentDisk.into());
            }
            let parent = pinned.last().ok_or(DiskError::InvalidPath)?;
            // The permit is process-wide. A stale request for a replaced
            // drive must not fence a writer on the current disk.
            permit::revoke(&key);
            let _ticket = dir_listing_cache::DirMutationTicket::begin([path.as_path()]);
            unix::remove_attempt(parent, &key)
        })
        .await?;
        Ok(())
    }

    #[cfg(not(unix))]
    pub(super) async fn delete_express_attempt(
        &self,
        _disk_id: Uuid,
        _key: &str,
        _owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        // Never fall back to a recursive path-based delete.
        Err(DiskError::MethodNotAllowed)
    }
}

#[cfg(unix)]
mod unix {
    use super::canonical_id;
    use crate::disk::STORAGE_FORMAT_FILE;
    use rustix::fs::{self, AtFlags, Dir, FileType, Mode, OFlags};
    use rustix::io::Errno;
    use std::io;
    use std::os::fd::OwnedFd;

    fn invalid() -> io::Error {
        io::Error::new(io::ErrorKind::InvalidData, "unrecognized Express segment layout")
    }

    fn open(parent: &OwnedFd, name: &str) -> rustix::io::Result<OwnedFd> {
        fs::openat(
            parent,
            name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
    }

    fn entries(fd: &OwnedFd, limit: usize) -> io::Result<Vec<String>> {
        let mut names = Vec::with_capacity(limit);
        for entry in Dir::read_from(fd)? {
            let entry = entry?;
            let name = entry.file_name().to_str().map_err(|_| invalid())?;
            if matches!(name, "." | "..") {
                continue;
            }
            if names.len() == limit {
                return Err(invalid());
            }
            names.push(name.to_owned());
        }
        Ok(names)
    }

    fn regular(fd: &OwnedFd, name: &str) -> io::Result<()> {
        let stat = fs::statat(fd, name, AtFlags::SYMLINK_NOFOLLOW)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile || stat.st_nlink != 1 {
            return Err(invalid());
        }
        Ok(())
    }

    // A segment is one immutable PUT. Preflight the entire bounded leaf
    // before removing anything. Never recurse into arbitrary descendants,
    // follow links, or consume unrelated transaction records.
    fn remove_leaf(leaf: &OwnedFd) -> io::Result<()> {
        let mut metadata = false;
        let mut data = None;
        for name in entries(leaf, 2)? {
            if name == STORAGE_FORMAT_FILE {
                regular(leaf, &name)?;
                metadata = true;
            } else if canonical_id(&name).is_some() && data.is_none() {
                let dir = open(leaf, &name)?;
                let names = entries(&dir, 3)?;
                for child in &names {
                    if child != "part.1"
                        && child != "part.1.meta"
                        && child.strip_prefix("part.1.integrity.").and_then(canonical_id).is_none()
                    {
                        return Err(invalid());
                    }
                    regular(&dir, child)?;
                }
                data = Some((name, dir, names));
            } else {
                return Err(invalid());
            }
        }
        if let Some((name, dir, names)) = data {
            for part in names {
                fs::unlinkat(&dir, part.as_str(), AtFlags::empty())?;
                if let Some(generation) = part.strip_prefix("part.1.integrity.").and_then(canonical_id) {
                    crate::io_support::shard_integrity::invalidate_verified_stripe_records(generation);
                }
            }
            fs::unlinkat(leaf, name.as_str(), AtFlags::REMOVEDIR)?;
        }
        if metadata {
            fs::unlinkat(leaf, STORAGE_FORMAT_FILE, AtFlags::empty())?;
        }
        Ok(())
    }

    pub(super) fn remove_attempt(volume: &OwnedFd, key: &str) -> io::Result<()> {
        if !super::valid_key(key) {
            return Err(invalid());
        }
        // Exactly five canonical components. Stop on a missing component and
        // still sync the nearest existing parent on retries after a crash.
        let mut path: Vec<(&str, OwnedFd)> = Vec::with_capacity(5);
        for name in key.split('/') {
            let parent = path.last().map_or(volume, |(_, dir)| dir);
            match open(parent, name) {
                Ok(child) => path.push((name, child)),
                Err(Errno::NOENT) => break,
                Err(err) => return Err(err.into()),
            }
        }
        let mut leaf = path.len() == 5;
        if leaf {
            remove_leaf(&path[4].1)?;
        }
        // Persist removal at the pinned parent before pruning it. A
        // concurrently recreated prefix may name a different inode later.
        if !leaf {
            fs::fsync(path.last().map_or(volume, |(_, dir)| dir))?;
        }
        while let Some((name, _)) = path.pop() {
            let parent = path.last().map_or(volume, |(_, dir)| dir);
            match fs::unlinkat(parent, name, AtFlags::REMOVEDIR) {
                Ok(()) | Err(Errno::NOENT) => {}
                Err(Errno::NOTEMPTY) if !leaf => break,
                Err(err) => return Err(err.into()),
            }
            if leaf {
                fs::fsync(parent)?;
                leaf = false;
            }
        }
        // Reopen from the volume instead of trusting a detached parent
        // handle when another attempt pruned or recreated a common prefix.
        let mut current = None;
        for component in key.split('/') {
            let parent = current.as_ref().unwrap_or(volume);
            match open(parent, component) {
                Ok(child) => current = Some(child),
                Err(Errno::NOENT) => {
                    fs::fsync(parent)?;
                    return Ok(());
                }
                Err(err) => return Err(err.into()),
            }
        }
        Err(invalid())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> String {
        format!(
            "{NAMESPACE}/{}/{}/seg-00000/{}",
            Uuid::from_u128(1),
            Uuid::from_u128(2),
            Uuid::from_u128(3)
        )
    }

    #[test]
    fn directory_segment_only_accepts_exact_attempts_and_legacy_manifest_pages() {
        let address = key();
        assert!(valid_key(&address));
        assert!(valid_key(&address.replace("00000/", "10000/")));
        assert!(!valid_key("user/key"));
        assert!(!valid_key(&format!("{address}/xl.meta")));
        assert!(!valid_key(&format!("{address}/")));
        assert!(!valid_key(&address.replace("seg-00000", "seg-10001")));
        assert!(!valid_key(&address.replace("seg-00000", "seg-1")));
        assert!(!valid_key(&address.replace("seg-00000", "..")));
        assert!(!valid_key(&address.replace(&Uuid::from_u128(2).to_string(), &Uuid::nil().to_string())));
        assert!(!valid_key(
            &address.replace(&Uuid::from_u128(3).to_string(), "aaaaaaaa-AAAA-aaaa-aaaa-aaaaaaaaaaaa")
        ));
        assert!(!valid_key(&address.replace(NAMESPACE, "regular")));
        assert!(!valid_key(&address.replace("seg-", "/seg-")));
    }

    #[test]
    fn directory_segment_control_address_is_disjoint_from_all_standard_bucket_deletes() {
        let address = key();
        let disk = Uuid::new_v4();
        let control = request_path(disk, &address);
        let opts = DeleteOptions {
            immediate: true,
            ..Default::default()
        };
        let wire = serde_json::to_string(&opts).expect("serialize the signed delete options");
        let opts: DeleteOptions = serde_json::from_str(&wire).expect("deserialize delete options on receiver");
        assert_eq!(
            decode(RUSTFS_META_BUCKET, &control, &opts).expect("canonical operation"),
            Some((disk, address.as_str()))
        );
        for flags in 0u8..=u8::MAX {
            let options = DeleteOptions {
                recursive: flags & 1 != 0,
                immediate: flags & 2 != 0,
                undo_write: flags & 4 != 0,
                undo_delete: flags & 8 != 0,
                old_data_dir: (flags & 16 != 0).then_some(disk),
                recoverable_delete: flags & 32 != 0,
                requires_bounded_delete_recovery: flags & 64 != 0,
                orphan_data_dir: flags & 128 != 0,
                ..Default::default()
            };
            for volume in ["ordinary", ".rustfs.sys/tmp", ".rustfs.sys/multipart"] {
                assert_eq!(decode(volume, &control, &options).expect("unrelated volume"), None);
            }
            assert_eq!(decode(RUSTFS_META_BUCKET, &address, &options).expect("ordinary internal PUT key"), None);
            if flags != 2 {
                assert!(decode(RUSTFS_META_BUCKET, &control, &options).is_err());
            }
        }
        assert!(decode(RUSTFS_META_BUCKET, &request_path(Uuid::nil(), &address), &opts).is_err());
        assert!(decode(RUSTFS_META_BUCKET, &request_path(disk, "../other"), &opts).is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn directory_segment_rejected_disk_identity_preserves_live_publication() {
        use super::super::Endpoint;
        use crate::disk::{FORMAT_CONFIG_FILE, format::FormatV3};
        use tokio::fs;

        let dir = tempfile::tempdir().expect("temporary disk");
        let mut endpoint = Endpoint::try_from(dir.path().to_str().expect("UTF-8 disk path")).expect("endpoint");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);
        let volume = dir.path().join(RUSTFS_META_BUCKET);
        fs::create_dir_all(&volume).await.expect("metadata volume");
        let mut format = FormatV3::new(1, 1);
        format.erasure.this = format.erasure.sets[0][0];
        fs::write(volume.join(FORMAT_CONFIG_FILE), format.to_json().expect("encode format"))
            .await
            .expect("write format");
        let disk = LocalDisk::new(&endpoint, false).await.expect("local disk");
        let address = format!("{NAMESPACE}/{}/{}/seg-00001/{}", Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let target = volume.join(&address);
        fs::create_dir_all(&target).await.expect("attempt");
        fs::write(target.join("xl.meta"), b"keep").await.expect("metadata");
        let mut writer = permit::DirectoryPublication::register(&address).expect("register");
        writer.confirm((0, 0)).expect("prepared");
        assert!(disk.delete_express_attempt(Uuid::new_v4(), &address, None).await.is_err());
        writer
            .check(&address, (0, 0))
            .expect("stale disk request must leave the permit intact");
        assert_eq!(fs::read(target.join("xl.meta")).await.expect("preserved metadata"), b"keep");
        disk.delete_express_attempt(format.erasure.this, &address, None)
            .await
            .expect("current disk");
        assert!(writer.check(&address, (0, 0)).is_err());
        assert!(!target.exists());
    }

    #[cfg(unix)]
    fn root() -> (tempfile::TempDir, std::os::fd::OwnedFd) {
        let temp = tempfile::tempdir().expect("create test volume");
        let fd = std::fs::File::open(temp.path()).expect("pin test volume").into();
        (temp, fd)
    }

    #[cfg(unix)]
    #[test]
    fn directory_segment_unlinks_only_the_exact_attempt_and_replays_without_trash() {
        let (temp, fd) = root();
        let address = key();
        let target = temp.path().join(&address);
        let adjacent = target.with_file_name(Uuid::new_v4().to_string());
        let data = target.join(Uuid::new_v4().to_string());
        std::fs::create_dir_all(&data).expect("data");
        std::fs::create_dir_all(&adjacent).expect("neighbor");
        std::fs::write(adjacent.join("xl.meta"), b"keep").expect("neighbor metadata");
        std::fs::write(target.join("xl.meta"), b"metadata").expect("metadata");
        std::fs::write(data.join("part.1"), b"data").expect("part");
        std::fs::write(data.join(format!("part.1.integrity.{}", Uuid::new_v4())), b"proof").expect("sidecar");
        unix::remove_attempt(&fd, &address).expect("first disposition");
        unix::remove_attempt(&fd, &address).expect("idempotent disposition");
        assert!(!target.exists());
        assert!(!temp.path().join("tmp").exists());
        assert_eq!(std::fs::read(adjacent.join("xl.meta")).expect("preserved neighbor"), b"keep");
        let neighbor_key = adjacent
            .strip_prefix(temp.path())
            .expect("relative key")
            .to_str()
            .expect("ASCII key");
        unix::remove_attempt(&fd, neighbor_key).expect("inline metadata only");
        assert_eq!(std::fs::read_dir(temp.path()).expect("volume").count(), 0);
    }

    #[cfg(unix)]
    #[test]
    fn directory_segment_rejects_symlinks_and_unrecognized_children_before_unlink() {
        let (temp, fd) = root();
        let address = key();
        let target = temp.path().join(&address);
        let data = target.join(Uuid::new_v4().to_string());
        std::fs::create_dir_all(&data).expect("data");
        std::fs::write(target.join("xl.meta"), b"metadata").expect("metadata");
        std::fs::write(data.join("part.1"), b"part").expect("part");
        std::fs::write(data.join("unknown"), b"unexpected").expect("other");
        assert!(unix::remove_attempt(&fd, &address).is_err());
        assert!(target.join("xl.meta").exists() && data.join("part.1").exists());
        std::fs::remove_file(data.join("unknown")).expect("clear fixture");
        std::os::unix::fs::symlink(target.join("xl.meta"), data.join("part.1.meta")).expect("symlink");
        assert!(unix::remove_attempt(&fd, &address).is_err());
        assert!(target.join("xl.meta").exists() && data.join("part.1").exists());
        let kept = target.with_file_name("preserved");
        std::fs::rename(&target, &kept).expect("move fixture");
        std::os::unix::fs::symlink(&kept, &target).expect("symlinked attempt");
        assert!(unix::remove_attempt(&fd, &address).is_err());
        assert!(kept.join("xl.meta").exists());
    }
}
