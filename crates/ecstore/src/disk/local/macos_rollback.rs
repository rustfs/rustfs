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

//! Keep the rollback suffix relative when the object fits on macOS but the
//! absolute backup name exceeds the local path limit.
use super::os;
#[cfg(test)]
use super::run_owned_file_before_open;
use super::{
    DELETE_DATA_DIR_MARKER_PREFIX, DELETE_MARKER_ROLLBACK_FILE, DELETE_QUORUM_COMMITTED_FILE, DiskError, READ_DIR_BATCH_SIZE,
    RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX, RESERVED_DELETE_DATA_DIR_MARKER_PREFIX, Result, SLASH_SEPARATOR, STORAGE_FORMAT_FILE,
    STORAGE_FORMAT_FILE_BACKUP, delete_recovery_part_file, dir_listing_cache, is_benign_object_rmdir_error,
    is_delete_transaction_marker, to_file_error,
};
use crate::disk::OVERWRITE_ABORT_RECEIPT;
use crate::disk::cleanup_runtime::OLD_DATA_CLEANUP_RECEIPT_FILE;
use bytes::Bytes;
use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags, fstat, mkdirat, openat, renameat, statat, unlinkat};
use rustix::io::Errno;
use std::ffi::{CString, OsStr};
use std::fs::File;
use std::io::{self, ErrorKind, Write};
use std::os::fd::{AsFd, OwnedFd};
#[cfg(any(test, feature = "test-util"))]
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path};
use std::sync::Arc;
use tokio::sync::Semaphore;
use uuid::Uuid;

fn split_canonical_rollback_dir(parent: &str) -> Option<(&str, &str)> {
    let (object, id) = parent.rsplit_once('/')?;
    let uuid = Uuid::parse_str(id).ok()?;
    if object.split('/').any(|part| matches!(part, "" | "." | ".."))
        || uuid.is_nil()
        || id != uuid.hyphenated().encode_lower(&mut Uuid::encode_buffer())
    {
        return None;
    }
    Some((object, id))
}

/// Only the internal, fixed-width suffix can be resolved separately. The
/// caller still validates the complete object path and each ancestor.
pub(super) fn split_backup(path: &str) -> Option<(&str, &str)> {
    let parent = path.strip_suffix(STORAGE_FORMAT_FILE_BACKUP)?.strip_suffix('/')?;
    split_canonical_rollback_dir(parent)
}

pub(super) fn split_rollback_dir(path: &str) -> Option<(&str, &str)> {
    let parent = path.strip_suffix('/').unwrap_or(path);
    split_canonical_rollback_dir(parent)
}

pub(super) fn split_staged_data_dir(path: &str, transaction: Uuid) -> Option<(&str, &str, &str)> {
    let (parent, data_dir) = split_rollback_dir(path)?;
    let (object, tx) = split_rollback_dir(parent)?;
    (Uuid::parse_str(tx).ok() == Some(transaction)).then_some((object, tx, data_dir))
}

pub(super) fn split_rollback_file(path: &str) -> Option<(&str, &str, &'static str)> {
    for name in [STORAGE_FORMAT_FILE_BACKUP, OVERWRITE_ABORT_RECEIPT] {
        if let Some(parent) = path.strip_suffix(name).and_then(|p| p.strip_suffix('/'))
            && let Some((object, id)) = split_canonical_rollback_dir(parent)
        {
            return Some((object, id, name));
        }
    }
    None
}

pub(super) fn map_io_error(err: io::Error) -> DiskError {
    if err.raw_os_error() == Some(libc::ELOOP) {
        return DiskError::InvalidPath;
    }
    DiskError::from(to_file_error(err))
}

pub(super) fn open_dir_component(parent: &impl AsFd, name: &OsStr) -> io::Result<OwnedFd> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    match openat(parent, name, flags, Mode::empty()) {
        Ok(fd) => Ok(fd),
        // On macOS/XNU, O_DIRECTORY | O_NOFOLLOW on a symlink returns ENOTDIR
        // rather than ELOOP. Distinguish symlinks so callers map them to InvalidPath.
        Err(Errno::NOTDIR) => match statat(parent, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) if FileType::from_raw_mode(stat.st_mode) == FileType::Symlink => {
                Err(io::Error::from_raw_os_error(libc::ELOOP))
            }
            Err(Errno::NOENT) => Err(io::Error::from(Errno::NOENT)),
            _ => Err(io::Error::from(Errno::NOTDIR)),
        },
        Err(err) => Err(err.into()),
    }
}

pub(super) fn open_dir_below(base: &Path, dir: &Path) -> io::Result<File> {
    let relative = os::existing_base_directory_suffix(dir, base)?;
    let root_flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
    let mut current = rustix::fs::open(base, root_flags, Mode::empty()).map_err(io::Error::from)?;
    for component in relative.components() {
        match component {
            Component::Normal(name) => {
                current = open_dir_component(&current, name)?;
            }
            Component::CurDir => {}
            _ => return Err(io::Error::new(ErrorKind::InvalidInput, "invalid relative disk path")),
        }
    }
    Ok(current.into())
}

pub(super) fn open_parent(parent: &Path, base: &Path) -> io::Result<(File, File)> {
    let object = parent.parent().ok_or(ErrorKind::InvalidInput)?;
    let name = parent.file_name().ok_or(ErrorKind::InvalidInput)?;
    let object = open_dir_below(base, object)?;
    let rollback = open_dir_component(&object, name)?;
    Ok((object, rollback.into()))
}

pub(super) fn create_and_open_parent(parent: &Path, base: &Path) -> io::Result<(File, File, bool)> {
    let object = parent.parent().ok_or(ErrorKind::InvalidInput)?;
    let name = parent.file_name().ok_or(ErrorKind::InvalidInput)?;
    let object = open_dir_below(base, object)?;
    let created = match mkdirat(&object, name, Mode::RWXU | Mode::RWXG | Mode::RWXO) {
        Ok(()) => true,
        Err(Errno::EXIST) => false,
        Err(err) => return Err(err.into()),
    };
    let rollback = open_dir_component(&object, name)?;
    Ok((object, rollback.into(), created))
}

pub(super) async fn create_rollback_dir(
    rollback_path: &Path,
    publication_root: &os::PublicationRoot,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> io::Result<()> {
    os::record_native_publication(rollback_path);
    let path = rollback_path.to_path_buf();
    let root = publication_root.clone();
    let lease = os::acquire_namespace_mutation_lease_with_owner(&path, namespace_owner).await;
    os::run_blocking_namespace_operation(lease, move || {
        let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([path.as_path()]);
        #[cfg(all(test, not(windows)))]
        os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::CreateDirectory, &path);
        os::record_native_publication(&path);
        let (_object_fd, _rollback_fd, _created) = create_and_open_parent(&path, root.path())?;
        Ok(())
    })
    .await
}

pub(super) fn open_readonly_child(parent: &Path, child: &str, publication_root: &os::PublicationRoot) -> io::Result<File> {
    let (_object, rollback) = open_parent(parent, publication_root.path())?;
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let file = File::from(openat(&rollback, child, flags, Mode::empty()).map_err(io::Error::from)?);
    let meta = file.metadata()?;
    if !meta.is_file() && !meta.is_dir() {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(file)
}

pub(super) fn open_regular_file_at(dir: &File, name: &str) -> io::Result<Option<File>> {
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let file = match openat(dir, name, flags, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(Errno::NOENT) => return Ok(None),
        Err(Errno::LOOP) => return Err(io::Error::from_raw_os_error(libc::ELOOP)),
        Err(err) => return Err(err.into()),
    };
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(Some(file))
}

pub(super) fn stat_child(
    parent: &Path,
    child: &str,
    publication_root: &os::PublicationRoot,
) -> io::Result<Option<(FileType, u64)>> {
    let dir_fd = match open_dir_below(publication_root.path(), parent) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    match statat(&dir_fd, child, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => Ok(Some((FileType::from_raw_mode(stat.st_mode), u64::try_from(stat.st_size).unwrap_or(0)))),
        Err(Errno::NOENT) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

pub(super) fn remove_files_and_fsync(
    parent: &Path,
    names: &[&str],
    sync: bool,
    publication_root: &os::PublicationRoot,
) -> io::Result<()> {
    let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([parent]);
    let dir_fd = match open_dir_below(publication_root.path(), parent) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    for &name in names {
        #[cfg(any(test, feature = "test-util"))]
        os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, &parent.join(name));
        match unlinkat(&dir_fd, name, AtFlags::empty()) {
            Ok(()) | Err(Errno::NOENT) => {}
            Err(err) => return Err(err.into()),
        }
    }
    if sync {
        os::fsync_directory_handle_std(parent, Some(&dir_fd))?;
    }
    Ok(())
}

pub(super) fn rename_in_dir_and_fsync(
    parent: &Path,
    src_name: &str,
    dst_name: &str,
    sync: bool,
    publication_root: &os::PublicationRoot,
) -> io::Result<bool> {
    let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([parent]);
    let dir_fd = match open_dir_below(publication_root.path(), parent) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err),
    };
    match renameat(&dir_fd, src_name, &dir_fd, dst_name) {
        Ok(()) => {
            if sync {
                os::fsync_directory_handle_std(parent, Some(&dir_fd))?;
            }
            Ok(true)
        }
        Err(Errno::NOENT) => Ok(false),
        Err(err) => Err(err.into()),
    }
}

pub(super) fn create_empty_marker_and_fsync(
    dir: &Path,
    marker_name: &str,
    sync: bool,
    publication_root: &os::PublicationRoot,
) -> io::Result<bool> {
    let marker_path = dir.join(marker_name);
    let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([marker_path.as_path(), dir]);
    let dir_fd = match open_dir_below(publication_root.path(), dir) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound || err.raw_os_error() == Some(libc::ENOTDIR) => return Ok(false),
        Err(err) => return Err(err),
    };
    #[cfg(test)]
    run_owned_file_before_open(&marker_path);
    let marker = File::from(
        openat(
            &dir_fd,
            marker_name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::TRUNC | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o666),
        )
        .map_err(io::Error::from)?,
    );
    if !marker.metadata()?.is_file() {
        return Err(io::Error::new(ErrorKind::InvalidData, "delete marker is not a regular file"));
    }
    if sync {
        marker.sync_all()?;
        os::fsync_directory_handle_std(dir, Some(&dir_fd))?;
    }
    Ok(true)
}

/// Remove `path` only if it is an empty directory, using fd-relative syscalls.
/// Returns `Ok(())` when removed or already absent, `Err(DiskError::OutdatedXLMeta)`
/// when `path` is non-empty or not a directory (file/symlink), and never unlinks
/// regular files.
pub(super) fn remove_empty_dir_only(path: &Path, publication_root: &os::PublicationRoot) -> Result<()> {
    let parent = path.parent().ok_or(DiskError::InvalidPath)?;
    let name = path.file_name().ok_or(DiskError::InvalidPath)?;
    let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([path, parent]);
    let parent_fd = match open_dir_below(publication_root.path(), parent) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(map_io_error(err)),
    };
    let kind = match statat(&parent_fd, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => FileType::from_raw_mode(stat.st_mode),
        Err(Errno::NOENT) => return Ok(()),
        Err(err) => return Err(map_io_error(err.into())),
    };
    if kind != FileType::Directory {
        return Err(DiskError::OutdatedXLMeta);
    }
    match unlinkat(&parent_fd, name, AtFlags::REMOVEDIR).map_err(io::Error::from) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) if os::is_dir_not_empty_error(&err) || err.raw_os_error() == Some(libc::ENOTDIR) => {
            Err(DiskError::OutdatedXLMeta)
        }
        Err(err) => Err(map_io_error(err)),
    }
}

/// Remove a single file or empty directory at `path` via fd-relative syscalls.
/// Returns `Ok(true)` if the entry was removed or already absent (caller may
/// continue pruning ancestors), or `Ok(false)` if `path` is a non-empty dir.
pub(super) fn remove_empty_dir_or_file(path: &Path, publication_root: &os::PublicationRoot) -> io::Result<bool> {
    let parent = path.parent().ok_or(ErrorKind::InvalidInput)?;
    let name = path.file_name().ok_or(ErrorKind::InvalidInput)?;
    let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([path, parent]);
    let parent_fd = match open_dir_below(publication_root.path(), parent) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(true),
        Err(err) => return Err(err),
    };
    let kind = match statat(&parent_fd, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => FileType::from_raw_mode(stat.st_mode),
        Err(Errno::NOENT) => return Ok(true),
        Err(err) => return Err(err.into()),
    };
    if kind == FileType::Symlink {
        return Err(io::Error::from_raw_os_error(libc::ELOOP));
    }
    if kind == FileType::Directory {
        match unlinkat(&parent_fd, name, AtFlags::REMOVEDIR).map_err(io::Error::from) {
            Ok(()) => Ok(true),
            Err(err) if os::is_dir_not_empty_error(&err) => Ok(false),
            Err(err) if is_benign_object_rmdir_error(&err) => Ok(true),
            Err(err) => Err(err),
        }
    } else {
        match unlinkat(&parent_fd, name, AtFlags::empty()).map_err(io::Error::from) {
            Ok(()) => Ok(true),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(true),
            Err(err) => Err(err),
        }
    }
}

pub(super) fn list_dir(parent: &Path, publication_root: &os::PublicationRoot, count: i32) -> Result<Vec<String>> {
    let (_object, rollback) = open_parent(parent, publication_root.path()).map_err(map_io_error)?;
    let cap = if count > 0 {
        (count as usize).min(READ_DIR_BATCH_SIZE)
    } else {
        16
    };
    let mut names = Vec::with_capacity(cap);
    let mut entries = Dir::new(rollback.try_clone().map_err(map_io_error)?).map_err(|err| map_io_error(err.into()))?;
    for entry in &mut entries {
        if count > 0 && names.len() >= count as usize {
            break;
        }
        let entry = entry.map_err(|err| map_io_error(err.into()))?;
        let raw_name = entry.file_name();
        if matches!(raw_name.to_bytes(), b"" | b"." | b"..") {
            continue;
        }
        let kind = match entry.file_type() {
            FileType::Unknown => match statat(&rollback, raw_name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) => FileType::from_raw_mode(stat.st_mode),
                Err(Errno::NOENT) => continue,
                Err(err) => return Err(map_io_error(err.into())),
            },
            kind => kind,
        };
        let name = raw_name.to_string_lossy().into_owned();
        if kind == FileType::RegularFile {
            names.push(name);
        } else if kind == FileType::Directory {
            names.push(format!("{name}{SLASH_SEPARATOR}"));
        }
    }
    Ok(names)
}

pub(super) async fn sync_backup_dir(
    parent: &Path,
    publication_root: &os::PublicationRoot,
    lease: Arc<os::NamespaceMutationLease>,
    admission: &os::FileSyncAdmission,
) -> io::Result<()> {
    if parent.as_os_str().len() <= os::MACOS_PATH_LIMIT {
        return os::fsync_dir_with_namespace_file_sync_limit(parent, lease, admission).await;
    }
    let parent = parent.to_path_buf();
    let root = publication_root.clone();
    os::run_blocking_namespace_file_sync_operation(lease, admission, move || {
        #[cfg(test)]
        os::fsync_dir_recorder::record_limited(&parent);
        let (_object, rollback) = open_parent(&parent, root.path())?;
        os::fsync_directory_handle_std(&parent, Some(&rollback))
    })
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn write_backup(
    backup_parent: &Path,
    backup_path: &Path,
    data: Bytes,
    sync_file: bool,
    sync_parent: bool,
    publication_root: &os::PublicationRoot,
    lease: Arc<os::NamespaceMutationLease>,
    file_sync_permits: Option<Arc<Semaphore>>,
) -> io::Result<()> {
    os::record_native_publication(backup_path);
    let parent = backup_parent.to_path_buf();
    let path = backup_path.to_path_buf();
    let root = publication_root.clone();
    let run = move |limited_dir_sync: bool| -> io::Result<()> {
        let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([path.as_path()]);
        let name = parent.file_name().ok_or(ErrorKind::InvalidInput)?;
        let (object, rollback, created_dir) = create_and_open_parent(&parent, root.path())?;
        #[cfg(test)]
        run_owned_file_before_open(&path);
        match unlinkat(&rollback, STORAGE_FORMAT_FILE_BACKUP, AtFlags::empty()) {
            Ok(()) | Err(Errno::NOENT) => {}
            Err(err) => {
                drop(rollback);
                if created_dir {
                    let _ = unlinkat(&object, name, AtFlags::REMOVEDIR);
                }
                return Err(err.into());
            }
        }
        let write_res = (|| -> io::Result<()> {
            let mut file = File::from(
                openat(
                    &rollback,
                    STORAGE_FORMAT_FILE_BACKUP,
                    OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::from_raw_mode(0o666),
                )
                .map_err(io::Error::from)?,
            );
            file.write_all(&data)?;
            if sync_file {
                file.sync_data()?;
            }
            drop(file);
            if sync_parent {
                #[cfg(test)]
                if limited_dir_sync {
                    os::fsync_dir_recorder::record_limited(&parent);
                }
                #[cfg(not(test))]
                let _ = limited_dir_sync;
                os::fsync_directory_handle_std(&parent, Some(&rollback))?;
                if created_dir {
                    let object_dir = parent.parent().ok_or(ErrorKind::InvalidInput)?;
                    #[cfg(test)]
                    if limited_dir_sync {
                        os::fsync_dir_recorder::record_limited(object_dir);
                    }
                    os::fsync_directory_handle_std(object_dir, Some(&object))?;
                }
            }
            Ok(())
        })();
        if let Err(err) = write_res {
            let _ = unlinkat(&rollback, STORAGE_FORMAT_FILE_BACKUP, AtFlags::empty());
            drop(rollback);
            if created_dir {
                let _ = unlinkat(&object, name, AtFlags::REMOVEDIR);
            }
            return Err(err);
        }
        Ok(())
    };
    if sync_parent && let Some(permits) = file_sync_permits {
        let admission = os::acquire_file_sync_admission(permits).await?;
        os::run_blocking_namespace_file_sync_operation(lease, &admission, move || run(true)).await
    } else {
        os::run_blocking_namespace_operation_with_sync(lease, sync_file, move || run(false)).await
    }
}

pub(super) fn discard_backup(
    parent: &Path,
    remove_empty_dir: bool,
    sync: bool,
    publication_root: &os::PublicationRoot,
) -> io::Result<()> {
    let backup_path = parent.join(STORAGE_FORMAT_FILE_BACKUP);
    let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([backup_path.as_path(), parent]);
    let (object, rollback) = match open_parent(parent, publication_root.path()) {
        Ok(pair) => pair,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    let unlinked = match regular_backup(&rollback) {
        Ok(true) => unlinkat(&rollback, STORAGE_FORMAT_FILE_BACKUP, AtFlags::empty()).is_ok(),
        _ => false,
    };
    let removed_dir = if remove_empty_dir && let Some(name) = parent.file_name() {
        unlinkat(&object, name, AtFlags::REMOVEDIR).is_ok()
    } else {
        false
    };
    if sync {
        if removed_dir {
            if let Some(object_dir) = parent.parent() {
                let _ = os::fsync_directory_handle_std(object_dir, Some(&object));
            }
        } else if unlinked {
            let _ = os::fsync_directory_handle_std(parent, Some(&rollback));
        }
    }
    drop(rollback);
    Ok(())
}

pub(super) async fn cleanup_abort_receipt(
    parent: &Path,
    publication_root: &os::PublicationRoot,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> io::Result<()> {
    let receipt_path = parent.join(OVERWRITE_ABORT_RECEIPT);
    let parent = parent.to_path_buf();
    let root = publication_root.clone();
    let lease = os::acquire_namespace_mutation_lease_with_owner(&receipt_path, namespace_owner).await;
    os::run_blocking_namespace_operation(lease, move || {
        let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([receipt_path.as_path()]);
        #[cfg(any(test, feature = "test-util"))]
        os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, &receipt_path);
        let (object, rollback) = match open_parent(&parent, root.path()) {
            Ok(pair) => pair,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(err),
        };
        let _ = unlinkat(&rollback, OVERWRITE_ABORT_RECEIPT, AtFlags::empty());
        drop(rollback);
        #[cfg(any(test, feature = "test-util"))]
        os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, &parent);
        if let Some(name) = parent.file_name() {
            let _ = unlinkat(&object, name, AtFlags::REMOVEDIR);
        }
        Ok(())
    })
    .await
}

fn regular_backup(dir: &File) -> io::Result<bool> {
    let stat = statat(dir, STORAGE_FORMAT_FILE_BACKUP, AtFlags::SYMLINK_NOFOLLOW)?;
    Ok(FileType::from_raw_mode(stat.st_mode).is_file())
}

pub(super) fn restore(parent: &Path, base: &Path) -> io::Result<()> {
    let (object, rollback) = open_parent(parent, base)?;
    if !regular_backup(&rollback)? {
        return Err(ErrorKind::InvalidData.into());
    }
    renameat(&rollback, STORAGE_FORMAT_FILE_BACKUP, &object, STORAGE_FORMAT_FILE)?;
    let _ = unlinkat(&rollback, STORAGE_FORMAT_FILE_BACKUP, AtFlags::empty());
    drop(rollback);
    if let Some(name) = parent.file_name() {
        let _ = unlinkat(&object, name, AtFlags::REMOVEDIR);
    }
    Ok(())
}

/// Remove the rollback backup file and try removing its rollback directory.
/// Returns `Ok(true)` when the rollback directory is gone (removed or already
/// absent) so the caller can continue pruning empty object/ancestor directories,
/// or `Ok(false)` when the rollback directory still holds live part files.
pub(super) fn reclaim(path: &Path, publication_root: &os::PublicationRoot) -> Result<bool> {
    let parent = path.parent().ok_or(DiskError::InvalidPath)?;
    let name = parent.file_name().ok_or(DiskError::InvalidPath)?;
    let (object, rollback) = match open_parent(parent, publication_root.path()) {
        Ok(pair) => pair,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(true),
        Err(e) => return Err(map_io_error(e)),
    };
    match regular_backup(&rollback) {
        Ok(true) => match unlinkat(&rollback, STORAGE_FORMAT_FILE_BACKUP, AtFlags::empty()) {
            Ok(()) | Err(Errno::NOENT) => {}
            Err(e) => return Err(map_io_error(e.into())),
        },
        Ok(false) => return Err(DiskError::InvalidPath),
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(map_io_error(e)),
    }
    drop(rollback);
    #[cfg(any(test, feature = "test-util"))]
    os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, parent);
    // An old non-inline data directory can still contain live parts.
    match unlinkat(&object, name, AtFlags::REMOVEDIR).map_err(io::Error::from) {
        Ok(()) => Ok(true),
        Err(e) if os::is_dir_not_empty_error(&e) => Ok(false),
        Err(e) if is_benign_object_rmdir_error(&e) => Ok(true),
        Err(e) => Err(map_io_error(e)),
    }
}

pub(super) fn remove_user_data_dir_std(
    object_dir: &Path,
    data_dir_path: &Path,
    publication_root: &os::PublicationRoot,
    allow_receipt: bool,
    sync: bool,
) -> io::Result<bool> {
    let protected = || io::Error::new(ErrorKind::InvalidData, "orphan data directory contains protected entries");
    let dir_name = data_dir_path.file_name().ok_or(ErrorKind::InvalidInput)?;
    let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([data_dir_path, object_dir]);
    let object_fd = match open_dir_below(publication_root.path(), object_dir) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err),
    };
    let dir_fd = match open_dir_component(&object_fd, dir_name) {
        Ok(fd) => File::from(fd),
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(false),
        Err(err) if err.raw_os_error() == Some(libc::ENOTDIR) => return Err(protected()),
        Err(err) => return Err(err),
    };

    let mut parts = Vec::new();
    let mut rollback = Vec::new();
    let mut committed = Vec::new();
    let mut receipt = None;
    let mut shared = false;
    let mut entries = Dir::new(dir_fd.try_clone()?).map_err(io::Error::from)?;
    for entry in &mut entries {
        let entry = entry.map_err(io::Error::from)?;
        let raw_name = entry.file_name();
        if matches!(raw_name.to_bytes(), b"." | b"..") {
            continue;
        }
        let kind = match entry.file_type() {
            FileType::Unknown => match statat(&dir_fd, raw_name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) => FileType::from_raw_mode(stat.st_mode),
                Err(Errno::NOENT) => continue,
                Err(err) => return Err(err.into()),
            },
            kind => kind,
        };
        let name_str = raw_name.to_str().ok();
        if kind == FileType::Directory || (kind == FileType::RegularFile && name_str == Some(STORAGE_FORMAT_FILE)) {
            shared = true;
            continue;
        }
        let owned_name = CString::from(raw_name);
        if kind == FileType::RegularFile && name_str == Some(OLD_DATA_CLEANUP_RECEIPT_FILE) {
            if !allow_receipt {
                return Err(protected());
            }
            receipt = Some(owned_name);
            continue;
        }
        if kind == FileType::RegularFile && matches!(name_str, Some(STORAGE_FORMAT_FILE_BACKUP | DELETE_MARKER_ROLLBACK_FILE)) {
            rollback.push(owned_name);
            continue;
        }
        if kind == FileType::RegularFile
            && name_str.is_some_and(|name| is_delete_transaction_marker(name, DELETE_DATA_DIR_MARKER_PREFIX))
        {
            committed.push(owned_name);
            continue;
        }
        if kind != FileType::RegularFile || !name_str.is_some_and(delete_recovery_part_file) {
            return Err(protected());
        }
        parts.push(owned_name);
    }
    drop(entries);
    if !shared {
        parts.extend(rollback);
        parts.extend(committed);
    }
    for part in parts {
        #[cfg(any(test, feature = "test-util"))]
        os::prepared_publication_test_hooks::run(
            os::prepared_publication_test_hooks::Stage::Remove,
            &data_dir_path.join(OsStr::from_bytes(part.as_bytes())),
        );
        match unlinkat(&dir_fd, part.as_c_str(), AtFlags::empty()) {
            Ok(()) | Err(Errno::NOENT) => {}
            Err(err) => return Err(err.into()),
        }
    }
    if sync {
        os::fsync_directory_handle_std(data_dir_path, Some(&dir_fd))?;
    }
    // Keep restart evidence until the payload unlinks have been synced.
    if let Some(receipt) = receipt {
        match unlinkat(&dir_fd, receipt.as_c_str(), AtFlags::empty()) {
            Ok(()) | Err(Errno::NOENT) => {}
            Err(err) => return Err(err.into()),
        }
        if sync {
            os::fsync_directory_handle_std(data_dir_path, Some(&dir_fd))?;
        }
    }
    drop(dir_fd);
    match unlinkat(&object_fd, dir_name, AtFlags::REMOVEDIR).map_err(io::Error::from) {
        Ok(()) => {
            if sync {
                os::fsync_directory_handle_std(object_dir, Some(&object_fd))?;
            }
            Ok(true)
        }
        Err(err) if is_benign_object_rmdir_error(&err) => Ok(false),
        Err(err) => Err(err),
    }
}

fn classify_plain_orphan_dir(dir_fd: &File) -> io::Result<Vec<CString>> {
    let protected = || io::Error::new(ErrorKind::InvalidData, "orphan data directory contains protected entries");
    let mut parts = Vec::new();
    let mut entries = Dir::new(dir_fd.try_clone()?).map_err(io::Error::from)?;
    for entry in &mut entries {
        let entry = entry.map_err(io::Error::from)?;
        let raw_name = entry.file_name();
        if matches!(raw_name.to_bytes(), b"." | b"..") {
            continue;
        }
        let kind = match entry.file_type() {
            FileType::Unknown => match statat(dir_fd, raw_name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) => FileType::from_raw_mode(stat.st_mode),
                Err(Errno::NOENT) => continue,
                Err(err) => return Err(err.into()),
            },
            kind => kind,
        };
        let name_str = raw_name.to_str().ok();
        if kind != FileType::RegularFile || !name_str.is_some_and(delete_recovery_part_file) {
            return Err(protected());
        }
        parts.push(CString::from(raw_name));
    }
    Ok(parts)
}

pub(super) fn validate_plain_orphan_or_missing_data_dir_std(
    data_dir_path: &Path,
    publication_root: &os::PublicationRoot,
) -> io::Result<()> {
    let protected = || io::Error::new(ErrorKind::InvalidData, "orphan data directory contains protected entries");
    let parent = data_dir_path.parent().ok_or(ErrorKind::InvalidInput)?;
    let dir_name = data_dir_path.file_name().ok_or(ErrorKind::InvalidInput)?;
    let object_fd = match open_dir_below(publication_root.path(), parent) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    let dir_fd = match open_dir_component(&object_fd, dir_name) {
        Ok(fd) => File::from(fd),
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) if err.raw_os_error() == Some(libc::ENOTDIR) => return Err(protected()),
        Err(err) => return Err(err),
    };
    classify_plain_orphan_dir(&dir_fd)?;
    Ok(())
}

pub(super) fn is_plain_orphan_data_dir_std(data_dir_path: &Path, publication_root: &os::PublicationRoot) -> io::Result<bool> {
    let (_object_fd, dir_fd) = match open_parent(data_dir_path, publication_root.path()) {
        Ok(pair) => pair,
        Err(err) if err.kind() == ErrorKind::NotFound || err.raw_os_error() == Some(libc::ENOTDIR) => return Ok(false),
        Err(err) => return Err(err),
    };
    match classify_plain_orphan_dir(&dir_fd) {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == ErrorKind::InvalidData => Ok(false),
        Err(err) => Err(err),
    }
}

pub(super) fn remove_plain_orphan_data_dir_std(
    data_dir_path: &Path,
    publication_root: &os::PublicationRoot,
    sync: bool,
) -> io::Result<()> {
    let protected = || io::Error::new(ErrorKind::InvalidData, "orphan data directory contains protected entries");
    let parent = data_dir_path.parent().ok_or(ErrorKind::InvalidInput)?;
    let dir_name = data_dir_path.file_name().ok_or(ErrorKind::InvalidInput)?;
    let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([data_dir_path, parent]);
    let (object_fd, dir_fd) = match open_parent(data_dir_path, publication_root.path()) {
        Ok(pair) => pair,
        Err(err) if err.raw_os_error() == Some(libc::ENOTDIR) => return Err(protected()),
        Err(err) => return Err(err),
    };
    let parts = classify_plain_orphan_dir(&dir_fd)?;
    for part in parts {
        #[cfg(any(test, feature = "test-util"))]
        os::prepared_publication_test_hooks::run(
            os::prepared_publication_test_hooks::Stage::Remove,
            &data_dir_path.join(OsStr::from_bytes(part.as_bytes())),
        );
        match unlinkat(&dir_fd, part.as_c_str(), AtFlags::empty()) {
            Ok(()) | Err(Errno::NOENT) => {}
            Err(err) => return Err(err.into()),
        }
    }
    if sync {
        os::fsync_directory_handle_std(data_dir_path, Some(&dir_fd))?;
    }
    drop(dir_fd);
    unlinkat(&object_fd, dir_name, AtFlags::REMOVEDIR).map_err(io::Error::from)?;
    if sync {
        os::fsync_directory_handle_std(parent, Some(&object_fd))?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn remove_old_data_dir_std(
    data_path: &Path,
    publication_root: &os::PublicationRoot,
    transaction: Uuid,
    is_user_data_dir: bool,
    keep_rollback_witnesses: bool,
    sync: bool,
    budget: Option<&crate::object_api::DeleteRecoveryWorkBudget>,
) -> io::Result<()> {
    let parent = data_path.parent().ok_or(ErrorKind::InvalidInput)?;
    let dir_name = data_path.file_name().ok_or(ErrorKind::InvalidInput)?;
    let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([data_path, parent]);
    let (object_fd, dir_fd) = match open_parent(data_path, publication_root.path()) {
        Ok(pair) => pair,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    let committed = format!("{DELETE_DATA_DIR_MARKER_PREFIX}{transaction}");
    let recovery_committed = format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}");
    let reserved = format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}");
    let corrupt = || io::Error::new(ErrorKind::InvalidData, "delete data directory contains unrecognized entries");
    let mut parts = Vec::new();
    let mut markers = Vec::new();
    let mut has_committed_marker = false;
    let mut has_legacy_reservation = false;
    let mut has_user_entries = false;
    let mut entries = Dir::new(dir_fd.try_clone()?).map_err(io::Error::from)?;
    loop {
        if let Some(budget) = budget {
            budget.reserve(1).map_err(io::Error::from)?;
        }
        let next = loop {
            match entries.next() {
                Some(Ok(entry)) if matches!(entry.file_name().to_bytes(), b"." | b"..") => continue,
                other => break other,
            }
        };
        let Some(entry) = next else { break };
        let entry = entry.map_err(io::Error::from)?;
        let raw_name = entry.file_name();
        let name = raw_name.to_str().map_err(|_| corrupt())?;
        let kind = match entry.file_type() {
            FileType::Unknown => match statat(&dir_fd, raw_name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) => FileType::from_raw_mode(stat.st_mode),
                Err(Errno::NOENT) => continue,
                Err(err) => return Err(err.into()),
            },
            kind => kind,
        };
        let legacy_reservation = name != reserved && is_delete_transaction_marker(name, RESERVED_DELETE_DATA_DIR_MARKER_PREFIX);
        if is_user_data_dir
            && !legacy_reservation
            && ((kind == FileType::Directory && name != committed && name != recovery_committed && name != reserved)
                || (kind == FileType::RegularFile && name == STORAGE_FORMAT_FILE))
        {
            has_user_entries = true;
            continue;
        }
        if kind != FileType::RegularFile {
            return Err(corrupt());
        }
        let owned_name = CString::from(raw_name);
        if delete_recovery_part_file(name) || legacy_reservation {
            has_legacy_reservation |= legacy_reservation;
            parts.push(owned_name);
        } else if name == committed || name == recovery_committed || name == reserved {
            has_committed_marker |= name == committed || name == recovery_committed;
            markers.push(owned_name);
        } else if keep_rollback_witnesses
            && [
                STORAGE_FORMAT_FILE_BACKUP,
                DELETE_MARKER_ROLLBACK_FILE,
                DELETE_QUORUM_COMMITTED_FILE,
            ]
            .contains(&name)
        {
            // Explicit legacy deletion keeps rollback witnesses until
            // every snapshot-protected payload has disappeared.
        } else {
            return Err(corrupt());
        }
    }
    drop(entries);
    if (has_legacy_reservation && has_user_entries) || (!parts.is_empty() && !has_committed_marker) {
        return Err(corrupt());
    }
    for files in [parts, markers] {
        for entry in files {
            #[cfg(any(test, feature = "test-util"))]
            os::prepared_publication_test_hooks::run(
                os::prepared_publication_test_hooks::Stage::Remove,
                &data_path.join(OsStr::from_bytes(entry.as_bytes())),
            );
            match unlinkat(&dir_fd, entry.as_c_str(), AtFlags::empty()) {
                Ok(()) | Err(Errno::NOENT) => {}
                Err(err) => return Err(err.into()),
            }
        }
        if sync {
            os::fsync_directory_handle_std(data_path, Some(&dir_fd))?;
        }
    }
    drop(dir_fd);
    match unlinkat(&object_fd, dir_name, AtFlags::REMOVEDIR).map_err(io::Error::from) {
        Ok(()) => Ok(()),
        Err(err) if is_benign_object_rmdir_error(&err) => Ok(()),
        Err(err) => Err(err),
    }
}

pub(super) fn reclaim_owned_multipart_data_dir_std(
    object_path: &Path,
    directory: &Path,
    base: &Path,
    publication_root: &os::PublicationRoot,
    sync: bool,
    validate_anchor: impl FnOnce(&[u8]) -> io::Result<()>,
) -> io::Result<()> {
    let protected = || io::Error::new(ErrorKind::InvalidData, "orphan data directory contains protected entries");
    let dir_name = directory.file_name().ok_or(ErrorKind::InvalidInput)?;
    let anchor_name = OsStr::new(super::multipart_source_state::RETIREMENT_ANCHOR);
    let anchor_path = directory.join(anchor_name);
    let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([directory, anchor_path.as_path()]);
    let object_fd = match open_dir_below(base, object_path) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let dir_fd = match openat(&object_fd, dir_name, flags, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(Errno::NOENT) => {
            return if sync {
                os::fsync_directory_handle_std(object_path, Some(&object_fd))
            } else {
                Ok(())
            };
        }
        Err(Errno::NOTDIR | Errno::LOOP) => return Err(protected()),
        Err(err) => return Err(err.into()),
    };

    let mut parts = Vec::new();
    let mut entries = Dir::new(dir_fd.try_clone()?).map_err(io::Error::from)?;
    for entry in &mut entries {
        let entry = entry.map_err(io::Error::from)?;
        let raw_name = entry.file_name();
        if matches!(raw_name.to_bytes(), b"." | b"..") {
            continue;
        }
        let kind = match entry.file_type() {
            FileType::Unknown => match statat(&dir_fd, raw_name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) => FileType::from_raw_mode(stat.st_mode),
                Err(Errno::NOENT) => continue,
                Err(err) => return Err(err.into()),
            },
            kind => kind,
        };
        let name_str = raw_name.to_str().ok();
        if kind != FileType::RegularFile || !name_str.is_some_and(delete_recovery_part_file) {
            return Err(protected());
        }
        parts.push(CString::from(raw_name));
    }
    drop(entries);

    let directory_pin = os::pin_multipart_source_directory(directory, base, publication_root)?;
    let pinned_fd = directory_pin
        .last()
        .ok_or_else(|| io::Error::other("missing multipart data directory guard"))?;
    let dir_stat = fstat(&dir_fd).map_err(io::Error::from)?;
    let pinned_stat = fstat(pinned_fd).map_err(io::Error::from)?;
    if dir_stat.st_dev != pinned_stat.st_dev || dir_stat.st_ino != pinned_stat.st_ino {
        return Err(protected());
    }
    if !parts.is_empty() {
        let bytes = os::read_multipart_source_metadata_in_pinned(&directory_pin, directory, anchor_name, base, publication_root)?;
        validate_anchor(&bytes)?;
        // Keep the exact owner anchor through every payload unlink and
        // its barrier so a failed or cancelled reclaim remains retryable.
        for part in parts
            .into_iter()
            .filter(|part| part.as_bytes() != super::multipart_source_state::RETIREMENT_ANCHOR.as_bytes())
        {
            #[cfg(any(test, feature = "test-util"))]
            os::prepared_publication_test_hooks::run(
                os::prepared_publication_test_hooks::Stage::Remove,
                &directory.join(OsStr::from_bytes(part.as_bytes())),
            );
            match unlinkat(&dir_fd, part.as_c_str(), AtFlags::empty()) {
                Ok(()) | Err(Errno::NOENT) => {}
                Err(err) => return Err(err.into()),
            }
        }
        if sync {
            os::fsync_directory_handle_std(directory, Some(&dir_fd))?;
        }
        #[cfg(any(test, feature = "test-util"))]
        os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, &anchor_path);
        unlinkat(&dir_fd, anchor_name, AtFlags::empty()).map_err(io::Error::from)?;
        if sync {
            os::fsync_directory_handle_std(directory, Some(&dir_fd))?;
        }
    }
    // An anchor-less empty DD is only rmdir'ed. A new child makes
    // this fail closed; no recursive removal can consume its bytes.
    drop(dir_fd);
    drop(directory_pin);
    unlinkat(&object_fd, dir_name, AtFlags::REMOVEDIR).map_err(io::Error::from)?;
    if sync {
        os::fsync_directory_handle_std(object_path, Some(&object_fd))?;
    }
    Ok(())
}

fn remove_dir_contents_at(dir_fd: &File) -> io::Result<()> {
    let mut entries = Dir::new(dir_fd.try_clone()?).map_err(io::Error::from)?;
    let mut children = Vec::new();
    for entry in &mut entries {
        let entry = entry.map_err(io::Error::from)?;
        let raw_name = entry.file_name();
        if matches!(raw_name.to_bytes(), b"." | b"..") {
            continue;
        }
        let kind = match entry.file_type() {
            FileType::Unknown => match statat(dir_fd, raw_name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) => FileType::from_raw_mode(stat.st_mode),
                Err(Errno::NOENT) => continue,
                Err(err) => return Err(err.into()),
            },
            kind => kind,
        };
        children.push((CString::from(raw_name), kind));
    }
    drop(entries);
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    for (name, kind) in children {
        if kind == FileType::Directory {
            match openat(dir_fd, name.as_c_str(), flags, Mode::empty()) {
                Ok(child_fd) => {
                    let child = File::from(child_fd);
                    remove_dir_contents_at(&child)?;
                    drop(child);
                    match unlinkat(dir_fd, name.as_c_str(), AtFlags::REMOVEDIR) {
                        Ok(()) | Err(Errno::NOENT) => {}
                        Err(err) => return Err(err.into()),
                    }
                }
                Err(Errno::NOENT) => {}
                Err(err) => return Err(err.into()),
            }
        } else {
            match unlinkat(dir_fd, name.as_c_str(), AtFlags::empty()) {
                Ok(()) | Err(Errno::NOENT) => {}
                Err(err) => return Err(err.into()),
            }
        }
    }
    Ok(())
}

pub(super) fn remove_dir_all_if_exists(path: &Path, publication_root: &os::PublicationRoot) -> io::Result<()> {
    let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([path]);
    let parent = path.parent().ok_or(ErrorKind::InvalidInput)?;
    let name = path.file_name().ok_or(ErrorKind::InvalidInput)?;
    let parent_fd = match open_dir_below(publication_root.path(), parent) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    match openat(&parent_fd, name, flags, Mode::empty()) {
        Ok(dir_fd) => {
            let dir = File::from(dir_fd);
            remove_dir_contents_at(&dir)?;
            drop(dir);
            match unlinkat(&parent_fd, name, AtFlags::REMOVEDIR) {
                Ok(()) | Err(Errno::NOENT) => Ok(()),
                Err(err) => Err(err.into()),
            }
        }
        Err(Errno::NOENT) => Ok(()),
        Err(Errno::NOTDIR | Errno::LOOP) => match unlinkat(&parent_fd, name, AtFlags::empty()) {
            Ok(()) | Err(Errno::NOENT) => Ok(()),
            Err(err) => Err(err.into()),
        },
        Err(err) => Err(err.into()),
    }
}

pub(super) async fn restore_data_dir_to_source(
    dst_data_path: &Path,
    src_data_path: &Path,
    src_volume_dir: &Path,
    publication_root: &os::PublicationRoot,
    lease: Arc<os::NamespaceMutationLease>,
) -> Result<()> {
    let dst = dst_data_path.to_path_buf();
    let src = src_data_path.to_path_buf();
    let src_base = src_volume_dir.to_path_buf();
    let root = publication_root.clone();
    os::run_blocking_namespace_operation(lease, move || {
        let dst_parent = dst.parent().ok_or(ErrorKind::InvalidInput)?;
        let dst_name = dst.file_name().ok_or(ErrorKind::InvalidInput)?;
        let src_parent = src.parent().ok_or(ErrorKind::InvalidInput)?;
        let src_name = src.file_name().ok_or(ErrorKind::InvalidInput)?;
        let dst_parent_fd = match open_dir_below(root.path(), dst_parent) {
            Ok(fd) => fd,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                if std::fs::symlink_metadata(&src).is_ok() {
                    return Ok(());
                }
                return Err(err);
            }
            Err(err) => return Err(err),
        };
        let src_guards = os::mkdir_all_below_existing_base_std(src_parent, &src_base, &root)?;
        let src_parent_fd = src_guards
            .last()
            .ok_or_else(|| io::Error::other("missing source parent guard"))?;
        dir_listing_cache::with_namespace_change([dst.as_path(), src.as_path()], || {
            match renameat(&dst_parent_fd, dst_name, src_parent_fd, src_name) {
                Ok(()) => Ok(()),
                Err(Errno::NOENT)
                    if std::fs::symlink_metadata(&src).is_ok()
                        && matches!(statat(&dst_parent_fd, dst_name, AtFlags::SYMLINK_NOFOLLOW), Err(Errno::NOENT)) =>
                {
                    Ok(())
                }
                Err(err) => Err(err.into()),
            }
        })
    })
    .await
    .map_err(map_io_error)
}
