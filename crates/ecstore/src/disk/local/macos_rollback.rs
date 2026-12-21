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
use super::{DiskError, Result, STORAGE_FORMAT_FILE, STORAGE_FORMAT_FILE_BACKUP, is_benign_object_rmdir_error, open_dir_fd};
use rustix::fs::{AtFlags, FileType, Mode, OFlags, openat, renameat, statat, unlinkat};
use std::fs::File;
use std::io::{self, ErrorKind};
use std::path::Path;
use std::sync::Arc;
use uuid::Uuid;

/// Only the internal, fixed-width suffix can be resolved separately. The
/// caller still validates the complete object path and each ancestor.
pub(super) fn split_backup(path: &str) -> Option<(&str, &str)> {
    let parent = path.strip_suffix(STORAGE_FORMAT_FILE_BACKUP)?.strip_suffix('/')?;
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

fn open_parent(path: &Path) -> io::Result<(File, File)> {
    let object = path.parent().ok_or(ErrorKind::InvalidInput)?;
    let name = path.file_name().ok_or(ErrorKind::InvalidInput)?;
    let object = open_dir_fd(object)?;
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let rollback = openat(&object, name, flags, Mode::empty())?;
    Ok((object, rollback.into()))
}

pub(super) async fn sync_backup_dir(
    parent: &Path,
    lease: Arc<os::NamespaceMutationLease>,
    admission: &os::FileSyncAdmission,
) -> io::Result<()> {
    if parent.as_os_str().len() <= os::MACOS_PATH_LIMIT {
        return os::fsync_dir_with_namespace_file_sync_limit(parent, lease, admission).await;
    }
    let parent = parent.to_path_buf();
    os::run_blocking_namespace_file_sync_operation(lease, admission, move || {
        #[cfg(test)]
        os::fsync_dir_recorder::record_limited(&parent);
        let (_object, rollback) = open_parent(&parent)?;
        os::fsync_directory_handle_std(&parent, Some(&rollback))
    })
    .await
}

fn regular_backup(dir: &File) -> io::Result<bool> {
    let stat = statat(dir, STORAGE_FORMAT_FILE_BACKUP, AtFlags::SYMLINK_NOFOLLOW)?;
    Ok(FileType::from_raw_mode(stat.st_mode).is_file())
}

pub(super) fn restore(parent: &Path) -> io::Result<()> {
    let (object, rollback) = open_parent(parent)?;
    if !regular_backup(&rollback)? {
        return Err(ErrorKind::InvalidData.into());
    }
    renameat(&rollback, STORAGE_FORMAT_FILE_BACKUP, &object, STORAGE_FORMAT_FILE)?;
    if let Some(name) = parent.file_name() {
        let _ = unlinkat(&object, name, AtFlags::REMOVEDIR);
    }
    Ok(())
}

pub(super) fn reclaim(path: &Path) -> Result<()> {
    let parent = path.parent().ok_or(DiskError::InvalidPath)?;
    let name = parent.file_name().ok_or(DiskError::InvalidPath)?;
    let (object, rollback) = match open_parent(parent) {
        Ok(pair) => pair,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    match regular_backup(&rollback) {
        Ok(true) => match unlinkat(&rollback, STORAGE_FORMAT_FILE_BACKUP, AtFlags::empty()) {
            Ok(()) | Err(rustix::io::Errno::NOENT) => {}
            Err(e) => return Err(io::Error::from(e).into()),
        },
        Ok(false) => return Err(DiskError::InvalidPath),
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    // An old non-inline data directory can still contain live parts.
    match unlinkat(&object, name, AtFlags::REMOVEDIR).map_err(io::Error::from) {
        Ok(()) => Ok(()),
        Err(e) if is_benign_object_rmdir_error(&e) => Ok(()),
        Err(e) => Err(e.into()),
    }
}
