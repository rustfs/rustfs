// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Scanner filesystem jobs retain resource ownership inside the native worker.

use std::collections::VecDeque;
use std::ffi::OsString;
use std::fs::{FileType, Metadata};
use std::future::{Future, poll_fn};
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, ready};

use crate::storage_api::ecstore_spawn_blocking_with_resource_ownership as spawn_native;
use crate::{Disk, DiskError, ScannerDiskExt as _};

// Keep Tokio's existing bounded prefetch and one native job per refill.
const DIRECTORY_CHUNK_SIZE: usize = 32;

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod positioned;

/// Identifies a verified prefix of a physical directory buffer. Only the
/// matching directory generation can use its platform-specific kernel cookie.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DirectoryAnchor {
    directory: [u8; 32],
    cookie: u64,
    entries: u32,
    prefix: [u8; 32],
}

/// File type for a scanned directory entry, supporting both host OS entries
/// and virtual `DiskAPI`-backed entries without probing the host filesystem.
#[cfg(target_os = "macos")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum EntryKind {
    Directory,
    RegularFile,
    Symlink,
    Other,
}

#[cfg(target_os = "macos")]
impl EntryKind {
    pub(super) fn from_raw_mode(mode: rustix::fs::RawMode) -> Self {
        match rustix::fs::FileType::from_raw_mode(mode) {
            rustix::fs::FileType::Directory => Self::Directory,
            rustix::fs::FileType::RegularFile => Self::RegularFile,
            rustix::fs::FileType::Symlink => Self::Symlink,
            _ => Self::Other,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum EntryFileType {
    Os(FileType),
    Virtual {
        is_dir: bool,
    },
    #[cfg(target_os = "macos")]
    Stat(EntryKind),
}

impl EntryFileType {
    #[inline(always)]
    pub(super) fn is_dir(self) -> bool {
        match self {
            Self::Os(file_type) => file_type.is_dir(),
            Self::Virtual { is_dir } => is_dir,
            #[cfg(target_os = "macos")]
            Self::Stat(kind) => kind == EntryKind::Directory,
        }
    }

    #[inline(always)]
    pub(super) fn is_file(self) -> bool {
        match self {
            Self::Os(file_type) => file_type.is_file(),
            Self::Virtual { is_dir } => !is_dir,
            #[cfg(target_os = "macos")]
            Self::Stat(kind) => kind == EntryKind::RegularFile,
        }
    }

    #[inline(always)]
    pub(super) fn is_symlink(self) -> bool {
        match self {
            Self::Os(file_type) => file_type.is_symlink(),
            Self::Virtual { .. } => false,
            #[cfg(target_os = "macos")]
            Self::Stat(kind) => kind == EntryKind::Symlink,
        }
    }

    /// Convert to `std::fs::FileType` for `ScannerItem`. For `Os` entries this
    /// is a zero-cost unwrap; for `Virtual` or relative-stat entries it returns
    /// a cached host file/dir `FileType` without touching the original path.
    pub(super) fn to_os_file_type(self) -> io::Result<FileType> {
        match self {
            Self::Os(file_type) => Ok(file_type),
            Self::Virtual { is_dir } => cached_os_file_type(is_dir),
            #[cfg(target_os = "macos")]
            Self::Stat(kind) => cached_os_file_type(kind == EntryKind::Directory),
        }
    }
}

#[derive(Debug)]
pub(super) enum EntryMetadata {
    Os(Metadata),
    #[cfg(target_os = "macos")]
    Stat {
        file_type: EntryFileType,
        len: u64,
    },
}

impl EntryMetadata {
    #[inline(always)]
    pub(super) fn is_dir(&self) -> bool {
        match self {
            Self::Os(meta) => meta.is_dir(),
            #[cfg(target_os = "macos")]
            Self::Stat { file_type, .. } => file_type.is_dir(),
        }
    }

    #[cfg(all(test, unix))]
    #[inline(always)]
    pub(super) fn is_file(&self) -> bool {
        match self {
            Self::Os(meta) => meta.is_file(),
            #[cfg(target_os = "macos")]
            Self::Stat { file_type, .. } => file_type.is_file(),
        }
    }

    #[inline(always)]
    pub(super) fn file_type(&self) -> EntryFileType {
        match self {
            Self::Os(meta) => EntryFileType::Os(meta.file_type()),
            #[cfg(target_os = "macos")]
            Self::Stat { file_type, .. } => *file_type,
        }
    }

    #[inline(always)]
    pub(super) fn len(&self) -> u64 {
        match self {
            Self::Os(meta) => meta.len(),
            #[cfg(target_os = "macos")]
            Self::Stat { len, .. } => *len,
        }
    }
}

#[cfg(target_os = "macos")]
pub(super) fn is_name_too_long(error: &io::Error) -> bool {
    error.raw_os_error() == Some(rustix::io::Errno::NAMETOOLONG.raw_os_error())
}

/// Open a directory on macOS even when its full path exceeds Darwin's `PATH_MAX`
/// by anchoring at the deepest ancestor that fits and stepping down with `openat`.
#[cfg(target_os = "macos")]
pub(super) fn open_dir(path: &Path, nofollow_last: bool) -> io::Result<rustix::fd::OwnedFd> {
    use rustix::fs::{Mode, OFlags};
    use rustix::io::Errno;

    let base = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
    let final_flags = if nofollow_last { base | OFlags::NOFOLLOW } else { base };
    match rustix::fs::open(path, final_flags, Mode::empty()) {
        Ok(fd) => return Ok(fd),
        Err(Errno::NAMETOOLONG) => {}
        Err(error) => return Err(error.into()),
    }

    let mut components = Vec::new();
    let mut current = path;
    let mut fd = loop {
        let Some(name) = current.file_name() else {
            return Err(Errno::NAMETOOLONG.into());
        };
        let Some(parent) = current.parent() else {
            return Err(Errno::NAMETOOLONG.into());
        };
        if parent.as_os_str().is_empty() {
            return Err(Errno::NAMETOOLONG.into());
        }
        components.push(name);
        match rustix::fs::open(parent, base, Mode::empty()) {
            Ok(parent_fd) => break parent_fd,
            Err(Errno::NAMETOOLONG) => current = parent,
            Err(error) => return Err(error.into()),
        }
    };

    while let Some(name) = components.pop() {
        let flags = if components.is_empty() { final_flags } else { base };
        fd = rustix::fs::openat(&fd, name, flags, Mode::empty())?;
    }
    Ok(fd)
}

#[cfg(target_os = "macos")]
fn stat_at_path(path: &Path, flags: rustix::fs::AtFlags) -> io::Result<rustix::fs::Stat> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .ok_or(rustix::io::Errno::NAMETOOLONG)?;
    let name = path.file_name().ok_or(rustix::io::Errno::NAMETOOLONG)?;
    let parent_fd = open_dir(parent, false)?;
    rustix::fs::statat(&parent_fd, name, flags).map_err(Into::into)
}

#[cfg(target_os = "macos")]
pub(super) fn stat_no_follow(path: &Path) -> io::Result<rustix::fs::Stat> {
    stat_at_path(path, rustix::fs::AtFlags::SYMLINK_NOFOLLOW)
}

#[cfg(target_os = "macos")]
fn stat_follow(path: &Path) -> io::Result<rustix::fs::Stat> {
    stat_at_path(path, rustix::fs::AtFlags::empty())
}

fn symlink_file_type(path: &Path) -> io::Result<EntryFileType> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => Ok(EntryFileType::Os(meta.file_type())),
        #[cfg(target_os = "macos")]
        Err(error) if is_name_too_long(&error) => {
            let stat = stat_no_follow(path)?;
            Ok(EntryFileType::Stat(EntryKind::from_raw_mode(stat.st_mode)))
        }
        Err(error) => Err(error),
    }
}

fn cached_os_file_type(is_dir: bool) -> io::Result<FileType> {
    static CACHED_DIR_TYPE: OnceLock<FileType> = OnceLock::new();
    static CACHED_FILE_TYPE: OnceLock<FileType> = OnceLock::new();

    if is_dir {
        if let Some(&file_type) = CACHED_DIR_TYPE.get() {
            return Ok(file_type);
        }
        let file_type = std::fs::metadata(std::env::temp_dir())?.file_type();
        let _ = CACHED_DIR_TYPE.set(file_type);
        Ok(file_type)
    } else {
        if let Some(&file_type) = CACHED_FILE_TYPE.get() {
            return Ok(file_type);
        }
        let exe = std::env::current_exe()?;
        let file_type = std::fs::metadata(exe)?.file_type();
        let _ = CACHED_FILE_TYPE.set(file_type);
        Ok(file_type)
    }
}

fn map_virtual_disk_error(error: DiskError) -> io::Error {
    match error {
        DiskError::FileNotFound | DiskError::VolumeNotFound => io::Error::new(io::ErrorKind::NotFound, error),
        DiskError::InvalidPath | DiskError::IsNotRegular => io::Error::new(io::ErrorKind::NotADirectory, error),
        DiskError::DiskNotFound | DiskError::FaultyDisk => io::Error::new(io::ErrorKind::NotConnected, error),
        DiskError::Io(io_err) => io_err,
        other => io::Error::other(other),
    }
}

#[derive(Clone)]
pub(super) struct DirEntry {
    source: EntrySource,
    file_type: Option<EntryFileType>,
}

#[derive(Clone)]
enum EntrySource {
    Native(Arc<std::fs::DirEntry>),
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    Positioned(Arc<PositionedEntry>),
    Recorded {
        parent: Arc<std::path::Path>,
        name: OsString,
    },
    Virtual {
        parent: Arc<std::path::Path>,
        name: OsString,
        is_dir: bool,
    },
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[derive(Clone)]
struct PositionedEntry {
    parent: Arc<Path>,
    name: OsString,
    anchor: Option<DirectoryAnchor>,
}

impl DirEntry {
    pub(super) fn recorded(parent: Arc<std::path::Path>, name: OsString, file_type: Option<EntryFileType>) -> Self {
        Self {
            source: EntrySource::Recorded { parent, name },
            file_type,
        }
    }

    fn virtual_entry(parent: Arc<std::path::Path>, name: OsString, is_dir: bool) -> Self {
        Self {
            source: EntrySource::Virtual { parent, name, is_dir },
            file_type: Some(EntryFileType::Virtual { is_dir }),
        }
    }

    pub(super) fn anchor(&self) -> Option<&DirectoryAnchor> {
        match &self.source {
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            EntrySource::Positioned(entry) => entry.anchor.as_ref(),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(super) fn without_anchor(self) -> Self {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            let mut entry = self;
            if let EntrySource::Positioned(position) = &mut entry.source {
                Arc::make_mut(position).anchor = None;
            }
            entry
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        self
    }

    pub(super) fn is_recorded(&self) -> bool {
        matches!(&self.source, EntrySource::Recorded { .. })
    }

    pub(super) fn cached_type(&self) -> Option<EntryFileType> {
        self.file_type
    }

    pub(super) fn path(&self) -> PathBuf {
        match &self.source {
            EntrySource::Native(entry) => entry.path(),
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            EntrySource::Positioned(entry) => entry.parent.join(&entry.name),
            EntrySource::Recorded { parent, name } | EntrySource::Virtual { parent, name, .. } => parent.join(name),
        }
    }

    pub(super) fn file_name(&self) -> OsString {
        match &self.source {
            EntrySource::Native(entry) => entry.file_name(),
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            EntrySource::Positioned(entry) => entry.name.clone(),
            EntrySource::Recorded { name, .. } | EntrySource::Virtual { name, .. } => name.clone(),
        }
    }

    pub(super) async fn file_type(&self) -> io::Result<EntryFileType> {
        if let Some(file_type) = self.file_type {
            return Ok(file_type);
        }
        match &self.source {
            EntrySource::Virtual { is_dir, .. } => Ok(EntryFileType::Virtual { is_dir: *is_dir }),
            EntrySource::Native(entry) => {
                let entry = entry.clone();
                spawn_native(move || match entry.file_type() {
                    Ok(file_type) => Ok(EntryFileType::Os(file_type)),
                    #[cfg(target_os = "macos")]
                    Err(error) if is_name_too_long(&error) => symlink_file_type(&entry.path()),
                    Err(error) => Err(error),
                })
                .await
                .map_err(io::Error::other)?
            }
            _ => {
                let path = self.path();
                spawn_native(move || symlink_file_type(&path))
                    .await
                    .map_err(io::Error::other)?
            }
        }
    }
}

enum PhysicalReader {
    Standard(std::fs::ReadDir),
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    Positioned(Box<positioned::Reader>),
}

impl PhysicalReader {
    fn open(path: &Path, indexed: bool, anchor: Option<&DirectoryAnchor>) -> io::Result<Self> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if indexed {
            return positioned::Reader::open(path, anchor).map(Box::new).map(Self::Positioned);
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let _ = indexed;
        if anchor.is_some() {
            return Err(io::ErrorKind::Unsupported.into());
        }
        let reader = std::fs::read_dir(path);
        #[cfg(target_os = "macos")]
        if let Err(error) = &reader
            && is_name_too_long(error)
        {
            return positioned::Reader::open_unindexed(path).map(Box::new).map(Self::Positioned);
        }
        reader.map(Self::Standard)
    }

    fn next(&mut self) -> Option<io::Result<DirEntry>> {
        match self {
            Self::Standard(reader) => reader.next().map(|entry| {
                entry.map(|entry| DirEntry {
                    file_type: entry.file_type().ok().map(EntryFileType::Os),
                    source: EntrySource::Native(Arc::new(entry)),
                })
            }),
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            Self::Positioned(reader) => reader.next(),
        }
    }
}

struct DirectoryBuffer {
    reader: PhysicalReader,
    entries: VecDeque<io::Result<DirEntry>>,
    more: bool,
}

impl DirectoryBuffer {
    fn refill(&mut self) {
        for _ in 0..DIRECTORY_CHUNK_SIZE {
            let Some(entry) = self.reader.next() else {
                self.more = false;
                break;
            };
            let success = entry.is_ok();
            self.entries.push_back(entry);
            if !success {
                break;
            }
        }
    }
}

enum DirectoryState {
    Idle(Option<DirectoryBuffer>),
    Pending(tokio::task::JoinHandle<DirectoryBuffer>),
    Virtual(VecDeque<DirEntry>),
    Failed,
}

pub(super) struct ReadDir {
    state: DirectoryState,
    #[cfg(test)]
    slow_directory: bool,
}

impl ReadDir {
    pub(super) async fn open(path: &str, indexed: bool) -> io::Result<Self> {
        Self::open_directory(path, indexed, None).await
    }

    pub(super) async fn open_at(path: &str, anchor: &DirectoryAnchor) -> io::Result<Self> {
        Self::open_directory(path, true, Some(anchor.clone())).await
    }

    /// Enumerate a virtual or non-local disk directory via [`crate::ScannerDiskExt`]
    /// (`DiskAPI::list_dir` / `DiskAPI::list_volumes`) without touching the host OS
    /// filesystem (`std::fs::read_dir`).
    pub(super) async fn open_virtual_disk(disk: &Arc<Disk>, dir_path: &str, folder_name: &str) -> io::Result<Self> {
        let trimmed = folder_name.trim_matches('/');
        let parent: Arc<Path> = Arc::from(Path::new(dir_path));
        let mut entries = VecDeque::new();

        if trimmed.is_empty() {
            let volumes = disk.list_volume_names().await.map_err(map_virtual_disk_error)?;
            for volume in volumes {
                let name = volume.trim_end_matches('/');
                if name.is_empty() || name == "." || name == ".." {
                    continue;
                }
                entries.push_back(DirEntry::virtual_entry(parent.clone(), OsString::from(name), true));
            }
        } else {
            let (volume, rel_dir) = match trimmed.split_once('/') {
                Some((volume, rest)) => (volume, rest),
                None => (trimmed, ""),
            };
            let listed = disk
                .list_dir(volume, volume, rel_dir, -1)
                .await
                .map_err(map_virtual_disk_error)?;
            for raw in listed {
                let is_dir = raw.ends_with('/');
                let name = raw.trim_end_matches('/');
                if name.is_empty() || name == "." || name == ".." {
                    continue;
                }
                entries.push_back(DirEntry::virtual_entry(parent.clone(), OsString::from(name), is_dir));
            }
        }

        Ok(Self {
            state: DirectoryState::Virtual(entries),
            #[cfg(test)]
            slow_directory: false,
        })
    }

    async fn open_directory(path: &str, indexed: bool, anchor: Option<DirectoryAnchor>) -> io::Result<Self> {
        #[cfg(test)]
        let slow_directory = super::tests::fair_prefix_quantum::is_slow_directory(path);
        let path = PathBuf::from(path);
        let buffer = spawn_native(move || {
            let mut buffer = DirectoryBuffer {
                reader: PhysicalReader::open(&path, indexed, anchor.as_ref())?,
                entries: VecDeque::with_capacity(DIRECTORY_CHUNK_SIZE),
                more: true,
            };
            buffer.refill();
            Ok::<_, io::Error>(buffer)
        })
        .await
        .map_err(io::Error::other)??;
        Ok(Self {
            state: DirectoryState::Idle(Some(buffer)),
            #[cfg(test)]
            slow_directory,
        })
    }

    pub(super) async fn next_entry(&mut self) -> io::Result<Option<DirEntry>> {
        // Keep a pending refill on the reader, not in the borrowed next-entry
        // future. Cancelling that future must not skip its prefetched entries.
        #[cfg(test)]
        if self.slow_directory {
            super::tests::fair_prefix_quantum::charge_physical_read().await;
        }
        poll_fn(|cx| self.poll_next_entry(cx)).await
    }

    fn poll_next_entry(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<DirEntry>>> {
        loop {
            match &mut self.state {
                DirectoryState::Idle(buffer) => {
                    let Some(ready) = buffer.as_mut() else {
                        return Poll::Ready(Err(io::Error::other("scanner directory buffer is unavailable")));
                    };
                    if let Some(entry) = ready.entries.pop_front() {
                        return Poll::Ready(entry.map(Some));
                    }
                    if !ready.more {
                        return Poll::Ready(Ok(None));
                    }
                    let Some(mut buffer) = buffer.take() else {
                        return Poll::Ready(Err(io::Error::other("scanner directory buffer is unavailable")));
                    };
                    self.state = DirectoryState::Pending(spawn_native(move || {
                        buffer.refill();
                        buffer
                    }));
                }
                DirectoryState::Pending(worker) => match ready!(Pin::new(worker).poll(cx)) {
                    Ok(buffer) => self.state = DirectoryState::Idle(Some(buffer)),
                    Err(error) => {
                        self.state = DirectoryState::Failed;
                        return Poll::Ready(Err(io::Error::other(error)));
                    }
                },
                DirectoryState::Virtual(entries) => {
                    return Poll::Ready(Ok(entries.pop_front()));
                }
                DirectoryState::Failed => {
                    return Poll::Ready(Err(io::Error::other("scanner directory worker failed")));
                }
            }
        }
    }
}

pub(super) async fn metadata(path: &str) -> io::Result<EntryMetadata> {
    let path = PathBuf::from(path);
    spawn_native(move || match std::fs::metadata(&path) {
        Ok(meta) => Ok(EntryMetadata::Os(meta)),
        #[cfg(target_os = "macos")]
        Err(error) if is_name_too_long(&error) => {
            let stat = stat_follow(&path)?;
            Ok(EntryMetadata::Stat {
                file_type: EntryFileType::Stat(EntryKind::from_raw_mode(stat.st_mode)),
                len: u64::try_from(stat.st_size).unwrap_or(0),
            })
        }
        Err(error) => Err(error),
    })
    .await
    .map_err(io::Error::other)?
}

/// Measure `xl.meta` length for byte-budget accounting without invoking
/// `std::fs::metadata` on virtual or non-local disks.
pub(super) async fn file_len_for_disk(disk: &Arc<Disk>, bucket: &str, object_path: &str, host_path: &str) -> io::Result<u64> {
    if crate::is_virtual_or_non_local_disk(disk) {
        let bytes = disk
            .read_metadata(bucket, object_path)
            .await
            .map_err(map_virtual_disk_error)?;
        return Ok(u64::try_from(bytes.len()).unwrap_or(u64::MAX));
    }
    metadata(host_path).await.map(|meta| meta.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_concurrency::adaptive::{
        AdaptiveAdmission, AdaptivePermit,
        permit_set::{AdaptivePermitSet, AdaptivePermitSetOwner},
    };
    use std::num::NonZeroU16;

    enum Resources {
        Single(AdaptivePermit),
        Layered(AdaptivePermitSet),
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .expect("single native worker runtime")
    }

    fn directory(count: usize) -> tempfile::TempDir {
        let root = tempfile::tempdir().expect("owned directory");
        for index in 0..count {
            std::fs::write(root.path().join(format!("object-{index}")), b"data").expect("test file");
        }
        root
    }

    async fn occupy_native_worker() -> (std::sync::mpsc::Sender<()>, tokio::task::JoinHandle<()>) {
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, resume) = std::sync::mpsc::channel();
        let worker = tokio::task::spawn_blocking(move || {
            entered.send(()).expect("worker-start observer");
            let _ = resume.recv();
        });
        started.await.expect("native worker occupied");
        (release, worker)
    }

    #[test]
    fn scanner_native_jobs_keep_single_and_layered_units_after_waiter_cancellation() {
        runtime().block_on(async {
            let root = directory(DIRECTORY_CHUNK_SIZE + 3);
            let path = root.path().to_str().expect("test path");
            for count in [1, 2] {
                for operation in ["open", "refill", "metadata", "file_type"] {
                    let gates: Vec<_> = (0..count).map(|_| AdaptiveAdmission::new(NonZeroU16::MIN, 1)).collect();
                    let mut units: Vec<_> = gates.iter().map(|gate| gate.try_acquire().expect("physical unit")).collect();
                    let owner = AdaptivePermitSetOwner::new(NonZeroU16::MIN, gates.clone()).expect("physical subset");
                    let resources = if count == 1 {
                        Resources::Single(units.pop().expect("single physical unit"))
                    } else {
                        Resources::Layered(owner.capture(&units.iter().collect::<Vec<_>>()).expect("native ownership"))
                    };
                    drop(units);
                    let mut reader = ReadDir::open(path, false).await.expect("prepare reader");
                    let mut entry = reader.next_entry().await.expect("first entry").expect("file");
                    entry.file_type = None;
                    for _ in 1..DIRECTORY_CHUNK_SIZE {
                        reader.next_entry().await.expect("consume prefetched entry").expect("file");
                    }
                    let (release, blocker) = occupy_native_worker().await;
                    let work = async {
                        match operation {
                            "open" => ReadDir::open(path, false).await.map(|_| ()),
                            "refill" => reader.next_entry().await.map(|_| ()),
                            "metadata" => metadata(entry.path().to_str().expect("entry path")).await.map(|_| ()),
                            "file_type" => entry.file_type().await.map(|_| ()),
                            _ => unreachable!("fixed test operations"),
                        }
                    };
                    let mut waiter = Box::pin(async {
                        match resources {
                            Resources::Single(unit) => {
                                crate::storage_api::ecstore_with_background_resource_unit(unit, work).await
                            }
                            Resources::Layered(units) => {
                                crate::storage_api::ecstore_with_background_resource_set(units, work).await
                            }
                        }
                    });
                    assert!(futures::poll!(&mut waiter).is_pending(), "native job must be queued: {operation}");
                    drop(waiter);
                    drop(reader);
                    let held_after_cancel = gates.iter().all(|gate| gate.snapshot().active == 1);
                    gates[0].set_limit(0);
                    release.send(()).expect("release native worker");
                    blocker.await.expect("blocker finished");
                    // The sentinel runs after the queued filesystem job on the
                    // sole blocking worker, even after its waiter was dropped.
                    tokio::task::spawn_blocking(|| ()).await.expect("native queue drained");
                    assert!(
                        held_after_cancel,
                        "cancelled {operation} refunded {count} physical units before native completion"
                    );
                    assert!(gates.iter().all(|gate| gate.snapshot().active == 0), "native {operation} leaked capacity");
                    assert!(gates[0].try_acquire().is_none(), "native completion cannot undo a capacity reduction");
                }
            }
        });
    }

    #[test]
    fn cancelled_refill_resumes_without_skipping_or_duplicating_entries() {
        runtime().block_on(async {
            let count = DIRECTORY_CHUNK_SIZE * 3 + 7;
            let root = directory(count);
            let mut reader = ReadDir::open(root.path().to_str().expect("root path"), false)
                .await
                .expect("open");
            let mut names = std::collections::BTreeSet::new();
            for _ in 0..DIRECTORY_CHUNK_SIZE {
                let entry = reader.next_entry().await.expect("entry").expect("file");
                assert!(names.insert(entry.file_name()));
            }
            let (release, blocker) = occupy_native_worker().await;
            let mut next = Box::pin(reader.next_entry());
            assert!(futures::poll!(&mut next).is_pending());
            drop(next);
            release.send(()).expect("release refill");
            blocker.await.expect("blocker ended");
            while let Some(entry) = reader.next_entry().await.expect("resume refill") {
                assert!(names.insert(entry.file_name()), "duplicate entry after cancelled refill");
            }
            assert_eq!(names.len(), count, "cancelling the borrowed future must retain the pending chunk");
            assert!(reader.next_entry().await.expect("repeat EOF").is_none());
        });
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn reopened_directory_matches_original_suffix_and_rejects_stale_or_corrupt_positions() {
        runtime().block_on(async {
            #[cfg(target_os = "linux")]
            use std::os::unix::ffi::OsStrExt;
            let root = directory(900);
            let path = root.path().to_str().expect("root path");
            #[cfg(target_os = "linux")]
            let raw_name = std::ffi::OsStr::from_bytes(b"object-\xff");
            // APFS requires filenames that are valid Unicode.
            #[cfg(target_os = "macos")]
            let raw_name = std::ffi::OsStr::new("object-目录");
            std::fs::write(root.path().join(raw_name), []).expect("platform-native directory entry");
            let mut reader = ReadDir::open(path, true).await.expect("open indexed directory");
            let mut names = Vec::new();
            let mut anchors = Vec::new();
            while let Some(entry) = reader.next_entry().await.expect("read indexed entry") {
                assert!(!entry.is_recorded());
                names.push(entry.file_name());
                anchors.push(entry.anchor().expect("native directory position").clone());
            }
            drop(reader);
            assert!(names.iter().any(|name| name == raw_name));
            assert!(anchors.iter().any(|anchor| anchor.cookie != 0), "exercise a later kernel buffer");
            for i in [0, 32, 145, 419, names.len() - 1] {
                let mut resumed = ReadDir::open_at(path, &anchors[i])
                    .await
                    .expect("reopen directory at verified entry");
                for expected in &names[i + 1..] {
                    assert_eq!(
                        &resumed
                            .next_entry()
                            .await
                            .expect("suffix read")
                            .expect("suffix entry")
                            .file_name(),
                        expected
                    );
                }
                assert!(resumed.next_entry().await.expect("resumed EOF").is_none());
            }

            let mut corrupt = anchors[0].clone();
            corrupt.prefix[0] ^= 1;
            assert!(matches!(ReadDir::open_at(path, &corrupt).await, Err(err) if err.kind() == io::ErrorKind::InvalidData));
            corrupt.entries = u32::MAX;
            assert!(matches!(ReadDir::open_at(path, &corrupt).await, Err(err) if err.kind() == io::ErrorKind::InvalidData));
            let other = directory(1);
            let another = other.path().to_str().expect("other directory");
            assert!(matches!(ReadDir::open_at(another, &anchors[0]).await, Err(err) if err.kind() == io::ErrorKind::InvalidData));
            // Removing the bound entry also invalidates its directory generation.
            std::fs::remove_file(root.path().join(&names[0])).expect("remove anchor entry");
            assert!(matches!(ReadDir::open_at(path, &anchors[0]).await, Err(err) if err.kind() == io::ErrorKind::InvalidData));
        });
    }

    #[test]
    fn directory_prefetch_preserves_empty_and_exact_chunk_boundaries() {
        runtime().block_on(async {
            for count in [0, 1, DIRECTORY_CHUNK_SIZE, DIRECTORY_CHUNK_SIZE + 1] {
                let root = directory(count);
                let mut reader = ReadDir::open(root.path().to_str().expect("root path"), false)
                    .await
                    .expect("open");
                let mut names = std::collections::BTreeSet::new();
                while let Some(entry) = reader.next_entry().await.expect("read entry") {
                    assert!(names.insert(entry.file_name()), "prefetch duplicated an entry");
                }
                assert_eq!(names.len(), count);
                assert!(reader.next_entry().await.expect("repeat EOF").is_none());
            }
        });
    }

    #[test]
    fn failed_refill_is_an_error_after_partial_enumeration() {
        runtime().block_on(async {
            let root = directory(DIRECTORY_CHUNK_SIZE + 1);
            let mut reader = ReadDir::open(root.path().to_str().expect("root path"), false)
                .await
                .expect("open");
            for _ in 0..DIRECTORY_CHUNK_SIZE {
                assert!(reader.next_entry().await.expect("prefetched entry").is_some());
            }
            let (release, blocker) = occupy_native_worker().await;
            let mut next = Box::pin(reader.next_entry());
            assert!(futures::poll!(&mut next).is_pending());
            drop(next);
            let DirectoryState::Pending(worker) = &reader.state else {
                panic!("refill must be queued");
            };
            worker.abort();
            release.send(()).expect("release native worker");
            blocker.await.expect("blocker finished");
            for _ in 0..2 {
                assert!(
                    matches!(reader.next_entry().await, Err(error) if error.kind() == io::ErrorKind::Other),
                    "a failed refill cannot become successful EOF"
                );
            }
        });
    }

    #[test]
    fn scanner_native_errors_and_symlink_metadata_keep_filesystem_semantics() {
        runtime().block_on(async {
            let root = directory(1);
            let path = root.path().join("missing");
            let missing = path.to_str().expect("missing path");
            assert!(matches!(ReadDir::open(missing, false).await, Err(error) if error.kind() == io::ErrorKind::NotFound));
            assert!(matches!(metadata(missing).await, Err(error) if error.kind() == io::ErrorKind::NotFound));
            let file = root.path().join("object-0");
            assert!(ReadDir::open(file.to_str().expect("file path"), false).await.is_err());
            #[cfg(unix)]
            {
                let link = root.path().join("link");
                std::os::unix::fs::symlink(&file, &link).expect("file symlink");
                let info = metadata(link.to_str().expect("link path")).await.expect("follow symlink");
                assert!(info.is_file());
                assert_eq!(info.len(), 4);
            }
        });
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_long_path_uncached_entry_preserves_not_found_and_nested_stat() {
        use rustix::fs::{AtFlags, Mode, OFlags, mkdirat, openat, symlinkat, unlinkat};
        use std::io::Write as _;

        runtime().block_on(async {
            let root = tempfile::tempdir().expect("owned directory");
            let base = std::fs::canonicalize(root.path()).expect("canonical root");
            let available = 1008_usize
                .checked_sub(base.as_os_str().len().saturating_add(1))
                .filter(|&len| len >= 2)
                .expect("temp dir leaves room under PATH_MAX");
            let mut key = format!("{}/", "a".repeat(95)).repeat((available - 1) / 96);
            key.push_str(&"z".repeat(available - key.len()));
            let parent_path = base.join(&key);
            std::fs::create_dir_all(&parent_path).expect("create parent dir");

            let parent_fd = std::fs::File::open(&parent_path).expect("open parent");
            let child_name = "01234567-89ab-cdef-0123-456789abcdef";
            mkdirat(&parent_fd, child_name, Mode::RWXU).expect("create long dir");
            let child_fd = openat(&parent_fd, child_name, OFlags::RDONLY | OFlags::DIRECTORY, Mode::empty()).expect("open child");
            let mut backup = std::fs::File::from(
                openat(
                    &child_fd,
                    "xl.meta.bkp",
                    OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL,
                    Mode::RUSR | Mode::WUSR,
                )
                .expect("create backup"),
            );
            backup.write_all(b"payload").expect("write backup");
            drop(backup);

            // Create a nested subdir beyond PATH_MAX as well to verify multi-hop open_dir.
            mkdirat(&child_fd, "nested", Mode::RWXU).expect("create nested dir");
            let nested_fd = openat(&child_fd, "nested", OFlags::RDONLY | OFlags::DIRECTORY, Mode::empty()).expect("open nested");
            symlinkat("../xl.meta.bkp", &nested_fd, "rel-link").expect("create relative symlink");

            let child_path = parent_path.join(child_name);
            assert!(child_path.as_os_str().len() >= 1024);

            // Simulate concurrent unlink between readdir and statat (DirEntry with file_type == None).
            let mut reader = ReadDir::open(child_path.to_str().expect("child path"), true)
                .await
                .expect("open long dir");
            let mut backup_entry = None;
            while let Some(entry) = reader.next_entry().await.expect("read long entry") {
                if entry.file_name() == "xl.meta.bkp" {
                    backup_entry = Some(entry);
                }
            }
            let mut backup_entry = backup_entry.expect("backup entry present");
            backup_entry.file_type = None;

            // Nested symlink metadata follows through two overlong directory components.
            let nested_link = child_path.join("nested").join("rel-link");
            let link_meta = metadata(nested_link.to_str().expect("nested link"))
                .await
                .expect("follow nested symlink");
            assert!(link_meta.is_file());
            assert_eq!(link_meta.len(), 7);

            unlinkat(&child_fd, "xl.meta.bkp", AtFlags::empty()).expect("unlink backup");
            let err = backup_entry
                .file_type()
                .await
                .expect_err("uncached unlinked entry must return NotFound");
            assert_eq!(err.kind(), io::ErrorKind::NotFound);
        });
    }
}
